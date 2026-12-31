import { HANDSHAKE_LIMIT, MESSAGE_LIMIT, utf8 } from '../../../bytes.js'
import { ConnectionError, checkSignal } from '../../../errors.js'
import { wsBuffers } from './ws-buffers.js'
import { waitFor } from '../../../wait.js'

export type WebSocketLike = Pick<WebSocket, 'readyState' | 'bufferedAmount' | 'binaryType' | 'send' | 'close' | 'addEventListener' | 'removeEventListener'>
export type WebSocketFactory = (url: string, protocol: string) => WebSocketLike
export type Frame = string | Uint8Array<ArrayBuffer>

export function validateURL(raw: string): string {
  const url = new URL(raw)
  const local = ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname)
  if (url.username || url.password || url.hash || !url.hostname || (url.protocol !== 'wss:' && !(url.protocol === 'ws:' && local))) throw new Error('Remote Seagull RPC requires WSS. Plain WS is allowed only on loopback')
  return url.href
}

/** SocketFrames bounds the incoming queue and preserves WebSocket message boundaries. */
export class SocketFrames {
  readonly signal: AbortSignal
  private controller = new AbortController()
  private inbox: Frame[] = []
  private inboxBytes = 0
  private waiting: { resolve: (frame: Frame) => void; reject: (error: unknown) => void } | undefined
  private opened: Promise<void>
  private openResolve!: () => void
  private openReject!: (error: unknown) => void
  private listeners: Array<[string, EventListener]> = []
  constructor(private socket: WebSocketLike) {
    this.signal = this.controller.signal
    this.opened = new Promise((resolve, reject) => { this.openResolve = resolve; this.openReject = reject })
    // A synchronous close can reject the promise before waitOpen attaches a handler.
    void this.opened.catch(() => {})
    socket.binaryType = 'arraybuffer'
    this.listen('open', () => this.openResolve())
    this.listen('error', () => this.close(new ConnectionError('Seagull RPC WebSocket error')))
    this.listen('close', () => this.close(new ConnectionError()))
    this.listen('message', event => {
      const data: unknown = (event as MessageEvent<unknown>).data
      let frame: Frame
      if (typeof data === 'string') {
        if (data.length > HANDSHAKE_LIMIT || utf8(data).length > HANDSHAKE_LIMIT) return this.close(new ConnectionError('Handshake exceeds the size limit'))
        frame = data
      } else if (data instanceof ArrayBuffer) {
        if (data.byteLength > MESSAGE_LIMIT + 257) return this.close(new ConnectionError('Carrier frame exceeds the size limit'))
        frame = new Uint8Array(data)
      } else { return this.close(new ConnectionError('Invalid WebSocket frame type')) }
      if (this.waiting) { const {resolve} = this.waiting; this.waiting = undefined; resolve(frame); return }
      const size = typeof frame === 'string' ? utf8(frame).length : frame.length
      if (this.inbox.length >= 64 || this.inboxBytes + size > MESSAGE_LIMIT + 257) return this.close(new ConnectionError('The WebSocket incoming queue exceeds the limit'))
      this.inbox.push(frame); this.inboxBytes += size
    })
    if (socket.readyState === 1) this.openResolve()
    if (socket.readyState >= 2) this.close(new ConnectionError())
  }
  private listen(type: string, handler: EventListener) { this.socket.addEventListener(type, handler); this.listeners.push([type, handler]) }
  waitOpen(signal: AbortSignal, timeoutMs: number): Promise<void> { return waitFor(this.opened, signal, timeoutMs) }
  read(): Promise<Frame> {
    if (this.signal.aborted) return Promise.reject(this.signal.reason)
    const frame = this.inbox.shift()
    if (frame !== undefined) { this.inboxBytes -= typeof frame === 'string' ? utf8(frame).length : frame.length; return Promise.resolve(frame) }
    if (this.waiting) return Promise.reject(new Error('Concurrent WebSocket reads are not allowed'))
    return new Promise((resolve, reject) => { this.waiting = { resolve, reject } })
  }
  // Bound outgoing bytes on bulk sockets without stalling the RPC writer.
  async writable(): Promise<void> {
    while (this.socket.bufferedAmount > 256 * 1024) {
      checkSignal(this.signal)
      await new Promise(resolve => setTimeout(resolve, 5))
    }
  }
  send(frame: string | Uint8Array): void {
    checkSignal(this.signal)
    if (this.socket.readyState !== 1 || this.socket.bufferedAmount > MESSAGE_LIMIT + 257) throw new ConnectionError('The WebSocket is unavailable or its outgoing buffer is full')
    this.socket.send(typeof frame === 'string' ? frame : new Uint8Array(frame))
  }
  close(error: Error = new ConnectionError()): void {
    if (this.signal.aborted) return
    this.controller.abort(error)
    this.openReject(error); this.waiting?.reject(error); this.waiting = undefined
    this.inbox.length = 0; this.inboxBytes = 0
    for (const [type, listener] of this.listeners) this.socket.removeEventListener(type, listener)
    this.listeners.length = 0
    this.socket.close()
  }
}

/** Standard WebSocket bootstrap. */
export function webSocketChannel(url: string, factory?: WebSocketFactory): import('./transport.js').ChannelDriver {
  validateURL(url)
  const bootstrap = async (signal: AbortSignal) => {
    const socket = new SocketFrames((factory ?? ((value, protocol) => new WebSocket(value, protocol)))(url, 'seagull'))
    try { await socket.waitOpen(signal, 8000); return socket }
    catch (error) { socket.close(); throw error }
  }
  return {
    id:'ws', bootstrap,
    buffers: (ready, host) => ready.BufferProfile === 'ws' ? wsBuffers(host, bootstrap) : undefined,
  }
}
