import { createConnection } from 'node:net'
import type { Socket } from 'node:net'
import { HANDSHAKE_LIMIT, MESSAGE_LIMIT, utf8 } from '../../bytes.js'
import { ConnectionError, checkSignal } from '../../errors.js'
import type { Frame } from '../../channel/seagull/internal/socket.js'
import type { ChannelDriver, FrameChannel } from '../../channel/seagull/internal/transport.js'

/** Node stream adapter for transport.NewStream framing. */
class TCPFrames implements FrameChannel {
  private controller = new AbortController()
  readonly signal = this.controller.signal
  private iterator: AsyncIterator<Buffer>
  private chunk: Uint8Array = new Uint8Array()
  private reading = false
  private writes: Promise<void> = Promise.resolve()
  private pendingBytes = 0
  constructor(private socket: Socket) {
    this.iterator = socket[Symbol.asyncIterator]()
    socket.on('error', error => this.close(error))
    socket.on('close', () => this.close())
  }
  private async bytes(size: number): Promise<Uint8Array<ArrayBuffer>> {
    const result = new Uint8Array(size)
    let offset = 0
    while (offset < size) {
      checkSignal(this.signal)
      if (!this.chunk.length) {
        const next = await this.iterator.next()
        if (next.done) throw new ConnectionError('The TCP connection is closed')
        this.chunk = next.value
      }
      const count = Math.min(size - offset, this.chunk.length)
      result.set(this.chunk.subarray(0, count), offset)
      this.chunk = this.chunk.subarray(count)
      offset += count
    }
    return result
  }
  async read(): Promise<Frame> {
    checkSignal(this.signal)
    if (this.reading) throw new ConnectionError('Concurrent TCP reads are not allowed')
    this.reading = true
    try {
      const header = await this.bytes(5)
      const size = new DataView(header.buffer).getUint32(0)
      const kind = header[4]
      if ((kind !== 1 && kind !== 2) || size > (kind === 1 ? HANDSHAKE_LIMIT : MESSAGE_LIMIT + 257)) throw new ConnectionError('Invalid TCP frame')
      const payload = await this.bytes(size)
      return kind === 1 ? new TextDecoder('utf-8', {fatal:true}).decode(payload) : payload
    } catch (error) { this.close(error instanceof Error ? error : undefined); throw error }
    finally { this.reading = false }
  }
  async send(frame: string | Uint8Array): Promise<void> {
    checkSignal(this.signal)
    const payload = typeof frame === 'string' ? utf8(frame) : frame
    if (payload.length > (typeof frame === 'string' ? HANDSHAKE_LIMIT : MESSAGE_LIMIT + 257)) throw new ConnectionError('TCP frame exceeds the size limit')
    if (this.pendingBytes + payload.length + 5 > MESSAGE_LIMIT + 257) throw new ConnectionError('The outgoing TCP buffer is full')
    this.pendingBytes += payload.length + 5
    const bytes = Buffer.allocUnsafe(5 + payload.length)
    bytes.writeUInt32BE(payload.length, 0); bytes[4] = typeof frame === 'string' ? 1 : 2; bytes.set(payload, 5)
    const operation = this.writes.then(() => new Promise<void>((resolve, reject) => {
      if (this.signal.aborted) { reject(this.signal.reason); return }
      this.socket.write(bytes, error => error ? reject(error) : resolve())
    }))
    this.writes = operation.catch(() => {})
    return operation.finally(() => { this.pendingBytes -= bytes.length })
  }
  async writable(): Promise<void> { await this.writes; checkSignal(this.signal) }
  close(error: Error = new ConnectionError()): void {
    if (this.signal.aborted) return
    this.controller.abort(error); this.socket.destroy()
  }
}

/** Create a TCP bootstrap driver for Node.js. */
export function tcpTransport(host: string, port: number): ChannelDriver {
  if (!host || !Number.isInteger(port) || port < 1 || port > 65535) throw new Error('Invalid TCP address')
  return {id:'tcp', bootstrap(signal) {
    checkSignal(signal)
    return new Promise((resolve, reject) => {
      const socket = createConnection({host, port})
      const abort = () => { cleanup(); socket.destroy(); reject(signal.reason ?? new ConnectionError()) }
      const failure = (error: Error) => { cleanup(); socket.destroy(); reject(error) }
      const connected = () => { cleanup(); resolve(new TCPFrames(socket)) }
      const cleanup = () => { signal.removeEventListener('abort', abort); socket.removeListener('error', failure); socket.removeListener('connect', connected) }
      signal.addEventListener('abort', abort, {once:true}); socket.once('error', failure); socket.once('connect', connected)
    })
  }}
}
