import type { SeagullTransportConfig } from '../config.js'
import type { Frame } from './socket.js'
import { ConnectionError, checkSignal } from '../../../errors.js'
import { webSocketChannel } from './socket.js'
import { webRTCChannel } from './webrtc.js'
import type { CallOptions } from '../../../client.js'
import type { RpcEnvelope } from '../../../protocol.js'

/** An ordered channel that preserves message boundaries. close interrupts read and send. */
export interface FrameChannel {
  readonly signal: AbortSignal
  read(): Promise<Frame>
  send(frame: string | Uint8Array): Promise<void> | void
  close(error?: Error): void
  writable?(): Promise<void>
  openBuffer?(signal: AbortSignal): Promise<FrameChannel>
  onBuffer?(accept: (channel: FrameChannel) => void): void
  selectedRemoteCandidate?(): Promise<{address: string; port?: number; type?: string} | undefined>
}
export interface Signaler {
  receive(signal: AbortSignal): Promise<Uint8Array>
  send(data: Uint8Array): Promise<void>
  receiveCandidate(signal: AbortSignal): Promise<Uint8Array>
  sendCandidate(data: Uint8Array): Promise<void>
}
/** The driver leaves the handshake and encryption to the channel. */
/** The framework protects every raw buffer channel before calling attach. */
export interface BufferLane {
  sendBootstrap(message: RpcEnvelope): Promise<void>
  read(): Promise<RpcEnvelope>
}
export interface OpenedBuffer {
  socket: FrameChannel
  attach?(lane: BufferLane, signal: AbortSignal): Promise<void>
}
export interface BufferHost {
  readonly sessionID: string
  call(method: string, args: unknown, options: CallOptions): Promise<unknown>
  reverse(proof: unknown): Promise<void>
  trim(): { Freed: boolean }
}
export interface BufferDriver {
  open(signal: AbortSignal, proof?: unknown): Promise<OpenedBuffer>
  control(method: string, args: unknown): Promise<unknown> | undefined
}
export interface ChannelDriver {
  readonly id: string
  bootstrap?(signal: AbortSignal): Promise<FrameChannel>
  accept?(signal: AbortSignal, signaler: Signaler): Promise<FrameChannel>
  buffers?(ready: Record<string, unknown>, host: BufferHost): BufferDriver | undefined
}

/** A bounded queue of negotiation messages for one offer. */
export class SignalQueue {
  private items: Uint8Array[] = []
  private waiting: {resolve: (data: Uint8Array) => void; reject: (error: unknown) => void; signal: AbortSignal; abort: () => void} | undefined
  constructor(private readonly limit: number) {}
  push(data: Uint8Array): void {
    if (this.waiting) { const w = this.waiting; this.waiting = undefined; w.signal.removeEventListener('abort', w.abort); w.resolve(data.slice()); return }
    if (this.items.length >= this.limit) throw new ConnectionError('The signaling queue is full')
    this.items.push(data.slice())
  }
  receive(signal: AbortSignal): Promise<Uint8Array> {
    checkSignal(signal)
    const item = this.items.shift(); if (item) return Promise.resolve(item)
    if (this.waiting) return Promise.reject(new ConnectionError('Concurrent signaling reads are not allowed'))
    return new Promise((resolve, reject) => {
      const abort = () => { this.waiting = undefined; reject(signal.reason ?? new ConnectionError()) }
      this.waiting = {resolve, reject, signal, abort}; signal.addEventListener('abort', abort, {once:true})
    })
  }
}

/** Resolve explicit channels or the standard WS and optional WebRTC pair. */
export function resolveChannels(config: SeagullTransportConfig): readonly ChannelDriver[] {
  let drivers: ChannelDriver[]
  if (config.transports) {
    drivers = [...config.transports]
  } else {
    if (!config.url) throw new Error('A WebSocket URL is required')
    drivers = [webSocketChannel(config.url, config.webSocketFactory)]
    if (config.enableWebRTC !== false && typeof RTCPeerConnection !== 'undefined') {
      drivers.push(webRTCChannel(config.iceServers))
    }
  }
  if (!drivers.length || drivers.length > 16) throw new Error('Invalid transport drivers')
  const ids = new Set<string>()
  for (const driver of drivers) {
    if (!driver || typeof driver.id !== 'string' || !/^[a-zA-Z][a-zA-Z0-9_.-]{0,63}$/.test(driver.id) || ids.has(driver.id)) {
      throw new Error('Invalid transport drivers')
    }
    if ((driver.bootstrap !== undefined && typeof driver.bootstrap !== 'function') ||
        (driver.accept !== undefined && typeof driver.accept !== 'function') ||
        (driver.buffers !== undefined && typeof driver.buffers !== 'function') ||
        (!driver.bootstrap && !driver.accept)) {
      throw new Error('Invalid transport drivers')
    }
    ids.add(driver.id)
  }
  if (!drivers.some(driver => driver.bootstrap)) throw new Error('Invalid transport drivers')
  return Object.freeze(drivers)
}
