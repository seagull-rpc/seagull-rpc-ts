import { CONTROL_PREFIX } from '../../protocol.js'
import { noopChannelTelemetry } from '../telemetry.js'
import { waitFor } from '../../wait.js'
import { MAX_UINT64, boundedString, unbase64 } from '../../bytes.js'
import { ChannelNotSentError, ConnectionError, RpcError, rpcErrorData, TimeoutError, abortError, asError, checkSignal } from '../../errors.js'
import type { CallOptions } from '../../client.js'
import type { SeagullChannelConfig, SeagullConnectionConfig, SeagullTransportConfig } from './config.js'
import type { RpcEnvelope } from '../../protocol.js'
import type { ChannelMessage, ChannelSession, ChannelStream, RpcChannel, StreamOptions } from '../index.js'
import { seagullPeerDrivers } from './peer.js'
import { SeagullPeerRouter, peerPrefix } from './peer-router.js'
import { validateFormats } from './format-policy.js'
import { bootstrapSeagull, clearResumption } from './bootstrap.js'
import { SeagullSession } from './session.js'
import type { Carrier, SeagullHost } from './session.js'
import { resolveChannels } from './internal/transport.js'
import type { ChannelDriver, FrameChannel } from './internal/transport.js'
import { TransportPool } from './internal/transport-pool.js'
import { RotationTrust } from './internal/rotation.js'
import type { Lease } from '../../streams.js'

export type { CompressionMode, DictionaryStore, SeagullChannelConfig } from './config.js'
export type { ProtectionDriver, ProtectedChannel } from './internal/protection.js'
export type { WebSocketLike, WebSocketFactory } from './internal/socket.js'

class Queue<T> {
  private items: Array<{value:T; size:number}> = []
  private bytes = 0
  private waiting: {resolve:(value:T)=>void; reject:(reason:unknown)=>void; abort:()=>void; signal:AbortSignal} | undefined
  constructor(private maxItems: number, private maxBytes: number) {}
  push(value:T, size = 0): void {
    if (this.waiting) {
      const waiting = this.waiting; this.waiting = undefined
      waiting.signal.removeEventListener('abort', waiting.abort); waiting.resolve(value); return
    }
    if (this.items.length >= this.maxItems || this.bytes + size > this.maxBytes) throw new ConnectionError('The channel queue is full')
    this.items.push({value, size}); this.bytes += size
  }
  take(signal: AbortSignal): Promise<T> {
    checkSignal(signal)
    const item = this.items.shift()
    if (item) {this.bytes -= item.size; return Promise.resolve(item.value)}
    if (this.waiting) return Promise.reject(new Error('Concurrent channel reads are not allowed'))
    return new Promise((resolve, reject) => {
      const abort = () => {this.waiting = undefined; reject(signal.reason ?? new ConnectionError())}
      this.waiting = {resolve, reject, abort, signal}
      signal.addEventListener('abort', abort, {once:true})
    })
  }
  clear(dispose?: (value:T)=>void): void {
    for (const item of this.items) dispose?.(item.value)
    this.items.length = 0; this.bytes = 0
  }
}

interface InternalPending {carrier: Carrier; resolve:(value:unknown)=>void; reject:(error:unknown)=>void}
class LogicalSeagullSession extends SeagullSession implements ChannelSession {
  private messages = new Queue<ChannelMessage>(1024, 64 * 1024 * 1024 + 1)
  private incoming = new Queue<ChannelStream>(128, 0)
  private sent = new Map<bigint, Carrier>()
  private abandoned = new Map<bigint, Carrier>()
  private pending = new Map<bigint, InternalPending>()
  private internalID = MAX_UINT64
  private pool: TransportPool
  private peers: SeagullPeerRouter
  private readonly remoteCancel: boolean

  constructor(host: SeagullHost, boot: Awaited<ReturnType<typeof bootstrapSeagull>>) {
    super(boot.socket, boot.frames, boot.codec, boot.info, host)
    this.remoteCancel = boot.args.CancelRPC === true
    const config = {...host.config, ...(host.config.compressor ? {} : {compression:boot.info.compression as 'off' | 'zstd' | 'zstd-dict'})}
    this.pool = new TransportPool(config, boot.info.sessionID, this.signal,
      (method, args, options) => this.call(method, args, options), () => this.activeSocket,
      () => this.activeDictionary(), host.trust,
      async (proof, socket) => {
        const lease = await this.pool.acquire({}, proof, socket, undefined, true)
        void this.routeIncoming(lease).catch(() => lease.release(false))
      },
      undefined, boot.driver, boot.args)
    this.peers = new SeagullPeerRouter(config, boot.info.sessionID, this.signal,
      (method, args, options) => this.call(method, args, options), options => this.pool.acquire(options),
      () => this.info.activeTransport, seagullPeerDrivers(config), stream => this.incoming.push(stream))
    if (!this.pool.available) throw new ConnectionError('The channel does not support bidirectional streams')
    this.pool.bind(boot.socket)
    this.start(boot.args.Dictionary)
  }
  protected onCarrier(socket: FrameChannel): void { this.pool.bind(socket) }
  protected rejectRoute(id: string, error: Error): void {
    for (const [key, pending] of this.pending) if (pending.carrier.id === id) {this.pending.delete(key); pending.reject(error)}
    for (const [key, carrier] of this.sent) if (carrier.id === id) {
      this.sent.delete(key); this.abandoned.delete(key)
      try { this.messages.push({kind:'failure', requestID:key, error}) } catch { this.close(error); return }
    }
  }
  protected hasPending(id: string): boolean {
    return [...this.pending.values()].some(p => p.carrier.id === id) || [...this.sent.values()].some(c => c.id === id)
  }
  protected closePending(error: Error): void {
    for (const pending of this.pending.values()) pending.reject(error)
    this.pending.clear(); this.sent.clear(); this.abandoned.clear()
    this.messages.clear(); this.incoming.clear(stream => stream.close())
  }
  protected onLost(): void {}
  protected dispatch(message: RpcEnvelope, carrier: Carrier, size: number): void {
    if (message.fn?.startsWith((CONTROL_PREFIX + 'driver.'))) {
      const handled = message.fn.startsWith(peerPrefix) ? this.peers.control(message.fn, message.args) : this.pool.control(message.fn, message.args)
      if (handled && message.id) {
        const id = message.id
        void handled.then(result => this.sendOn(carrier, {id, result, error:null}),
          error => this.sendOn(carrier, {id, error:rpcErrorData(error)})).catch(error => this.lostCarrier(carrier, asError(error)))
        return
      }
    }
    if (!message.fn && message.id) {
      const pending = this.pending.get(message.id)
      if (pending && pending.carrier === carrier) {
        if (message.reset !== undefined) throw new Error('Invalid reset on an internal call')
        if (message.error) pending.reject(new RpcError(message.error.Code, message.error.Msg, message.error.Field, message.error.ErrorID)); else pending.resolve(message.result)
        this.maybeDrain(); return
      }
      if (this.sent.get(message.id) !== carrier) return
      this.sent.delete(message.id); this.abandoned.delete(message.id); this.maybeDrain()
    }
    if (!message.fn) { this.messages.push(message, size); return }
    this.messages.push({kind:'delivery', message, origin:carrier.socket.signal,
      ...(message.id ? {reply:(response:RpcEnvelope) => this.reply(carrier, response)} : {})}, size)
  }
  private async reply(carrier: Carrier, message: RpcEnvelope): Promise<void> {
    if (this.signal.aborted || carrier.socket.signal.aborted) return
    try { await this.sendOn(carrier, message) }
    catch (error) { this.lostCarrier(carrier, asError(error)) }
  }
  private sendOn(carrier: Carrier, message: RpcEnvelope, signal?: AbortSignal): Promise<void> {
    checkSignal(this.signal); checkSignal(carrier.socket.signal); checkSignal(signal)
    this.recordMessage('send', message, carrier)
    checkSignal(this.signal); checkSignal(carrier.socket.signal); checkSignal(signal)
    const bytes = carrier.codec.encode(message)
    return this.sendBytes(carrier, bytes, () => !signal?.aborted).then(sent => {
      if (!sent) throw new ChannelNotSentError(signal?.reason ?? abortError())
      checkSignal(signal)
    })
  }
  send(message: RpcEnvelope, signal?: AbortSignal): Promise<void> {
    checkSignal(signal); checkSignal(this.signal)
    const carrier = this.active
    if (message.fn && message.id) {
      if (this.pending.has(message.id) || this.sent.has(message.id)) throw new Error('Duplicate RPC ID')
      this.sent.set(message.id, carrier)
    }
    try {
      return this.sendOn(carrier, message, signal).catch(error => {
        if (message.fn && message.id && (error instanceof ChannelNotSentError || !signal?.aborted)) {this.sent.delete(message.id); this.abandoned.delete(message.id); this.maybeDrain()}
        throw error
      })
    } catch (error) {
      if (message.fn && message.id) {this.sent.delete(message.id); this.maybeDrain()}
      throw error instanceof ChannelNotSentError ? error : new ChannelNotSentError(error)
    }
  }
  receive(signal: AbortSignal): Promise<ChannelMessage> { return this.messages.take(AbortSignal.any([signal, this.signal])) }
  protected sendControl(args: Record<string, unknown>): Promise<void> {
    return this.send({fn:(CONTROL_PREFIX + 'route'), args, error:null})
  }
  call<T>(method: string, args: unknown, options: CallOptions, onSent?: () => void): Promise<T> {
    checkSignal(options.signal); checkSignal(this.signal)
    while (this.sent.has(this.internalID) || this.pending.has(this.internalID)) this.internalID--
    if (this.internalID < (1n << 63n)) throw new Error('Internal RPC IDs exhausted')
    const id = this.internalID--, carrier = this.active
    const telemetry = this.owner.config.telemetry
    const measured = telemetry && telemetry !== noopChannelTelemetry && /^(?:dictionary|speedtest)\.[a-z]+$/.test(method.slice(CONTROL_PREFIX.length))
    const started = measured ? performance.now() : 0
    const timeout = options.timeoutMs ?? 30000
    const cancellable = method === CONTROL_PREFIX + 'dictionary.get' || method === CONTROL_PREFIX + 'dictionary.use'
    return new Promise<T>((resolve, reject) => {
      const delivery = new AbortController()
      const signal = options.signal ? AbortSignal.any([delivery.signal, options.signal]) : delivery.signal
      let sending: Promise<void> | undefined
      const finish = (error?: unknown, value?: unknown) => {
        if (!this.pending.delete(id)) return
        clearTimeout(timer); options.signal?.removeEventListener('abort', abort); this.maybeDrain()
        delivery.abort()
        if (measured) {
          try { telemetry.record({name:'rpc.client', durationMs:performance.now()-started, attributes:{method, outcome:error === undefined ? 'success' : 'error'}}) }
          catch { /* Observers cannot affect the channel. */ }
        }
        if (error !== undefined) reject(error); else resolve(value as T)
      }
      const cancel = (error: unknown) => {
        if (!this.pending.has(id)) return
        finish(error)
        if (this.remoteCancel && cancellable && sending) {
          void sending.catch(() => {}).then(() => this.sendOn(carrier, {fn:CONTROL_PREFIX + 'cancel', args:{ID:id, Stream:false}, error:null})).catch(() => {})
        }
      }
      const abort = () => cancel(options.signal?.reason ?? new ConnectionError())
      let timer = setTimeout(() => cancel(new TimeoutError()), timeout)
      this.pending.set(id, {carrier, resolve:value => finish(undefined, value), reject:error => finish(error)})
      options.signal?.addEventListener('abort', abort, {once:true})
      try {
        sending = this.sendOn(carrier, {id, fn:method, args, error:null, ...(cancellable ? {budget_us:timeout*1000} : {})}, signal)
        void sending.then(() => {
          if (this.pending.has(id) && onSent) { clearTimeout(timer); timer = setTimeout(() => cancel(new TimeoutError()), timeout); onSent() }
        }, finish)
      } catch (error) { finish(error) }
    })
  }
  private stream(lease: Lease): ChannelStream {
    let closed = false
    return {
      signal:lease.lane.socket.signal,
      send:message => lease.lane.send(message),
      receive:() => lease.lane.read(),
      close:reuse => {if (!closed) {closed = true; lease.release(reuse === true)}},
    }
  }
  private async routeIncoming(lease: Lease): Promise<void> {
    const first = await waitFor(lease.lane.read(), this.signal, 15000)
    if (first.fn === peerPrefix + 'incoming' && first.id === 1n) {
      await this.peers.incoming(lease, first.args)
      return
    }
    const channel = this.stream(lease)
    let initial: RpcEnvelope | undefined = first
    this.incoming.push({...channel, receive:() => {
      if (initial) {const value = initial; initial = undefined; return Promise.resolve(value)}
      return channel.receive()
    }})
  }
  async openStream(options: StreamOptions): Promise<ChannelStream> {
    checkSignal(options.signal)
    if (options.peer) return this.peers.open(options.peer.target, options.peer.method, options.signal)
    return this.stream(await this.pool.acquire({signal:options.signal}))
  }
  acceptStream(signal: AbortSignal): Promise<ChannelStream> { return this.incoming.take(AbortSignal.any([signal, this.signal])) }
  async cancel(id: bigint, stream: boolean): Promise<void> {
    const carrier = stream ? this.active : this.sent.get(id)
    if (!carrier) return
    if (!stream) {
      if ([...this.abandoned.values()].filter(value => value === carrier).length >= 1024) { this.lostCarrier(carrier, new ConnectionError('Too many unanswered requests')); return }
      this.abandoned.set(id, carrier)
    }
    if (this.remoteCancel && !this.signal.aborted && !carrier.socket.signal.aborted) await this.sendOn(carrier, {fn:(CONTROL_PREFIX + 'cancel'), args:{ID:id, Stream:stream}, error:null})
    this.maybeDrain()
  }
}

/** Standard WebSocket bootstrap with server-directed WebRTC migration. */
export class SeagullChannel implements RpcChannel {
  private readonly options: Readonly<SeagullTransportConfig>
  private readonly transports: readonly ChannelDriver[]
  private readonly trust: RotationTrust | undefined
  private readonly closed = new AbortController()
  private readonly sessions = new Set<ChannelSession>()

  constructor(options: SeagullChannelConfig) {
    validateFormats(options)
    if (options.maxStreamConnections !== undefined && (!Number.isSafeInteger(options.maxStreamConnections) || options.maxStreamConnections < 1)) throw new Error('Invalid stream limit')
    for (const value of [options.peerTimeoutMs, options.streamIdleMs]) {
      if (value !== undefined && (!Number.isSafeInteger(value) || value < 1 || value > 2147483647)) throw new Error('Invalid Seagull channel timeout')
    }
    if (options.serverKeyID) boundedString(options.serverKeyID)
    const peerDrivers = (options as SeagullTransportConfig).peerDrivers
    if (peerDrivers && (peerDrivers.length > 16 || peerDrivers.some(d => !d.id || d.id.length > 64 || d.id.trim() !== d.id || /^(wss?|websockets?|relay)$/i.test(d.id)) || new Set(peerDrivers.map(d => d.id)).size !== peerDrivers.length)) throw new Error('Invalid peer drivers')
    const key = typeof options.serverPublicKey === 'string' ? unbase64(options.serverPublicKey, 32) : options.serverPublicKey
    if (key && key.length !== 32) throw new Error('The pinned Ed25519 key must contain 32 bytes')
    const pq = typeof options.serverMLDSAPublicKey === 'string' ? unbase64(options.serverMLDSAPublicKey, 1952) : options.serverMLDSAPublicKey
    if (pq && pq.length !== 1952) throw new Error('The pinned ML-DSA key must contain 1952 bytes')
    this.options = Object.freeze({...options, ...(key ? {serverPublicKey:Uint8Array.from(key)} : {}), ...(pq ? {serverMLDSAPublicKey:Uint8Array.from(pq)} : {})})
    this.transports = resolveChannels(this.options)
    this.trust = key ? new RotationTrust(key) : undefined
  }
  async clearResumption(): Promise<void> { await clearResumption(this.options) }
  close(): void {
    if (this.closed.signal.aborted) return
    this.closed.abort(new ConnectionError('The channel is closed'))
    for (const session of this.sessions) session.close()
    this.sessions.clear()
  }
  async connect(options: Parameters<RpcChannel['connect']>[0]): Promise<ChannelSession> {
    const config: SeagullConnectionConfig = {
      ...this.options,
      credentials: options.credentials,
      telemetry: options.telemetry,
      logger: options.logger,
      ...(options.onSession ? { onSession: options.onSession } : {}),
    }
    const signal = AbortSignal.any([options.signal, this.closed.signal])
    checkSignal(signal)
    const boot = await bootstrapSeagull(config, this.transports, this.trust, signal)
    try {
      checkSignal(signal)
      const session = new LogicalSeagullSession({config, transports:this.transports, trust:this.trust}, boot)
      this.sessions.add(session)
      session.signal.addEventListener('abort', () => this.sessions.delete(session), {once:true})
      return session
    }
    catch (error) { boot.socket.close(); boot.frames.close?.(); boot.codec.close(); throw error }
  }
}
