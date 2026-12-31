import { CONTROL_PREFIX } from '../../protocol.js'
import { sha256 } from '@noble/hashes/sha2.js'
import { boundedString, HANDSHAKE_LIMIT, MESSAGE_LIMIT, hex, integer, record } from '../../bytes.js'
import { ChannelNotSentError, ConnectionError, TimeoutError, asError, checkSignal } from '../../errors.js'
import type { CallOptions } from '../../client.js'
import type { ChannelStats, SessionInfo } from '../index.js'
import type { SeagullConnectionConfig } from './config.js'
import type { RpcEnvelope } from '../../protocol.js'
import { WireCodec } from '../../wire.js'
import { confirmFormats } from './format-policy.js'
import { channelTelemetry, noopChannelTelemetry } from '../telemetry.js'
import type { ChannelTelemetry } from '../telemetry.js'
import { channelLogger } from '../logger.js'
import type { ChannelLogger } from '../logger.js'
import { validTraceparent } from '../../trace.js'
import { protect } from './internal/protection.js'
import type { ProtectedChannel } from './internal/protection.js'
import { waitFor } from '../../wait.js'
import { SignalQueue } from './internal/transport.js'
import type { ChannelDriver, FrameChannel, Signaler } from './internal/transport.js'
import type { RotationTrust } from './internal/rotation.js'

export interface MutableSessionInfo extends SessionInfo {
  channelID: string
  activeTransport: string
  compression: string
  dictionaryHash: string
  resumed: boolean
  wsServerIP?: string
  webRTCServerIP?: string
  webRTCServerPort?: number
  webRTCServerCandidateType?: string
}
export interface Carrier {
  id: string
  profile: string
  socket: FrameChannel
  frames: ProtectedChannel
  codec: WireCodec
}
interface RTCOffer {
  id: string
  epoch: bigint
  secret: Uint8Array
  abort: AbortController
  close?: () => void
  committed: boolean
  driver: ChannelDriver
  signals: SignalQueue
  candidates: SignalQueue
}

const DICTIONARY_GET = (CONTROL_PREFIX + 'dictionary.get')
const DICTIONARY_USE = (CONTROL_PREFIX + 'dictionary.use')
const DICTIONARY_LIMIT = 1024 * 1024
const SPEED_DOWNLOAD = (CONTROL_PREFIX + 'speedtest.download')
function observe<T>(handler: ((event: T) => void) | undefined, event: T): void { try { handler?.(event) } catch { /* observer isolation */ } }

export interface SeagullHost {
  readonly config: Readonly<SeagullConnectionConfig>
  readonly transports: readonly ChannelDriver[]
  readonly trust: RotationTrust | undefined
}

/** Seagull logical channel owns physical sessions, migration and protection. */
export abstract class SeagullSession {
  readonly signal: AbortSignal
  readonly info: SessionInfo
  protected controller = new AbortController()
  protected telemetry: ChannelTelemetry
  protected telemetryEnabled: boolean
  protected logger: ChannelLogger
  protected outgoing: Promise<unknown> = Promise.resolve()
  protected queuedBytes = 0
  protected active: Carrier
  protected channels = new Map<string, Carrier>()
  protected offer: RTCOffer | undefined
  protected epoch = 0n
  protected uploadHolds = 0
  protected drained = new Set<string>()
  protected healthTimer: ReturnType<typeof setTimeout> | undefined
  protected healthAbort: AbortController | undefined
  protected fallbackTimer: ReturnType<typeof setTimeout> | undefined
  protected dictionaryLoads = new Map<string, Promise<Uint8Array>>()
  constructor(socket: FrameChannel, frames: ProtectedChannel, codec: WireCodec, private readonly details: MutableSessionInfo, protected owner: SeagullHost) {
    this.info = Object.freeze({
      sessionID: details.sessionID,
      get channelID() { return details.channelID },
      get activeTransport() { return details.activeTransport },
      ...(details.role === undefined ? {} : {role: details.role}),
    })
    this.signal = this.controller.signal
    this.telemetry = channelTelemetry(owner.config.telemetry)
    this.telemetryEnabled = this.telemetry !== noopChannelTelemetry
    this.logger = channelLogger(owner.config.logger)
    this.active = {id:details.channelID, profile:details.activeTransport, socket, frames, codec}
    this.channels.set(details.channelID, this.active)
    const bootstrap = this.active
    socket.signal.addEventListener('abort', () => this.lostCarrier(bootstrap, asError(socket.signal.reason)), {once:true})
  }
  get activeSocket(): FrameChannel { return this.active.socket }
  activeDictionary(): Uint8Array | undefined { return this.active.codec.compression.dictionaryBytes() }
  abstract call<T>(method: string, args: unknown, options: CallOptions, onSent?: () => void): Promise<T>
  abstract send(message: RpcEnvelope, signal?: AbortSignal): Promise<void>
  protected abstract sendControl(args: Record<string, unknown>): Promise<void>
  protected abstract dispatch(message: RpcEnvelope, carrier: Carrier, size: number): void
  protected abstract rejectRoute(id: string, error: Error): void
  protected abstract hasPending(id: string): boolean
  protected abstract closePending(error: Error): void
  protected abstract onLost(): void
  protected abstract onCarrier(socket: FrameChannel): void
  start(dictionaryInfo?: unknown): void {
    this.startReader(this.active)
    void this.syncDictionary(this.active, dictionaryInfo)
  }
  /** The background exchange runs outside the connection deadline and leaves the ordinary RPC queue available. */
  protected async syncDictionary(carrier: Carrier, raw: unknown): Promise<void> {
    const store = this.owner.config.dictionaryStore
    if (this.details.compression !== 'zstd-dict' || raw === undefined || raw === null) return
    try {
      const info = record(raw), hash = boundedString(info.Hash, 64)
      const size = Number(integer(info.Size, 1n, BigInt(DICTIONARY_LIMIT)))
      if (!/^[a-f0-9]{64}$/.test(hash)) throw new Error('Invalid server dictionary hash')
      const signal = AbortSignal.any([this.signal, AbortSignal.timeout(30000)])
      if (carrier.codec.compression.hash === hash) return
      let pending = this.dictionaryLoads.get(hash)
      if (!pending) {
        pending = (async () => {
          let data: Uint8Array | undefined
          if (store) try { data = await waitFor(store.load(hash, signal), signal) } catch { checkSignal(signal) }
          const valid = (value: unknown): value is Uint8Array => value instanceof Uint8Array && value.length === size && hex(sha256(value)) === hash
          if (valid(data)) return Uint8Array.from(data)
          const result = record(await this.call(DICTIONARY_GET, {Hash: hash}, {signal}))
          if (!valid(result.Data)) throw new Error('The received dictionary does not match the server hash')
          data = Uint8Array.from(result.Data)
          const validated = await WireCodec.create(data, this.owner.config.wasmURL)
          validated.close()
          checkSignal(signal)
          // The store receives a copy of the bytes. A write failure does not stop the current session.
          if (store) try { await waitFor(store.save(hash, Uint8Array.from(data), signal), signal) } catch { checkSignal(signal) }
          return data
        })()
        this.dictionaryLoads.set(hash, pending)
        void pending.catch(() => { if (this.dictionaryLoads.get(hash) === pending) this.dictionaryLoads.delete(hash) })
      }
      const data = await waitFor(pending, signal)
      const current = () => !signal.aborted && !carrier.socket.signal.aborted && this.channels.get(carrier.id) === carrier
      if (!current()) return
      await carrier.codec.prepareDictionary(data, this.owner.config.wasmURL)
      if (!current()) return
      await this.call(DICTIONARY_USE, {Hash: hash, ChannelID: carrier.id}, {signal})
      if (!current()) return
      carrier.codec.activateDictionary(hash)
      if (this.active === carrier) this.emitTransport()
    } catch { /* Ordinary RPC calls keep using the previous compression mode. */ }
  }
  get connected(): boolean { return !this.signal.aborted && !this.active.socket.signal.aborted }
  statistics(): ChannelStats {
    const {activeTransport: transport, compression, dictionaryHash, resumed,
      wsServerIP, webRTCServerIP, webRTCServerPort, webRTCServerCandidateType} = this.details
    return {
      transport, carriers: this.channels.size, compression, dictionaryHash, resumed,
      ...(wsServerIP === undefined ? {} : {wsServerIP}),
      ...(webRTCServerIP === undefined ? {} : {webRTCServerIP}),
      ...(webRTCServerPort === undefined ? {} : {webRTCServerPort}),
      ...(webRTCServerCandidateType === undefined ? {} : {webRTCServerCandidateType}),
    }
  }
  protected stopHealth(error = new ConnectionError('The WebRTC health check was canceled')): void {
    clearTimeout(this.healthTimer); this.healthTimer = undefined
    const previous = this.healthAbort
    this.healthAbort = undefined
    previous?.abort(error)
  }
  protected startHealth(carrier: Carrier): void {
    this.stopHealth()
    if (carrier.profile !== 'webrtc') return
    const controller = new AbortController()
    this.healthAbort = controller
    const current = () => !controller.signal.aborted && !this.signal.aborted &&
      this.active === carrier && this.channels.get(carrier.id) === carrier
    const probe = async () => {
      if (!current()) return
      let sent = false
      try {
        // The existing authenticated control checks both directions without calling application RPCs.
        // Even an RpcError, such as a quota error, is a correlated response from a live peer.
        await this.call(SPEED_DOWNLOAD, {Size: 1}, {signal: controller.signal, timeoutMs: 10000}, () => { sent = true })
      } catch (error) {
        // Queueing or backpressure before sending does not establish that the peer disconnected.
        if (current() && sent && error instanceof TimeoutError) {
          this.lostCarrier(carrier, new ConnectionError('WebRTC did not answer the health check within 10 seconds'))
        }
      } finally {
        if (current()) this.healthTimer = setTimeout(() => { void probe() }, 5000)
      }
    }
    this.healthTimer = setTimeout(() => { void probe() }, 5000)
  }
  hold(): () => void {
    checkSignal(this.signal)
    this.uploadHolds++
    let released = false
    return () => {
      if (released) return
      released = true; this.uploadHolds--
      this.maybeCommit(); this.maybeDrain()
    }
  }
  protected startReader(carrier: Carrier): void {
    if (carrier.socket.signal.aborted) { this.lostCarrier(carrier, asError(carrier.socket.signal.reason)); return }
    void this.readLoop(carrier).catch(error => this.lostCarrier(carrier, asError(error)))
    carrier.socket.signal.addEventListener('abort', () => this.lostCarrier(carrier, asError(carrier.socket.signal.reason)), { once: true })
  }
  protected lostCarrier(carrier: Carrier | undefined, error: Error): void {
    if (!carrier || this.signal.aborted || this.channels.get(carrier.id) !== carrier) return
    this.channels.delete(carrier.id)
    if (this.active === carrier) this.stopHealth(error)
    carrier.socket.close(error); carrier.codec.close(); carrier.frames.close?.()
    this.rejectRoute(carrier.id, error)
    if (this.offer?.id === carrier.id) { this.offer.abort.abort(error); this.offer.close?.(); this.offer.secret.fill(0); this.offer = undefined }
    if (!this.channels.size) { this.close(error); return }
    // Go server decides fallback and announces it on the surviving channel.
    if (this.active === carrier) {
      clearTimeout(this.fallbackTimer)
      this.fallbackTimer = setTimeout(() => {
        if (!this.signal.aborted && this.active === carrier) this.close(error)
      }, 5000)
    }
  }
  protected async readLoop(carrier: Carrier): Promise<void> {
    while (!this.signal.aborted && !carrier.socket.signal.aborted) {
      const frame = await carrier.socket.read()
      if (this.signal.aborted || carrier.socket.signal.aborted || this.channels.get(carrier.id) !== carrier) return
      if (typeof frame === 'string') throw new Error('RPC requires a binary frame')
      const plaintext = await carrier.frames.open(frame)
      const message = carrier.codec.decode(plaintext)
      if (this.signal.aborted || carrier.socket.signal.aborted || this.channels.get(carrier.id) !== carrier) return
      this.recordMessage('receive', message, carrier)
      if (message.fn === (CONTROL_PREFIX + 'route')) this.control(record(message.args), carrier)
      else this.dispatch(message, carrier, plaintext.length)
    }
  }
  protected control(raw: Record<string, unknown>, incoming: Carrier): void {
    const kind = boundedString(raw.Kind), id = boundedString(raw.ChannelID), epoch = integer(raw.Epoch, 1n)
    if (this.telemetryEnabled) {
      const safeKind = ['prepare', 'fallback', 'drained', 'ice-candidate', 'signal', 'commit', 'active', 'failed'].includes(kind) ? kind : 'other'
      this.telemetry.record({name:'channel.control', attributes:{kind:safeKind, transport:incoming.profile}})
    }
    if (kind === 'prepare') {
      const driver = this.owner.transports.find(d => d.id === raw.Profile && d.accept)
      if (this.offer || this.channels.has(id) || epoch <= this.epoch || !driver || !(raw.Secret instanceof Uint8Array) || raw.Secret.length !== 32) {
        void this.sendControl({Kind: 'failed', ChannelID: id, Epoch: epoch}).catch(() => {})
        return
      }
      this.epoch = epoch
      const offer: RTCOffer = { id, epoch, secret: Uint8Array.from(raw.Secret), abort: new AbortController(), committed: false, driver, signals: new SignalQueue(4), candidates: new SignalQueue(128) }
      this.offer = offer
      void this.acceptOffer(offer).catch(() => {
        if (this.offer !== offer || offer.abort.signal.aborted) return
        this.logger.log({level:'warn', message:'Channel upgrade failed', attributes:{transport:offer.driver.id}})
        this.failOffer(offer)
      })
      return
    }
    if (kind === 'fallback' && epoch > this.epoch && this.channels.has(id)) {
      if (this.channels.get(id) !== incoming || incoming.socket.signal.aborted) return
      clearTimeout(this.fallbackTimer); this.fallbackTimer = undefined
      this.epoch = epoch
      this.active = this.channels.get(id)!
      this.startHealth(this.active)
      this.details.channelID = id; this.details.activeTransport = this.active.profile
      this.emitTransport()
      void this.sendControl({Kind: 'fallback-ready', ChannelID: id, Epoch: epoch}).catch(() => {})
      return
    }
    if (kind === 'drained') { this.maybeDrain(); return }
    const offer = this.offer
    if (!offer || offer.id !== id || offer.epoch !== epoch) return
    if (kind === 'ice-candidate' || kind === 'signal') {
      if (!(raw.Data instanceof Uint8Array) || raw.Data.length === 0 || raw.Data.length > (kind === 'signal' ? HANDSHAKE_LIMIT : 4096)) { this.failOffer(offer); return }
      try { (kind === 'signal' ? offer.signals : offer.candidates).push(raw.Data) } catch { this.failOffer(offer) }
    } else if (kind === 'commit') {
      offer.committed = true
      this.maybeCommit()
    } else if (kind === 'active') {
      const candidate = this.channels.get(id)
      if (!candidate || incoming !== candidate) { this.failOffer(offer); return }
      this.active = candidate
      this.startHealth(candidate)
      this.details.channelID = id; this.details.activeTransport = candidate.profile
      this.offer = undefined; offer.secret.fill(0)
      this.emitTransport(); this.maybeDrain()
      void this.readSelectedICECandidate(candidate)
    } else if (kind === 'failed') {
      this.failOffer(offer)
    }
  }
  protected async readSelectedICECandidate(carrier: Carrier): Promise<void> {
    if (carrier.profile !== 'webrtc') return
    const rtc = carrier.socket as FrameChannel & { selectedRemoteCandidate?: () => Promise<{address: string; port?: number; type?: string} | undefined> }
    if (typeof rtc.selectedRemoteCandidate !== 'function') return
    for (let attempt = 0; attempt < 20; attempt++) {
      if (this.signal.aborted || this.active !== carrier || carrier.socket.signal.aborted) return
      try {
        const candidate = await rtc.selectedRemoteCandidate()
        if (this.signal.aborted || this.active !== carrier || carrier.socket.signal.aborted || this.channels.get(carrier.id) !== carrier) return
        if (candidate) {
          this.details.webRTCServerIP = candidate.address
          if (candidate.port !== undefined) this.details.webRTCServerPort = candidate.port
          if (candidate.type) this.details.webRTCServerCandidateType = candidate.type
          this.emitTransport()
          return
        }
      } catch { /* Some browsers temporarily do not expose ICE stats. */ }
      await new Promise<void>(resolve => setTimeout(resolve, 250))
    }
  }
  protected emitTransport(): void {
    this.details.dictionaryHash = this.active.codec.compression.hash
    observe(this.owner.config.onSession, this.info)
  }
  protected failOffer(offer: RTCOffer): void {
    if (this.offer !== offer) return
    this.offer = undefined
    offer.abort.abort(new ConnectionError('Transport migration failed')); offer.secret.fill(0)
    const candidate = this.channels.get(offer.id)
    if (candidate) this.lostCarrier(candidate, new ConnectionError('Transport migration failed'))
    offer.close?.()
    void this.sendControl({Kind: 'failed', ChannelID: offer.id, Epoch: offer.epoch}).catch(() => {})
  }
  protected maybeCommit(): void {
    const offer = this.offer
    if (!offer || !offer.committed || this.uploadHolds !== 0 || !this.channels.has(offer.id)) return
    offer.committed = false
    void this.sendControl({Kind: 'committed', ChannelID: offer.id, Epoch: offer.epoch}).catch(() => this.failOffer(offer))
  }
  protected maybeDrain(): void {
    if (this.uploadHolds || !this.connected) return
    for (const carrier of this.channels.values()) {
      if (carrier === this.active || this.drained.has(carrier.id)) continue
      if (this.hasPending(carrier.id)) continue
      this.drained.add(carrier.id)
      void this.sendControl({Kind: 'drained', ChannelID: carrier.id, Epoch: this.epoch}).catch(() => {})
    }
  }
  protected async acceptOffer(offer: RTCOffer): Promise<void> {
    const send = async (kind: string, data: Uint8Array) => {
      if (!(data instanceof Uint8Array) || !data.length || data.length > (kind === 'signal' ? HANDSHAKE_LIMIT : 4096)) throw new Error('Invalid signaling data')
      if (this.offer !== offer) return
      if (offer.abort.signal.aborted) throw new ConnectionError('Transport migration was canceled')
      await this.sendControl({Kind: kind, ChannelID: offer.id, Epoch: offer.epoch, Data: data})
    }
    const signaler: Signaler = {
      receive: signal => offer.signals.receive(AbortSignal.any([signal, offer.abort.signal])),
      receiveCandidate: signal => offer.candidates.receive(AbortSignal.any([signal, offer.abort.signal])),
      send: data => send('signal', data),
      sendCandidate: data => send('ice-candidate', data),
    }
    const pending = offer.driver.accept!(offer.abort.signal, signaler)
    let socket: FrameChannel
    try { socket = await waitFor(pending, offer.abort.signal) }
    catch (error) { void pending.then(channel => channel.close(), () => {}); throw error }
    if (this.offer !== offer) { socket.close(); return }
    offer.close = () => socket.close()
    socket.signal.addEventListener('abort', () => offer.abort.abort(socket.signal.reason), {once:true})
    let offered: WireCodec | undefined, selected: WireCodec | undefined
    let protectedChannel: ProtectedChannel | undefined
    try {
      const formats = {serializer: this.owner.config.serializer, compressor: this.owner.config.compressor}
      const enabled = this.details.compression !== 'off'
      offered = await WireCodec.forChannel(offer.abort.signal, this.owner.config.wasmURL, enabled, this.owner.config.protection ? undefined : this.activeDictionary(), formats)
      const result = await protect(this.owner.config, socket, offer.abort.signal, offered.compression.hash, this.owner.trust)
      const frames = protectedChannel = result.frames
      selected = result.selected === offered.compression.hash ? offered : await WireCodec.forChannel(offer.abort.signal, this.owner.config.wasmURL, enabled, undefined, formats)
      const proof = selected.encode({fn: (CONTROL_PREFIX + 'attach'), args: {SessionID: this.info.sessionID, Secret: offer.secret}, error: null})
      await socket.send(await frames.seal(proof))
      const reply = await waitFor(socket.read(), offer.abort.signal)
      if (typeof reply === 'string') throw new Error('WebRTC attach requires binary reply')
      const attached = selected.decode(await frames.open(reply), HANDSHAKE_LIMIT)
      if (attached.fn !== (CONTROL_PREFIX + 'attached') || attached.error !== null) throw new Error('Invalid Seagull RPC WebRTC attach proof')
      const attachment = record(attached.args)
      confirmFormats(this.owner.config, attachment, this.details.compression)
      if (this.offer !== offer) throw new ConnectionError('WebRTC migration expired')
      this.onCarrier(socket)
      const candidate: Carrier = {id: offer.id, profile: offer.driver.id, socket, frames, codec: selected}
      this.channels.set(offer.id, candidate)
      protectedChannel = undefined
      if (offered === selected) offered = undefined
      selected = undefined
      this.startReader(candidate)
      void this.syncDictionary(candidate, attachment.Dictionary)
      await this.sendControl({Kind: 'attached', ChannelID: offer.id, Epoch: offer.epoch})
    } finally {
      protectedChannel?.close?.(); selected?.close(); offered?.close()
    }
  }
  protected recordMessage(direction: string, message: RpcEnvelope, carrier: Carrier): void {
    if (!this.telemetryEnabled) return
    const trace = message.traceparent
    const validTrace = trace !== undefined && validTraceparent(trace)
    this.telemetry.record({name:'channel.message',
      ...(message.error?.ErrorID ? {errorID:message.error.ErrorID} : {}),
      ...(validTrace ? {traceparent:trace} : {}),
      ...(validTrace && message.tracestate ? {tracestate:message.tracestate} : {}),
      attributes:{direction, transport:carrier.profile}})
  }
  protected sendBytes(carrier: Carrier, bytes: Uint8Array, valid: () => boolean): Promise<boolean> {
    if (this.queuedBytes + bytes.length > MESSAGE_LIMIT + 1) return Promise.reject(new ChannelNotSentError(new Error('The outgoing RPC queue exceeds the limit')))
    this.queuedBytes += bytes.length
    const job = this.outgoing.then(async () => {
      try {checkSignal(this.signal); checkSignal(carrier.socket.signal)} catch (error) {throw new ChannelNotSentError(error)}
      if (!valid()) return false
      const sealed = await carrier.frames.seal(bytes)
      try {checkSignal(this.signal)} catch (error) {throw new ChannelNotSentError(error)}
      if (!valid()) return false
      await carrier.socket.send(sealed)
      return true
    }).finally(() => { this.queuedBytes -= bytes.length })
    this.outgoing = job.then(() => {}, error => {
      if (!(error instanceof ChannelNotSentError) && !this.signal.aborted) this.lostCarrier(carrier, asError(error))
    })
    return job
  }
  close(error = new ConnectionError()): void {
    if (this.signal.aborted) return
    this.controller.abort(error)
    clearTimeout(this.fallbackTimer); this.fallbackTimer = undefined
    this.stopHealth(error)
    this.offer?.abort.abort(error); this.offer?.close?.(); this.offer?.secret.fill(0)
    this.closePending(error)
    for (const carrier of this.channels.values()) {carrier.socket.close(error); carrier.codec.close(); carrier.frames.close?.()}
    this.channels.clear(); this.onLost()
  }
}
