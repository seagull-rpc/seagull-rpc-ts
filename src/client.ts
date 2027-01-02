import { CONTROL_PREFIX } from './protocol.js'
import { SessionControls } from './channel/controls.js'
import type { PeerHandler, PeerStream } from './peer.js'
import type { RpcStream, StreamHandler } from './streams.js'
import { boundedString, MESSAGE_LIMIT, record, integer } from './bytes.js'
import { ConnectionError, RpcError, TimeoutError, abortError, checkSignal } from './errors.js'
import { waitFor } from './wait.js'
import { RpcRuntime } from './rpc-runtime.js'
import { convert } from './wire-models.js'
import type { CheckedJSONHandlers, JSONHandlers, WireSchema } from './wire-models.js'
import { validateSession } from './channel/index.js'
import type { ChannelStats, RpcChannel, SessionInfo } from './channel/index.js'
import { channelTelemetry } from './channel/telemetry.js'
import type { ChannelTelemetry } from './channel/telemetry.js'
import { channelLogger } from './channel/logger.js'
import type { ChannelLogger } from './channel/logger.js'
import { upload, uploadState, validateBegin, validateResume, validateRequest, storedFile } from './upload.js'
import type { UploadInput, UploadOptions } from './upload.js'
import type { StoredFile, UploadBeginRequest, UploadResumeRequest, UploadRequest, UploadChunk, UploadState } from './protocol.js'

export interface TraceContext { traceparent: string; tracestate?: string }
export interface CallOptions { signal?: AbortSignal; timeoutMs?: number; trace?: TraceContext }
export interface BatchCall { method: string; args?: unknown }
export type BatchResult = { result: unknown; error?: never } | { result?: never; error: RpcError }
export interface SessionEvent { state: 'connected' | 'disconnected'; session?: SessionInfo }
export interface HandlerContext { signal: AbortSignal; session: SessionInfo; trace?: TraceContext }
export type RpcHandler = (args: unknown, context: HandlerContext) => unknown | Promise<unknown>
export interface RpcClientConfig<H extends JSONHandlers = JSONHandlers> {
  /** Application handlers for Go JSON types used by generated APIs. */
  jsonHandlers?: H & NoInfer<CheckedJSONHandlers<H>>
  channel: RpcChannel
  credentials?: Uint8Array | (() => Uint8Array | Promise<Uint8Array>)
  telemetry?: ChannelTelemetry
  logger?: ChannelLogger
  timeoutMs?: number
  onSession?: (event: SessionEvent) => void
}
const BATCH_METHOD = 'Seagull.Batch'
const MAX_BATCH_CALLS = 128

// This set is intentionally module-private; callers of public call() and
// register() cannot send or intercept reserved library control functions.
const FILE_EXISTS = (CONTROL_PREFIX + 'file.exists')
const FILE_BEGIN = (CONTROL_PREFIX + 'file.begin')
const FILE_CHUNK = (CONTROL_PREFIX + 'file.chunk')
const FILE_FINISH = (CONTROL_PREFIX + 'file.finish')
const FILE_RESUME = (CONTROL_PREFIX + 'file.resume')
const FILE_ABORT = (CONTROL_PREFIX + 'file.abort')
const SPEED_DOWNLOAD = (CONTROL_PREFIX + 'speedtest.download')
const SPEED_UPLOAD = (CONTROL_PREFIX + 'speedtest.upload')
const SERVER_SPEED_TEST = (CONTROL_PREFIX + 'speedtest.run')
const INTERNAL_METHODS = new Set([
  FILE_EXISTS, FILE_BEGIN, FILE_CHUNK, FILE_FINISH,
  FILE_RESUME, FILE_ABORT, SPEED_DOWNLOAD, SPEED_UPLOAD,
  SERVER_SPEED_TEST,
])
function methodName(method: string): void {
  boundedString(method, 1024)
  if (!/^[^.]+\.[^.]+$/.test(method) || method.startsWith('_seagull.') || method === 'Replica.Apply' || method === BATCH_METHOD) throw new Error('Invalid or reserved RPC method')
}
function timeout(value: number): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 2147483647) throw new Error('Invalid Seagull RPC timeout')
  return value
}
function observe<T>(handler: ((event: T) => void) | undefined, event: T): void { try { handler?.(event) } catch { /* An observer cannot change the transport outcome. */ } }

export interface SpeedTestProgress {
  phase: 'download' | 'upload'
  completedBlocks: number
  totalBlocks: number
  bytesTransferred: number
  totalBytes: number
}
export interface SpeedTestOptions extends CallOptions {
  /** One update for each confirmed 256 KiB block; cancellation stops only this listener. */
  onProgress?: (progress: SpeedTestProgress) => void
}
interface SpeedTestResult {
  transport: string
  bytesPerDirection: number
  downloadMbps: number
  uploadMbps: number
  downloadDurationMs: number
  uploadDurationMs: number
}

/** Server-side measurements report direction from the server perspective. */
export interface ServerSpeedTestResult {
 Transport: string
 BytesPerDirection: number
 ToClientMbps: number
 FromClientMbps: number
 ToClientDuration: number
 FromClientDuration: number
}

const ROLE_KEY = '_seagull.role'

/** RpcClient sends RPC calls over the supplied logical channel. */
export class RpcClient<H extends JSONHandlers = Record<never, never>> {
  private speedProgressListeners = new Set<(progress: SpeedTestProgress) => void>()
  deliverSpeedProgress(progress: SpeedTestProgress, runtime: RpcRuntime): void {
    if (this.#runtime !== runtime) return
    for (const listener of this.speedProgressListeners) observe(listener, progress)
  }

  readonly config: Readonly<RpcClientConfig<H>>
  readonly #schemas = new WeakSet<WireSchema>()
  readonly #wireMethods = new Map<string, {schema: WireSchema; indices: readonly [number, number]}>()
  readonly #channel: RpcChannel
  #runtime: RpcRuntime | undefined
  #resetting: Promise<void> | undefined
  private opening: AbortController | undefined
  private closed = false
  private handlers = new Map<string, RpcHandler>()
  private streamHandlers = new Map<string,StreamHandler>()
  private peerHandlers = new Map<string,PeerHandler>()
  registerPeer(method: string, handler: (from: string, args: unknown, signal: AbortSignal, context: HandlerContext) => Promise<unknown>): this {
    return this.registerPeerStream(method, async (from, args, io, signal, context) => {
      if (await io.read() !== null) throw new Error('Unexpected peer payload')
      return handler(from, args, signal, context)
    })
  }
  async callPeer<T>(target: string, method: string, args: unknown, options: CallOptions = {}) {
    const lane = await this.openPeerStream<T>(target, method, args, options)
    try {
      return { result: await lane.result(), route: lane.route }
    } finally {
      lane.close()
    }
  }
  registerPeerStream(method:string,handler:PeerHandler):this{
    methodName(method)
    if (typeof handler!=='function'||this.peerHandlers.has(method))throw new Error('Invalid or duplicate peer handler')
    this.peerHandlers.set(method,handler)
    return this
  }
  async openPeerStream<T=unknown>(target:string,method:string,args:unknown={},options:CallOptions={}):Promise<PeerStream<T>>{
    methodName(method)
    if (!this.#runtime) throw new ConnectionError('No active channel')
    return this.#runtime.openPeerStream<T>(target,method,args,options)
  }
  registerStream(method:string,handler:StreamHandler):this{
    methodName(method)
    if (typeof handler !== 'function') throw new TypeError('Stream handler must be a function')
    if(this.streamHandlers.has(method)||this.handlers.has(method))throw new Error('Duplicate stream handler')
    this.streamHandlers.set(method,handler)
    return this
  }
  async openStream<T=unknown>(method:string,args:unknown={},options:CallOptions={}):Promise<RpcStream<T>>{
    methodName(method)
    if (!this.#runtime) throw new ConnectionError('No active channel')
    return this.#runtime.openStream<T>(method,args,options)
  }
  private services = new Map<object, Map<string, RpcHandler>>()
  constructor(config: RpcClientConfig<H>) {
    if (!config.channel || typeof config.channel.connect !== 'function' || typeof config.channel.close !== 'function') {
      throw new Error('A logical RPC channel is required')
    }
    timeout(config.timeoutMs ?? 30000)
    this.config = Object.freeze({ ...config, ...(config.jsonHandlers ? {jsonHandlers: Object.freeze({...config.jsonHandlers})} : {}), credentials: typeof config.credentials === 'function' ? config.credentials : Uint8Array.from(config.credentials ?? []) })
    this.#channel = config.channel
  }
  /** @internal Installs wire conversions for generated calls and callback bindings. */
  registerWireSchema(schema: WireSchema): void {
    if (this.#schemas.has(schema)) return
    for (const [method, indices] of Object.entries(schema.methods)) {
      this.#wireMethods.set(method, {schema, indices})
    }
    this.#schemas.add(schema)
  }
  /** @internal Converts one typed request or result at the RPC boundary. */
  convertWireValue(method: string, value: unknown, part: 0 | 1, encode: boolean): unknown {
    const model = this.#wireMethods.get(method)
    return model ? convert(model.schema.types, model.indices[part], value, encode, this.config.jsonHandlers ?? {}) : value
  }
  async clearResumption(): Promise<void> { await this.#channel.clearResumption?.() }
  holdTransport(): () => void { if (!this.#runtime) throw new ConnectionError(); return this.#runtime.hold() }
  get connected(): boolean { return this.#runtime?.connected ?? false }
  channelStatistics(): ChannelStats {
    if (!this.#runtime) throw new ConnectionError('No active channel')
    return this.#runtime.statistics()
  }
  /** Returns the role confirmed by the server, or undefined outside an active session. */
  GetRole(): string | undefined { return this.#runtime?.get(ROLE_KEY) }
  sessionValue(key: string): string | undefined { return this.#runtime?.get(key) }
  get session(): SessionInfo | undefined { return this.#runtime?.info }
  get signal(): AbortSignal | undefined { return this.#runtime?.signal }
  handler(method: string): RpcHandler | undefined { return this.handlers.get(method) }
  /** Register one application RPC method. Reserved library methods stay inaccessible. */
  register(method: string, handler: RpcHandler): this {
    methodName(method)
    if (typeof handler !== 'function') throw new TypeError('The RPC handler must be a function')
    if (this.streamHandlers.has(method) || this.handlers.has(method)) throw new Error('RPC handler is already registered')
    this.handlers.set(method, handler); return this
  }
  /** Register exported (uppercase) instance methods under ClassName.Method.
   * Works with inherited class methods; getters and statics are not exposed.
   * TypeScript private/protected modifiers are erased at runtime, so name
   * internal helpers with lowercase or #private methods to exclude them. Provide serviceName for stable wire names if a bundler
   * minifies the class constructor name. No changes occur on any collision. */
  registerService(instance: object, serviceName?: string): this {
    if (instance === null || typeof instance !== 'object') {
      throw new TypeError('The RPC service must be a class instance')
    }
    if (this.services.has(instance)) throw new Error('RPC service is already registered')
    let proto = Object.getPrototypeOf(instance) as object | null
    if (!proto || proto === Object.prototype) {
      throw new TypeError('The RPC service must be a class instance')
    }
    const name = serviceName ?? (instance.constructor as { name?: string }).name
    if (typeof name !== 'string' || !name || name === 'Object' || name === 'Function') {
      throw new Error('The RPC service requires a class name or an explicit name')
    }
    // Go-compatible service identifiers: reject spaces, dots and ambiguous
    // names before touching the handler map.
    if (!/^[\p{L}_][\p{L}\p{N}_]*$/u.test(name)) {
      throw new Error('Invalid RPC service name')
    }
    // Validate the namespace even if no exported methods are found.
    methodName(name + '.Probe')
    const methods = new Map<string, RpcHandler>()
    const seen = new Set<string>()
    while (proto && proto !== Object.prototype) {
      for (const [key, descriptor] of Object.entries(Object.getOwnPropertyDescriptors(proto))) {
        if (seen.has(key)) continue
        seen.add(key)
        if (key === 'constructor' || !/^\p{Lu}/u.test(key) || typeof descriptor.value !== 'function') continue
        const fullName = name + '.' + key
        methodName(fullName)
        if (this.streamHandlers.has(fullName) || this.handlers.has(fullName)) throw new Error('RPC handler is already registered: ' + fullName)
        const method = descriptor.value as (args: unknown, context: HandlerContext) => unknown | Promise<unknown>
        methods.set(fullName, (args, context) => method.call(instance, args, context))
      }
      proto = Object.getPrototypeOf(proto) as object | null
    }
    if (!methods.size) throw new Error('The RPC service has no public methods with uppercase initials')
    for (const [fullName, handler] of methods) this.handlers.set(fullName, handler)
    this.services.set(instance, methods)
    return this
  }
  /** Remove only handlers owned by this instance; independent RPC handlers survive. */
  unregisterService(instance: object): boolean {
    const methods = this.services.get(instance)
    if (!methods) return false
    this.services.delete(instance)
    for (const [fullName, handler] of methods) {
      if (this.handlers.get(fullName) === handler) this.handlers.delete(fullName)
    }
    return true
  }
  unregister(method: string): boolean {
    if (!this.handlers.delete(method)) return false
    for (const [instance, methods] of this.services) {
      if (!methods.delete(method)) continue
      if (!methods.size) this.services.delete(instance)
      break
    }
    return true
  }
  async connect(options: CallOptions = {}): Promise<void> {
    if (this.#resetting) return this.#resetting
    return this.#connect(options)
  }
  async #connect(options: CallOptions = {}): Promise<void> {
    if (this.closed) throw new ConnectionError('The Seagull RPC client is closed')
    if (this.connected) return
    if (this.opening) throw new Error('A Seagull RPC connection attempt is already in progress')
    checkSignal(options.signal)
    const attempt = new AbortController()
    const controls = new SessionControls()
    let activeRuntime: RpcRuntime | undefined
    this.opening = attempt
    const abort = () => attempt.abort(options.signal?.reason ?? abortError())
    options.signal?.addEventListener('abort', abort, { once: true })
    let attemptTimer: ReturnType<typeof setTimeout> | undefined
    try {
      // An observer can call close or reconnect synchronously, so register the attempt first.
      this.#runtime?.close(new ConnectionError('The previous Seagull RPC channel is unavailable'))
      checkSignal(attempt.signal)
      attemptTimer = setTimeout(() => attempt.abort(new TimeoutError()), timeout(options.timeoutMs ?? 20000))
      const opening = this.#channel.connect({signal:attempt.signal, controls:controls.capability, credentials:async () => {
        const source = typeof this.config.credentials === 'function' ? this.config.credentials() : this.config.credentials
        return Uint8Array.from(await Promise.resolve(source ?? new Uint8Array()))
      }, telemetry:channelTelemetry(this.config.telemetry), logger:channelLogger(this.config.logger), onSession:info => {
        if (activeRuntime && this.#runtime === activeRuntime && activeRuntime.connected) {
          observe(this.config.onSession, {state:'connected', session:info})
        }
      }})
      let session: Awaited<typeof opening>
      try { session = await waitFor(opening, attempt.signal) }
      catch (error) { void opening.then(value => {try {value?.close?.()} catch { /* cleanup */ }}, () => {}); throw error }
      try { validateSession(session) } catch (error) { if (typeof session?.close === 'function') session.close(); throw error }
      if (attempt.signal.aborted || session.signal.aborted) { session.close(); checkSignal(attempt.signal); throw new ConnectionError('The logical channel is closed') }
      const runtime = new RpcRuntime(session, this, this.streamHandlers, this.peerHandlers, controls, options => this.#reset(runtime, options))
      controls.bind(runtime)
      this.#runtime = runtime
      activeRuntime = runtime
      runtime.start()
      observe(this.config.onSession, {state:'connected', session:runtime.info})

    } finally {
      if (!activeRuntime) controls.close()
      if (attemptTimer) clearTimeout(attemptTimer)
      options.signal?.removeEventListener('abort', abort)
      if (this.opening === attempt) this.opening = undefined
    }
  }
  async reconnect(options: CallOptions = {}): Promise<void> { return this.connect(options) }
  #reset(runtime: RpcRuntime, options?: CallOptions): Promise<void> {
    if (this.#resetting) return this.#resetting
    const replacing = Promise.resolve().then(async () => {
      if (this.#runtime !== runtime) throw new ConnectionError('The RPC session has already ended')
      runtime.close(new ConnectionError('The server ended the RPC session'))
      if (this.closed) throw new ConnectionError('The RPC client is closed')
      await this.#connect(options)
      if (!this.connected) throw new ConnectionError('The new RPC session has closed')
    })
    this.#resetting = replacing
    void replacing.finally(() => { if (this.#resetting === replacing) this.#resetting = undefined }).catch(() => {})
    return replacing
  }
  async #controlCall<T = unknown>(method: string, args: unknown, options: CallOptions = {}): Promise<T> {
    if (!INTERNAL_METHODS.has(method)) throw new Error('Reserved Seagull RPC control method is not allowed')
    if (!this.#runtime) throw new ConnectionError('No authenticated Seagull RPC session')
    if (method === FILE_CHUNK) {
      return await this.#runtime.chunk(args, options) as T
    }
    return this.#runtime.call<T>(method, args, options)
  }
  async call<T = unknown>(method: string, args: unknown = {}, options: CallOptions = {}): Promise<T> {
    methodName(method)
    if (!this.#runtime) throw new ConnectionError('No authenticated Seagull RPC session')
    return this.#runtime.call<T>(method, args, options)
  }
  /** Sends up to 128 calls in one request. A failed call does not cancel the others. */
  async callBatch(calls: readonly BatchCall[], options: CallOptions = {}): Promise<BatchResult[]> {
    if (!Array.isArray(calls) || calls.length > MAX_BATCH_CALLS) throw new Error('Invalid RPC batch size')
    if (calls.length === 0) return []
    if (!this.#runtime) throw new ConnectionError('No authenticated Seagull RPC session')
    const operations = calls.map(call => {
      methodName(call.method)
      return { Method: call.method, Args: this.convertWireValue(call.method, call.args ?? null, 0, true) }
    })
    const response = await this.#runtime.call<unknown>(BATCH_METHOD, { Calls: operations }, options)
    const values = record(response).Results
    if (!Array.isArray(values) || values.length !== calls.length) throw new Error('Unexpected number of RPC batch results')
    return values.map((value, index) => {
      const entry = record(value)
      if (entry.Error !== undefined && entry.Error !== null) {
        const failure = record(entry.Error)
        if (failure.ErrorID !== undefined && failure.error_id !== undefined && failure.ErrorID !== failure.error_id) throw new Error('Ambiguous ErrorID')
        const id = failure.ErrorID === undefined ? failure.error_id : failure.ErrorID
        return { error: new RpcError(Number(integer(failure.Code, -BigInt(Number.MAX_SAFE_INTEGER), BigInt(Number.MAX_SAFE_INTEGER))), boundedString(failure.Msg, MESSAGE_LIMIT, true), failure.Field === undefined ? undefined : boundedString(failure.Field, MESSAGE_LIMIT, true), id === undefined ? undefined : boundedString(id, 32)) }
      }
      if (!('Result' in entry)) throw new Error('Missing RPC batch result')
      return { result: this.convertWireValue(calls[index]!.method, entry.Result, 1, false) }
    })
  }
  async notify(method: string, args: unknown = {}, options: CallOptions = {}): Promise<void> {
    methodName(method)
    if (!this.#runtime) throw new ConnectionError('No authenticated Seagull RPC session')
    const controller = new AbortController()
    const signal = AbortSignal.any(options.signal ? [controller.signal, options.signal, this.#runtime.signal] : [controller.signal, this.#runtime.signal])
    const duration = timeout(options.timeoutMs ?? this.config.timeoutMs ?? 30000)
    const timer = setTimeout(() => controller.abort(new TimeoutError()), duration)
    try { await waitFor(this.#runtime.send({ fn: method, args: this.convertWireValue(method, args, 0, true), error: null, ...(options.trace ? {traceparent:boundedString(options.trace.traceparent, 512), ...(options.trace.tracestate !== undefined ? {tracestate:boundedString(options.trace.tracestate, 512, true)} : {})} : {}) }, signal), signal, duration) }
    finally { clearTimeout(timer) }
  }
  /** Concurrent callers in the session share one measurement. Results are not cached.
   * signal and timeoutMs cancel only the individual wait. The shared test
   * times out after 45 seconds and ends when the logical session closes. */
  async speedTest(options: SpeedTestOptions = {}): Promise<SpeedTestResult> {
    checkSignal(options.signal)
    const duration = timeout(options.timeoutMs ?? 45000)
    const runtime = this.#runtime
    if (!runtime) throw new ConnectionError()
    checkSignal(runtime.signal)
    const signal = options.signal ? AbortSignal.any([options.signal, runtime.signal]) : runtime.signal
    if (options.onProgress) this.speedProgressListeners.add(options.onProgress)
    try {
      const result = await waitFor(runtime.measureSpeed(), signal, duration)
      checkSignal(signal)
      return { ...result }
    } finally {
      if (options.onProgress) this.speedProgressListeners.delete(options.onProgress)
    }
  }
  /** Runs a bounded server-side measurement against the selected online endpoint. */
  async serverSpeedTest(endpointID: string, options: CallOptions = {}): Promise<ServerSpeedTestResult> {
    boundedString(endpointID, 128)
    const value = record(await this.#controlCall(SERVER_SPEED_TEST, {EndpointID:endpointID}, {...options, timeoutMs:options.timeoutMs ?? 50000}))
    return {
      Transport:boundedString(value.Transport,128),
      BytesPerDirection:Number(integer(value.BytesPerDirection,1n,4194304n)),
      ToClientMbps:Number(value.ToClientMbps), FromClientMbps:Number(value.FromClientMbps),
      ToClientDuration:Number(integer(value.ToClientDuration)), FromClientDuration:Number(integer(value.FromClientDuration)),
    }
  }
  upload(input: UploadInput, options: UploadOptions): Promise<StoredFile> {
    return upload(this, input, options, <T = unknown>(method: string, args: unknown, opt: CallOptions) => this.#controlCall<T>(method, args, opt))
  }
  async beginUpload(request: UploadBeginRequest, options: CallOptions = {}): Promise<UploadState> {
    validateBegin(request)
    return uploadState(await this.#controlCall(FILE_BEGIN, request, options), request.ID, request.ChannelID, request.Meta.Size, request.Meta.Hash)
  }
  async resumeUpload(request: UploadResumeRequest, options: CallOptions = {}): Promise<UploadState> {
    validateResume(request)
    return uploadState(await this.#controlCall(FILE_RESUME, request, options), request.ID, request.ChannelID)
  }
  async uploadChunk(request: UploadChunk, options: CallOptions = {}): Promise<UploadState> {
    validateRequest(request); integer(request.Offset, 0n, (1n << 63n) - 1n)
    if (!(request.Data instanceof Uint8Array) || request.Data.length < 1 || request.Data.length > 1048576) throw new Error('Invalid upload chunk')
    const info = this.session
    if (!info) throw new ConnectionError()
    return uploadState(await this.#controlCall(FILE_CHUNK, request, options), request.ID, info.channelID)
  }
  async finishUpload(request: UploadRequest, options: CallOptions = {}): Promise<StoredFile> {
    validateRequest(request); return storedFile(await this.#controlCall(FILE_FINISH, request, options))
  }
  async abortUpload(request: UploadRequest, options: CallOptions = {}): Promise<void> {
    validateRequest(request); await this.#controlCall(FILE_ABORT, request, options)
  }
  lost(runtime: RpcRuntime): void {
    if (this.#runtime !== runtime) return
    this.#runtime = undefined
    observe(this.config.onSession, { state: 'disconnected', session: runtime.info })
  }
  close(): void {
    if (this.closed) return
    this.closed = true; this.opening?.abort(new ConnectionError())
    this.#runtime?.close()
    try { this.#channel.close() } catch { /* Continue clearing client state. */ }
    this.handlers.clear()
    this.services.clear()
  }
}
