import type { JSONHandlers } from './wire-models.js'
import { CONTROL_PREFIX } from './protocol.js'
import { driverControlPrefix } from './channel/controls.js'
import type { SessionControls } from './channel/controls.js'
import { MAX_UINT64, boundedString, integer, record } from './bytes.js'
import type { CallOptions, RpcClient, RpcHandler } from './client.js'
import type { ChannelDelivery, ChannelSession, ChannelStats, ChannelStream, SessionInfo } from './channel/index.js'
import { ChannelNotSentError, ConnectionError, RpcError, SessionResetError, rpcErrorData, TimeoutError, abortError, asError, checkSignal } from './errors.js'
import type { RpcEnvelope } from './protocol.js'
import pMemoize from 'p-memoize'
import { Stream, stream } from './streams.js'
import type { RpcStream, StreamHandler } from './streams.js'
import type { PeerHandler, PeerStream } from './peer.js'
import type { Lease } from './streams.js'
import { waitFor } from './wait.js'
import { createTraceContext, validTraceparent } from './trace.js'
import { channelTelemetry, noopChannelTelemetry } from './channel/telemetry.js'
import { channelLogger, noopChannelLogger } from './channel/logger.js'
import type { ChannelTelemetry } from './channel/telemetry.js'
import type { ChannelLogger } from './channel/logger.js'

function inboundError(error: unknown, signal: AbortSignal, privateControl = false): ReturnType<typeof rpcErrorData> {
  if (signal.aborted && (error === signal.reason || (error instanceof Error && error.name === 'AbortError'))) {
    return signal.reason instanceof TimeoutError ? {Code:408, Msg:'context deadline exceeded'} : {Code:499, Msg:'context canceled'}
  }
  return rpcErrorData(privateControl && !(error instanceof RpcError) ? new Error('Control method failed') : error)
}

function requestScope(parent: AbortSignal, budget: number, limitUnary: boolean) {
  const controller = new AbortController()
  const signal = AbortSignal.any([parent, controller.signal])
  let micros = budget < -1 ? 1 : budget
  // Go uses ten seconds both as the unbudgeted unary default and as the upper limit.
  if (limitUnary) micros = micros <= 0 ? 10_000_000 : Math.min(micros, 10_000_000)
  const timer = micros > 0 ? setTimeout(() => controller.abort(new TimeoutError()), Math.min(Math.ceil(micros / 1000), 2147483647)) : undefined
  const stopTimer = () => clearTimeout(timer)
  if (signal.aborted) stopTimer()
  else signal.addEventListener('abort', stopTimer, {once:true})
  return {controller, signal, dispose:() => {
    signal.removeEventListener('abort', stopTimer)
    stopTimer()
    controller.abort(abortError())
  }}
}

/** RPC dispatch is independent of the logical channel implementation. */
export class RpcRuntime {
  readonly signal: AbortSignal
  readonly info: SessionInfo
  private readonly values = new Map<string, string>()
  private revision = 1
  private speedBudget = {since:0, bytes:0}
  private readonly telemetry: ChannelTelemetry
  private readonly logger: ChannelLogger
  private readonly telemetryEnabled: boolean
  private readonly loggerEnabled: boolean
  private nextID = 0n
  private nextStreamID = 0n
  private inbound = 0
  private pending = new Map<bigint, {resolve: (value: unknown) => void; reject: (error: unknown) => void; beginReset: () => CallOptions; resettable: boolean}>()
  private abandoned = new Set<bigint>()
  private readonly inboundLifetime = new AbortController()
  private inboundCalls = new Map<AbortSignal, Map<bigint, AbortController>>()
  private inboundStreams = new Map<bigint, AbortController>()
  private closed = false
  constructor(private channel: ChannelSession, private owner: RpcClient<JSONHandlers>, private handlers: Map<string, StreamHandler>, private peerHandlers: Map<string, PeerHandler>, private controls: SessionControls, private reset: (options?: CallOptions) => Promise<void>) {
    this.telemetryEnabled = owner.config.telemetry !== undefined && owner.config.telemetry !== noopChannelTelemetry
    this.loggerEnabled = owner.config.logger !== undefined && owner.config.logger !== noopChannelLogger
    this.telemetry = channelTelemetry(owner.config.telemetry)
    this.logger = channelLogger(owner.config.logger)
    this.signal = channel.signal
    this.info = channel.info
    if (this.info.role) this.values.set('_seagull.role', this.info.role)
    channel.signal.addEventListener('abort', () => this.close(asError(channel.signal.reason)), {once:true})
  }
  get connected(): boolean { return !this.closed && this.channel.connected && !this.signal.aborted }
  statistics(): ChannelStats { return this.channel.statistics() }
  get(key: string): string | undefined { return this.values.get(key) }
  hold(): () => void { checkSignal(this.signal); return this.channel.hold() }
  readonly measureSpeed = pMemoize(async () => {
    const controller = new AbortController()
    const signal = AbortSignal.any([this.signal, controller.signal])
    const timer = setTimeout(() => controller.abort(new TimeoutError()), 45000)
    const block = 256 * 1024, total = 4 * 1024 * 1024, transport = this.info.activeTransport
    try {
      const down = performance.now()
      for (let i = 0; i < total; i += block) {
        const reply = await this.call((CONTROL_PREFIX + 'speedtest.download'), {Size:block}, {signal, timeoutMs:15000})
        if (!(reply instanceof Uint8Array) || reply.length !== block) throw new Error('Incomplete speed test')
        this.owner.deliverSpeedProgress({phase:'download',completedBlocks:i/block+1,totalBlocks:total/block,bytesTransferred:i+block,totalBytes:total}, this)
      }
      const downloadDurationMs = Math.max(1, performance.now() - down)
      const up = performance.now(), data = new Uint8Array(block)
      try {
        for (let offset = 0; offset < data.length; offset += 65536) crypto.getRandomValues(data.subarray(offset, offset + 65536))
        for (let i = 0; i < total; i += block) {
          const reply = record(await this.call((CONTROL_PREFIX + 'speedtest.upload'), {Data:data}, {signal, timeoutMs:15000}))
          if (Number(reply.Received) !== block) throw new Error('Incomplete speed test')
          this.owner.deliverSpeedProgress({phase:'upload',completedBlocks:i/block+1,totalBlocks:total/block,bytesTransferred:i+block,totalBytes:total}, this)
        }
      } finally {data.fill(0)}
      const uploadDurationMs = Math.max(1, performance.now() - up)
      return {transport, bytesPerDirection:total, downloadMbps:total*8/(downloadDurationMs/1000)/1e6, uploadMbps:total*8/(uploadDurationMs/1000)/1e6, downloadDurationMs, uploadDurationMs}
    } finally {clearTimeout(timer)}
  }, {cache:false})
  start(): void {
    void this.readLoop().catch(error => this.close(asError(error)))
    void this.acceptLoop().catch(error => this.close(asError(error)))
  }
  send(message: RpcEnvelope, signal?: AbortSignal): Promise<void> {
    checkSignal(signal); checkSignal(this.signal)
    const notification = !!message.fn && !message.id && !message.fn.startsWith(CONTROL_PREFIX)
    if (!notification) return this.channel.send(message, signal ? AbortSignal.any([signal, this.signal]) : this.signal)
    const trace = message.traceparent ? {traceparent:message.traceparent, ...(message.tracestate ? {tracestate:message.tracestate} : {})} : this.telemetryEnabled ? createTraceContext() : undefined
    if (trace && !validTraceparent(trace.traceparent)) throw new Error('Invalid traceparent')
    const started = this.telemetryEnabled ? performance.now() : 0
    const record = (outcome:'success' | 'error', error?:unknown) => {
      this.recordRPC('rpc.client', message.fn!, outcome, this.telemetryEnabled ? performance.now()-started : 0, trace, error)
    }
    try {
      const sending = this.channel.send({...message, ...(trace ? {traceparent:trace.traceparent, ...(trace.tracestate ? {tracestate:trace.tracestate} : {})} : {})}, signal ? AbortSignal.any([signal, this.signal]) : this.signal)
      return sending.then(() => record('success'), error => {record('error', error); throw error})
    } catch (error) {record('error', error); throw error}
  }
  async call<T>(method: string, args: unknown, options: CallOptions = {}): Promise<T> {
    checkSignal(options.signal); checkSignal(this.signal)
    args = this.owner.convertWireValue(method, args, 0, true)
    if (this.pending.size >= 1024 || this.nextID >= (1n << 63n) - 1n) throw new Error('RPC pending limit')
    const resettable = !method.startsWith(CONTROL_PREFIX) && method !== 'Seagull.Batch'
    const id = ++this.nextID
    const measured = this.telemetryEnabled
    const started = measured ? performance.now() : 0
    const trace = options.trace ?? (this.telemetryEnabled && !method.startsWith(CONTROL_PREFIX) ? createTraceContext() : undefined)
    if (trace && !validTraceparent(trace.traceparent)) throw new Error('Invalid traceparent')
    const timeout = options.timeoutMs ?? this.owner.config.timeoutMs ?? 30000
    if (!Number.isSafeInteger(timeout) || timeout <= 0 || timeout > 2147483647) throw new Error('Invalid RPC timeout')
    const reply = await new Promise<unknown>((resolve, reject) => {
      const delivery = new AbortController()
      let replacement: AbortController | undefined
      let settled = false
      const finish = (error?: unknown, value?: unknown) => {
        if (settled) return
        settled = true
        this.pending.delete(id)
        clearTimeout(timer)
        options.signal?.removeEventListener('abort', abort)
        delivery.abort()
        const outcome = error === undefined ? 'success' : 'error'
        const durationMs = measured ? performance.now()-started : 0
        if (!method.startsWith(driverControlPrefix)) this.recordRPC('rpc.client', method, outcome, durationMs, trace, error)

        if (error !== undefined) reject(error); else resolve(value)
      }
      const remember = () => {
        if (!resettable || this.abandoned.has(id)) return true
        if (this.abandoned.size >= 4096) return false
        this.abandoned.add(id)
        return true
      }
      const cancel = (error: unknown) => {
        if (replacement) {
          replacement.abort(error)
          return
        }
        const retained = remember()
        void Promise.resolve().then(() => this.channel.cancel(id, false)).catch(() => {})
        finish(error)
        if (!retained) this.close(new ConnectionError('Too many unanswered requests'))
      }
      const abort = () => cancel(options.signal?.reason ?? abortError())
      const timer = setTimeout(() => cancel(new TimeoutError()), timeout)
      const beginReset = () => {
        // The existing deadline and external cancellation now limit the replacement.
        replacement = new AbortController()
        delivery.abort()
        return {signal: replacement.signal}
      }
      this.pending.set(id, {resolve:value => finish(undefined, value), reject:error => finish(error), beginReset, resettable})
      options.signal?.addEventListener('abort', abort, {once:true})
      try {
        const sending = this.send({id, fn:method, args, error:null, budget_us:timeout*1000, ...(trace ? {traceparent:boundedString(trace.traceparent, 512), ...(trace.tracestate !== undefined ? {tracestate:boundedString(trace.tracestate, 512, true)} : {})} : {})}, delivery.signal)
        void sending.catch(error => {
          if (replacement) return
          let retained = true
          if (error instanceof ChannelNotSentError) this.abandoned.delete(id)
          else if (this.pending.has(id)) retained = remember()
          finish(error instanceof ChannelNotSentError ? error.cause : error)
          if (!retained) this.close(new ConnectionError('Too many unanswered requests'))
        })
      } catch (error) {
        const retained = error instanceof ChannelNotSentError || remember()
        finish(error instanceof ChannelNotSentError ? error.cause : error)
        if (!retained) this.close(new ConnectionError('Too many unanswered requests'))
      }
    })
    return this.owner.convertWireValue(method, reply, 1, false) as T
  }
  private async readLoop(): Promise<void> {
    while (!this.closed && !this.signal.aborted) {
      const received = await this.channel.receive(this.signal)
      let delivery: ChannelDelivery | undefined
      let message: RpcEnvelope
      if ('kind' in received) {
        if (received.kind === 'failure') { this.abandoned.delete(received.requestID); this.pending.get(received.requestID)?.reject(received.error); continue }
        delivery = received
        message = delivery.message
      } else message = received
      if (message.fn) {
        const origin = delivery?.origin ?? this.signal
        if (origin.aborted) continue
        if (message.reset !== undefined) throw new Error('Reset is not allowed in an RPC request')
        if (message.fn === CONTROL_PREFIX + 'cancel' && !message.id) {
          this.cancelInbound(origin, message.args)
          continue
        }
        if (delivery && message.id && !delivery.reply) throw new Error('Tagged channel delivery requires a reply')
        if (++this.inbound > 1024) throw new Error('Too many incoming RPC calls')
        void this.handle(message, origin, delivery?.reply).catch(error => this.close(asError(error))).finally(() => { this.inbound-- })
        continue
      }
      const pending = message.id ? this.pending.get(message.id) : undefined
      const eligible = !!pending?.resettable || (!!message.id && this.abandoned.delete(message.id))
      if (message.reset !== undefined && (typeof message.reset !== 'boolean' || !message.id || !eligible)) throw new Error('Invalid RPC reset')
      if (message.reset) {
        if (message.stream_id !== undefined || (('result' in message) === (message.error !== null))) throw new Error('Invalid reset response')
        const remote = message.error ? new RpcError(message.error.Code, message.error.Msg, message.error.Field, message.error.ErrorID) : undefined
        if (pending && message.id) this.pending.delete(message.id)
        const options = pending?.beginReset()
        void this.reset(options).then(() => {
          if (remote) pending?.reject(remote); else pending?.resolve(message.result)
        }, error => {
          const failure = new SessionResetError(error)
          if (remote) {remote.resetError = failure; pending?.reject(remote)} else pending?.reject(failure)
        })
        return
      }
      if (pending) {
        if (message.error) pending.reject(new RpcError(message.error.Code, message.error.Msg, message.error.Field, message.error.ErrorID))
        else pending.resolve(message.result)
      }
    }
  }
  private cancelInbound(origin: AbortSignal, payload: unknown): void {
    try {
      const {ID, Stream} = record(payload)
      if (Stream === true) this.inboundStreams.get(integer(ID, 1n))?.abort(abortError())
      else if (Stream === false || Stream === undefined) this.inboundCalls.get(origin)?.get(integer(ID, 1n))?.abort(abortError())
    } catch { /* Ignore malformed cancellation messages. */ }
  }
  private async invoke(method: string, args: unknown, message: RpcEnvelope, signal: AbortSignal): Promise<unknown> {
    checkSignal(signal)
    if (method.startsWith(driverControlPrefix)) {
      const handler = this.controls.handler(method)
      if (!handler || !message.id) throw new RpcError(0, 'Control method not registered')
      const result = await handler(args, signal)
      checkSignal(signal)
      return result
    }
    if (method === 'Replica.Apply') {
      const change = record(args)
      if (typeof change.Key !== 'string' || typeof change.Value !== 'string' || Number(change.Revision) !== this.revision + 1) throw new Error('Invalid session revision')
      if (change.Key.startsWith('_seagull.') && (change.Key !== '_seagull.role' || !/^[A-Za-z][A-Za-z0-9_.-]{0,63}$/.test(change.Value))) throw new Error('Invalid replica change')
      this.values.set(change.Key, change.Value); this.revision++
      return {Revision:this.revision}
    }
    const handler: RpcHandler | undefined = this.owner.handler(method)
    if (!handler) throw new RpcError(0, 'RPC method not registered')
    const result = await handler(this.owner.convertWireValue(method, args, 0, false), {signal, session:this.info, ...(message.traceparent ? {trace:{traceparent:message.traceparent, ...(message.tracestate ? {tracestate:message.tracestate} : {})}} : {})})
    return this.owner.convertWireValue(method, result, 1, true)
  }
  private async batch(message: RpcEnvelope, signal: AbortSignal): Promise<unknown> {
    const payload = record(message.args), calls = payload.Calls, ordered = payload.OrderedEvents === true
    if (!Array.isArray(calls) || !calls.length || calls.length > (ordered ? 8 : 128)) throw new Error('Invalid RPC batch size')
    const results: Array<{Result:unknown; Error:{Code:number; Msg:string; Field?:string; ErrorID?:string} | null}> = new Array(calls.length)
    let next = 0
    const worker = async () => {
      while (next < calls.length) {
        const i = next++, operation = record(calls[i]), method = boundedString(operation.Method, 1024)
        try {
          checkSignal(signal)
          if (!/^[^.]+\.[^.]+$/.test(method) || method.startsWith('_seagull.') || method === 'Replica.Apply' || method === 'Seagull.Batch') throw new Error('Invalid RPC method')
          const value = await this.invoke(method, operation.Args, message, signal)
          results[i] = {Result:value === undefined ? {} : value, Error:null}
        } catch (error) {
          if (ordered) throw error
          results[i] = {Result:null, Error:inboundError(error, signal)}
        }
      }
    }
    if (ordered) {await worker(); return {Delivered:calls.length}}
    await Promise.all(Array.from({length:Math.min(8, calls.length)}, () => worker()))
    return {Results:results}
  }
  private recordRPC(name: 'rpc.client' | 'rpc.server', method: string, outcome: 'success' | 'error', durationMs: number, trace: {traceparent:string; tracestate?:string} | undefined, failure: unknown): void {
    if (!this.telemetryEnabled && (!this.loggerEnabled || outcome !== 'error')) return
    const safeMethod = /^[A-Za-z][A-Za-z0-9_]{0,127}\.[A-Za-z][A-Za-z0-9_]{0,127}$/.test(method) || /^_seagull\.control\.(file|speedtest|dictionary)\.[a-z]+$/.test(method) ? method : 'unknown'
    const errorID = failure instanceof RpcError ? failure.errorID : undefined
    const common = {...(trace ? {traceparent:trace.traceparent, ...(trace.tracestate ? {tracestate:trace.tracestate} : {})} : {}), ...(errorID ? {errorID} : {}), attributes:{method:safeMethod, outcome}}
    if (this.telemetryEnabled) this.telemetry.record({name, durationMs, ...common})
    if (this.loggerEnabled && outcome === 'error') this.logger.log({level:'warn', message:'RPC failed', ...common})
  }
  private async handle(message: RpcEnvelope, origin: AbortSignal, reply?: ChannelDelivery['reply']): Promise<void> {
    const budget = Number(message.budget_us ?? 0)
    const id = budget !== 0 ? message.id : undefined
    let calls = id ? this.inboundCalls.get(origin) : undefined
    if (id && calls?.has(id)) throw new Error('Duplicate incoming RPC ID')
    const parent = AbortSignal.any([origin, this.inboundLifetime.signal])
    const request = requestScope(parent, budget, !message.fn!.startsWith(CONTROL_PREFIX))
    if (id) {
      if (!calls) { calls = new Map(); this.inboundCalls.set(origin, calls) }
      calls.set(id, request.controller)
    }
    try { await this.handleRequest(message, request.signal, origin, reply) }
    finally {
      if (id && calls) {
        calls.delete(id)
        if (calls.size === 0) this.inboundCalls.delete(origin)
      }
      request.dispose()
    }
  }
  private async handleRequest(message: RpcEnvelope, signal: AbortSignal, origin: AbortSignal, reply?: ChannelDelivery['reply']): Promise<void> {
    if (this.telemetryEnabled && (!message.traceparent || !validTraceparent(message.traceparent))) message = {...message, ...createTraceContext()}
    const measured = this.telemetryEnabled
    const started = measured ? performance.now() : 0
    let result: unknown, error: RpcEnvelope['error'] = null, caught: unknown
    try {
      checkSignal(signal)
      if (message.fn === 'Seagull.Batch') result = await this.batch(message, signal)
      else if (message.fn === (CONTROL_PREFIX + 'speedtest.download') || message.fn === (CONTROL_PREFIX + 'speedtest.upload')) {
        const args = record(message.args), download = message.fn.endsWith('download')
        const size = download ? Number(args.Size) : args.Data instanceof Uint8Array ? args.Data.length : 0
        const now = performance.now()
        if (now - this.speedBudget.since > 60000) this.speedBudget = {since:now, bytes:0}
        if (!Number.isSafeInteger(size) || size < 1 || size > 262144 || this.speedBudget.bytes + size > 32*1024*1024) throw new Error('Invalid speed test')
        this.speedBudget.bytes += size
        if (download) {const data = new Uint8Array(size); for (let i=0; i<size; i+=65536) crypto.getRandomValues(data.subarray(i, Math.min(size, i+65536))); result = data}
        else result = {Received:size}
      } else result = await this.invoke(message.fn!, message.args, message, signal)
    } catch (failure) { caught = failure; error = inboundError(failure, signal, message.fn!.startsWith(driverControlPrefix)) }
    if (message.id && this.connected && !origin.aborted) {
      const response = error ? {id:message.id, error} : {id:message.id, result:result === undefined ? {} : result, error:null}
      if (reply) {
        try { await reply(response) }
        catch (failure) { if (!origin.aborted) throw failure }
      }
      else await this.send(response)
    }
    const durationMs = measured ? performance.now()-started : 0, outcome = error ? 'error' : 'success'
    if (!message.fn!.startsWith(driverControlPrefix)) this.recordRPC('rpc.server', message.fn!, outcome, durationMs, message.traceparent ? {traceparent:message.traceparent, ...(message.tracestate ? {tracestate:message.tracestate} : {})} : undefined, caught)
  }
  private lane(channel: ChannelStream) {
    return {
      socket:{signal:channel.signal},
      send: (message:RpcEnvelope) => channel.send(message),
      read: async () => {
        const message = await channel.receive()
        if (message.reset !== undefined) throw new Error('Reset is not allowed in an RPC stream')
        if (message.error) throw new RpcError(message.error.Code, message.error.Msg, message.error.Field, message.error.ErrorID)
        return message
      },
    }
  }
  private streamHandshake(lane: Lease['lane'], message: RpcEnvelope, signal: AbortSignal, timeoutMs: number): Promise<RpcEnvelope> {
    checkSignal(signal)
    return waitFor(Promise.resolve().then(async () => {
      checkSignal(signal)
      await lane.send(message)
      checkSignal(signal)
      return lane.read()
    }), signal, timeoutMs)
  }
  private streamTrace(options: CallOptions): Pick<RpcEnvelope, 'traceparent' | 'tracestate'> {
    const trace = options.trace ?? (this.telemetryEnabled ? createTraceContext() : undefined)
    if (!trace) return {}
    if (!validTraceparent(trace.traceparent)) throw new Error('Invalid traceparent')
    return {traceparent:boundedString(trace.traceparent, 512), ...(trace.tracestate === undefined ? {} : {tracestate:boundedString(trace.tracestate, 512, true)})}
  }
  private async acquire(options: CallOptions): Promise<Lease> {
    const signal = options.signal ? AbortSignal.any([this.signal, options.signal]) : this.signal
    const opening = this.channel.openStream({signal})
    let channel: ChannelStream
    try { channel = await waitFor(opening, signal, options.timeoutMs ?? 15000) }
    catch (error) { void opening.then(value => value.close(), () => {}); throw error }
    let active = true
    return {lane:this.lane(channel), release:reuse => {if (active) {active = false; channel.close(reuse)}}}
  }
  async openPeerStream<T>(target: string, method: string, args: unknown, options: CallOptions): Promise<PeerStream<T>> {
    const trace = this.streamTrace(options)
    const signal = options.signal ? AbortSignal.any([this.signal, options.signal]) : this.signal
    checkSignal(signal)
    args = this.owner.convertWireValue(method, args, 0, true)
    const opening = this.channel.openStream({signal, peer:{target, method}})
    let channel: ChannelStream
    try { channel = await waitFor(opening, signal, options.timeoutMs ?? 20000) }
    catch (error) {void opening.then(value => value.close(), () => {}); throw error}
    const lane = this.lane(channel)
    let active = true
    const release = () => {
      if (!active) return
      active = false
      signal.removeEventListener('abort', abort)
      channel.close()
    }
    const abort = () => release()
    signal.addEventListener('abort', abort, {once:true})
    try {
      checkSignal(signal)
      if (!channel.peer || channel.peer.id !== target) throw new Error('Invalid peer stream')
      const ready = await this.streamHandshake(lane, {id:1n, fn:method, args, error:null, ...trace},
        AbortSignal.any([signal, channel.signal]), options.timeoutMs ?? 15000)
      if (ready.fn !== stream+'ready') throw new Error('Missing peer confirmation')
      return Object.assign(new Stream<T>(lane, release, false, value => this.owner.convertWireValue(method, value, 1, false) as T), {route:channel.peer.route})
    } catch (error) {release(); throw error}
  }
  async chunk(args: unknown, options: CallOptions): Promise<unknown> {
    const started = this.telemetryEnabled ? performance.now() : 0
    let outcome: 'success' | 'error' = 'error'
    let lease: Lease | undefined
    try {
      lease = await this.acquire(options)
      const {lane, release} = lease
      const signal = AbortSignal.any([this.signal, lane.socket.signal, ...(options.signal ? [options.signal] : [])])
      checkSignal(signal)
      const exchange = Promise.resolve().then(async () => {
        checkSignal(signal)
        await lane.send({id:1n, fn:(CONTROL_PREFIX + 'file.chunk'), args, error:null})
        checkSignal(signal)
        return lane.read()
      })
      const reply = await waitFor(exchange, signal, options.timeoutMs ?? this.owner.config.timeoutMs ?? 30000)
      if (reply.id !== 1n || reply.fn) throw new Error('Chunk acknowledgement missing')
      release(true)
      outcome = 'success'
      return reply.result
    } catch (error) {lease?.release(false); throw error}
    finally {this.recordRPC('rpc.client', CONTROL_PREFIX + 'file.chunk', outcome, this.telemetryEnabled ? performance.now() - started : 0, undefined, undefined)}
  }
  async openStream<T>(method: string, args: unknown, options: CallOptions): Promise<RpcStream<T>> {
    const trace = this.streamTrace(options)
    const signal = options.signal ? AbortSignal.any([this.signal, options.signal]) : this.signal
    checkSignal(signal)
    args = this.owner.convertWireValue(method, args, 0, true)
    if (this.nextStreamID === MAX_UINT64) throw new Error('Stream ID limit')
    const id = ++this.nextStreamID
    const opening = this.channel.openStream({signal})
    let channel: ChannelStream
    try { channel = await waitFor(opening, signal, options.timeoutMs ?? 15000) }
    catch (error) { void opening.then(value => value.close(), () => {}); throw error }
    const lane = this.lane(channel)
    let active = true
    const release = (reuse: boolean) => {
      if (!active) return
      active = false
      signal.removeEventListener('abort', abort)
      if (!reuse) void Promise.resolve().then(() => this.channel.cancel(id, true)).catch(() => {})
      channel.close(reuse)
    }
    const abort = () => release(false)
    signal.addEventListener('abort', abort, {once:true})
    try {
      checkSignal(signal)
      const ready = await this.streamHandshake(lane, {fn:method, args, id:1n, stream_id:id, error:null, ...trace},
        AbortSignal.any([signal, channel.signal]), options.timeoutMs ?? 15000)
      if (ready.fn !== stream + 'ready') throw new Error('Missing stream confirmation')
      return new Stream<T>(lane, release, false, value => this.owner.convertWireValue(method, value, 1, false) as T)
    } catch (error) { release(false); throw error }
  }

  private async acceptLoop(): Promise<void> {
    while (!this.closed && !this.signal.aborted) {
      const channel = await this.channel.acceptStream(this.signal)
      void this.serveStream(channel).catch(() => channel.close())
    }
  }
  private async serveStream(channel: ChannelStream): Promise<void> {
    const lane = this.lane(channel)
    const parent = AbortSignal.any([channel.signal, this.inboundLifetime.signal])
    let request: ReturnType<typeof requestScope> | undefined
    let id: bigint | undefined
    let writing = false
    const read = (signal: AbortSignal, timeoutMs?: number) => {
      checkSignal(signal)
      return waitFor(Promise.resolve().then(() => {
        checkSignal(signal)
        return lane.read()
      }), signal, timeoutMs)
    }
    const send = (message: RpcEnvelope, signal: AbortSignal, timeoutMs?: number) => {
      checkSignal(signal)
      return waitFor(Promise.resolve().then(async () => {
        checkSignal(signal)
        writing = true
        try { await lane.send(message) }
        finally { writing = false }
      }), signal, timeoutMs)
    }
    try {
      const first = await read(parent, 15000)
      const method = first.fn
      if (!method || first.id !== 1n) throw new Error('Unknown stream method')
      const peer = channel.peer
      if (peer?.method && peer.method !== method) throw new Error('Peer method mismatch')
      const handler = peer ? this.peerHandlers.get(method) : this.handlers.get(method)
      if (!handler) throw new Error('Unknown stream method')
      if (first.stream_id && this.inboundStreams.has(first.stream_id)) throw new Error('Duplicate incoming stream ID')
      request = requestScope(parent, Number(first.budget_us ?? 0), false)
      const signal = request.signal
      if (first.stream_id) {
        id = first.stream_id
        this.inboundStreams.set(id, request.controller)
      }
      await send({fn:stream+'ready', error:null}, signal)
      const io = new Stream({read:() => read(signal), send:message => send(message, signal)}, () => {
        // After a deadline, leave the lane open for a terminal error if the writer is free.
        if (!signal.aborted) channel.close()
      }, true)
      const trace = first.traceparent && validTraceparent(first.traceparent)
        ? {traceparent:first.traceparent, ...(first.tracestate ? {tracestate:first.tracestate} : {})}
        : this.telemetryEnabled ? createTraceContext() : undefined
      const context = {signal, session:this.info, ...(trace ? {trace} : {})}
      checkSignal(signal)
      const running = Promise.resolve().then(() => {
        checkSignal(signal)
        const args = this.owner.convertWireValue(method, first.args, 0, false)
        return peer
          ? (handler as PeerHandler)(peer.id, args, io, signal, context)
          : (handler as StreamHandler)(args, io, signal, context)
      })
      const result = await waitFor(running, signal)
      checkSignal(signal)
      await waitFor(io.finishIncoming(), signal)
      await send({id:1n, result:this.owner.convertWireValue(method, result, 1, true) ?? {}, error:null}, signal)
      if (peer && !signal.aborted) await read(signal, 3000).catch(() => {})
    } catch (error) {
      const signal = request?.signal ?? parent
      // A stalled write cannot be overtaken by an error frame. A caller that
      // canceled explicitly has also stopped waiting for a reply.
      if (!parent.aborted && !writing && (!signal.aborted || signal.reason instanceof TimeoutError)) {
        const failure = inboundError(signal.aborted ? signal.reason : error, signal)
        // Stop any remaining handler I/O before writing a terminal response.
        request?.controller.abort(abortError())
        await send({id:1n, error:failure}, parent, 1000).catch(() => {})
      }
    } finally {
      if (id) this.inboundStreams.delete(id)
      request?.dispose()
      channel.close()
    }
  }
  close(error = new ConnectionError()): void {
    if (this.closed) return
    this.closed = true
    this.controls.close()
    this.abandoned.clear()
    this.inboundLifetime.abort(error)
    this.inboundCalls.clear()
    this.inboundStreams.clear()
    try { this.channel.close(error) } catch { /* Continue releasing pending RPCs. */ }
    for (const entry of this.pending.values()) entry.reject(error)
    this.pending.clear()
    this.owner.lost(this)
  }
}
