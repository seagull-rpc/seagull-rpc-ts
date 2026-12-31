import type { RpcEnvelope } from '../protocol.js'
import type { ChannelTelemetry } from './telemetry.js'
import type { ChannelLogger } from './logger.js'

/** Ordered duplex stream of RPC envelopes, independent of the physical carrier. */
export interface ChannelStream {
  readonly peer?: ChannelPeer
  readonly signal: AbortSignal
  send(message: RpcEnvelope): Promise<void>
  receive(): Promise<RpcEnvelope>
  close(reuse?: boolean): void
}

export interface ChannelStats {
  readonly transport: string
  readonly [name: string]: string | number | boolean
}

/** A peer target is optional for ordinary application streams. */
export interface StreamOptions {
  readonly signal: AbortSignal
  readonly peer?: {readonly target: string; readonly method: string}
}
export interface ChannelPeer { readonly id: string; readonly route: string; readonly method?: string }

/** A request can fail because its physical route was lost while the session survives. */
export interface ChannelFailure { readonly kind: 'failure'; readonly requestID: bigint; readonly error: Error }

/** Local delivery information for a channel that can change routes within a session. */
export interface ChannelDelivery {
  readonly kind: 'delivery'
  readonly message: RpcEnvelope
  /** Use the same signal for all frames received on one route. Abort it when that route closes. */
  readonly origin: AbortSignal
  /** Required for tagged requests. Reply on the original route or discard if it has closed. */
  readonly reply?: (message: RpcEnvelope) => Promise<void>
}
export type ChannelMessage = RpcEnvelope | ChannelDelivery | ChannelFailure

/** Controls belong to one connection attempt and become callable after connect. */
export interface ChannelControls {
  register(name: string, handler: (args: unknown, signal: AbortSignal) => unknown | Promise<unknown>): void
  call<T>(name: string, args: unknown, options?: {signal?: AbortSignal; timeoutMs?: number}): Promise<T>
}

/** General information about the authenticated session. Use statistics() for driver-specific data. */
export interface SessionInfo {
  readonly sessionID: string
  readonly channelID: string
  readonly activeTransport: string
  readonly role?: string
}

/** A logical authenticated session. All methods are required for every channel. */
export interface ChannelSession {
  readonly connected: boolean
  readonly signal: AbortSignal
  readonly info: SessionInfo
  send(message: RpcEnvelope, signal: AbortSignal): Promise<void>
  receive(signal: AbortSignal): Promise<ChannelMessage>
  openStream(options: StreamOptions): Promise<ChannelStream>
  acceptStream(signal: AbortSignal): Promise<ChannelStream>
  cancel(id: bigint, stream: boolean): Promise<void>
  statistics(): ChannelStats
  hold(): () => void
  close(error?: Error): void
}

/** connect completes authentication before returning a session. */
export interface RpcChannel {
  clearResumption?(): Promise<void>
  close(): void
  connect(options: {signal: AbortSignal; credentials: () => Promise<Uint8Array>; controls: ChannelControls; telemetry: ChannelTelemetry; logger: ChannelLogger; onSession?: ((info: SessionInfo) => void) | undefined}): Promise<ChannelSession>
}

/** Reject incomplete implementations before the session is exposed to RPC. */
export function validateSession(session: ChannelSession): void {
  if (!session || typeof session.connected !== 'boolean' || !session.signal || typeof session.signal.addEventListener !== 'function' || !session.info ||
      typeof session.send !== 'function' || typeof session.receive !== 'function' ||
      typeof session.openStream !== 'function' || typeof session.acceptStream !== 'function' ||
      typeof session.cancel !== 'function' || typeof session.statistics !== 'function' || typeof session.hold !== 'function' || typeof session.close !== 'function') {
    throw new Error('The logical channel does not implement the complete contract')
  }
}
