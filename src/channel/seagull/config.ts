import type { Serializer } from '../../serialization.js'
import type { Compressor } from '../../compression.js'
import type { RpcChannel } from '../index.js'
import type { ProtectionOptions } from './internal/protection.js'
import type { WebSocketFactory } from './internal/socket.js'
import type { ChannelDriver } from './internal/transport.js'
import type { PeerDriver } from './internal/peer.js'

export type CompressionMode = 'off' | 'zstd' | 'zstd-dict'

/** The application owns this store. Without it, the dictionary lasts only for this session.
 * Implementations must respect the signal, support concurrent calls, and copy stored bytes.
 */
export interface DictionaryStore {
  load(hash: string, signal: AbortSignal): Promise<Uint8Array | undefined>
  save(hash: string, dictionary: Uint8Array, signal: AbortSignal): Promise<void>
}

/** Configuration for WebSocket bootstrap and subsequent Seagull route selection. */
export interface SeagullChannelConfig extends ProtectionOptions {
  url?: string
  /** When omitted, the client accepts the server-selected mode. */
  compression?: CompressionMode
  serializer?: Serializer
  compressor?: Compressor
  dictionaryStore?: DictionaryStore
  wasmURL?: string
  webSocketFactory?: WebSocketFactory
  enableWebRTC?: boolean
  peerTimeoutMs?: number
  maxStreamConnections?: number
  streamIdleMs?: number
  iceServers?: RTCIceServer[]
  enableResumption?: boolean
  resumptionScope?: string
}

export interface SeagullTransportConfig extends SeagullChannelConfig {
  transports?: readonly ChannelDriver[]
  peerDrivers?: readonly PeerDriver[]
}

type ConnectOptions = Parameters<RpcChannel['connect']>[0]
export type SeagullConnectionConfig = SeagullTransportConfig & Pick<ConnectOptions, 'credentials' | 'telemetry' | 'logger' | 'onSession'>
