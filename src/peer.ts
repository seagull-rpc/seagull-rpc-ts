import type { ByteStream, RpcStream } from './streams.js'
import type { HandlerContext } from './client.js'

export type PeerHandler = (from: string, args: unknown, io: ByteStream, signal: AbortSignal, context: HandlerContext) => Promise<unknown>
export interface PeerStream<T> extends RpcStream<T> { readonly route: string }
