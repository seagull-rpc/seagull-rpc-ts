import { createHandshake, finishHandshake, SecureFrames } from './crypto.js'
import { waitFor } from '../../../wait.js'
import { checkSignal } from '../../../errors.js'
import { MESSAGE_LIMIT } from '../../../bytes.js'
import type { FrameChannel } from './transport.js'
import type { RotationTrust } from './rotation.js'
import type { ResumeTicket } from './resumption.js'

/** One authenticated channel. seal adds at most 256 bytes; open authenticates before returning plaintext. */
export interface ProtectedChannel {
  seal(data: Uint8Array): Promise<Uint8Array>
  open(data: Uint8Array): Promise<Uint8Array>
  close?(): void
}
/** handshake authenticates the remote endpoint before resolving. It respects signal and closes its resources on failure.
 * Each successful result owns its keys and close releases them. peer copies key before resolving and provides equivalent protection for direct peers.
 */
export interface ProtectionDriver {
  readonly id: string
  handshake(signal: AbortSignal, conn: FrameChannel): Promise<ProtectedChannel>
  peer?(key: Uint8Array, server: boolean): Promise<ProtectedChannel>
}
export interface ProtectionOptions {
  protection?: ProtectionDriver
  serverPublicKey?: Uint8Array | string
  serverKeyID?: string
  serverMLDSAPublicKey?: Uint8Array | string
}

function closeChannel(channel: ProtectedChannel | undefined): void {
  try { channel?.close?.() } catch { /* Cleanup of other resources must continue. */ }
}

function valid(channel: ProtectedChannel): ProtectedChannel {
  if (!channel || typeof channel.seal !== 'function' || typeof channel.open !== 'function' || (channel.close !== undefined && typeof channel.close !== 'function')) throw new Error('Invalid protected channel')
  let closed = false
  return {
    async seal(data) {
      if (closed || !(data instanceof Uint8Array) || data.length > MESSAGE_LIMIT + 1) throw new Error('Invalid protected channel plaintext')
      const result = await channel.seal(data)
      if (!(result instanceof Uint8Array) || result.length > data.length + 256) throw new Error('Invalid seal result')
      return result
    },
    async open(data) {
      if (closed || !(data instanceof Uint8Array) || data.length > MESSAGE_LIMIT + 257) throw new Error('Invalid protected channel frame')
      const result = await channel.open(data)
      if (!(result instanceof Uint8Array) || result.length > MESSAGE_LIMIT + 1) throw new Error('Invalid open result')
      return result
    },
    close() { if (!closed) { closed = true; closeChannel(channel) } },
  }
}

export async function protect(config: ProtectionOptions, socket: FrameChannel, signal: AbortSignal, hash: string, trust?: RotationTrust, ticket?: ResumeTicket): Promise<{frames: ProtectedChannel; selected: string; resumed: boolean}> {
  if (config.protection) {
    const scoped = AbortSignal.any([signal, socket.signal])
    const pending = config.protection.handshake(scoped, socket)
    let frames: ProtectedChannel
    try { frames = valid(await waitFor(pending, scoped)) }
    catch (error) { void pending.then(channel => closeChannel(channel), () => {}); throw error }
    return {frames, selected:'', resumed:false}
  }
  const handshake = await createHandshake(config.serverPublicKey as Uint8Array, config.serverKeyID!, hash, ticket, config.serverMLDSAPublicKey as Uint8Array | undefined, trust)
  try {
    await socket.send(handshake.request)
    const result = await finishHandshake(socket, handshake, signal)
    try { const frames = await SecureFrames.create(result.root, true); checkSignal(signal); checkSignal(socket.signal); return {frames, selected:result.selected, resumed:result.resumed} }
    finally { result.root.fill(0) }
  } finally { handshake.dispose() }
}

export async function protectPeer(config: ProtectionOptions, key: Uint8Array, client: boolean, signal: AbortSignal): Promise<ProtectedChannel> {
  if (!config.protection) { const frames = await SecureFrames.create(key, client); checkSignal(signal); return frames }
  if (!config.protection.peer) throw new Error('The protection provider does not support direct peer connections')
  const owned = Uint8Array.from(key)
  let pending: Promise<ProtectedChannel>
  try { pending = config.protection.peer(owned, !client) }
  catch (error) { owned.fill(0); throw error }
  void pending.then(() => owned.fill(0), () => owned.fill(0))
  try { return valid(await waitFor(pending, signal)) }
  catch (error) { void pending.then(channel => closeChannel(channel), () => {}); throw error }
}
