import { messagePack } from '../../serialization.js'
import type { SeagullChannelConfig } from './config.js'

const formatID = /^[a-z][a-z0-9._-]{0,63}$/

/** Configuration and negotiation policy shared by bootstrap and migration. */
export function validateFormats(config: SeagullChannelConfig): void {
  if (config.compression !== undefined && !['off', 'zstd', 'zstd-dict'].includes(config.compression)) {
    throw new Error('Unknown RPC compression mode')
  }
  const serializer = config.serializer
  if (serializer && (
    typeof serializer.id !== 'string' || !formatID.test(serializer.id) ||
    (serializer.id === 'msgpack' && serializer !== messagePack) ||
    typeof serializer.encode !== 'function' || typeof serializer.decode !== 'function'
  )) throw new Error('Invalid serializer')

  const compressor = config.compressor
  if (compressor && (
    typeof compressor.id !== 'string' || !formatID.test(compressor.id) || ['off', 'zstd', 'zstd-dict'].includes(compressor.id) ||
    typeof compressor.create !== 'function' || config.compression !== undefined
  )) throw new Error('Invalid compressor')

  const protection = config.protection
  if (protection && (
    typeof protection.id !== 'string' || !formatID.test(protection.id) || protection.id === 'seagull' ||
    typeof protection.handshake !== 'function' ||
    (protection.peer !== undefined && typeof protection.peer !== 'function')
  )) throw new Error('Invalid protection provider')
  if (protection && (config.serverPublicKey !== undefined || config.serverKeyID !== undefined || config.serverMLDSAPublicKey !== undefined)) {
    throw new Error('Pinned keys cannot be combined with a custom protection provider')
  }
  if (!protection && (!config.serverPublicKey || !config.serverKeyID)) {
    throw new Error('A server key and key ID are required')
  }
}

export function requestedFormats(config: SeagullChannelConfig): {Compression: string; Serializer: string; Protection: string} {
  return {
    Compression: config.compressor?.id ?? config.compression ?? 'zstd-dict',
    Serializer: config.serializer?.id ?? 'msgpack',
    Protection: config.protection?.id ?? 'seagull',
  }
}

/** An absent serializer or protection field means only the built-in format. */
export function confirmFormats(config: SeagullChannelConfig, args: Record<string, unknown>, activeCompression?: string): string {
  const serializer = args.Serializer === undefined ? 'msgpack' : args.Serializer
  const protection = args.Protection === undefined ? 'seagull' : args.Protection
  const requested = requestedFormats(config)
  if (serializer !== requested.Serializer || protection !== requested.Protection) {
    throw new Error('The server did not confirm the serializer or protection provider')
  }
  const compression = args.Compression
  if (typeof compression !== 'string') throw new Error('Invalid server compression mode')
  if ((compression === 'zstd-dict') !== (args.Dictionary != null)) {
    throw new Error('Invalid server compression dictionary')
  }
  if (activeCompression !== undefined) {
    if (compression !== activeCompression) throw new Error('Compression mode changed during migration')
    return compression
  }
  if (config.compressor) {
    if (compression !== config.compressor.id) throw new Error('Invalid server compression mode')
    return compression
  }
  if (!['off', 'zstd', 'zstd-dict'].includes(compression)) throw new Error('Invalid server compression mode')
  if (config.compression === 'off' && compression !== 'off') throw new Error('Invalid server compression mode')
  if (config.compression === 'zstd' && compression === 'zstd-dict') throw new Error('Invalid server compression mode')
  return compression
}
