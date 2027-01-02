import { encode, decode } from '@msgpack/msgpack'
import { MAX_INT64, MAX_UINT64 } from './bytes.js'
import type { RpcEnvelope } from './protocol.js'
import { WireFloat } from './wire-models.js'

export interface Serializer {
  readonly id: string
  encode(value: RpcEnvelope): Uint8Array
  decode(bytes: Uint8Array): unknown
}

function prepare(value: unknown, seen = new Set<object>(), depth = 0): unknown {
  if (depth > 100) throw new Error('MessagePack nesting exceeds the limit')
  if (value instanceof WireFloat) return value.value
  if (typeof value === 'bigint' && (value < -MAX_INT64 - 1n || value > MAX_UINT64)) throw new Error('Integer is outside the MessagePack int64/uint64 range')
  if (typeof value === 'number' && (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value)))) throw new Error('Imprecise numeric value. Use bigint')
  if (value && typeof value === 'object' && !(value instanceof Uint8Array) && !(value instanceof Date)) {
    if (seen.has(value)) throw new Error('Cyclic MessagePack value')
    seen.add(value)
    let copy: object | undefined
    for (const [key, child] of Object.entries(value)) {
      const prepared = prepare(child, seen, depth + 1)
      if (!Object.is(child, prepared)) {
        copy ??= Array.isArray(value) ? value.slice() : {...value}
        Object.defineProperty(copy, key, {value: prepared, enumerable: true, writable: true, configurable: true})
      }
    }
    seen.delete(value)
    return copy ?? value
  }
  return value
}

/** preflight checks container lengths and nesting depth before the decoder allocates memory. */
function preflight(bytes: Uint8Array): void {
  let pos = 0
  const skip = (n: number) => {
    if (n > bytes.length - pos) throw new Error('Invalid MessagePack length')
    pos += n
  }
  const length = (n: number): number => {
    if (n > bytes.length - pos) throw new Error('Invalid MessagePack length')
    let result = 0
    for (let i = 0; i < n; i++) result = result * 256 + bytes[pos++]!
    return result
  }
  const value = (depth: number): void => {
    if (depth > 100) throw new Error('MessagePack nesting exceeds the limit')
    if (pos >= bytes.length) throw new Error('Invalid MessagePack length')
    const code = bytes[pos++]!
    if (code < 128 || code >= 224 || code === 192 || code === 194 || code === 195) return
    if (code >= 160 && code < 192) { skip(code & 31); return }
    let count: number | undefined
    if (code >= 144 && code < 160) count = code & 15
    else if (code >= 128 && code < 144) count = (code & 15) * 2
    else if (code === 220 || code === 221) count = length(code === 220 ? 2 : 4)
    else if (code === 222 || code === 223) count = length(code === 222 ? 2 : 4) * 2
    if (count !== undefined) {
      if (count > bytes.length - pos) throw new Error('Invalid MessagePack container length')
      for (let i = 0; i < count; i++) value(depth + 1)
      return
    }
    if (code >= 196 && code <= 198) { skip(length([1, 2, 4][code - 196]!)); return }
    if (code >= 199 && code <= 201) { skip(length([1, 2, 4][code - 199]!) + 1); return }
    if (code >= 202 && code <= 211) { skip([4, 8, 1, 2, 4, 8, 1, 2, 4, 8][code - 202]!); return }
    if (code >= 212 && code <= 216) { skip(2 ** (code - 212) + 1); return }
    if (code >= 217 && code <= 219) { skip(length([1, 2, 4][code - 217]!)); return }
    throw new Error('Invalid MessagePack type')
  }
  value(0)
  if (pos !== bytes.length) throw new Error('Trailing MessagePack bytes')
}
/** Built-in MessagePack serializer with bounded decoder preflight. */
export const messagePack: Serializer = {
  id: 'msgpack',
  encode(value) { return encode(prepare(value), { useBigInt64: true, maxDepth: 100 }) },
  decode(bytes) {
    preflight(bytes)
    return decode(bytes, { useBigInt64: true, maxStrLength: bytes.length, maxBinLength: bytes.length, maxArrayLength: bytes.length, maxMapLength: Math.floor(bytes.length / 2), maxExtLength: bytes.length })
  },
}
