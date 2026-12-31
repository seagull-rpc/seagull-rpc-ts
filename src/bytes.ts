export const utf8 = (value: string): Uint8Array<ArrayBuffer> => new TextEncoder().encode(value)
export const hex = (value: Uint8Array): string => Array.from(value, b => b.toString(16).padStart(2, '0')).join('')
export function fromHex(value: string): Uint8Array<ArrayBuffer> {
  if (!/^(?:[0-9a-f]{2})*$/i.test(value)) throw new Error('Invalid hexadecimal encoding')
  return Uint8Array.from(value.match(/../g) ?? [], b => parseInt(b, 16))
}
export function concat(...parts: Uint8Array[]): Uint8Array<ArrayBuffer> {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0))
  let offset = 0
  for (const part of parts) { out.set(part, offset); offset += part.length }
  return out
}
export const buffer = (bytes: Uint8Array): ArrayBuffer => Uint8Array.from(bytes).buffer
export function base64(bytes: Uint8Array): string {
  let result = ''
  for (let i = 0; i < bytes.length; i += 8192) result += String.fromCharCode(...bytes.subarray(i, i + 8192))
  return btoa(result)
}
export function unbase64(value: string, size?: number): Uint8Array<ArrayBuffer> {
  if (!/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)) throw new Error('Invalid Base64 encoding')
  const out = Uint8Array.from(atob(value), c => c.charCodeAt(0))
  if (size !== undefined && out.length !== size) throw new Error('Invalid Base64 data length')
  return out
}
export function uint64(value: bigint): Uint8Array<ArrayBuffer> {
  if (value < 0n || value > MAX_UINT64) throw new Error('Value is outside the uint64 range')
  const out = new Uint8Array(8); new DataView(out.buffer).setBigUint64(0, value); return out
}
export const MAX_UINT64 = (1n << 64n) - 1n
export const MAX_INT64 = (1n << 63n) - 1n
export const MESSAGE_LIMIT = 64 * 1024 * 1024
export const HANDSHAKE_LIMIT = 16 * 1024

export function integer(value: unknown, min = 0n, max = MAX_UINT64): bigint {
  if (typeof value === 'number' && Number.isSafeInteger(value)) value = BigInt(value)
  if (typeof value !== 'bigint' || value < min || value > max) throw new Error('Invalid protocol integer')
  return value
}
export function record(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value) || value instanceof Uint8Array) throw new Error('Expected a protocol map')
  return value as Record<string, unknown>
}
export function boundedString(value: unknown, max = 128, empty = false): string {
  if (typeof value !== 'string' || (!empty && value.length === 0) || utf8(value).length > max) throw new Error('Invalid protocol string')
  return value
}
