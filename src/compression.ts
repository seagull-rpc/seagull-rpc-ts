import { sha256 } from '@noble/hashes/sha2.js'
import { concat, hex, MESSAGE_LIMIT } from './bytes.js'
import { ZstdCodec } from './zstd.js'

/** Implementations must enforce limit before allocating decompressed output. */
export interface CompressionCodec {
  compress(data: Uint8Array): Uint8Array
  decompress(data: Uint8Array, limit: number): Uint8Array
  close?(): void
}
export interface Compressor {
  readonly id: string
  create(): CompressionCodec | Promise<CompressionCodec>
}

/** Shared framing and resource ownership for all compression backends. */
export class Compression {
  readonly hash: string
  private closed = false

  private constructor(
    private dictionary: Uint8Array,
    readonly enabled: boolean,
    private backend: CompressionCodec | undefined,
    private threshold: number,
  ) {
    this.hash = dictionary.length ? hex(sha256(dictionary)) : ''
  }

  static async create(dictionary?: Uint8Array, wasmURL?: string, enabled = true, compressor?: Compressor): Promise<Compression> {
    if (!enabled) {
      if (dictionary?.length) throw new Error('A dictionary requires compression to be enabled')
      return new Compression(new Uint8Array(), false, undefined, 0)
    }
    if (compressor && dictionary?.length) throw new Error('A custom compressor cannot use a Zstandard dictionary')
    const copied = dictionary ? Uint8Array.from(dictionary) : new Uint8Array()
    let backend: CompressionCodec | undefined
    try {
      backend = compressor ? await compressor.create() : await ZstdCodec.create(copied, wasmURL)
      if (!backend || typeof backend.compress !== 'function' || typeof backend.decompress !== 'function' || (backend.close !== undefined && typeof backend.close !== 'function')) {
        throw new Error('Invalid compression codec')
      }
    } catch (error) {
      try { if (typeof backend?.close === 'function') backend.close() } finally { copied.fill(0) }
      throw error
    }
    // The built-in Zstandard threshold preserves the existing wire behavior.
    return new Compression(copied, true, backend, compressor ? 0 : 1024)
  }

  dictionaryBytes(): Uint8Array | undefined {
    return this.hash && !this.closed ? this.dictionary.slice() : undefined
  }

  compress(payload: Uint8Array): Uint8Array<ArrayBuffer> {
    if (this.closed || payload.length > MESSAGE_LIMIT) throw new Error('The compression codec is closed or the payload exceeds the limit')
    if (this.backend && payload.length > this.threshold) {
      const compressed = this.backend.compress(payload)
      if (!(compressed instanceof Uint8Array)) throw new Error('Invalid compressor output')
      if (compressed.length < payload.length) return concat(new Uint8Array([1]), compressed)
    }
    return concat(new Uint8Array([0]), payload)
  }

  decompress(data: Uint8Array, max = MESSAGE_LIMIT): Uint8Array {
    if (this.closed || !Number.isSafeInteger(max) || max <= 0 || max > MESSAGE_LIMIT || data.length === 0 || data.length > max + 1) {
      throw new Error('Invalid compressed payload or size limit')
    }
    if (data[0] === 0) return data.subarray(1)
    if (!this.backend || data[0] !== 1) throw new Error('Unknown compression flags')
    const decoded = this.backend.decompress(data.subarray(1), max)
    if (!(decoded instanceof Uint8Array) || decoded.length > max) throw new Error('Decoded payload exceeds the limit')
    return decoded
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    try { this.backend?.close?.() } finally { this.dictionary.fill(0) }
  }
}
