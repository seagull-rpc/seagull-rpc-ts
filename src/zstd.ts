import * as zstd from '@bokuweb/zstd-wasm'
import { concat } from './bytes.js'
import type { CompressionCodec } from './compression.js'

// Two SDK copies may resolve to one Zstandard module. Initializing it twice
// replaces the WASM memory behind live compression contexts.
type Init = (path?: string) => Promise<void>
const runtimes = Symbol.for('@seagull/rpc.zstd.runtimes')
type Scope = typeof globalThis & { [runtimes]?: WeakMap<Init, Promise<void>> }

function initialize(wasmURL?: string): Promise<void> {
  const shared = (globalThis as Scope)[runtimes] ??= new WeakMap<Init, Promise<void>>()
  const init: Init = zstd.init
  let ready = shared.get(init)
  if (!ready) {
    ready = init(wasmURL).catch(error => { shared.delete(init); throw error })
    shared.set(init, ready)
  }
  return ready
}

/** frames checks the frame content size and window before WASM allocation, including for concatenated frames. */
function frames(data: Uint8Array, max: number, maxWindow = max): Uint8Array[] {
  const parts: Uint8Array[] = []
  let pos = 0, knownTotal = 0n
  const read = (n: number): bigint => {
    if (pos + n > data.length) throw new Error('Truncated Zstandard frame')
    let value = 0n
    for (let i = 0; i < n; i++) value |= BigInt(data[pos++]!) << BigInt(8 * i)
    return value
  }
  while (pos < data.length) {
    const start = pos, magic = read(4)
    if ((magic & 0xfffffff0n) === 0x184d2a50n) {
      const size = Number(read(4)); if (size > data.length - pos) throw new Error('Truncated skippable frame')
      pos += size; continue
    }
    if (magic !== 0xfd2fb528n) throw new Error('Invalid Zstandard magic number')
    const descriptor = Number(read(1))
    if (descriptor & 0x18) throw new Error('Invalid Zstandard frame descriptor')
    const single = Boolean(descriptor & 32)
    if (!single) {
      const window = Number(read(1)), base = 2 ** (10 + (window >>> 3))
      if (base + base / 8 * (window & 7) > maxWindow) throw new Error('Zstandard window exceeds the limit')
    }
    read([0, 1, 2, 4][descriptor & 3]!)
    const flag = descriptor >>> 6, fcsBytes = flag === 0 ? (single ? 1 : 0) : [0, 2, 4, 8][flag]!
    if (fcsBytes) {
      const size = read(fcsBytes) + (flag === 1 ? 256n : 0n)
      knownTotal += size
      if (knownTotal > BigInt(max)) throw new Error('Decoded Zstandard data exceeds the limit')
    }
    let last = false
    while (!last) {
      const block = Number(read(3)); last = Boolean(block & 1)
      const type = (block >>> 1) & 3, size = block >>> 3
      if (type === 3 || size > 128 * 1024) throw new Error('Invalid Zstandard block')
      const stored = type === 1 ? 1 : size
      if (stored > data.length - pos) throw new Error('Truncated Zstandard block')
      pos += stored
    }
    if (descriptor & 4) read(4)
    parts.push(data.subarray(start, pos))
  }
  if (parts.length === 0) throw new Error('Empty Zstandard payload')
  return parts
}

/** Zstandard backend; framing and limits are owned by Compression. */
export class ZstdCodec implements CompressionCodec {
  private cctx = 0
  private dctx = 0
  private closed = false

  private constructor(private dictionary: Uint8Array) {
    if (dictionary.length) {
      this.cctx = zstd.createCCtx()
      try { this.dctx = zstd.createDCtx() }
      catch (error) { zstd.freeCCtx(this.cctx); throw error }
    }
  }

  static async create(dictionary: Uint8Array, wasmURL?: string): Promise<ZstdCodec> {
    if (dictionary.length && (dictionary.length < 8 || new DataView(dictionary.buffer, dictionary.byteOffset, dictionary.byteLength).getUint32(0, true) !== 0xec30a437)) {
      throw new Error('Invalid Zstandard dictionary')
    }
    await initialize(wasmURL)
    const codec = new ZstdCodec(dictionary)
    try {
      if (dictionary.length) codec.decompress(codec.compress(new Uint8Array(2048)), 2048)
      return codec
    } catch (error) { codec.close(); throw error }
  }

  compress(payload: Uint8Array): Uint8Array {
    if (this.closed) throw new Error('The Zstandard codec is closed')
    return this.dictionary.length
      ? zstd.compressUsingDict(this.cctx, payload, this.dictionary, 3)
      : zstd.compress(payload, 3)
  }

  decompress(data: Uint8Array, max: number): Uint8Array {
    if (this.closed) throw new Error('The Zstandard codec is closed')
    const parts = frames(data, max), out: Uint8Array[] = []
    let size = 0
    for (const part of parts) {
      frames(part, max - size, max)
      const opts = { defaultHeapSize: max - size }
      const result = this.dictionary.length
        ? zstd.decompressUsingDict(this.dctx, part, this.dictionary, opts)
        : zstd.decompress(part, opts)
      size += result.length
      if (size > max) throw new Error('Decoded payload exceeds the limit')
      out.push(result)
    }
    return out.length === 1 ? out[0]! : concat(...out)
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    if (this.cctx) zstd.freeCCtx(this.cctx)
    if (this.dctx) zstd.freeDCtx(this.dctx)
  }
}
