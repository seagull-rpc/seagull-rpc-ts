import { expect, it, vi } from 'vitest'
import * as zstd from '@bokuweb/zstd-wasm'
import { Compression } from '../src/compression.js'

vi.mock(import('@bokuweb/zstd-wasm'), async importOriginal => {
  const wasm = await importOriginal()
  return { ...wasm, init: vi.fn(wasm.init) }
})

it('initializes a shared Zstandard runtime once across SDK copies and retries a failed load', async () => {
  vi.mocked(zstd.init).mockRejectedValueOnce(new Error('load failed'))
  await expect(Compression.create()).rejects.toThrow('load failed')

  vi.resetModules()
  const { Compression: Other } = await import('../src/compression.js')
  expect(Other).not.toBe(Compression)

  const [first, second] = await Promise.all([Compression.create(), Other.create()])
  try {
    expect(zstd.init).toHaveBeenCalledTimes(2)
    const bytes = new Uint8Array(33_000).fill(61)
    const frame = second.compress(bytes)
    expect(frame[0]).toBe(1)
    expect(first.decompress(frame)).toEqual(bytes)
    expect(second.decompress(first.compress(bytes))).toEqual(bytes)
  } finally {
    first.close()
    second.close()
  }
})

it('uses shared framing and preserves each backend threshold and cleanup', async () => {
  const close = vi.fn()
  const compress = vi.fn(() => new Uint8Array([7]))
  const custom = await Compression.create(undefined, undefined, true, {
    id:'small', create:() => ({compress, decompress:(_bytes, limit) => new Uint8Array(limit), close}),
  })
  const standard = await Compression.create()
  try {
    expect(custom.compress(new Uint8Array(3))[0]).toBe(1)
    expect(compress).toHaveBeenCalledTimes(1)
    expect(standard.compress(new Uint8Array(1024))[0]).toBe(0)
    expect(standard.compress(new Uint8Array(1025))[0]).toBe(1)
    expect(() => custom.decompress(new Uint8Array([2, 0]), 8)).toThrow()
    expect(() => standard.decompress(new Uint8Array([2, 0]), 8)).toThrow()
  } finally { custom.close(); custom.close(); standard.close() }
  expect(close).toHaveBeenCalledTimes(1)
  expect(() => custom.compress(new Uint8Array(3))).toThrow()
})

it('closes an invalid backend created by a custom compressor', async () => {
  const close = vi.fn()
  await expect(Compression.create(undefined, undefined, true, {
    id:'invalid', create:() => ({close} as unknown as import('../src/compression.js').CompressionCodec),
  })).rejects.toThrow()
  expect(close).toHaveBeenCalledTimes(1)
})
