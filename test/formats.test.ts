import { expect, it, vi } from 'vitest'
import { WireCodec } from '../src/wire.js'
import { messagePack } from '../src/serialization.js'
import type { Serializer } from '../src/serialization.js'
import type { Compressor } from '../src/compression.js'

const envelope = {fn:'Example.Echo', args:{value:'hello'}, error:null}
const serializer: Serializer = {
  id:'json',
  encode: value => new TextEncoder().encode(JSON.stringify(value)),
  decode: bytes => JSON.parse(new TextDecoder('utf-8', {fatal:true}).decode(bytes)) as unknown,
}

it('uses custom serializer while disabled compression remains plain and bootstrap is MessagePack', async () => {
  const create = vi.fn(() => {throw new Error('must not initialize')})
  const codec = await WireCodec.create(undefined, undefined, false, {serializer, compressor:{id:'example', create}})
  try {
    const encoded = codec.encode(envelope)
    expect(encoded[0]).toBe(0)
    expect(codec.decode(encoded)).toEqual(envelope)
    expect(create).not.toHaveBeenCalled()
    const bootstrap = codec.encodeBootstrap(envelope)
    expect(bootstrap[0]).toBe(0)
    expect(messagePack.decode(bootstrap.subarray(1))).toEqual(envelope)
  } finally {codec.close()}
})

it('frames custom compression, only transmits a gain, applies limit and closes once', async () => {
  const close = vi.fn(), compress = vi.fn((bytes:Uint8Array) => bytes.length > 3 ? new Uint8Array([bytes.length]) : bytes)
  const decompress = vi.fn((bytes:Uint8Array, limit:number) => { if (bytes[0]! > limit) throw new Error('limit'); return new Uint8Array(bytes[0]!) })
  const compressor: Compressor = {id:'test', create:async () => ({compress, decompress, close})}
  const codec = await WireCodec.create(undefined, undefined, true, {compressor})
  try {
    expect(codec.compression.compress(new Uint8Array([1,2]))).toEqual(new Uint8Array([0,1,2]))
    expect(codec.compression.compress(new Uint8Array(5))).toEqual(new Uint8Array([1,5]))
    expect(codec.compression.decompress(new Uint8Array([1,5]), 5)).toEqual(new Uint8Array(5))
    expect(() => codec.compression.decompress(new Uint8Array([1,5]), 4)).toThrow('limit')
    expect(decompress).toHaveBeenCalledWith(new Uint8Array([5]), 4)
  } finally {codec.close(); codec.close()}
  expect(close).toHaveBeenCalledTimes(1)
})

it('rejects an over-limit custom decoder result and malformed serializer output', async () => {
  const codec = await WireCodec.create(undefined, undefined, true, {compressor:{id:'bad', create:() => ({compress:bytes=>bytes, decompress:()=>new Uint8Array(100)})}})
  try { expect(() => codec.compression.decompress(new Uint8Array([1,1]), 4)).toThrow() }
  finally {codec.close()}
  const bad = await WireCodec.create(undefined, undefined, false, {serializer:{id:'bad', encode:()=>null as unknown as Uint8Array, decode:()=>null}})
  try {expect(() => bad.encode(envelope)).toThrow(); expect(() => bad.decode(new Uint8Array([0,1]))).toThrow()}
  finally {bad.close()}
})

it('rejects a serializer returning undefined', async () => {
  const codec = await WireCodec.create(undefined, undefined, false, {serializer:{id:'bad', encode:messagePack.encode, decode:()=>undefined}})
  try { expect(() => codec.decode(new Uint8Array([0,1]))).toThrow() }
  finally { codec.close() }
})
