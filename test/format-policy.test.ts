import { expect, it } from 'vitest'
import { confirmFormats, requestedFormats } from '../src/channel/seagull/format-policy.js'
import type { SeagullChannelConfig } from '../src/channel/seagull/index.js'

const standard: SeagullChannelConfig = {serverPublicKey:new Uint8Array(32), serverKeyID:'test'}
const ready = {Compression:'off'}

it('requires negotiated formats and dictionary to agree at bootstrap and migration', () => {
  expect(requestedFormats(standard)).toEqual({Compression:'zstd-dict', Serializer:'msgpack', Protection:'seagull'})
  expect(confirmFormats(standard, ready)).toBe('off')
  expect(() => confirmFormats(standard, {...ready, Serializer:null})).toThrow()
  expect(() => confirmFormats(standard, {...ready, Protection:'other'})).toThrow()
  expect(() => confirmFormats(standard, {...ready, Dictionary:{}})).toThrow()
  expect(() => confirmFormats(standard, ready, 'zstd')).toThrow()
  expect(confirmFormats(standard, ready, 'off')).toBe('off')
})
