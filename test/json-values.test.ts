import { expect, test } from 'vitest'
import { RpcClient } from '../src/client.js'
import type { RpcChannel } from '../src/channel/index.js'
import { convert } from '../src/wire-models.js'

test('JSON null and a nil Go pointer round-trip separately', () => {
  const types = [['ptr', 1], 'example.com/money.Amount'] as const
  const present = convert(types, 0, 'null', false, {})
  const absent = convert(types, 0, null, false, {})
  expect(present).not.toBe(absent)
  expect(convert(types, 0, present, true, {})).toBe('null')
  expect(convert(types, 0, absent, true, {})).toBe(null)
})

function checkHandlers(channel: RpcChannel) {
  new RpcClient({channel, jsonHandlers: {amount: { decode: BigInt, encode: (value: bigint) => value.toString() }}})
  // @ts-expect-error encode must accept what decode returns
  new RpcClient({channel, jsonHandlers: {amount: { decode: BigInt, encode: (value: string) => value }}})
  // @ts-expect-error encode must accept every member of the decoded union
  new RpcClient({channel, jsonHandlers: {amount: { decode: (text: string) => text ? text : null, encode: (value: string) => value }}})
}
void checkHandlers

test.each([null, undefined])('present decoder value %s survives a pointer round-trip', decoded => {
  const types = [['ptr', 1], 'example.com/money.Amount'] as const
  const key = types[1]
  const handlers = {[key]: {
    decode: () => decoded,
    encode: (value: unknown) => {
      expect(value).toBe(decoded)
      return '"N/A"'
    },
  }}
  const present = convert(types, 0, '"N/A"', false, handlers)
  const absent = convert(types, 0, null, false, handlers)
  expect(present).not.toBe(absent)
  expect(convert(types, 0, present, true, handlers)).toBe('"N/A"')
  expect(convert(types, 0, absent, true, handlers)).toBe(null)
  expect(convert(types, 0, undefined, true, handlers)).toBeUndefined()
})

test.each([null, undefined])('present decoder value %s survives a plain JSON field round-trip', decoded => {
  const types = ['example.com/money.Amount'] as const
  const handlers = {[types[0]]: {
    decode: () => decoded,
    encode: (value: unknown) => {
      expect(value).toBe(decoded)
      return '"N/A"'
    },
  }}
  const present = convert(types, 0, '"N/A"', false, handlers)
  expect(convert(types, 0, present, true, handlers)).toBe('"N/A"')
  expect(convert(types, 0, undefined, true, handlers)).toBeUndefined()
})

test.each([null, undefined])('encoder must return text, not %s', encoded => {
  const types = ['example.com/money.Amount'] as const
  const handlers = {[types[0]]: {decode: (text: string) => text, encode: () => encoded as unknown as string}}
  expect(() => convert(types, 0, 'amount', true, handlers)).toThrow('Expected JSON text')
})
