import assert from 'node:assert/strict'
import { RpcClient, SeagullChannel, messagePack } from './seagull.js'
import { createClient } from './api.gen.ts'

const [, , url, serverPublicKey] = process.argv
const client = new RpcClient({
  channel: new SeagullChannel({url, serverPublicKey, serverKeyID: 'roundtrip', enableWebRTC: false}),
})
try {
  const api = createClient(client)
  await client.connect()
  const small = [2, 1.1, 3.4028234663852886e38, NaN, Infinity, -Infinity]
  const wide = [2, 1.1, 2 ** 60, 1e300, Number.MIN_VALUE, NaN, Infinity, -Infinity]
  const when = new Date('2026-12-31T13:00:00.125Z')
  const q = {
    Small: 1.1, SmallPtr: 2, SmallList: small, Wide: 1.1, WidePtr: 1e300, WideList: wide,
    When: when, History: [null, when], Raw: new TextEncoder().encode('{"value": 1}'),
    Failure: {Code: 7, Msg: 'example'},
  }
  const expected = {...q, Small: Math.fround(q.Small), SmallList: small.map(Math.fround)}
  assert.deepEqual(await api.Demo.Floats(q), expected)
  assert.deepEqual(await client.callBatch([{method: 'Demo.Floats', args: q}]), [{result: expected}])
  await assert.rejects(api.Demo.Floats({...q, SmallPtr: 1e40}), /outside the float32 range/)
  assert.throws(() => messagePack.encode({args: {Integer: 2 ** 60}, error: null}), /Use bigint/)
} catch (error) {
  console.error(error.stack)
  process.exitCode = 1
} finally {
  client.close()
}
