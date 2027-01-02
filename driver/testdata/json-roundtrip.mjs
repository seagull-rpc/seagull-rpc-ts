import assert from 'node:assert/strict'
import { RpcClient, SeagullChannel, JSONNull, JSONPresent } from './seagull.js'
import { createClient, bindClientChanged, bindClientEcho } from './api.gen.ts'

const [, , url, serverPublicKey] = process.argv

class Decimal {
  constructor(raw) { this.raw = raw }
}

const adapters = {
  'test/contract.Amount': {
    decode(raw) {
      if (raw === '"N/A"') return null
      if (raw === '"missing"') return undefined
      return new Decimal(raw)
    },
    encode(amount) {
      if (amount === null) return '"N/A"'
      if (amount === undefined) return '"missing"'
      return amount.raw
    },
  },
}

for (const jsonHandlers of [undefined, adapters]) {
  const price = jsonHandlers ? new Decimal('9007199254740993') : '12.50'
  const jsonNull = jsonHandlers ? new Decimal('null') : JSONNull
  const extras = jsonHandlers ? [new JSONPresent(null), new JSONPresent(undefined)] : []
  const quote = {Price: price, Extras: {net: [null, price, jsonNull, ...extras]}, Raw: new TextEncoder().encode('{"stock": 4}'), When: new Date(123456789)}
  const client = new RpcClient({
    channel: new SeagullChannel({url, serverPublicKey, serverKeyID: 'roundtrip', enableWebRTC: false}),
    jsonHandlers,
  })
  const api = createClient(client)
  let event
  bindClientChanged(client, async value => {
    event?.(value)
    return {}
  })
  bindClientEcho(client, async value => {
    assert.deepEqual(value, quote)
    return value
  })
  try {
    await client.connect()
    const changed = () => new Promise(resolve => { event = resolve })
    let notified = changed()
    assert.deepEqual(await api.Demo.Quote(quote), quote)
    assert.deepEqual(await notified, quote)
    notified = changed()
    assert.deepEqual(await client.callBatch([{method: 'Demo.Quote', args: quote}]), [{result: quote}])
    assert.deepEqual(await notified, quote)
    const stream = await api.Demo.Stream(quote)
    assert.deepEqual(await stream.result(), quote)
  } catch (error) {
    console.error(error.stack)
    process.exitCode = 1
  } finally {
    client.close()
  }
}
