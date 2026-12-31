// Static ES module loaded directly by Chrome. Keep this file free of Node APIs.
const paths = []
let compressed = 0
let expanded = 0

const runs = {
  id: 'test-rle',
  create() {
    return {
      compress(data) {
        const out = []
        for (let i = 0; i < data.length;) {
          let n = 1
          while (i + n < data.length && n < 255 && data[i + n] === data[i]) n++
          out.push(n, data[i])
          i += n
        }
        if (out.length < data.length) compressed++
        return Uint8Array.from(out)
      },
      decompress(data, limit) {
        let size = 0
        for (let i = 0; i < data.length; i += 2) {
          size += data[i]
          if (i + 1 === data.length || !data[i] || size > limit) throw new Error('Bad RLE')
        }
        const out = new Uint8Array(size)
        let at = 0
        for (let i = 0; i < data.length; i += 2) {
          out.fill(data[i + 1], at, at + data[i])
          at += data[i]
        }
        expanded++
        return out
      },
    }
  },
}

function tagged(base) {
  return {
    id: 'test-tag',
    encode(message) {
      const data = base.encode(message)
      const result = new Uint8Array(1 + data.length)
      result[0] = 42
      result.set(data, 1)
      return result
    },
    decode(data) {
      if (data[0] !== 42) throw new Error('Missing test tag')
      return base.decode(data.subarray(1))
    },
  }
}

// This path deliberately uses only strings and exact small integer IDs.
const json = {
  id: 'json',
  encode(message) {
    return new TextEncoder().encode(JSON.stringify(message, (_, x) => {
      if (typeof x !== 'bigint') return x
      if (!Number.isSafeInteger(Number(x))) throw new Error('Unsafe JSON integer')
      return Number(x)
    }))
  },
  decode(data) {
    return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(data))
  },
}

async function run() {
  for (const key of ['process', 'require', 'Buffer']) {
    if (key in globalThis) throw new Error('Node global: ' + key)
  }
  const { RpcClient, SeagullChannel, messagePack } = await import('./seagull.js')
  const cases = [
    ['default', {}],
    ['custom', {serializer: tagged(messagePack), compressor: runs}],
    ['json', {serializer: json, enableWebRTC: false}],
  ]
  for (const [name, extra] of cases) {
    const channel = new SeagullChannel({
      url: 'ws://' + location.host + '/' + name,
      serverPublicKey: document.querySelector('[name=pin]').content,
      serverKeyID: 'browser',
      iceServers: [],
      ...extra,
    })
    const client = new RpcClient({channel, credentials: new Uint8Array()})
    client.register('Client.Echo', ({Value}) => ({Value: Value + '!'}))
    try {
      await client.connect()
      const session = client.session.sessionID
      for (const path of name === 'json' ? ['ws'] : ['ws', 'webrtc']) {
        const until = performance.now() + 12000
        while (client.session?.activeTransport !== path && performance.now() < until) {
          await new Promise(resolve => setTimeout(resolve, 25))
        }
        if (client.session?.activeTransport !== path || client.session.sessionID !== session) {
          throw new Error('Failed migration for ' + name + '/' + path)
        }
        const before = expanded
        const Value = name + ' Привіт ' + path + 'x'.repeat(8192)
        const response = await client.call('Demo.Echo', {Value})
        if (response.Value !== Value + '!') throw new Error('Callback mismatch')
        if (name === 'custom' && (!compressed || expanded <= before)) throw new Error('No custom compression')
        paths.push(name + '/' + path)
      }
    } finally {
      client.close()
    }
  }
}

try {
  await run()
  await fetch('/result', {method: 'POST', body: JSON.stringify({paths})})
} catch (error) {
  await fetch('/result', {method: 'POST', body: JSON.stringify({paths, error: String(error) + ' after ' + paths.join(',')})})
}
