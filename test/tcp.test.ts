import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { execFileSync, spawn, type ChildProcess } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { createHandshake, finishHandshake } from '../src/channel/seagull/internal/crypto.js'
import { tcpTransport } from '../src/transports/tcp/index.js'

let process: ChildProcess
let directory: string
let fixture: {address:string; publicKey:string; keyID:string}
beforeAll(async () => {
  directory = mkdtempSync(join(tmpdir(), 'seagull-tcp-'))
  const binary = join(directory, 'server')
  execFileSync('go', ['build', '-o', binary, './channel/seagull/transport/tcp/testdata/server'], {cwd:'../seagull-rpc'})
  process = spawn(binary, [], {stdio:['ignore', 'pipe', 'inherit']})
  fixture = await new Promise((resolve, reject) => {
    const lines = createInterface({input:process.stdout!})
    lines.once('line', line => { lines.close(); resolve(JSON.parse(line) as typeof fixture) })
    process.once('error', reject)
    process.once('exit', code => reject(new Error(`fixture exited ${code}`)))
  })
}, 30000)
afterAll(() => { process?.kill('SIGINT'); if (directory) rmSync(directory, {recursive:true, force:true}) })
describe('Node low-level TCP framing', () => {
  it.each([true, false])('carries a pinned handshake; trusted=%s', async trusted => {
    const [host, port] = fixture.address.split(':')
    const signal = AbortSignal.timeout(10000)
    const socket = await tcpTransport(host!, Number(port)).bootstrap!(signal)
    const key = trusted ? Uint8Array.from(Buffer.from(fixture.publicKey, 'base64')) : new Uint8Array(32).fill(42)
    const handshake = await createHandshake(key, fixture.keyID)
    try {
      await socket.send(handshake.request)
      if (trusted) {
        const result = await finishHandshake(socket, handshake, signal)
        expect(result.root).toHaveLength(32)
        result.root.fill(0)
      } else await expect(finishHandshake(socket, handshake, signal)).rejects.toThrow()
    } finally {handshake.dispose(); socket.close()}
  })
})
