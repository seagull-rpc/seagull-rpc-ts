import { seagullClient } from './seagull-client.js'
import { describe, expect, it, vi } from 'vitest'
import * as resumption from '../src/channel/seagull/internal/resumption.js'
import { base64, concat, utf8 } from '../src/bytes.js'
import { RotationTrust } from '../src/channel/seagull/internal/rotation.js'
import { createHandshake, transcript } from '../src/channel/seagull/internal/crypto.js'
import { RotationStorageError, ServerKeyError } from '../src/errors.js'

type Pair = { privateKey: CryptoKey; publicKey: Uint8Array }
async function pair(): Promise<Pair> {
  const keys = await crypto.subtle.generateKey('Ed25519', true, ['sign', 'verify']) as CryptoKeyPair
  return { privateKey: keys.privateKey, publicKey: new Uint8Array(await crypto.subtle.exportKey('raw', keys.publicKey)) }
}
async function transition(a: Pair, b: Pair, version: number): Promise<Uint8Array> {
  const n = new Uint8Array(4); new DataView(n.buffer).setUint32(0, version)
  const body = concat(n, a.publicKey, b.publicKey), payload = concat(utf8('seagull-rpc/signing-key-rotation/v1\0'), body)
  return concat(body, new Uint8Array(await crypto.subtle.sign('Ed25519', a.privateKey, payload)), new Uint8Array(await crypto.subtle.sign('Ed25519', b.privateKey, payload)))
}

describe('signed server key rotation', () => {
  it('advances only on commit and rejects stale concurrent handshake', async () => {
    const a = await pair(), b = await pair(), c = await pair(), trust = new RotationTrust(a.publicKey)
    const first = await trust.begin(), stale = await trust.begin()
    await first.extend(base64(await transition(a, b, 1)))
    await stale.extend(base64(await transition(a, c, 1)))
    expect((await trust.begin()).known).toBe(base64(a.publicKey))
    await first.commit()
    expect((await trust.begin()).known).toBe(base64(b.publicKey))
    await expect(stale.commit()).rejects.toBeInstanceOf(ServerKeyError)
  })
  it('rejects altered signatures, wrong order, cycles, and invalid batches', async () => {
    const a = await pair(), b = await pair(), c = await pair(), ab = await transition(a, b, 1)
    for (const offset of [68, 132]) {
      const bad = ab.slice(); bad[offset] = bad[offset]! ^ 1
      await expect((await new RotationTrust(a.publicKey).begin()).extend(base64(bad))).rejects.toBeInstanceOf(ServerKeyError)
    }
    const candidate = await new RotationTrust(a.publicKey).begin()
    await candidate.extend(base64(ab))
    await expect(candidate.extend(base64(await transition(b, c, 3)))).rejects.toBeInstanceOf(ServerKeyError)
    await expect(candidate.extend(base64(await transition(b, a, 2)))).rejects.toBeInstanceOf(ServerKeyError)
    await expect((await new RotationTrust(a.publicKey).begin()).extend(base64(ab), true)).rejects.toBeInstanceOf(ServerKeyError)
  })
  it('poisons a candidate after a partly valid proof is rejected', async () => {
    const a = await pair(), b = await pair(), c = await pair(), trust = new RotationTrust(a.publicKey)
    const first = await transition(a, b, 1), bad = await transition(b, c, 2)
    bad[132] = bad[132]! ^ 1
    const candidate = await trust.begin()
    await expect(candidate.extend(base64(concat(first, bad)))).rejects.toBeInstanceOf(ServerKeyError)
    await expect(candidate.commit()).rejects.toBeInstanceOf(ServerKeyError)
    expect((await trust.begin()).known).toBe(base64(a.publicKey))
  })
  it('distinguishes an inaccessible rotation store while failing closed', async () => {
    vi.stubGlobal('indexedDB', {open: () => { throw new Error('storage unavailable') }})
    try { await expect(new RotationTrust((await pair()).publicKey).begin()).rejects.toBeInstanceOf(RotationStorageError) }
    finally { vi.unstubAllGlobals() }
  })
  it('rejects returning to an earlier key in a later handshake', async () => {
    const a = await pair(), b = await pair(), trust = new RotationTrust(a.publicKey)
    const first = await trust.begin()
    await first.extend(base64(await transition(a, b, 1))); await first.commit()
    const second = await trust.begin()
    await expect(second.extend(base64(await transition(b, a, 2)))).rejects.toBeInstanceOf(ServerKeyError)
    await expect(second.commit()).rejects.toBeInstanceOf(ServerKeyError)
    expect((await trust.begin()).known).toBe(base64(b.publicKey))
  })
  it('accepts a full 32-record packet followed by a final suffix', async () => {
    const keys = await Promise.all(Array.from({length: 34}, () => pair()))
    const records: Uint8Array[] = []
    for (let i = 0; i < 33; i++) records.push(await transition(keys[i]!, keys[i + 1]!, i + 1))
    const trust = new RotationTrust(keys[0]!.publicKey), candidate = await trust.begin()
    await candidate.extend(base64(concat(...records.slice(0, 32))), true)
    await candidate.extend(base64(records[32]!))
    await candidate.commit()
    expect((await trust.begin()).known).toBe(base64(keys[33]!.publicKey))
    await expect((await trust.begin()).extend(base64(concat(...records)))).rejects.toBeInstanceOf(ServerKeyError)
  })
  it('partitions resume tickets by the embedded signing key', async () => {
    const remove = vi.spyOn(resumption, 'deleteTicket').mockResolvedValue()
    const config = {url:'ws://localhost/rpc', serverKeyID:'fixture', credentials:new Uint8Array(), enableResumption:true}
    const a = seagullClient({...config, serverPublicKey:(await pair()).publicKey})
    const b = seagullClient({...config, serverPublicKey:(await pair()).publicKey})
    try {
      await a.clearResumption(); await b.clearResumption()
      expect(remove.mock.calls[0]![0]).not.toBe(remove.mock.calls[1]![0])
    } finally { a.close(); b.close(); remove.mockRestore() }
  })
  it('authenticates the new signing key before committing its proof', async () => {
    const a = await pair(), b = await pair(), trust = new RotationTrust(a.publicKey), proof = await transition(a, b, 1)
    const prepare = async (signer: Pair) => {
      const h = await createHandshake(a.publicKey, 'fixture', '', undefined, undefined, trust)
      const req = JSON.parse(h.request) as {trusted_key: string; client_ephemeral_pub: string; client_nonce: string; timestamp: number}
      expect(req.trusted_key).toBe(base64(a.publicKey))
      const server = await crypto.subtle.generateKey('X25519', true, ['deriveBits']) as CryptoKeyPair
      const serverPub = new Uint8Array(await crypto.subtle.exportKey('raw', server.publicKey)), nonce = crypto.getRandomValues(new Uint8Array(12)), ts = Math.floor(Date.now()/1000)
      const decode = (v: string) => Uint8Array.from(atob(v), x => x.charCodeAt(0))
      const context = transcript(serverPub, decode(req.client_ephemeral_pub), decode(req.client_nonce), nonce, 'fixture', req.timestamp, ts, '', '')
      const sig = new Uint8Array(await crypto.subtle.sign('Ed25519', signer.privateKey, context))
      return { h, response: JSON.stringify({version:5,type:'handshake_response',server_key_id:'fixture',server_ephemeral_pub:base64(serverPub),server_nonce:base64(nonce),timestamp:ts,signature:base64(sig),key_proof:base64(proof)}) }
    }
    const invalid = await prepare(a)
    await expect(invalid.h.finish(invalid.response)).rejects.toBeInstanceOf(ServerKeyError)
    expect((await trust.begin()).known).toBe(base64(a.publicKey))
    const valid = await prepare(b), result = await valid.h.finish(valid.response)
    expect(result.root).toHaveLength(32)
    expect((await trust.begin()).known).toBe(base64(b.publicKey))
    await expect(valid.h.rotation('{"type":"unknown_server_key"}')).rejects.toBeInstanceOf(ServerKeyError)
  })
})
