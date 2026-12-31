import { readFile } from 'node:fs/promises'
import { sha256 } from '@noble/hashes/sha2.js'
import { createPrivateKey, createPublicKey } from 'node:crypto'
import { describe, expect, it, vi } from 'vitest'
import { fromHex, hex } from '../src/bytes.js'
import { deriveRoot, transcript, SecureFrames, verifySignature, proofInput, rotateResumptionKey } from '../src/channel/seagull/internal/crypto.js'
import { WireCodec } from '../src/wire.js'
import { Compression } from '../src/compression.js'
import { encode } from '@msgpack/msgpack'

const vectors: Record<string,string> = JSON.parse(await readFile(new URL('../../seagull-rpc/protocol/testdata/v5/baseline.json', import.meta.url), 'utf8'))
const v = (name: string) => fromHex(vectors[name]!)
const repeat = (n:number, count:number) => new Uint8Array(count).fill(n)

describe('frozen Go v5 vectors', () => {
  for (const [suffix, offered, selected] of [
    ['', '', ''],
    ['_dictionary', vectors.dictionary_sha256!, vectors.dictionary_sha256!],
    ['_declined', vectors.dictionary_sha256!, ''],
  ]) {
    it('transcript/signature/root '+suffix, async () => {
      const t = transcript(v('server_pub'), v('client_pub'), repeat(3,12), repeat(4,12), 'fixture', 1700000000, 1700000001, offered!, selected!)
      expect(hex(t)).toBe(vectors['transcript'+suffix])
      const seed = Uint8Array.from({length:32}, (_,i) => i)
      const signing = createPrivateKey({key:Buffer.concat([Buffer.from('302e020100300506032b657004220420','hex'),seed]),format:'der',type:'pkcs8'})
      const pub = createPublicKey(signing).export({format:'der',type:'spki'}).subarray(-32)
      expect(await verifySignature(pub,v('signature'+suffix),t)).toBe(true)
      const privateKey = await crypto.subtle.importKey('pkcs8', Buffer.concat([Buffer.from('302e020100300506032b656e04220420','hex'),repeat(1,32)]), 'X25519',false,['deriveBits'])
      const peer = await crypto.subtle.importKey('raw',v('server_pub'), 'X25519', false, [])
      const dh = new Uint8Array(await crypto.subtle.deriveBits({name:'X25519',public:peer},privateKey,256))
      expect(hex(await deriveRoot(dh,repeat(3,12),repeat(4,12),'fixture',1700000000,1700000001,offered!,selected!))).toBe(vectors['root'+suffix])
    })
  }
  it('directional decrypt, uint64/bin and replay', async () => {
    const root = Uint8Array.from({length:32},(_,i)=>i)
    const server = await SecureFrames.create(root,false)
    expect(hex(await server.open(v('c2s')))).toBe(vectors.c2s_plain)
    await expect(server.open(v('c2s'))).rejects.toThrow()
    const client = await SecureFrames.create(root,true)
    const plain = await client.open(v('s2c'))
    const codec = await WireCodec.create()
    const message = codec.decode(plain)
    expect(message.id).toBe(9007199254740993n)
    expect((message.args as Record<string,unknown>).Data).toEqual(new Uint8Array([0,128,255]))
    expect(codec.decode(v('rpc_error')).error).toEqual({Code:0,Msg:'fixture'})
    codec.close()
  })
  it('roundtrip, altered tag, direction and invalid framing', async () => {
    const root = repeat(9,32), c = await SecureFrames.create(root,true), s = await SecureFrames.create(root,false)
    const frame = await c.seal(new Uint8Array([0,1,2]))
    const bad = frame.slice(); bad[bad.length-1]! ^= 1
    await expect(s.open(bad)).rejects.toThrow()
    expect(await s.open(frame)).toEqual(new Uint8Array([0,1,2]))
    await expect(c.open(frame)).rejects.toThrow()
  })
})

describe('bounded compression and MessagePack', () => {
  it('accepts dictionaryless frames throughout a staged dictionary cutover',async()=>{
    const dictionary=new Uint8Array(await readFile(new URL('../../seagull-rpc/protocol/testdata/v5/seagull.dict',import.meta.url)))
    const client=await WireCodec.create(),server=await WireCodec.create()
    const message={fn:'Test.Echo',args:{Value:'перехід '.repeat(4000)},error:null}
    try {
      const queued=server.encode(message)
      await client.prepareDictionary(dictionary)
      expect(client.decode(queued)).toEqual(message)
      expect(server.decode(client.encode(message))).toEqual(message)
      await server.prepareDictionary(dictionary)
      server.activateDictionary(hex(sha256(dictionary)))
      expect(client.decode(server.encode(message))).toEqual(message)
      expect(server.decode(client.encode(message))).toEqual(message)
      client.activateDictionary(server.compression.hash)
      expect(client.decode(queued)).toEqual(message)
      expect(server.decode(client.encode(message))).toEqual(message)
    } finally {client.close();server.close()}
  })
  it('dictionary matched and dictionaryless roundtrip', async () => {
    const dict = new Uint8Array(await readFile(new URL('../../seagull-rpc/protocol/testdata/v5/seagull.dict',import.meta.url)))
    for (const d of [undefined,dict]) {
      const codec = await WireCodec.create(d)
      const body = {id:18446744073709551615n,fn:'Test.Echo',args:{Value:'hello'.repeat(4000),Binary:new Uint8Array([0,255]),Price:'123.4500'},error:null}
      const encoded = codec.encode(body)
      expect(encoded[0]).toBe(1)
      expect(codec.decode(encoded)).toEqual(body)
      codec.close()
    }
  })
  it('rejects malformed flags, oversized decompression and integer overflow', async () => {
    const codec = await WireCodec.create()
    expect(()=>codec.decode(new Uint8Array([2,0]))).toThrow()
    expect(()=>codec.encode({id:18446744073709551616n,fn:'X',error:null})).toThrow()
    const compressed = codec.encode({fn:'X',args:'a'.repeat(10000),error:null})
    expect(()=>codec.decode(compressed,1024)).toThrow()
    codec.close()
  })
  it('rejects invalid dictionary before connection', async () => {
    await expect(Compression.create(new Uint8Array([1,2,3]))).rejects.toThrow()
  })
  it('rejects oversized truncated collections before allocation and excessive nesting',async()=>{
    const codec=await WireCodec.create()
    const tiny=fromHex('0081a461726773dd01ffffff')
    expect(()=>codec.decode(tiny)).toThrow(/length|nesting/)
    let nested:unknown=0
    for(let i=0;i<101;i++)nested=[nested]
    const payload=encode({fn:'Test.Echo',args:nested,error:null},{maxDepth:200})
    const frame=new Uint8Array(payload.length+1);frame.set(payload,1)
    expect(()=>codec.decode(frame)).toThrow(/nesting/)
    codec.close()
  })
})

it('uses the same frozen resumption proof and rotated root as Go', async () => {
  const v: Record<string,string|number> = JSON.parse(await readFile(new URL('../../seagull-rpc/protocol/testdata/v5/resumption.json', import.meta.url), 'utf8'))
  const bytes = (name:string) => fromHex(v[name] as string)
  const key = await crypto.subtle.importKey('raw',bytes('secret'),{name:'HMAC',hash:'SHA-256'},false,['sign'])
  const proof = proofInput(v.ticket_id as string,bytes('client_pub'),bytes('client_nonce'),v.client_timestamp as number,v.offered_hash as string)
  expect(hex(proof)).toBe(v.proof_message)
  expect(hex(new Uint8Array(await crypto.subtle.sign('HMAC',key,proof)))).toBe(v.proof)
  expect(hex(await rotateResumptionKey(bytes('ordinary_root'),key,bytes('signature_transcript')))).toBe(v.rotated_root)
})

describe('v6 hybrid handshake', () => {
  it('binds the ticket proof to the ML-KEM public key', async () => {
    const { createHandshake } = await import('../src/channel/seagull/internal/crypto.js')
    const { concat, unbase64, utf8 } = await import('../src/bytes.js')
    const key = await crypto.subtle.importKey('raw', repeat(3,32), {name:'HMAC',hash:'SHA-256'}, false, ['sign'])
    const ticket = {id:'ticket', key, expiresAt:Date.now()+60000}
    const handshake = await createHandshake(repeat(1,32), 'fixture', '', ticket, repeat(2,1952))
    const request = JSON.parse(handshake.request) as Record<string,string | number>
    const kem = unbase64(request.mlkem_public_key as string,1184)
    const input = proofInput(ticket.id, unbase64(request.client_ephemeral_pub as string,32),
      unbase64(request.client_nonce as string,12), request.timestamp as number, '')
    const proof = await crypto.subtle.sign('HMAC',key,concat(utf8('seagull-resume-proof-v6|'),kem,input))
    expect(unbase64(request.resumption_proof as string,32)).toEqual(new Uint8Array(proof))
  })
  it.each([false, true])('checks signatures, the shared secret, and downgrade behavior, fallback=%s', async (fallback) => {
    if (fallback) {
      vi.resetModules()
      vi.doMock('@noble/post-quantum/webcrypto.js', async (original) => {
        const actual = await original<typeof import('@noble/post-quantum/webcrypto.js')>()
        return {...actual, ml_kem768: {...actual.ml_kem768, isSupported: async () => false},
          ml_dsa65: {...actual.ml_dsa65, isSupported: async () => false}}
      })
    }
    const { createHandshake } = await import('../src/channel/seagull/internal/crypto.js')
    const { base64, concat, unbase64, utf8 } = await import('../src/bytes.js')
    const { ml_kem768 } = await import('@noble/post-quantum/ml-kem.js')
    const { ml_dsa65 } = await import('@noble/post-quantum/ml-dsa.js')
    const { sign } = await import('node:crypto')
    const ed = createPrivateKey({key: Buffer.concat([Buffer.from('302e020100300506032b657004220420','hex'), repeat(7,32)]),format:'der',type:'pkcs8'})
    const edPub = createPublicKey(ed).export({format:'der',type:'spki'}).subarray(-32)
    const pq = ml_dsa65.keygen()
    const prepare = async () => {
      const handshake = await createHandshake(edPub, 'fixture', '', undefined, pq.publicKey)
      const request = JSON.parse(handshake.request) as Record<string, string | number>
      expect(request.version).toBe(6)
      const kemPublic = unbase64(request.mlkem_public_key as string, 1184)
      const encapsulated = ml_kem768.encapsulate(kemPublic)
      const x = await crypto.subtle.generateKey('X25519', true, ['deriveBits']) as CryptoKeyPair
      const server = new Uint8Array(await crypto.subtle.exportKey('raw', x.publicKey))
      const client = unbase64(request.client_ephemeral_pub as string, 32)
      const nonce = unbase64(request.client_nonce as string, 12)
      const serverNonce = repeat(9,12), ts = Math.floor(Date.now()/1000)
      const ctx = concat(utf8('seagull-hybrid-v6|'), kemPublic, encapsulated.cipherText,
        transcript(server, client, nonce, serverNonce, 'fixture', request.timestamp as number, ts, '', ''))
      const signature = sign(null, ctx, ed)
      const response = {version:6,type:'handshake_response',server_ephemeral_pub:base64(server),
        server_nonce:base64(serverNonce),server_key_id:'fixture',timestamp:ts,
        signature:base64(signature),mlkem_ciphertext:base64(encapsulated.cipherText),
        mldsa_signature:base64(ml_dsa65.sign(ctx,pq.secretKey))}
      const peer = await crypto.subtle.importKey('raw', client, 'X25519', false, [])
      const dh = new Uint8Array(await crypto.subtle.deriveBits({name:'X25519',public:peer},x.privateKey,256))
      const key = await crypto.subtle.importKey('raw', concat(encapsulated.sharedSecret,dh), 'HKDF', false, ['deriveBits'])
      const expected = new Uint8Array(await crypto.subtle.deriveBits({name:'HKDF',hash:'SHA-256',
        salt: await crypto.subtle.digest('SHA-256',ctx),info:utf8('seagull-session-v6|')},key,256))
      return {handshake,response,expected}
    }
    const ok = await prepare()
    expect((await ok.handshake.finish(JSON.stringify(ok.response))).root).toEqual(ok.expected)
    for (const mutate of [
      (r: Record<string, unknown>) => { r.version = 5 },
      (r: Record<string, unknown>) => { r.mldsa_signature = base64(new Uint8Array(3309)) },
      (r: Record<string, unknown>) => { r.signature = base64(new Uint8Array(64)) },
      (r: Record<string, unknown>) => { r.mlkem_ciphertext = base64(new Uint8Array(1088)) },
    ]) {
      const t = await prepare()
      mutate(t.response)
      await expect(t.handshake.finish(JSON.stringify(t.response))).rejects.toThrow()
    }
    vi.doUnmock('@noble/post-quantum/webcrypto.js')
  })
})

it('replays the shared v6 fixture using the production transcript and KDF', async () => {
  const fields: Record<string,string> = JSON.parse(await readFile(new URL('../../seagull-rpc/protocol/testdata/v6/baseline.json', import.meta.url), 'utf8'))
  const get = (key: string) => fromHex(fields[key]!)
  const { hybridTranscript, hybridRoot } = await import('../src/channel/seagull/internal/crypto.js')
  const { ml_kem768 } = await import('@noble/post-quantum/ml-kem.js')
  const { ml_dsa65 } = await import('@noble/post-quantum/ml-dsa.js')
  const kem = ml_kem768.keygen(get('seed'))
  expect(hex(kem.publicKey)).toBe(fields.kem)
  const signed = hybridTranscript(kem.publicKey, get('ciphertext'), v('transcript'))
  expect(hex(sha256(signed))).toBe(fields.digest)
  expect(await verifySignature(get('ed'),get('edSig'),signed)).toBe(true)
  expect(ml_dsa65.verify(get('dsaSig'),signed,get('dsa'))).toBe(true)
  const privateKey = await crypto.subtle.importKey('pkcs8', Buffer.concat([Buffer.from('302e020100300506032b656e04220420','hex'),repeat(1,32)]), 'X25519',false,['deriveBits'])
  const peer = await crypto.subtle.importKey('raw',v('server_pub'), 'X25519', false, [])
  const dh = new Uint8Array(await crypto.subtle.deriveBits({name:'X25519',public:peer},privateKey,256))
  expect(hex(await hybridRoot(ml_kem768.decapsulate(get('ciphertext'),kem.secretKey),dh,signed))).toBe(fields.root)
})

describe('broadcast envelope', () => {
  it('keeps the id, deadline and trace outside the shared body and rejects ambiguous frames', async () => {
    const wire = await WireCodec.create(undefined, undefined, false)
    const wrap = (obj: object) => {
      const data = encode(obj)
      const packet = new Uint8Array(data.length + 24)
      const header = new DataView(packet.buffer)
      packet[0] = 2
      header.setBigUint64(1, 9007199254740993n)
      header.setBigInt64(9, -1n)
      header.setUint16(17, 1)
      header.setUint16(19, 1)
      packet[21] = 65
      packet[22] = 66
      packet.set(data, 24)
      return packet
    }
    try {
      const base = { fn: 'Client.Notify', args: 'ok', error: null }
      const packet = wrap(base)
      const unaligned = new Uint8Array(packet.length + 7)
      unaligned.set(packet, 7)
      expect(wire.decode(unaligned.subarray(7))).toEqual({
        ...base, id: 9007199254740993n, budget_us: -1n, traceparent: 'A', tracestate: 'B',
      })
      for (let n = 0; n < 25; n++) expect(() => wire.decode(packet.subarray(0, n))).toThrow()
      for (const field of [{ fn: '_seagull.control.ready' }, { id: 3 }, { stream_id: 1 }, { budget_us: 1 },
        { traceparent: 'X' }, { tracestate: 'Y' }, { result: 'no' }, { error: { Code: 1, Msg: 'no' } }]) {
        expect(() => wire.decode(wrap({ ...base, ...field }))).toThrow()
      }
      const invalid = packet.slice()
      invalid.fill(0, 1, 9)
      expect(() => wire.decode(invalid)).toThrow()
      new DataView(packet.buffer).setUint16(17, 513)
      expect(() => wire.decode(packet)).toThrow()
    } finally { wire.close() }
  })

  it('honors disabled compression for large messages, dictionaries and incoming frames', async () => {
    const off = await WireCodec.create(undefined, 'file:///unreachable.wasm', false)
    const zstd = await WireCodec.create()
    try {
      const value = { fn: 'Client.Notify', args: 'a'.repeat(8192), error: null }
      const plain = off.encode(value)
      expect(plain[0]).toBe(0)
      expect(off.decode(plain)).toEqual(value)
      const compressed = zstd.encode(value)
      expect(compressed[0]).toBe(1)
      expect(() => off.decode(compressed)).toThrow()
      await expect(off.prepareDictionary(repeat(1, 12))).rejects.toThrow()
      await expect(WireCodec.create(repeat(1, 12), undefined, false)).rejects.toThrow()
    } finally { zstd.close(); off.close() }
  })
})

it('preserves ordinary RPC trace context for cross-platform telemetry', async () => {
  const codec = await WireCodec.create(undefined, undefined, false)
  try {
    const message = {fn:'Test.Echo', args:{}, error:null, traceparent:'00-0123456789abcdef0123456789abcdef-0123456789abcdef-01', tracestate:'vendor=value'}
    expect(codec.decode(codec.encode(message))).toEqual(message)
  } finally {codec.close()}
})

it('round-trips ErrorID and rejects invalid correlation identifiers', async () => {
  const codec = await WireCodec.create(undefined, undefined, false)
  try {
    const id = '0123456789abcdef0123456789abcdef'
    expect(codec.decode(codec.encode({id:1n,error:{Code:3, Msg:'failure', ErrorID:id}})).error?.ErrorID).toBe(id)
    for (const bad of ['AB'.repeat(16), 'short', 'g'.repeat(32)]) {
      expect(() => codec.decode(codec.encode({id:1n,error:{Code:3, Msg:'failure', ErrorID:bad}}))).toThrow('ErrorID')
    }
  } finally {codec.close()}
})
