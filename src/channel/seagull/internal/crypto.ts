import { ml_kem768 } from '@noble/post-quantum/ml-kem.js'
import { ml_dsa65 } from '@noble/post-quantum/ml-dsa.js'
import { ml_kem768 as nativeKem, ml_dsa65 as nativeDsa } from '@noble/post-quantum/webcrypto.js'
import { base64, buffer, concat, HANDSHAKE_LIMIT, MAX_UINT64, MESSAGE_LIMIT, unbase64, uint64, utf8, boundedString, record } from '../../../bytes.js'
import type { ResumeTicket } from './resumption.js'
import { ServerKeyError } from '../../../errors.js'
import { RotationTrust } from './rotation.js'
import type { FrameChannel } from './transport.js'
import { waitFor } from '../../../wait.js'

async function hkdf(key: Uint8Array, salt: Uint8Array, info: Uint8Array): Promise<Uint8Array<ArrayBuffer>> {
  const imported = await crypto.subtle.importKey('raw', buffer(key), 'HKDF', false, ['deriveBits'])
  return new Uint8Array(await crypto.subtle.deriveBits({ name: 'HKDF', hash: 'SHA-256', salt: buffer(salt), info: buffer(info) }, imported, 256))
}
function dictionaryContext(offered: string, selected: string): Uint8Array<ArrayBuffer> {
  for (const h of [offered, selected]) if (h !== '' && !/^[0-9a-f]{64}$/.test(h)) throw new Error('Invalid dictionary hash')
  const length = (h: string) => new Uint8Array([0, h.length])
  return concat(length(offered), utf8(offered), length(selected), utf8(selected))
}
export function transcript(server: Uint8Array, client: Uint8Array, cn: Uint8Array, sn: Uint8Array, id: string, ct: number, st: number, offered: string, selected: string): Uint8Array<ArrayBuffer> {
  return concat(utf8('seagull-handshake-v5|'), server, client, cn, sn, utf8(id), uint64(BigInt(ct)), uint64(BigInt(st)), dictionaryContext(offered, selected))
}
export async function deriveRoot(dh: Uint8Array, cn: Uint8Array, sn: Uint8Array, id: string, ct: number, st: number, offered: string, selected: string): Promise<Uint8Array<ArrayBuffer>> {
  return hkdf(dh, concat(cn, sn), concat(utf8('seagull-session-v5|' + id + '|' + ct + '|' + st), dictionaryContext(offered, selected)))
}
export async function verifySignature(pub: Uint8Array, signature: Uint8Array, data: Uint8Array): Promise<boolean> {
  const key = await crypto.subtle.importKey('raw', buffer(pub), 'Ed25519', false, ['verify'])
  return crypto.subtle.verify('Ed25519', key, buffer(signature), buffer(data))
}

/** proofInput defines the canonical ticket possession proof message shared with Go. */
export function proofInput(id: string, publicKey: Uint8Array, nonce: Uint8Array, timestamp: number, hash: string): Uint8Array<ArrayBuffer> {
  const h = utf8(hash)
  return concat(utf8('seagull-resume-proof-v1|' + id), publicKey, nonce,
    uint64(BigInt(timestamp)), new Uint8Array([0, h.length]), h)
}

/** rotateResumptionKey combines a fresh DH root with proof of the previous ticket. */
export async function rotateResumptionKey(root: Uint8Array, key: CryptoKey, context: Uint8Array): Promise<Uint8Array<ArrayBuffer>> {
  const mixing = new Uint8Array(await crypto.subtle.sign('HMAC', key,
    buffer(concat(utf8('seagull-resume-key-v1|'), context))))
  try { return await hkdf(root, mixing, utf8('seagull-resume-rotate-v1')) }
  finally { mixing.fill(0) }
}

/** Handshake keeps the ephemeral private key only until channel derivation. */
export async function createHandshake(pub: Uint8Array, keyID: string, offered = '', resume?: ResumeTicket, pqPublicKey?: Uint8Array, trust = new RotationTrust(pub)): Promise<{ request: string; dispose: () => void; rotation: (response: string) => Promise<boolean>; finish: (response: string) => Promise<{ root: Uint8Array<ArrayBuffer>; selected: string; resumed: boolean }> }> {
  if (pub.length !== 32) throw new Error('The pinned Ed25519 key must contain 32 bytes')
  boundedString(keyID)
  if (pqPublicKey && pqPublicKey.length !== 1952) throw new Error('The pinned ML-DSA key must contain 1952 bytes')
  const pqIdentity = pqPublicKey?.slice()
  const useNativeKem = pqIdentity ? await nativeKem.isSupported() : false
  const kemKeys = pqIdentity ? (useNativeKem ? await nativeKem.keygen() : ml_kem768.keygen()) : undefined
  const dispose = () => kemKeys?.secretKey.fill(0)
  try {
  const candidate = await trust.begin()
  const keys = await crypto.subtle.generateKey('X25519', true, ['deriveBits']) as CryptoKeyPair
  const client = new Uint8Array(await crypto.subtle.exportKey('raw', keys.publicKey))
  const nonce = crypto.getRandomValues(new Uint8Array(12))
  const timestamp = Math.floor(Date.now() / 1000)
  const proof = resume ? new Uint8Array(await crypto.subtle.sign('HMAC', resume.key,
    buffer(kemKeys ? concat(utf8('seagull-resume-proof-v6|'), kemKeys.publicKey, proofInput(resume.id, client, nonce, timestamp, offered)) : proofInput(resume.id, client, nonce, timestamp, offered)))) : undefined
  const request = JSON.stringify({ version: kemKeys ? 6 : 5, type: 'handshake_request', trusted_key: candidate.known, client_ephemeral_pub: base64(client), client_nonce: base64(nonce), timestamp,
    ...(kemKeys ? { mlkem_public_key: base64(kemKeys.publicKey) } : {}),
    ...(offered ? { compression_dictionary_hash: offered } : {}),
    ...(resume && proof ? {resumption_id: resume.id, resumption_proof: base64(proof)} : {}) })
  return {
    request, dispose,
    async rotation(response) {
      if (utf8(response).length > HANDSHAKE_LIMIT) throw new ServerKeyError()
      const r = record(JSON.parse(response))
      if (r.type === 'unknown_server_key') throw new ServerKeyError()
      if (r.type !== 'key_rotation') return false
      if (r.version !== (kemKeys ? 6 : 5)) throw new ServerKeyError()
      await candidate.extend(r.key_proof, true)
      return true
    },
    async finish(response) {
      try {
      if (utf8(response).length > HANDSHAKE_LIMIT) throw new Error('Handshake exceeds the size limit')
      const r = record(JSON.parse(response))
      if (r.type === 'unknown_server_key') throw new ServerKeyError()
      if (r.key_proof !== undefined && r.key_proof !== null) await candidate.extend(r.key_proof)
      if (r.version !== (kemKeys ? 6 : 5) || r.type !== 'handshake_response') throw new Error('Unsupported Seagull RPC handshake')
      const id = boundedString(r.server_key_id)
      if (id !== keyID) throw new ServerKeyError()
      const ts = r.timestamp
      if (typeof ts !== 'number' || !Number.isSafeInteger(ts) || ts <= 0 || Math.abs(Date.now() / 1000 - ts) > 30) throw new Error('The handshake timestamp is outside the allowed window')
      const selected = r.compression_dictionary_hash === undefined ? '' : boundedString(r.compression_dictionary_hash, 64, true)
      dictionaryContext(offered, selected)
      if (selected && selected !== offered) throw new Error('The server selected a dictionary that the client did not offer')
      const server = unbase64(boundedString(r.server_ephemeral_pub, 64), 32)
      const sn = unbase64(boundedString(r.server_nonce, 24), 12)
      const sig = unbase64(boundedString(r.signature, 88), 64)
      if (Boolean(r.resumption_accepted) !== Boolean(resume)) throw new Error('Resume status does not match requested ticket')
      const signed = transcript(server, client, nonce, sn, id, timestamp, ts, offered, selected)
      const classicalContext = resume ? concat(signed, utf8('seagull-resume-sign-v1|' + resume.id)) : signed
      const ciphertext = kemKeys ? unbase64(boundedString(r.mlkem_ciphertext, 1452), 1088) : undefined
      const context = kemKeys && ciphertext ? hybridTranscript(kemKeys.publicKey, ciphertext, classicalContext) : classicalContext
      if (!await verifySignature(candidate.end.key, sig, context)) throw new ServerKeyError()
      if (pqIdentity) {
        const pqSig = unbase64(boundedString(r.mldsa_signature, 4412), 3309)
        const valid = await nativeDsa.isSupported() ? await nativeDsa.verify(pqSig, context, pqIdentity) : ml_dsa65.verify(pqSig, context, pqIdentity)
        if (!valid) throw new ServerKeyError()
      }
      const peer = await crypto.subtle.importKey('raw', buffer(server), 'X25519', false, [])
      const dh = new Uint8Array(await crypto.subtle.deriveBits({ name: 'X25519', public: peer }, keys.privateKey, 256))
      try {
        let root: Uint8Array<ArrayBuffer>
        if (kemKeys && ciphertext) {
          const secret = useNativeKem ? await nativeKem.decapsulate(ciphertext, kemKeys.secretKey) : ml_kem768.decapsulate(ciphertext, kemKeys.secretKey)
          try { root = await hybridRoot(secret, dh, context) }
          finally { secret.fill(0) }
        } else root = await deriveRoot(dh, nonce, sn, id, timestamp, ts, offered, selected)
        if (resume) {
          try { const rotated = await rotateResumptionKey(root, resume.key, context); root.fill(0); root = rotated }
          catch (error) { root.fill(0); throw error }
        }
        try { await candidate.commit() } catch (error) { root.fill(0); throw error }
        return {root, selected, resumed: Boolean(resume)}
      } finally { dh.fill(0) }
      } finally { dispose() }
    },
  }
  } catch (error) { dispose(); throw error }
}

/** SecureFrames keeps per-direction counters for one channel and serializes calls. */
export class SecureFrames {
  private sendSeq = 0n
  private receiveSeq = 0n
  private sendQueue: Promise<unknown> = Promise.resolve()
  private receiveQueue: Promise<unknown> = Promise.resolve()
  private constructor(private tx: CryptoKey, private rx: CryptoKey, private client: boolean) {}
  static async create(root: Uint8Array, client: boolean): Promise<SecureFrames> {
    if (root.length !== 32) throw new Error('Invalid root key')
    const importDirection = async (direction: string) => {
      const key = await hkdf(root, new Uint8Array(), utf8('seagull-v5|seagull-channel|' + direction))
      try { return await crypto.subtle.importKey('raw', buffer(key), 'AES-GCM', false, ['encrypt', 'decrypt']) }
      finally { key.fill(0) }
    }
    const c2s = await importDirection('c2s'), s2c = await importDirection('s2c')
    return new SecureFrames(client ? c2s : s2c, client ? s2c : c2s, client)
  }
  seal(payload: Uint8Array): Promise<Uint8Array<ArrayBuffer>> {
    const operation = this.sendQueue.then(() => this.sealNext(payload))
    this.sendQueue = operation.catch(() => {}); return operation
  }
  open(frame: Uint8Array): Promise<Uint8Array<ArrayBuffer>> {
    const operation = this.receiveQueue.then(() => this.openNext(frame))
    this.receiveQueue = operation.catch(() => {}); return operation
  }
  private async sealNext(payload: Uint8Array): Promise<Uint8Array<ArrayBuffer>> {
    if (payload.length > MESSAGE_LIMIT + 1 || this.sendSeq === MAX_UINT64) throw new Error('Frame size or sequence limit exceeded')
    const seq = ++this.sendSeq
    const header = concat(new Uint8Array([5, this.client ? 1 : 2]), uint64(seq))
    const nonce = concat(new Uint8Array(4), uint64(seq))
    // Rejection sampling keeps padding uniform from 0 to 128 bytes.
    let padding: number
    do { padding = crypto.getRandomValues(new Uint8Array(1))[0]! } while (padding > 128)
    const body = new Uint8Array(4 + payload.length + padding)
    new DataView(body.buffer).setUint32(0, payload.length); body.set(payload, 4)
    crypto.getRandomValues(body.subarray(4 + payload.length))
    const sealed = await crypto.subtle.encrypt({ name: 'AES-GCM', iv: buffer(nonce), additionalData: buffer(header), tagLength: 128 }, this.tx, buffer(body))
    return concat(header, new Uint8Array(sealed))
  }
  private async openNext(frame: Uint8Array): Promise<Uint8Array<ArrayBuffer>> {
    if (frame.length < 30 || frame.length > MESSAGE_LIMIT + 1 + 158) throw new Error('Invalid frame size')
    if (frame[0] !== 5 || frame[1] !== (this.client ? 2 : 1)) throw new Error('Invalid frame version or direction')
    const seq = new DataView(frame.buffer, frame.byteOffset, frame.byteLength).getBigUint64(2)
    if (seq === 0n || seq <= this.receiveSeq) throw new Error('Duplicate Seagull RPC frame')
    const nonce = concat(new Uint8Array(4), uint64(seq))
    const data = new Uint8Array(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: buffer(nonce), additionalData: buffer(frame.subarray(0, 10)), tagLength: 128 }, this.rx, buffer(frame.subarray(10))))
    if (data.length < 4) throw new Error('Invalid frame body')
    const size = new DataView(data.buffer).getUint32(0)
    if (size > MESSAGE_LIMIT + 1 || size > data.length - 4 || data.length - 4 - size > 128) throw new Error('Invalid payload or padding length')
    this.receiveSeq = seq
    return data.slice(4, 4 + size)
  }
}

export function hybridTranscript(kem: Uint8Array, ciphertext: Uint8Array, classical: Uint8Array) {
  return concat(utf8('seagull-hybrid-v6|'), kem, ciphertext, classical)
}

export async function hybridRoot(secret: Uint8Array, dh: Uint8Array, context: Uint8Array) {
  const input = concat(secret, dh)
  try { return await hkdf(input, new Uint8Array(await crypto.subtle.digest('SHA-256', buffer(context))), utf8('seagull-session-v6|')) }
  finally { input.fill(0) }
}

/** Read all bounded rotation packets before the final authenticated response. */
export async function finishHandshake(socket: FrameChannel, handshake: Awaited<ReturnType<typeof createHandshake>>, signal: AbortSignal): Promise<Awaited<ReturnType<typeof handshake.finish>>> {
  try {
    for (;;) {
      const response = await waitFor(socket.read(), signal, 8000)
      if (typeof response !== 'string') throw new Error('The handshake requires a text response')
      if (!await waitFor(handshake.rotation(response), signal, 8000)) return await waitFor(handshake.finish(response), signal, 8000)
    }
  } finally { handshake.dispose() }
}
