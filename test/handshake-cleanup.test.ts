import { expect, it, vi } from 'vitest'
import { createHandshake, finishHandshake } from '../src/channel/seagull/internal/crypto.js'
import { RotationTrust } from '../src/channel/seagull/internal/rotation.js'
import type { FrameChannel } from '../src/channel/seagull/internal/webrtc.js'

const captured = vi.hoisted(() => ({secret: undefined as Uint8Array | undefined}))
vi.mock('@noble/post-quantum/webcrypto.js', async importOriginal => {
  const original = await importOriginal<typeof import('@noble/post-quantum/webcrypto.js')>()
  return {...original, ml_kem768: {...original.ml_kem768, isSupported: async () => false}}
})
vi.mock('@noble/post-quantum/ml-kem.js', async importOriginal => {
  const original = await importOriginal<typeof import('@noble/post-quantum/ml-kem.js')>()
  return {...original, ml_kem768: {...original.ml_kem768, keygen: () => {
    const keys = original.ml_kem768.keygen(); captured.secret = keys.secretKey; return keys
  }}}
})

it('wipes ephemeral ML-KEM on early unknown-key response and setup failure', async () => {
  const pub = new Uint8Array(32), pq = new Uint8Array(1952)
  const h = await createHandshake(pub, 'test', '', undefined, pq)
  const secret = captured.secret!
  expect(secret.some(v => v !== 0)).toBe(true)
  const socket = {read: async () => '{"type":"unknown_server_key"}', signal: new AbortController().signal} as FrameChannel
  await expect(finishHandshake(socket, h, socket.signal)).rejects.toThrow()
  expect(secret.every(v => v === 0)).toBe(true)
  const trust = new RotationTrust(pub)
  vi.spyOn(trust, 'begin').mockRejectedValue(new Error('store unavailable'))
  await expect(createHandshake(pub, 'test', '', undefined, pq, trust)).rejects.toThrow()
  expect(captured.secret!.every(v => v === 0)).toBe(true)
})
