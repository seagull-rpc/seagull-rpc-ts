import { expect, it, vi } from 'vitest'
import { TransportPool } from '../src/channel/seagull/internal/transport-pool.js'
import type { ChannelDriver, FrameChannel } from '../src/channel/seagull/internal/transport.js'

function channel() {
  const abort = new AbortController()
  const close = vi.fn(() => abort.abort())
  const socket: FrameChannel = {signal:abort.signal, close, read:async () => {throw new Error('no read')}, send:() => {}}
  return {socket, close}
}

it('protects, reuses and closes buffers through the selected driver', async () => {
  const session = new AbortController(), primary = channel(), physical = channel()
  const handshake = vi.fn(async () => ({seal:async (b:Uint8Array) => b, open:async (b:Uint8Array) => b}))
  const attach = vi.fn(async () => {})
  const open = vi.fn(async () => ({socket:physical.socket, attach}))
  const driver: ChannelDriver = {id:'mock', bootstrap:async () => primary.socket, buffers:() => ({open, control:() => undefined})}
  const pool = new TransportPool({compression:'off', protection:{id:'mock', handshake}}, 'session', session.signal,
    async <T>() => ({} as T), () => primary.socket, () => undefined, undefined, async () => {}, undefined, driver, {})
  const first = await pool.acquire({})
  expect(open).toHaveBeenCalledTimes(1); expect(handshake).toHaveBeenCalledTimes(1); expect(attach).toHaveBeenCalledTimes(1)
  first.release(true)
  const second = await pool.acquire({})
  expect(second.lane).toBe(first.lane)
  second.release(false)
  expect(physical.close).toHaveBeenCalledTimes(1)
  session.abort()
})

it('does not reuse reverse buffers and rejects unprotected streams', async () => {
  const session = new AbortController(), primary = channel(), physical = channel()
  const open = vi.fn(async () => ({socket:physical.socket}))
  const driver: ChannelDriver = {id:'mock', bootstrap:async () => primary.socket, buffers:() => ({open, control:() => undefined})}
  const pool = new TransportPool({compression:'off', protection:{id:'mock', handshake:async () => {throw new Error('denied')}}}, 'session', session.signal,
    async <T>() => ({} as T), () => primary.socket, () => undefined, undefined, async () => {}, undefined, driver, {})
  await expect(pool.acquire({}, {ticket:'proof'}, undefined, undefined, true)).rejects.toThrow('denied')
  expect(physical.close).toHaveBeenCalledTimes(1)
  session.abort()
})
