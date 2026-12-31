import { seagullClient } from './seagull-client.js'
import { expect, it, vi } from 'vitest'

it('closes channels that resolve after bootstrap cancellation', async () => {
  let finish!: (value: import('../src/channel/seagull/internal/transport.js').FrameChannel) => void
  let closed = false
  const controller = new AbortController()
  const client = seagullClient({serverPublicKey:new Uint8Array(32), serverKeyID:'fixture', credentials:new Uint8Array(),
    ...({transports:[{id:'custom', bootstrap:() => new Promise(resolve => {finish = resolve})}]} as object)})
  try {
    const connecting = client.connect({signal:controller.signal})
    await vi.waitFor(() => expect(finish).toBeDefined())
    controller.abort()
    await expect(connecting).rejects.toThrow()
    finish({signal:new AbortController().signal, read:async () => '', send:() => {}, close:() => {closed = true}})
    await vi.waitFor(() => expect(closed).toBe(true))
  } finally {client.close()}
})

it('bounds signaling queues and cancels pending reads', async () => {
  const {SignalQueue} = await import('../src/channel/seagull/internal/transport.js')
  const queue = new SignalQueue(1)
  queue.push(new Uint8Array([1]))
  expect(() => queue.push(new Uint8Array([2]))).toThrow()
  expect(await queue.receive(new AbortController().signal)).toEqual(new Uint8Array([1]))
  const controller = new AbortController()
  const read = queue.receive(controller.signal)
  controller.abort()
  await expect(read).rejects.toThrow()
})
