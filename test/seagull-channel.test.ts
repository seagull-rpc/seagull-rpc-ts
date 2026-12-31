import { seagullClient } from './seagull-client.js'
import { afterAll, beforeAll, expect, it } from 'vitest'
import { RpcClient } from '../src/index.js'
import { SeagullChannel } from '../src/channel/seagull/index.js'
import type { ChannelControls, RpcChannel } from '../src/index.js'
import { startFixture } from './helpers.js'
let fixture: Awaited<ReturnType<typeof startFixture>>
beforeAll(async () => {fixture = await startFixture(false)}, 30000)
afterAll(async () => {await fixture?.close()})
it('uses the standard Seagull channel through the common channel contract', async () => {
  let protocol = ''
  const channel = new SeagullChannel({compression:'off', url:fixture.url, serverPublicKey:fixture.pub, serverKeyID:'fixture', webSocketFactory:(url, offered) => {protocol = offered; return new WebSocket(url, offered)}})
  const client = new RpcClient({channel, credentials:new TextEncoder().encode('fixture-token')})
  try {
    await client.connect()
    expect(protocol).toBe('seagull')
    expect((await client.call<{Value:string}>('TestService.Echo', {Value:'hello'})).Value).toBe('hello')
    expect(client.channelStatistics().transport).toBe('ws')
    expect(client.GetRole()).toBe('guest')
    client.register('Client.Echo', args => args)
    expect((await client.call<{Value:string}>('TestService.Callback', {Value:'callback'})).Value).toBe('callback')
    const io = await client.openStream<{Size:number}>('TestService.Duplex')
    await io.write(new Uint8Array([1,2,3])); await io.closeWrite()
    expect(await io.read()).toEqual(new Uint8Array([1,2,3]))
    expect(Number((await io.result()).Size)).toBe(3)
  } finally {client.close()}
})

it('exchanges and cancels private channel controls with a Go server', async () => {
  const seagull = new SeagullChannel({compression:'off', url:fixture.url, serverPublicKey:fixture.pub, serverKeyID:'fixture'})
  let controls!: ChannelControls, cancelled = false
  const channel: RpcChannel = {
    close:() => seagull.close(),
    connect:async options => {
      controls = options.controls
      controls.register('probe', args => ({Value:'ts ' + (args as {Value:string}).Value}))
      controls.register('wait', (_args, signal) => new Promise((_resolve, reject) => {
        signal.addEventListener('abort', () => {cancelled = true; reject(signal.reason)}, {once:true})
      }))
      return seagull.connect(options)
    },
  }
  const client = new RpcClient({channel, credentials:new TextEncoder().encode('fixture-token')})
  try {
    await client.connect()
    expect(await controls.call('probe', {Value:'hello'})).toMatchObject({Value:'go hello'})
    expect(await client.call('TestService.Control', {Value:'hello'})).toMatchObject({Value:'ts hello'})
    const stop = new AbortController()
    const pending = controls.call('wait', {}, {signal:stop.signal})
    await new Promise(resolve => setTimeout(resolve, 50))
    stop.abort()
    await expect(pending).rejects.toThrow()
    await expect.poll(async () => (await client.call<{Cancelled:boolean}>('TestService.ControlCancelled')).Cancelled).toBe(true)
    await expect(client.call('TestService.CancelControl')).rejects.toThrow()
    await expect.poll(() => cancelled).toBe(true)
  } finally {client.close()}
})

it('does not wait for the default RPC budget when Go explicitly cancels a callback', async () => {
  const client = seagullClient({url:fixture.url, serverPublicKey:fixture.pub, serverKeyID:'fixture', credentials:new TextEncoder().encode('fixture-token'), compression:'off'})
  let markStarted!: () => void, markStopped!: (reason: unknown) => void
  const started = new Promise<void>(resolve => {markStarted = resolve})
  const stopped = new Promise<unknown>(resolve => {markStopped = resolve})
  client.register('Client.WaitForCancel', (_args, {signal}) => new Promise((_resolve, reject) => {
    signal.addEventListener('abort', () => {markStopped(signal.reason); reject(signal.reason)}, {once:true})
    markStarted()
  }))
  client.register('Client.AwaitCancellationTarget', async () => {await started})
  try {
    await client.connect()
    await expect(client.call('TestService.CancelCallback')).resolves.toMatchObject({Canceled:true})
    await expect(stopped).resolves.toMatchObject({name:'AbortError'})
    await expect(client.call('TestService.Echo', {Value:'still connected'})).resolves.toMatchObject({Value:'still connected'})
  } finally {client.close()}
})

it('opens a fresh guest session after the server resets the current one', async () => {
  const client = seagullClient({url:fixture.url, serverPublicKey:fixture.pub, serverKeyID:'fixture', credentials:new TextEncoder().encode('fixture-token'), compression:'off'})
  try {
    await client.connect()
    await client.call('TestService.Enter')
    expect(client.GetRole()).toBe('moderator')
    const old = client.session!.sessionID
    await client.call('TestService.Reset')
    expect(client.connected).toBe(true)
    expect(client.session!.sessionID).not.toBe(old)
    expect(client.GetRole()).toBe('guest')
    expect(await client.call('TestService.Echo', {Value:'fresh'})).toMatchObject({Value:'fresh'})
  } finally {client.close()}
})

it('opens a fresh session when a committed reset reply follows caller cancellation', async () => {
  const client = seagullClient({url:fixture.url, serverPublicKey:fixture.pub, serverKeyID:'fixture', credentials:new TextEncoder().encode('fixture-token'), compression:'off'})
  let started!:()=>void
  const ready = new Promise<void>(resolve => {started = resolve})
  client.register('Client.Started', () => {started(); return {}})
  try {
    await client.connect()
    const old = client.session!.sessionID
    const controller = new AbortController()
    const pending = client.call('TestService.ResetDelayed', {}, {signal:controller.signal})
    await ready
    controller.abort()
    await expect(pending).rejects.toThrow()
    await expect.poll(() => client.connected && !!client.session && client.session.sessionID !== old, {timeout:5000}).toBe(true)
    expect(client.connected).toBe(true)
    expect(client.GetRole()).toBe('guest')
    expect(await client.call('TestService.Echo', {Value:'fresh'})).toMatchObject({Value:'fresh'})
  } finally {client.close()}
})
