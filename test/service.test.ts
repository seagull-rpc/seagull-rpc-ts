import { seagullClient } from './seagull-client.js'
import {afterAll, beforeAll, describe, expect, it} from 'vitest'
import {RpcError} from '../src/index.js'
import type {HandlerContext, RpcClient} from '../src/client.js'
import {startFixture} from './helpers.js'

const sample = () => seagullClient({
  url: 'ws://127.0.0.1:9090/rpc',
  serverPublicKey: new Uint8Array(32),
  serverKeyID: 'fixture',
  credentials: new Uint8Array([1]),
  enableWebRTC: false,
})
const context: HandlerContext = {
  signal: new AbortController().signal,
  session: {sessionID:'test', channelID:'channel', activeTransport:'ws'},
}

describe('class service registration', () => {
  it('binds this, inherited methods, overridden methods and context', async () => {
    class ParentService {
      protected prefix = 'bound'
      Read(args: {Value: string}, ctx: HandlerContext) {
        return {value: this.prefix + ':' + args.Value, session:ctx.session.sessionID}
      }
      Override() { return 'parent' }
      lowerCase() { return 'not exported' }
    }
    class DerivedService extends ParentService {
      override Override() { return this.prefix + ':child' }
      Async(args: {Number: number}) { return Promise.resolve(args.Number * 2) }
      _Private() { return 'private helper' }
      get Dangerous() {throw new Error('Must not evaluate getters')}
      static Static() {return 'static'}
    }
    const rpc = sample()
    const instance = new DerivedService()
    expect(rpc.registerService(instance)).toBe(rpc)
    expect(await rpc.handler('DerivedService.Read')!({Value:'hi'},context))
      .toEqual({value:'bound:hi',session:'test'})
    expect(await rpc.handler('DerivedService.Override')!({},context)).toBe('bound:child')
    expect(await rpc.handler('DerivedService.Async')!({Number:12},context)).toBe(24)
    for (const hidden of ['DerivedService.lowerCase', 'DerivedService._Private',
      'DerivedService.Dangerous','DerivedService.Static','DerivedService.constructor']) {
      expect(rpc.handler(hidden)).toBeUndefined()
    }
    expect(rpc.unregisterService(instance)).toBe(true)
    expect(rpc.unregisterService(instance)).toBe(false)
    expect(rpc.handler('DerivedService.Read')).toBeUndefined()
    rpc.close()
  })

  it('registers a full class atomically, rejecting collisions and invalid names', () => {
    class Workers {
      First() {return true}
      Second() {return true}
    }
    const rpc = sample()
    rpc.register('Workers.Second', () => 'manual')
    expect(() => rpc.registerService(new Workers())).toThrow(/already registered/)
    expect(rpc.handler('Workers.First')).toBeUndefined()
    expect(rpc.handler('Workers.Second')!({},context)).toBe('manual')
    const workers = new Workers()
    expect(() => rpc.registerService(workers, '_seagull')).toThrow()
    expect(() => rpc.registerService(workers,'With.Dot')).toThrow()
    expect(() => rpc.registerService(workers, 'Broken Name')).toThrow()
    expect(() => rpc.registerService({ First() {return true} })).toThrow()
    rpc.unregister('Workers.Second')
    rpc.registerService(workers)
    expect(() => rpc.registerService(workers)).toThrow(/already registered/)
    expect(() => rpc.registerService(new Workers())).toThrow(/already registered/)
    expect(rpc.unregisterService(workers)).toBe(true)
    rpc.close()
  })

  it('removes only owned handlers, including after individual unregister/replacement', () => {
    class SharedService {
      One() {return 1}
      Two() {return 2}
    }
    const a = new SharedService(), b = new SharedService(), rpc = sample()
    rpc.registerService(a, 'FirstService').registerService(b, 'SecondService')
    expect(rpc.unregister('FirstService.One')).toBe(true)
    rpc.register('FirstService.One', () => 'manual')
    expect(rpc.unregisterService(a)).toBe(true)
    expect(rpc.handler('FirstService.One')!({},context)).toBe('manual')
    expect(rpc.handler('FirstService.Two')).toBeUndefined()
    expect(rpc.handler('SecondService.Two')!({},context)).toBe(2)
    expect(rpc.unregisterService(b)).toBe(true)
    rpc.close()
  })

  it('rejects classes with no exported prototype methods', () => {
    class NoPublicService {
      local() {return true}
      _Hidden() {return true}
      get Dangerous() {throw new Error('getter evaluated')}
    }
    const rpc = sample()
    expect(() => rpc.registerService(new NoPublicService())).toThrow(/public methods/)
    rpc.close()
  })
})

describe('Go -> class instance callbacks', () => {
  let fixture: Awaited<ReturnType<typeof startFixture>>
  beforeAll(async () => {fixture = await startFixture(true)})
  afterAll(async () => {await fixture?.close()})

  it('calls an instance method through the same Go RPC callback dispatcher', async () => {
    const rpc = seagullClient({
      url: fixture.url, serverPublicKey: fixture.pub, serverKeyID: 'fixture',
      credentials: new TextEncoder().encode('fixture-token'),
      enableWebRTC: false,
    })
    class Client {
      count = 0
      constructor(private readonly owner: RpcClient) {}
      async Echo(args: unknown, ctx: HandlerContext) {
        ctx.signal.throwIfAborted()
        this.count++
        const nested = await this.owner.call<{Value:string}>('TestService.Echo',{Value:'nested'})
        expect(nested.Value).toBe('nested')
        return args
      }
    }
    const service = new Client(rpc)
    rpc.registerService(service)
    try {
      await rpc.connect()
      const result = await rpc.call<{Value:string}>('TestService.Callback',{Value:'class callback'})
      expect(result.Value).toBe('class callback')
      expect(service.count).toBe(1)
      expect(rpc.unregisterService(service)).toBe(true)
      await expect(rpc.call('TestService.Callback',{Value:'after removal'})).rejects.toBeInstanceOf(RpcError)
    } finally {
      rpc.close()
    }
  })
})
