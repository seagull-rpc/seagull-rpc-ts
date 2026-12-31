import { expect, it, vi } from 'vitest'
import { ChannelNotSentError, RpcClient, RpcError, SessionResetError, TimeoutError } from '../src/index.js'
import type { ChannelSession, ChannelStream, RpcChannel, RpcEnvelope } from '../src/index.js'

class Queue<T> {
  private items:T[] = []
  private waiter?: (value:T)=>void
  push(value:T) {if (this.waiter) {const f=this.waiter; delete this.waiter; f(value)} else this.items.push(value)}
  read(signal:AbortSignal):Promise<T> {
    const item=this.items.shift()
    if (item !== undefined) return Promise.resolve(item)
    if (signal.aborted) return Promise.reject(signal.reason)
    return new Promise((resolve,reject) => {
      const abort=()=>{delete this.waiter; reject(signal.reason)}
      this.waiter=value=>{signal.removeEventListener('abort',abort); resolve(value)}
      signal.addEventListener('abort',abort,{once:true})
    })
  }
}
function fixture() {
  const states:Array<{controller:AbortController; incoming:Queue<RpcEnvelope>; sent:RpcEnvelope[]}> = []
  let second:Promise<void> = Promise.resolve(), fail = false
  let sending = Promise.resolve()
  let startSecond!: (options: Parameters<RpcChannel['connect']>[0]) => void
  const secondStarted = new Promise<Parameters<RpcChannel['connect']>[0]>(resolve => { startSecond = resolve })
  const driver:RpcChannel = {
    async connect(options) {
      if (states.length) {startSecond(options); await second; if (fail) throw new Error('offline')}
      const controller=new AbortController(), incoming=new Queue<RpcEnvelope>(), streams=new Queue<ChannelStream>(), sent:RpcEnvelope[]=[]
      states.push({controller,incoming,sent})
      const session:ChannelSession={
        signal:controller.signal, get connected(){return !controller.signal.aborted},
        info:{sessionID:`session-${states.length}`,channelID:'memory',activeTransport:'memory',role:states.length===1?'editor':'guest'},
        send:message=>{sent.push(message); return sending}, receive:signal=>incoming.read(signal),
        openStream:async()=>{throw new Error('unused')}, acceptStream:signal=>streams.read(signal),
        cancel:async()=>{}, statistics:()=>({transport:'memory'}), hold:()=>()=>{}, close:()=>controller.abort(),
      }
      return session
    },
    close:()=>{for(const state of states)state.controller.abort()},
  }
  return {driver,states,secondStarted, setSecond(value:Promise<void>){second=value}, setSend(value:Promise<void>){sending=value}, setFail(){fail=true}}
}
const response=(id:bigint,error:RpcEnvelope['error']=null):RpcEnvelope=>({id,reset:true,...(error?{error}:{result:{ok:true},error:null})})

it('waits for a fresh guest session before delivering reset and rejects other calls', async () => {
  const f=fixture(); let release!:()=>void
  f.setSecond(new Promise<void>(resolve=>{release=resolve}))
  const events:string[]=[]
  const c=new RpcClient({channel:f.driver,onSession:event=>events.push(event.state)})
  try {
    await c.connect()
    const old=c.session!.sessionID
    const waiting=expect(c.call('Test.Wait')).rejects.toThrow()
    const result=c.call('Test.Reset')
    await vi.waitFor(()=>expect(f.states[0]!.sent).toHaveLength(2))
    const reset=f.states[0]!.sent[1]!
    f.states[0]!.incoming.push(response(reset.id!))
    await vi.waitFor(()=>expect(f.states[0]!.controller.signal.aborted).toBe(true))
    await waiting
    let finished=false; void result.then(()=>{finished=true})
    await Promise.resolve(); expect(finished).toBe(false)
    release()
    expect(await result).toEqual({ok:true})
    expect(c.session!.sessionID).not.toBe(old)
    expect(c.GetRole()).toBe('guest')
    expect(events).toEqual(['connected','disconnected','connected'])
  } finally {release();c.close()}
})

it('reconnects after a reset response to an already cancelled call', async () => {
  vi.useFakeTimers()
  const f=fixture(), c=new RpcClient({channel:f.driver})
  let release!: () => void
  f.setSecond(new Promise<void>(resolve => { release = resolve }))
  try {
    await c.connect()
    const controller=new AbortController(), call=c.call('Test.Reset',{}, {signal:controller.signal,timeoutMs:1234})
    const id=f.states[0]!.sent[0]!.id!
    controller.abort(); await expect(call).rejects.toThrow()
    f.states[0]!.incoming.push(response(id))
    const replacement = await f.secondStarted
    await vi.advanceTimersByTimeAsync(19999)
    expect(replacement.signal.aborted).toBe(false)
    const reconnect = c.reconnect()
    release()
    await reconnect
    expect(c.session?.sessionID).toBe('session-2')
    expect(f.states[1]!.sent).toEqual([])
  } finally {release(); c.close(); vi.useRealTimers()}
})

it.each([
  {name:'remaining RPC deadline', timeoutMs:1000, elapsed:700, remaining:300},
  {name:'maximum connection budget', timeoutMs:30000, elapsed:2000, remaining:20000},
])('limits a confirmed reset to the $name', async ({timeoutMs, elapsed, remaining}) => {
  vi.useFakeTimers()
  const f = fixture(), c = new RpcClient({channel:f.driver})
  let release!: () => void
  f.setSecond(new Promise<void>(resolve => { release = resolve }))
  try {
    await c.connect()
    const call = c.call('Test.Reset', {}, {timeoutMs}).catch((error:unknown) => error)
    await vi.advanceTimersByTimeAsync(elapsed)
    f.states[0]!.incoming.push(response(f.states[0]!.sent[0]!.id!))
    const replacement = await f.secondStarted
    await vi.advanceTimersByTimeAsync(remaining - 1)
    expect(replacement.signal.aborted).toBe(false)
    await vi.advanceTimersByTimeAsync(1)
    expect(replacement.signal.reason).toBeInstanceOf(TimeoutError)
    const error = await call
    expect(error).toBeInstanceOf(SessionResetError)
    expect(error).toMatchObject({cause:replacement.signal.reason})
    expect(c.connected).toBe(false)
  } finally {release(); c.close(); vi.useRealTimers()}
})

it.each([null, {Code:403,Msg:'denied'}])('cancels the replacement after a confirmed reset (%j)', async remote => {
  vi.useFakeTimers()
  const f = fixture(), events: string[] = []
  const c = new RpcClient({channel:f.driver,onSession:event=>events.push(event.state)})
  const controller = new AbortController(), reason = new DOMException('cancelled replacement', 'AbortError')
  let release!: () => void
  f.setSecond(new Promise<void>(resolve => { release = resolve }))
  try {
    await c.connect()
    const call = c.call('Test.Reset', {}, {signal:controller.signal}).catch((error:unknown) => error)
    f.states[0]!.incoming.push(response(f.states[0]!.sent[0]!.id!, remote))
    const replacement = await f.secondStarted
    controller.abort(reason)
    expect(replacement.signal.reason).toBe(reason)
    const error = await call
    if (remote) {
      expect(error).toBeInstanceOf(RpcError)
      expect(error).toMatchObject({code:403,resetError:expect.any(SessionResetError)})
      expect((error as RpcError).resetError?.cause).toBe(reason)
    } else {
      expect(error).toBeInstanceOf(SessionResetError)
      expect((error as SessionResetError).cause).toBe(reason)
    }
    replacement.onSession?.({sessionID:'late',channelID:'memory',activeTransport:'memory'})
    release()
    await vi.advanceTimersByTimeAsync(0)
    expect(f.states[1]!.controller.signal.aborted).toBe(true)
    expect(c.session).toBeUndefined()
    expect(events).toEqual(['connected','disconnected'])
  } finally {release(); c.close(); vi.useRealTimers()}
})

it('keeps the confirmed reset if the original transport reports a late send error', async () => {
  const f = fixture(), c = new RpcClient({channel:f.driver})
  let release!: () => void, rejectSend!: (reason:Error) => void
  f.setSecond(new Promise<void>(resolve => { release = resolve }))
  f.setSend(new Promise<void>((_resolve,reject) => { rejectSend = reject }))
  try {
    await c.connect()
    const call = c.call('Test.Reset').catch((error:unknown) => error)
    f.states[0]!.incoming.push(response(f.states[0]!.sent[0]!.id!))
    await f.secondStarted
    rejectSend(new Error('previous connection closed'))
    release()
    expect(await call).toEqual({ok:true})
    expect(c.session?.sessionID).toBe('session-2')
    expect(f.states[1]!.sent).toEqual([])
  } finally {release(); c.close()}
})

it('preserves a server error if reconnect fails and exposes the reset failure separately', async () => {
  const f=fixture(), c=new RpcClient({channel:f.driver})
  try {
    await c.connect(); f.setFail()
    const call=c.call('Test.Reset')
    await vi.waitFor(()=>expect(f.states[0]!.sent).toHaveLength(1))
    f.states[0]!.incoming.push(response(f.states[0]!.sent[0]!.id!,{Code:403,Msg:'denied'}))
    const error=await call.catch((e:unknown)=>e)
    expect(error).toBeInstanceOf(RpcError)
    expect(error).toMatchObject({code:403,message:'denied',resetError:expect.any(SessionResetError)})
  } finally {c.close()}
})

it('reports an unsuccessful reconnect after a successful reset', async () => {
  const f=fixture(), c=new RpcClient({channel:f.driver})
  try {
    await c.connect(); f.setFail()
    const call=c.call('Test.Reset')
    await vi.waitFor(()=>expect(f.states[0]!.sent).toHaveLength(1))
    f.states[0]!.incoming.push(response(f.states[0]!.sent[0]!.id!))
    await expect(call).rejects.toBeInstanceOf(SessionResetError)
    expect(c.connected).toBe(false)
  } finally {c.close()}
})

it('joins a reconnect requested by the disconnected observer', async () => {
  const f=fixture()
  let observer:Promise<void> | undefined
  const client=new RpcClient({channel:f.driver,onSession:event=>{if(event.state==='disconnected' && !observer)observer=client.reconnect()}})
  try {
    await client.connect()
    const call=client.call('Test.Reset')
    await vi.waitFor(()=>expect(f.states[0]!.sent).toHaveLength(1))
    f.states[0]!.incoming.push(response(f.states[0]!.sent[0]!.id!))
    expect(await call).toEqual({ok:true})
    await observer
    expect(f.states).toHaveLength(2)
    expect(client.connected).toBe(true)
  } finally {client.close()}
})

it('close wins over reset reconnect', async () => {
  const f=fixture()
  const client=new RpcClient({channel:f.driver,onSession:event=>{if(event.state==='disconnected')client.close()}})
  await client.connect()
  const call=client.call('Test.Reset')
  await vi.waitFor(()=>expect(f.states[0]!.sent).toHaveLength(1))
  f.states[0]!.incoming.push(response(f.states[0]!.sent[0]!.id!))
  await expect(call).rejects.toBeInstanceOf(SessionResetError)
  expect(f.states).toHaveLength(1)
})

it('rejects reset attached to an incoming request', async () => {
  const f=fixture(), c=new RpcClient({channel:f.driver})
  try {
    await c.connect()
    f.states[0]!.incoming.push({id:4n,fn:'Client.Bad',reset:true,error:null})
    await vi.waitFor(()=>expect(c.connected).toBe(false))
    expect(f.states).toHaveLength(1)
  } finally {c.close()}
})

it('rejects reset on an unrelated response without reconnecting', async () => {
  const f=fixture(), c=new RpcClient({channel:f.driver})
  try {
    await c.connect()
    f.states[0]!.incoming.push(response(99n))
    await vi.waitFor(()=>expect(c.connected).toBe(false))
    expect(f.states).toHaveLength(1)
  } finally {c.close()}
})

it('keeps the original error and does not retain definitely unsent requests', async () => {
  const f=fixture(), original=f.driver.connect.bind(f.driver)
  const reason=new DOMException('cancelled before write','AbortError')
  const channel:RpcChannel={close:()=>f.driver.close(),connect:async options=>{
    const session=await original(options)
    return {...session,send:async()=>{throw new ChannelNotSentError(reason)}}
  }}
  const client=new RpcClient({channel})
  try {
    await client.connect()
    for(let i=0;i<4100;i++) {
      const error=await client.call('Test.Unsent').catch((value:unknown)=>value)
      expect(error).toBe(reason)
    }
    expect(client.connected).toBe(true)
  } finally {client.close()}
})

it('bounds ambiguous abandoned calls while preserving the caller cancellation', async () => {
  const f=fixture(), client=new RpcClient({channel:f.driver})
  const reason=new DOMException('cancelled','AbortError')
  try {
    await client.connect()
    for(let i=0;i<4097;i++) {
      const controller=new AbortController()
      const call=client.call('Test.Wait',{}, {signal:controller.signal})
      controller.abort(reason)
      expect(await call.catch((value:unknown)=>value)).toBe(reason)
    }
    expect(client.connected).toBe(false)
  } finally {client.close()}
})

it('rejects reset on a stream without reconnecting the session', async () => {
  const f=fixture(), original=f.driver.connect.bind(f.driver)
  const channel:RpcChannel={close:()=>f.driver.close(),connect:async options=>{
    const session=await original(options)
    return {...session,openStream:async()=>({
      signal:session.signal,send:async()=>{},receive:async()=>({id:1n,reset:true,result:{},error:null}),close:()=>{},
    })}
  }}
  const client=new RpcClient({channel})
  try {
    await client.connect()
    await expect(client.openStream('Test.Stream')).rejects.toThrow('RPC stream')
    expect(client.connected).toBe(true)
    expect(f.states).toHaveLength(1)
  } finally {client.close()}
})

it('validates reset flag type and excludes requests and stream identifiers', async () => {
  const {WireCodec}=await import('../src/wire.js')
  const codec=await WireCodec.create(undefined,undefined,false)
  try {
    const encode=(value:unknown)=>codec.encode(value as RpcEnvelope)
    expect(()=>codec.decode(encode({id:1n,fn:'Test.Bad',reset:true,error:null}))).toThrow()
    expect(()=>codec.decode(encode({id:1n,result:{},reset:'true',error:null}))).toThrow()
    expect(()=>codec.decode(encode({id:1n,result:{},reset:true,stream_id:2n,error:null}))).toThrow()
  } finally {codec.close()}
})
