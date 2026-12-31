import { SeagullChannel } from '../src/channel/seagull/index.js'
import type { SeagullChannelConfig } from '../src/channel/seagull/index.js'
import { seagullClient } from './seagull-client.js'
import { callTelemetry } from './call-telemetry.js'
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest'
import { RpcClient, ConnectionError, ServerKeyError, RpcError, TimeoutError } from '../src/index.js'
import type { RpcChannel, ChannelSession } from '../src/index.js'
import { startFixture } from './helpers.js'
import { WireCodec } from '../src/wire.js'
import * as resumption from '../src/channel/seagull/internal/resumption.js'
import { readFile } from 'node:fs/promises'

let fixture: Awaited<ReturnType<typeof startFixture>>
beforeAll(async()=>{fixture=await startFixture(true)})
afterAll(async()=>{await fixture?.close()})
const config = () => ({url:fixture.url,serverPublicKey:fixture.pub,serverKeyID:'fixture',credentials:new TextEncoder().encode('fixture-token')})
function captureChannel(options: SeagullChannelConfig) {
  const standard = new SeagullChannel(options)
  let session: ChannelSession
  const channel: RpcChannel = {connect:async options => {session = await standard.connect(options); return session}, close:() => standard.close()}
  return {channel, get session() {return session}}
}

describe('Go WS interoperability',()=>{
  it('loads the server dictionary in the background while ordinary RPC remains usable',async()=>{
    let release!:(value:Uint8Array|undefined)=>void
    let loaded!:()=>void
    const loading=new Promise<void>(resolve=>{loaded=resolve})
    const cached=new Promise<Uint8Array|undefined>(resolve=>{release=resolve})
    const saved:Uint8Array[]=[]
    const c=seagullClient({...config(),dictionaryStore:{
      load:async()=>{loaded();return cached},
      save:async(_hash:string,data:Uint8Array)=>{saved.push(Uint8Array.from(data))},
    }})
    try {
      await c.connect()
      await loading
      expect(c.channelStatistics().dictionaryHash).toBe('')
      expect((await c.call<{Value:string}>('TestService.Echo',{Value:'паралельно зі сховищем'})).Value).toBe('паралельно зі сховищем')
      const sessionID=c.session!.sessionID
      const inFlight=Array.from({length:12},(_,i)=>{
        const value=String(i)+' повідомлення до перемикання '.repeat(500)
        return c.call<{Value:string}>('TestService.Delay',{Milliseconds:150,Value:value}).then(reply=>expect(reply.Value).toBe(value))
      })
      release(undefined)
      await vi.waitFor(()=>expect(c.channelStatistics().dictionaryHash).not.toBe(''),{timeout:5000})
      await Promise.all(inFlight)
      expect(c.session!.sessionID).toBe(sessionID)
      expect(saved).toEqual([new Uint8Array(await readFile(new URL('../../seagull-rpc/protocol/testdata/v5/seagull.dict',import.meta.url)))])
      const value='безшовний перехід '.repeat(1000)
      expect((await c.call<{Value:string}>('TestService.Echo',{Value:value})).Value).toBe(value)
    } finally {c.close();release?.(undefined)}
  })
  it.each(['missing','cached','stale','load error','save error'])('validates storage and downloads only a missing or mismatched dictionary: %s',async mode=>{
    const dictionary=new Uint8Array(await readFile(new URL('../../seagull-rpc/protocol/testdata/v5/seagull.dict',import.meta.url)))
    const methods:string[]=[]
    let saved=0
    const c=seagullClient({...config(),telemetry:callTelemetry(event=>{methods.push(event.method)}),dictionaryStore:{
      load:async()=>{
        if(mode==='load error') throw new Error('storage unavailable')
        return mode==='cached'?dictionary:mode==='stale'?new Uint8Array(dictionary.length):undefined
      },
      save:async()=>{saved++;if(mode==='save error') throw new Error('write unavailable')},
    }})
    try {
      await c.connect()
      const id=c.session!.sessionID
      await vi.waitFor(()=>expect(c.channelStatistics().dictionaryHash).not.toBe(''),{timeout:5000})
      expect(c.session!.sessionID).toBe(id)
      expect(methods.filter(method=>method==='_seagull.control.dictionary.get')).toHaveLength(mode==='cached'?0:1)
      expect(saved).toBe(mode==='cached'?0:1)
      expect((await c.call<{Value:string}>('TestService.Echo',{Value:'after'.repeat(1000)})).Value).toBe('after'.repeat(1000))
    } finally {c.close()}
  })
  it.each(['off', 'zstd', 'zstd-dict'] as const)('receives Go broadcasts with %s and no persistent dictionary store', async compression => {
    const methods: string[] = []
    const received: number[] = []
    const blob = new Uint8Array(4096).fill(65)
    const frames = vi.spyOn(WireCodec.prototype, 'decode')
    const c = seagullClient({ ...config(), compression, telemetry:callTelemetry(event=>{ methods.push(event.method) }) })
    c.register('Client.Blob', async args => {
      const { Index, Payload } = args as { Index: number; Payload: Uint8Array }
      if (!(Payload instanceof Uint8Array) || Payload.length !== blob.length || !Payload.every(b => b === 65))
        throw new Error('corrupt broadcast payload')
      received.push(Number(Index))
    })
    try {
      await c.connect()
      expect(c.channelStatistics().compression).toBe(compression)
      if (compression === 'zstd-dict') {
        await vi.waitFor(() => expect(c.channelStatistics().dictionaryHash).not.toBe(''), { timeout: 5000 })
      } else expect(c.channelStatistics().dictionaryHash).toBe('')
      await c.call('TestService.BroadcastBlob', { Payload: blob })
      await vi.waitFor(() => expect(received).toHaveLength(9), { timeout: 5000 })
      expect(received).toEqual(Array.from({ length: 9 }, (_, i) => i))
      const next = await c.call<{ Value: string }>('TestService.Echo', { Value: 'after broadcast' })
      expect(next.Value).toBe('after broadcast')
      expect(methods.filter(m => m === '_seagull.control.dictionary.get')).toHaveLength(compression === 'zstd-dict' ? 1 : 0)
      const envelopes = frames.mock.calls.map(([data]) => data).filter(data => data[0] === 2)
      expect(envelopes.length).toBeGreaterThan(1)
      for (const data of envelopes) {
        const header = new DataView(data.buffer, data.byteOffset, data.byteLength)
        expect(header.getBigUint64(1)).toBeGreaterThan(0n)
        expect(data[21 + header.getUint16(17) + header.getUint16(19)]).toBe(compression === 'off' ? 0 : 1)
      }
    } finally { c.close(); frames.mockRestore() }
  })
  it('ignores a late dictionary load after closing its session',async()=>{
    const dictionary=new Uint8Array(await readFile(new URL('../../seagull-rpc/protocol/testdata/v5/seagull.dict',import.meta.url)))
    let release!:(bytes:Uint8Array)=>void
    const methods:string[]=[]
    const loading=new Promise<Uint8Array>(resolve=>{release=resolve})
    let saves=0
    const c=seagullClient({...config(),telemetry:callTelemetry(event=>{methods.push(event.method)}),dictionaryStore:{load:()=>loading,save:async()=>{saves++}}})
    await c.connect();c.close();release(dictionary)
    await loading;await new Promise(resolve=>setTimeout(resolve,20))
    expect(saves).toBe(0)
    expect(methods.some(method=>method.startsWith('_seagull.control.dictionary.'))).toBe(false)
  })
  it.each(['missing ID','missing secret','missing expiry','empty ID','long ID','expired','unsafe expiry','short secret'])('rejects a malformed ready ticket: %s',async invalid=>{
    vi.stubGlobal('indexedDB',{})
    vi.spyOn(resumption,'readTicket').mockResolvedValue(undefined)
    const stored=vi.spyOn(resumption,'storeTicket').mockResolvedValue()
    const decode=WireCodec.prototype.decode
    let secret:Uint8Array|undefined
    vi.spyOn(WireCodec.prototype,'decode').mockImplementation(function(this:WireCodec,...args:Parameters<WireCodec['decode']>){
      const message=decode.apply(this,args)
      if(message.fn==='_seagull.control.ready') {
        const ticket=message.args as Record<string,unknown>
        if(invalid==='missing ID') delete ticket.ResumeID
        if(invalid==='missing secret') delete ticket.ResumeSecret
        if(invalid==='missing expiry') delete ticket.ResumeExpiresAt
        if(invalid==='empty ID') ticket.ResumeID=''
        if(invalid==='long ID') ticket.ResumeID='x'.repeat(129)
        if(invalid==='expired') ticket.ResumeExpiresAt=Math.floor(Date.now()/1000)-1
        if(invalid==='unsafe expiry') ticket.ResumeExpiresAt=9007199254740992n
        if(invalid==='short secret') ticket.ResumeSecret=new Uint8Array(31).fill(7)
        secret=ticket.ResumeSecret as Uint8Array|undefined
      }
      return message
    })
    const client=seagullClient({...config(),enableResumption:true})
    try {
      await expect(client.connect()).rejects.toThrow()
      expect(client.connected).toBe(false)
      expect(stored).not.toHaveBeenCalled()
      if(secret) expect(secret.every(value=>value===0)).toBe(true)
    } finally {client.close();vi.restoreAllMocks();vi.unstubAllGlobals()}
  })
  it('performs batch RPC with ordered partial errors and binary payloads',async()=>{
    const c=seagullClient(config());await c.connect()
    const results=await c.callBatch([
      {method:'TestService.Echo',args:{Value:'first',Binary:new Uint8Array([0,128,255])}},
      {method:'TestService.Fail',args:{}},
      {method:'TestService.Echo',args:{Value:'last'}}
    ])
    expect(results).toHaveLength(3)
    expect((results[0]!.result as {Value:string;Binary:Uint8Array}).Value).toBe('first')
    expect((results[0]!.result as {Value:string;Binary:Uint8Array}).Binary).toEqual(new Uint8Array([0,128,255]))
    expect(results[1]!.error).toBeInstanceOf(RpcError)
    expect((results[2]!.result as {Value:string}).Value).toBe('last')
    await expect(c.callBatch([{method:'Seagull.Batch'}])).rejects.toThrow()
    expect(c.connected).toBe(true);c.close()
  })
  it('serves Go-initiated batch callbacks through registered TypeScript handlers',async()=>{
    const c=seagullClient(config())
    c.register('Client.Echo',args=>args)
    c.register('Client.Fail',()=>{throw new Error('expected partial failure')})
    await c.connect()
    const result=await c.call<{Value:string}>('TestService.BatchCallback',{})
    expect(result.Value).toBe('last')
    expect(c.connected).toBe(true);c.close()
  })
  it.each([false, true])('receives ordered broadcasts and stops at the first failure (%s)', async fail => {
    const c = seagullClient(config())
    const received: number[] = []
    let running = 0, maximum = 0
    const sent = vi.spyOn(WireCodec.prototype, 'encode')
    const decoded = vi.spyOn(WireCodec.prototype, 'decode')
    c.register('Client.Event', async arg => {
      const id = Number(arg)
      running++
      maximum = Math.max(running, maximum)
      await new Promise(resolve => setTimeout(resolve, 2))
      received.push(id)
      running--
      if (fail && id === 3) throw new Error('event rejected')
    })
    try {
      await c.connect()
      await c.call('TestService.BroadcastEvents', {})
      await vi.waitFor(() => {
        if (fail) expect(c.connected).toBe(false)
        else expect(received).toHaveLength(12)
      }, { timeout: 5000 })
      expect(received).toEqual(Array.from({length: fail ? 4 : 12}, (_, i) => i))
      expect(maximum).toBe(1)
      const groups = decoded.mock.results.flatMap(r =>
        r.type === 'return' && r.value.fn === 'Seagull.Batch' ? [r.value] : [])
      expect(groups.length).toBeGreaterThan(0)
      for (const group of groups) {
        const payload = group.args as { OrderedEvents: boolean; Calls: { Args: number }[] }
        expect(payload.OrderedEvents).toBe(true)
        expect(payload.Calls.length).toBeLessThanOrEqual(8)
        const ack = sent.mock.calls.find(([m]) => !m.fn && m.id === group.id)?.[0]
        if (fail && payload.Calls.some(call => call.Args === 3)) {
          expect(ack?.error?.Msg).toBe('event rejected')
        } else {
          expect(ack?.result).toEqual({ Delivered: payload.Calls.length })
        }
      }
    } finally {
      c.close()
      sent.mockRestore()
      decoded.mockRestore()
    }
  })
  it('sends notifications without breaking the session on an untagged reply',async()=>{
    const c=seagullClient(config());await c.connect()
    await c.notify('TestService.Echo',{Value:'notification'})
    await c.notify('TestService.Fail',{})
    // The correlated RPC also serves as a barrier for subsequent frames.
    expect((await c.call<{Value:string}>('TestService.Delay',{Milliseconds:30,Value:'after notification'})).Value).toBe('after notification')
    expect(c.connected).toBe(true);c.close()
  })
  it('authenticates and multiplexes bigint, decimal and binary calls',async()=>{
    const c=seagullClient(config()); await c.connect()
    expect(c.connected).toBe(true); expect(c.session!.activeTransport).toBe('ws')
    const args={Value:'hello'.repeat(3000),Big:9007199254740993n,Signed:-9007199254740993n,Binary:new Uint8Array([0,128,255]),Price:'123.4500'}
    const results=await Promise.all(Array.from({length:8},()=>c.call('TestService.Echo',args)))
    for(const value of results) expect(value).toEqual(args)
    await expect(c.call('TestService.Fail',{})).rejects.toBeInstanceOf(RpcError)
    await expect(c.call('Unknown.Method',{})).rejects.toBeInstanceOf(RpcError)
    c.close(); expect(c.connected).toBe(false); c.close()
  })
  it('serves callbacks while another call is pending',async()=>{
    const c=seagullClient(config())
    c.register('Client.Echo',async args=>{
      await c.call('TestService.Echo',{Value:'nested'})
      return args
    })
    await c.connect()
    const result=await c.call<{Value:string}>('TestService.Callback',{Value:'callback'})
    expect(result.Value).toBe('callback')
    c.unregister('Client.Echo')
    await expect(c.call('TestService.Callback',{})).rejects.toBeInstanceOf(RpcError)
    c.close()
  })
  it('times out, ignores late reply, cancels pending and reconnects with fresh identity',async()=>{
    const c=seagullClient(config()); await c.connect()
    const id=c.session!.sessionID
    await expect(c.call('TestService.Delay',{Milliseconds:80,Value:'late'},{timeoutMs:10})).rejects.toBeInstanceOf(TimeoutError)
    const abort=new AbortController()
    const call=c.call('TestService.Delay',{Milliseconds:80},{signal:abort.signal})
    abort.abort()
    await expect(call).rejects.toThrow()
    expect((await c.call<{Value:string}>('TestService.Echo',{Value:'next'})).Value).toBe('next')
    c.close()
    await expect(c.reconnect()).rejects.toThrow()
    const fresh=seagullClient(config());await fresh.connect();expect(fresh.session!.sessionID).not.toBe(id);fresh.close()
  })
  it.each(['unary', 'batch', 'after FIN'])('cancels a running Go handler (%s) and keeps the same session', async mode => {
    const c = seagullClient(config())
    const events: string[] = []
    c.register('Client.Started', async () => { events.push('started'); return {} })
    c.register('Client.Stopped', async args => { events.push((args as {Value: string}).Value); return {} })
    const controller = new AbortController()
    try {
      await c.connect()
      const sessionID = c.session!.sessionID
      const options = { signal: controller.signal, timeoutMs: 8000 }
      const pending = mode === 'batch'
        ? c.callBatch([{method: 'TestService.ObserveCancel', args: {}}], options)
        : mode === 'unary' ? c.call('TestService.ObserveCancel', {}, options) : undefined
      if (!pending) {
        const stream = await c.openStream('TestService.WaitAfterFIN', {}, options)
        await stream.closeWrite()
      }
      await vi.waitFor(() => expect(events).toEqual(['started']), {timeout: 3000})
      controller.abort()
      if (pending) await expect(pending).rejects.toThrow()
      await vi.waitFor(() => expect(events).toEqual(['started', 'context canceled']), {timeout: 3000})
      expect((await c.call<{Value:string}>('TestService.Echo', {Value:'next'})).Value).toBe('next')
      expect(c.session!.sessionID).toBe(sessionID)
    } finally {
      controller.abort()
      c.close()
    }
  })
  it('rejects credentials and pinned identity before business calls',async()=>{
    for(const overrides of [{credentials:new Uint8Array([0])},{serverKeyID:'wrong'},{serverPublicKey:Buffer.alloc(32).toString('base64')}]) {
      const c=seagullClient({...config(),...overrides})
      await expect(c.connect()).rejects.toThrow();expect(c.connected).toBe(false);c.close()
    }
  })
  it.each(['signature','key ID'])('reports an explicit server key error at %s handshake before bootstrap',async reason=>{
    let bootstrapFrames=0
    const c=seagullClient({...config(),
      ...(reason==='signature'?{serverPublicKey:Buffer.alloc(32).toString('base64')}:{serverKeyID:'old-server'}),
      webSocketFactory:url=>{
        const socket=new WebSocket(url), send=socket.send.bind(socket)
        vi.spyOn(socket,'send').mockImplementation(frame=>{if(typeof frame!=='string') bootstrapFrames++;send(frame)})
        return socket
      },
    })
    try {
      const error=await c.connect().catch((error:unknown)=>error)
      expect(error).toBeInstanceOf(ServerKeyError)
      expect(error).toBeInstanceOf(ConnectionError)
      expect(c.connected).toBe(false)
      expect(bootstrapFrames).toBe(0)
    } finally {c.close()}
  })
  it.each(['signature','key ID'])('preserves a cached ticket on %s identity failure without fallback or credentials',async reason=>{
    let ticket:resumption.ResumeTicket|undefined
    vi.stubGlobal('indexedDB', {})
    vi.spyOn(resumption,'readTicket').mockImplementation(async()=>ticket)
    vi.spyOn(resumption,'storeTicket').mockImplementation(async(_scope,_previousID,id,secret,expiresAt)=>{
      ticket={id,expiresAt,key:await crypto.subtle.importKey('raw',Uint8Array.from(secret),{name:'HMAC',hash:'SHA-256'},false,['sign'])}
    })
    const deleted=vi.spyOn(resumption,'deleteTicket').mockImplementation(async()=>{ticket=undefined})
    const seed=seagullClient({...config(),enableResumption:true})
    let client:RpcClient|undefined
    try {
      await seed.connect();seed.close()
      const cached=ticket
      let sockets=0, bootstrapFrames=0
      client=seagullClient({...config(),enableResumption:true,
        ...(reason==='signature'?{serverPublicKey:Buffer.alloc(32).toString('base64')}:{serverKeyID:'old-server'}),
        webSocketFactory:url=>{
          sockets++
          const socket=new WebSocket(url),send=socket.send.bind(socket)
          vi.spyOn(socket,'send').mockImplementation(frame=>{if(typeof frame!=='string') bootstrapFrames++;send(frame)})
          return socket
        },
      })
      await expect(client.connect()).rejects.toBeInstanceOf(ServerKeyError)
      expect(sockets).toBe(1)
      expect(bootstrapFrames).toBe(0)
      expect(deleted).not.toHaveBeenCalled()
      expect(ticket).toBe(cached)
    } finally {seed.close();client?.close();vi.unstubAllGlobals()}
  })
  it('keeps the default bootstrap budget at twenty seconds without IndexedDB',async()=>{
    const timers=vi.spyOn(globalThis,'setTimeout')
    const client=seagullClient({...config(),enableResumption:true})
    try {
      expect(typeof indexedDB).toBe('undefined')
      await client.connect()
      expect(client.session?.activeTransport).toBe('ws')
      expect(client.channelStatistics().resumed).toBe(false)
      expect(timers.mock.calls.some(([,delay])=>delay===20000)).toBe(true)
      expect(timers.mock.calls.some(([,delay])=>delay===10000)).toBe(false)
    } finally {client.close()}
  })
  it.each(['credentials provider','ticket storage'])('preserves a cached ticket when %s reports cancellation',async stage=>{
    let ticket:resumption.ResumeTicket|undefined,cancelOnStore=false
    const controller=new AbortController(),cancellation=new DOMException('Connection attempt canceled','AbortError')
    vi.stubGlobal('indexedDB',{})
    vi.spyOn(resumption,'readTicket').mockImplementation(async()=>ticket)
    vi.spyOn(resumption,'storeTicket').mockImplementation(async(_scope,_previousID,id,secret,expiresAt)=>{
      if(cancelOnStore) {controller.abort(cancellation);return}
      ticket={id,expiresAt,key:await crypto.subtle.importKey('raw',Uint8Array.from(secret),{name:'HMAC',hash:'SHA-256'},false,['sign'])}
    })
    const deleted=vi.spyOn(resumption,'deleteTicket').mockImplementation(async()=>{ticket=undefined})
    const seed=seagullClient(config())
    let client:RpcClient|undefined,sockets=0
    try {
      await seed.connect();seed.close()
      const cached=ticket
      cancelOnStore=stage==='ticket storage'
      client=seagullClient({...config(),
        credentials:()=>{if(stage==='credentials provider') throw cancellation;return config().credentials},
        webSocketFactory:url=>{sockets++;return new WebSocket(url)},
      })
      await expect(client.connect({signal:controller.signal})).rejects.toBe(cancellation)
      expect(sockets).toBe(1)
      expect(deleted).not.toHaveBeenCalled()
      expect(ticket).toBe(cached)
    } finally {seed.close();client?.close();vi.unstubAllGlobals()}
  })
  it('honours an explicit connect timeout before the default bootstrap budget',async()=>{
    const timers=vi.spyOn(globalThis,'setTimeout')
    const client=seagullClient(config())
    try {
      await client.connect({timeoutMs:1234})
      expect(timers.mock.calls.some(([,delay])=>delay===1234)).toBe(true)
      expect(timers.mock.calls.some(([,delay])=>delay===20000)).toBe(false)
    } finally {client.close()}
  })
  it('cancels a cached-ticket connect without starting another socket or deleting the ticket',async()=>{
    const key=await crypto.subtle.importKey('raw',new Uint8Array(32),{name:'HMAC',hash:'SHA-256'},false,['sign'])
    const ticket={id:'cancelled-ticket',key,expiresAt:Math.floor(Date.now()/1000)+60}
    vi.stubGlobal('indexedDB',{})
    vi.spyOn(resumption,'readTicket').mockResolvedValue(ticket)
    const deleted=vi.spyOn(resumption,'deleteTicket').mockResolvedValue()
    const controller=new AbortController()
    let sockets=0
    const client=seagullClient({...config(),webSocketFactory:url=>{
      sockets++;controller.abort();return new WebSocket(url)
    }})
    try {
      await expect(client.connect({signal:controller.signal})).rejects.toThrow()
      expect(sockets).toBe(1)
      expect(deleted).not.toHaveBeenCalled()
    } finally {client.close();vi.unstubAllGlobals()}
  })
  it('validates URL and survives connect/close races',async()=>{
    expect(()=>seagullClient({...config(),url:'ws://example.com/rpc'})).toThrow()
    const c=seagullClient(config())
    const connecting=c.connect();c.close()
    await expect(connecting).rejects.toThrow()
    expect(c.connected).toBe(false)
  })
  it('does not send a cancelled queued RPC and honours notification timeout',async()=>{
    const c=seagullClient(config());await c.connect()
    const before=await c.call<{Calls:number}>('TestService.Stats')
    let release!:()=>void
    const gate=new Promise<void>(resolve=>{release=resolve})
    const original=crypto.subtle.encrypt.bind(crypto.subtle)
    const spy=vi.spyOn(crypto.subtle,'encrypt').mockImplementationOnce(async(...args)=>{await gate;return original(...args)})
    const first=c.call('TestService.Echo',{Value:'first'})
    const controller=new AbortController()
    const cancelled=c.call('TestService.SideEffect',{}, {signal:controller.signal})
    controller.abort()
    await expect(cancelled).rejects.toThrow()
    const notification=c.notify('TestService.SideEffect',{}, {timeoutMs:10})
    const settled=await Promise.race([notification.then(()=>false,error=>error instanceof TimeoutError),new Promise<boolean>(resolve=>setTimeout(()=>resolve(false),50))])
    release();await first;spy.mockRestore()
    const after=await c.call<{Calls:number}>('TestService.Stats')
    expect(after.Calls).toBe(before.Calls);c.close()
    expect(settled).toBe(true)
  })
  it('releases a dictionary codec that resolves after connect cancellation',async()=>{
    const dictionary=new Uint8Array(await readFile(new URL('../../seagull-rpc/protocol/testdata/v5/seagull.dict',import.meta.url)))
    const codec=await WireCodec.create(dictionary)
    const closed=vi.spyOn(codec,'close')
    let release!:(codec:WireCodec)=>void
    const late=new Promise<WireCodec>(resolve=>{release=resolve})
    const creating=vi.spyOn(WireCodec,'create').mockReturnValueOnce(late)
    const c=seagullClient(config())
    const connected=c.connect();c.close()
    await expect(connected).rejects.toThrow()
    release(codec);await late;await Promise.resolve()
    expect(closed).toHaveBeenCalledTimes(1)
    creating.mockRestore();closed.mockRestore()
  })
  it.each(['close','reconnect'])('honours synchronous %s observers while replacing a dead active Runtime', async action=>{
    let replacing=false, sockets=0
    let nested:Promise<unknown>|undefined
    const options={...config(), webSocketFactory:(url:string)=>{sockets++;return new WebSocket(url)}}
    const capture=captureChannel(options)
    const c=new RpcClient({...options, channel:capture.channel,
      onSession:event=>{
        if(event.state!=='disconnected'||!replacing) return
        replacing=false
        if(action==='close') c.close()
        else nested=c.reconnect().catch((error:unknown)=>error)
      },
    })
    await c.connect()
    // Reproduce the interval between active carrier loss and fallback without a second live WebSocket.
    type DeadSocket={signal:AbortSignal;close(error?:Error):void}
    const runtime=capture.session as unknown as {active:{socket:DeadSocket}}
    const original=runtime.active.socket
    runtime.active.socket={signal:AbortSignal.abort(new ConnectionError()),close:error=>original.close(error)}
    replacing=true
    try {
      const result=await c.connect().catch((error:unknown)=>error)
      if(action==='close') {
        expect(result).toBeInstanceOf(ConnectionError)
        expect(c.connected).toBe(false)
        expect(sockets).toBe(1)
      } else {
        expect(await nested).toBeInstanceOf(Error)
        expect(sockets).toBe(2)
        expect(c.connected).toBe(true)
      }
    } finally {c.close();await nested}
  })
  it('ignores ICE candidate stats completing after a fresh reconnect', async()=>{
    let connected=0
    const capture=captureChannel(config())
    const c=new RpcClient({...config(),channel:capture.channel,onSession:event=>{if(event.state==='connected') connected++}})
    await c.connect()
    type Candidate={address:string}
    type Carrier={profile:string;socket:{selectedRemoteCandidate?:()=>Promise<Candidate>}}
    const runtime=capture.session as unknown as {active:Carrier;readSelectedICECandidate(carrier:Carrier):Promise<void>;close():void}
    let resolve!:(candidate:Candidate)=>void
    const candidate=new Promise<Candidate>(done=>{resolve=done})
    runtime.active.profile='webrtc'
    runtime.active.socket.selectedRemoteCandidate=()=>candidate
    const reading=runtime.readSelectedICECandidate(runtime.active)
    try {
      runtime.close()
      await c.reconnect()
      const notifications=connected
      resolve({address:'192.0.2.1'})
      await reading
      expect(connected).toBe(notifications)
      expect(c.channelStatistics().webRTCServerIP).toBeUndefined()
      expect(await c.call('TestService.Echo',{Value:'свіжа'})).toMatchObject({Value:'свіжа'})
    } finally {resolve({address:'192.0.2.1'});c.close();await reading}
  })
  it('does not mistake a probe waiting in the local send queue for a dead carrier', async()=>{
    const capture=captureChannel(config())
    const c=new RpcClient({...config(),channel:capture.channel});await c.connect()
    // Isolate the runtime scheduler with the real wire format and a Go peer, without browser SCTP.
    const runtime=capture.session as unknown as {active:{profile:string};startHealth(carrier:unknown):void}
    runtime.active.profile='webrtc'
    vi.useFakeTimers()
    let release!:()=>void
    const gate=new Promise<void>(resolve=>{release=resolve})
    const encrypt=crypto.subtle.encrypt.bind(crypto.subtle)
    const spy=vi.spyOn(crypto.subtle,'encrypt').mockImplementationOnce(async(...args)=>{await gate;return encrypt(...args)})
    const pending=c.call<{Value:string}>('TestService.Echo',{Value:'черга жива'}).catch((error:unknown)=>error)
    try {
      runtime.startHealth(runtime.active)
      await vi.advanceTimersByTimeAsync(15000)
      expect(c.connected).toBe(true)
      release()
      expect(await pending).toMatchObject({Value:'черга жива'})
    } finally {
      release();c.close();spy.mockRestore();vi.useRealTimers()
      await pending
    }
  })
  it('allows the full probe response budget after waiting near the queue deadline', async()=>{
    let socket!:WebSocket
    let drop=false, writes=0
    let sent!:()=>void, release!:()=>void
    const probeSent=new Promise<void>(resolve=>{sent=resolve})
    const gate=new Promise<void>(resolve=>{release=resolve})
    const options={...config(),compression:"zstd" as const,webSocketFactory:(url:string)=>{
      socket=new WebSocket(url)
      socket.addEventListener('message',event=>{if(drop) event.stopImmediatePropagation()})
      return socket
    }}
    const capture=captureChannel(options)
    const c=new RpcClient({...options,channel:capture.channel})
    await c.connect()
    const runtime=capture.session as unknown as {active:{profile:string};startHealth(carrier:unknown):void}
    runtime.active.profile='webrtc'
    vi.useFakeTimers()
    const encrypt=crypto.subtle.encrypt.bind(crypto.subtle)
    const encryptSpy=vi.spyOn(crypto.subtle,'encrypt').mockImplementationOnce(async(...args)=>{await gate;return encrypt(...args)})
    const send=socket.send.bind(socket)
    const sendSpy=vi.spyOn(socket,'send').mockImplementation(frame=>{send(frame);if(++writes===2) sent()})
    const pending=c.call('TestService.Echo',{Value:'повільна черга'}).catch((error:unknown)=>error)
    try {
      runtime.startHealth(runtime.active)
      await vi.advanceTimersByTimeAsync(14000)
      drop=true;release()
      await probeSent
      await vi.advanceTimersByTimeAsync(1000)
      expect(c.connected).toBe(true)
      await vi.advanceTimersByTimeAsync(9000)
      expect(c.connected).toBe(false)
      expect(await pending).toBeInstanceOf(ConnectionError)
    } finally {
      release();c.close();encryptSpy.mockRestore();sendSpy.mockRestore();vi.useRealTimers()
      await pending
    }
  })
  it('fails pending calls on channel loss and reconnects to a fresh session',async()=>{
    let socket!:WebSocket
    const c=seagullClient({...config(),webSocketFactory:url=>{socket=new WebSocket(url);return socket}})
    await c.connect();const old=c.session!.sessionID
    const pending=c.call('TestService.Delay',{Milliseconds:40,Value:'lost'})
    socket.close()
    await expect(pending).rejects.toThrow()
    expect(c.connected).toBe(false)
    await c.reconnect();expect(c.session!.sessionID).not.toBe(old)
    expect((await c.call<{Value:string}>('TestService.Echo',{Value:'fresh'})).Value).toBe('fresh');c.close()
  })
})

it('receives the role from the server and only updates the current session', async () => {
  const client = seagullClient(config())
  const other = seagullClient(config())
  expect(client.GetRole()).toBeUndefined()
  try {
    await Promise.all([client.connect(), other.connect()])
    expect(client.GetRole()).toBe('guest')
    await expect(client.call('TestService.Moderate', {})).rejects.toThrow(/forbidden/)
    await client.call('TestService.Enter', {})
    expect(client.GetRole()).toBe('moderator')
    expect(other.GetRole()).toBe('guest')
    await expect(other.call('TestService.Moderate', {})).rejects.toThrow(/forbidden/)
    expect(await client.call('TestService.Moderate', { Value: 'ok' })).toMatchObject({ Value: 'ok' })
    await client.call('TestService.Exit', {})
    expect(client.GetRole()).toBe('guest')
    await expect(client.call('TestService.Moderate', {})).rejects.toThrow(/forbidden/)
  } finally { client.close(); other.close() }
  expect(client.GetRole()).toBeUndefined()
})

it('ignores a late candidate after a migration offer is no longer active', async () => {
  const {webSocketChannel} = await import('../src/channel/seagull/internal/socket.js')
  type Signaler = import('../src/channel/seagull/internal/transport.js').Signaler
  let signaler: Signaler | undefined
  const options = {...config(), ...({transports:[webSocketChannel(fixture.url), {
    id:'custom', accept:async (signal:AbortSignal, value:Signaler) => {
      signaler = value
      return new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason), {once:true}))
    },
  }]} as object)}
  const capture = captureChannel(options)
  const client = new RpcClient({...options, channel:capture.channel})
  try {
    await client.connect()
    type Offer = {abort:AbortController; secret:Uint8Array}
    type TestRuntime = {active:unknown; offer?:Offer; control(raw:Record<string,unknown>, incoming:unknown):void}
    const runtime = capture.session as unknown as TestRuntime
    runtime.control({Kind:'prepare', ChannelID:'late-candidate', Epoch:1n, Profile:'custom', Secret:new Uint8Array(32)}, runtime.active)
    expect(signaler).toBeDefined()
    const offer = runtime.offer!
    delete runtime.offer
    await expect(signaler!.sendCandidate(new Uint8Array([1]))).resolves.toBeUndefined()
    offer.abort.abort(); offer.secret.fill(0)
    expect(client.connected).toBe(true)
  } finally {client.close()}
})
