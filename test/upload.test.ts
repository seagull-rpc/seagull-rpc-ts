import { seagullClient } from './seagull-client.js'
import { callTelemetry } from './call-telemetry.js'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { mkdtemp, writeFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { RpcError, TimeoutError } from '../src/index.js'
import type { WebSocketFactory } from '../src/channel/seagull/index.js'
import { openFileSource } from '../src/node.js'
import { sha1 } from '@noble/hashes/legacy.js'
import { hex } from '../src/bytes.js'
import { startFixture } from './helpers.js'

let fixture: Awaited<ReturnType<typeof startFixture>>
beforeAll(async()=>{fixture=await startFixture()})
afterAll(async()=>{await fixture?.close()})
const config = () => ({url:fixture.url,serverPublicKey:fixture.pub,serverKeyID:'fixture',credentials:new TextEncoder().encode('fixture-token')})
const data = (size:number) => Uint8Array.from({length:size},(_,i)=>i*31%256)

function filteringSocket() {
  let drop = false
  const factory: WebSocketFactory = url => {
    const socket = new WebSocket(url)
    const wrappers = new Map<EventListenerOrEventListenerObject, EventListener>()
    return new Proxy(socket, {
      get(target, property) {
        if(property==='addEventListener') return (type:string, listener:EventListenerOrEventListenerObject)=>{
          const wrapped:EventListener = event => {
            if(type==='message' && drop) {drop=false;return}
            if(typeof listener==='function') listener(event);else listener.handleEvent(event)
          }
          wrappers.set(listener,wrapped);target.addEventListener(type,wrapped)
        }
        if(property==='removeEventListener') return (type:string, listener:EventListenerOrEventListenerObject)=>{
          target.removeEventListener(type,wrappers.get(listener)??listener);wrappers.delete(listener)
        }
        const value:unknown=Reflect.get(target,property,target)
        return typeof value==='function'?value.bind(target):value
      },
      set(target,property,value){return Reflect.set(target,property,value,target)},
    })
  }
  return {factory,dropNext(){drop=true}}
}

describe('uploads through the Go receiver',()=>{
  it('uploads multichunk binary, downloads through application RPC, deduplicates and handles empty Blob',async()=>{
    const c=seagullClient(config());await c.connect()
    const bytes=data(180000),progress:bigint[]=[]
    const uploaded=await c.upload(bytes,{destination:'test',onProgress:offset=>progress.push(offset)})
    expect(uploaded.Hash).toBe(hex(sha1(bytes)))
    expect(progress.at(-1)).toBe(BigInt(bytes.length))
    expect(progress.every((v,i)=>i===0||v>=progress[i-1]!)).toBe(true)
    expect((await c.call<{Data:Uint8Array}>('TestService.Download',{Hash:uploaded.Hash})).Data).toEqual(bytes)
    const before=await c.call<{Begins:number}>('TestService.Stats')
    expect(await c.upload(new Blob([bytes]),{destination:'test'})).toEqual(uploaded)
    const after=await c.call<{Begins:number}>('TestService.Stats')
    expect(after.Begins).toBe(before.Begins)
    expect((await c.upload(new Uint8Array(),{destination:'empty'})).Hash).toBe(hex(sha1(new Uint8Array())))
    c.close()
  })
  it('recovers lost Begin, Chunk, Resume and Finish ACK only within the same live session',async()=>{
    for(const stage of ['Begin','Chunk','Resume','Finish']) {
      const socket=filteringSocket();let dropped=false
      const c=seagullClient({...config(),webSocketFactory:socket.factory,telemetry:callTelemetry(event=>{
        if(dropped)return
        if(stage==='Begin'&&event.method==='_seagull.control.file.exists'&&event.outcome==='success'){dropped=true;socket.dropNext()}
        if(stage==='Resume'&&event.method==='_seagull.control.file.chunk'&&event.outcome==='error'){dropped=true;socket.dropNext()}
      })});await c.connect()
      const bytes=data(150000);bytes[0]=stage.length;bytes[1]=stage.charCodeAt(0)
      let initiated=false
      const result=await c.upload(bytes,{destination:'recovery',timeoutMs:40,retries:3,onProgress:offset=>{
        if(stage==='Chunk'||stage==='Resume') {
          if(offset>0n&&!initiated){initiated=true;socket.dropNext()}
        }
        if(stage==='Finish'&&offset===BigInt(bytes.length)&&!dropped){dropped=true;socket.dropNext()}
      }})
      expect(result.Hash).toBe(hex(sha1(bytes)));expect(c.connected).toBe(true);c.close()
    }
  })
  it('cancels with fenced Abort, releases quota and never hides application failure',async()=>{
    const c=seagullClient(config());await c.connect()
    const abort=new AbortController(),bytes=data(220000);bytes[0]=77
    const before=await c.call<{Aborts:number}>('TestService.Stats')
    await expect(c.upload(bytes,{destination:'test',signal:abort.signal,onProgress:offset=>{if(offset>0n)abort.abort()}})).rejects.toThrow()
    const after=await c.call<{Aborts:number}>('TestService.Stats')
    expect(after.Aborts).toBeGreaterThan(before.Aborts)
    bytes[0]=78;await c.upload(bytes,{destination:'test'})
    await expect(c.upload(bytes,{destination:'denied'})).rejects.toBeInstanceOf(RpcError)
    c.close()
  })
  it('reads a Node file positionally without Buffer range corruption',async()=>{
    const dir=await mkdtemp(join(tmpdir(),'seagull-source-')),path=join(dir,'sample.bin'),bytes=data(70000)
    await writeFile(path,bytes)
    const source=await openFileSource(path),c=seagullClient(config())
    try {
      await c.connect();expect(source.size).toBe(70000n)
      expect(await source.read(123n,7)).toEqual(bytes.subarray(123,130))
      expect((await c.upload(source,{destination:'node'})).Hash).toBe(hex(sha1(bytes)))
    } finally { c.close();await source.close();await rm(dir,{recursive:true,force:true}) }
    await expect(source.read(0n,1)).rejects.toThrow()
  })
  it('does not retry application errors and obeys a zero recovery budget',async()=>{
    const socket=filteringSocket()
    const c=seagullClient({...config(),webSocketFactory:socket.factory,telemetry:callTelemetry(event=>{
      if(event.method==='_seagull.control.file.exists'&&event.outcome==='success')socket.dropNext()
    })});await c.connect()
    const bytes=data(12345);bytes[0]=22
    await expect(c.upload(bytes,{destination:'limit',timeoutMs:30,retries:0})).rejects.toBeInstanceOf(TimeoutError)
    c.close()
  })
  it('retries transient Abort even when Begin reports an already aborted transfer',async()=>{
    const c=seagullClient(config());await c.connect()
    const before=await c.call<{Aborts:number}>('TestService.Stats')
    const controller=new AbortController(),bytes=data(190000);bytes[0]=99
    await expect(c.upload(bytes,{destination:'abort-once',signal:controller.signal,onProgress:offset=>{if(offset>0n)controller.abort()}})).rejects.toThrow()
    const after=await c.call<{Aborts:number}>('TestService.Stats')
    expect(after.Aborts).toBe(before.Aborts+1);c.close()
  })
  it('cancels stalled source reads during hashing and during byte transfer',async()=>{
    for(const stage of [1,2]) {
      const c=seagullClient(config());await c.connect()
      const controller=new AbortController(),bytes=data(70001);bytes[0]=stage+200
      let reads=0,started!:()=>void
      const entered=new Promise<void>(resolve=>{started=resolve})
      const source={size:BigInt(bytes.length),read:async(offset:bigint,length:number)=>{
        if(++reads===stage){started();return new Promise<Uint8Array>(()=>{})}
        return bytes.slice(Number(offset),Number(offset)+length)
      }}
      const operation=c.upload(source,{destination:'stalled',signal:controller.signal})
      await entered;controller.abort()
      const settled=await Promise.race([operation.then(()=>false,()=>true),new Promise<boolean>(resolve=>setTimeout(()=>resolve(false),150))])
      expect(settled).toBe(true);c.close()
    }
  })
})

it('keeps concurrent duplex, upload and RPC on one session with reusable WS lanes',async()=>{
  let connections=0
  const events: string[] = []
  const client=seagullClient({...config(),telemetry:callTelemetry(e=>events.push(e.method)),webSocketFactory:url=>{connections++;return new WebSocket(url)}})
  try {
    await client.connect()
    const id=client.session?.sessionID
    const io=await client.openStream<{Size:bigint}>('TestService.Duplex')
    const bytes=data(150200)
    await io.write(bytes)
    const file=await client.upload(data(132001),{destination:'buffers'})
    expect(file.Hash).toBeTruthy()
    const count=await client.openStream<{Size:bigint}>('TestService.Stream')
    await count.write(bytes)
    expect(Number((await count.result()).Size)).toBe(bytes.length)
    expect(connections).toBe(3)
    expect((await client.call<{Value:string}>('TestService.Echo',{Value:'still alive'})).Value).toBe('still alive')
    client.registerStream('Client.Count', async (_, input) => {
      let size = 0
      for (;;) {
        const block = await input.read()
        if (!block) return { Size: size }
        size += block.length
      }
    })
    const reverse = await client.call<{ Size: number | bigint }>('TestService.Reverse')
    expect(Number(reverse.Size)).toBe(7)
    await io.closeWrite()
    const back=new Uint8Array(bytes.length)
    for(let offset=0;;){
      const part=await io.read()
      if(!part) break
      back.set(part,offset);offset+=part.length
    }
    expect(Number((await io.result()).Size)).toBe(bytes.length)
    expect(Buffer.compare(bytes,back)).toBe(0)
    expect(client.session?.sessionID).toBe(id)
    await expect(client.openStream('TestService.Echo')).rejects.toThrow()
    await expect(client.call('_seagull.control.driver.ws.reserve')).rejects.toThrow()
    expect(events.some(name => name.startsWith('_seagull.control.driver.'))).toBe(false)
  }finally{client.close()}
})

it('losing a secondary WS stops only its stream', async () => {
  const sockets: WebSocket[] = []
  const client = seagullClient({ ...config(), webSocketFactory: url => {
    const socket = new WebSocket(url)
    sockets.push(socket)
    return socket
  } })
  try {
    await client.connect()
    const session = client.session?.sessionID
    const stream = await client.openStream('TestService.Duplex')
    const pending = stream.read()
    sockets[1]!.close()
    await expect(pending).rejects.toThrow()
    const next = await client.openStream<{Size: number}>('TestService.Stream')
    await next.write(new Uint8Array([1]))
    expect(Number((await next.result()).Size)).toBe(1)
    expect(sockets).toHaveLength(3)
    expect(client.session?.sessionID).toBe(session)
    expect(client.connected).toBe(true)
  } finally { client.close() }
})

it('routes WS-only peers through two server connections, never a direct WebSocket',async()=>{
  const urls: string[]=[]
  function connectWS(){
    return seagullClient({...config(),...({peerDrivers:[]} as object),webSocketFactory:url=>{urls.push(url);return new WebSocket(url)}})
  }
  const a=connectWS(),b=connectWS()
  b.registerPeerStream('Peer.Echo',async(from,_,io)=>{
    let count=0
    for(;;){
      const chunk=await io.read()
      if(!chunk)break
      count+=chunk.length
    }
    return {from,count}
  })
  try{
    await Promise.all([a.connect(),b.connect()])
    const s=await a.openPeerStream<{from:string;count:number}>(b.session!.sessionID,'Peer.Echo')
    expect(s.route).toBe('relay')
    await s.write(data(131073))
    expect(await s.result()).toEqual({from:a.session!.sessionID,count:131073})
    expect(urls).toEqual(Array(4).fill(fixture.url))
  }finally{a.close();b.close()}
})
