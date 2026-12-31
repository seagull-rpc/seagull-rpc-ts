import { seagullClient } from './seagull-client.js'
import { expect, it, vi } from 'vitest'
import { RpcClient } from '../src/index.js'
import { SeagullChannel } from '../src/channel/seagull/index.js'
import { messagePack } from '../src/serialization.js'
import type { RpcChannel, RpcEnvelope } from '../src/index.js'
import type { ProtectedChannel, ProtectionDriver } from '../src/channel/seagull/index.js'
import type { FrameChannel } from '../src/channel/seagull/internal/transport.js'

const channel = (): FrameChannel => {
  const abort = new AbortController()
  return {signal:abort.signal, read:async () => {throw new Error('unexpected read')}, send:() => {}, close:() => abort.abort()}
}
const identity = (): ProtectedChannel => ({seal:async bytes=>bytes, open:async bytes=>bytes})
const config = (protection: ProtectionDriver) => ({credentials:new Uint8Array(), protection, ...({transports:[{id:'custom', bootstrap:async () => channel()}]} as object)})

it('rejects conflicts and reserved or malformed format and protection IDs', () => {
  const protection = {id:'custom', handshake:async () => identity()}
  expect(() => seagullClient({...config(protection), serverKeyID:'x'})).toThrow()
  expect(() => seagullClient({...config(protection), serverPublicKey:new Uint8Array(32)})).toThrow()
  expect(() => seagullClient(config({...protection,id:'seagull'}))).toThrow()
  expect(() => seagullClient(config({...protection,id:'INVALID'}))).toThrow()
  expect(() => seagullClient(config({...protection,id:undefined as unknown as string}))).toThrow()
  expect(() => seagullClient({...config(protection), compressor:{id:'off', create:()=>({compress:(x:Uint8Array)=>x, decompress:(x:Uint8Array)=>x})}})).toThrow()
  expect(() => seagullClient({...config(protection), compressor:{id:'zstd', create:()=>({compress:(x:Uint8Array)=>x, decompress:(x:Uint8Array)=>x})}})).toThrow()
  expect(() => seagullClient({...config(protection), serializer:{...messagePack}})).toThrow()
  expect(() => seagullClient({...config(protection), serializer:messagePack})).not.toThrow()
  expect(() => seagullClient({...config(protection), compressor:{id:'other', create:()=>({compress:(x:Uint8Array)=>x, decompress:(x:Uint8Array)=>x})}, compression:'off'})).toThrow()
})

it('does not request credentials or fall back if custom authentication fails', async () => {
  const credentials = vi.fn(() => new Uint8Array())
  const client = seagullClient({...config({id:'custom', handshake:async () => {throw new Error('denied')}}), credentials})
  try { await expect(client.connect()).rejects.toThrow('denied'); expect(credentials).not.toHaveBeenCalled() }
  finally {client.close()}
})

it('closes a protection result arriving after cancellation', async () => {
  let resolve!: (value: ProtectedChannel) => void
  const close = vi.fn()
  const controller = new AbortController()
  const client = seagullClient(config({id:'custom', handshake:() => new Promise(done => {resolve = done})}))
  try {
    const connecting = client.connect({signal:controller.signal})
    await vi.waitFor(() => expect(resolve).toBeDefined())
    controller.abort()
    await expect(connecting).rejects.toThrow()
    resolve({...identity(), close})
    await vi.waitFor(() => expect(close).toHaveBeenCalledTimes(1))
  } finally {client.close()}
})

it.each(['serializer', 'protection'])('rejects a ready response that omits the negotiated custom %s', async missing => {
  const { WireCodec } = await import('../src/wire.js')
  const bootstrap = await WireCodec.create(undefined, undefined, false)
  const sent: unknown[] = []
  let closed = 0
  const controller = new AbortController()
  const socket: FrameChannel = {
    signal:controller.signal,
    send: data => { if (data instanceof Uint8Array) sent.push(bootstrap.decode(data)) },
    read:async () => Uint8Array.from(bootstrap.encode({fn:'_seagull.control.ready', args:{Compression:'off', Role:'User', SessionID:'s', ChannelID:'c', ...(missing === 'serializer' ? {} : {Serializer:'json'}), ...(missing === 'protection' ? {} : {Protection:'custom'})}, error:null})),
    close:() => controller.abort(),
  }
  const serializer = {id:'json', encode: messagePack.encode, decode: messagePack.decode}
  const client = seagullClient({credentials:new Uint8Array(), compression:'off', serializer,
    protection:{id:'custom', handshake:async () => ({...identity(), close:() => {closed++}})}, ...({transports:[{id:'custom', bootstrap:async () => socket}]} as object)})
  try {
    await expect(client.connect()).rejects.toThrow('serializer or protection provider')
    expect(sent).toHaveLength(1)
    expect(closed).toBe(1)
    expect(client.session).toBeUndefined()
  } finally {client.close(); bootstrap.close()}
})

it('enforces custom protection output types, frame limits and overhead', async () => {
  const {protect} = await import('../src/channel/seagull/internal/protection.js')
  for (const driver of [
    {id:'large', handshake:async () => ({seal:async (data:Uint8Array) => new Uint8Array(data.length + 257), open:async (data:Uint8Array) => data})},
    {id:'wrong', handshake:async () => ({seal:async () => null as unknown as Uint8Array, open:async () => null as unknown as Uint8Array})},
  ]) {
    const socket = channel()
    const {frames} = await protect({protection:driver}, socket, new AbortController().signal, '')
    try {
      await expect(frames.seal(new Uint8Array(1))).rejects.toThrow()
      if (driver.id === 'wrong') await expect(frames.open(new Uint8Array(1))).rejects.toThrow()
      await expect(frames.open(new Uint8Array(64 * 1024 * 1024 + 258))).rejects.toThrow()
    } finally { frames.close?.(); socket.close() }
  }
})

it('closes a rejected migration protection when attached format differs', async () => {
  const {WireCodec} = await import('../src/wire.js')
  const codec = await WireCodec.create(undefined, undefined, false)
  const mainAbort = new AbortController(), candidateAbort = new AbortController()
  let closed = 0, mainRead = false, deliverPrepare: (() => void) | undefined
  const main: FrameChannel = {
    signal:mainAbort.signal, send:() => {}, close:() => mainAbort.abort(),
    read:() => {
      if (!mainRead) {mainRead = true; return Promise.resolve(Uint8Array.from(codec.encode({fn:'_seagull.control.ready', args:{Compression:'off', Protection:'custom', Role:'User', SessionID:'s', ChannelID:'main'}, error:null})))}
      return new Promise((resolve, reject) => {
        deliverPrepare = () => resolve(Uint8Array.from(codec.encode({fn:'_seagull.control.route', args:{Kind:'prepare', ChannelID:'new', Epoch:1n, Profile:'other', Secret:new Uint8Array(32)}, error:null})))
        mainAbort.signal.addEventListener('abort', () => reject(mainAbort.signal.reason), {once:true})
      })
    },
  }
  const candidate: FrameChannel = {
    signal:candidateAbort.signal, send:() => {}, close:() => candidateAbort.abort(),
    read:async () => Uint8Array.from(codec.encode({fn:'_seagull.control.attached', args:{Compression:'off', Protection:'custom', Serializer:'unexpected'}, error:null})),
  }
  const client = seagullClient({credentials:new Uint8Array(), compression:'off', protection:{id:'custom', handshake:async () => ({...identity(), close:() => {closed++}})},
    ...({transports:[{id:'main', bootstrap:async () => main, buffers:() => ({open:async () => {throw new Error('unused')}, control:() => undefined})}, {id:'other', accept:async () => candidate}]} as object)})
  try {
    await client.connect()
    await vi.waitFor(() => expect(deliverPrepare).toBeTypeOf('function'))
    deliverPrepare!()
    await vi.waitFor(() => expect(candidateAbort.signal.aborted).toBe(true))
    expect(closed).toBe(1)
    expect(client.session?.channelID).toBe('main')
  } finally {client.close(); codec.close()}
  expect(closed).toBe(2)
})

it.each([true, false])('negotiates dictionary control cancellation (supported=%s)', async supported => {
  const {WireCodec} = await import('../src/wire.js')
  const codec = await WireCodec.create(undefined, undefined, false)
  const abort = new AbortController(), writes: RpcEnvelope[] = []
  let first = true
  const frame: FrameChannel = {
    signal:abort.signal,
    send:value => { if (typeof value !== 'string') writes.push(codec.decode(value)) },
    read:() => {
      if (first) {first = false; return Promise.resolve(Uint8Array.from(codec.encode({fn:'_seagull.control.ready',args:{Compression:'off',Protection:'custom',Role:'User',SessionID:'s',ChannelID:'main',...(supported ? {CancelRPC:true} : {})},error:null})))}
      return new Promise((_, reject) => abort.signal.addEventListener('abort', () => reject(abort.signal.reason), {once:true}))
    },
    close:() => abort.abort(),
  }
  const standard = new SeagullChannel({compression:'off', protection:{id:'custom',handshake:async () => identity()},
    ...({transports:[{id:'main',bootstrap:async () => frame,buffers:() => ({open:async () => {throw new Error('unused')},control:() => undefined})}]} as object)})
  let session: unknown
  const driver: RpcChannel = {close:() => standard.close(),connect:async options => {session = await standard.connect(options); return session as Awaited<ReturnType<RpcChannel['connect']>>}}
  const client = new RpcClient({channel:driver})
  try {
    await client.connect()
    const controller = new AbortController()
    const internal = session as {call(method:string,args:unknown,options:{signal:AbortSignal;timeoutMs:number}):Promise<unknown>}
    const pending = internal.call('_seagull.control.dictionary.get', {Hash:'abc'}, {signal:controller.signal,timeoutMs:15000})
    await vi.waitFor(() => expect(writes.some(m => m.fn === '_seagull.control.dictionary.get')).toBe(true))
    const request = writes.find(m => m.fn === '_seagull.control.dictionary.get')!
    expect(request.budget_us).toBe(15_000_000n)
    controller.abort()
    await expect(pending).rejects.toThrow()
    const cancellations = () => writes.filter(m => m.fn === '_seagull.control.cancel' && (m.args as {ID:bigint}).ID === request.id)
    if (supported) await vi.waitFor(() => expect(cancellations()).toHaveLength(1))
    else {
      // A later call flushes any queued cancellation on the same carrier.
      const later = internal.call('_seagull.control.dictionary.use', {Hash:'abc'}, {signal:abort.signal, timeoutMs:15000}).catch(() => {})
      await vi.waitFor(() => expect(writes.some(m => m.fn === '_seagull.control.dictionary.use')).toBe(true))
      expect(cancellations()).toHaveLength(0)
      client.close()
      await later
    }
  } finally {client.close(); codec.close()}
})
