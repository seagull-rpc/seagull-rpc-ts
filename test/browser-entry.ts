import { seagullClient } from './seagull-client.js'
import { callTelemetry } from './call-telemetry.js'
import { ConnectionError, ServerKeyError, RpcError, TimeoutError } from '../src/index.js'
import type { RpcClient } from '../src/index.js'
import type { WebSocketFactory } from '../src/channel/seagull/index.js'
import type { FixtureClientOptions } from './seagull-client.js'
import { sha1 } from '@noble/hashes/legacy.js'
import { hex } from '../src/bytes.js'

interface Config { url: string; pub: string; pqPublic?: string; compression?: FixtureClientOptions["compression"] }
interface Stats { Begins: number; Aborts: number; Files: number; Calls: number }
function assert(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message)
}
async function rejected(operation: Promise<unknown>): Promise<unknown> {
  try { await operation } catch (error) { return error }
  throw new Error('Expected the operation to fail')
}
const sleep = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms))
const data = (size: number, seed: number) => Uint8Array.from({ length: size }, (_, i) => (i * 31 + seed) % 256)
const stats = (client: RpcClient) => client.call<Stats>('TestService.Stats')
async function unchangedBytes(client: RpcClient, hash: string, expected: Uint8Array) {
  const reply = await client.call<{ Data: Uint8Array }>('TestService.Download', { Hash: hash })
  assert(reply.Data !== null, 'Download returned a nil byte slice as MessagePack null')
  assert(reply.Data instanceof Uint8Array && reply.Data.length === expected.length, 'Invalid download type or size')
  assert(reply.Data.every((value, index) => value === expected[index]), 'The file contents changed')
}

// Fault injection changes only delivery of a real WebSocket frame. Protection, RPC, and the server use production code.
function faultSocket() {
  let next: 'drop' | 'corrupt' | undefined
  let affected = 0
  let primary: WebSocket | undefined
  const factory: WebSocketFactory = url => {
    const socket = new WebSocket(url)
    // A transfer may open extra sockets. Session loss must close the control connection.
    if (!primary || primary.readyState >= WebSocket.CLOSING) primary = socket
    const wrappers = new Map<EventListenerOrEventListenerObject, EventListener>()
    return new Proxy(socket, {
      get(target, property) {
        if (property === 'addEventListener') return (type: string, listener: EventListenerOrEventListenerObject) => {
          const wrapped: EventListener = event => {
            if (type === 'message' && next) {
              const fault = next; next = undefined; affected++
              if (fault === 'drop') return
              const bytes = new Uint8Array((event as MessageEvent<ArrayBuffer>).data).slice()
              bytes[bytes.length - 1] = bytes[bytes.length - 1]! ^ 1
              event = new MessageEvent('message', { data: bytes.buffer })
            }
            if (typeof listener === 'function') listener(event); else listener.handleEvent(event)
          }
          wrappers.set(listener, wrapped); target.addEventListener(type, wrapped)
        }
        if (property === 'removeEventListener') return (type: string, listener: EventListenerOrEventListenerObject) => {
          target.removeEventListener(type, wrappers.get(listener) ?? listener); wrappers.delete(listener)
        }
        const value: unknown = Reflect.get(target, property, target)
        return typeof value === 'function' ? value.bind(target) : value
      },
      set(target, property, value) { return Reflect.set(target, property, value, target) },
    })
  }
  return { factory, dropNext() { next = 'drop' }, corruptNext() { next = 'corrupt' }, disconnect() { primary?.close() }, get affected() { return affected } }
}

// Fault injection drops frames in both directions while keeping the real SCTP connection open.
async function networkRecovery(options: FixtureClientOptions, mode: string) {
  const blackhole = mode === 'webrtc silent blackhole'
  const fallback = mode === 'webrtc fallback'
  const missingFallback = mode === 'webrtc missing fallback'
  const OriginalPeer = RTCPeerConnection
  const peers: RTCPeerConnection[] = []
  let channel!: RTCDataChannel
  let drop = false, dropOutgoing = false
  let disconnected = 0, probes = 0
  let socket!: WebSocket
  let release: (() => void) | undefined
  globalThis.RTCPeerConnection = class extends OriginalPeer {
    constructor(config?: RTCConfiguration) {
      super(config); peers.push(this)
      this.addEventListener('datachannel', event => {
        channel = event.channel
        const send = channel.send.bind(channel)
        channel.send = ((data: ArrayBuffer) => {if (!dropOutgoing) send(data)}) as typeof channel.send
        channel.addEventListener('message', event => {
          if (drop) {
            // The first request reaches Go. Drop the reply after the write completes,
            // then drop outgoing traffic too, while keeping ICE and SCTP open.
            if (blackhole) dropOutgoing = true
            event.stopImmediatePropagation()
          }
        }, true)
      })
    }
  }
  const client = seagullClient({...options,
    webSocketFactory: url => {
      socket = new WebSocket(url)
      socket.addEventListener('message', event => {if (missingFallback && drop) event.stopImmediatePropagation()}, true)
      return socket
    },
    onSession: event => {
      if (event.state === 'disconnected') disconnected++
      if ((fallback || missingFallback) && event.session?.activeTransport === 'webrtc' && !release) release = client.holdTransport()
    },
    telemetry:callTelemetry(event=>{if (event.method === '_seagull.control.speedtest.download' && event.outcome === 'success') probes++}),
  })
  try {
    await client.connect()
    for (let i = 0; i < 100 && client.session?.activeTransport !== 'webrtc'; i++) await sleep(100)
    assert(client.session?.activeTransport === 'webrtc', 'WebRTC never became active')
    const old = client.session!
    const peer = peers[0]!
    // A slow application RPC or application timeout does not establish carrier loss.
    if (blackhole) {
      const slow = client.call<{Value:string}>('TestService.Delay', {Milliseconds:6200,Value:'живий'}, {timeoutMs:8000})
      assert(await rejected(client.call('TestService.Delay', {Milliseconds:80}, {timeoutMs:10})) instanceof TimeoutError, 'Expected an application timeout')
      assert((await slow).Value === 'живий' && client.connected, 'The health probe interrupted a live RPC')
    }
    if (fallback || missingFallback) assert(socket.readyState === WebSocket.OPEN, 'No open WebSocket for fallback')
    else {
      for (let i = 0; i < 100 && socket.readyState !== WebSocket.CLOSED; i++) await sleep(50)
      assert(socket.readyState === WebSocket.CLOSED, 'The bootstrap WebSocket did not drain')
    }
    const before = await stats(client)
    const controller = new AbortController()
    const cancelled = rejected(client.call('TestService.Delay', {Milliseconds:1000}, {signal:controller.signal}))
    controller.abort(new Error('Canceled'))
    assert((await cancelled) instanceof Error, 'Cancellation did not complete')
    const started = performance.now()
    const signal = client.signal!
    drop = blackhole || missingFallback
    dropOutgoing = missingFallback
    const pending = rejected(client.call('TestService.SideEffect', {}, {timeoutMs:30000}))
    const callback = rejected(client.call('TestService.Callback', {}, {timeoutMs:30000}))
    const batch = rejected(client.callBatch([{method:'TestService.Echo',args:{Value:'batch'}}]))
    const speed = client.speedTest().catch((error: unknown) => error)
    const upload = client.upload(new File([data(100000, 91)], 'lost.bin'), {destination:'recovery',retries:0}).catch((error: unknown) => error)
    if (!blackhole) {
      Object.defineProperty(peer, 'connectionState', {configurable:true,value:'failed'})
      peer.dispatchEvent(new Event('connectionstatechange'))
    }
    for (let i = 0; i < 180 && !signal.aborted && !(fallback && String(client.session?.activeTransport) === 'ws'); i++) await sleep(100)
    if (fallback) {
      assert(client.connected && String(client.session?.activeTransport) === 'ws', 'Server fallback did not restore WebSocket')
      assert(client.session?.sessionID === old.sessionID && disconnected === 0, 'Fallback replaced the logical session')
    } else assert(!client.connected, 'Dead WebRTC left the client connected after the recovery deadline')
    assert(performance.now() - started < (blackhole ? 17000 : missingFallback ? 6500 : 1500), 'The pending operation waited for its application timeout')
    for (const operation of [pending, callback, batch]) {
      const failure = await operation
      assert(failure instanceof ConnectionError, 'Carrier loss must end operations with ConnectionError: ' + String(failure) + ' (' + (failure instanceof Error ? failure.name : typeof failure) + ')')
    }
    for (const [label, operation] of [['speed', speed], ['upload', upload]] as const) {
      const result = await operation
      assert(fallback ? !(result instanceof Error) || result instanceof ConnectionError : result instanceof ConnectionError, label + ' did not complete correctly: ' + String(result) + ' (' + (result instanceof Error ? result.name : typeof result) + ')')
    }
    if (fallback) {
      assert((await client.call<{Value:string}>('TestService.Echo', {Value:'fallback'})).Value === 'fallback', 'RPC over the fallback WebSocket failed')
      return
    }
    assert(signal.aborted && disconnected === 1, 'The old session did not end exactly once')
    assert(channel.readyState !== 'open', 'SCTP did not close')
    const stale = peer
    drop = false; dropOutgoing = false
    await client.reconnect()
    assert(client.session!.sessionID !== old.sessionID && client.session!.channelID !== old.channelID, 'Reconnect reused session or channel IDs')
    const after = await stats(client)
    assert(blackhole ? after.Calls === before.Calls + 1 : after.Calls >= before.Calls && after.Calls <= before.Calls + 1, 'The mutating RPC was replayed after its response was lost')
    stale.dispatchEvent(new Event('connectionstatechange'))
    assert((await client.call<{Value:string}>('TestService.Echo', {Value:'відновлено'})).Value === 'відновлено', 'RPC did not resume in the fresh session')
    assert(client.connected && disconnected === 1, 'An event from the old ICE connection affected the new session')
    if (blackhole) assert(probes > 0, 'Live WebRTC did not receive health replies')
  } finally {client.close(); release?.(); globalThis.RTCPeerConnection = OriginalPeer}
}

export async function scenario(config: Config, dictionary: number[], matched: boolean, name: string) {
  assert(isSecureContext && typeof File === 'function', 'A real browser with a secure context and File support is required')
  const dictionaryCache = new Map<string, Uint8Array>()
  const options: FixtureClientOptions = {
    ...(config.compression ? { compression: config.compression } : {}),
    url: config.url, serverPublicKey: config.pub, ...(config.pqPublic ? {serverMLDSAPublicKey: config.pqPublic} : {}), serverKeyID: 'fixture',
    credentials: new TextEncoder().encode('fixture-token'),
    dictionaryStore: {
      load: async hash => dictionaryCache.get(hash) ?? (name === 'wire' ? new Uint8Array(dictionary) : undefined),
      save: async (hash, bytes) => { dictionaryCache.set(hash, Uint8Array.from(bytes)) },
    },
    ...(name === 'webrtc blocked STUN' ? {iceServers:[{urls:'stun:127.0.0.1:9'}]} : {}),
  }
  if (['webrtc terminal failure', 'webrtc silent blackhole', 'webrtc fallback', 'webrtc missing fallback'].includes(name)) {
    await networkRecovery(options, name); return
  }
  if (name === 'identity') {
    for (const overrides of [{ credentials: new Uint8Array([0]) }, { serverKeyID: 'wrong' }, { serverPublicKey: btoa('\0'.repeat(32)) }]) {
      const client = seagullClient({ ...options, ...overrides })
      try {
        const error = await rejected(client.connect())
        assert(!client.connected, 'Invalid identity or credentials were accepted')
        if ('credentials' in overrides) assert(!(error instanceof ServerKeyError), 'A credentials failure was reported as a server key failure')
        else assert(error instanceof ServerKeyError, 'Handshake did not return a server key error')
      }
      finally { client.close() }
    }
    return
  }
  if (name === 'origin') {
    const client = seagullClient(options)
    try {
      await client.connect()
      const reply = await client.call<{ Value: string }>('TestService.Echo', { Value: 'cross-origin' })
      assert(reply.Value === 'cross-origin', 'RPC over a cross-origin WebSocket failed')
    }
    finally { client.close() }
    return
  }
  if (name === 'trace cycle') {
    const traceparent = '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01'
    const traceID = traceparent.slice(3, 35)
    let callbackTrace = ''
    const client = seagullClient(options)
    client.register('Client.Trace', async (_args, context) => {
      assert(context.trace?.tracestate === 'vendor=value', 'The callback lost tracestate')
      callbackTrace = context.trace.traceparent.slice(3, 35)
      return client.call('TestService.TraceInspect', {}, {trace:context.trace})
    })
    client.registerStream('Client.TraceStream', async (_args, io, _signal, context) => {
      assert(await io.read() === null, 'The stream must reach EOF')
      return {Value:context.trace?.traceparent.slice(3, 35)}
    })
    try {
      await client.connect()
      const reply = await client.call<{Initial:string; Nested:string}>('TestService.TraceCycle', {}, {trace:{traceparent, tracestate:'vendor=value'}})
      assert(reply.Initial === traceID && callbackTrace === traceID && reply.Nested === traceID, 'The RPC → callback → RPC sequence lost the trace ID')
      const stream = await client.openStream<{Value:string}>('TestService.TraceStream', {}, {trace:{traceparent}})
      assert((await stream.result()).Value === traceID, 'The TypeScript-to-Go stream lost the trace ID')
      const reverse = await client.call<{Value:string}>('TestService.TraceStreamCallback', {}, {trace:{traceparent}})
      assert(reverse.Value === traceID, 'The Go-to-TypeScript stream lost the trace ID')
    } finally {client.close()}
    return
  }
  if (name === 'session reset') {
    const client = seagullClient(options)
    try {
      await client.connect()
      await client.call('TestService.Enter')
      assert(client.GetRole() === 'moderator', 'The role was not established before reset')
      const old = client.session!.sessionID
      await client.call('TestService.Reset')
      assert(client.connected && client.session!.sessionID !== old && client.GetRole() === 'guest', 'Reset did not open a new guest session')
      const value = await client.call<{Value:string}>('TestService.Echo', {Value:'fresh'})
      assert(value.Value === 'fresh', 'The new session could not execute RPC')
    } finally {client.close()}
    return
  }
  const fault = faultSocket()
  const errors: string[] = []
  let beginDrop = false, resumeDrop = false
  const client = seagullClient({ ...options, webSocketFactory: fault.factory, telemetry:callTelemetry(event=>{
    if (event.outcome === 'error') errors.push(event.method)
    if (name === 'lost Begin' && event.method === '_seagull.control.file.exists' && event.outcome === 'success' && !beginDrop) {
      beginDrop = true; fault.dropNext()
    }
    if (name === 'lost Resume' && event.method === '_seagull.control.file.chunk' && event.outcome === 'error' && !resumeDrop) {
      resumeDrop = true; fault.dropNext()
    }
    if (name === 'zero retries' && event.method === '_seagull.control.file.exists' && event.outcome === 'success') fault.dropNext()
  }) })
  try {
    await client.connect()
    if (matched) {
      for (let attempt = 0; attempt < 100 && !client.channelStatistics().dictionaryHash; attempt++) await sleep(10)
    }
    assert(Boolean(client.channelStatistics().dictionaryHash) === matched, 'Unexpected dictionary negotiation result')
    if (matched && name !== 'wire') {
      const stored = dictionaryCache.values().next().value
      assert(stored?.length === dictionary.length && stored.every((value, i) => value === dictionary[i]), 'The Go server did not deliver the dictionary to the browser cache')
    }
    if(name==='peer streams'||name==='WS peers'){
     const peerTrace='00-0123456789abcdef0123456789abcdef-0123456789abcdef-01'
     const registerPeer=(c:RpcClient)=>c.registerPeerStream('Peer.Echo',async(from,_,io,_signal,context)=>{
      for(;;){const block=await io.read();if(!block)break;await io.write(block)}
      return {Source:from,Trace:context.trace?.traceparent.slice(3, 35)}
     })
     registerPeer(client)
     const other=registerPeer(seagullClient(options))
     const blocked=seagullClient({...options,...({peerDrivers:[{id:'webrtc',dial:async()=>{throw new Error('blocked')},accept:async()=>{throw new Error('blocked')}}]} as object)})
     try{
      await Promise.all([other.connect(),blocked.connect()])
      async function echo(c:RpcClient,id:string,route:string){
       const s=await c.openPeerStream<{Source:string;Trace:string}>(id,'Peer.Echo',{}, {trace:{traceparent:peerTrace}})
       assert(s.route===route,'expected '+route+' route, got '+s.route)
       const payload=data(101237,21)
       await s.write(payload);await s.closeWrite()
       const reply=new Uint8Array(payload.length)
       let pos=0
       for(;;){const part=await s.read();if(!part)break;reply.set(part,pos);pos+=part.length}
       assert(pos===payload.length&&reply.every((x,i)=>x===payload[i]),'peer data changed')
       const result=await s.result()
       assert(result.Source===c.session!.sessionID,'sender mismatch')
       assert(result.Trace===peerTrace.slice(3, 35),'The peer stream lost the trace ID')
      }
      const expected=name==='peer streams'?'webrtc':'relay'
      if(expected==='webrtc'){
        for(const c of [client,other,blocked]){
          for(let i=0;i<100&&c.session!.activeTransport!=='webrtc';i++)await sleep(50)
          assert(c.session!.activeTransport==='webrtc','no active WebRTC')
        }
      }
      await echo(client,other.session!.sessionID,expected)
      await echo(blocked,other.session!.sessionID,'relay')
      const go=await client.call<{ID:string}>('TestService.Peer',{Send:false})
      await echo(client,go.ID,expected)
      const back=await client.call<{Source:string;Route:string}>('TestService.Peer',{Send:true})
      assert(back.Source===go.ID&&back.Route===expected,'Go to browser path failed')
      await rejected(client.openPeerStream(other.session!.sessionID,'Client.Count'))
     }finally{other.close();blocked.close()}
    } else if (name === 'webrtc upgrade' || name === 'webrtc blocked STUN') {
      for (let attempt = 0; attempt < 100 && client.session?.activeTransport !== 'webrtc'; attempt++) await sleep(100)
      assert(client.session?.activeTransport === 'webrtc', 'Go server did not initiate WebRTC migration')
      if (matched) {
        for (let attempt = 0; attempt < 100 && !client.channelStatistics().dictionaryHash; attempt++) await sleep(10)
        assert(Boolean(client.channelStatistics().dictionaryHash), 'The new WebRTC channel did not activate the dictionary')
      }
      if (config.compression) assert(client.channelStatistics().compression === config.compression, 'Compression mode changed after migration')
      const blobs: number[] = []
      client.register('Client.Blob', async args => {
        const { Index, Payload } = args as { Index: number; Payload: Uint8Array }
        assert(Payload instanceof Uint8Array && Payload.length === 4096 && Payload.every(x => x === 65), 'The WebRTC payload changed')
        blobs.push(Number(Index))
      })
      await client.call('TestService.BroadcastBlob', { Payload: new Uint8Array(4096).fill(65) })
      for (let attempt = 0; attempt < 200 && blobs.length < 9; attempt++) await sleep(10)
      assert(blobs.length === 9 && blobs.every((id, i) => id === i), 'WebRTC binary event order changed')
      const echo = await client.call<{Value:string}>('TestService.Echo', {Value: 'rtc-upgrade'})
      assert(echo.Value === 'rtc-upgrade', 'RPC on WebRTC failed')
      const events: number[] = []
      const sessionID = client.session.sessionID
      client.register('Client.Event', async value => {
        // A concurrent batch would complete odd events before even events.
        if (Number(value) % 2 === 0) await sleep(5)
        events.push(Number(value))
      })
      await client.call('TestService.BroadcastEvents', {})
      for (let attempt = 0; attempt < 200 && events.length < 12; attempt++) await sleep(10)
      assert(events.length === 12 && events.every((id, index) => id === index), 'WebRTC broadcast lost or reordered events')
      assert(client.session?.sessionID === sessionID && client.session.activeTransport === 'webrtc', 'WebRTC session changed during broadcast')
      client.registerStream('Client.Count', async (_, input) => {
        let size = 0
        for (;;) {
          const block = await input.read()
          if (!block) return { Size: size }
          size += block.length
        }
      })
      const reverse = await client.call<{ Size: number | bigint }>('TestService.Reverse')
      assert(Number(reverse.Size) === 7, 'Reverse RTC stream failed')
      const stream=await client.openStream<{Size:number|bigint}>('TestService.Duplex')
      const bytes = data(150000, 43)
      await stream.write(bytes)
      await stream.closeWrite()
      const copy=new Uint8Array(bytes.length)
      for(let offset=0;;) {
        const part=await stream.read()
        if(!part) break
        copy.set(part,offset);offset+=part.length
      }
      assert(Number((await stream.result()).Size)===bytes.length && copy.every((v,i)=>v===bytes[i]), 'RTC stream data changed')
      const file = await client.upload(new File([bytes], 'rtc.bin'), {destination:'browser-rtc'})
      await unchangedBytes(client, file.Hash, bytes)
    } else if (name === 'wire') {
      const args = { Value: 'browser'.repeat(20000), Big: 18446744073709551615n, Signed: -9223372036854775808n, Binary: new Uint8Array([0, 128, 255]), Price: '12345678901234567890.0001' }
      const reply = await client.call<typeof args>('TestService.Echo', args)
      assert(reply.Value === args.Value && reply.Big === args.Big && reply.Signed === args.Signed && reply.Price === args.Price && reply.Binary.every((v, i) => v === args.Binary[i]), 'The RPC wire format altered the DTO')
      for (const Big of [18446744073709551616n, 9007199254740992]) await rejected(client.call('TestService.Echo', { Big }))
    } else if (name === 'multiplex and callbacks') {
      client.register('Client.Echo', async args => {
        const nested = await client.call<{ Value: string }>('TestService.Echo', { Value: 'nested' })
        assert(nested.Value === 'nested', 'The nested RPC did not complete'); return args
      })
      await Promise.all(Array.from({ length: 32 }, async (_, i) => {
        const reply = await client.call<{ Value: string }>(i % 2 ? 'TestService.Callback' : 'TestService.Delay', { Value: String(i), Milliseconds: (31 - i) % 5 * 5 })
        assert(reply.Value === String(i), 'Correlated replies were mismatched')
      }))
      client.unregister('Client.Echo')
      assert(await rejected(client.call('TestService.Callback', {})) instanceof RpcError, 'The callback allowlist was not enforced')
    } else if (name === 'notifications and errors') {
      await client.notify('TestService.Echo', { Value: 'notification' })
      await client.notify('TestService.Fail', {})
      await client.notify('Unknown.Method', {})
      const error = await rejected(client.call('TestService.Fail', {}))
      assert(error instanceof RpcError && error.message.includes('Application error'), 'The application error was lost')
      assert(await rejected(client.call('Unknown.Method', {})) instanceof RpcError, 'The unknown method was accepted')
      await client.call('TestService.Delay', { Milliseconds: 100 })
      assert(client.connected, 'A notification or error disrupted the session')
    } else if (name === 'timeouts and cancellation') {
      assert(await rejected(client.call('TestService.Delay', { Milliseconds: 150 }, { timeoutMs: 20 })) instanceof TimeoutError, 'The timeout did not take effect')
      const abort = new AbortController(), reason = new Error('Browser RPC canceled')
      const pending = rejected(client.call('TestService.Delay', { Milliseconds: 150 }, { signal: abort.signal }))
      abort.abort(reason); assert(await pending === reason, 'The cancellation reason was lost')
      await client.call('TestService.Delay', { Milliseconds: 200, Value: 'barrier' })
      const next = await client.call<{ Value: string }>('TestService.Echo', { Value: 'after late replies' })
      assert(next.Value === 'after late replies' && client.connected, 'Late replies interfered with the next RPC')
    } else if (name === 'File and dedup') {
      const bytes = data(2 * 1024 * 1024 + 123, 11), progress: bigint[] = []
      const before = await stats(client)
      const result = await client.upload(new File([bytes], 'browser.bin'), { destination: 'browser', onProgress: (offset, total) => {
        assert(total === BigInt(bytes.length) && offset <= total, 'Invalid progress update'); progress.push(offset)
      } })
      assert(result.Hash === hex(sha1(bytes)), 'Invalid content ID')
      assert(progress[0] === 0n && progress.at(-1) === BigInt(bytes.length) && progress.every((v, i) => i === 0 || v >= progress[i - 1]!), 'Progress did not match the confirmed offsets')
      await unchangedBytes(client, result.Hash, bytes)
      const uploaded = await stats(client)
      assert(uploaded.Begins === before.Begins + 1 && uploaded.Files === before.Files + 1, 'The file was not published exactly once')
      const duplicate = await client.upload(new Blob([bytes]), { destination: 'browser' })
      const after = await stats(client)
      assert(duplicate.Hash === result.Hash && after.Begins === uploaded.Begins && after.Files === uploaded.Files, 'The upload retransmitted an existing file')
    } else if (name === 'empty File') {
      const file = await client.upload(new File([], 'empty.bin'), { destination: 'browser-empty' })
      assert(file.Hash === 'da39a3ee5e6b4b0d3255bfef95601890afd80709', 'Invalid content ID for an empty file')
      await unchangedBytes(client, file.Hash, new Uint8Array())
    } else if (name.startsWith('lost ')) {
      const stage = name.slice(5), bytes = data(260000, stage.charCodeAt(0) + stage.length)
      let initiated = false
      const before = await stats(client)
      const result = await client.upload(new File([bytes], stage + '.bin'), { destination: 'browser-recovery', timeoutMs: 150, retries: 3, onProgress: offset => {
        if (!initiated && ((stage === 'Chunk' || stage === 'Resume') && offset > 0n || stage === 'Finish' && offset === BigInt(bytes.length))) {
          initiated = true; fault.dropNext()
        }
      } })
      const expectedErrors = stage === 'Resume' ? ['_seagull.control.file.chunk', '_seagull.control.file.resume'] : ['_seagull.control.file.' + stage.toLowerCase()]
      assert(fault.affected === expectedErrors.length && expectedErrors.every(method => errors.includes(method)), 'The expected acknowledgment loss did not occur')
      assert(result.Hash === hex(sha1(bytes)), 'Recovery changed the content ID')
      await unchangedBytes(client, result.Hash, bytes)
      const after = await stats(client)
      assert(after.Begins === before.Begins + 1 && after.Files === before.Files + 1 && client.connected, 'Recovery opened or published the transfer twice')
    } else if (name === 'cancel upload' || name === 'transient Abort') {
      const bytes = data(320000, name === 'cancel upload' ? 21 : 22), abort = new AbortController()
      const before = await stats(client)
      await rejected(client.upload(new File([bytes], 'cancel.bin'), { destination: name === 'transient Abort' ? 'abort-once' : 'browser-cancel', signal: abort.signal, onProgress: offset => { if (offset > 0n) abort.abort() } }))
      const after = await stats(client)
      assert(after.Aborts === before.Aborts + 1 && after.Files === before.Files, 'Abort did not release the incomplete file')
      assert(await rejected(client.call('TestService.Download', { Hash: hex(sha1(bytes)) })) instanceof RpcError, 'The canceled file was published')
      const result = await client.upload(bytes, { destination: 'browser-retry-after-abort' })
      await unchangedBytes(client, result.Hash, bytes)
      const deniedBefore = await stats(client)
      assert(await rejected(client.upload(data(100, 29), { destination: 'denied' })) instanceof RpcError, 'The authorization check was not enforced')
      assert((await stats(client)).Begins === deniedBefore.Begins, 'The denied upload started transferring bytes')
    } else if (name === 'stalled reads') {
      for (const stage of [1, 2]) {
        const bytes = data(70001, 31 + stage), abort = new AbortController(), before = await stats(client)
        let reads = 0, entered!: () => void
        const reading = new Promise<void>(resolve => { entered = resolve })
        const source = { size: BigInt(bytes.length), read: async (offset: bigint, length: number) => {
          if (++reads === stage) { entered(); return new Promise<Uint8Array>(() => {}) }
          return bytes.slice(Number(offset), Number(offset) + length)
        } }
        const operation = rejected(client.upload(source, { destination: 'browser-stalled', signal: abort.signal }))
        await reading; abort.abort()
        await Promise.race([operation, sleep(1000).then(() => { throw new Error('The stalled read was not canceled') })])
        const after = await stats(client)
        assert(after.Files === before.Files && after.Aborts === before.Aborts + (stage === 2 ? 1 : 0), 'The stalled source left an incomplete transfer')
      }
    } else if (name === 'zero retries') {
      const bytes = data(12345, 41), before = await stats(client)
      assert(await rejected(client.upload(bytes, { destination: 'browser-zero', timeoutMs: 150, retries: 0 })) instanceof TimeoutError, 'The upload exceeded its zero-retry budget')
      const after = await stats(client)
      assert(after.Begins === before.Begins + 1 && after.Aborts === before.Aborts + 1 && after.Files === before.Files && fault.affected === 1, 'Without retries, the transfer from the lost Begin was not cleaned up')
    } else if (name === 'session loss') {
      const old = client.session!, signal = client.signal!, before = await stats(client), bytes = data(260000, 51)
      const pending = rejected(client.call('TestService.Delay', { Milliseconds: 1000 }))
      await rejected(client.upload(bytes, { destination: 'browser-disconnect', onProgress: offset => { if (offset > 0n) fault.disconnect() } }))
      await pending; assert(!client.connected && signal.aborted, 'WebSocket loss did not end the old operations')
      await client.reconnect()
      assert(client.session!.sessionID !== old.sessionID && client.session!.channelID !== old.channelID, 'Reconnect reused the old session')
      let after = await stats(client)
      for (let i = 0; after.Aborts === before.Aborts && i < 20; i++) { await sleep(20); after = await stats(client) }
      assert(after.Aborts === before.Aborts + 1 && after.Files === before.Files, 'Session loss did not release the receiver')
      const result = await client.upload(bytes, { destination: 'browser-fresh' }); await unchangedBytes(client, result.Hash, bytes)
      assert((await stats(client)).Begins === before.Begins + 2, 'The new upload did not start with Begin')
    } else if (name === 'frame integrity') {
      const old = client.session!.sessionID
      fault.corruptNext()
      await rejected(client.call('TestService.Echo', { Value: 'tampered' }))
      assert(fault.affected === 1 && !client.connected, 'A damaged AES-GCM frame was accepted')
      await client.reconnect()
      const reply = await client.call<{ Value: string }>('TestService.Echo', { Value: 'fresh' })
      assert(reply.Value === 'fresh' && client.session!.sessionID !== old, 'The client did not establish a new session after the integrity failure')
    } else if (name === 'content verification') {
      const bytes = data(75000, 61), before = await stats(client)
      let reads = 0
      const source = { size: BigInt(bytes.length), read: async (offset: bigint, length: number) => {
        const part = bytes.slice(Number(offset), Number(offset) + length)
        if (++reads > 1) part[0] = part[0]! ^ 1
        return part
      } }
      const error = await rejected(client.upload(source, { destination: 'browser-mutated-source' }))
      assert(error instanceof RpcError, 'The server did not reject the changed content')
      const after = await stats(client)
      assert(after.Files === before.Files && after.Aborts === before.Aborts + 1, 'The digest mismatch published bytes or left an incomplete transfer')
      assert(await rejected(client.call('TestService.Download', { Hash: hex(sha1(bytes)) })) instanceof RpcError, 'An unconfirmed content ID was accessible')
    } else if (name === 'generation fencing') {
      const bytes = data(1000, 71), ID = crypto.randomUUID(), ChannelID = client.session!.channelID, before = await stats(client)
      const Hash = hex(sha1(bytes)), SHA256 = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes))
      const initial = await client.beginUpload({ ID, ChannelID, Meta: { Hash, SHA256, Size: 1000n, Destination: 'browser-fencing' } })
      const first = await client.uploadChunk({ ID, Generation: initial.Generation, Offset: 0n, Data: bytes.slice(0, 500) })
      assert(first.Offset === 500n, 'The first offset was not acknowledged')
      const request = { ID, ChannelID, Generation: first.Generation, ResumeID: crypto.randomUUID() }
      const resumed = await client.resumeUpload(request), duplicate = await client.resumeUpload(request)
      assert(resumed.Generation > first.Generation && resumed.Offset === 500n && duplicate.Generation === resumed.Generation && duplicate.Offset === resumed.Offset, 'ResumeID was not idempotent')
      assert(await rejected(client.uploadChunk({ ID, Generation: first.Generation, Offset: 500n, Data: bytes.slice(500) })) instanceof RpcError, 'A stale chunk was accepted')
      assert(await rejected(client.abortUpload({ ID, Generation: first.Generation })) instanceof RpcError, 'A stale Abort changed the transfer')
      const last = await client.uploadChunk({ ID, Generation: resumed.Generation, Offset: 500n, Data: bytes.slice(500) })
      assert(last.Offset === 1000n, 'The current generation was disrupted')
      const finished = await client.finishUpload({ ID, Generation: last.Generation }), again = await client.finishUpload({ ID, Generation: last.Generation })
      assert(finished.Hash === Hash && again.Hash === Hash, 'Finish was not idempotent')
      await unchangedBytes(client, Hash, bytes)
      const after = await stats(client)
      assert(after.Begins === before.Begins + 1 && after.Files === before.Files + 1 && after.Aborts === before.Aborts, 'A stale generation changed storage')
    } else throw new Error('Unknown browser scenario: ' + name)
    assert(client.connected, 'The transport closed during a healthy scenario')
  } finally { client.close() }
}

// Exercises persistence using real IndexedDB, including independent trust objects.
export async function rotationPersistence(): Promise<boolean> {
  const { RotationTrust } = await import('../src/channel/seagull/internal/rotation.js')
  const { base64, concat, utf8 } = await import('../src/bytes.js')
  const keys = await Promise.all([0, 1, 2].map(async () => {
    const pair = await crypto.subtle.generateKey('Ed25519', true, ['sign', 'verify']) as CryptoKeyPair
    return { pair, pub: new Uint8Array(await crypto.subtle.exportKey('raw', pair.publicKey)) }
  }))
  const [a,b,c] = keys
  if (!a || !b || !c) throw new Error('missing keys')
  const sign = async (target: typeof b) => {
    const body = concat(new Uint8Array([0,0,0,1]), a.pub, target.pub), input = concat(utf8('seagull-rpc/signing-key-rotation/v1\0'), body)
    return concat(body, new Uint8Array(await crypto.subtle.sign('Ed25519', a.pair.privateKey, input)), new Uint8Array(await crypto.subtle.sign('Ed25519', target.pair.privateKey, input)))
  }
  const left = await new RotationTrust(a.pub).begin(), right = await new RotationTrust(a.pub).begin()
  await left.extend(base64(await sign(b))); await right.extend(base64(await sign(c)))
  await left.commit()
  let rejected = false
  try { await right.commit() } catch { rejected = true }
  return rejected && (await new RotationTrust(a.pub).begin()).known === base64(b.pub)
}

export async function rotationSnapshot(): Promise<{transactions:number; matched:boolean}> {
  const { RotationTrust } = await import('../src/channel/seagull/internal/rotation.js')
  const { base64, concat, utf8 } = await import('../src/bytes.js')
  const keys = await Promise.all(Array.from({length: 34}, async () => {
    const pair = await crypto.subtle.generateKey('Ed25519', true, ['sign','verify']) as CryptoKeyPair
    return { pair, pub: new Uint8Array(await crypto.subtle.exportKey('raw', pair.publicKey)) }
  }))
  const records: Uint8Array[] = []
  for (let i = 0; i < 33; i++) {
    const a = keys[i]!, b = keys[i+1]!, version = new Uint8Array(4)
    new DataView(version.buffer).setUint32(0, i+1)
    const body = concat(version, a.pub, b.pub), payload = concat(utf8('seagull-rpc/signing-key-rotation/v1\0'), body)
    records.push(concat(body, new Uint8Array(await crypto.subtle.sign('Ed25519', a.pair.privateKey, payload)), new Uint8Array(await crypto.subtle.sign('Ed25519', b.pair.privateKey, payload))))
  }
  const trust = new RotationTrust(keys[0]!.pub), candidate = await trust.begin()
  await candidate.extend(base64(concat(...records.slice(0,32))), true)
  await candidate.extend(base64(records[32]!)); await candidate.commit()
  const original = IDBDatabase.prototype.transaction
  let transactions = 0
  Object.defineProperty(IDBDatabase.prototype, 'transaction', {configurable:true, writable:true, value:function(this: IDBDatabase, ...args: unknown[]) {
    transactions++; return Reflect.apply(original, this, args)
  }})
  try { const head = await new RotationTrust(keys[0]!.pub).begin(); return {transactions, matched: head.known === base64(keys[33]!.pub)} }
  finally { Object.defineProperty(IDBDatabase.prototype, 'transaction', {configurable:true,writable:true,value:original}) }
}

export async function ticketSecretCopy(): Promise<boolean> {
  const { storeTicket, readTicket } = await import('../src/channel/seagull/internal/resumption.js')
  const scope = 'copy-test-' + crypto.randomUUID(), secret = crypto.getRandomValues(new Uint8Array(32)), original = secret.slice()
  const pending = storeTicket(scope, undefined, 'test', secret, Math.floor(Date.now()/1000)+60)
  secret.fill(0)
  await pending
  const saved = await readTicket(scope)
  if (!saved) return false
  const expected = await crypto.subtle.importKey('raw', original, {name:'HMAC',hash:'SHA-256'}, false, ['sign'])
  const data = new Uint8Array([1,2,3])
  const a = new Uint8Array(await crypto.subtle.sign('HMAC', expected, data)), b = new Uint8Array(await crypto.subtle.sign('HMAC', saved.key, data))
  return a.every((value, i) => value === b[i])
}

export async function ticketCleanupRace(): Promise<boolean> {
  const {readTicket} = await import('../src/channel/seagull/internal/resumption.js')
  const scope = 'race-test-' + crypto.randomUUID()
  const key = await crypto.subtle.importKey('raw', new Uint8Array(32), {name:'HMAC',hash:'SHA-256'}, false, ['sign'])
  const db = await new Promise<IDBDatabase>((resolve,reject) => {
    const request = indexedDB.open('seagull-resumption-v1',1)
    request.onupgradeneeded = () => request.result.createObjectStore('tickets')
    request.onsuccess = () => resolve(request.result); request.onerror = () => reject(request.error)
  })
  const old = {id:'old',key,expiresAt:1}, fresh = {id:'fresh',key,expiresAt:Math.floor(Date.now()/1000)+60}
  await new Promise<void>((resolve,reject) => {
    const tx = db.transaction('tickets','readwrite'); tx.objectStore('tickets').put(old,scope)
    tx.oncomplete = () => resolve(); tx.onabort = () => reject(tx.error)
  })
  const original = IDBObjectStore.prototype.get
  let competing: Promise<void> | undefined
  Object.defineProperty(IDBObjectStore.prototype, 'get', {configurable:true,writable:true,value:function(this: IDBObjectStore, query: IDBValidKey | IDBKeyRange) {
    const request = original.call(this, query)
    if (query === scope && this.name === 'tickets') {
      request.addEventListener('success', () => {
        competing = new Promise<void>((resolve,reject) => {
          const tx = db.transaction('tickets','readwrite'); tx.objectStore('tickets').put(fresh,scope)
          tx.oncomplete = () => resolve(); tx.onabort = () => reject(tx.error)
        })
      }, {once:true})
    }
    return request
  }})
  try { await readTicket(scope); await competing }
  finally { Object.defineProperty(IDBObjectStore.prototype,'get',{configurable:true,writable:true,value:original}); db.close() }
  return (await readTicket(scope))?.id === 'fresh'
}

export async function rotationReadBound(): Promise<{rejected:boolean; reads:number}> {
  const {RotationTrust} = await import('../src/channel/seagull/internal/rotation.js')
  const {base64} = await import('../src/bytes.js')
  const db = await new Promise<IDBDatabase>((resolve,reject) => {
    const request = indexedDB.open('seagull-rpc-key-rotation-v1',1)
    request.onupgradeneeded = () => request.result.createObjectStore('records')
    request.onsuccess = () => resolve(request.result); request.onerror = () => reject(request.error)
  })
  const prefix = crypto.getRandomValues(new Uint8Array(28))
  const key = (n:number) => { const result = new Uint8Array(32); result.set(prefix); new DataView(result.buffer).setUint32(28,n); return result }
  await new Promise<void>((resolve,reject) => {
    const tx = db.transaction('records','readwrite'), store = tx.objectStore('records')
    for (let i=0;i<4097;i++) {
      const raw = new Uint8Array(196); raw.set(key(i),4); raw.set(key(i+1),36)
      store.put(raw,base64(key(i)))
    }
    tx.oncomplete=()=>resolve();tx.onabort=()=>reject(tx.error)
  })
  db.close()
  const original = IDBObjectStore.prototype.get
  let reads = 0, rejected = false
  Object.defineProperty(IDBObjectStore.prototype,'get',{configurable:true,writable:true,value:function(this:IDBObjectStore, query:IDBValidKey|IDBKeyRange) {
    if (this.name === 'records') reads++
    return original.call(this,query)
  }})
  try { await new RotationTrust(key(0)).begin() } catch { rejected = true }
  finally { Object.defineProperty(IDBObjectStore.prototype,'get',{configurable:true,writable:true,value:original}) }
  return {rejected,reads}
}
