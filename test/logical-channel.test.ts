import { expect, it, vi } from 'vitest'
import { RpcClient, RpcError, TimeoutError } from '../src/index.js'
import type { ChannelControls, ChannelMessage, ChannelSession, ChannelStream, ChannelTelemetryEvent, RpcChannel, RpcEnvelope } from '../src/index.js'

class Queue<T> {
  private items: T[] = []
  private waiter?: (value:T) => void
  push(value:T) { if (this.waiter) {const waiter = this.waiter; delete this.waiter; waiter(value)} else this.items.push(value) }
  read(signal:AbortSignal):Promise<T> {
    const item = this.items.shift()
    if (item !== undefined) return Promise.resolve(item)
    return new Promise((resolve, reject) => {
      const abort = () => {delete this.waiter; reject(signal.reason)}
      this.waiter = value => {signal.removeEventListener('abort', abort); resolve(value)}
      signal.addEventListener('abort', abort, {once:true})
    })
  }
}
function pair() {
  const one = new Queue<RpcEnvelope>(), two = new Queue<RpcEnvelope>()
  const controller = new AbortController()
  const lane = (input:Queue<RpcEnvelope>, output:Queue<RpcEnvelope>):ChannelStream => ({signal:controller.signal,
    send:async m => output.push(m), receive:() => input.read(controller.signal), close:() => controller.abort()})
  return [lane(one,two), lane(two,one)] as const
}

function memoryClient(overrides: Partial<ChannelSession> = {}, configure?: (controls: ChannelControls) => void) {
  const incoming = new Queue<ChannelMessage>(), streams = new Queue<ChannelStream>()
  const lifecycle = new AbortController(), sent:RpcEnvelope[] = []
  const session:ChannelSession = {
    get connected() {return !lifecycle.signal.aborted}, signal:lifecycle.signal,
    info:{sessionID:'local', channelID:'route', activeTransport:'memory'},
    send:async message => {sent.push(message)}, receive:signal => incoming.read(signal),
    openStream:async () => {throw new Error('unused')}, acceptStream:signal => streams.read(signal),
    close:() => lifecycle.abort(), cancel:async () => {}, statistics:() => ({transport:'memory'}), hold:() => () => {},
    ...overrides,
  }
  const client = new RpcClient({channel:{connect:async ({controls}) => {configure?.(controls); return session}, close:() => lifecycle.abort()}})
  return {client, incoming, sent, streams}
}

function cancel(id: bigint, stream = false): RpcEnvelope {
  return {fn:'_seagull.control.cancel', args:{ID:id, Stream:stream}, error:null}
}

function waitUntilCanceled(signal: AbortSignal): Promise<never> {
  return new Promise((_resolve, reject) => {
    if (signal.aborted) reject(signal.reason)
    else signal.addEventListener('abort', () => reject(signal.reason), {once:true})
  })
}

it('applies inbound request budgets and keeps untagged notifications uncorrelated', async () => {
  vi.useFakeTimers()
  const {client, incoming, sent} = memoryClient()
  let notification:AbortSignal | undefined
  client.register('Client.Wait', (_args, {signal}) => waitUntilCanceled(signal))
  client.register('Client.Notify', (_args, {signal}) => {notification = signal; return waitUntilCanceled(signal)})
  try {
    await client.connect()
    incoming.push({fn:'Client.Notify', budget_us:-1, error:null})
    incoming.push({id:1n, fn:'Client.Wait', budget_us:5000n, error:null})
    incoming.push({id:2n, fn:'Client.Wait', budget_us:0, error:null})
    incoming.push({id:3n, fn:'Client.Wait', budget_us:60_000_000n, error:null})
    incoming.push(cancel(0n))
    incoming.push(cancel(2n))
    await vi.advanceTimersByTimeAsync(0)
    expect(sent).toEqual([])
    expect(notification?.aborted).toBe(false)
    await vi.advanceTimersByTimeAsync(5)
    expect(sent).toEqual([{id:1n, error:{Code:408, Msg:'context deadline exceeded'}}])
    await vi.advanceTimersByTimeAsync(9995)
    expect(sent.map(message => [message.id, message.error?.Code])).toEqual([[1n,408], [2n,408], [3n,408]])
    expect(notification?.aborted).toBe(true)
  } finally {client.close(); vi.useRealTimers()}
})

it('isolates callback IDs by origin and drops a late reply from a closed route', async () => {
  vi.useFakeTimers()
  let oldSignal!:AbortSignal, newSignal!:AbortSignal, returnOld!: (value:string) => void
  const {client, incoming, sent} = memoryClient({}, controls => {
    controls.register('wait', (_args, signal) => {newSignal = signal; return waitUntilCanceled(signal)})
  })
  const before = new AbortController(), after = new AbortController(), unrelated = new AbortController()
  const oldReplies:RpcEnvelope[] = [], newReplies:RpcEnvelope[] = []
  client.register('Client.Wait', (_args, {signal}) => {oldSignal = signal; return new Promise<string>(resolve => {returnOld = resolve})})
  client.register('Client.Echo', args => args)
  const deliver = (origin: AbortSignal, message: RpcEnvelope, responses: RpcEnvelope[] = []) => {
    incoming.push({kind:'delivery', origin, message, reply:async response => {responses.push(response)}})
  }
  try {
    await client.connect()
    const outgoing = client.call('Remote.Echo')
    deliver(before.signal, {id:1n, fn:'Client.Wait', budget_us:-1, error:null}, oldReplies)
    deliver(after.signal, {id:1n, fn:'_seagull.control.driver.wait', budget_us:-1, error:null}, newReplies)
    deliver(unrelated.signal, cancel(1n))
    deliver(after.signal, cancel(1n, true))
    deliver(after.signal, {fn:'_seagull.control.cancel', args:null, error:null})
    deliver(before.signal, {id:2n, fn:'Client.Echo', args:'draining route', error:null}, oldReplies)
    await vi.advanceTimersByTimeAsync(0)
    expect(oldSignal.aborted).toBe(false)
    expect(newSignal.aborted).toBe(false)
    deliver(after.signal, cancel(1n))
    await vi.advanceTimersByTimeAsync(0)
    expect(oldSignal.aborted).toBe(false)
    expect(newReplies).toEqual([{id:1n, error:{Code:499, Msg:'context canceled'}}])
    before.abort()
    returnOld('late')
    incoming.push({id:1n, result:'fresh route', error:null})
    await expect(outgoing).resolves.toBe('fresh route')
    await vi.advanceTimersByTimeAsync(0)
    expect(oldSignal.aborted).toBe(true)
    expect(oldReplies).toEqual([{id:2n, result:'draining route', error:null}])
    expect(sent).toHaveLength(1)
    expect(client.connected).toBe(true)
  } finally {client.close(); vi.useRealTimers()}
})

it.each([true, false])('shares inbound cancellation with the batch (ordered=%s)', async ordered => {
  vi.useFakeTimers()
  const {client, incoming, sent} = memoryClient()
  const signals:AbortSignal[] = []
  client.register('Client.Wait', (_args, {signal}) => {signals.push(signal); return waitUntilCanceled(signal)})
  const count = ordered ? 3 : 11
  try {
    await client.connect()
    incoming.push({id:12n, fn:'Seagull.Batch', budget_us:-1, args:{OrderedEvents:ordered, Calls:Array.from({length:count}, () => ({Method:'Client.Wait'}))}, error:null})
    await vi.advanceTimersByTimeAsync(0)
    expect(signals).toHaveLength(ordered ? 1 : 8)
    expect(new Set(signals).size).toBe(1)
    incoming.push(cancel(12n))
    await vi.advanceTimersByTimeAsync(0)
    expect(signals).toHaveLength(ordered ? 1 : 8)
    const error = {Code:499, Msg:'context canceled'}
    expect(sent).toEqual([ordered ? {id:12n, error} : {id:12n, error:null, result:{Results:Array.from({length:count}, () => ({Result:null, Error:error}))}}])
  } finally {client.close(); vi.useRealTimers()}
})

it('cancels a decoded inbound stream after FIN without touching the matching unary ID', async () => {
  const {WireCodec} = await import('../src/wire.js')
  const codec = await WireCodec.create(undefined, undefined, false)
  vi.useFakeTimers()
  const {client, incoming, sent, streams} = memoryClient()
  const [sender, receiver] = pair()
  let streamSignal!: AbortSignal, unarySignal!: AbortSignal, receivedFIN = false
  client.register('Client.Wait', (_args, {signal}) => {unarySignal = signal; return waitUntilCanceled(signal)})
  client.registerStream('Client.Stream', async (_args, io, signal) => {
    streamSignal = signal
    receivedFIN = await io.read() === null
    return waitUntilCanceled(signal)
  })
  try {
    await client.connect()
    streams.push(receiver)
    const start:RpcEnvelope = {fn:'Client.Stream', id:1n, stream_id:7n, budget_us:-1, error:null}
    await sender.send(codec.decode(codec.encode(start)))
    await expect(sender.receive()).resolves.toMatchObject({fn:'_seagull.control.stream.ready'})
    await sender.send({fn:'_seagull.control.stream.fin', error:null})
    incoming.push({id:7n, fn:'Client.Wait', budget_us:-1, error:null})
    await vi.advanceTimersByTimeAsync(0)
    expect(receivedFIN).toBe(true)
    expect(streamSignal.aborted).toBe(false)
    incoming.push(cancel(7n, true))
    await vi.advanceTimersByTimeAsync(0)
    expect(streamSignal.reason).toMatchObject({name:'AbortError'})
    expect(receiver.signal.aborted).toBe(true)
    expect(unarySignal.aborted).toBe(false)
    expect(sent).toEqual([])
    expect(client.connected).toBe(true)
  } finally {client.close(); codec.close(); vi.useRealTimers()}
})

it.each([
  ['ready', 'cancel'], ['ready', 'deadline'], ['read', 'cancel'], ['read', 'deadline'],
  ['data', 'cancel'], ['data', 'deadline'], ['result', 'cancel'], ['result', 'deadline'],
] as const)('releases an inbound stream blocked in %s on %s and accepts the same stream ID again', async (phase, cause) => {
  vi.useFakeTimers()
  const {client, incoming, streams} = memoryClient()
  const [sender, receiver] = pair()
  const attempted: RpcEnvelope[] = []
  let reading = false
  const blocked: ChannelStream = {...receiver, send:async message => {
    attempted.push(message)
    if (phase === 'ready' && message.fn === '_seagull.control.stream.ready' ||
        phase === 'data' && message.fn === '_seagull.control.stream.data' ||
        phase === 'result' && message.result !== undefined) {
      await waitUntilCanceled(receiver.signal)
    }
    await receiver.send(message)
  }}
  client.registerStream('Client.Stream', async (args, io) => {
    if (args === 'next') {
      await io.read()
      return 'reused ID'
    }
    if (phase === 'read') reading = true
    if (phase === 'data') await io.write(new Uint8Array([1]))
    await io.read()
    return 'initial result'
  })
  try {
    await client.connect()
    streams.push(blocked)
    const start: RpcEnvelope = {id:1n, stream_id:7n, fn:'Client.Stream', error:null,
      budget_us:cause === 'deadline' ? 5000 : -1}
    await sender.send(start)
    if (phase === 'result') await sender.send({fn:'_seagull.control.stream.fin', error:null})
    await vi.advanceTimersByTimeAsync(0)
    if (phase === 'read') expect(reading).toBe(true)
    else if (phase === 'result') expect(attempted.at(-1)?.result).toBe('initial result')
    else expect(attempted.at(-1)?.fn).toBe(`_seagull.control.stream.${phase}`)
    expect(receiver.signal.aborted).toBe(false)
    if (cause === 'cancel') incoming.push(cancel(7n, true))
    await vi.advanceTimersByTimeAsync(cause === 'deadline' ? 5 : 0)
    expect(receiver.signal.aborted).toBe(true)
    const errors = attempted.filter(message => message.error)
    expect(errors).toEqual(phase === 'read' && cause === 'deadline'
      ? [{id:1n, error:{Code:408, Msg:'context deadline exceeded'}}] : [])

    const [next, replacement] = pair()
    streams.push(replacement)
    await next.send({...start, args:'next', budget_us:-1})
    await expect(next.receive()).resolves.toMatchObject({fn:'_seagull.control.stream.ready'})
    await next.send({fn:'_seagull.control.stream.fin', error:null})
    await expect(next.receive()).resolves.toEqual({id:1n, result:'reused ID', error:null})
    expect(client.connected).toBe(true)
  } finally {client.close(); vi.useRealTimers()}
})

it('closes an inbound stream if the terminal deadline error is itself blocked', async () => {
  vi.useFakeTimers()
  const {client, streams} = memoryClient()
  const [sender, receiver] = pair()
  let attempted: RpcEnvelope | undefined
  client.registerStream('Client.Stream', async (_args, io) => { await io.read() })
  try {
    await client.connect()
    streams.push({...receiver, send:async message => {
      if (message.error) {attempted = message; await waitUntilCanceled(receiver.signal)}
      await receiver.send(message)
    }})
    await sender.send({id:1n, stream_id:7n, fn:'Client.Stream', budget_us:5000, error:null})
    await expect(sender.receive()).resolves.toMatchObject({fn:'_seagull.control.stream.ready'})
    await vi.advanceTimersByTimeAsync(5)
    expect(attempted).toEqual({id:1n, error:{Code:408, Msg:'context deadline exceeded'}})
    await vi.advanceTimersByTimeAsync(1000)
    expect(receiver.signal.aborted).toBe(true)
    expect(client.connected).toBe(true)
  } finally {client.close(); vi.useRealTimers()}
})

it.each(['cancel', 'deadline'] as const)('unblocks an outgoing stream stalled on its first send on %s', async cause => {
  vi.useFakeTimers()
  const caller = new AbortController(), lane = new AbortController()
  const cancelled: bigint[] = []
  let writing = false
  const {client} = memoryClient({
    openStream:async () => ({signal:lane.signal, close:() => lane.abort(),
      send:() => {writing = true; return new Promise<never>(() => {})},
      receive:() => {throw new Error('The opening frame did not finish')},
    }),
    cancel:async (id, stream) => {if (stream) cancelled.push(id)},
  })
  try {
    await client.connect()
    const opening = client.openStream('Remote.Stream', {}, {signal:caller.signal, timeoutMs:5}).catch(error => error)
    await vi.advanceTimersByTimeAsync(0)
    expect(writing).toBe(true)
    if (cause === 'cancel') caller.abort()
    await vi.advanceTimersByTimeAsync(cause === 'deadline' ? 5 : 0)
    if (cause === 'cancel') await expect(opening).resolves.toBe(caller.signal.reason)
    else await expect(opening).resolves.toBeInstanceOf(TimeoutError)
    expect(lane.signal.aborted).toBe(true)
    expect(cancelled).toEqual([1n])
    expect(client.connected).toBe(true)
  } finally {client.close(); vi.useRealTimers()}
})

it.each(['send', 'receive'] as const)('cancels a stalled upload chunk %s on a custom channel', async phase => {
  vi.useFakeTimers()
  const caller = new AbortController(), lane = new AbortController()
  const operations:string[] = []
  const stalled = () => new Promise<never>(() => {})
  const {client, incoming} = memoryClient({
    send:async message => {
      operations.push(message.fn!)
      const {ID} = message.args as {ID:string}
      const result = message.fn?.endsWith('exists') ? {Exists:false}
        : message.fn?.endsWith('begin') ? {ID, ChannelID:'route', Generation:1n, Offset:0n, ChunkSize:1, Stream:false, Complete:false}
        : {}
      incoming.push({id:message.id!, result, error:null})
    },
    openStream:async () => ({signal:lane.signal, close:() => lane.abort(),
      send:async () => {operations.push('send'); if (phase === 'send') await stalled()},
      receive:() => {operations.push('receive'); return stalled()},
    }),
  })
  try {
    await client.connect()
    const uploading = client.upload(new Uint8Array([1]), {destination:'assets', signal:caller.signal}).catch(error => error)
    await vi.advanceTimersByTimeAsync(0)
    expect(operations.at(-1)).toBe(phase)
    caller.abort()
    await vi.advanceTimersByTimeAsync(0)
    expect(operations.at(-1)).toBe('_seagull.control.file.abort')
    expect(lane.signal.aborted).toBe(true)
    await expect(uploading).resolves.toBe(caller.signal.reason)
    expect(client.connected).toBe(true)
  } finally {client.close(); vi.useRealTimers()}
})

it('uses a complete custom channel without a server key or Seagull handshake', async () => {
  const streamTrace = '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01'
  const controller = new AbortController(), incoming = new Queue<RpcEnvelope>(), streams = new Queue<ChannelStream>()
  const sent:RpcEnvelope[] = [], cancelled:bigint[] = []
  let cycleID: bigint | undefined
  const session:ChannelSession = {
    signal:controller.signal,
    get connected() {return !controller.signal.aborted},
    info:{sessionID:'local', channelID:'one', activeTransport:'memory'},
    send:async message => {
      sent.push(message)
      if (message.fn === 'Demo.Cycle') {
        cycleID = message.id
        incoming.push({id:43n, fn:'Client.Nested', args:message.args, error:null, ...(message.traceparent ? {traceparent:message.traceparent} : {}), ...(message.tracestate ? {tracestate:message.tracestate} : {})})
      }
      if (!message.fn && message.id === 43n && cycleID) incoming.push({id:cycleID, result:message.result, error:message.error})
      if (message.fn === 'Demo.Echo') incoming.push({id:message.id!, result:message.args, error:null})
      if (message.fn === '_seagull.control.driver.probe') incoming.push({id:message.id!, result:message.args, error:null})
      if (message.fn === '_seagull.control.speedtest.run') incoming.push({id:message.id!, result:{Transport:'memory', BytesPerDirection:1, ToClientMbps:1, FromClientMbps:1, ToClientDuration:1, FromClientDuration:1}, error:null})
      if (message.fn === 'Demo.Fail') incoming.push({id:message.id!, error:{Code:7, Msg:'remote', ErrorID:'0123456789abcdef0123456789abcdef'}})
      if (message.fn === 'Seagull.Batch') incoming.push({id:message.id!, result:{Results:[{Error:{Code:-42, Msg:'batch', error_id:'0123456789abcdef0123456789abcdef'}}]}, error:null})
    },
    receive:signal => incoming.read(signal),
    openStream:async options => {
      const [client, server] = pair()
      if (options.peer) {
        expect(options.peer).toEqual({target:'remote', method:'Peer.Echo'})
        void (async () => {
          const first = await server.receive()
          expect(first.fn).toBe('Peer.Echo')
          expect(first.traceparent).toBe(streamTrace)
          await server.send({fn:'_seagull.control.stream.ready', error:null})
          expect((await server.receive()).fn).toBe('_seagull.control.stream.fin')
          await server.send({id:1n,result:first.args,error:null})
        })()
        return {...client, peer:{id:'remote',route:'memory'}}
      }
      void (async () => {
        const first = await server.receive()
        expect(['Demo.Stream', 'Demo.FailStream']).toContain(first.fn)
        if (first.fn === 'Demo.Stream') expect(first.traceparent).toBe(streamTrace)
        await server.send({fn:'_seagull.control.stream.ready',error:null})
        if (first.fn === 'Demo.FailStream') {
          await server.receive()
          await server.send({id:1n, error:{Code:6, Msg:'stream', ErrorID:'0123456789abcdef0123456789abcdef'}})
          return
        }
        const block = await server.receive()
        await server.send(block)
        await server.receive()
        await server.send({fn:'_seagull.control.stream.fin',error:null})
        await server.send({id:1n,result:{ok:true},error:null})
      })()
      return client
    },
    acceptStream:signal => streams.read(signal),
    cancel:async id => {cancelled.push(id)},
    statistics:() => ({transport:'memory'}),
    hold:() => () => {},
    close:() => controller.abort(),
  }
  let recorded = '', logged = '', provided: number[] = [], controls!: ChannelControls
  const originalCredentials = new Uint8Array([7,8])
  const metrics: ChannelTelemetryEvent[] = []
  const channel:RpcChannel = {connect:async options => { controls = options.controls; controls.register('probe', (args) => args); controls.register('failure', () => {throw new Error('private failure')}); expect(() => controls.register('probe', () => null)).toThrow(); for (const name of ['attach','attached','a.b','1bad','']) expect(() => controls.register(name, () => null)).toThrow(); await expect(controls.call('probe', {})).rejects.toThrow(); const value = await options.credentials(); provided = Array.from(value); value.fill(0); options.logger.log({level:'info', message:'memory connected'}); options.telemetry.record({name:'memory.connected', durationMs:3, traceparent:'00-0123456789abcdef0123456789abcdef-0123456789abcdef-01'}); return session }, close:() => controller.abort()}
  const client = new RpcClient({channel, credentials:originalCredentials, telemetry:{record:event => {metrics.push(event); recorded = event.traceparent ?? recorded; if (event.name === 'rpc.server' && event.attributes?.method === 'Client.Fail') throw new Error('observer')}}, logger:{log:event => {logged = event.message; if (event.message === 'RPC failed') throw new Error('observer')}} })
  try {
    client.register('Client.Echo', args => args)
    client.register('Client.Nested', async (args, context) => client.call('Demo.Echo', args, {trace:context.trace!}))
    client.register('Client.Fail', () => {throw new RpcError(9, 'failed', 'Field', '0123456789abcdef0123456789abcdef')})
    client.registerStream('Client.Stream', async (_args, io, _signal, context) => {
      expect(context.trace?.traceparent).toBe(streamTrace)
      const block = await io.read()
      expect(await io.read()).toBeNull()
      await io.write(block!)
      await io.closeWrite()
      return {done:true}
    })
    client.registerPeer('Peer.Incoming', async (from, args, _signal, context) => ({from,args,trace:context.trace?.traceparent}))
    await client.connect()
    await client.serverSpeedTest('local', {timeoutMs:17000})
    expect(sent.find(message => message.fn === '_seagull.control.speedtest.run')?.budget_us).toBe(17_000_000)
    expect(Object.keys(controls).sort()).toEqual(['call','register'])
    expect(() => controls.register('late', () => null)).toThrow()
    expect(await controls.call('probe', {Value:'custom'})).toEqual({Value:'custom'})
    expect(() => client.register('_seagull.control.driver.probe', () => null)).toThrow()
    expect(() => client.registerStream('_seagull.control.driver.probe', async () => null)).toThrow()
    expect(() => client.registerPeer('_seagull.control.driver.probe', async () => null)).toThrow()
    await expect(client.call('_seagull.control.driver.probe', {})).rejects.toThrow()
    await expect(client.notify('_seagull.control.driver.probe', {})).rejects.toThrow()
    await expect(client.openStream('_seagull.control.driver.probe')).rejects.toThrow()
    await expect(client.openPeerStream('remote', '_seagull.control.driver.probe')).rejects.toThrow()
    await expect(client.callBatch([{method:'_seagull.control.driver.probe'}])).rejects.toThrow()
    const exposed = client as unknown as {runtime?:unknown; channel?:unknown; controlCall?:unknown}
    expect(exposed.runtime).toBeUndefined()
    expect(exposed.channel).toBeUndefined()
    expect(exposed.controlCall).toBeUndefined()
    incoming.push({id:44n, fn:'_seagull.control.driver.probe', args:{Value:'inbound'}, error:null})
    await vi.waitFor(() => expect(sent.some(m => m.id === 44n && (m.result as {Value:string})?.Value === 'inbound')).toBe(true))
    incoming.push({id:45n, fn:'_seagull.control.driver.failure', args:{}, error:null})
    await vi.waitFor(() => expect(sent.find(m => m.id === 45n)?.error?.Msg).toBe('Control method failed'))
    expect(client.channelStatistics()).toEqual({transport:'memory'})
    expect(provided).toEqual([7,8])
    expect(originalCredentials).toEqual(new Uint8Array([7,8]))
    expect(recorded).toBe('00-0123456789abcdef0123456789abcdef-0123456789abcdef-01')
    expect(logged).toBe('memory connected')
    expect(await client.call('Demo.Echo',{Value:'hello'})).toEqual({Value:'hello'})
    expect(await client.callPeer('remote', 'Peer.Echo', {value:3}, {trace:{traceparent:streamTrace}})).toEqual({result:{value:3},route:'memory'})
    const [remote, peerIncoming] = pair()
    streams.push({...peerIncoming, peer:{id:'remote',route:'memory',method:'Peer.Incoming'}})
    await remote.send({id:1n,fn:'Peer.Incoming',args:{value:4},error:null,traceparent:streamTrace})
    expect((await remote.receive()).fn).toBe('_seagull.control.stream.ready')
    await remote.send({fn:'_seagull.control.stream.fin',error:null})
    expect((await remote.receive()).result).toEqual({from:'remote',args:{value:4},trace:streamTrace})
    remote.close()
    expect(sent.some(message => message.fn?.startsWith('_seagull.control.driver.peer.'))).toBe(false)
    incoming.push({id:41n,fn:'Client.Echo',args:{Value:'callback'},error:null})
    await vi.waitFor(() => expect(sent.some(m => m.id === 41n && (m.result as {Value:string})?.Value === 'callback')).toBe(true))
    await expect(client.call('Demo.Fail')).rejects.toMatchObject({code:7,errorID:'0123456789abcdef0123456789abcdef'})
    const batch = await client.callBatch([{method:'Demo.Fail'}])
    expect(batch[0]?.error).toMatchObject({code:-42,errorID:'0123456789abcdef0123456789abcdef'})
    const failedStream = await client.openStream('Demo.FailStream')
    await expect(failedStream.result()).rejects.toMatchObject({code:6,errorID:'0123456789abcdef0123456789abcdef'})
    const stream = await client.openStream<{ok:boolean}>('Demo.Stream', {}, {trace:{traceparent:streamTrace}})
    await stream.write(new Uint8Array([1,2,3])); await stream.closeWrite()
    expect(await stream.read()).toEqual(new Uint8Array([1,2,3]))
    expect(await stream.result()).toEqual({ok:true})
    const trace = '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01'
    expect(await client.call('Demo.Cycle', {Value:'nested'}, {trace:{traceparent:trace, tracestate:'vendor=value'}})).toEqual({Value:'nested'})
    await vi.waitFor(() => expect(sent.some(m => m.fn === 'Demo.Echo' && m.traceparent === trace && m.tracestate === 'vendor=value')).toBe(true))
    await vi.waitFor(() => expect(sent.some(m => m.id === 43n && (m.result as {Value:string})?.Value === 'nested')).toBe(true))
    incoming.push({id:42n,fn:'Client.Fail',args:{},error:null})
    await vi.waitFor(() => expect(sent.some(m => m.id === 42n && m.error?.ErrorID === '0123456789abcdef0123456789abcdef')).toBe(true))
    const [server, inbound] = pair()
    streams.push(inbound)
    await server.send({id:1n, fn:'Client.Stream', args:{}, error:null, traceparent:streamTrace})
    expect((await server.receive()).fn).toBe('_seagull.control.stream.ready')
    await server.send({fn:'_seagull.control.stream.data', args:{Data:new Uint8Array([9])}, error:null})
    await server.send({fn:'_seagull.control.stream.fin', error:null})
    expect((await server.receive()).args).toEqual({Data:new Uint8Array([9])})
    expect((await server.receive()).fn).toBe('_seagull.control.stream.fin')
    expect((await server.receive()).result).toEqual({done:true})
    server.close()
    await expect(client.call('Demo.Wait', {}, {timeoutMs:10})).rejects.toThrow()
    expect(cancelled).toHaveLength(2)
    expect(metrics.some(event => event.name === 'rpc.client' && event.attributes?.method === 'Demo.Cycle' && event.traceparent === trace)).toBe(true)
    expect(metrics.some(event => event.name === 'rpc.client' && event.attributes?.method === 'Demo.Echo' && event.traceparent === trace && typeof event.durationMs === 'number')).toBe(true)
    expect(metrics.some(event => event.name === 'rpc.server' && event.attributes?.method === 'Client.Nested' && event.traceparent === trace)).toBe(true)
    expect(metrics.some(event => event.name === 'rpc.client' && event.attributes?.method === 'Demo.Fail' && event.errorID === '0123456789abcdef0123456789abcdef')).toBe(true)
    expect(metrics.some(event => event.name === 'rpc.server' && event.attributes?.method === 'Client.Fail' && event.errorID === '0123456789abcdef0123456789abcdef')).toBe(true)
    expect(sent.some(message => message.fn === 'Demo.Echo' && /^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/.test(message.traceparent ?? ''))).toBe(true)
  } finally {client.close()}
  await expect(controls.call('probe', {})).rejects.toThrow()
})

it('rejects an incomplete channel and closes its session', async () => {
  const controller = new AbortController()
  let closed = false
  const channel: RpcChannel = {close:() => controller.abort(), connect:async () => ({
    connected:true, signal:controller.signal,
    info:{sessionID:'x', channelID:'x', activeTransport:'memory'},
    send:async () => {}, receive:async () => ({fn:'ignored',error:null}),
    openStream:undefined, acceptStream:async () => {throw new Error('unused')}, cancel:async () => {},
    statistics:() => ({transport:'memory'}), hold:() => () => {}, close:() => {closed = true; controller.abort()},
  } as unknown as ChannelSession)}
  const client = new RpcClient({channel})
  try {await expect(client.connect()).rejects.toThrow('complete contract'); expect(closed).toBe(true)}
  finally {client.close()}
})

it('does not create trace identifiers without a telemetry provider', async () => {
  const controller = new AbortController(), incoming = new Queue<RpcEnvelope>(), streams = new Queue<ChannelStream>()
  const random = vi.spyOn(crypto, 'getRandomValues')
  const session: ChannelSession = {
    get connected() {return !controller.signal.aborted}, signal:controller.signal,
    info:{sessionID:'local', channelID:'one', activeTransport:'memory'},
    send:async message => {if (message.id) incoming.push({id:message.id, result:{ok:true}, error:null})},
    receive:signal => incoming.read(signal), openStream:async () => {throw new Error('unused')},
    acceptStream:signal => streams.read(signal), cancel:async () => {}, statistics:() => ({transport:'memory'}),
    hold:() => () => {}, close:() => controller.abort(),
  }
  const client = new RpcClient({channel:{connect:async () => session, close:() => controller.abort()}})
  try {
    await client.connect()
    expect(await client.call('Demo.Echo')).toEqual({ok:true})
    expect(random).not.toHaveBeenCalled()
  } finally {client.close(); random.mockRestore()}
})

it('closes a custom channel even before the first connection', () => {
  let closed = 0
  const channel: RpcChannel = {connect:async () => {throw new Error('not called')}, close:() => {closed++}}
  const client = new RpcClient({channel})
  client.close(); client.close()
  expect(closed).toBe(1)
})

it('reuses the driver for reconnect and closes it only with the client', async () => {
  let closed = 0, connects = 0
  const controllers: AbortController[] = []
  const channel: RpcChannel = {
    close:() => {closed++},
    connect:async () => {
      connects++
      const controller = new AbortController(), messages = new Queue<RpcEnvelope>(), streams = new Queue<ChannelStream>()
      controllers.push(controller)
      return {
        get connected() {return !controller.signal.aborted}, signal:controller.signal,
        info:{sessionID:'local', channelID:'one', activeTransport:'memory'},
        send:async () => {}, receive:signal => messages.read(signal),
        openStream:async () => {throw new Error('unused')}, acceptStream:signal => streams.read(signal),
        cancel:async () => {}, statistics:() => ({transport:'memory'}), hold:() => () => {},
        close:() => controller.abort(),
      }
    },
  }
  const client = new RpcClient({channel})
  try {
    await client.connect()
    controllers[0]!.abort()
    await vi.waitFor(() => expect(client.connected).toBe(false))
    await client.reconnect()
    expect(connects).toBe(2)
    expect(closed).toBe(0)
  } finally {client.close()}
  expect(closed).toBe(1)
  expect(controllers[1]!.signal.aborted).toBe(true)
})

it('aborts an unfinished connect when the client closes', async () => {
  let signal: AbortSignal | undefined, closed = 0
  const channel: RpcChannel = {
    connect:options => {
      signal = options.signal
      return new Promise((_resolve, reject) => options.signal.addEventListener('abort', () => reject(options.signal.reason), {once:true}))
    },
    close:() => {closed++},
  }
  const client = new RpcClient({channel})
  const opening = client.connect()
  client.close()
  await expect(opening).rejects.toThrow()
  expect(signal?.aborted).toBe(true)
  expect(closed).toBe(1)
})

it.each([
  {name:'default', budget:20000},
  {name:'explicit', budget:1234, timeoutMs:1234},
])('applies the $name connect budget to a custom channel', async ({budget, timeoutMs}) => {
  vi.useFakeTimers()
  let attempt: AbortSignal | undefined
  const channel: RpcChannel = {
    connect: ({signal}) => {
      attempt = signal
      return new Promise((_resolve, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), {once:true})
      })
    },
    close: () => {},
  }
  const client = new RpcClient({channel})
  try {
    const opening = client.connect(timeoutMs === undefined ? {} : {timeoutMs})
      .then(() => undefined, error => error)
    await vi.advanceTimersByTimeAsync(budget - 1)
    expect(attempt?.aborted).toBe(false)
    await vi.advanceTimersByTimeAsync(1)
    expect(attempt?.reason).toBeInstanceOf(TimeoutError)
    expect(await opening).toBe(attempt?.reason)
    expect(client.connected).toBe(false)
  } finally {
    client.close()
    vi.useRealTimers()
  }
})
