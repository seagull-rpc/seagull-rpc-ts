import { afterEach, describe, expect, it, vi } from 'vitest'
import { RTCFrames, answerWebRTC } from '../src/channel/seagull/internal/webrtc.js'
import { ConnectionError } from '../src/errors.js'

afterEach(() => vi.useRealTimers())

function fakeChannel() {
  const events = new Map<string, Set<EventListener>>()
  const outgoing: Uint8Array[] = []
  let closed = false
  const channel = {
    readyState: 'open',
    binaryType: 'arraybuffer',
    bufferedAmount: 0,
    bufferedAmountLowThreshold: 0,
    addEventListener(type: string, handler: EventListener) {
      if (!events.has(type)) events.set(type, new Set())
      events.get(type)!.add(handler)
    },
    removeEventListener(type: string, handler: EventListener) { events.get(type)?.delete(handler) },
    send(data: Uint8Array) { outgoing.push(Uint8Array.from(data)) },
    close() { closed = true },
  } as unknown as RTCDataChannel
  const peer = Object.assign(new EventTarget(), {
    connectionState: 'connected', iceConnectionState: 'connected',
    close() { closed = true },
  }) as unknown as RTCPeerConnection
  const state = (connectionState: RTCPeerConnectionState, iceConnectionState: RTCIceConnectionState) => {
    Object.assign(peer, {connectionState, iceConnectionState})
    peer.dispatchEvent(new Event('connectionstatechange'))
    peer.dispatchEvent(new Event('iceconnectionstatechange'))
  }
  const event = (type: string) => {
    for (const handler of events.get(type) ?? []) handler(new Event(type))
  }
  const emit = (data: Uint8Array) => {
    const array = Uint8Array.from(data)
    for (const handler of events.get('message') ?? []) handler({ data: array.buffer } as MessageEvent)
  }
  return { channel, peer, outgoing, emit, event, state,
    listeners: () => [...events.values()].reduce((sum, handlers) => sum + handlers.size, 0),
    get closed() { return closed } }
}

describe('Seagull ordered WebRTC frame transport', () => {
  it('reassembles a large frame split into many SCTP chunks', async () => {
    const fake = fakeChannel(), transport = new RTCFrames(fake.peer, fake.channel)
    const payload = Uint8Array.from({length: 200_000}, (_, index) => index % 251)
    const packet = new Uint8Array(5 + payload.length)
    new DataView(packet.buffer).setUint32(0, payload.length)
    packet[4] = 2; packet.set(payload, 5)
    const reading = transport.read()
    for (let offset = 0; offset < packet.length; offset += 1300) fake.emit(packet.slice(offset, offset + 1300))
    const received = await reading
    expect(received).toEqual(payload)
    transport.close()
    expect(fake.closed).toBe(true)
  })

  it('splits outgoing frames without changing Go stream framing', async () => {
    const fake = fakeChannel(), transport = new RTCFrames(fake.peer, fake.channel)
    const payload = Uint8Array.from({length: 70_000}, (_, index) => index % 199)
    await transport.send(payload)
    expect(fake.outgoing.length).toBeGreaterThan(1)
    expect(fake.outgoing.every(chunk => chunk.length <= 16_384)).toBe(true)
    const written = new Uint8Array(fake.outgoing.reduce((n, x) => n + x.length, 0))
    let offset = 0
    for (const chunk of fake.outgoing) { written.set(chunk, offset); offset += chunk.length }
    expect(new DataView(written.buffer).getUint32(0)).toBe(payload.length)
    expect(written[4]).toBe(2)
    expect(written.slice(5)).toEqual(payload)
    transport.close()
  })
})


describe('WebRTC carrier lifecycle', () => {
  it.each([
    ['failed', 'connected'], ['connected', 'failed'], ['closed', 'connected'], ['connected', 'closed'],
  ] as const)('rejects a pending read when peer=%s ICE=%s while DataChannel stays open', async (pc, ice) => {
    const fake = fakeChannel(), transport = new RTCFrames(fake.peer, fake.channel)
    const reading = transport.read().catch(error => error)
    fake.state(pc, ice)
    expect(transport.signal.aborted).toBe(true)
    expect(await reading).toBeInstanceOf(ConnectionError)
    expect(fake.closed).toBe(true)
    transport.close()
  })

  it('allows transient disconnect and checking, but bounds a repeated disconnect', async () => {
    vi.useFakeTimers()
    const fake = fakeChannel(), transport = new RTCFrames(fake.peer, fake.channel)
    try {
      fake.state('disconnected', 'disconnected')
      await vi.advanceTimersByTimeAsync(4000)
      fake.state('connected', 'completed')
      await vi.advanceTimersByTimeAsync(6000)
      expect(transport.signal.aborted).toBe(false)
      fake.state('connecting', 'checking')
      await vi.advanceTimersByTimeAsync(6000)
      expect(transport.signal.aborted).toBe(false)
      fake.state('disconnected', 'disconnected')
      await vi.advanceTimersByTimeAsync(3000)
      fake.peer.dispatchEvent(new Event('iceconnectionstatechange'))
      await vi.advanceTimersByTimeAsync(2000)
      expect(transport.signal.reason).toBeInstanceOf(ConnectionError)
      expect(transport.signal.aborted).toBe(true)
      expect(vi.getTimerCount()).toBe(0)
    } finally {transport.close()}
  })

  it('aborts blocked send and read once, preserving failure and removing listeners', async () => {
    vi.useFakeTimers()
    const fake = fakeChannel(), transport = new RTCFrames(fake.peer, fake.channel)
    Object.assign(fake.channel, {bufferedAmount: 256 * 1024})
    let aborts = 0
    transport.signal.addEventListener('abort', () => aborts++)
    const reading = transport.read().catch(error => error)
    const sending = transport.send(new Uint8Array([1])).catch(error => error)
    fake.state('failed', 'failed')
    expect(transport.signal.aborted).toBe(true)
    const reason = transport.signal.reason as unknown
    expect(await reading).toBe(reason)
    expect(await sending).toBe(reason)
    fake.event('error'); fake.event('close')
    transport.close(new Error('late error'))
    fake.state('connected', 'completed')
    expect(transport.signal.reason).toBe(reason)
    expect(aborts).toBe(1)
    expect(fake.listeners()).toBe(0)
    expect(vi.getTimerCount()).toBe(0)
  })
})


describe('WebRTC ICE configuration', () => {
  it('uses the QUIC STUN defaults for an empty list and preserves custom TURN', async () => {
    const offer = new TextEncoder().encode(JSON.stringify({type:'offer', sdp:'test'}))
    const custom = [{urls:'turn:relay.example:3478', username:'user', credential:'test-credential'}]
    const defaults = [{urls:['stun:stun.cloudflare.com:3478', 'stun:stun.l.google.com:19302']}]
    const captured: RTCConfiguration[] = []
    vi.stubGlobal('RTCPeerConnection', class {
      constructor(config: RTCConfiguration) { captured.push(config); throw new Error('stop before ICE gathering') }
    })
    try {
      for (const servers of [[], [], custom]) {
        await expect(answerWebRTC(offer, servers, new AbortController().signal)).rejects.toThrow('stop before ICE gathering')
      }
      expect(captured[0]?.iceServers).toEqual(defaults)
      captured[0]!.iceServers![0]!.urls = 'stun:changed.example:3478'
      expect(captured[1]?.iceServers).toEqual(defaults)
      expect(captured[2]?.iceServers).toEqual(custom)
    } finally { vi.unstubAllGlobals() }
  })
})


describe('Trickle ICE with slow or unreachable STUN', () => {
  const offer = new TextEncoder().encode(JSON.stringify({type:'offer',sdp:'v=0\\r\\n'}))

  it('returns the SDP answer immediately and exchanges ICE candidates before gathering completes', async () => {
    const outgoing: RTCIceCandidateInit[] = []
    const incoming: RTCIceCandidateInit[] = []
    const peers: FakePeer[] = []
    class FakePeer extends EventTarget {
      iceGatheringState = 'gathering' as RTCIceGatheringState
      localDescription: RTCSessionDescriptionInit | null = null
      remoteReady = false
      closed = false
      constructor() {super(); peers.push(this)}
      async setRemoteDescription() {this.remoteReady = true}
      async createAnswer() {return {type:'answer' as const, sdp:'v=0\\r\\n'}}
      async setLocalDescription(answer: RTCSessionDescriptionInit) {this.localDescription = answer}
      async addIceCandidate(candidate: RTCIceCandidateInit) {
        if (!this.remoteReady) throw new Error('remote SDP is not set')
        incoming.push(candidate)
      }
      close() {this.closed = true}
      emitCandidate(candidate: RTCIceCandidateInit) {
        this.dispatchEvent(Object.assign(new Event('icecandidate'), {
          candidate:{toJSON:()=>candidate},
        }))
      }
    }
    vi.stubGlobal('RTCPeerConnection', FakePeer)
    try {
      const result = await answerWebRTC(offer, [], new AbortController().signal,
        candidate => outgoing.push(candidate))
      const peer = peers[0]!
      // The fake STUN never replies and iceGatheringState remains gathering.
      expect(peer.iceGatheringState).toBe('gathering')
      expect(JSON.parse(new TextDecoder().decode(result.answer))).toEqual({
        type:'answer',sdp:'v=0\\r\\n',
      })
      const host = {candidate:'candidate:1 1 udp 1234 192.0.2.1 54321 typ host',
        sdpMid:'0',sdpMLineIndex:0}
      peer.emitCandidate(host)
      expect(outgoing).toEqual([host])
      await result.addRemoteCandidate(host)
      expect(incoming).toEqual([host])
      result.close()
      expect(peer.closed).toBe(true)
    } finally {vi.unstubAllGlobals()}
  })

  it('aborts if remote SDP setup is cancelled, without waiting for STUN', async () => {
    let closed = false
    vi.stubGlobal('RTCPeerConnection', class extends EventTarget {
      async setRemoteDescription() {return new Promise<void>(()=>{})}
      close() {closed = true}
    })
    try {
      const controller = new AbortController()
      const pending = answerWebRTC(offer, [], controller.signal)
      controller.abort(new Error('server cancelled negotiation'))
      await expect(pending).rejects.toThrow('server cancelled negotiation')
      expect(closed).toBe(true)
    } finally {vi.unstubAllGlobals()}
  })
})
