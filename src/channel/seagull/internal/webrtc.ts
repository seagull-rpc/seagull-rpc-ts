export type { FrameChannel } from './transport.js'
import { HANDSHAKE_LIMIT, MESSAGE_LIMIT, utf8 } from '../../../bytes.js'
import { ConnectionError, checkSignal, asError } from '../../../errors.js'
import { waitFor } from '../../../wait.js'
import type { Frame } from './socket.js'

import type { FrameChannel, ChannelDriver } from './transport.js'

export interface RTCServerCandidate {
  address: string
  port?: number
  type?: string
}

/** The selected ICE remote candidate, not SDP guesses or the webpage hostname. */
const MAX_CARRIER = MESSAGE_LIMIT + 257
const CHUNK = 16 * 1024
const MAX_BUFFERED = 256 * 1024
// A brief ICE interruption can recover after a route change.
const DISCONNECTED_GRACE_MS = 5000

/** Reliable ordered SCTP chunks carry the same five-byte framing as Go transport.NewStream. */
export class RTCFrames implements FrameChannel {
  readonly signal: AbortSignal
  private readonly controller = new AbortController()
  private header = new Uint8Array(5)
  private headerUsed = 0
  private payload: Uint8Array<ArrayBuffer> | undefined
  private payloadUsed = 0
  private kind = 0
  private inbox: Frame[] = []
  private inboxBytes = 0
  private waiting: { resolve: (frame: Frame) => void; reject: (reason: unknown) => void } | undefined
  private readonly decoder = new TextDecoder('utf-8', { fatal: true })
  private readonly onMessage = (event: MessageEvent<ArrayBuffer>) => {
    if (this.signal.aborted) return
    if (!(event.data instanceof ArrayBuffer)) { this.close(new ConnectionError('Invalid WebRTC chunk')); return }
    const incoming = new Uint8Array(event.data)
    if (incoming.length > CHUNK) { this.close(new ConnectionError('WebRTC chunk exceeds limit')); return }
    try {
      let offset = 0
      while (offset < incoming.length) {
        if (!this.payload) {
          const take = Math.min(5 - this.headerUsed, incoming.length - offset)
          this.header.set(incoming.subarray(offset, offset + take), this.headerUsed)
          this.headerUsed += take; offset += take
          if (this.headerUsed !== 5) continue
          const length = new DataView(this.header.buffer).getUint32(0)
          this.kind = this.header[4]!
          this.headerUsed = 0
          if (!length || length > MAX_CARRIER || (this.kind !== 1 && this.kind !== 2) ||
              (this.kind === 1 && length > HANDSHAKE_LIMIT) || this.inboxBytes + length > MAX_CARRIER) {
            throw new Error('Invalid WebRTC frame header')
          }
          this.payload = new Uint8Array(length)
          this.payloadUsed = 0
        }
        const payload = this.payload
        const take = Math.min(payload.length - this.payloadUsed, incoming.length - offset)
        payload.set(incoming.subarray(offset, offset + take), this.payloadUsed)
        this.payloadUsed += take; offset += take
        if (this.payloadUsed !== payload.length) continue
        const frame: Frame = this.kind === 1 ? this.decoder.decode(payload) : payload
        this.payload = undefined; this.payloadUsed = 0
        if (this.waiting) { const { resolve } = this.waiting; this.waiting = undefined; resolve(frame) }
        else {
          if (this.inbox.length >= 64) throw new Error('WebRTC inbox limit exceeded')
          this.inbox.push(frame); this.inboxBytes += payload.length
        }
      }
    } catch (e) { this.close(e instanceof Error ? e : new ConnectionError()) }
  }
  private readonly onClose = () => this.close(new ConnectionError('The WebRTC channel is closed'))
  private disconnectedTimer: ReturnType<typeof setTimeout> | undefined
  private readonly onState = () => {
    if (this.signal.aborted) return
    const pc = this.pc.connectionState, ice = this.pc.iceConnectionState
    if (pc === 'failed' || pc === 'closed' || ice === 'failed' || ice === 'closed') {
      this.close(new ConnectionError(`WebRTC connection lost: peer=${pc}, ICE=${ice}`))
    } else if (pc === 'disconnected' || ice === 'disconnected') {
      // Repeated events do not extend the recovery deadline.
      this.disconnectedTimer ??= setTimeout(() => {
        this.close(new ConnectionError('WebRTC did not recover ICE within 5 seconds'))
      }, DISCONNECTED_GRACE_MS)
    } else if (pc === 'connected' || ice === 'connected' || ice === 'completed') {
      clearTimeout(this.disconnectedTimer); this.disconnectedTimer = undefined
    }
  }
  constructor(private readonly pc: RTCPeerConnection, private readonly channel: RTCDataChannel, private readonly ownsPeer=true) {
    this.signal = this.controller.signal
    channel.binaryType = 'arraybuffer'
    channel.bufferedAmountLowThreshold = MAX_BUFFERED / 2
    channel.addEventListener('message', this.onMessage as EventListener)
    channel.addEventListener('close', this.onClose)
    channel.addEventListener('error', this.onClose)
    pc.addEventListener('connectionstatechange', this.onState)
    pc.addEventListener('iceconnectionstatechange', this.onState)
    this.onState()
  }
  async openBuffer(signal:AbortSignal):Promise<FrameChannel>{
    checkSignal(this.signal)
    const dc=this.pc.createDataChannel('seagull.stream/1',{ordered:true})
    try{
      await waitFor(new Promise<void>((resolve,reject)=>{
        dc.addEventListener('open',()=>resolve(),{once:true})
        dc.addEventListener('close',()=>reject(new ConnectionError()),{once:true})
        dc.addEventListener('error',()=>reject(new ConnectionError()),{once:true})
      }),signal,8000)
      return new RTCFrames(this.pc,dc,false)
    }catch(e){dc.close();throw e}
  }
  onBuffer(accept:(channel:FrameChannel)=>void):void{
    this.pc.ondatachannel=event=>{
      const dc=event.channel
      if(dc.label!=='seagull.stream/1'||!dc.ordered||dc.maxPacketLifeTime!==null||dc.maxRetransmits!==null){dc.close();return}
      const start=()=>accept(new RTCFrames(this.pc,dc,false))
      if(dc.readyState==='open')start()
      else dc.addEventListener('open',start,{once:true})
    }
  }
  async selectedRemoteCandidate(): Promise<RTCServerCandidate | undefined> {
    if (this.signal.aborted) return undefined
    const stats = await this.pc.getStats()
    type Pair = RTCStats & { remoteCandidateId?: string; selected?: boolean; nominated?: boolean; state?: string }
    type Transport = RTCStats & { selectedCandidatePairId?: string }
    type Candidate = RTCStats & { address?: string; ip?: string; port?: number; candidateType?: string }
    let pair: Pair | undefined
    for (const report of stats.values()) {
      const current = report as Transport
      if (current.type === 'transport' && current.selectedCandidatePairId) {
        pair = stats.get(current.selectedCandidatePairId) as Pair | undefined
        if (pair) break
      }
    }
    if (!pair) {
      for (const report of stats.values()) {
        const candidate = report as Pair
        if (candidate.type === 'candidate-pair' && candidate.state === 'succeeded' &&
            (candidate.selected === true || candidate.nominated === true)) {
          pair = candidate
          break
        }
      }
    }
    if (!pair?.remoteCandidateId) return undefined
    const remote = stats.get(pair.remoteCandidateId) as Candidate | undefined
    if (!remote || remote.type !== 'remote-candidate') return undefined
    const address = remote.address || remote.ip
    if (!address) return undefined
    return {
      address,
      ...(Number.isInteger(remote.port) ? {port: remote.port} : {}),
      ...(remote.candidateType ? {type: remote.candidateType} : {}),
    }
  }
  read(): Promise<Frame> {
    checkSignal(this.signal)
    const frame = this.inbox.shift()
    if (frame !== undefined) {
      this.inboxBytes -= typeof frame === 'string' ? utf8(frame).length : frame.length
      return Promise.resolve(frame)
    }
    if (this.waiting) return Promise.reject(new ConnectionError('Parallel WebRTC reader'))
    return new Promise((resolve, reject) => { this.waiting = { resolve, reject } })
  }
  async send(frame: string | Uint8Array): Promise<void> {
    checkSignal(this.signal)
    const payload = typeof frame === 'string' ? utf8(frame) : frame
    if (payload.length === 0 || payload.length > MAX_CARRIER || (typeof frame === 'string' && payload.length > HANDSHAKE_LIMIT)) throw new ConnectionError('Invalid WebRTC frame size')
    const bytes = new Uint8Array(5 + payload.length)
    new DataView(bytes.buffer).setUint32(0, payload.length)
    bytes[4] = typeof frame === 'string' ? 1 : 2
    bytes.set(payload, 5)
    for (let offset = 0; offset < bytes.length; offset += CHUNK) {
      while (this.channel.bufferedAmount >= MAX_BUFFERED) {
        let cleanup = () => {}
        try { await waitFor(new Promise<void>((resolve, reject) => {
          const onLow = () => { cleanup(); resolve() }
          const onClose = () => { cleanup(); reject(new ConnectionError('WebRTC closed during send')) }
          cleanup = () => {
            this.channel.removeEventListener('bufferedamountlow', onLow)
            this.channel.removeEventListener('close', onClose)
          }
          this.channel.addEventListener('bufferedamountlow', onLow)
          this.channel.addEventListener('close', onClose)
          if (this.channel.bufferedAmount < MAX_BUFFERED) onLow()
        }), this.signal, 30000) } finally { cleanup() }
      }
      checkSignal(this.signal)
      if (this.channel.readyState !== 'open') throw new ConnectionError('WebRTC channel not open')
      const slice = bytes.slice(offset, offset + CHUNK)
      this.channel.send(slice)
    }
  }
  close(error: Error = new ConnectionError()): void {
    if (this.signal.aborted) return
    clearTimeout(this.disconnectedTimer); this.disconnectedTimer = undefined
    this.pc.removeEventListener('connectionstatechange', this.onState)
    this.pc.removeEventListener('iceconnectionstatechange', this.onState)
    this.controller.abort(error)
    this.waiting?.reject(error); this.waiting = undefined
    this.inbox = []; this.payload = undefined; this.headerUsed = 0; this.inboxBytes = 0
    this.channel.removeEventListener('message', this.onMessage as EventListener)
    this.channel.removeEventListener('close', this.onClose)
    this.channel.removeEventListener('error', this.onClose)
    this.channel.close(); if(this.ownsPeer)this.pc.close()
  }
}

/** SDP is signaled through Seagull, never through a separate unauthenticated HTTP API. */
export async function answerWebRTC(
  offerJSON: Uint8Array, iceServers: RTCIceServer[], signal: AbortSignal,
  onLocalCandidate?: (candidate: RTCIceCandidateInit) => void,
): Promise<{
  answer: Uint8Array
  ready: Promise<RTCFrames>
  close: () => void
  addRemoteCandidate: (candidate: RTCIceCandidateInit) => Promise<void>
}> {
  checkSignal(signal)
  if (typeof RTCPeerConnection === 'undefined' || offerJSON.length > HANDSHAKE_LIMIT) throw new ConnectionError('WebRTC unavailable')
  const offer = JSON.parse(new TextDecoder().decode(offerJSON)) as RTCSessionDescriptionInit
  if (offer.type !== 'offer' || typeof offer.sdp !== 'string') throw new ConnectionError('Invalid WebRTC SDP offer')
  // As with QUIC/ICE, a custom list replaces the defaults. An empty list uses both default STUN servers.
  const pc = new RTCPeerConnection({ iceServers: iceServers.length ? iceServers : [{urls:[
    'stun:stun.cloudflare.com:3478',
    'stun:stun.l.google.com:19302',
  ]}] })
  let done = false
  const close = () => { done = true; pc.close() }
  // Candidates must be delivered to a remote description in order.
  let candidateQueue = Promise.resolve()
  const addRemoteCandidate = (candidate: RTCIceCandidateInit): Promise<void> => {
    candidateQueue = candidateQueue.then(async () => {
      if (done || signal.aborted) return
      await pc.addIceCandidate(candidate)
    })
    return candidateQueue
  }
  pc.addEventListener('icecandidate', event => {
    if (done || signal.aborted || !onLocalCandidate) return
    if (!event.candidate) return // null is only the legacy end-of-gathering marker
    try {onLocalCandidate(event.candidate.toJSON())}
    catch {close()}
  })
  const received = new Promise<RTCDataChannel>((resolve, reject) => {
    pc.ondatachannel = event => {
      const channel = event.channel
      if (channel.label !== 'seagull' || !channel.ordered) { channel.close(); reject(new ConnectionError('Unexpected WebRTC data channel')); return }
      resolve(channel)
    }
  })
  // The ready Promise is observed immediately so early ICE failures cannot leak rejections.
  const ready = received.then(channel => new Promise<RTCFrames>((resolve, reject) => {
    if (done) { reject(new ConnectionError()); return }
    const opened = () => { cleanup(); resolve(new RTCFrames(pc, channel)) }
    const closed = () => { cleanup(); reject(new ConnectionError('WebRTC channel did not open')) }
    const cleanup = () => {
      channel.removeEventListener('open', opened); channel.removeEventListener('close', closed)
    }
    channel.addEventListener('open', opened); channel.addEventListener('close', closed)
    if (channel.readyState === 'open') opened()
  }))
  void ready.catch(() => {})
  let stage = 'remote_description'
  try {
    await waitFor(pc.setRemoteDescription(offer), signal)
    stage = 'sdp_answer'
    const answer = await waitFor(pc.createAnswer(), signal)
    stage = 'local_description'
    // setLocalDescription starts ICE gathering, but Trickle ICE signals every
    // candidate asynchronously via onLocalCandidate. Never wait for a slow
    // or unreachable STUN server before returning SDP to the Go offerer.
    await waitFor(pc.setLocalDescription(answer), signal)
    checkSignal(signal)
    const description = pc.localDescription ?? answer
    const encoded = utf8(JSON.stringify(description))
    if (encoded.length > HANDSHAKE_LIMIT) throw new ConnectionError('WebRTC SDP answer exceeds control limit')
    return {answer: encoded, ready, close, addRemoteCandidate}
  } catch (error) {
    close()
    throw new ConnectionError(`WebRTC ${stage}: ${asError(error).message}`)
  }
}

/** The standard adapter accepts server-initiated WebRTC migration. */
export function webRTCChannel(iceServers: RTCIceServer[] = []): ChannelDriver {
  return {id: 'webrtc', async accept(signal, signaler) {
    const offer = await signaler.receive(signal)
    let close = () => {}
    const answer = await answerWebRTC(offer, iceServers, signal, candidate => {
      void signaler.sendCandidate(utf8(JSON.stringify(candidate))).catch(() => close())
    })
    close = answer.close
    const aborted = () => answer.close()
    signal.addEventListener('abort', aborted, {once:true})
    void (async () => {
      try {
        while (!signal.aborted) {
          const data = await signaler.receiveCandidate(signal)
          const parsed: unknown = JSON.parse(new TextDecoder('utf-8', {fatal:true}).decode(data))
          if (typeof parsed !== 'object' || parsed === null || !('candidate' in parsed) || typeof parsed.candidate !== 'string' || !parsed.candidate.startsWith('candidate:')) throw new Error('Invalid ICE candidate')
          await answer.addRemoteCandidate(parsed as RTCIceCandidateInit)
        }
      } catch { if (!signal.aborted) answer.close() }
    })()
    try { await signaler.send(answer.answer); return await waitFor(answer.ready, signal) }
    catch (error) { answer.close(); throw error }
    finally { signal.removeEventListener('abort', aborted) }
  }}
}
