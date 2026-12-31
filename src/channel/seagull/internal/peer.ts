import { RTCFrames } from './webrtc.js'
import type { FrameChannel } from './transport.js'
import { waitFor } from '../../../wait.js'
import { ConnectionError, checkSignal } from '../../../errors.js'
import { utf8 } from '../../../bytes.js'

export interface PeerDriver {
  readonly id: string
  dial(signal: AbortSignal, exchange: (offer: Uint8Array) => Promise<Uint8Array>): Promise<FrameChannel>
  accept(
    signal: AbortSignal,
    offer: Uint8Array,
  ): Promise<{ answer: Uint8Array; ready: Promise<FrameChannel> }>
}

function description(data: Uint8Array, type: RTCSdpType): RTCSessionDescriptionInit {
  if (!data.length || data.length > 16384) throw new Error('Invalid peer SDP length')
  const d = JSON.parse(new TextDecoder().decode(data)) as RTCSessionDescriptionInit
  if (d.type !== type || typeof d.sdp !== 'string') throw new Error('Invalid peer SDP')
  return d
}

async function gather(pc: RTCPeerConnection, local: RTCSessionDescriptionInit, signal: AbortSignal) {
  await waitFor(pc.setLocalDescription(local), signal)
  if (pc.iceGatheringState !== 'complete') {
    let finished = () => {}
    try {
      await waitFor(
        new Promise<void>((resolve) => {
          finished = () => {
            if (pc.iceGatheringState === 'complete') resolve()
          }
          pc.addEventListener('icegatheringstatechange', finished)
          finished()
        }),
        signal,
      )
    } finally {
      pc.removeEventListener('icegatheringstatechange', finished)
    }
  }
  const bytes = utf8(JSON.stringify(pc.localDescription))
  if (bytes.length > 16384) throw new Error('Peer SDP too large')
  return bytes
}

function opened(pc: RTCPeerConnection, signal: AbortSignal, channel?: RTCDataChannel): Promise<FrameChannel> {
  const ready = waitFor(
    new Promise<FrameChannel>((resolve, reject) => {
      const failed = () => reject(new ConnectionError('Peer channel failed'))
      const attach = (dc: RTCDataChannel) => {
        if (
          dc.label !== 'seagull' ||
          !dc.ordered ||
          dc.maxRetransmits !== null ||
          dc.maxPacketLifeTime !== null
        ) {
          dc.close()
          failed()
          return
        }
        const start = () => resolve(new RTCFrames(pc, dc))
        dc.addEventListener('close', failed, { once: true })
        dc.addEventListener('error', failed, { once: true })
        if (dc.readyState === 'open') start()
        else dc.addEventListener('open', start, { once: true })
      }
      if (channel) attach(channel)
      else
        pc.ondatachannel = (event) => {
          pc.ondatachannel = (extra) => extra.channel.close()
          attach(event.channel)
        }
      pc.addEventListener('connectionstatechange', () => {
        if (pc.connectionState === 'failed') failed()
      })
    }),
    signal,
  )
  void ready.catch(() => pc.close())
  return ready
}

// Negotiation travels only over the authenticated session. No external STUN
// or TURN is contacted unless the application supplies it.
export function webRTCPeer(iceServers: RTCIceServer[] = []): PeerDriver {
  return {
    id: 'webrtc',
    async dial(signal, exchange) {
      checkSignal(signal)
      const pc = new RTCPeerConnection({ iceServers })
      try {
        const ready = opened(pc, signal, pc.createDataChannel('seagull', { ordered: true }))
        const offer = await gather(pc, await pc.createOffer(), signal)
        const answer = await exchange(offer)
        await waitFor(pc.setRemoteDescription(description(answer, 'answer')), signal)
        return await ready
      } catch (e) {
        pc.close()
        throw e
      }
    },
    async accept(signal, data) {
      checkSignal(signal)
      const pc = new RTCPeerConnection({ iceServers })
      try {
        const ready = opened(pc, signal)
        await waitFor(pc.setRemoteDescription(description(data, 'offer')), signal)
        return { answer: await gather(pc, await pc.createAnswer(), signal), ready }
      } catch (e) {
        pc.close()
        throw e
      }
    },
  }
}
