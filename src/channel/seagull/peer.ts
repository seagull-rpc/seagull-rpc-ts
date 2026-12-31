import type { SeagullTransportConfig } from './config.js'
import type { ChannelStream } from '../index.js'
import { webRTCPeer } from './internal/peer.js'
import type { PeerDriver } from './internal/peer.js'
import type { FrameChannel } from './internal/transport.js'
import { protectPeer } from './internal/protection.js'
import { WireCodec } from '../../wire.js'
import { Channel } from './internal/lane.js'
import { waitFor } from '../../wait.js'
import { checkSignal, ConnectionError } from '../../errors.js'

export interface ChannelPeerDriver {
  readonly id: string
  dial(signal: AbortSignal, lifetime: AbortSignal, exchange: (offer: Uint8Array) => Promise<{answer: Uint8Array; key: Uint8Array; noCompression: boolean}>): Promise<ChannelStream>
  accept(signal: AbortSignal, lifetime: AbortSignal, offer: Uint8Array, noCompression: boolean): Promise<{answer: Uint8Array; key: Uint8Array; ready: Promise<ChannelStream>}>
}

async function secure(config: SeagullTransportConfig, socket: FrameChannel, key: Uint8Array, client: boolean, signal: AbortSignal, disabled: boolean): Promise<ChannelStream> {
  const close = () => socket.close()
  signal.addEventListener('abort', close, {once:true})
  socket.signal.addEventListener('abort', () => signal.removeEventListener('abort', close), {once:true})
  let frames: Awaited<ReturnType<typeof protectPeer>> | undefined
  try {
    checkSignal(signal)
    frames = await protectPeer(config, key, client, signal)
    const wire = await WireCodec.forChannel(signal, config.wasmURL, !disabled && config.compression !== 'off', undefined, {serializer:config.serializer, compressor:config.compressor})
    if (socket.signal.aborted || signal.aborted) { wire.close(); throw new ConnectionError() }
    const lane = new Channel(undefined, socket, wire, frames)
    frames = undefined
    return {signal:socket.signal, send:message => lane.send(message), receive:() => lane.read(), close}
  } catch (error) {close(); throw error}
  finally {frames?.close?.(); key.fill(0)}
}

function adapt(config: SeagullTransportConfig, driver: PeerDriver): ChannelPeerDriver {
  return {
    id:driver.id,
    async dial(signal, lifetime, exchange) {
      let key: Uint8Array | undefined, disabled = false
      const socket = await driver.dial(signal, async offer => {
        const reply = await exchange(offer)
        key = Uint8Array.from(reply.key); reply.key.fill(0); disabled = reply.noCompression
        return reply.answer
      })
      if (!key || key.length !== 32) {socket.close(); throw new Error('Missing peer key')}
      return secure(config, socket, key, true, lifetime, disabled)
    },
    async accept(signal, lifetime, offer, noCompression) {
      const accepted = await driver.accept(signal, offer)
      const key = crypto.getRandomValues(new Uint8Array(32))
      const responseKey = key.slice()
      const ready = (async () => {
        try {
          const pending = accepted.ready
          let socket: FrameChannel
          try { socket = await waitFor(pending, signal) }
          catch (error) {void pending.then(value => value.close(), () => {}); throw error}
          return await secure(config, socket, key, false, lifetime, noCompression)
        } finally {key.fill(0)}
      })()
      void ready.catch(() => {})
      return {answer:accepted.answer, key:responseKey, ready}
    },
  }
}

export function seagullPeerDrivers(config: SeagullTransportConfig): readonly ChannelPeerDriver[] {
  if (config.protection && !config.protection.peer) return []
  const drivers = config.peerDrivers ?? (config.enableWebRTC !== false && typeof RTCPeerConnection !== 'undefined' ? [webRTCPeer(config.iceServers)] : [])
  return drivers.map(driver => adapt(config, driver))
}
