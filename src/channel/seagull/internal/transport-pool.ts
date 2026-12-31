import type { SeagullTransportConfig } from '../config.js'
import type { CallOptions } from '../../../client.js'
import { checkSignal, ConnectionError } from '../../../errors.js'
import { protect } from './protection.js'
import type { ProtectedChannel } from './protection.js'
import { waitFor } from '../../../wait.js'
import type { BufferDriver, ChannelDriver, FrameChannel } from './transport.js'
import { WireCodec } from '../../../wire.js'
import type { RotationTrust } from './rotation.js'
import { Channel } from './lane.js'
import type { Control, Lease } from '../../../streams.js'

/** Owns physical buffer channels and their lifecycle for one logical session. */
export class TransportPool {
  private idle = new Map<Channel, ReturnType<typeof setTimeout>>()
  private leased = 0
  private provider: BufferDriver | undefined

  constructor(
    private config: SeagullTransportConfig,
    sessionID: string,
    private parent: AbortSignal,
    call: Control,
    private current: () => FrameChannel,
    private dictionary: () => Uint8Array | undefined,
    private trust: RotationTrust | undefined,
    private incoming: (proof: unknown, channel?: FrameChannel) => Promise<void>,
    private cancelStream: ((id: bigint) => void) | undefined,
    driver: ChannelDriver,
    ready: Record<string, unknown>,
  ) {
    this.provider = driver.buffers?.(ready, {
      sessionID,
      call: (method, args, options) => call(method, args, options),
      reverse: proof => this.incoming(proof),
      trim: () => this.trim(),
    })
    parent.addEventListener('abort', () => {
      for (const [lane, timer] of this.idle) { clearTimeout(timer); lane.socket.close() }
      this.idle.clear()
    }, {once:true})
  }

  get available(): boolean { return !!this.provider || !!this.current().openBuffer }

  control(method: string, args: unknown): Promise<unknown> | undefined {
    return this.provider?.control(method, args)
  }

  bind(socket: FrameChannel): void {
    socket.onBuffer?.(inbound => {
      void this.incoming(undefined, inbound).catch(() => inbound.close())
    })
  }

  private trim(): {Freed: boolean} {
    for (const [lane, timer] of this.idle) {
      if (lane.parent) continue
      clearTimeout(timer); this.idle.delete(lane); lane.socket.close()
      return {Freed:true}
    }
    return {Freed:false}
  }

  private async dial(signal: AbortSignal, native?: FrameChannel, inbound?: FrameChannel, proof?: unknown): Promise<Channel> {
    const config = this.config
    const formats = {serializer:config.serializer, compressor:config.compressor}
    let wire = await WireCodec.forChannel(signal, config.wasmURL, config.compression !== 'off', config.protection ? undefined : this.dictionary(), formats)
    let socket: FrameChannel | undefined
    let protectedChannel: ProtectedChannel | undefined
    try {
      checkSignal(signal)
      let attach: ((lane: Channel, signal: AbortSignal) => Promise<void>) | undefined
      if (inbound) socket = inbound
      else if (native?.openBuffer) {
        const opening = native.openBuffer(signal)
        try { socket = await waitFor(opening, signal, 8000) }
        catch (error) { void opening.then(channel => channel.close(), () => {}); throw error }
      } else {
        if (!this.provider) throw new ConnectionError('The buffered transport is unavailable')
        const opening = this.provider.open(signal, proof)
        let opened: Awaited<typeof opening>
        try { opened = await waitFor(opening, signal, 15000) }
        catch (error) { void opening.then(value => value.socket.close(), () => {}); throw error }
        socket = opened.socket
        attach = opened.attach
      }
      const result = await protect(config, socket, signal, wire.compression.hash, this.trust)
      const frames = protectedChannel = result.frames
      if (result.selected !== wire.compression.hash) {
        wire.close()
        wire = await WireCodec.forChannel(signal, config.wasmURL, config.compression !== 'off', undefined, formats)
      }
      const lane = new Channel(native, socket, wire, frames)
      protectedChannel = undefined
      if (attach) await attach(lane, signal)
      return lane
    } catch (error) {
      socket?.close()
      wire.close()
      throw error
    } finally { protectedChannel?.close?.() }
  }

  async acquire(options: CallOptions, proof?: unknown, inbound?: FrameChannel, streamID?: bigint, reverse = false): Promise<Lease> {
    const signal = options.signal ? AbortSignal.any([this.parent, options.signal]) : this.parent
    checkSignal(signal)
    if (this.leased >= (this.config.maxStreamConnections ?? 8)) throw new Error('Stream limit reached')
    this.leased++
    let lane: Channel | undefined
    try {
      const active = this.current()
      const native = !reverse && !inbound && active.openBuffer ? active : undefined
      if (!reverse && !inbound) {
        for (const [candidate, timer] of this.idle) {
          clearTimeout(timer); this.idle.delete(candidate)
          if (candidate.parent !== native) { candidate.socket.close(); continue }
          if (!candidate.socket.signal.aborted) { lane = candidate; break }
        }
      }
      if (!lane) {
        if (!this.provider && !native && !inbound) throw new ConnectionError('No stream driver')
        const setup = AbortSignal.any([signal, AbortSignal.timeout(15000)])
        lane = await this.dial(setup, native, inbound, proof)
      }
      checkSignal(signal)
    } catch (error) { this.leased--; lane?.socket.close(); throw error }
    const channel = lane
    let active = true
    const abort = () => release(false)
    const release = (reuse: boolean) => {
      if (!active) return
      active = false
      if (!reuse && streamID !== undefined) this.cancelStream?.(streamID)
      this.leased--
      signal.removeEventListener('abort', abort)
      channel.socket.signal.removeEventListener('abort', abort)
      if (reuse && !reverse && !inbound && !channel.socket.signal.aborted && !signal.aborted) {
        this.idle.set(channel, setTimeout(() => { this.idle.delete(channel); channel.socket.close() }, this.config.streamIdleMs ?? 30000))
      } else channel.socket.close()
    }
    signal.addEventListener('abort', abort, {once:true})
    channel.socket.signal.addEventListener('abort', abort, {once:true})
    return {lane:channel, release}
  }
}
