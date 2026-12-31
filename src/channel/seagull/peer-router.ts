import type { SeagullTransportConfig } from './config.js'
import { CONTROL_PREFIX } from '../../protocol.js'
import { record } from '../../bytes.js'
import { ConnectionError, checkSignal } from '../../errors.js'
import { waitFor } from '../../wait.js'
import type { CallOptions } from '../../client.js'
import type { ChannelPeer, ChannelStream } from '../index.js'
import type { Control, Lease } from '../../streams.js'
import type { ChannelPeerDriver } from './peer.js'

const prefix = (CONTROL_PREFIX + 'driver.peer.')
function bytes(value: unknown, max = 16384): Uint8Array {
  if (!(value instanceof Uint8Array) || !value.length || value.length > max) throw new Error('Invalid peer negotiation')
  return value
}

/** Direct and relayed peer routes are part of the Seagull channel. */
export class SeagullPeerRouter {
  private count = 0
  constructor(
    private config: SeagullTransportConfig,
    private id: string,
    private parent: AbortSignal,
    private call: Control,
    private acquire: (options: CallOptions) => Promise<Lease>,
    private active: () => string,
    private drivers: readonly ChannelPeerDriver[],
    private deliver: (stream: ChannelStream) => void,
  ) {}
  private available(): readonly ChannelPeerDriver[] {
    const active = this.active()
    return active === 'ws' ? [] : this.drivers.filter(driver => driver.id === active)
  }
  private claim(): () => void {
    if (this.count >= Math.min(8, this.config.maxStreamConnections ?? 8)) throw new Error('Peer stream limit reached')
    this.count++
    let used = true
    return () => {if (used) {used = false; this.count--}}
  }
  private invitation(value: unknown): {ID:string; Method:string} {
    const args = record(value), {ID, Method} = args
    if (typeof ID !== 'string' || !ID || ID === this.id || ID.length > 128 || typeof Method !== 'string' || !Method || Method.length > 1024) throw new Error('Invalid peer invitation')
    return {ID, Method}
  }
  private wrap(lease: Lease, peer: ChannelPeer, free: () => void): ChannelStream {
    let closed = false
    const close = () => {if (!closed) {closed = true; free(); lease.release(false)}}
    lease.lane.socket.signal.addEventListener('abort', close, {once:true})
    return {peer, signal:lease.lane.socket.signal, send:message => lease.lane.send(message), receive:() => lease.lane.read(), close}
  }
  private lease(channel: ChannelStream): Lease {
    return {lane:{socket:{signal:channel.signal}, send:message => channel.send(message), read:() => channel.receive()}, release:reuse => channel.close(reuse)}
  }
  async control(method: string, value: unknown): Promise<unknown> {
    const invitation = this.invitation(value)
    if (method === prefix + 'check') return {Drivers:this.available().map(driver => driver.id)}
    const args = record(value), selected = this.available().find(driver => driver.id === args.Driver)
    if (method !== prefix + 'accept' || !selected) throw new Error('Unknown peer driver')
    const free = this.claim(), setup = AbortSignal.any([this.parent, AbortSignal.timeout(12000)])
    try {
      const {answer, key, ready} = await selected.accept(setup, this.parent, bytes(args.Offer), args.NoCompression === true)
      void ready.then(async channel => {
        if (this.active() !== selected.id) {channel.close(); free(); return}
        const lease = this.lease(channel)
        try {
          await lease.lane.send({fn:prefix+'connected', error:null})
          this.deliver(this.wrap(lease, {id:invitation.ID, method:invitation.Method, route:selected.id}, free))
        } catch (error) {lease.release(false); free(); throw error}
      }).catch(() => free())
      return {Answer:bytes(answer), Key:key}
    } catch (error) {free(); throw error}
  }
  async incoming(lease: Lease, value: unknown): Promise<void> {
    const invitation = this.invitation(value), free = this.claim()
    try {
      await lease.lane.send({fn:prefix+'connected', error:null})
      this.deliver(this.wrap(lease, {id:invitation.ID, method:invitation.Method, route:'relay'}, free))
    } catch (error) {lease.release(false); free(); throw error}
  }
  private async direct(driver: ChannelPeerDriver, p: {ID:string; Method:string}, setup: AbortSignal, signal: AbortSignal): Promise<Lease> {
    const channel = await driver.dial(setup, signal, async offer => {
      const reply = record(await this.call(prefix+'offer', {...p, Driver:driver.id, Offer:bytes(offer)}, {signal:setup}))
      const key = bytes(reply.Key, 32)
      if (key.length !== 32) throw new Error('Missing peer key')
      return {answer:bytes(reply.Answer), key, noCompression:reply.NoCompression === true}
    })
    const lease = this.lease(channel)
    try {
      if ((await waitFor(lease.lane.read(), setup)).fn !== prefix+'connected') throw new Error('Peer not ready')
      if (this.active() !== driver.id) throw new ConnectionError('Peer transport changed')
      return lease
    } catch (error) {lease.release(false); throw error}
  }
  async open(ID: string, Method: string, signal: AbortSignal): Promise<ChannelStream> {
    if (!ID || ID === this.id || ID.length > 128) throw new Error('Invalid destination')
    const free = this.claim(), p = {ID, Method}
    let lease: Lease | undefined, route = 'relay'
    try {
      const plan = record(await this.call(prefix+'plan', {...p, Drivers:this.available().map(driver => driver.id)}, {signal}))
      if (!Array.isArray(plan.Drivers) || plan.Drivers.length > 16) throw new Error('Invalid peer plan')
      const setup = AbortSignal.any([signal, AbortSignal.timeout(this.config.peerTimeoutMs ?? 8000)])
      for (const id of plan.Drivers) {
        const driver = this.available().find(candidate => candidate.id === id)
        if (!driver || setup.aborted) continue
        try {lease = await this.direct(driver, p, setup, signal); route = driver.id; break}
        catch {checkSignal(signal)}
      }
      if (!lease) {
        lease = await this.acquire({signal})
        await lease.lane.send({id:1n, fn:prefix+'relay', args:p, error:null})
        if ((await waitFor(lease.lane.read(), signal, 20000)).fn !== prefix+'connected') throw new Error('Peer not ready')
      }
      return this.wrap(lease, {id:ID, method:Method, route}, free)
    } catch (error) {lease?.release(false); free(); throw error}
  }
}
export const peerPrefix = prefix
