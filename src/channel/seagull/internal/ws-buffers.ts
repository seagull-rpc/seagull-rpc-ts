import { CONTROL_PREFIX } from '../../../protocol.js'
import { record } from '../../../bytes.js'
import { waitFor } from '../../../wait.js'
import type { BufferDriver, BufferHost, FrameChannel } from './transport.js'

const prefix = (CONTROL_PREFIX + 'driver.ws.')

/** WS owns reservation, reverse requests, idle trimming and attach. */
export function wsBuffers(host: BufferHost, bootstrap: (signal: AbortSignal) => Promise<FrameChannel>): BufferDriver {
  return {
    async open(signal, proof) {
      const value = record(proof ?? await host.call(prefix + 'reserve', {}, {signal}))
      if (value.SessionID !== host.sessionID || typeof value.Ticket !== 'string' || !/^[a-f0-9]{64}$/.test(value.Ticket)) {
        throw new Error('Invalid driver ticket')
      }
      const opening = bootstrap(signal)
      let socket: FrameChannel
      try { socket = await waitFor(opening, signal, 8000) }
      catch (error) { void opening.then(channel => channel.close(), () => {}); throw error }
      return {
        socket,
        async attach(lane, attachSignal) {
          await lane.sendBootstrap({fn:(CONTROL_PREFIX + 'driver.attach'), args:value, error:null})
          const ack = await waitFor(lane.read(), attachSignal, 8000)
          if (ack.fn !== (CONTROL_PREFIX + 'driver.attached')) throw new Error('Driver attach rejected')
        },
      }
    },
    control(method, args) {
      if (method === prefix + 'open') return host.reverse(args).then(() => ({}))
      if (method === prefix + 'trim') return Promise.resolve(host.trim())
      return undefined
    },
  }
}
