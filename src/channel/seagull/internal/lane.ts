import type { RpcEnvelope } from '../../../protocol.js'
import { RpcError } from '../../../errors.js'
import type { FrameChannel } from './transport.js'
import type { ProtectedChannel } from './protection.js'
import { WireCodec } from '../../../wire.js'

const max = 2 << 20

export class Channel {
  private reading = false
  constructor(
    readonly parent: FrameChannel | undefined,
    readonly socket: FrameChannel,
    readonly wire: WireCodec,
    readonly frames: ProtectedChannel,
  ) {
    socket.signal.addEventListener(
      'abort',
      () => {
        if (!this.reading) wire.close()
        frames.close?.()
      },
      { once: true },
    )
  }
  async send(message: RpcEnvelope): Promise<void> {
    const bytes = this.wire.encode(message)
    if (bytes.length > max) throw new Error('Stream frame too large')
    await this.socket.writable?.()
    await this.socket.send(await this.frames.seal(bytes))
  }
  async sendBootstrap(message: RpcEnvelope): Promise<void> {
    const bytes = this.wire.encodeBootstrap(message)
    if (bytes.length > max) throw new Error('Stream frame too large')
    await this.socket.writable?.()
    await this.socket.send(await this.frames.seal(bytes))
  }
  async read(): Promise<RpcEnvelope> {
    if (this.reading) throw new Error('Concurrent stream reads')
    this.reading = true
    try {
      const frame = await this.socket.read()
      if (typeof frame === 'string' || frame.length > max + 257) throw new Error('Invalid stream frame')
      const m = this.wire.decode(await this.frames.open(frame), max)
      if (m.error) throw new RpcError(m.error.Code, m.error.Msg, m.error.Field, m.error.ErrorID)
      return m
    } finally {
      this.reading = false
      if (this.socket.signal.aborted) this.wire.close()
    }
  }
}
