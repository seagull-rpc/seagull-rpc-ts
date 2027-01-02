import { CONTROL_PREFIX } from './protocol.js'
import type { CallOptions, HandlerContext } from './client.js'
import type { RpcEnvelope } from './protocol.js'
import { record } from './bytes.js'
import { ConnectionError } from './errors.js'

export const stream = (CONTROL_PREFIX + 'stream.')
const blockSize = 32 << 10

export interface ByteStream {
  write(bytes: Uint8Array): Promise<void>
  read(): Promise<Uint8Array | null>
  closeWrite(): Promise<void>
  close(): void
}

export interface RpcStream<T> extends ByteStream {
  result(): Promise<T>
}

export type StreamHandler = (args: unknown, stream: ByteStream, signal: AbortSignal, context: HandlerContext) => Promise<unknown>

export class Stream<T> implements RpcStream<T> {
  private sent = false
  private eof = false
  private done = false
  private reply?: RpcEnvelope
  private queued: Promise<void> = Promise.resolve()
  constructor(
    private lane: Pick<MessageLane, 'send' | 'read'>,
    private release: (reuse: boolean) => void,
    private incoming = false,
    private decodeResult = (value: unknown) => value as T,
  ) {}
  async finishIncoming(): Promise<void> {
    await this.queued
    if (!this.eof || this.done) throw new Error('Stream handler returned before EOF')
    this.done = true
  }
  private enqueue(job: () => Promise<void>): Promise<void> {
    const run = this.queued.then(async () => {
      if (this.done) throw new ConnectionError()
      await job()
    })
    this.queued = run.catch(() => this.close())
    return run
  }
  async write(bytes: Uint8Array): Promise<void> {
    if (this.sent) throw new Error('Stream write side closed')
    return this.enqueue(async () => {
      for (let i = 0; i < bytes.length; i += blockSize) {
        await this.lane.send({
          fn: stream + 'data',
          args: { Data: bytes.subarray(i, i + blockSize) },
          error: null,
        })
      }
    })
  }
  closeWrite(): Promise<void> {
    if (this.sent) return this.queued
    this.sent = true
    return this.enqueue(() => this.lane.send({ fn: stream + 'fin', error: null }))
  }
  async read(): Promise<Uint8Array | null> {
    if (this.done) throw new ConnectionError()
    if (this.eof) return null
    try {
      const m = await this.lane.read()
      if (m.fn === stream + 'fin') {
        this.eof = true
        return null
      }
      if (!this.incoming && !m.fn && m.id === 1n) {
        this.reply = m
        this.eof = true
        return null
      }
      if (m.fn !== stream + 'data') throw new Error('Unexpected stream frame')
      const data = record(m.args).Data
      if (!(data instanceof Uint8Array) || !data.length || data.length > blockSize)
        throw new Error('Invalid byte block')
      return data
    } catch (e) {
      this.close()
      throw e
    }
  }
  close(): void {
    if (!this.done) {
      this.done = true
      this.release(false)
    }
  }
  async result(): Promise<T> {
    if (this.done) throw new ConnectionError()
    try {
      await this.closeWrite()
      while ((await this.read()) !== null) {
        /* discard unread bytes */
      }
      const m = this.reply ?? (await this.lane.read())
      if (m.fn || m.id !== 1n) throw new Error('Missing stream result')
      this.done = true
      this.release(true)
      return this.decodeResult(m.result)
    } finally {
      this.close()
    }
  }
}

export interface MessageLane { readonly socket: {readonly signal: AbortSignal}; send(message: RpcEnvelope): Promise<void>; read(): Promise<RpcEnvelope> }
export type Lease = { lane: MessageLane; release: (reuse: boolean) => void }
export type Control = <T>(method: string, args: unknown, options: CallOptions) => Promise<T>
