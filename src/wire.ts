import { CONTROL_PREFIX } from './protocol.js'
import { integer, MESSAGE_LIMIT, record, boundedString, concat } from './bytes.js'
import { Compression } from './compression.js'
import { waitFor } from './wait.js'
import type { RpcEnvelope } from './protocol.js'
import { messagePack } from './serialization.js'
import type { Serializer } from './serialization.js'
import type { Compressor } from './compression.js'

export interface WireFormats { serializer?: Serializer | undefined; compressor?: Compressor | undefined }

export class WireCodec {
	private decoder: Compression
	private closed = false
	private constructor(private encoder: Compression, private serializer: Serializer) { this.decoder = encoder }
	get compression(): Compression { return this.encoder }
  static async create(dictionary?: Uint8Array, wasmURL?: string, enabled = true, formats?: WireFormats): Promise<WireCodec> {
    return new WireCodec(await Compression.create(dictionary, wasmURL, enabled, formats?.compressor), formats?.serializer ?? messagePack)
  }
  static async forChannel(signal: AbortSignal, wasmURL: string | undefined, enabled: boolean, dictionary?: Uint8Array, formats?: WireFormats): Promise<WireCodec> {
    const creating = WireCodec.create(dictionary, wasmURL, enabled, formats)
    try {
      return await waitFor(creating, signal, 8000)
    } catch (error) {
      // A cancelled connection may outlive asynchronous WASM startup.
      void creating.then(codec => codec.close(), () => {})
      throw error
    }
  }
  encode(message: RpcEnvelope): Uint8Array {
    const data = this.serializer.encode(message)
    if (!(data instanceof Uint8Array) || data.length > MESSAGE_LIMIT) throw new Error('Invalid serializer output')
    return this.compression.compress(data)
  }
  /** Initial driver attach always uses uncompressed MessagePack. */
  encodeBootstrap(message: RpcEnvelope): Uint8Array { return concat(new Uint8Array([0]), messagePack.encode(message)) }
  decode(data: Uint8Array, max = MESSAGE_LIMIT): RpcEnvelope {
    // The private prefix and common body are authenticated together.
    let prefix: DataView | undefined
    let length = 0
    if (data[0] === 2) {
      if (data.length <= 21 || data.length > max + 1) throw new Error('Invalid broadcast size')
      prefix = new DataView(data.buffer, data.byteOffset, data.byteLength)
      const parent = prefix.getUint16(17), state = prefix.getUint16(19)
      length = 21 + parent + state
      if (parent > 512 || state > 512 || length >= data.length || !prefix.getBigUint64(1)) throw new Error('Invalid broadcast header')
    }
    const bytes = this.decoder.decompress(prefix ? data.subarray(length) : data, max - length)
    const r = record(this.serializer.decode(bytes))
    const message: RpcEnvelope = { error: null }
    if (r.id !== undefined) message.id = integer(r.id)
    if (r.fn !== undefined) message.fn = boundedString(r.fn, max)
    if (r.reset !== undefined) {
      if (typeof r.reset !== 'boolean' || message.fn || !message.id || prefix || r.stream_id !== undefined) throw new Error('Invalid RPC reset')
      message.reset = r.reset
    }
    if (prefix) {
      if (!message.fn || message.fn.startsWith(CONTROL_PREFIX) || r.id !== undefined || r.stream_id !== undefined ||
        r.budget_us !== undefined || r.traceparent !== undefined || r.tracestate !== undefined ||
        r.result !== undefined || r.error != null) throw new Error('Invalid broadcast body')
      message.id = prefix.getBigUint64(1)
      message.budget_us = prefix.getBigInt64(9)
      if (length !== 21) {
        const split = 21 + prefix.getUint16(17)
        const decoder = new TextDecoder('utf-8', {fatal:true})
        if (split !== 21) message.traceparent = decoder.decode(data.subarray(21, split))
        if (length !== split) message.tracestate = decoder.decode(data.subarray(split, length))
      }
    }
    if (!prefix && r.traceparent !== undefined) message.traceparent = boundedString(r.traceparent, 512, true)
    if (!prefix && r.tracestate !== undefined) message.tracestate = boundedString(r.tracestate, 512, true)
    if (!prefix && r.budget_us !== undefined) message.budget_us = integer(r.budget_us, -(1n << 63n), (1n << 63n) - 1n)
    if (!prefix && r.stream_id !== undefined) message.stream_id = integer(r.stream_id)
    if ('args' in r) message.args = r.args
    if ('result' in r) message.result = r.result
    if (r.error !== undefined && r.error !== null) {
      const error = record(r.error), code = integer(error.Code, -BigInt(Number.MAX_SAFE_INTEGER), BigInt(Number.MAX_SAFE_INTEGER))
      message.error = { Code: Number(code), Msg: boundedString(error.Msg, max, true) }
      if (error.Field !== undefined) message.error.Field = boundedString(error.Field, max, true)
      if (error.ErrorID !== undefined && error.error_id !== undefined && error.ErrorID !== error.error_id) throw new Error('Ambiguous ErrorID')
      const rawID = error.ErrorID === undefined ? error.error_id : error.ErrorID
      if (rawID !== undefined) {
        const id = boundedString(rawID, 32)
        if (!/^[a-f0-9]{32}$/.test(id)) throw new Error('Invalid ErrorID')
        message.error.ErrorID = id
      }
    }
    if (!message.fn && !message.id) throw new Error('Unmatched RPC response')
    if (!message.fn && message.error === null && !('result' in r)) throw new Error('RPC response is missing a result')
    return message
  }
  /** Prepares the decoder for incoming frames. The encoder keeps its current settings until the peer acknowledges. */
  async prepareDictionary(dictionary: Uint8Array, wasmURL?: string): Promise<void> {
    if (!this.encoder.enabled) throw new Error('Channel compression is disabled')
    const decoder = await Compression.create(dictionary, wasmURL)
    if (this.closed || this.decoder.hash) { decoder.close(); throw new Error('The channel dictionary is already installed or the channel is closed') }
    this.decoder = decoder
  }
  activateDictionary(hash: string): void {
    if (this.closed || !hash || this.decoder.hash !== hash) throw new Error('The channel dictionary is not ready')
    if (this.encoder !== this.decoder) { this.encoder.close(); this.encoder = this.decoder }
  }
  close(): void {
    this.closed = true
    this.encoder.close()
    if (this.decoder !== this.encoder) this.decoder.close()
  }
}
