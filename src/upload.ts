import { CONTROL_PREFIX } from './protocol.js'
import { sha1 } from '@noble/hashes/legacy.js'
import { sha256 } from '@noble/hashes/sha2.js'
import { boundedString, hex, integer, MAX_INT64, record } from './bytes.js'
import { ConnectionError, TimeoutError, checkSignal } from './errors.js'
import type { CallOptions, RpcClient } from './client.js'
import type { StoredFile, UploadBeginRequest, UploadRequest, UploadResumeRequest, UploadState } from './protocol.js'
import { waitFor } from './wait.js'

/** UploadSource supports rereading the same bytes at a given offset. */
export interface UploadSource {
  readonly size: bigint
  read(offset: bigint, length: number): Promise<Uint8Array>
}
export interface UploadOptions extends CallOptions {
  destination: string
  /** retries limits the total number of recovery calls after lost acknowledgments. */
  retries?: number
  onProgress?: (confirmed: bigint, total: bigint) => void
}
export type UploadInput = Uint8Array | Blob | UploadSource
function hashString(value: unknown): string {
  if (typeof value !== 'string' || !/^[0-9a-f]{40}$/.test(value)) throw new Error('Invalid content ID')
  return value
}
export function storedFile(value: unknown, expected?: string): StoredFile {
  const hash = hashString(record(value).Hash)
  if (expected !== undefined && hash !== expected) throw new Error('The server returned a different content ID')
  return { Hash: hash }
}
export function uploadState(value: unknown, id: string, channelID: string, size = MAX_INT64, hash?: string): UploadState {
  const state = record(value)
  if (state.ID !== id || state.ChannelID !== channelID || state.Stream !== false || typeof state.Complete !== 'boolean') throw new Error('Upload state does not match this transfer')
  const generation = integer(state.Generation, 1n), offset = integer(state.Offset, 0n, size)
  const chunkSize = Number(integer(state.ChunkSize, 1n, 1024n * 1024n))
  const file = state.Complete ? storedFile(state.File, hash) : { Hash: '' }
  if (state.Complete && offset !== size && size !== MAX_INT64) throw new Error('An incomplete upload is marked complete')
  return { ID: id, ChannelID: channelID, Generation: generation, Offset: offset, ChunkSize: chunkSize, Stream: false, Complete: state.Complete, File: file }
}
function sourceFor(input: UploadInput): UploadSource {
  if (input instanceof Uint8Array) {
    const data = Uint8Array.from(input)
    return { size: BigInt(data.length), read: async (offset, length) => data.slice(Number(offset), Number(offset) + length) }
  }
  if (typeof Blob !== 'undefined' && input instanceof Blob) {
    return { size: BigInt(input.size), read: async (offset, length) => new Uint8Array(await input.slice(Number(offset), Number(offset) + length).arrayBuffer()) }
  }
  return input as UploadSource
}
export function validateBegin(request: UploadBeginRequest): void {
  boundedString(request.ID); boundedString(request.ChannelID)
  boundedString(request.Meta.Destination, 1024, true); hashString(request.Meta.Hash)
  integer(request.Meta.Size, 0n, MAX_INT64 - 1n)
  if (!(request.Meta.SHA256 instanceof Uint8Array) || request.Meta.SHA256.length !== 32) throw new Error('A SHA-256 digest must contain 32 bytes')
}
export function validateRequest(request: UploadRequest): void { boundedString(request.ID); integer(request.Generation, 1n) }
export function validateResume(request: UploadResumeRequest): void {
  validateRequest(request); boundedString(request.ChannelID); boundedString(request.ResumeID)
}

/** upload keeps receiver-confirmed offsets and scopes the transfer to a single session. */
export async function upload(
  client: RpcClient, input: UploadInput, options: UploadOptions,
  controlCall: <T = unknown>(method: string, args: unknown, options: CallOptions) => Promise<T>,
): Promise<StoredFile> {
  checkSignal(options.signal)
  const info = client.session, sessionSignal = client.signal
  if (!info || !sessionSignal || !client.connected) throw new ConnectionError('Upload requires an authenticated session')
  const releaseTransport = client.holdTransport()
  try {
  boundedString(options.destination, 1024, true)
  if (options.timeoutMs !== undefined && (!Number.isSafeInteger(options.timeoutMs) || options.timeoutMs < 1 || options.timeoutMs > 2147483647)) throw new Error('Invalid upload timeout')
  let budget = options.retries ?? 2
  if (!Number.isSafeInteger(budget) || budget < 0 || budget > 16) throw new Error('Upload retries must be between 0 and 16')
  const source = sourceFor(input), size = integer(source.size, 0n, MAX_INT64 - 1n)
  if (typeof source.read !== 'function') throw new Error('The upload source does not support positional reads')
  const check = () => {
    checkSignal(options.signal); checkSignal(sessionSignal)
    if (client.session !== info) throw new ConnectionError('The upload session changed')
  }
  const readSignal = AbortSignal.any(options.signal ? [options.signal, sessionSignal] : [sessionSignal])
  const read = async (offset: bigint, length: number) => {
    check()
    const bytes = await waitFor(source.read(offset, length), readSignal, options.timeoutMs ?? 30000)
    check()
    if (!(bytes instanceof Uint8Array) || bytes.length !== length) throw new Error('The source does not match its declared size')
    return Uint8Array.from(bytes)
  }
  const content = sha1.create(), digest = sha256.create()
  for (let offset = 0n; offset < size;) {
    const length = Number(size - offset > 1048576n ? 1048576n : size - offset)
    const part = await read(offset, length); content.update(part); digest.update(part); offset += BigInt(length)
  }
  const hash = hex(content.digest()), sha = digest.digest()
  check()
  const lookup = record(await controlCall((CONTROL_PREFIX + 'file.exists'), { Destination: options.destination, Hash: hash }, options))
  if (typeof lookup.Exists !== 'boolean') throw new Error('Invalid Exists result')
  if (lookup.Exists) { options.onProgress?.(size, size); return { Hash: hash } }
  const id = crypto.randomUUID()
  const begin: UploadBeginRequest = { ID: id, ChannelID: info.channelID, Meta: { Destination: options.destination, Hash: hash, Size: size, SHA256: sha } }
  let generation = 1n
  const retry = async <T>(method: string, args: unknown): Promise<T> => {
    for (;;) {
      check()
      try { return await controlCall<T>(method, args, options) }
      catch (error) { check(); if (!(error instanceof TimeoutError) || budget === 0) throw error; budget-- }
    }
  }
  const normalize = (value: unknown) => uploadState(value, id, info.channelID, size, hash)
  try {
    let state = normalize(await retry((CONTROL_PREFIX + 'file.begin'), begin)); generation = state.Generation
    options.onProgress?.(state.Offset, size)
    while (!state.Complete && state.Offset < size) {
      const length = Number(size - state.Offset > BigInt(state.ChunkSize) ? BigInt(state.ChunkSize) : size - state.Offset)
      const data = await read(state.Offset, length), expectedOffset = state.Offset + BigInt(length)
      try {
        const next = normalize(await controlCall((CONTROL_PREFIX + 'file.chunk'), { ID: id, Generation: state.Generation, Offset: state.Offset, Data: data }, options))
        if (next.Generation !== state.Generation || next.Offset !== expectedOffset) throw new Error('Invalid upload chunk acknowledgment')
        state = next
      } catch (error) {
        check()
        if (!(error instanceof TimeoutError) || budget === 0) throw error
        budget--
        const previous = state
        const resume: UploadResumeRequest = { ID: id, ChannelID: info.channelID, Generation: previous.Generation, ResumeID: crypto.randomUUID() }
        state = normalize(await retry((CONTROL_PREFIX + 'file.resume'), resume))
        if ((!state.Complete && state.Generation <= previous.Generation) || state.Offset < previous.Offset || state.Offset > expectedOffset) throw new Error('Invalid upload recovery state', { cause: error })
      }
      generation = state.Generation; options.onProgress?.(state.Offset, size)
    }
    check()
    if (state.Complete) return storedFile(state.File, hash)
    const result = storedFile(await retry((CONTROL_PREFIX + 'file.finish'), { ID: id, Generation: generation }), hash)
    options.onProgress?.(size, size)
    return result
  } catch (error) {
    if (client.connected && client.session === info) {
      // Cleanup has its own deadline, so caller cancellation still allows Abort.
      const cleanup = new AbortController(), timer = setTimeout(() => cleanup.abort(), 1000)
      const opt: CallOptions = { signal: cleanup.signal, timeoutMs: 300 }
      try {
        try { await controlCall((CONTROL_PREFIX + 'file.abort'), { ID: id, Generation: generation }, opt) }
        catch {
          // If the Resume acknowledgment was lost, Begin returns the current generation before Abort.
          let currentGeneration = generation
          try { currentGeneration = normalize(await controlCall((CONTROL_PREFIX + 'file.begin'), begin, opt)).Generation }
          catch { /* The transfer may already have been aborted despite a transient sink cleanup error. */ }
          await controlCall((CONTROL_PREFIX + 'file.abort'), { ID: id, Generation: currentGeneration }, opt)
        }
      } catch { /* Preserve the original error. The server handles session and idle cleanup. */ }
      finally { clearTimeout(timer) }
    }
    throw error
  }
  } finally { releaseTransport() }
}
