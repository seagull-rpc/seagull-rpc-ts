/** RpcError preserves the exact Code and Msg returned by the remote method. */
export class RpcError extends Error {
  resetError?: SessionResetError
  constructor(public readonly code: number, message: string, public readonly field?: string, public readonly errorID?: string) {
    super(message)
    if (errorID !== undefined && !/^[a-f0-9]{32}$/.test(errorID)) throw new Error('Invalid ErrorID')
    this.name = 'RpcError'
  }
}
export class ConnectionError extends Error {
  constructor(message = 'Seagull RPC connection closed') { super(message); this.name = 'ConnectionError' }
}
/** A channel guarantees that no part of this request was sent. */
export class ChannelNotSentError extends Error {
  readonly notSent = true
  constructor(cause: unknown) {
    super('The RPC request was not sent', {cause})
    this.name = 'ChannelNotSentError'
  }
}
/** The old session ended, but its replacement could not be established. */
export class SessionResetError extends ConnectionError {
  constructor(cause?: unknown) {
    super('The previous RPC session ended and a replacement could not be opened')
    this.name = 'SessionResetError'
    this.cause = cause
  }
}
/** ServerKeyError is raised when the handshake cannot verify the server key. */
export class ServerKeyError extends ConnectionError {
  constructor() {
    super('Could not verify the RPC server key. Check the server address and application version')
    this.name = 'ServerKeyError'
  }
}
/** The verified key rotation store is unavailable. The existing trust policy still applies. */
export class RotationStorageError extends ServerKeyError {
  constructor(cause?: unknown) {
    super()
    this.name = 'RotationStorageError'
    this.message = 'Could not read or save verified RPC server keys in browser storage'
    this.cause = cause
  }
}
export class TimeoutError extends Error {
  constructor() { super('Seagull RPC request timed out'); this.name = 'TimeoutError' }
}
export const abortError = (): DOMException => new DOMException('Seagull RPC operation canceled', 'AbortError')
export function checkSignal(signal?: AbortSignal): void { if (signal?.aborted) throw signal.reason ?? abortError() }
export const asError = (value: unknown): Error => value instanceof Error ? value : new Error('Seagull RPC error')

/** Preserve server correlation information when forwarding an RPC error. */
export function rpcErrorData(error: unknown): {Code:number; Msg:string; Field?:string; ErrorID?:string} {
  if (error instanceof RpcError) return {Code:error.code, Msg:error.message, ...(error.field !== undefined ? {Field:error.field} : {}), ...(error.errorID !== undefined ? {ErrorID:error.errorID} : {})}
  return {Code:0, Msg:asError(error).message}
}
