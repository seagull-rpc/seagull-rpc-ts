import { CONTROL_PREFIX } from '../protocol.js'
import { ConnectionError } from '../errors.js'
import type { ChannelControls } from './index.js'
import type { RpcRuntime } from '../rpc-runtime.js'

export const driverControlPrefix = (CONTROL_PREFIX + 'driver.')
type Handler = (args: unknown, signal: AbortSignal) => unknown | Promise<unknown>

function controlName(name: string): string {
  if (!/^[A-Za-z][A-Za-z0-9_-]{0,63}$/.test(name) || name === 'attach' || name === 'attached') {
    throw new Error('Invalid or reserved control method name')
  }
  return driverControlPrefix + name
}

/** One capability per attempt, invalidated when its session ends. */
export class SessionControls {
  private readonly handlers = new Map<string, Handler>()
  private runtime: RpcRuntime | undefined
  private sealed = false
  readonly capability: ChannelControls = Object.freeze({
    register: (name: string, handler: Handler) => this.register(name, handler),
    call: <T>(name: string, args: unknown, options?: {signal?: AbortSignal; timeoutMs?: number}) => this.call<T>(name, args, options),
  })
  register(name: string, handler: Handler): void {
    const method = controlName(name)
    if (this.sealed) throw new Error('Control method registration is closed')
    if (typeof handler !== 'function' || this.handlers.has(method)) throw new Error('Invalid or duplicate control method')
    this.handlers.set(method, handler)
  }
  call<T>(name: string, args: unknown, options: {signal?: AbortSignal; timeoutMs?: number} = {}): Promise<T> {
    const method = controlName(name)
    if (!this.runtime?.connected) return Promise.reject(new ConnectionError('The control session is inactive'))
    return this.runtime.call<T>(method, args, options)
  }
  bind(runtime: RpcRuntime): void { this.sealed = true; this.runtime = runtime }
  close(): void { this.sealed = true; this.runtime = undefined; this.handlers.clear() }
  handler(method: string): Handler | undefined { return this.handlers.get(method) }
}
