import { ConnectionError, TimeoutError, checkSignal } from './errors.js'

export function waitFor<T>(promise: Promise<T>, signal: AbortSignal, timeoutMs?: number): Promise<T> {
  checkSignal(signal)
  return new Promise((resolve, reject) => {
    const abort = () => done(signal.reason ?? new ConnectionError())
    const timer = timeoutMs === undefined ? undefined : setTimeout(() => done(new TimeoutError()), timeoutMs)
    function done(error?: unknown, value?: T) {
      clearTimeout(timer); signal.removeEventListener('abort', abort)
      if (error !== undefined) reject(error); else resolve(value as T)
    }
    signal.addEventListener('abort', abort, { once: true })
    promise.then(value => done(undefined, value), error => done(error))
  })
}
