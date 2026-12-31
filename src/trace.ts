import type { TraceContext } from './client.js'
import { hex } from './bytes.js'

/** Create a W3C trace context with browser or Node Web Crypto. */
export function createTraceContext(): TraceContext {
  const trace = new Uint8Array(16), span = new Uint8Array(8)
  do { crypto.getRandomValues(trace) } while (trace.every(byte => byte === 0))
  do { crypto.getRandomValues(span) } while (span.every(byte => byte === 0))
  return {traceparent:`00-${hex(trace)}-${hex(span)}-01`}
}

/** Reject malformed and zero identifiers when attaching trace metadata. */
export function validTraceparent(value: string): boolean {
  return /^[\da-f]{2}-[\da-f]{32}-[\da-f]{16}-[\da-f]{2}$/.test(value) &&
    !value.startsWith('ff-') && value.slice(3,35) !== '0'.repeat(32) && value.slice(36,52) !== '0'.repeat(16)
}
