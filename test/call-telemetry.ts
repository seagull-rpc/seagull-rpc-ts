import type { ChannelTelemetry } from '../src/index.js'

/** Test adapter for observing safe RPC metrics. */
export function callTelemetry(observe: (event: {method:string; direction:'inbound' | 'outbound'; outcome:string; durationMs:number}) => void): ChannelTelemetry {
  return {record(event) {
    if (event.name !== 'rpc.client' && event.name !== 'rpc.server') return
    observe({method:String(event.attributes?.method ?? ''), direction:event.name === 'rpc.client' ? 'outbound' : 'inbound', outcome:String(event.attributes?.outcome ?? ''), durationMs:event.durationMs ?? 0})
  }}
}
