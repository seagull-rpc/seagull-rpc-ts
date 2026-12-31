/** W3C trace fields allow correlation. Attributes must not contain credentials, keys or payloads. */
export interface ChannelTelemetryEvent {
  readonly name: string
  readonly durationMs?: number
  readonly errorID?: string
  readonly traceparent?: string
  readonly tracestate?: string
  readonly attributes?: Readonly<Record<string, string | number | boolean>>
}
export interface ChannelTelemetry {
  record(event: ChannelTelemetryEvent): void
}
export const noopChannelTelemetry: ChannelTelemetry = Object.freeze({record: () => {}})

/** Instrumentation cannot interrupt transport or application processing. */
export function channelTelemetry(telemetry?: ChannelTelemetry): ChannelTelemetry {
  if (!telemetry || telemetry === noopChannelTelemetry) return noopChannelTelemetry
  return {record(event) { try { telemetry.record(event) } catch { /* Observer isolation. */ } }}
}
