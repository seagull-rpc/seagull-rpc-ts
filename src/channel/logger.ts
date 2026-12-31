/** Diagnostics attributes must not contain credentials, keys or message payloads. */
export interface ChannelLogEvent {
  readonly level: 'debug' | 'info' | 'warn' | 'error'
  readonly message: string
  readonly errorID?: string
  readonly traceparent?: string
  readonly tracestate?: string
  readonly attributes?: Readonly<Record<string, string | number | boolean>>
}
export interface ChannelLogger { log(event: ChannelLogEvent): void }
export const noopChannelLogger: ChannelLogger = Object.freeze({log: () => {}})
export function channelLogger(logger?: ChannelLogger): ChannelLogger {
  if (!logger || logger === noopChannelLogger) return noopChannelLogger
  return {log(event) { try { logger.log(event) } catch { /* Observer isolation. */ } }}
}
