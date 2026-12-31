import { RpcClient, SeagullChannel } from '../src/browser.js'
import type { RpcClientConfig, SeagullChannelConfig } from '../src/browser.js'

export type FixtureClientOptions = SeagullChannelConfig & Omit<RpcClientConfig, 'channel'>

export function seagullClient({credentials, telemetry, logger, onSession, timeoutMs, ...options}: FixtureClientOptions): RpcClient {
  return new RpcClient({
    channel: new SeagullChannel(options),
    ...(credentials === undefined ? {} : {credentials}),
    ...(telemetry === undefined ? {} : {telemetry}),
    ...(logger === undefined ? {} : {logger}),
    ...(onSession === undefined ? {} : {onSession}),
    ...(timeoutMs === undefined ? {} : {timeoutMs}),
  })
}
