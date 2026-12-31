import { seagullClient } from './seagull-client.js'
import { callTelemetry } from './call-telemetry.js'
import {afterAll, beforeAll, describe, expect, it} from 'vitest'
import {startFixture} from './helpers.js'

// Deliberately isolated diagnostic: fixture exposes ONLY WebSocket and the
// client advertises Profiles: ['ws'] in its encrypted bootstrap. Run:
// npm test -- -t 'WS-only Speed Test diagnostic'
// All Go server traces are forwarded to the terminal on this test alone.
let fixture: Awaited<ReturnType<typeof startFixture>>

beforeAll(async () => {
  fixture = await startFixture(false, undefined, false, {speedTest:true})
})
afterAll(async () => {await fixture?.close()})

describe('WS-only Speed Test diagnostic', () => {
  it('logs all 16 download and 16 upload RPC blocks on the original WS carrier', async () => {
    let downloadCount = 0, uploadCount = 0
    const log = (message: string) => console.info('[WS-only DIAG][client] ' + message)
    const client = seagullClient({
      url: fixture.url,
      serverPublicKey: fixture.pub,
      serverKeyID: 'fixture',
      credentials: new TextEncoder().encode('fixture-token'),
      enableWebRTC: false, // encrypted bootstrap: Profiles = ['ws']; NO WebRTC migration
      onSession: event => {
        if (event.state === 'connected') {
          log('connected transport=' + event.session?.activeTransport +
            ' channel=' + event.session?.channelID)
        } else log('disconnected')
      },
      telemetry:callTelemetry(event=>{
        if (event.direction !== 'outbound') return
        if (event.method === '_seagull.control.speedtest.download') downloadCount++
        else if (event.method === '_seagull.control.speedtest.upload') uploadCount++
        else return
        log('block=' + (event.method.endsWith('download') ? 'download#' + downloadCount : 'upload#' + uploadCount) +
          ' outcome=' + event.outcome + ' elapsed=' + event.durationMs.toFixed(1) + 'ms')
      }),
    })
    try {
      log('connecting; offered bootstrap profiles: [ws]')
      await client.connect()
      expect(client.session?.activeTransport).toBe('ws')
      const before = await client.call<{Value:string}>('TestService.Echo',{Value:'before-speed-test'})
      expect(before.Value).toBe('before-speed-test')
      log('ordinary RPC OK; starting encrypted 4 MiB down + 4 MiB up')
      const started = performance.now()
      try {
        const result = await client.speedTest({timeoutMs:45000})
        log('DONE duration=' + (performance.now() - started).toFixed(1) + 'ms' +
          ' down=' + result.downloadMbps.toFixed(2) + 'Mbps' +
          ' up=' + result.uploadMbps.toFixed(2) + 'Mbps')
        expect(result.transport).toBe('ws')
        expect(result.bytesPerDirection).toBe(4 * 1024 * 1024)
        expect(downloadCount).toBe(16)
        expect(uploadCount).toBe(16)
      } catch (error) {
        log('FAILED duration=' + (performance.now() - started).toFixed(1) +
          'ms completed down=' + downloadCount + '/16 up=' + uploadCount + '/16' +
          ' error=' + String(error))
        throw error
      }
      expect(client.session?.activeTransport).toBe('ws')
      const after = await client.call<{Value:string}>('TestService.Echo',{Value:'after-speed-test'})
      expect(after.Value).toBe('after-speed-test')
      log('ordinary RPC after speed test OK, still WebSocket')
    } finally {
      client.close()
    }
  }, 60000)
})
