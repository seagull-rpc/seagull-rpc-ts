import { seagullClient } from './seagull-client.js'
import { callTelemetry } from './call-telemetry.js'
import {afterAll, beforeAll, describe, expect, it} from 'vitest'
import {startFixture} from './helpers.js'

let fixture: Awaited<ReturnType<typeof startFixture>>
beforeAll(async () => {fixture = await startFixture()})
afterAll(async () => {await fixture?.close()})

describe('internal Seagull SpeedTest', () => {
  it('requires the SpeedTest.Run permission', async () => {
    const client = seagullClient({url:fixture.url, serverPublicKey:fixture.pub, serverKeyID:'fixture', credentials:new TextEncoder().encode('fixture-limited'), enableWebRTC:false})
    try {
      await client.connect()
      await expect(client.serverSpeedTest(client.session!.sessionID)).rejects.toThrow()
      expect(await client.call('TestService.Echo', {Value:'allowed'})).toMatchObject({Value:'allowed'})
    } finally {client.close()}
  })
  it('runs a server-initiated probe against a selected TS endpoint', async () => {
    const client = seagullClient({url:fixture.url,serverPublicKey:fixture.pub,serverKeyID:'fixture',credentials:new TextEncoder().encode('fixture-token'),enableWebRTC:false})
    try {
      await client.connect()
      const id = client.session!.sessionID
      const result = await client.serverSpeedTest(id)
      expect(result.BytesPerDirection).toBe(4*1024*1024)
      expect(result.ToClientMbps).toBeGreaterThan(0)
      expect(result.FromClientMbps).toBeGreaterThan(0)
      await expect(client.serverSpeedTest('offline')).rejects.toThrow()
      await expect(client.call('TestService.Echo',{Value:'after-probe'})).resolves.toMatchObject({Value:'after-probe'})
    } finally {client.close()}
  })
  it('measures bounded encrypted WS upload/download and blocks application access to reserved control names', async () => {
    let downloads = 0
    let socket!: WebSocket
    const client = seagullClient({
      url: fixture.url, serverPublicKey: fixture.pub, serverKeyID: 'fixture',
      credentials: new TextEncoder().encode('fixture-token'),
      enableWebRTC: false,
      webSocketFactory: url => { socket = new WebSocket(url); return socket },
      telemetry:callTelemetry(event=>{ if (event.method === '_seagull.control.speedtest.download') downloads++ }),
    })
    try {
      await client.connect()
      expect(() => client.register('_seagull.control.speedtest.download', () => null)).toThrow()
      await expect(client.call('_seagull.control.speedtest.download', {Size: 1024})).rejects.toThrow()
      const controller = new AbortController()
      const cancelled = client.speedTest({signal:controller.signal})
      const rejected = expect(cancelled).rejects.toThrow()
      const pending = Array.from({length:8}, () => client.speedTest())
      controller.abort()
      await rejected
      const results = await Promise.all(pending)
      const result = results[0]!
      for (const shared of results) expect(shared).toEqual(result)
      // Eight independent measurements would exceed the server quota of 32 MiB per minute.
      const next = await client.speedTest()
      expect(next).not.toBe(result)
      expect(next.downloadMbps).toBeGreaterThan(0)
      expect(downloads).toBe(32)
      expect(result.transport).toBe('ws')
      expect(result.bytesPerDirection).toBe(4 * 1024 * 1024)
      expect(result.downloadMbps).toBeGreaterThan(0)
      expect(result.uploadMbps).toBeGreaterThan(0)
      await expect(client.call('SpeedTest.Download', {Size: 1024})).rejects.toThrow()
      const oldSession = client.session!.sessionID
      socket.close()
      await expect.poll(() => client.connected).toBe(false)
      await client.reconnect()
      expect(client.session!.sessionID).not.toBe(oldSession)
      const fresh = await client.speedTest()
      expect(fresh.bytesPerDirection).toBe(4 * 1024 * 1024)
      expect(downloads).toBe(48)
      const closing = expect(client.speedTest()).rejects.toThrow()
      client.close()
      await closing
    } finally {
      client.close()
    }
  })
})
