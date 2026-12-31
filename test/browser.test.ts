import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { build } from 'vite'
import { chromium } from 'playwright-core'
import type { Browser } from 'playwright-core'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { startFixture } from './helpers.js'

let dir: string, browser: Browser, dictionary: number[]
let hybridFixture: Awaited<ReturnType<typeof startFixture>> | undefined
let rtcFixture: Awaited<ReturnType<typeof startFixture>> | undefined
let rtcDictionaryFixture: Awaited<ReturnType<typeof startFixture>> | undefined
let blockedSTUNFixture: Awaited<ReturnType<typeof startFixture>> | undefined
const fixtures = new Map<boolean, Awaited<ReturnType<typeof startFixture>>>()
beforeAll(async () => {
  dir = await mkdtemp(join(tmpdir(), 'seagull-browser-'))
  dictionary = Array.from(await readFile(new URL('../../seagull-rpc/protocol/testdata/v5/seagull.dict', import.meta.url)))
  // The scenario imports the same standalone artifact shipped to package users.
  await build({ configFile: new URL('../vite.browser.config.ts', import.meta.url).pathname, logLevel: 'error', build: {
    outDir: dir, emptyOutDir: true, lib: { entry: new URL('../src/browser.ts', import.meta.url).pathname, formats: ['es'], fileName: () => 'client.js' },
  } })
  await build({ configFile: new URL('../vite.browser.config.ts', import.meta.url).pathname, logLevel: 'error', plugins: [{
    name: 'browser-scenario-client-artifact', enforce: 'pre',
    resolveId(id) { if (id === '../src/index.js' || id === '../src/browser.js') return { id: './client.js', external: true } },
  }], build: {
    outDir: dir, emptyOutDir: false, lib: { entry: new URL('./browser-entry.ts', import.meta.url).pathname, formats: ['es'], fileName: () => 'browser.js' },
  } })
  browser = await chromium.launch({ executablePath: process.env.SEAGULL_CHROME ?? '/usr/bin/google-chrome', headless: true, args: ['--no-sandbox'] })
  for (const matched of [true, false]) fixtures.set(matched, await startFixture(matched, dir, false, {tracing:true}))
  hybridFixture = await startFixture(false, dir, true, {hybrid:true})
  rtcFixture = await startFixture(false, dir, true, {tracing:true})
  rtcDictionaryFixture = await startFixture(true, dir, true, {tracing:true})
  blockedSTUNFixture = await startFixture(false, dir, true, {slowSTUN:true})
})
afterAll(async () => {
  await browser?.close()
  for (const fixture of fixtures.values()) await fixture.close()
  await hybridFixture?.close()
  await rtcFixture?.close()
  await rtcDictionaryFixture?.close()
  await blockedSTUNFixture?.close()
  if (dir) await rm(dir, { recursive: true, force: true })
})

for (const matched of [true, false]) describe('real Chrome ↔ Go, dictionary ' + (matched ? 'matched' : 'declined'), () => {
  for (const name of ['peer streams', 'WS peers', 'wire', 'trace cycle', 'session reset', 'multiplex and callbacks', 'notifications and errors', 'timeouts and cancellation', 'identity', 'File and dedup', 'empty File', 'lost Begin', 'lost Chunk', 'lost Resume', 'lost Finish', 'cancel upload', 'transient Abort', 'stalled reads', 'zero retries', 'session loss', 'frame integrity', 'origin', 'content verification', 'generation fencing']) {
    it(name, async () => {
      const fixture = name==='peer streams'?(matched?rtcDictionaryFixture!:rtcFixture!):fixtures.get(matched)!, page = await browser.newPage()
      const pageErrors: string[] = []
      let sockets = 0, sent = 0, received = 0
      page.on('pageerror', error => pageErrors.push(error.message))
      page.on('websocket', socket => {
        sockets++; socket.on('framesent', () => sent++); socket.on('framereceived', () => received++)
      })
      try {
        const http = name === 'origin' ? fixture.http.replace('127.0.0.1', 'localhost') : fixture.http
        await page.goto(http + '/test')
        await page.addScriptTag({ type: 'module', content: `import {scenario} from ${JSON.stringify(http + '/browser/browser.js')}; globalThis.seagullScenario = scenario;` })
        await page.waitForFunction(() => typeof (globalThis as unknown as Record<string, unknown>).seagullScenario === 'function', undefined, { timeout: 5000 })
        const result = await page.evaluate(async ({ url, pub, dictionary, matched, name }) => {
          const scenario = (globalThis as unknown as { seagullScenario: (config: { url: string; pub: string }, dictionary: number[], matched: boolean, name: string) => Promise<void> }).seagullScenario
          await scenario({ url, pub }, dictionary, matched, name)
          return { completed: true, secure: isSecureContext }
        }, { url: fixture.url, pub: fixture.pub, dictionary, matched, name })
        expect(result).toEqual({ completed: true, secure: true })
        expect(pageErrors).toEqual([])
        expect(sockets).toBeGreaterThan(0)
        expect(sent).toBeGreaterThan(0); expect(received).toBeGreaterThan(0)
      } finally { await page.close() }
    })
  }
})

it.each([
  { matched: false, hybrid: false, compression: undefined },
  { matched: true, hybrid: false, compression: 'zstd-dict' },
  { matched: false, hybrid: true, compression: undefined },
  { matched: false, hybrid: false, compression: 'off' },
  { matched: false, hybrid: false, compression: 'zstd' },
] as const)('Go-initiated WebRTC migration in real Chrome, mode $compression, hybrid $hybrid', async ({matched, hybrid, compression}) => {
  const fixture = hybrid ? hybridFixture! : compression ? rtcDictionaryFixture! : rtcFixture!
  const page = await browser.newPage()
  try {
    await page.goto(fixture.http + '/test')
    await page.addScriptTag({ type: 'module', content: `import {scenario} from ${JSON.stringify(fixture.http + '/browser/browser.js')}; globalThis.seagullScenario = scenario;` })
    await page.waitForFunction(() => typeof (globalThis as unknown as Record<string, unknown>).seagullScenario === 'function')
    const result = await page.evaluate(async ({ url, pub, pqPublic, dictionary, matched, compression }) => {
      const scenario = (globalThis as unknown as { seagullScenario: (config: {url:string;pub:string;pqPublic:string;compression:string|undefined}, dictionary:number[],matched:boolean,name:string)=>Promise<void> }).seagullScenario
      await scenario({url,pub,pqPublic,compression},dictionary,matched,'webrtc upgrade')
      return true
    }, {url:fixture.url,pub:fixture.pub,pqPublic:fixture.pqPublic,dictionary,matched,compression})
    expect(result).toBe(true)
  } finally { await page.close() }
})

for (const name of ['webrtc terminal failure', 'webrtc silent blackhole', 'webrtc fallback', 'webrtc missing fallback']) {
  it(name + ' preserves transport recovery semantics', async () => {
    const fixture = rtcFixture!, page = await browser.newPage()
    const errors: string[] = []
    page.on('pageerror', error => errors.push(error.message))
    try {
      await page.goto(fixture.http + '/test')
      await page.addScriptTag({type:'module', content:`import {scenario} from '/browser/browser.js'; globalThis.seagullScenario = scenario;`})
      await page.waitForFunction(() => typeof (globalThis as unknown as {seagullScenario?: unknown}).seagullScenario === 'function')
      await page.evaluate(async ({url,pub,dictionary,name}) => {
        const scenario = (globalThis as unknown as {
          seagullScenario: (config: {url:string;pub:string}, dictionary:number[],matched:boolean,name:string)=>Promise<void>
        }).seagullScenario
        await scenario({url,pub}, dictionary, false, name)
      }, {url:fixture.url,pub:fixture.pub,dictionary,name})
      expect(errors).toEqual([])
    } finally {await page.close()}
  }, 35000)
}

it('Trickle ICE migrates Go to Chrome while external STUN is unresponsive', async () => {
  const fixture = blockedSTUNFixture!
  const page = await browser.newPage()
  try {
    await page.goto(fixture.http + '/test')
    await page.addScriptTag({
      type: 'module',
      content: `import {scenario} from ${JSON.stringify(fixture.http + '/browser/browser.js')}; globalThis.seagullScenario = scenario;`,
    })
    await page.waitForFunction(() => typeof (globalThis as unknown as Record<string, unknown>).seagullScenario === 'function')
    const result = await page.evaluate(async ({url,pub,dictionary}) => {
      const scenario = (globalThis as unknown as {
        seagullScenario: (config: {url:string;pub:string}, dictionary:number[],matched:boolean,name:string)=>Promise<void>
      }).seagullScenario
      await scenario({url,pub}, dictionary, false, 'webrtc blocked STUN')
      return true
    }, {url:fixture.url,pub:fixture.pub,dictionary})
    expect(result).toBe(true)
  } finally { await page.close() }
}, 20000)

it.each([false,true])('browser F5 rotates the one-use ticket, hybrid %s', async hybrid => {
  const fixture = hybrid ? hybridFixture! : fixtures.get(false)!
  const page = await browser.newPage()
  const connect = async () => {
    // Import inside the browser page, not inside page.evaluate(): Vitest
    // rewrites evaluated import() to its Node-only SSR import helper.
    // Reinstall after each F5 because the page's JS realm is replaced.
    await page.addScriptTag({
      type: 'module',
      content: "import {RpcClient,SeagullChannel} from '/browser/client.js'; globalThis.seagullF5Client = {RpcClient,SeagullChannel};",
    })
    await page.waitForFunction(
      () => !!(globalThis as unknown as {seagullF5Client?: unknown}).seagullF5Client,
    )
    return page.evaluate(async ({url, pub, pqPublic}) => {
      const {RpcClient: Client, SeagullChannel} = (globalThis as unknown as {
        seagullF5Client: typeof import('../src/browser.js')
      }).seagullF5Client
      let request: {resumption_id?: string; client_ephemeral_pub?: string} = {}
      const channel = new SeagullChannel({
        url, serverPublicKey: pub, ...(pqPublic ? {serverMLDSAPublicKey: pqPublic} : {}), serverKeyID: 'fixture',
        webSocketFactory: socketURL => {
          const socket = new WebSocket(socketURL), send = socket.send.bind(socket)
          socket.send = frame => {
            if (typeof frame === 'string') request = JSON.parse(frame) as typeof request
            send(frame)
          }
          return socket
        },
        enableWebRTC: false,
        enableResumption: true,
      })
      const client = new Client({channel, credentials: new TextEncoder().encode('fixture-token')})
      await client.connect()
      try {
        const result = await client.call('TestService.Echo', {Value: 'reload'}) as {Value:string}
        return {resumed: client.channelStatistics().resumed, value: result.Value, sessionID: client.session!.sessionID, ticketID: request.resumption_id, publicKey: request.client_ephemeral_pub}
      } finally {client.close()}
    }, {url: fixture.url, pub: fixture.pub, pqPublic: fixture.pqPublic})
  }
  try {
    await page.goto(fixture.http + '/test')
    const fresh = await connect()
    expect(fresh).toMatchObject({resumed: false, value: 'reload'})
    expect(fresh.ticketID).toBeUndefined()
    await page.reload()
    const resumed = await connect()
    expect(resumed).toMatchObject({resumed: true, value: 'reload'})
    expect(resumed.ticketID).toEqual(expect.any(String))
    await page.reload()
    const rotated = await connect()
    expect(rotated).toMatchObject({resumed: true, value: 'reload'})
    expect(rotated.ticketID).not.toBe(resumed.ticketID)
    expect(new Set([fresh.sessionID, resumed.sessionID, rotated.sessionID]).size).toBe(3)
    expect(new Set([fresh.publicKey, resumed.publicKey, rotated.publicKey]).size).toBe(3)
  } finally {await page.close()}
})

for (const mode of ['signature', 'unknown ticket', 'invalid proof', 'consumed ticket', 'expired ticket', 'invalid HMAC hash', 'invalid HMAC length', 'invalid expiry', 'invalid ticket ID']) {
  it('browser resumption safely handles ' + mode, async () => {
    const fixture = fixtures.get(false)!, page = await browser.newPage()
    try {
      await page.goto(fixture.http + '/test')
      await page.addScriptTag({type:'module',content:"import {RpcClient,SeagullChannel,ServerKeyError} from '/browser/client.js'; globalThis.seagullResume = {RpcClient,SeagullChannel,ServerKeyError};"})
      await page.waitForFunction(() => !!(globalThis as unknown as {seagullResume?:unknown}).seagullResume)
      const result = await page.evaluate(async ({url,pub,mode}) => {
        const {RpcClient:Client,SeagullChannel,ServerKeyError} = (globalThis as unknown as {
          seagullResume:typeof import('../src/browser.js')
        }).seagullResume
        const scope=[new URL(url).origin,'fixture','default',pub].join('|')
        const ticketStore=async (replacement?:unknown) => {
          const database=await new Promise<IDBDatabase>((resolve,reject)=>{
            const request=indexedDB.open('seagull-resumption-v1',1)
            request.onsuccess=()=>resolve(request.result);request.onerror=()=>reject(request.error)
          })
          try {
            return await new Promise<import('../src/channel/seagull/internal/resumption.js').ResumeTicket>((resolve,reject)=>{
              const tx=database.transaction('tickets',replacement===undefined?'readonly':'readwrite')
              const store=tx.objectStore('tickets')
              if(replacement!==undefined) store.put(replacement,scope)
              const request=store.get(scope)
              tx.oncomplete=()=>resolve(request.result as import('../src/channel/seagull/internal/resumption.js').ResumeTicket)
              tx.onerror=()=>reject(tx.error)
            })
          } finally {database.close()}
        }
        const config={url,serverPublicKey:pub,serverKeyID:'fixture',enableWebRTC:false,enableResumption:true}
        const credentials = new TextEncoder().encode('fixture-token')
        const seed=new Client({channel: new SeagullChannel(config), credentials})
        await seed.connect()
        const originalSession=seed.session!.sessionID
        await seed.call('TestService.SideEffect',{})
        const before=await seed.call('TestService.Stats') as {Calls:number}
        const cached=await ticketStore()
        seed.close()
        if(mode==='consumed ticket') {
          const consumer=new Client({channel: new SeagullChannel(config), credentials})
          try {await consumer.connect()} finally {consumer.close()}
          await ticketStore(cached)
        } else if(mode==='unknown ticket') await ticketStore({...cached,id:'unknown-ticket'})
        else if(mode==='expired ticket') await ticketStore({...cached,expiresAt:Math.floor(Date.now()/1000)-1})
        else if(mode==='invalid expiry') await ticketStore({...cached,expiresAt:NaN})
        else if(mode==='invalid ticket ID') await ticketStore({...cached,id:''})
        else if(mode==='invalid proof'||mode==='invalid HMAC hash'||mode==='invalid HMAC length') {
          const key=await crypto.subtle.importKey('raw',new Uint8Array(mode==='invalid HMAC length'?16:32),{name:'HMAC',hash:mode==='invalid HMAC hash'?'SHA-512':'SHA-256'},false,['sign'])
          await ticketStore({...cached,key})
        }
        let sockets=0,binaryFrames=0
        const channel=new SeagullChannel({...config,
          ...(mode==='signature'?{serverPublicKey:btoa(String.fromCharCode(...new Uint8Array(32)))}:{}),
          webSocketFactory:socketURL=>{
            sockets++
            const socket=new WebSocket(socketURL),send=socket.send.bind(socket)
            socket.send=data=>{if(typeof data!=='string') binaryFrames++;send(data)}
            return socket
          },
        })
        const client = new Client({channel, credentials})
        try {
          const error=await client.connect().then(()=>undefined,error=>error as Error)
          const stored=await ticketStore()
          if(mode==='signature') return {identityError:error instanceof ServerKeyError,sockets,binaryFrames,preserved:stored.id===cached.id}
          if(error) throw error
          const after=await client.call('TestService.Stats') as {Calls:number}
          return {resumed:client.channelStatistics().resumed,sockets,freshSession:client.session!.sessionID!==originalSession,rotated:stored.id!==cached.id,
            callsUnchanged:after.Calls===before.Calls,keyHash:(stored.key.algorithm as HmacKeyAlgorithm).hash.name,keyLength:(stored.key.algorithm as HmacKeyAlgorithm).length}
        } finally {client.close()}
      },{url:fixture.url,pub:fixture.pub,mode})
      if(mode==='signature') expect(result).toEqual({identityError:true,sockets:1,binaryFrames:0,preserved:true})
      else expect(result).toEqual({resumed:false,sockets:['unknown ticket','invalid proof','consumed ticket'].includes(mode)?2:1,
        freshSession:true,rotated:true,callsUnchanged:true,keyHash:'SHA-256',keyLength:256})
    } finally {await page.close()}
  })
}

it('persists verified key transitions and rejects competing browser tabs', async () => {
  const fixture = fixtures.get(false)!, page = await browser.newPage()
  try {
    await page.goto(fixture.http + '/test')
    await page.addScriptTag({type:'module', content:`import {rotationPersistence} from ${JSON.stringify(fixture.http + '/browser/browser.js')}; globalThis.rotationPersistence = rotationPersistence;`})
    await page.waitForFunction(() => typeof (globalThis as unknown as {rotationPersistence?: unknown}).rotationPersistence === 'function')
    const result = await page.evaluate(() => (globalThis as unknown as {rotationPersistence: () => Promise<boolean>}).rotationPersistence())
    expect(result).toBe(true)
  } finally { await page.close() }
})

it('uses one IndexedDB snapshot for a 33-transition chain and preserves ticket secrets', async () => {
  const fixture = fixtures.get(false)!, page = await browser.newPage()
  try {
    await page.goto(fixture.http + '/test')
    await page.addScriptTag({type:'module', content:`import {rotationSnapshot,ticketSecretCopy,ticketCleanupRace,rotationReadBound} from ${JSON.stringify(fixture.http + '/browser/browser.js')}; globalThis.rotationChecks = {rotationSnapshot,ticketSecretCopy,ticketCleanupRace,rotationReadBound};`})
    await page.waitForFunction(() => !!(globalThis as unknown as {rotationChecks?: unknown}).rotationChecks)
    const result = await page.evaluate(async () => {
      const checks = (globalThis as unknown as {rotationChecks:{rotationSnapshot:()=>Promise<{transactions:number;matched:boolean}>;ticketSecretCopy:()=>Promise<boolean>;ticketCleanupRace:()=>Promise<boolean>;rotationReadBound:()=>Promise<{rejected:boolean;reads:number}>}}).rotationChecks
      return {snapshot:await checks.rotationSnapshot(), secret:await checks.ticketSecretCopy(),race:await checks.ticketCleanupRace(),bound:await checks.rotationReadBound()}
    })
    expect(result).toEqual({snapshot:{transactions:1,matched:true},secret:true,race:true,bound:{rejected:true,reads:4097}})
  } finally { await page.close() }
})

it('explicit SeagullChannel migrates and opens a duplex stream through the common contract', async () => {
  const fixture = rtcFixture!
  const page = await browser.newPage()
  try {
    await page.goto(fixture.http + '/browser/')
    await page.addScriptTag({type:'module', content:"import {RpcClient,SeagullChannel} from '/browser/client.js'; globalThis.seagullExplicit = {RpcClient,SeagullChannel};"})
    await page.waitForFunction(() => !!(globalThis as unknown as {seagullExplicit?:unknown}).seagullExplicit)
    const result = await page.evaluate(async ({url, pub}) => {
      const sdk = (globalThis as unknown as {seagullExplicit:typeof import('../src/browser.js')}).seagullExplicit
      const channel = new sdk.SeagullChannel({url, serverPublicKey:pub, serverKeyID:'fixture'})
      const events: string[] = []
      const client = new sdk.RpcClient({channel, credentials:new TextEncoder().encode('fixture-token'), onSession:event => {if (event.session) events.push(event.session.activeTransport)}})
      try {
        await client.connect()
        for (let i=0; i<100 && client.session?.activeTransport !== 'webrtc'; i++) await new Promise(resolve => setTimeout(resolve, 50))
        if (client.session?.activeTransport !== 'webrtc') throw new Error('WebRTC migration missing')
        const io = await client.openStream<{Size:number}>('TestService.Duplex')
        await io.write(new Uint8Array([4,5,6])); await io.closeWrite()
        const bytes = await io.read(), reply = await io.result()
        return {transport:client.session.activeTransport, values:Array.from(bytes ?? []), size:Number(reply.Size), events}
      } finally {client.close()}
    }, {url:fixture.url, pub:fixture.pub})
    expect(result.transport).toBe('webrtc')
    expect(result.values).toEqual([4,5,6])
    expect(result.size).toBe(3)
    expect(result.events).toContain('webrtc')
  } finally {await page.close()}
})
