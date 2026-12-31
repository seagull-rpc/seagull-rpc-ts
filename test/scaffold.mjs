// Run after npm ci && npm run build in the SDK. The generated full app
// uses a clean copy of the driver, without dist or node_modules.
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { once } from 'node:events'
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { chromium } from 'playwright-core'

const { AbortSignal, URL, clearTimeout, fetch, process, setTimeout } = globalThis
const sdk = fileURLToPath(new URL('../', import.meta.url))
const framework = join(sdk, '../seagull-rpc')
const read = (root, name) => readFileSync(join(root, name), 'utf8')
function run(cwd, file, ...args) {
  execFileSync(file, args, {
    cwd, stdio: 'inherit', timeout: 300000,
    env: { ...process.env, GOWORK: 'off', GOFLAGS: '-buildvcs=false', npm_config_prefer_offline: 'true' },
  })
}

function project(t, name, ...args) {
  const dir = mkdtempSync(join(tmpdir(), 'seagull-' + name + '-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const root = join(dir, name)
  const driver = join(dir, 'seagull-rpc-ts')
  for (const path of ['go.mod', 'go.sum', 'src', 'driver', 'frontend']) {
    cpSync(join(sdk, path), join(driver, path), { recursive: true })
  }
  run(framework, 'go', 'run', './cmd/seagull', 'new', root, '--module', 'example.org/' + name, '--framework', framework, '--driver', driver, ...args)
  assert.ok(!existsSync(join(root, 'internal/client')))
  assert.ok(!existsSync(join(root, 'internal/storage')))
  return { root, cli: (...args) => run(root, 'go', 'tool', 'seagull', ...args) }
}

async function withServer(root, fn) {
  const key = read(root, 'seagull/server.pub').trim()
  const server = spawn(join(root, 'bin/seagull-server'), ['-addr', '127.0.0.1:0'], { cwd: join(root, 'bin') })
  let log = ''
  server.stderr.setEncoding('utf8').on('data', data => { log = (log + data).slice(-16384) })
  try {
    for (let i = 0; i < 250 && server.exitCode === null; i++) {
      const addr = /ws:\/\/(127\.0\.0\.1:\d+)\/rpc/.exec(log)?.[1]
      if (addr) {
        const response = await fetch('http://' + addr + '/', { signal: AbortSignal.timeout(1000) }).catch(() => undefined)
        if (response) return await fn(addr, key, response)
      }
      await delay(40)
    }
    assert.fail('server did not start: ' + log)
  } finally {
    if (server.exitCode === null && server.signalCode === null) {
      const exit = once(server, 'exit')
      const timer = setTimeout(() => server.kill('SIGKILL'), 10000)
      server.kill('SIGTERM')
      try { assert.equal((await exit)[0], 0) } finally { clearTimeout(timer) }
    }
  }
}

test('API-only client policies, virtual calls, removal and regeneration', { timeout: 300000 }, async t => {
  const { root, cli } = project(t, 'apionly', '--api-only')
  for (const path of ['clients/apps/wails', 'clients/apps/pwa/package.json', 'clients/apps/pwa/src/connection.ts']) {
    assert.ok(!existsSync(join(root, path)), path)
  }
  cli('client', 'console', '--lang', 'javascript')
  cli('client', 'agent', '--lang', 'go')
  cli('service', 'Notes', '--clients', 'pwa,wails,console,agent')
  cli('contract', 'Notes', 'Echo', '--public')
  cli('contract', 'Notes', 'Private', '--roles', 'editor,admin', '--clients', 'agent')
  cli('contract', 'Notes', 'Archive', '--public', '--clients', 'console')
  cli('build')
  const ts = 'clients/apps/pwa/src/generated/api.gen.ts'
  const js = 'clients/apps/console/src/generated/api.gen.js'
  const go = 'internal/generated/clients/agent/api_gen.go'
  assert.match(read(root, go), /Private\(/)
  assert.doesNotMatch(read(root, 'internal/generated/clients/wails/api_gen.go'), /Private|Archive/)
  assert.doesNotMatch(read(root, ts), /Private|Archive/)
  assert.doesNotMatch(read(root, js), /Private/)
  assert.match(read(root, js), /Archive/)
  // API-only TypeScript uses an installed SDK. The JS client is standalone.
  mkdirSync(join(root, 'node_modules/@seagull'), { recursive: true })
  symlinkSync(sdk, join(root, 'node_modules/@seagull/rpc'))
  writeFileSync(join(root, 'package.json'), '{"type":"module"}\n')
  run(root, join(sdk, 'node_modules/.bin/tsc'), '--target', 'es2022', '--module', 'nodenext', '--strict', '--skipLibCheck', '--outDir', 'compiled', ts)
  await withServer(root, async (addr, key, response) => {
    assert.equal(response.status, 404)
    for (const path of [js, 'compiled/api.gen.js']) {
      const { createClient, RpcClient } = await import(pathToFileURL(join(root, path)).href)
      const driver = path === js ? pathToFileURL(join(root, 'clients/apps/console/src/generated/seagull.js')).href
        : pathToFileURL(join(sdk, 'dist/channel/seagull/index.js')).href
      const { SeagullChannel } = await import(driver)
      const channel = new SeagullChannel({ url: 'ws://' + addr + '/rpc', serverKeyID: 'local', serverPublicKey: key })
      const conn = new RpcClient({ channel, credentials: new Uint8Array() })
      try {
        await conn.connect({ signal: AbortSignal.timeout(10000) })
        const api = createClient(conn)
        const reply = await api.Notes.Echo({ Value: path })
        assert.equal(reply.Value, path)
        assert.equal(api.Notes.Private, undefined)
        if (path === js) assert.equal((await api.Notes.Archive({ Value: 'archive' })).Value, 'archive')
        else assert.equal(api.Notes.Archive, undefined)
      } finally { conn.close() }
    }
  })
  const hand = 'clients/apps/console/src/main.mjs'
  writeFileSync(join(root, hand), '// local code\n')
  const before = [read(root, ts), read(root, go)]
  cli('client', 'console', '--remove')
  cli('generate')
  assert.deepEqual([read(root, ts), read(root, go)], before)
  assert.equal(read(root, hand), '// local code\n')
  for (const file of [js, 'clients/apps/console/src/generated/seagull.js']) assert.ok(!existsSync(join(root, file)))
  assert.deepEqual(JSON.parse(read(root, 'seagull/clients.json')).methods['Notes.Archive'], [])
  cli('check')
})

function verifyToolchain(root, path) {
  const cwd = join(root, path)
  const manifest = JSON.parse(read(cwd, 'package.json'))
  const installed = name => JSON.parse(read(root, 'clients/node_modules/' + name + '/package.json'))
  assert.match(installed('typescript').version, /^7\./)
  assert.match(manifest.scripts.lint, /^oxlint /)
  assert.ok(!manifest.devDependencies.eslint && !manifest.devDependencies['vue-tsc'])
  assert.ok(existsSync(join(cwd, '.oxlintrc.json')))
  // Verify both checks against Vue source, not just their command exit codes on valid input.
  let probe = join(cwd, 'src', 'SeagullCheck.vue')
  const fails = (command, input, diagnostic) => {
    writeFileSync(probe, input, { flag: 'wx' })
    try {
      assert.throws(() => execFileSync('npm', ['run', command], { cwd, encoding: 'utf8', stdio: 'pipe' }),
        error => error.status > 0 && diagnostic.test(error.stdout + error.stderr))
    } finally { rmSync(probe) }
  }
  fails('lint', '<script setup lang="ts">const value: any = 1</script><template>{{ value }}</template>', /no-explicit-any/)
  fails('typecheck', '<script setup lang="ts">const value = 1</script><template>{{ value.toUpperCase() }}</template>', /TS2339.*toUpperCase/)
  probe = join(root, 'clients/shared/src/SharedCheck.vue')
  fails('lint', '<script setup lang="ts">const value: any = 1</script><template>{{ value }}</template>', /no-explicit-any/)
  fails('typecheck', '<script setup lang="ts">const value = 1</script><template>{{ value.toUpperCase() }}</template>', /TS2339.*toUpperCase/)
}

test('generated Vue clients use the shared logo as favicon', { timeout: 300000 }, t => {
  const { root } = project(t, 'favicon', '--clients', 'pwa,wails3')
  const shared = join(root, 'clients/shared/assets/logo.svg')
  assert.match(readFileSync(shared, 'utf8'), /<svg/)
  for (const client of ['pwa', 'wails/frontend']) {
    const path = join(root, 'clients/apps', client, 'index.html')
    const html = readFileSync(path, 'utf8')
    assert.match(html, /<html lang="en">/)
    const icon = /<link\s+rel="icon"\s+type="image\/svg\+xml"\s+href="([^"]+)"/.exec(html)
    assert.ok(icon, path)
    assert.equal(resolve(dirname(path), icon[1]), shared)
  }
  run(root, 'make', 'pwa-ui', 'GOFLAGS=-seagull-no-go-for-ui')
  const dist = join(root, 'clients/apps/pwa/dist')
  const built = readFileSync(join(dist, 'index.html'), 'utf8')
  const icon = /<link\s+rel="icon"\s+type="image\/svg\+xml"\s+href="([^"]+)"/.exec(built)
  assert.ok(icon, 'built index must contain an icon')
  if (icon[1].startsWith('data:')) {
    assert.match(decodeURIComponent(icon[1]), /<svg/)
  } else {
    assert.match(readFileSync(join(dist, icon[1].replace(/^\//, '')), 'utf8'), /<svg/)
  }
})

test('one frontend at a time, adding a second generator preserves the existing client', { timeout: 300000 }, t => {
  for (const initial of ['pwa', 'wails3']) {
    const { root, cli } = project(t, 'start' + initial, '--clients', initial)
    const desktop = initial === 'wails3'
    const existing = desktop ? 'wails/frontend' : 'pwa'
    const next = desktop ? 'pwa' : 'wails'
    const base = join(root, 'clients/apps')
    const old = read(base, existing + '/package.json')
    const brand = join(root, 'clients/shared/data/app.json')
    writeFileSync(brand, '{"name":"Моя програма"}')
    const logo = join(root, 'clients/shared/assets/logo.svg')
    const svg = readFileSync(logo, 'utf8')
    assert.match(svg, /<svg/)
    assert.ok(!existsSync(join(base, next)))
    cli('client', next, '--generator', desktop ? 'pwa' : 'wails3')
    assert.equal(read(base, existing + '/package.json'), old)
    assert.equal(readFileSync(brand, 'utf8'), '{"name":"Моя програма"}')
    assert.equal(readFileSync(logo, 'utf8'), svg)
    assert.ok(existsSync(join(root, 'cmd/wails/main.go')))
    assert.ok(!existsSync(join(base, 'shared')))
    for (const client of ['pwa', 'wails/frontend']) {
      assert.match(read(base, client + '/package.json'), /"oxlint":/)
      assert.match(read(base, client + '/tsconfig.json'), /"@vue\/content-mapper"/)
      assert.ok(existsSync(join(base, client, '.oxlintrc.json')))
    }
    cli('check')
  }
})

test('standalone PWA, stateful desktop screen and headless server builds', { timeout: 600000 }, async t => {
  const { root, cli } = project(t, 'twoui')
  cli('service', 'Notes', '--clients', 'pwa,wails')
  cli('contract', 'Notes', 'Echo', '--public')
  const pwa = 'clients/apps/pwa'
  const wails = 'clients/apps/wails'
  const webview = wails + '/frontend'
  const home = read(root, webview + '/src/pages/HomePage.vue')
  assert.doesNotMatch(home, /RpcClient|SeagullChannel|@seagull|WebSocket|Call\.By(?:ID|Name)/)
  assert.match(home, /bindings\/example\.org\/twoui\/clients\/apps\/wails'/)
  assert.match(home, /await Home\.Open\(\)/)
  assert.match(read(root, wails + '/connection.go'), /internal\/generated\/clients\/wails/)
  assert.doesNotMatch(read(root, pwa + '/src/connection.ts'), /@wailsio/)
  assert.ok(!existsSync(join(root, webview, 'src/generated')))
  assert.match(read(root, wails + '/seagull.mk'), /wails3@.*generate bindings/)
  assert.doesNotMatch(read(root, wails + '/seagull.mk'), /src\/generated/)
  // Building the frontend from an existing API must work without a Go build.
  run(root, 'make', 'pwa-ui', 'GOFLAGS=-seagull-no-go-for-ui')
  assert.ok(!existsSync(join(root, 'bin/seagull-server')))
  assert.ok(!existsSync(join(root, webview, 'node_modules')))
  assert.ok(!existsSync(join(root, 'clients/node_modules/@wailsio/runtime')))
  verifyToolchain(root, pwa)
  run(root, 'make', 'server')
  await withServer(root, async (_, __, response) => { assert.equal(response.status, 404) })
  const lockfile = read(root, 'clients/package-lock.json')
  run(root, 'make', 'pwa', 'NPM_DEPS=ci')
  assert.equal(read(root, 'clients/package-lock.json'), lockfile)
  // Start the original executable and its original embedded site after
  // two offline rotations. Reload must resume from the persisted key.
  const embedded = read(root, 'seagull/server.pub').trim()
  cli('key', 'rotate')
  cli('key', 'rotate')
  assert.ok(!existsSync(join(root, webview, 'node_modules')))
  await withServer(root, async (addr, key, response) => {
    assert.equal(response.status, 200)
    assert.notEqual(embedded, key)
    assert.ok(readFileSync(join(root, 'bin/seagull-server')).includes(embedded))
    const browser = await chromium.launch({ channel: 'chrome', headless: true })
    try {
      const page = await browser.newPage()
      const errors = []
      page.on('pageerror', error => errors.push(error.message))
      page.on('response', response => {
        if (new URL(response.url()).pathname === '/favicon.ico' && !response.ok()) errors.push('favicon.ico: ' + response.status())
      })
      const requests = []
      page.on('websocket', socket => socket.on('framesent', ({ payload }) => {
        if (typeof payload !== 'string' || !payload.startsWith('{')) return
        const frame = JSON.parse(payload)
        if (frame.type === 'handshake_request') requests.push(frame.trusted_key)
      }))
      await page.goto('http://' + addr + '/')
      const icon = await page.locator('link[rel="icon"]').getAttribute('href')
      assert.ok(icon)
      const iconResponse = await page.evaluate(url => fetch(url).then(response => ({ok: response.ok, type: response.headers.get('content-type')})), icon)
      assert.ok(iconResponse.ok && iconResponse.type?.includes('image/svg+xml'))
      assert.equal(await page.locator('.v-app-bar-title').innerText(), 'Seagull')
      assert.ok(await page.locator('.v-app-bar-title img').evaluate(el => el.complete && el.naturalWidth > 0))
      assert.equal(await page.getByRole('textbox').count(), 0)
      await page.getByText('webrtc', { exact: true }).waitFor({ timeout: 15000 })
      const button = page.getByRole('button', { name: 'Check channel' })
      await button.click()
      assert.equal(await page.getByText('webrtc', { exact: true }).isVisible(), true)
      assert.equal(requests[0], embedded)
      requests.length = 0
      await page.reload()
      await page.getByText('webrtc', { exact: true }).waitFor({ timeout: 15000 })
      assert.equal(requests[0], key)
      assert.deepEqual(errors, [])
    } finally { await browser.close() }
  })
  // No PWA toolchain or assets are available when building Wails.
  rmSync(join(root, 'clients/node_modules'), { recursive: true })
  rmSync(join(root, pwa, 'node_modules'), { recursive: true, force: true })
  rmSync(join(root, pwa, 'dist'), { recursive: true })
  run(root, 'make', 'wails', 'NPM_DEPS=ci')
  assert.equal(read(root, 'clients/package-lock.json'), lockfile)
  const desktop = readFileSync(join(root, 'bin/seagull-desktop'))
  assert.ok(desktop.includes(read(root, 'seagull/server.pub').trim()))
  assert.ok(!desktop.includes(readFileSync(join(root, '.seagull/rpc.key')).subarray(0, 32)))
  assert.doesNotMatch(read(root, wails + '/application.go'), /public-key/)
  assert.ok(!existsSync(join(root, 'clients/node_modules/@bokuweb/zstd-wasm')))
  const local = webview + '/bindings/example.org/twoui/clients/apps/wails'
  run(root, 'go', 'test', './clients/apps/wails')
  assert.match(read(root, wails + '/home.go'), /wails\.Bridge\[\*Client\]/)
  assert.match(read(root, wails + '/home.go'), /\.Session\(\)\.Stats\(\)/)
  assert.match(read(root, local + '/models.ts'), /interface Status\b/)
  const events = read(root, webview + '/bindings/github.com/wailsapp/wails/v3/internal/eventdata.d.ts')
  assert.match(events, /"home:changed": .*\.Status;/)
  assert.doesNotMatch(home, /setInterval|as Status\b|\.GetRole\(/)
  const service = read(root, local + '/home.ts')
  assert.match(service, /automatically generated/)
  assert.match(service, /function Open\(\)/)
  assert.match(service, /@wailsio\/runtime/)
  assert.doesNotMatch(service, /Notes|RpcClient|SeagullChannel|@seagull/)
  assert.ok(!existsSync(join(root, webview, 'src/generated')))
  assert.ok(!existsSync(join(root, wails, 'src/generated')))
  assert.ok(existsSync(join(root, 'internal/generated/clients/wails/api_gen.go')))
  verifyToolchain(root, webview)
  assert.ok(existsSync(join(root, 'bin/seagull-desktop')))
  assert.ok(!existsSync(join(root, pwa, 'node_modules')))

  // A developer extends the registered Go service. Wails must discover both
  // the new method and its model without changing RPC contracts or templates.
  const rpcAPI = read(root, 'internal/generated/clients/wails/api_gen.go')
  writeFileSync(join(root, wails, 'preview.go'), `package desktop

import "strings"

type Draft struct { Title, Body string }
type Summary struct { Heading string; Words int }

func (h *Home) Preview(d Draft) Summary {
  return Summary{Heading: strings.TrimSpace(d.Title), Words: len(strings.Fields(d.Body))}
}
`, { flag: 'wx' })
  run(root, 'make', 'wails-bindings')
  assert.match(read(root, local + '/home.ts'), /function Preview\(/)
  assert.match(read(root, local + '/models.ts'), /interface Draft\b/)
  assert.match(read(root, local + '/models.ts'), /interface Summary\b/)
  assert.equal(read(root, 'internal/generated/clients/wails/api_gen.go'), rpcAPI)
  assert.ok(!existsSync(join(root, webview, 'src/generated')))
  writeFileSync(join(root, webview, 'src', 'preview.ts'), `import { Home, type Summary } from '../bindings/example.org/twoui/clients/apps/wails'
export async function preview(): Promise<Summary> {
  return await Home.Preview({ Title: ' Чернетка ', Body: 'Локальна дія' })
}
`, { flag: 'wx' })
  run(join(root, webview), 'npm', 'run', 'typecheck')
})
