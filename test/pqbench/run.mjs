// Run from any directory with node test/pqbench/run.mjs after npm install.
// The server listens only on loopback. Credentials and keys are ephemeral.
import { URL } from 'node:url'
import { createRequire } from 'node:module'

import process from 'node:process'
import console from 'node:console'
import { spawn, execFile as execFileCallback } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { promisify } from 'node:util'
import { build } from 'vite'
import { chromium } from 'playwright-core'

const root = new URL('../../', import.meta.url).pathname
const entry = new URL('../../src/index.ts', import.meta.url).pathname
const viteConfig = new URL('../../vite.browser.config.ts', import.meta.url).pathname
const dir = await mkdtemp(join(tmpdir(), 'seagull-pqbench-'))
const execFile = promisify(execFileCallback)
let browser
try {
  await execFile(
    'go',
    ['build', '-o', join(dir, 'server'), './test/pqbench/main.go'],
    { cwd: root },
  )
  await build({
    configFile: viteConfig,
    logLevel: 'error',
    build: { outDir: dir, emptyOutDir: false, lib: { entry, formats: ['es'], fileName: () => 'client.js' } },
  })
  if (process.env.BENCH_FIREFOX_PUPPETEER) {
    const puppeteer = createRequire(import.meta.url)(process.env.BENCH_FIREFOX_PUPPETEER)
    browser = await puppeteer.launch({
      browser: 'firefox',
      executablePath: process.env.SEAGULL_FIREFOX ?? '/usr/bin/firefox',
      headless: true,
    })
  } else {
    browser = await chromium.launch({
      executablePath: process.env.SEAGULL_CHROME ?? '/usr/bin/google-chrome',
      headless: true,
      args: ['--no-sandbox'],
    })
  }
  const versions = process.env.BENCH_VERSION
    ? [process.env.BENCH_VERSION]
    : process.env.BENCH_REVERSE
      ? ['v6', 'v5']
      : ['v5', 'v6']
  const results = {
    browser: await browser.version(),
    warmupConnect: 10,
    connectSamples: 60,
    warmupRPC: 20,
    rpcSamples: 200,
    results: {},
  }
  for (const version of versions) {
    if (!['v5', 'v6'].includes(version)) throw Error('BENCH_VERSION must be v5 or v6')
    const child = spawn(join(dir, 'server'), [dir, version], { stdio: ['ignore', 'pipe', 'pipe'] })
    let errors = ''
    child.stderr.on('data', (data) => {
      errors += String(data)
    })
    const lines = createInterface({ input: child.stdout })
    try {
      const config = JSON.parse(
        await Promise.race([
          once(lines, 'line').then((a) => a[0]),
          once(child, 'exit').then(() => {
            throw Error(errors)
          }),
        ]),
      )
      const goResponse = await globalThis.fetch(config.http + '/gobench')
      if (!goResponse.ok) throw Error(await goResponse.text())
      const go = await goResponse.json()
      const page = await browser.newPage()
      try {
        await page.goto(config.http)
        await page.addScriptTag({
          type: 'module',
          content:
            "import {RpcClient} from '/browser/client.js'; globalThis.BenchClient = RpcClient;",
        })
        await page.waitForFunction(() => typeof globalThis.BenchClient === 'function')
        const browserResult = await page.evaluate(
          async ({ url, pub, pqPublic }) => {
            const config = {
              url,
              serverPublicKey: pub,
              serverKeyID: 'bench',
              credentials: new Uint8Array(),
              enableWebRTC: false,
              enableResumption: false,
              ...(pqPublic ? { serverMLDSAPublicKey: pqPublic } : {}),
            }
            const stats = (values) => {
              values.sort((a, b) => a - b)
              return {
                samples: values.length,
                medianMs: (values[values.length / 2 - 1] + values[values.length / 2]) / 2,
                p95Ms: values[Math.ceil(values.length * 0.95) - 1],
              }
            }
            const connections = []
            for (let i = 0; i < 70; i++) {
              const start = globalThis.performance.now()
              const c = new globalThis.BenchClient(config)
              await c.connect()
              const elapsed = globalThis.performance.now() - start
              c.close()
              if (i >= 10) connections.push(elapsed)
            }
            const c = new globalThis.BenchClient(config)
            await c.connect()
            const calls = []
            try {
              for (let i = 0; i < 220; i++) {
                const start = globalThis.performance.now()
                const out = await c.call('BenchService.Echo', { Value: 'benchmark' })
                const elapsed = globalThis.performance.now() - start
                if (out.Value !== 'benchmark') throw Error('wrong echo')
                if (i >= 20) calls.push(elapsed)
              }
            } finally {
              c.close()
            }
            return { connect: stats(connections), rpc: stats(calls) }
          },
          { url: config.url, pub: config.pub, pqPublic: config.pqPublic },
        )
        results.results[version] = { go, browser: browserResult }
      } finally {
        await page.close()
      }
    } finally {
      lines.close()
      if (child.exitCode === null && child.signalCode === null) {
        const exit = once(child, 'exit')
        child.kill('SIGTERM')
        await exit
      }
    }
  }
  console.log(JSON.stringify(results, null, 2))
} finally {
  await browser?.close()
  await rm(dir, { recursive: true, force: true })
}
