import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { copyFileSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { execPath } from 'node:process'
import { test } from 'node:test'
import { fileURLToPath, URL } from 'node:url'

const sdk = fileURLToPath(new URL('../', import.meta.url))

test('the release archive installs and builds in a clean browser project', (t) => {
  const root = mkdtempSync(join(tmpdir(), 'seagull-package-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const run = (file, ...args) => execFileSync(file, args, { cwd: root, stdio: 'inherit', timeout: 120000 })
  const archive = 'seagull-rpc.tgz'
  copyFileSync(join(sdk, 'bin', archive), join(root, archive))
  writeFileSync(join(root, 'package.json'), '{"name":"seagull-package-smoke","private":true,"type":"module"}\n')
  run('npm', 'install', './' + archive, '--package-lock', '--strict-peer-deps', '--prefer-offline', '--no-audit', '--no-fund')
  const lock = JSON.parse(readFileSync(join(root, 'package-lock.json'), 'utf8'))
  const digest = createHash('sha512').update(readFileSync(join(root, archive))).digest('base64')
  assert.equal(lock.packages['node_modules/@seagull/rpc'].integrity, 'sha512-' + digest)

  writeFileSync(join(root, 'index.html'), '<!doctype html>\n<title>Seagull package smoke test</title>\n<script type="module" src="/main.ts"></script>\n')
  writeFileSync(join(root, 'main.ts'), `
import { RpcClient } from '@seagull/rpc'
import { SeagullChannel } from '@seagull/rpc/seagull'

const channel = new SeagullChannel({
  url: 'ws://127.0.0.1:8787/rpc',
  serverPublicKey: new Uint8Array(32),
  serverKeyID: 'smoke',
})
const client = new RpcClient({ channel })
document.body.textContent = client.connected ? 'Connected' : 'Ready'
`)

  // Run the SDK's existing tooling with the consumer as its working directory.
  run(
    execPath, join(sdk, 'node_modules', 'typescript', 'bin', 'tsc'),
    '--noEmit', '--strict', '--skipLibCheck', '--target', 'es2022',
    '--module', 'esnext', '--moduleResolution', 'bundler', 'main.ts',
  )
  run(execPath, join(sdk, 'node_modules', 'vite', 'bin', 'vite.js'), 'build')
  assert.match(readFileSync(join(root, 'dist', 'index.html'), 'utf8'), /\/assets\/.*\.js/)
})
