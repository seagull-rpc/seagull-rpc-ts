import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { spawn, execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { once } from 'node:events'
import { createInterface } from 'node:readline'

export async function startFixture(
  dictionary = false, browserDir?: string, webrtc = false,
  diagnostics: { hybrid?: boolean; speedTest?: boolean; slowSTUN?: boolean; performance?: boolean; tracing?: boolean } = {},
) {
  const dir = await mkdtemp(join(tmpdir(), 'seagull-ts-'))
  const binary = join(dir, 'fixture')
  // Compile the fixture under the repository's verified Go module, not the
  // TypeScript test directory's separate go.mod. Passing a .go file explicitly
  // also traverses the nested module boundary safely.
  const repositoryRoot = new URL('../', import.meta.url)
  await promisify(execFile)(
    'go',
    ['build', '-o', binary, './test/fixture/main.go', ...(diagnostics.performance ? ['./test/fixture/diagnostic.go'] : [])],
    { cwd: repositoryRoot, env: {...process.env, GOWORK: 'off'} },
  )
  const args = [dictionary ? new URL('../../seagull-rpc/protocol/testdata/v5/seagull.dict',import.meta.url).pathname : '']
  if (browserDir) args.push(browserDir)
  if (webrtc) args.push('webrtc')
  const child = spawn(binary, args, {
    stdio: ['ignore', 'pipe', 'pipe'],
    env: {
      ...process.env,
      SEAGULL_TEST_V6: diagnostics.hybrid ? '1' : '0',
      SEAGULL_TEST_TRACE: diagnostics.tracing ? '1' : '0',
      ...(diagnostics.performance ? {SEAGULL_PERF_DIAGNOSTIC:'1'} : {}),
      ...(diagnostics.speedTest ? {SEAGULL_DIAG_SPEEDTEST: '1'} : {}),
      ...(diagnostics.slowSTUN ? {SEAGULL_TEST_STUN_BLACKHOLE: '1'} : {}),
    },
  })
  let stderr = ''
  child.stderr.on('data', data => {
    stderr += String(data)
    if (diagnostics.speedTest) process.stderr.write(String(data))
  })
  const lines = createInterface({input:child.stdout})
  const startup = Promise.race([
    once(lines,'line').then(([line]) => JSON.parse(line as string) as {url:string;http:string;pub:string;pqPublic:string}),
    once(child,'exit').then(()=>{throw new Error('The Go fixture exited: '+stderr)}),
  ])
  const config = await startup
  return { ...config, async close() { lines.close(); child.kill('SIGTERM'); await once(child,'exit'); await rm(dir,{recursive:true,force:true}) } }
}
