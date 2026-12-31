import { fileURLToPath } from 'node:url'
import { build } from 'vite'
import { expect, it } from 'vitest'
import * as core from '../src/index.js'

it('bundles the RPC entry without the standard channel, codecs or Node runtime', async () => {
  const entry = fileURLToPath(new URL('../src/index.ts', import.meta.url))
  const dependencies = new Set<string>()
  await build({
    configFile: false,
    logLevel: 'error',
    plugins: [{
      name: 'record-core-module-graph',
      generateBundle() {
        for (const id of this.getModuleIds()) dependencies.add(id.replaceAll('\\', '/'))
      },
    }],
    build: {
      write: false,
      lib: { entry, formats: ['es'] },
    },
  })
  expect(dependencies).toContain(entry.replaceAll('\\', '/'))
  expect([...dependencies].filter(id =>
    /\/src\/(channel\/seagull\/|transports\/|serialization\.ts$|compression\.ts$|zstd\.ts$|browser\.ts$|node\.ts$)|node:|(?:@msgpack|@bokuweb|@noble\/post-quantum)\//.test(id),
  )).toEqual([])
  expect(core).toHaveProperty('RpcClient')
  expect(core).not.toHaveProperty('SeagullChannel')
  expect(core).not.toHaveProperty('messagePack')
})
