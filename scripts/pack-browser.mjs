import { readFile, writeFile } from 'node:fs/promises'

// rpcgen distributes the standalone module as a single file. Keep attribution
// with it even when the consumer copies the bundle without its npm package.
const notices = 'dist/THIRD_PARTY_NOTICES.md'
const bundle = 'dist/browser.js'
const [licenses, zstd, source, license, notice] = await Promise.all(
  [notices, 'NOTICE.zstd.md', bundle, 'LICENSE', 'NOTICE'].map((path) => readFile(path, 'utf8')),
)
const text = [licenses, zstd].map((s) => s.trim()).join('\n\n').replace(/[ \t]+$/gm, '')
if (!licenses.trim() || text.includes('*/')) {
  throw new Error('Check the browser license file before embedding it')
}
const header = [notice, license, text].map((s) => s.trim()).join('\n\n')
const code = `/*!\n${header}\n*/\n${source}`
await writeFile(notices, text + '\n')
await writeFile(bundle, code)
await writeFile('driver/browser.js', code)
