import { defineConfig } from 'vite'

// The standalone ESM bundle includes browser dependencies and the WASM asset.
export default defineConfig({
  build: {
    emptyOutDir: false,
    license: { fileName: 'THIRD_PARTY_NOTICES.md' },
    // rpcgen embeds the complete ESM bundle in each project. Keep annotations
    // for tree shaking in subsequent builds. Rolldown removes the whitespace.
    rolldownOptions: {
      output: { minify: { codegen: true }, comments: { annotation: true } },
    },
    lib: { entry: 'src/browser.ts', formats: ['es'], fileName: () => 'browser.js' },
  },
})
