import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: { environment: 'node', testTimeout: 20000, hookTimeout: 60000, restoreMocks: true },
})
