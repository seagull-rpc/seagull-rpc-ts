# Third-party components

Seagull RPC for TypeScript and JavaScript is available under the [Apache License 2.0](LICENSE). Dependencies retain their own licenses.

## Browser module

`npm run build` writes Vite's license report to `dist/THIRD_PARTY_NOTICES.md` and adds notices for Zstandard and its wrapper. The build also includes these notices, the Seagull license and its notice at the beginning of `dist/browser.js` and `driver/browser.js`. Copy the entire standalone file when redistributing it. See `package.json` and `package-lock.json` in the source repository for the dependency versions.

- `@bokuweb/zstd-wasm` includes an MIT-licensed wrapper and Zstandard under BSD-3-Clause. See the [license texts](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/NOTICE.zstd.md).
- `@msgpack/msgpack` is distributed under ISC.
- `@noble/hashes`, `@noble/post-quantum`, `p-memoize` and `mimic-function` are distributed under MIT.

## Go driver

Part of the type traversal in [driver/types.go](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/driver/types.go) was adapted from Wails v3.2.0. See the [original copyright notice and MIT license](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/driver/third_party/wails/LICENSE). The source repository tracks Go dependencies in `go.mod` and `go.sum`. The npm package contains the compiled SDK and documentation. The Go generator ships separately.
