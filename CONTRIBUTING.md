# Contributing to Seagull RPC for TypeScript and JavaScript

## Set up a local checkout

Check out [seagull-rpc](https://github.com/v-grabko1999/seagull-rpc) beside this repository. The relative Go module replacements expect these directory names. Use `GOWORK=off` to avoid picking up a parent workspace.

Use the Go toolchain from [CI](.github/workflows/ci.yml), Make, a C compiler and the Wails 3 system libraries (GTK 4 and WebKitGTK 6.0 on Linux). The UI build uses Node.js 24 and npm. Install Chrome to run the browser checks. End users of the browser build only need a supported browser. The [workflow](.github/workflows/ci.yml) lists the exact setup and checks.

```sh
export GOWORK=off
make verify
```

Push and pull request checks use the current `main` branch of each sibling. The workflow records all checked-out commit IDs. To repeat the check with the same source or verify a release, choose **Run workflow** on the original revision and enter each sibling's recorded commit or release tag.

## Prepare a change

Make runtime changes in the TypeScript sources. Rebuild `driver/browser.js` with `make sdk`. Test both the standalone browser module and the Go generator. Use `make package-sdk` to create the release asset and its SHA-256 file under `bin/`.

Run the relevant checks again after regeneration. Check `git diff --check`, review generated output and include new source files. Keep private identities, user data, local build products and test credentials out of Git. Describe observable behavior, migration steps and the tests you ran. Report security concerns [privately](SECURITY.md).

## Document public APIs

Follow [Go Doc Comments](https://go.dev/doc/comment). Start package overviews with `Package name` and exported declaration comments with the name of the symbol. Explain what callers can rely on, including zero values, ownership, concurrent use, cancellation and errors where relevant. Link related declarations with `[Name]` and put runnable examples in `example_test.go` with their expected output.
