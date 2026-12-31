.DEFAULT_GOAL := sdk
.NOTPARALLEL:
.PHONY: sdk check test browser verify package-sdk test-package-sdk

export GOWORK := off

sdk:
	npm ci --strict-peer-deps --no-audit --no-fund
	npm run build
	cmp dist/browser.js driver/browser.js

check: sdk
	npm run lint
	npm run typecheck
	go mod tidy -diff
	go vet ./...

test: check
	go test -count=1 ./...
	go test -race -count=1 ./...
	npm test

browser: sdk
	npm run test:scaffold
	go test -tags=browser -count=1 -run '^TestStandaloneBrowser$$' -v ./driver

verify: test browser test-package-sdk

package-sdk: sdk
	mkdir -p bin
	file=$$(npm pack --silent --pack-destination bin) && mv "bin/$$file" bin/seagull-rpc.tgz
	cd bin && sha256sum seagull-rpc.tgz > seagull-rpc.tgz.sha256

test-package-sdk: package-sdk
	node --test test/package-sdk.mjs
