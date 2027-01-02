# Seagull RPC client drivers

The [TypeScript client](src/index.ts) runs in the browser. Build a typed API from your Go contracts and use it from any web interface, including a plain HTML page. The compiled JavaScript runs on the user’s device without Node.js or an installed web app.

This repository also provides Node.js support, external [language drivers](driver/driver.go), and [Vue templates with Vuetify 4](frontend). For local development, place `seagull-rpc` and `seagull-rpc-ts` in sibling directories. The development [go.mod](go.mod) locates the Go framework through a relative `replace` directive.

[Install the SDK](#install-the-typescript-client) · [Generate an API](#generate-an-application-api) · [Middleware](#middleware) · [Browser](#browser) · [Go server and client](#go-server-and-client)

## Go server and client

Start with a Go monolith. The same service can later run on a worker selected with `rpc.NewNode`. The browser keeps the same API and server address. The [architecture diagram](https://github.com/seagull-rpc/seagull-rpc/blob/main/README.md#architecture) shows which parts come from the generator.

Try a Go server, a Go client, and a callback in one process with Git and Go 1.26.5 or newer. Run the example with the sibling framework checkout that declares the new Go module path.

```sh
(cd ../seagull-rpc && GOWORK=off go run ./examples/roundtrip)
```

The client calls `Greeting.Hello`. The server calls `Client.Format` on the caller before sending its reply. The program prints `HELLO, SEAGULL!`. [Complete source](https://github.com/seagull-rpc/seagull-rpc/blob/main/examples/roundtrip/main.go)

| Component | What it does |
| --- | --- |
| [Go server](https://github.com/seagull-rpc/seagull-rpc/blob/main/README.md#go-server) | Registers methods, authorizes sessions, enforces access rules and selects a local or remote executor. It can call back into clients and broadcast events. |
| [Go client](https://github.com/seagull-rpc/seagull-rpc/blob/main/README.md#go-client) | Runs local contract checks, makes typed calls, accepts callbacks and opens streams. The Wails app keeps this client in Go and exposes desktop operations to its UI through Wails bindings. |
| [TypeScript client](#browser) | Runs in a browser, calls the same services and receives events. The gateway runs any required Go [middleware](#middleware) on its behalf. |

Both clients start over WebSocket. The server can offer WebRTC to the browser or QUIC to the Go client. The [protocol diagram](https://github.com/seagull-rpc/seagull-rpc/blob/main/README.md#network-protocol) shows the upgrade and a nested callback. To compare the two implementations, [follow one chat message](https://github.com/seagull-rpc/seagull-rpc/blob/main/README.md#follow-a-chat-message) in [Seagull Example](https://github.com/seagull-rpc/seagull_example).

## Install the TypeScript client

Build the package from `main`. From the directory that contains your web project's folder, clone the SDK beside it and run the packaging target.

```sh
git clone --branch main https://github.com/seagull-rpc/seagull-rpc-ts.git
make -C seagull-rpc-ts package-sdk
```

The target writes `bin/seagull-rpc.tgz` and `bin/seagull-rpc.tgz.sha256` inside the SDK checkout. From your web project's directory, install the local archive.

```sh
npm install ../seagull-rpc-ts/bin/seagull-rpc.tgz
```

Use `@seagull/rpc` for the client API and `@seagull/rpc/seagull` for the standard browser channel. For a new project, the [Seagull CLI](https://github.com/seagull-rpc/seagull-rpc/blob/main/cmd/seagull/README.md) can scaffold a browser client using a local SDK checkout.

## Generate an application API

Register the language drivers your project needs in `cmd/rpcgen/main.go`.

```go
package main

import (
    "github.com/seagull-rpc/seagull-rpc/rpcgen"
    "github.com/seagull-rpc/seagull-rpc-ts/driver"
)

func main() {
    rpcgen.Main(driver.TypeScript{}, driver.JavaScript{})
}
```

The files `seagull/rpcgen.json` and `seagull/clients.json` define the paths
and the methods each client gets. Run `go tool rpcgen -languages` for a JSON
array of the language drivers registered by the project's `cmd/rpcgen`.
Run `go tool seagull generators` to list application templates.

In the [full template](frontend), the TypeScript browser client opens its own RPC
connection. In Wails, the Go `Home` service opens the session, prepares
the view state and reports role or channel changes. Vue imports
`Home.Open` and `Status` from the Wails bindings and subscribes to the
typed `home:changed` event. `--api-only` generates the API without
application shells or a UI. A Go-only project created with `--go-only`
does not require this repository.

Run the following commands from an application that already defines a
Chat service:

```sh
go tool seagull client kiosk --lang javascript
go tool seagull clients Chat --clients pwa,wails,kiosk
go tool seagull generate
```

TypeScript uses `@seagull/rpc`. The JavaScript driver emits two files
under `clients/apps/kiosk/src/generated`. Import `RpcClient` and
`createClient` from `api.gen.js`, and `SeagullChannel` from the
neighboring `seagull.js`. The latter embeds the browser SDK and WASM.
A browser with ES modules and Web Crypto can run it directly. Both
language drivers use the virtual client layer for Go client methods.

### Shared UI and Wails bindings

Use this SDK with a CLI from the matching release. Older CLI builds read the PWA and Wails application templates from the SDK checkout. The CLI now embeds those templates from [seagull-app-templates](https://github.com/seagull-rpc/seagull-app-templates).

The [browser](https://github.com/seagull-rpc/seagull-app-templates/blob/main/templates/pwa/frontend/pwa) and [Wails](https://github.com/seagull-rpc/seagull-app-templates/blob/main/templates/wails3/frontend/wails3) templates use a
single [npm workspace](frontend/workspace) in `clients/`. Put shared
components in `clients/shared/src`, images in its `assets` directory,
and public data in `data`. Applications import shared modules through
`@app/shared`. Pass data and actions through component interfaces so
each application can choose how to perform those actions.

On desktop, `rpcgen` generates the Go API for network calls. After
changing a Go service, run `make wails-bindings` from the generated
project root. Wails writes WebView types and functions to
`clients/apps/wails/frontend/bindings/`. Import the bindings as shown
in the [starter page](https://github.com/seagull-rpc/seagull-app-templates/blob/main/templates/wails3/frontend/wails3/src/pages/HomePage.vue.tmpl).
The equivalent command in `seagull_example` is `make bindings`.
The standard Wails build runs both generation steps.

### RPC models in TypeScript

`driver.TypeScript.Generate` walks the Go types of the selected
methods. It emits each named model once per client in `api.gen.ts`.
For example, `History.Messages` refers to the same `RPC_Message`
returned by `Chat.Send`. Use `API['Chat.Send']['response']` when you
need the response type for a specific method.

| Go type | RPC data type |
| --- | --- |
| `*T`, `[]T` | `T \| null`, `Array<T> \| null` |
| `map[string]T` | `Record<string, T> \| null` |
| `[]byte`, `[N]byte` | `Uint8Array \| null`, `Uint8Array & { length: N }` |
| `[N]T` | `Array<T> & { length: N }` |
| `int`, `uint`, `int64`, `uint64` | `number \| bigint`, depending on the MessagePack representation |
| `time.Time` | `Date` with millisecond precision |
| `json.RawMessage` | `Uint8Array \| null` |
| Custom Go type with `MarshalJSON` and `UnmarshalJSON` | `JSONValue` by default, or the value type of a registered handler |

The generator supports recursive declarations. Data must form a
finite tree. Embedded structs follow MessagePack rules. Use
`msgpack` tags to rename fields or apply `-`, `omitempty`,
`inline`, or `noinline`. JSON encoding uses its own tags. The
driver rejects non-string map keys and unsupported types with an
error that identifies the method and field path. Generated types
describe data at compile time. Go contracts validate requests.

#### Custom JSON values

With standard MessagePack, a Go type's JSON text travels in a string.
By default the client parses it with `JSON.parse` and serializes requests
with `JSON.stringify`. A decimal that emits a JSON string is a TypeScript
string by default. A handler can use the exact text, including large JSON
number literals, and returns the JSON text for requests and callback results.
The generator requires `UnmarshalJSON([]byte) error` wherever an application
type defines `MarshalJSON`, including response-only values and Go-only
applications. The JSON pair determines the encoding across all clients,
servers and workers, including when the type also has a binary codec.
For a Go pointer to a JSON-coded value, use `null` for a nil pointer and
import `JSONNull` from `@seagull/rpc` for a present pointer with a JSON null
value. A handler's `undefined` result, or its `null` result for a present
pointer, is exposed as `JSONPresent`. Read its `.value` in your application.
When sent back, Seagull passes the wrapped value to the handler's encoder.
An absent field remains `undefined`. Map keys with custom JSON codecs are
rejected. Use ordinary string keys for browser RPC maps.

Define handlers in application code and pass them to the client. The keys
are full Go type names, including the package import path. The generated
API infers the handler's value type from the client. Initialize it with
`createClient` or the generated callback bindings before making calls.

```ts
import { RpcClient, type JSONHandler } from '@seagull/rpc'
import { createClient } from './generated/api.gen.js'

type Amount = { decimal: string }

const amount: JSONHandler<Amount> = {
  decode: text => ({ decimal: JSON.parse(text) as string }),
  encode: value => JSON.stringify(value.decimal),
}

const client = new RpcClient({
  channel,
  jsonHandlers: { 'example.com/shop/money.Amount': amount },
})
const api = createClient(client)
await client.connect()
await api.Orders.Quote({ Price: { decimal: '12.50' } })
```

For upgrade and mixed-version deployments, follow the
[MessagePack JSON compatibility rules](https://github.com/seagull-rpc/seagull-rpc/blob/main/docs/protocol.md#json-values-in-messagepack).

Generated MessagePack APIs accept integral and fractional numbers for
both float widths. A finite value outside the float32 range raises
`RangeError`. Float32 values round to single precision. NaN and both
infinities round-trip as their IEEE values. The JavaScript MessagePack
encoder represents negative zero sent from TypeScript as integer zero.
The numeric checks on untyped fields still require `bigint` for unsafe
integers.

Update Go servers and workers before deploying generated clients that
send fractions to float32 fields. Older Go peers can reject these values.

Run `npm ci` and `go test -count=1 ./driver` to check the driver.
The tests compile the declarations with TypeScript and exchange binary
data between Go and Node.js.

The traversal of arrays, pointers, and primitive types is adapted
from [Wails v3.2.0](https://github.com/wailsapp/wails/blob/v3.2.0/v3/internal/generator/render/type.go).
Copyright (c) 2018-Present Lea Anthony. Keep the complete
[MIT license](driver/third_party/wails/LICENSE) with copies of the
driver and generator distributions that include this code. The RPC
generator runs independently of Wails.

After changing the library, run `npm run build`. The build updates
`driver/browser.js`, which Go embeds in the generator. Include the
updated file in the commit. Check changes with `go test ./driver`,
`npm run typecheck`, `npm run lint`, and `npm test`.

## Middleware

Write shared request checks in the [Go contract](https://github.com/seagull-rpc/seagull_example/blob/main/contracts/chat.go#L45) and run `go tool seagull generate`. The typed browser API selects the route for each method. No Go runtime is installed on the user’s device.

For example, calling `api.Chat.Send({ Body, OperationID })` in the [chat](https://github.com/seagull-rpc/seagull_example/blob/main/clients/apps/pwa/src/stores/chat.ts#L161) sends a single RPC to `VirtualChat.Send`. The gateway runs `Prepare`, `Validate`, `Middleware` and any `ClientMiddleware` using a read-only view of the session. It then forwards the prepared fields to `Chat.Send`. The gateway runs `BeforeRoute` before selecting a worker. The executor repeats the contract checks and runs any `ServerMiddleware` before the handler.

Methods without client steps use the ordinary route. Incoming callbacks and peer calls with client steps use a separate preparation call, so the gateway can see those arguments even if peer data later travels directly. Use the generated methods and bindings to keep this behavior when the contract changes.

A Go validator can return `rpc.Invalid("Body", "Enter a message")`. In the chat’s `clients/apps/pwa/src/` directory you can use the generated types to handle a field error in a submit function.

```ts
import { RpcError } from '@seagull/rpc'
import type { API, createClient } from './generated/api.gen'

export async function submit(
  api: ReturnType<typeof createClient>,
  message: API['Chat.Send']['request'],
  showBodyError: (message: string) => void,
) {
  try {
    return await api.Chat.Send(message)
  } catch (error) {
    if (error instanceof RpcError && error.code === 400 && error.field === 'Body') {
      showBodyError(error.message)
      return
    }
    throw error
  }
}
```

The [Go middleware guide](https://github.com/seagull-rpc/seagull-rpc/blob/main/README.md#middleware) includes a working validator, a service dependency, hook order, and the difference between client checks and server authorization.

## Server execution profiles

Use the same public server address for a monolith or a server backed
by worker nodes. Client rules select methods for TypeScript and
JavaScript generation. The generator uses `rpc.NewNode` declarations
and embedded markers to select Go executors. The client API excludes
worker nodes, their identities, and private `ServerOnly` methods.
The server enforces authorization, including for the concrete virtual
method.

A reply lost after sending a request can leave a committed change
unconfirmed. Gateway status 502 signals an unknown outcome. When
retrying `Chat.Send` in the [chat example](https://github.com/seagull-rpc/seagull_example/blob/main/README.md),
use the same `OperationID` and text. `Inbox.Receive` may arrive
before the reply. After signing in again, reconcile history by ID.
The [distributed execution guide](https://github.com/seagull-rpc/seagull-rpc/blob/main/docs/distribution.md)
describes failure and stream behavior.

## Seagull RPC client

The browser and Node.js client uses the standard Seagull channel with
**handshake v5 or v6**. It supports the WebSocket profile `ws` and
server-initiated browser WebRTC profile `webrtc`, bidirectional RPC,
notifications, uploads with deduplication, cancellation, and reconnect
with a new session. See the [wire RFC](https://github.com/seagull-rpc/seagull-rpc/blob/main/docs/protocol.md)
for the current contract.

For [v6](https://github.com/seagull-rpc/seagull-rpc/blob/main/docs/protocol.md#hybrid-version-6-handshake), pass the
trusted `serverMLDSAPublicKey` as a 1,952-byte Uint8Array or Base64,
alongside `serverPublicKey` and `serverKeyID`. The client requires
both signatures. If Web Crypto lacks native post-quantum operations,
the client uses JavaScript implementations from `@noble/post-quantum`
and keeps the v6 profile.

## Setup

From the repository root:

```bash
npm ci
npm run build
```

| Import | Purpose |
| --- | --- |
| `@seagull/rpc` | RPC client and contracts for standard and custom channels |
| `@seagull/rpc/seagull` | Standard logical channel and its configuration |
| `@seagull/rpc/serialization` | Standard MessagePack implementation |
| `@seagull/rpc/browser` | Standalone browser bundle with embedded Zstandard WASM |
| `@seagull/rpc/node` | Node.js file source and RpcClient |

Use Node.js **24.15.0 or newer**. The browser requires a secure context,
native WebSocket, Web Crypto with **X25519, Ed25519, HKDF, and AES-GCM**,
`bigint`, and `AbortSignal.any`. Browser integration tests exercise
Chrome. Other engines depend on their available Web Crypto algorithms.
The package contains `dist/`, the README, and licenses and notices.
Use a local npm package or the built `dist/browser.js` when working
without a registry.

## Browser

```ts
import { RpcClient } from '@seagull/rpc'
import { SeagullChannel } from '@seagull/rpc/seagull'

const channel = new SeagullChannel({
  url: 'wss://your-server.example/rpc',
  serverPublicKey: pinnedPublicKeyBase64,
  serverKeyID: expectedServerKeyID,
})
const client = new RpcClient({ channel, credentials: () => credentialsFromYourApplication() })

client.register('Client.Refresh', async (args, { signal }) => {
  signal.throwIfAborted()
  return refreshLocalPresentation(args)
})

await client.connect()
const result = await client.call('YourService.YourMethod', { /* application DTO */ })
const file = await client.upload(fileInput.files[0], {
  destination: storageSelector,
  signal: abortController.signal,
  onProgress: (confirmed, total) => updateProgress(confirmed, total),
})
// file.Hash is the 40-character hexadecimal SHA-1 digest of the raw content.
client.close()
```

### Logical channels and diagnostics

`RpcClient` uses one logical `RpcChannel`. The standard
`SeagullChannel` manages WebSocket, WebRTC migration, additional
streams, protection, key verification, and rotation. The standalone
`@seagull/rpc/browser` entry point exports both parts in a single file.

```ts
import { RpcClient, SeagullChannel } from '@seagull/rpc/browser'

const channel = new SeagullChannel({
  url: 'wss://your-server.example/rpc',
  serverPublicKey: pinnedPublicKeyBase64,
  serverKeyID: expectedServerKeyID,
})
const client = new RpcClient({
  channel,
  credentials: () => credentialsFromYourApplication(),
  telemetry: { record: event => recordLocalMetric(event) },
  logger: { log: event => recordLocalLog(event) },
})
await client.connect()
console.log(client.channelStatistics())
```

`RpcChannel.connect` receives a `signal`, a lazy `credentials()`
function, private `controls`, and the `ChannelTelemetry` and
`ChannelLogger` interfaces. The returned `ChannelSession` provides
`send`, `receive`, `openStream`, `acceptStream`, `cancel`,
`statistics`, `hold`, and `close`. A failure on one route is reported
as a `ChannelFailure` with the error and request ID. A channel with
multiple routes returns a `ChannelDelivery` for incoming requests and
cancellation messages. Use the same `origin` signal for each frame on
that route, and abort it when the route closes. For a request with an ID,
`reply` sends the response on the originating route or discards it if the
route closes. For one route, `receive` can return plain envelopes and
`send` carries replies. `ChannelStream` provides bidirectional message
exchange. A custom implementation calls
`credentials()` when needed, clears those bytes after use, establishes
and authenticates its own session, and implements the required
operations using its own transport and handshake. For the standard
channel, configure the serializer and compressor in
`SeagullChannelConfig`. Their implementation IDs must match the
format selected by the server.

For custom control RPCs, the channel receives `options.controls` as
a `ChannelControls` capability. During `connect`, before returning
the session, call `controls.register('probe', (args, signal) => ...)`.
After the session is established, use
`await controls.call<Reply>('probe', request, {signal, timeoutMs: 5000})`
to call the other side. Each reconnect gets a new capability, and
closing a session invalidates its capability. A control name contains
1 to 64 ASCII letters, digits, underscores, or hyphens and starts with
a letter. `attach` and `attached` are reserved. A handler should
observe its signal and keep secrets out of its errors. Control methods
use the namespace `_seagull.control.driver.<name>`, which is reserved
from application `call`, `register`, and batch.

For outbound peer calls, `openStream` receives a `peer` with
`target` and `method`, and the returned stream includes `peer.id`
and `peer.route`. For inbound peer streams, `acceptStream` returns
the sender's `peer.id` and optionally `peer.method`. The channel
selects the route and supports cancellation through `signal`.
Custom channels can implement their own routing.
`RpcChannel.close()` permanently closes the channel, including during
connection setup. A reconnect closes the old session while keeping
the channel available for the next `connect`.

If the channel can guarantee that it sent no part of a request, its
`send` method may reject with `new ChannelNotSentError(cause)`. The
SDK returns the original cause to the application and releases the
pending reply state. Reserve this marker for requests that could not
have reached the peer.

A server can end a session by setting `reset` on an ordinary RPC
response. The SDK closes the old session, ends its remaining calls,
and waits for an attempt to open a replacement before returning the
result. The attempt respects the remaining call deadline, its
`AbortSignal`, and a 20-second upper bound. If opening fails, an
otherwise successful RPC rejects with `SessionResetError`. If the
server returned a `RpcError`, that error is preserved and the opening
failure is available in `resetError`. A reset acknowledgment that
arrives after cancellation triggers a background replacement attempt
with a 20-second budget. The SDK never replays the original request.

Telemetry and logging default to no-ops. Applications can explicitly
implement `record` or `log` and forward approved fields to a local
receiver. Events `rpc.client` and `rpc.server` carry a safe method
name, outcome, duration, optional `errorID`, and W3C `traceparent`
and `tracestate` values. Channels select additional telemetry points.
Keep credentials, keys, and message contents out of attributes.

When `telemetry` is enabled, the SDK creates a W3C trace for calls
without an explicit context. You can also call `createTraceContext()`
and pass the result to `call`. To correlate a nested RPC, forward
the trace received by the handler:

```ts
client.register('Client.Refresh', async (args, context) => {
  return client.call('View.Load', args, context.trace ? { trace: context.trace } : {})
})
```

For `registerStream`, the context is the fourth argument, after
`signal`. For `registerPeerStream` it is the fifth, and for
`registerPeer` it is the fourth. Generated `bind*` functions pass
the original `HandlerContext` as the final argument. For an outbound
`openStream`, `openPeerStream`, or `callPeer`, pass
`{ trace: context.trace }` in the call options. Context is explicit,
so it works without Node.js or global async state. The SDK preserves
the supplied `traceparent` and `tracestate` across these calls.

`RpcError` preserves the server's optional `errorID`. This
32-character lowercase hexadecimal identifier can help locate the
corresponding diagnostic event.

Without a bundler, import the built `/path/to/dist/browser.js` in a
`<script type="module">`. The standalone bundle includes browser
dependencies and WASM and uses browser APIs. With a bundler, the main
entry point resolves the browser version of `@bokuweb/zstd-wasm`.
Set `wasmURL` to override the WASM asset URL. The first client
initializing a shared module instance selects its URL. Copies of
this SDK in one process coordinate initialization so each Zstandard
module initializes once. If loading fails, the next attempt can
retry. If the process also needs an older SDK without this
coordination, give it a separate Zstandard module instance or run
it in a separate process. Reinitializing the shared module disrupts
open compression contexts.

Obtain the pinned public key and key ID outside the new session
through a trusted channel. The application supplies credentials as
opaque bytes and handles HTTP login and password storage itself.
Server `PublicOrigin` must permit the browser origin. Browser
WebSockets cannot attach arbitrary HTTP headers. After HTTP upgrade,
the encrypted bootstrap is still required. Remote URLs require WSS.
Plain WS is allowed for localhost, 127.0.0.1, and ::1.

## Canceling requests on the Go server

The client sends a unary call's budget in `budget_us`. When its
`AbortSignal` fires or `timeoutMs` expires, the client queues a
cancellation signal behind the original request on the same channel.
A batch shares one request ID. Streams have a separate `stream_id`,
so the server handler can still receive cancellation after
`closeWrite()`. The standard TypeScript channel advertises `CancelRPC`.
Incoming requests use the signal described below, and the SDK sends remote
cancellation when the server advertises support.

Cancellation bounds the local wait and gives the server a chance to
stop processing. Side effects can already have occurred. If the
gateway returns `RpcError.code === 502`, the worker's outcome is
unknown. Apply your contract's idempotency rules when retrying
a mutation. The [end-to-end example](https://github.com/seagull-rpc/seagull-rpc/blob/main/docs/distribution.md)
uses `OperationID`.

## Registering classes as RPC services

Like Go's `Registry.RegisterService(instance)`, the TypeScript client
can register **all class methods with uppercase initials** under
`ClassName.Method`. The class name becomes part of the wire contract.

```ts
class AccountingService {
  private changes = 0

  async RefreshView(request: {WindowID: string}, {signal}: HandlerContext) {
    signal.throwIfAborted()
    this.changes++ // this is bound to the instance.
    await refreshView(request.WindowID)
    return {Success:true}
  }

  GetChanges() { return {Count: this.changes} }
  internalHelper() {} // A lowercase initial keeps this method local.
}

const accounting = new AccountingService()
client.registerService(accounting) // AccountingService.RefreshView, .GetChanges
await client.connect()

// When the service is no longer needed:
client.unregisterService(accounting)
```

Registration supports inherited and overridden prototype methods and
skips getters, static methods, and arrow functions defined as fields.
Names beginning with `_seagull.` are reserved. A duplicate name rejects
the entire registration. Methods receive `(args, context)` and can
be asynchronous.

TypeScript's `private` and `protected` modifiers do not restrict
runtime visibility. Give helpers lowercase initials or use native
`#private` methods to keep them out of the RPC service.

Minification can change `constructor.name`. Pass an explicit name to
keep the production RPC wire name stable:

```ts
client.registerService(accounting, 'AccountingService')
```

Use `register('Service.Method', handler)` and
`unregister('Service.Method')` for individual callbacks. Unregistering
one method leaves the others in place.

## Streaming between clients

The server must allow the method through `AllowPeer`. The receiver
registers a handler separate from its server callbacks. In this example,
`targetID` is the receiving session ID supplied by the server.

```ts
receiver.registerPeerStream('Example.Count', async (from, _args, io) => {
  let size = 0
  for (;;) {
    const data = await io.read()
    if (data === null) break
    size += data.byteLength
  }
  return { from, size }
})

const stream = await sender.openPeerStream<{ from: string, size: number }>(
  targetID, 'Example.Count',
)
try {
  await stream.write(new Uint8Array([1, 2, 3]))
  console.log(stream.route, await stream.result())
} finally {
  stream.close()
}
```

WebSocket uses the `relay` route. Two clients with active WebRTC can
use `webrtc`. If the direct connection cannot be established, the relay
forwards bytes through both sessions' active drivers. `peerTimeoutMs`
limits connection setup and defaults to 8,000 ms. Once the method has
been sent, the client leaves any retry to the application. Signaling
and relay routing trust the server.

## WebRTC migration

A browser with native `RTCPeerConnection` advertises `['ws', 'webrtc']`.
Set `enableWebRTC: false` to opt out. The server starts negotiation
over the encrypted WebSocket and sends an SDP offer. The browser replies
with an SDP answer and receives a reliable, ordered DataChannel.
A separate signed Seagull handshake and attach acknowledgment run over
that channel. Cutover uses the existing control phases and preserves
the RPC wire v5 format and application API.

If browser `iceServers` or the Go server's `RPC.WebRTC.ICEServers`
is empty or omitted, the defaults are
`stun:stun.cloudflare.com:3478` and `stun:stun.l.google.com:19302`,
as with QUIC/ICE. A nonempty custom list replaces the defaults in full,
including any TURN servers and their credentials. Signaling uses the
established Seagull RPC session. Some NATs and firewalls require TURN.
WebSocket and WebRTC can use different IP addresses.

The browser waits for negotiation or cancellation of the server offer.
The server sets the overall deadline through `RPC.NegotiationTimeout`
(default 20 seconds), covering SDP, ICE, DataChannel, and the attach
handshake.

If WebRTC setup fails, the original WebSocket continues to work.
After a successful transition, the server can drain and close that
WebSocket. If all carriers are lost, the application must reconnect.
Browser WebRTC uploads use the internal `_seagull.control.file.*`
methods. Independent QUIC upload streams are available in Go.
Active browser uploads retain their carrier through completion.
Node.js without native `RTCPeerConnection` uses WebSocket.

### Network loss and WebRTC health checks

A `connectionState` or `iceConnectionState` of `failed` or `closed`
immediately closes the carrier, even if the DataChannel is still
`open`. A `disconnected` state allows 5 seconds for ICE recovery.
Repeating the event cannot extend the grace period. Returning to
`connected` or `completed` ends the grace period once both states
have left `disconnected`. A `checking` or `connecting` transition
leaves any existing grace period in place.

The client also checks active WebRTC independently of application RPCs.
Five seconds after activation or the previous check, it requests one
byte through the authenticated `_seagull.control.speedtest.download`
method. The queued send has a 10-second budget. After sending, the
client allows another 10 seconds for a response. Any correlated reply,
including an `RpcError` for quota or an unsupported method, confirms a
live carrier. A response timeout closes the carrier with
`ConnectionError`. The probe uses the ordinary bounded queue,
encryption, and multiplexing. It appears in telemetry and speed-test
diagnostics.

If the queue is full or backpressure prevents the probe from being
sent before its deadline, the client checks again after 5 seconds.
An ordinary application timeout leaves a healthy session available.
With an available queue and running browser timers, a silent carrier
failure is detected within 15 seconds. A suspended browser tab can
delay the timers.

On carrier failure, `connected` becomes `false` immediately. Pending
RPCs on that carrier receive the original connection error. If another
carrier exists, the runtime waits up to 5 seconds for the server's
`fallback` request and replies with `fallback-ready`. Confirmed
fallback keeps the logical session. If no carrier remains or no
fallback arrives, the runtime emits `onSession(disconnected)` once.
For a silent failure this takes up to 20 seconds, including fallback,
under the timer and queue conditions above. Timers and checks are
canceled when the active carrier changes or the runtime closes.

The application reconnects through a fresh authorized handshake.
A new session ID, channel ID, and transport keys start with fresh
RPC and upload state. Late frames and ICE events from the old carrier
are dropped. The SDK leaves application retries to the caller because
a write might have completed before its reply was lost. Upload recovery
within a live logical session follows its separate contract.
WebSocket-only clients, including Node.js without WebRTC, do not start
WebRTC health timers.

## Server key rotation

The client's initial trust anchor is `serverPublicKey`. During a planned
rotation, the server can present a chain of transitions, each signed by
the previous and next keys. The client checks the order of the transitions,
both signatures on each transition, and the current handshake signature
before accepting the new key. Bootstrap, migration, and additional
streams share the same trust state.

Browsers store verified, signed transitions in IndexedDB and revalidate
them starting from the embedded key. Without IndexedDB, trust state
lives in the client instance. If the transition store cannot be accessed,
the connection fails with `RotationStorageError` to preserve established
trust. Concurrent tabs cannot overwrite a different transition. The
client rejects a return to a key that it already rotated away from.

For emergency replacement, `go tool seagull key reset` creates a new
identity without transition history. Distribute the new trusted key in
an application update. A planned rotation with `go tool seagull key rotate`
requires a valid current key pair and adds a signed transition. An
unrecognized trusted key causes `ServerKeyError` before credentials are
sent. For an unmanaged server with no transition history, the client
verifies the signature against its last trusted key, initially the one
embedded in the application. See the server documentation for the
operator procedure.

## Page reload and browser resumption

After the first successful wire v5 handshake and authorization, the
server can issue a single-use HMAC ticket with a 30-minute TTL when its
`Config.ResumptionIdentity` is set. For resumption, the browser stores a
non-extractable HMAC CryptoKey in IndexedDB. AES-GCM transport keys and
counters remain in memory. Signed public server key transitions are stored
separately from the ticket.

On reload, a fresh X25519 handshake verifies possession of the previous
ticket. The server issues a new ticket after ordinary authorization
succeeds again. Fresh AES-GCM transport keys are derived from X25519 and
the HMAC transcript, with counters initialized for the new keys. Each
ticket is single-use. A missing or expired ticket triggers an ordinary
full handshake with the same wire v5 format.

Client configuration includes `enableResumption` (enabled by default in
the browser) and `resumptionScope` (to separate users on the same origin).
Call `clearResumption()` on logout. For diagnostics,
`client.channelStatistics().resumed` tells whether the key was resumed.
Reloading creates a **new logical server session ID**. Resumption preserves
cryptographic continuity only. Outstanding RPCs, stream state, and server
in-memory state end with the original session. The new session still
requires credentials and authorization.

Go uses the same handshake, proof, and rotation. It stores the ticket in
one `Client` instance in memory. Set `Config.DisableResumption` to turn
it off, or call `ClearResumption()` on logout. Node.js without IndexedDB
performs the full handshake. See the shared contract in
[RFC §3.4](https://github.com/seagull-rpc/seagull-rpc/blob/main/docs/protocol.md#34-shared-go-and-typescript-wire-core-and-cryptographic-resumption).
Ordinary and resumed bootstrap share a default deadline of 20 seconds.
An unusable ticket permits one fresh attempt within that deadline.
`ServerKeyError` or cancellation ends the attempt and leaves the ticket
intact.

## Node.js

```ts
import { RpcClient } from '@seagull/rpc'
import { openFileSource } from '@seagull/rpc/node'
import { SeagullChannel } from '@seagull/rpc/seagull'

const channel = new SeagullChannel({
  url: configuredRpcUrl,
  serverPublicKey: pinnedPublicKey,
  serverKeyID: expectedServerKeyID,
})
const client = new RpcClient({ channel, credentials: credentialBytes })
await client.connect()
const source = await openFileSource('/absolute/path/scan.pdf')
try {
  const stored = await client.upload(source, { destination: storageSelector })
  console.log(stored.Hash)
} finally {
  await source.close()
  client.close()
}
```

`openFileSource` performs bounded positional reads. The caller closes
the file handle. Pass a Uint8Array or Buffer for data already in
memory. Blob and File are also supported. A custom `UploadSource`
exposes `size: bigint` and
`read(offset: bigint, length: number): Promise<Uint8Array>`.
Keep the source unchanged throughout hashing and transfer. The receiver
rejects size or digest mismatches. The caller signal, session signal, or
operation timeout can interrupt waiting for a stalled read. The provider
owns cleanup of any external resources.

## RPC and sessions

After connecting, `client.GetRole()` returns the current session role.
It may return `undefined` before connection or when there is no replica.
The server can change the role during authentication and reset it at
logout. Read it again after those operations to refresh the interface.
The client can read the system field. The server decides whether a
particular request is authorized.

- `call<T>(method, args?, {signal?, timeoutMs?})` returns a promise for the
  result. Concurrent calls are multiplexed by exact request ID.
- `callBatch(calls, options?)` sends 1 to 128 calls in a single
  `Seagull.Batch` request and returns one ordered `{result}` or
  `{error: RpcError}` per call. An empty array returns `[]` locally. A
  batch executes at most eight calls concurrently. Each call can succeed
  or fail independently, and automatic retries are disabled. Registered
  TypeScript handlers also accept batches initiated by Go.
- The client handles `Sessions.Broadcast` events marked
  `OrderedEvents: true` sequentially, awaiting each handler. A group
  has at most eight events. The first error ends the group. Full success
  sends one acknowledgment, `{Delivered: N}`. Update the driver and
  server together.
- `register(method, handler)` allows a specific inbound RPC. Unknown
  methods return `RpcError`. A handler can make RPC calls without
  blocking the reader. `unregister(method)` removes its registration.
  The `_seagull.` prefix is reserved. Pass `context.signal` to work
  that supports cancellation. It signals the request deadline, remote
  cancellation, or loss of the originating route or session.
- `notify(method, args?, options?)` sends a request without a correlated
  reply. Success confirms the local send only.
- `RpcError.code` and `message` preserve the wire values `Code` and `Msg`. The optional `field` identifies a rejected input. See [middleware](#middleware).
  `TimeoutError`, cancellation, and `ConnectionError` represent distinct
  outcomes.
- `ServerKeyError` extends `ConnectionError` and means the handshake
  could not verify the server key, a key transition, or `KeyID`. It is
  raised before bootstrap credentials are sent. Check the server address
  and application version.
- `RotationStorageError` extends `ServerKeyError` and indicates that
  browser storage for verified transitions is unavailable. Its
  `cause` contains the reason. Network, credentials, and timeout
  failures have separate error types or messages.
- `session` exposes the session ID, channel ID, and active transport.
  `channelStatistics()` reports the negotiated dictionary hash.
  `signal` ends with the current session, and `connected` indicates
  readiness.
- Telemetry events `rpc.client` and `rpc.server` include the method,
  duration, and outcome. `onSession` reports the connection lifecycle.
  Observer exceptions are ignored. The events omit payloads, credentials,
  and keys.
- `close()` permanently and idempotently closes the client, pending
  calls, and handlers. `reconnect()` after transport loss opens a fresh
  authenticated session. Create a new client after an explicit close.

The default handshake timeout is 8 seconds and the RPC timeout is
30 seconds. Timeout or cancellation releases the pending call and late
replies are ignored. A request that was already sent may still be
executed. Application RPCs require an explicit retry. The client calls
the credentials provider on each new connection attempt so the caller
can refresh authorization.

Incoming unary calls and batches have a ten-second upper limit. A shorter
deadline sent by the caller takes precedence. Every operation in a batch
shares the same request signal. After cancellation, the client stops
starting batch operations, while handlers already running can finish or
observe the signal. An expired deadline is returned as RPC code `408`,
and explicit cancellation as `499`, when a handler observes the signal
and the originating route is open. Active inbound streams use their
session-wide `stream_id`, so the handler can still observe explicit
cancellation after receiving the end-of-stream marker. Cancellation also
releases the stream when a read or write is blocked. When the deadline
expires and the writer is available, the receiver attempts to report `408`
on the original stream before closing it.

MessagePack int64 and uint64 values decode as **bigint**, including
small values that Go encoded with a 64-bit type. Binary fields decode as
Uint8Array. Use bigint for integers outside the safe Number range. Values
outside both the int64 and uint64 ranges are rejected. Decimal DTO values
remain strings. Check the range explicitly before converting values to
Number for display.

## Files and recovery

Upload computes SHA-1 and SHA-256, then calls the authorized private
method `_seagull.control.file.exists`. If the content is already present,
upload returns its hash. Otherwise it runs Begin, Chunk, and Finish.
Progress follows receiver-confirmed offsets. Empty files go through
Begin and Finish. The resolved promise confirms publication. Progress
can reach 100% before Finish. `onProgress` runs inline, and an exception
in the callback aborts the operation.

`retries` (default 2, range 0–16) limits the total number of recovery
attempts after lost acknowledgments **in the same live session**.
A Begin or Finish timeout retries the idempotent request. A Chunk timeout
uses Resume and the receiver's offset. If the Resume acknowledgment is
lost, retry with the same ResumeID. Application errors are returned to
the caller. Cleanup uses Abort with a generation check and a separate
1-second deadline. If an acknowledgment was lost, Begin obtains the
current generation before Abort. After transport loss, the server's
session and idle cleanup provide the final safeguard.

Losing every physical channel ends the logical session and its
transfers. After reconnecting, start a new upload. Exists will find the
content if the earlier Finish published it.

The low-level methods `beginUpload`, `uploadChunk`, `resumeUpload`,
`finishUpload`, and `abortUpload` accept protocol DTOs and validate
them at runtime. Their caller owns the transfer state machine. Use
`upload` for ordinary transfers. Download through an application RPC
that returns binary data. Each application defines its download methods
and access policy.

## Compression and incoming events

`SeagullChannel` accepts an optional `compression` setting. Omit it to
accept the server's policy. Pass `off` to disable compression for
this client.

```ts
const channel = new SeagullChannel({ ...channelOptions, compression: 'off' })
const client = new RpcClient({ channel })
await client.connect()
const { compression, dictionaryHash } = client.channelStatistics()
console.log(compression, dictionaryHash)
```

| Value | Behavior |
| --- | --- |
| `off` | Both directions use uncompressed data. The codec skips Zstandard WASM initialization. |
| `zstd` | Allows Zstandard without downloading a dictionary. |
| `zstd-dict` | Also allows a server dictionary. Storage across sessions is optional. |

`client.channelStatistics()` shows the negotiated `compression` mode.
With `zstd-dict`, `dictionaryHash` reports the SHA-256 digest after the
client verifies the dictionary and activates it on the channel. Ordinary
RPCs continue during this exchange. The compression policy is preserved
when migrating from WebSocket to WebRTC.

A custom `DictionaryStore` implements `load(hash, signal)` and
`save(hash, bytes, signal)`. Return `undefined` from `load` when the
dictionary is missing. Without a store, the client fetches the dictionary
over RPC and keeps it in session memory. A write failure still allows
use of verified bytes. If fetching fails, dictionaryless Zstandard
remains available.

Events from `Sessions.Broadcast` are delivered to ordinary
`client.register` handlers. The client preserves the order of groups
of up to eight events and acknowledges a group after the handlers
complete successfully. A handler returning `undefined` acknowledges a
single call with an empty object, equivalent to Go `struct{}`. New
connections use [mode negotiation](https://github.com/seagull-rpc/seagull-rpc/blob/main/protocol/README.md), so
update the browser build and server together.

Limits are 64 MiB for decompressed RPC messages, 16 KiB for the initial
exchange, 8 KiB for credentials, 1,024 concurrent calls, and 100 levels of
container nesting.

The decoder checks for truncated MessagePack headers before allocating memory.
Zstandard frame content size and window limits are checked before WASM allocation.

## Developer checks

The SDK and templates use TypeScript 7 and Oxlint. For Vue, `tsc --runExternalCode --noEmit` loads `@vue/content-mapper` from `tsconfig.json` and checks both scripts and templates in `.vue` files. The pinned Vue mapper is a prerelease. Review the configured modules and lockfile before allowing the compiler to execute external code. The scaffold test checks that the compiler catches deliberate mistakes in a Vue component.

```bash
npm ci
npm test
npm run typecheck
npm run lint
npm run build
go test ./driver
npm run test:scaffold
```

The [scaffold integration test](test/scaffold.mjs) runs the CLI in temporary projects, calls the Go server from TypeScript and JavaScript, changes the configured clients, builds the server without a UI, checks the TypeScript client in Chrome, and builds Wails. It requires Make, Chrome, and the Wails system dependencies. The copied driver can run independently of its own `dist` and `node_modules`. Frontend dependencies are installed in the generated projects.

Tests start the standard Go Seagull RPC WebSocket server through `httptest`,
using synthetic keys and in-memory storage. They require a repository
checkout, the Go version specified in `go.mod`, and Chrome. Set
`SEAGULL_CHROME=/absolute/path/to/chrome` to override
`/usr/bin/google-chrome`. This directory has its own Go module to keep the
fixture and npm dependencies outside a sibling module's `go test ./...`.

Vitest covers frozen vectors, Node and Chrome interoperability, dictionary
acceptance and rejection, upload recovery and cleanup, and cancellation races.
The browser matrix runs the standalone client as native ES modules in Chrome
and checks int64 and uint64 boundaries, multiplexed and nested RPC,
notifications, identity and origin errors, File and Blob sources,
byte-for-byte downloads, deduplication, and empty files.

Fault injection drops acknowledgments or alters a received WebSocket frame
while using the real Go receiver and browser Web Crypto. The matrix covers
Begin, Chunk, Resume, and Finish recovery, bounded retries, cancellation and
Abort, stalled reads, session loss, fresh reconnect, digest validation, and
generation fencing. Each scenario runs with an accepted and a declined
dictionary. Server counters verify publication and cleanup, including that
an Exists hit does not start a second Begin. Run the browser matrix on its own
with `npm test -- test/browser.test.ts`. Coverage is limited to local
fixtures and Chrome.

## Internal RPC controls and speed tests

The upload API (`client.upload`, `beginUpload`, `uploadChunk`,
`resumeUpload`, `finishUpload`, and `abortUpload`) uses the private
`_seagull.control.file.*` namespace. It requires a Seagull RPC server with
upload support. These methods are reserved for the SDK.

Measure throughput on the **active** WebSocket or WebRTC DataChannel:

```ts
const result = await client.speedTest()
console.log(result.transport, result.downloadMbps, result.uploadMbps)
```

At the user's request, the test transfers 4 MiB of random data in each
direction. The server quota is 32 MiB per minute per authenticated session.
The data stays in memory. Measured throughput includes protection and
protocol overhead.

The server can also measure throughput to a client. The runtime handles
the private speed controls automatically, with limits of 256 KiB per
request and 32 MiB per minute. An operator with the `SpeedTest.Run`
permission can call `await client.serverSpeedTest(endpointID)`. Its result
includes `ToClientMbps`, `FromClientMbps`, `Transport`,
`BytesPerDirection`, `ToClientDuration`, and `FromClientDuration`.
Durations are in nanoseconds and directions are relative to the server.
The default API timeout is 50 seconds and the server measurement timeout
is 45 seconds.

Concurrent `speedTest()` calls in one logical session share a measurement
through `p-memoize` with `cache: false`. Completed results are never cached.
`signal` and `timeoutMs` control each caller's wait, which defaults to
45 seconds. The measurement has a separate 45-second deadline and ends
when its session closes. A reconnect starts a fresh measurement and
callers each receive their own copy of the completed metrics.

## Optional WebRTC performance diagnostics

Run from the driver repository root:

```sh
npm run diagnose:webrtc -- /absolute/path/report.json
```

This separate local diagnostic runner builds the Go fixture, starts one
loopback server, launches Chrome, and warms up for 3 seconds before
measuring for 15 seconds per configuration. It writes JSON and a companion
HTML report. `SEAGULL_PERF_SECONDS` and `SEAGULL_PERF_WARM_SECONDS`
set the durations (0.1–60 seconds). `SEAGULL_PERF_SMOKE=1` restricts the
matrix to 16 KiB while keeping the configured durations. Set
`SEAGULL_CHROME` to select the browser executable. The runner enables
diagnostic endpoints and `PerfService` only in the test fixture through
`SEAGULL_PERF_DIAGNOSTIC=1`.

The matrix compares raw WebSocket and DataChannel with Seagull RPC over
WebSocket and WebRTC, in both directions, at 4, 16, 32, and 64 KiB. For
raw DataChannel that is the SCTP message size. For Seagull RPC it is the
application payload size with the standard 16 KiB carrier. Additional
experiments compare one and eight in-flight RPCs, raw DataChannel high/low
thresholds of 64/32, 256/128, and 1024/512 KiB, and a 4 ms artificial refill
delay. Production send settings remain the baseline.

Throughput uses **received** bytes, counted at an ordered completion marker
for the raw transport or by completed correlated RPCs. The JSON contains
browser getStats at 1 Hz where supported, raw Pion SCTP CWND/RWND/SRTT/MTU,
JavaScript send gaps, low-event to refill gaps, peak queue depth, server
write and wait times, event-loop delays, Go process CPU counters, and
browser CDP TaskDuration/ScriptDuration. The CDP values measure task time
rather than operating-system CPU time. Missing getStats fields stay absent.
Browser send and refill metrics describe browser output. For downloads
they cover requests and control messages. Use receiver or server metrics
for downstream gaps.

The raw Go sender uses explicit watermarks and `OnMessage`, while
production uses a detached stream without those watermarks. The raw-to-RPC
difference therefore includes transport and buffering behavior alongside
encryption and encoding. Go SCTP time series cover the raw path only.
The current Pion `Stats()` leaves `UnackData` unset, so its serialized
zero cannot measure in-flight bytes. The full RPC path reports the
browser's available stats, which may omit SCTP CWND and RWND. JavaScript
percentiles summarize the last 20,000 samples and Go gap percentiles use
the first 10,000. Headless Chrome runs with background timer throttling
disabled. One fixed-order loopback run cannot establish confidence
intervals, WAN/NAT/mobile performance, behavior after OS or tab
suspension, or the cause of a bottleneck.

To test Go runtime concurrency, repeat the reduced matrix with
`GOMAXPROCS=1`. This affects only the local fixture process. Compare
against a separate default run with the same payloads and durations.
Concurrency changes scheduling, garbage collection, and locking
simultaneously, so CPU seconds alone cannot establish a CPU bottleneck.

## Isolated local client benchmarks

```sh
npm run bench:clients
# Quick functional check:
npm run bench:clients -- --smoke --output /tmp/seagull-isolated-smoke
# Repeat the matrix with a specific test dictionary:
npm run bench:clients -- --dictionary ../seagull-rpc/protocol/testdata/v5/seagull.dict --output /tmp/seagull-isolated-dictionary
```

The runner measures the **Go client and Chrome** in sequence on one machine.
It measures local components independently of the RPC server, application
methods, WebSocket, and WebRTC. Chrome opens a temporary `file://` bundle
with production TypeScript modules and a WASM data URL. HTTP requests are
blocked. The suite uses `testing.B`, Vite, and an installed Chrome with
Playwright. Node.js coordinates the runs and writes the report.

The default matrix uses random and repeated binary data and record
fixtures with the same xorshift32 generator and layout in Go and TypeScript.
Nominal sizes are 4, 16, 32, and 64 KiB. The runner warms up for 100 ms and
takes three samples of 250 ms. Go also runs its standard calibration.
Setup, key import, payload preparation, and WASM initialization run outside
the timer. A dictionary is optional. Pass the same trained Zstandard
dictionary used by the production format with `--dictionary` to supply
it to both clients.

Stages cover allocation and copy, raw MessagePack encoding and decoding,
production compression and decompression, native AES-GCM encryption and
decryption, a production SecureFrames round trip, wire encoding and
decoding, and a local codec round trip. The last stage measures one
encode → seal → open → decode cycle independently of the network and
session dispatcher. Go wire decoding includes deferred typed argument
decoding. Each runtime uses its production settings, validation and native
DTOs, so comparable operations can have different instruction counts and
serialized sizes.

The runner writes JSON and HTML to
`docs/tasks/artifacts/seagull_isolated_clients.*`. Both include samples,
median, minimum and maximum µs/op, plaintext throughput, Go allocations,
runtime and CPU information, configuration, and source hashes. Browser
allocation values are `null` because they are unavailable. `workBytes`
counts plaintext MessagePack bytes, or raw fixture bytes for Copy.
Record sizes in KiB are nominal, and the report lists the actual encoded
lengths separately. Compare local latency and `workBytes`. The reported
throughput measures local processing. Allocation, garbage collection,
and cache conditions differ by stage, so subtracting timings does not yield
an exact CPU profile. Headless Chrome results describe this environment.

Options include `--sizes 4,16,32,64`, `--warm-ms 100`, `--sample-ms 250`,
`--repeats 3`, `--runtime both|go|browser`, `--output PREFIX`, and
`--dictionary PATH`. Set `SEAGULL_CHROME` to override
`/usr/bin/google-chrome`. Run the matrix with other benchmarks, builds,
and tests stopped. The runner leaves background processes running, so
their load can affect measurements.

The standard Go runner can also run the suite from the repository root:

```sh
GOWORK=off go -C ../seagull-rpc test ./channel/seagull/internal/diagnostics -run '^$' -bench BenchmarkClientStages -benchmem -benchtime=250ms -count=3
```

## License

Seagull RPC for TypeScript and JavaScript is available under the [Apache License 2.0](LICENSE). See the [notice](NOTICE) and [third-party component notices](THIRD_PARTY.md).
