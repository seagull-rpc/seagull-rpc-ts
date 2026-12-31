package driver

import (
	"go/token"
	"go/types"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/rpcgen"
)

func TestLanguageBindings(t *testing.T) {
	dto := types.NewNamed(types.NewTypeName(token.NoPos, nil, "Text", nil), types.NewStruct([]*types.Var{types.NewField(token.NoPos, nil, "Body", types.Typ[types.String], false)}, nil), nil)
	c := rpcgen.Client{Name: "demo", ClientsDir: t.TempDir(), Services: []rpcgen.Service{
		{Name: "Direct", Direction: rpcgen.Peer, Methods: []rpcgen.Method{
			{Name: "Send", Key: "Direct.Send", Request: dto, Response: dto, Prepare: "PrepareDirectSend", Route: "VirtualDirect.Send"},
			{Name: "Stream", Key: "Direct.Stream", Request: dto, Response: dto, Prepare: "PrepareDirectStream", Route: "VirtualDirect.Stream", Stream: rpcgen.Duplex},
		}},
		{Name: "Inbox", Direction: rpcgen.FromServer, Methods: []rpcgen.Method{
			{Name: "Receive", Key: "Inbox.Receive", Request: dto, Response: dto, Route: "Inbox.Receive"},
			{Name: "Stream", Key: "Inbox.Stream", Request: dto, Response: dto, Route: "Inbox.Stream", Stream: rpcgen.Duplex},
		}},
		{Name: "Chat", Direction: rpcgen.ToServer, Methods: []rpcgen.Method{{Name: "Stream", Key: "Chat.Stream", Request: dto, Response: dto, Stream: rpcgen.Duplex, Route: "Chat.Stream"}}},
	}}
	for _, d := range []rpcgen.Language{TypeScript{}, JavaScript{}} {
		rt, err := d.Runtime(c)
		if err != nil || rt.Execution != rpcgen.Virtual {
			t.Fatal(err)
		}
		out, err := d.Generate(c, rt)
		if err != nil || len(out) != 1 {
			t.Fatal(err)
		}
		src := string(out[0].Data)
		if !strings.Contains(src, "bindInboxReceive") || !strings.Contains(src, "VirtualDirect.Send") {
			t.Fatal(src)
		}
		if d.Name() == "typescript" {
			if !strings.Contains(src, "Body: string") || !strings.Contains(src, "@seagull/rpc") {
				t.Fatal(src)
			}
			for _, signature := range []string{
				"(from: string, q: API['Direct.Send']['request'], context: import('@seagull/rpc').HandlerContext)",
				"(from: string, q: API['Direct.Stream']['request'], io: import('@seagull/rpc').ByteStream, context: import('@seagull/rpc').HandlerContext)",
				"(q: API['Inbox.Receive']['request'], context: import('@seagull/rpc').HandlerContext)",
				"(q: API['Inbox.Stream']['request'], io: import('@seagull/rpc').ByteStream, context: import('@seagull/rpc').HandlerContext)",
			} {
				if !strings.Contains(src, signature) {
					t.Errorf("missing TypeScript signature %s", signature)
				}
			}
			continue
		}
		if len(rt.Files) != 1 || !strings.Contains(src, "./seagull.js") || strings.Contains(src, "API[") {
			t.Fatal(src)
		}
		if err := os.MkdirAll(dir(c), 0755); err != nil {
			t.Fatal(err)
		}
		for _, f := range append(out, rt.Files...) {
			if err := os.WriteFile(f.Path, f.Data, 0644); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := exec.LookPath("node"); err != nil {
			t.Skip("Node.js is required to run the generated module")
		}
		if err := os.WriteFile(filepath.Join(dir(c), "package.json"), []byte(`{"type":"module"}`), 0644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("node", "--input-type=module", "-e", `
import assert from 'node:assert/strict'
import { RpcClient, createClient, bindInboxReceive, bindInboxStream, bindDirectSend, bindDirectStream } from './api.gen.js'
import { ChannelNotSentError, ConnectionError, RpcError } from './seagull.js'
assert.equal(typeof RpcClient, 'function')
const originalSession = {sessionID: 'original'}
const session = new AbortController()
const request = new AbortController()
const context = {session: originalSession, signal: request.signal, trace: {traceparent: 'test-parent'}}
const stream = {}
const handlers = {}
const preparationTraces = []
let afterPrepare, prepareError, prepareCount = 0, peerCalls = 0
const client = {
  session: originalSession,
  signal: session.signal,
  register(k, h) { handlers[k] = h },
  registerStream(k, h) { handlers[k] = h },
  registerPeer(k, h) { handlers[k] = h },
  registerPeerStream(k, h) { handlers[k] = h },
  async call(k, q, {signal, trace}) {
    assert.match(k, /^VirtualDirect\.(Send|Stream)$/)
    signal.throwIfAborted()
    if (trace) assert.equal(trace, context.trace)
    preparationTraces.push(trace)
    prepareCount++
    if (prepareError) throw prepareError
    if (afterPrepare) afterPrepare(signal)
    return {Body: q.Body.trim()}
  },
  callPeer(id, k, q) {
    peerCalls++
    return handlers[k](id, q, request.signal, context)
  },
  openPeerStream(id, k, q) { return handlers[k](id, q, stream, request.signal, context) },
  openStream(k) {return k},
}
bindInboxReceive(client, async (q, origin) => {
  assert.equal(origin, context)
  return q.Body
})
bindInboxStream(client, async (q, io, origin) => {
  assert.equal(io, stream)
  assert.equal(origin, context)
  return q.Body
})
let directCalls = 0
bindDirectSend(client, async (id, q, origin) => {
  directCalls++
  assert.equal(origin, context)
  return id + ':' + q.Body
})
bindDirectStream(client, async (id, q, io, origin) => {
  assert.equal(io, stream)
  assert.equal(origin, context)
  return id + ':' + q.Body
})
const api = createClient(client)
const args = {Body: '  hello '}
assert.equal(await handlers['Inbox.Receive']({Body: 'ok'}, context), 'ok')
assert.equal(await handlers['Inbox.Stream']({Body: 'ok'}, stream, request.signal, context), 'ok')
assert.equal(await api.Direct.Send('a', args), 'a:hello')
assert.equal(await api.Direct.Stream('a', args), 'a:hello')
assert.deepEqual(preparationTraces, [undefined, context.trace, undefined, context.trace])
assert.equal(api.Chat.Stream({}), 'Chat.Stream')

// A delayed lane must not run virtual preparation in a different session.
client.session = {sessionID: 'replacement'}
const prepared = prepareCount
await assert.rejects(handlers['Direct.Send']('a', args, request.signal, context), ConnectionError)
await assert.rejects(handlers['Inbox.Receive'](args, context), ConnectionError)
assert.equal(prepareCount, prepared)
client.session = originalSession

// A replacement during preparation must not enter the application handler.
const replacement = new AbortController()
afterPrepare = () => { client.signal = replacement.signal }
await assert.rejects(handlers['Direct.Send']('a', args, request.signal, context), ConnectionError)
assert.equal(directCalls, 1)
client.signal = session.signal
await assert.rejects(api.Direct.Send('a', args), ChannelNotSentError)
assert.equal(peerCalls, 1)
client.signal = session.signal
afterPrepare = undefined

// A preparation rejection retains its server error, and never sends to the peer.
prepareError = new RpcError(409, 'preparation rejected')
await assert.rejects(api.Direct.Send('a', args), (error) => error === prepareError)
prepareError = new Error('preparation connection lost')
await assert.rejects(api.Direct.Send('a', args), (error) =>
  error instanceof ChannelNotSentError && error.cause === prepareError)
assert.equal(peerCalls, 1)
prepareError = undefined

const cancelled = new Error('caller disconnected')
const caller = new AbortController()
afterPrepare = (signal) => {
  caller.abort(cancelled)
  assert.equal(signal.reason, cancelled)
}
await assert.rejects(api.Direct.Send('a', args, caller.signal), (error) => error === cancelled)
assert.equal(peerCalls, 1)

afterPrepare = (signal) => {
  request.abort(cancelled)
  assert.equal(signal.reason, cancelled)
}
await assert.rejects(handlers['Direct.Send']('a', args, request.signal, context), (error) => error === cancelled)
assert.equal(directCalls, 1)
`)
		cmd.Dir = dir(c)
		if data, err := cmd.CombinedOutput(); err != nil {
			t.Fatal(string(data), err)
		}
	}
}
