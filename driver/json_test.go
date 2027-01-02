package driver

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"go/types"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seagull-rpc/seagull-rpc/channel/seagull"
	"github.com/seagull-rpc/seagull-rpc/rpc"
	"github.com/seagull-rpc/seagull-rpc/rpcgen"
	"github.com/seagull-rpc/seagull-rpc/server"
)

const binaryAmount = `
type Amount struct{ raw string }
func (a Amount) MarshalBinary() ([]byte, error) { return []byte(a.raw), nil }
func (a *Amount) UnmarshalBinary(data []byte) error { a.raw = string(data); return nil }
`

const jsonAmount = `
func (a Amount) MarshalJSON() ([]byte, error) { return []byte(a.raw), nil }
`

const decodeAmount = `
func (a *Amount) UnmarshalJSON(data []byte) error { a.raw = string(data); return nil }
`

func TestCustomCodecFieldHasTypeScriptType(t *testing.T) {
	const tree = "type Tree struct{ Title string; Price Amount; Next *Tree }"
	src, err := generateModel(t, binaryAmount+jsonAmount+decodeAmount+tree)
	if err != nil || !strings.Contains(src, `Title: string; Price: JSONType<H, "test/contract.Amount">`) {
		t.Fatalf("generation: %v\n%s", err, src)
	}
	for _, test := range []struct{ source, message string }{
		{binaryAmount, "implement MarshalJSON()"},
		{strings.ReplaceAll(binaryAmount, "Binary", "Msgpack"), "implement MarshalJSON()"},
		{binaryAmount + "func (Amount) MarshalJSON(int) ([]byte, error) { return nil,nil }\n", "implement MarshalJSON()"},
	} {
		if _, err := generateModel(t, test.source+tree); err == nil ||
			!strings.Contains(err.Error(), "Demo.Get request: Price:") || !strings.Contains(err.Error(), test.message) {
			t.Errorf("generation error = %v, want %q", err, test.message)
		}
	}
	pkg := checkModel(t, binaryAmount+jsonAmount+decodeAmount+tree+"\ntype Empty struct{}")
	c := rpcgen.Client{Services: []rpcgen.Service{{Name: "Demo", Direction: rpcgen.ToServer, Methods: []rpcgen.Method{{
		Name: "Get", Key: "Demo.Get", Route: "Demo.Get",
		Request: pkg.Scope().Lookup("Empty").Type().(*types.Named), Response: pkg.Scope().Lookup("Tree").Type().(*types.Named),
	}}}}}
	if _, err := (TypeScript{}).Generate(c, rpcgen.Runtime{Import: "@seagull/rpc"}); err != nil {
		t.Fatalf("response-only JSON type: %v", err)
	}
}

type amount struct{ raw string }

func (v amount) MarshalJSON() ([]byte, error) { return []byte(v.raw), nil }
func (v *amount) UnmarshalJSON(raw []byte) error {
	v.raw = string(raw)
	return nil
}
func (amount) MarshalBinary() ([]byte, error) { return nil, errors.New("unexpected binary codec") }
func (*amount) UnmarshalBinary([]byte) error  { return errors.New("unexpected binary codec") }

func TestGeneratedJSONClientRoundTrip(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node.js is required to run the generated client")
	}
	type Quote struct {
		Price  amount
		Extras map[string][]*amount
		Raw    json.RawMessage
		When   time.Time
	}
	type Empty struct{}
	pkg := checkModel(t, `import ("encoding/json"; "time")
`+binaryAmount+jsonAmount+decodeAmount+`
type Quote struct { Price Amount; Extras map[string][]*Amount; Raw json.RawMessage; When time.Time }
type Empty struct{}
`)
	dto := pkg.Scope().Lookup("Quote").Type().(*types.Named)
	empty := pkg.Scope().Lookup("Empty").Type().(*types.Named)
	c := rpcgen.Client{Name: "test", ClientsDir: t.TempDir(), Services: []rpcgen.Service{
		{Name: "Demo", Direction: rpcgen.ToServer, Methods: []rpcgen.Method{
			{Name: "Quote", Key: "Demo.Quote", Route: "Demo.Quote", Request: dto, Response: dto},
			{Name: "Stream", Key: "Demo.Stream", Route: "Demo.Stream", Request: dto, Response: dto, Stream: rpcgen.Input},
		}},
		{Name: "Client", Direction: rpcgen.FromServer, Methods: []rpcgen.Method{
			{Name: "Echo", Key: "Client.Echo", Request: dto, Response: dto},
			{Name: "Changed", Key: "Client.Changed", Request: dto, Response: empty},
		}},
	}}
	files, err := (TypeScript{}).Generate(c, rpcgen.Runtime{Import: "./seagull.js"})
	if err != nil {
		t.Fatal(err)
	}
	standalone, err := (JavaScript{}).Runtime(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir(c), 0755); err != nil {
		t.Fatal(err)
	}
	for _, file := range append(files, standalone.Files...) {
		if err := os.WriteFile(file.Path, file.Data, 0644); err != nil {
			t.Fatal(err)
		}
	}
	script, err := os.ReadFile("testdata/json-roundtrip.mjs")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir(c), "roundtrip.mjs"), script, 0644); err != nil {
		t.Fatal(err)
	}

	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	listener := seagull.NewServer(seagull.ServerConfig{SignPriv: key, KeyID: "roundtrip"})
	srv, err := server.New(nil, listener)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	sessions := rpc.NewSessions(8)
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "Demo.Quote", func(req rpc.Request, in, out *Quote) error {
		sessions.Track(req.Endpoint)
		sessions.BroadcastContext(req, func(s *rpc.Session) bool { return s.ID() == req.Session.ID() }, "Client.Changed", in)
		return req.Endpoint.CallContext(req, "Client.Echo", in, out)
	})
	rpc.BindStream(registry, "Demo.Stream", func(_ rpc.Request, in *Quote, stream io.Reader, out *Quote) error {
		*out = *in
		_, err := io.Copy(io.Discard, stream)
		return err
	})
	if err := srv.Start(t.Context(), server.Config{
		Registry: registry,
		Authorize: func(context.Context, []byte) (server.Authorization, error) {
			return server.Authorization{Permission: rpc.AllowOnly("Demo.Quote", "Demo.Stream")}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(listener.Handle())
	defer host.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, node, "roundtrip.mjs", "ws"+strings.TrimPrefix(host.URL, "http"), base64.StdEncoding.EncodeToString(pub))
	cmd.Dir = dir(c)
	if output, err := cmd.CombinedOutput(); err != nil {
		lines := strings.Split(string(output), "\n")
		for i, line := range lines {
			if len(line) > 1000 {
				lines[i] = line[:160] + " ..."
			}
		}
		t.Fatalf("%v\n%s", err, strings.Join(lines, "\n"))
	}
}

func TestJSONMapKeyRejected(t *testing.T) {
	pkg := checkModel(t, `
type Key string
func (Key) MarshalJSON() ([]byte,error) { return nil,nil }
func (*Key) UnmarshalJSON([]byte) error { return nil }
type Tree struct { Labels map[Key]int }
`)
	dto := pkg.Scope().Lookup("Tree").Type().(*types.Named)
	c := rpcgen.Client{Services: []rpcgen.Service{{Name: "Demo", Methods: []rpcgen.Method{{
		Name: "Get", Key: "Demo.Get", Route: "Demo.Get", Request: dto, Response: dto,
	}}}}}
	for _, lang := range []rpcgen.Language{TypeScript{}, JavaScript{}} {
		if _, err := lang.Generate(c, rpcgen.Runtime{}); err == nil || !strings.Contains(err.Error(), "Labels: map key") {
			t.Errorf("%s: expected custom JSON map key error, got %v", lang.Name(), err)
		}
	}
}

func TestJSONModelParametersAreSelective(t *testing.T) {
	src, err := generateModel(t, binaryAmount+jsonAmount+decodeAmount+`
type Plain struct { Title string; Next *Plain }
type Parent struct { Child *Tree }
type Tree struct { Plain Plain; Parent *Parent; Prices []*Amount }
`)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{"export type RPC_Plain = ", "Plain: RPC_Plain;", "RPC_Parent<H extends", "Child: RPC_Tree<H> | null"} {
		if !strings.Contains(src, part) {
			t.Errorf("missing %q in %s", part, src)
		}
	}
}

func TestJSONImportsCompileWithNoUnusedLocals(t *testing.T) {
	compiler, err := filepath.Abs("../node_modules/.bin/tsc")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(compiler); err != nil {
		t.Skip("npm ci before TypeScript checks")
	}
	for _, typ := range []string{"Amount", "*Amount"} {
		t.Run(typ, func(t *testing.T) {
			pkg := checkModel(t, binaryAmount+jsonAmount+decodeAmount+"type Tree struct{ Price "+typ+" }")
			dto := pkg.Scope().Lookup("Tree").Type().(*types.Named)
			c := rpcgen.Client{Services: []rpcgen.Service{{Name: "Demo", Methods: []rpcgen.Method{{
				Name: "Get", Key: "Demo.Get", Route: "Demo.Get", Request: dto, Response: dto,
			}}}}}
			files, err := (TypeScript{}).Generate(c, rpcgen.Runtime{Import: "./runtime.js"})
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "api.gen.ts"), files[0].Data, 0644); err != nil {
				t.Fatal(err)
			}
			const runtime = `
export type JSONHandlers = Record<string, unknown>
export type JSONType<H, K extends string> = K extends keyof H ? H[K] : unknown
export type JSONPointer<H, K extends string> = JSONType<H, K> | null
export declare class RpcClient<H> {
  readonly handlers: H
  GetRole(): string
  registerWireSchema(schema: unknown): void
  call<T>(name: string, args: unknown): Promise<T>
}
`
			if err := os.WriteFile(filepath.Join(dir, "runtime.d.ts"), []byte(runtime), 0644); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(compiler, "--ignoreConfig", "--strict", "--noUnusedLocals", "--noEmit", "--target", "es2022", "api.gen.ts")
			cmd.Dir = dir
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("compile generated API: %v\n%s", err, out)
			}
		})
	}
}
