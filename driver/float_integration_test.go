package driver

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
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

func TestGeneratedFloatClientRoundTrip(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node.js is required to run the generated client")
	}
	type Floats struct {
		Small     float32
		SmallPtr  *float32
		SmallList []float32
		Wide      float64
		WidePtr   *float64
		WideList  []float64
		When      time.Time
		History   []*time.Time
		Raw       json.RawMessage
		Failure   rpc.Error
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "floats.go", `package contract
import ("time"; "encoding/json")
type Clock = time.Time
type Failure struct { ErrorID, Field string; Code int; Msg string }
type Floats struct {
 Small float32; SmallPtr *float32; SmallList []float32
 Wide float64; WidePtr *float64; WideList []float64
 When Clock; History []*Clock; Raw json.RawMessage; Failure Failure
}`, 0)
	if err != nil {
		t.Fatal(err)
	}
	pkg, err := (&types.Config{Importer: importer.Default()}).Check("test/contract", fset, []*ast.File{file}, nil)
	if err != nil {
		t.Fatal(err)
	}
	dto := pkg.Scope().Lookup("Floats").Type().(*types.Named)
	c := rpcgen.Client{Name: "test", ClientsDir: t.TempDir(), Services: []rpcgen.Service{{
		Name: "Demo", Direction: rpcgen.ToServer, Methods: []rpcgen.Method{{
			Name: "Floats", Key: "Demo.Floats", Route: "Demo.Floats", Request: dto, Response: dto,
		}},
	}}}
	files, err := (TypeScript{}).Generate(c, rpcgen.Runtime{Import: "./seagull.js"})
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := (JavaScript{}).Runtime(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir(c), 0755); err != nil {
		t.Fatal(err)
	}
	for _, file := range append(files, runtime.Files...) {
		if err := os.WriteFile(file.Path, file.Data, 0644); err != nil {
			t.Fatal(err)
		}
	}
	script, err := os.ReadFile("testdata/float-roundtrip.mjs")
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
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "Demo.Floats", func(_ rpc.Request, in, out *Floats) error {
		*out = *in
		return nil
	})
	if err := srv.Start(t.Context(), server.Config{
		Registry: registry,
		Authorize: func(context.Context, []byte) (server.Authorization, error) {
			return server.Authorization{Permission: rpc.AllowOnly("Demo.Floats")}, nil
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
		t.Fatalf("%v\n%s", err, output)
	}
}
