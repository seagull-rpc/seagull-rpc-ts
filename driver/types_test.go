package driver

import (
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seagull-rpc/seagull-rpc/rpcgen"
)

func checkModel(t *testing.T, source string) *types.Package {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "dto.go", "package contract\n"+source, 0)
	if err != nil {
		t.Fatal(err)
	}
	pkg, err := (&types.Config{Importer: importer.Default()}).Check("test/contract", fset, []*ast.File{f}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return pkg
}

func generateModel(t *testing.T, source string) (string, error) {
	t.Helper()
	pkg := checkModel(t, source)
	dto := pkg.Scope().Lookup("Tree").Type().(*types.Named)
	method := rpcgen.Method{Name: "Get", Key: "Demo.Get", Request: dto, Response: dto, Route: "Demo.Get"}
	c := rpcgen.Client{Name: "pwa", Services: []rpcgen.Service{{Name: "Demo", Direction: rpcgen.ToServer, Methods: []rpcgen.Method{method}}}}
	lang := TypeScript{}
	rt, err := lang.Runtime(c)
	if err != nil {
		t.Fatal(err)
	}
	out, err := lang.Generate(c, rt)
	if err != nil {
		return "", err
	}
	return string(out[0].Data), nil
}

func TestModelGraph(t *testing.T) {
	source := "type Base struct { Title string `msgpack:\"display-name,omitempty\"`; Skip bool `msgpack:\"-\"` }\n" + `
type Branch[T any] struct { Value T }
type Tree struct {
 Base
 Next *Tree
 Children []*Tree
 Labels map[string]*Branch[string]
 Fixed [2]uint32
 Key [8]byte
 Body []byte
 Count uint64
 Price float64
 Enabled bool
 hidden string
}
type Secret struct { Password string }
`
	src, err := generateModel(t, source)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{`"display-name"?: string`, "Next: RPC_Tree | null", "Children: Array<RPC_Tree | null> | null", "Labels: Record<string, RPC_Branch | null> | null", "Fixed: Array<number> & { length: 2 }", "Key: Uint8Array & { length: 8 }", "Body: Uint8Array | null", "Count: number | bigint", "Price: number", "Enabled: boolean"} {
		if !strings.Contains(src, s) {
			t.Errorf("missing %s in %s", s, src)
		}
	}
	if strings.Count(src, "type RPC_Tree =") != 1 || strings.Contains(src, "Password") || strings.Contains(src, "hidden") || strings.Contains(src, "Skip") {
		t.Fatal(src)
	}
	t.Run("tsc", func(t *testing.T) {
		compiler := "../node_modules/.bin/tsc"
		if _, err := os.Stat(compiler); err != nil {
			t.Skip("npm ci before TypeScript checks")
		}
		file := filepath.Join(t.TempDir(), "model.ts")
		models := src[strings.Index(src, "export interface API"):strings.Index(src, "export function createClient")]
		models += `
const tree: API['Demo.Get']['request'] = {
 Next:null, Children:[null], Labels:{ a:{ Value:"a" } }, Fixed:[1,2],
 Key:new Uint8Array(8) as Uint8Array & {length:8}, Body:null, Count:123n,Price:1.1,Enabled:true
}
tree.Next = tree
// @ts-expect-error binary data is not base64
tree.Body="YmFzZTY0"
// @ts-expect-error fixed length
tree.Fixed=[1]
`
		if err := os.WriteFile(file, []byte(models), 0600); err != nil {
			t.Fatal(err)
		}
		if out, err := exec.Command(compiler, "--ignoreConfig", "--strict", "--noEmit", "--target", "es2022", "--skipLibCheck", file).CombinedOutput(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
	})
}

func TestUnsupportedTypeIncludesPath(t *testing.T) {
	for _, field := range []string{"map[int]string", "chan int", "complex128", "func()"} {
		_, err := generateModel(t, "type Tree struct{ Child struct{ Bad "+field+" } }")
		if err == nil || !strings.Contains(err.Error(), "Demo.Get request") || !strings.Contains(err.Error(), "Child: Bad:") {
			t.Error(field, err)
		}
	}
}

func TestTagRulesAndGenericInstances(t *testing.T) {
	src, err := generateModel(t, "type A struct { X string }; type B struct{ X int32 }; type Nested struct{ Name string }; type Box[T any] struct{ Value T }; type Tree struct { A; B; Nested `msgpack:\",noinline\"`; First Box[int32]; Second Box[string]; Keep string `json:\"-\"` }")
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{"X: string; B: RPC_B", "Nested: RPC_Nested", "First: RPC_Box; Second: RPC_Box_2", "Keep: string", "RPC_Box = { Value: number }", "RPC_Box_2 = { Value: string }"} {
		if !strings.Contains(src, part) {
			t.Fatalf("missing %s in %s", part, src)
		}
	}
}

func TestEmbeddedCycleAndConflict(t *testing.T) {
	for _, source := range []string{"type Tree struct{ *Tree }", "type Tree struct { A string; B string `msgpack:\"A\"` }"} {
		if _, err := generateModel(t, source); err == nil {
			t.Fatal(source)
		}
	}
}
