//go:build browser

package driver

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/webrtc"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/compression"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/rpcgen"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/jsoncodec"
	"github.com/v-grabko1999/seagull-rpc/serialization/messagepack"
	"github.com/v-grabko1999/seagull-rpc/server"
)

//go:embed testdata/standalone.js
var scenario []byte

// TestStandaloneBrowser serves the exact JavaScript artifact copied by rpcgen.
// Run with go test -tags browser ./driver. No package manager, bundler or Node
// process is needed for this test. SEAGULL_CHROME must name a browser binary.
func TestStandaloneBrowser(t *testing.T) {
	chrome := os.Getenv("SEAGULL_CHROME")
	if chrome == "" {
		chrome = "/opt/google/chrome/chrome"
	}
	if !filepath.IsAbs(chrome) {
		t.Fatal("SEAGULL_CHROME must be an absolute path")
	}
	rt, err := (JavaScript{}).Runtime(rpcgen.Client{Name: "browser"})
	if err != nil || len(rt.Files) != 1 {
		t.Fatalf("standalone runtime: %v", err)
	}
	mux := http.NewServeMux()
	host := httptest.NewServer(mux)
	t.Cleanup(host.Close)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"default", "custom", "json"} {
		startBrowserServer(t, mux, name, priv)
	}
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; connect-src 'self' data: ws://"+host.Listener.Addr().String())
		fmt.Fprintf(w, `<!doctype html><meta charset="utf-8"><meta name="pin" content="%s"><script type="module" src="/test.js"></script>`, base64.StdEncoding.EncodeToString(pub))
	})
	for path, data := range map[string][]byte{"/test.js": scenario, "/seagull.js": rt.Files[0].Data} {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
			_, _ = w.Write(data)
		})
	}
	type result struct {
		Error string
		Paths []string
	}
	done := make(chan result, 1)
	mux.HandleFunc("POST /result", func(w http.ResponseWriter, r *http.Request) {
		var data result
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&data); err != nil {
			http.Error(w, "bad result", http.StatusBadRequest)
			return
		}
		select {
		case done <- data:
		default:
		}
		w.WriteHeader(http.StatusNoContent)
	})

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	profile := t.TempDir()
	cmd := exec.CommandContext(ctx, chrome, "--headless", "--disable-background-networking",
		"--no-first-run", "--no-default-browser-check", "--disable-gpu", "--user-data-dir="+profile, host.URL)
	// Make execution independent of packages installed on the developer's PATH.
	cmd.Env = append(os.Environ(), "PATH="+t.TempDir(), "HOME="+profile)
	// Let the browser stop its profile writers before t.TempDir cleans up.
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exit := make(chan error, 1)
	go func() { exit <- cmd.Wait() }()
	select {
	case err := <-exit:
		t.Fatalf("browser exited without reporting: %v (context: %v)", err, ctx.Err())
	case report := <-done:
		cancel()
		<-exit
		if report.Error != "" {
			t.Fatal(report.Error)
		}
		const want = "default/ws,default/webrtc,custom/ws,custom/webrtc,json/ws"
		if got := strings.Join(report.Paths, ","); got != want {
			t.Fatalf("browser paths = %q, want %q", got, want)
		}
		t.Log("standalone ESM without Node.js:", want)
	}
}

func startBrowserServer(t *testing.T, mux *http.ServeMux, name string, key ed25519.PrivateKey) {
	t.Helper()
	web := ws.New(ws.Config{})
	mux.HandleFunc("/"+name, web.Handle())
	providers := []transport.Provider{web}
	if name != "json" {
		providers = append(providers, webrtc.New(webrtc.Config{ID: "webrtc", IncludeLoopback: true, HostOnly: true}))
	}
	link := seagull.NewServer(seagull.ServerConfig{Providers: providers, SignPriv: key, KeyID: "browser", Priorities: map[string]int{"ws": 1, "webrtc": 2}})
	srv, err := server.New(nil, link)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	type text struct{ Value string }
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "Demo.Echo", func(req rpc.Request, in, out *text) error {
		return req.Endpoint.Call("Client.Echo", in, out)
	})
	cfg := server.Config{
		Registry: registry,
		Authorize: func(context.Context, []byte) (server.Authorization, error) {
			return server.Authorization{}, nil
		},
	}
	switch name {
	case "custom":
		cfg.Serializer, cfg.Compressor = tagged{}, runs{}
	case "json":
		cfg.Serializer = jsoncodec.Serializer{}
	}
	if err := srv.Start(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
}

// A test-only format exercises binary migration metadata and rejects every
// message for which a sender accidentally used the default serializer.
type tagged struct{ messagepack.Serializer }

func (tagged) ID() string { return "test-tag" }
func (f tagged) Marshal(m serialization.Envelope) ([]byte, error) {
	b, err := f.Serializer.Marshal(m)
	return append([]byte{42}, b...), err
}
func (f tagged) Unmarshal(b []byte) (serialization.Envelope, error) {
	if len(b) == 0 || b[0] != 42 {
		return serialization.Envelope{}, errors.New("missing test tag")
	}
	return f.Serializer.Unmarshal(b[1:])
}

// runs encodes repeated bytes as (length, byte) pairs. Using different code
// on the two sides verifies that the public extension points interoperate.
type runs struct{}

func (runs) ID() string                      { return "test-rle" }
func (runs) New() (compression.Codec, error) { return runs{}, nil }
func (runs) Compress(src []byte) ([]byte, error) {
	var dst []byte
	for len(src) > 0 {
		n := 1
		for n < len(src) && n < 255 && src[n] == src[0] {
			n++
		}
		dst = append(dst, byte(n), src[0])
		src = src[n:]
	}
	return dst, nil
}
func (runs) Decompress(src []byte, limit int) ([]byte, error) {
	var dst []byte
	for len(src) > 0 {
		if len(src) < 2 || src[0] == 0 || int(src[0]) > limit-len(dst) {
			return nil, io.ErrUnexpectedEOF
		}
		for range src[0] {
			dst = append(dst, src[1])
		}
		src = src[2:]
	}
	return dst, nil
}
