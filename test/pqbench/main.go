// Benchmark fixture serves local-only WebSocket RPC for both Go and browsers.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

type storage struct{}

func (storage) Exists(context.Context, string, string) (bool, error) { return false, nil }
func (storage) Begin(context.Context, protocol.UploadMeta) (server.PendingFile, error) {
	return nil, errors.New("uploads disabled")
}

type EchoArgs struct{ Value string }
type BenchService struct{}

func (*BenchService) Echo(_ rpc.Request, in *EchoArgs, out *EchoArgs) error { *out = *in; return nil }
func stats(a []float64) map[string]any {
	sort.Float64s(a)
	return map[string]any{"samples": len(a), "medianMs": (a[len(a)/2-1] + a[len(a)/2]) / 2, "p95Ms": a[(len(a)*95+99)/100-1]}
}
func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		panic(err)
	}
	var pqPub, pqPriv []byte
	if os.Args[2] == "v6" {
		pk, sk, e := mldsa65.GenerateKey(rand.Reader)
		if e != nil {
			panic(e)
		}
		pqPub, pqPriv = pk.Bytes(), sk.Bytes()
	}
	link := seagull.NewServer(seagull.ServerConfig{WS: ws.Config{}, SignPriv: priv, KeyID: "bench", MLDSAPrivateKey: pqPriv})
	mux := http.NewServeMux()
	mux.HandleFunc("/rpc", link.Handle())
	mux.Handle("/browser/", http.StripPrefix("/browser/", http.FileServer(http.Dir(os.Args[1]))))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cross-Origin-Opener-Policy", "same-origin")
		w.Header().Set("Cross-Origin-Embedder-Policy", "require-corp")
		fmt.Fprint(w, "<!doctype html><title>benchmark</title>")
	})
	host := httptest.NewServer(mux)
	defer host.Close()
	url := "ws" + strings.TrimPrefix(host.URL, "http") + "/rpc"
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "BenchService.Echo", (&BenchService{}).Echo)
	srv, err := server.New(storage{}, link)
	if err != nil {
		panic(err)
	}
	defer srv.Close()
	cfg := server.Config{Registry: registry, Authorize: func(context.Context, []byte) (server.Authorization, error) { return server.Authorization{}, nil }}
	if err := srv.Start(ctx, cfg); err != nil {
		panic(err)
	}
	mux.HandleFunc("/gobench", func(w http.ResponseWriter, r *http.Request) {
		const warm = 10
		const samples = 60
		const calls = 200
		measure := make([]float64, 0, samples)
		newClient := func() (*client.Client, error) {
			c, e := client.New(seagull.NewClient(seagull.ClientConfig{URL: url, Upgrade: "ws", SignPub: pub, KeyID: "bench", DisableResumption: true, MLDSAPublicKey: pqPub}))
			if e != nil {
				return nil, e
			}
			cc := client.Config{}
			if e = c.Start(r.Context(), cc); e != nil {
				c.Close()
				return nil, e
			}
			return c, nil
		}
		for i := 0; i < warm+samples; i++ {
			start := time.Now()
			c, e := newClient()
			if e != nil {
				http.Error(w, e.Error(), 500)
				return
			}
			elapsed := float64(time.Since(start).Nanoseconds()) / 1e6
			c.Close()
			if i >= warm {
				measure = append(measure, elapsed)
			}
		}
		c, e := newClient()
		if e != nil {
			http.Error(w, e.Error(), 500)
			return
		}
		defer c.Close()
		lat := make([]float64, 0, calls)
		for i := 0; i < 20+calls; i++ {
			var out EchoArgs
			start := time.Now()
			if e = c.Call(r.Context(), "BenchService.Echo", &EchoArgs{Value: "benchmark"}, &out); e != nil {
				http.Error(w, e.Error(), 500)
				return
			}
			if out.Value != "benchmark" {
				http.Error(w, "wrong echo", 500)
				return
			}
			if i >= 20 {
				lat = append(lat, float64(time.Since(start).Nanoseconds())/1e6)
			}
		}
		json.NewEncoder(w).Encode(map[string]any{"connect": stats(measure), "rpc": stats(lat)})
	})
	json.NewEncoder(os.Stdout).Encode(map[string]string{"pqPublic": base64.StdEncoding.EncodeToString(pqPub), "url": url, "http": host.URL, "pub": base64.StdEncoding.EncodeToString(pub)})
	<-ctx.Done()
}
