// The local fixture runs a standard Seagull server without a database or deployment configuration.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
	pionwebrtc "github.com/pion/webrtc/v4"
	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	webrtctransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/webrtc"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/dev"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

type storage struct {
	mu             sync.Mutex
	files          map[string][]byte
	begins, aborts int
	calls          int
}

// The wrapper exercises the public channel capability around the real WS listener.
type controlListener struct {
	channel.Listener
	sessions  sync.Map
	cancelled atomic.Bool
}

func (l *controlListener) Listen(ctx context.Context, opts channel.ServerOptions) error {
	open := opts.Open
	opts.Open = func(ctx context.Context, conn channel.Conn, auth channel.Authorization) (channel.Session, error) {
		s, err := open(ctx, conn, auth)
		if err != nil {
			return s, err
		}
		if err = channel.BindControl(s.Controls, "probe", func(_ context.Context, in *EchoArgs) (EchoArgs, error) {
			return EchoArgs{Value: "go " + in.Value}, nil
		}); err != nil {
			s.Close()
			return channel.Session{}, err
		}
		if err = channel.BindControl(s.Controls, "wait", func(ctx context.Context, _ *EchoArgs) (EchoArgs, error) {
			<-ctx.Done()
			l.cancelled.Store(true)
			return EchoArgs{}, ctx.Err()
		}); err != nil {
			s.Close()
			return channel.Session{}, err
		}
		l.sessions.Store(s.Endpoint, s.Controls)
		context.AfterFunc(ctx, func() { l.sessions.Delete(s.Endpoint) })
		return s, nil
	}
	return l.Listener.Listen(ctx, opts)
}

type pending struct {
	bytes.Buffer
	parent    *storage
	hash      string
	done      bool
	failAbort bool
}

func (s *storage) Exists(_ context.Context, destination, hash string) (bool, error) {
	if destination == "denied" {
		return false, errors.New("Access denied")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.files[hash]
	return ok, nil
}
func (s *storage) Begin(_ context.Context, meta protocol.UploadMeta) (server.PendingFile, error) {
	s.mu.Lock()
	s.begins++
	s.mu.Unlock()
	return &pending{parent: s, hash: meta.Hash, failAbort: meta.Destination == "abort-once"}, nil
}
func (p *pending) Commit(context.Context) (protocol.StoredFile, error) {
	p.parent.mu.Lock()
	defer p.parent.mu.Unlock()
	p.parent.files[p.hash] = append([]byte(nil), p.Bytes()...)
	p.done = true
	return protocol.StoredFile{Hash: p.hash}, nil
}
func (p *pending) Abort(context.Context) error {
	p.parent.mu.Lock()
	defer p.parent.mu.Unlock()
	if p.failAbort {
		p.failAbort = false
		return errors.New("Temporary Abort failure")
	}
	if !p.done {
		p.parent.aborts++
		p.done = true
	}
	return nil
}

type TestService struct{ store *storage }
type EchoArgs struct {
	Value  string
	Binary []byte
	Big    uint64
	Signed int64
	Price  string
}

func (*TestService) Echo(_ rpc.Request, in *EchoArgs, out *EchoArgs) error { *out = *in; return nil }
func (*TestService) Fail(_ rpc.Request, _ *struct{}, _ *struct{}) error {
	return errors.New("Application error")
}

type DelayArgs struct {
	Milliseconds int
	Value        string
}

func (*TestService) Delay(_ rpc.Request, in *DelayArgs, out *EchoArgs) error {
	time.Sleep(time.Duration(in.Milliseconds) * time.Millisecond)
	out.Value = in.Value
	return nil
}
func (*TestService) Callback(req rpc.Request, in *EchoArgs, out *EchoArgs) error {
	endpoint := req.Endpoint

	return endpoint.Call("Client.Echo", in, out)
}
func (*TestService) CancelCallback(req rpc.Request, _ *struct{}, out *struct{ Canceled bool }) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- req.Endpoint.CallContext(ctx, "Client.WaitForCancel", struct{}{}, &struct{}{})
	}()
	if err := req.Endpoint.CallContext(req, "Client.AwaitCancellationTarget", struct{}{}, &struct{}{}); err != nil {
		return err
	}
	cancel()
	out.Canceled = errors.Is(<-done, context.Canceled)
	return nil
}
func (*TestService) BatchCallback(req rpc.Request, _ *struct{}, out *EchoArgs) error {
	endpoint := req.Endpoint

	var first, last EchoArgs
	failures, err := endpoint.CallBatchContext(context.Background(), []rpc.BatchCall{
		{Method: "Client.Echo", Args: &EchoArgs{Value: "first"}, Reply: &first},
		{Method: "Client.Fail", Args: &struct{}{}, Reply: &struct{}{}},
		{Method: "Client.Echo", Args: &EchoArgs{Value: "last"}, Reply: &last},
	})
	if err != nil {
		return err
	}
	if len(failures) != 3 || failures[0] != nil || failures[1] == nil || failures[2] != nil {
		return errors.New("incorrect callback batch errors")
	}
	if first.Value != "first" || last.Value != "last" {
		return errors.New("incorrect callback batch results")
	}
	*out = last
	return nil
}

// The real page registers RPCStatView as an application class service.
// The fixture invokes that exact browser callback through the Go endpoint.
type PageViewState struct {
	Connected       bool
	Live            bool
	Revision        string
	ActiveTransport string
}

func (*TestService) BrowserViewState(req rpc.Request, _ *struct{}, out *PageViewState) error {
	endpoint := req.Endpoint

	return endpoint.Call("RPCStatView.GetState", &struct{}{}, out)
}

type BrowserRefreshReply struct{ Revision string }

func (*TestService) BrowserRefresh(req rpc.Request, _ *struct{}, out *BrowserRefreshReply) error {
	endpoint := req.Endpoint

	return endpoint.Call("RPCStatView.Refresh", &struct{}{}, out)
}

type FileArgs struct{ Hash string }
type FileReply struct{ Data []byte }

func (s *TestService) Download(_ rpc.Request, in *FileArgs, out *FileReply) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	data, ok := s.store.files[in.Hash]
	if !ok {
		return errors.New("File not found")
	}
	// An empty file is encoded as bin(0).
	out.Data = append([]byte{}, data...)
	return nil
}

type StatsReply struct {
	Begins int
	Aborts int
	Files  int
	Calls  int
}

func (s *TestService) Stats(_ rpc.Request, _ *struct{}, out *StatsReply) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	*out = StatsReply{s.store.begins, s.store.aborts, len(s.store.files), s.store.calls}
	return nil
}
func (s *TestService) SideEffect(_ rpc.Request, _ *struct{}, _ *struct{}) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	s.store.calls++
	return nil
}

// configurePerformance is assigned only by the opt-in diagnostics source file.
var configurePerformance func(context.Context, *http.ServeMux, *rpc.Registry)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if os.Getenv("SEAGULL_TEST_TRACE") == "1" {
		runtime, err := dev.Local(ctx)
		if err != nil {
			panic(err)
		}
		defer runtime.Close()
		ctx = runtime.Context()
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		panic(err)
	}
	provider := ws.New(ws.Config{MaxStreamConnections: 2})
	mux := http.NewServeMux()
	mux.HandleFunc("/rpc", provider.Handle())
	mux.HandleFunc("/rpc-seagull", provider.Handle())
	host := httptest.NewServer(mux)
	defer host.Close()
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "TestService.TraceInspect", func(r rpc.Request, _ *struct{}, out *EchoArgs) error {
		out.Value = trace.SpanContextFromContext(r).TraceID().String()
		return nil
	})
	rpc.Bind(registry, "TestService.TraceCycle", func(r rpc.Request, _ *struct{}, out *struct{ Initial, Nested string }) error {
		out.Initial = trace.SpanContextFromContext(r).TraceID().String()
		var callback EchoArgs
		if err := r.Endpoint.CallContext(r, "Client.Trace", struct{}{}, &callback); err != nil {
			return err
		}
		out.Nested = callback.Value
		return nil
	})
	controls := new(controlListener)
	rpc.Bind(registry, "TestService.Control", func(r rpc.Request, in *EchoArgs, out *EchoArgs) error {
		value, ok := controls.sessions.Load(r.Endpoint)
		if !ok {
			return errors.New("no controls")
		}
		return value.(*channel.Controls).Call(r, "probe", in, out)
	})
	rpc.Bind(registry, "TestService.CancelControl", func(r rpc.Request, _ *struct{}, _ *struct{}) error {
		value, ok := controls.sessions.Load(r.Endpoint)
		if !ok {
			return errors.New("no controls")
		}
		ctx, cancel := context.WithTimeout(r, 100*time.Millisecond)
		defer cancel()
		var out EchoArgs
		return value.(*channel.Controls).Call(ctx, "wait", EchoArgs{}, &out)
	})
	rpc.Bind(registry, "TestService.ControlCancelled", func(_ rpc.Request, _ *struct{}, out *struct{ Cancelled bool }) error {
		out.Cancelled = controls.cancelled.Load()
		return nil
	})
	store := &storage{files: make(map[string][]byte)}
	peer := sync.OnceValues(func() (*client.Client, error) {
		c, err := client.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + host.URL[4:] + "/rpc", Upgrade: "webrtc", SignPub: pub, KeyID: "fixture"}))
		if err != nil {
			return nil, err
		}
		reg := rpc.NewRegistry()
		rpc.BindDuplex(reg, "Peer.Echo", func(r rpc.Request, q *struct{}, s rpc.Duplex, a *struct{ Source, Trace string }) error {
			a.Source = r.PeerID
			a.Trace = trace.SpanContextFromContext(r).TraceID().String()
			_, err := io.Copy(s, s)
			return err
		})
		err = c.Start(ctx, client.Config{Credentials: []byte("fixture-token"), PeerRegistry: reg})
		return c, err
	})
	rpc.Bind(registry, "TestService.Peer", func(r rpc.Request, q *struct{ Send bool }, out *struct{ ID, Route, Source string }) error {
		c, err := peer()
		if err != nil {
			return err
		}
		if len(os.Args) > 3 && os.Args[3] == "webrtc" {
			for c.Session().Stats().Transport != "webrtc" {
				select {
				case <-r.Done():
					return r.Err()
				case <-time.After(10 * time.Millisecond):
				}
			}
		}
		out.ID = c.Session().ID()
		if !q.Send {
			return nil
		}
		st, err := c.OpenPeerStream(r, r.Endpoint.Meta().ID, "Peer.Echo", struct{}{})
		if err != nil {
			return err
		}
		defer st.Close()
		out.Route = st.Route
		if _, err = st.Write([]byte("hello")); err != nil {
			return err
		}
		if err = st.CloseWrite(); err != nil {
			return err
		}
		data, err := io.ReadAll(st)
		if err != nil || string(data) != "hello" {
			return errors.New("peer echo mismatch")
		}
		var a struct{ Source string }
		if err = st.Result(&a); err != nil {
			return err
		}
		out.Source = a.Source
		return nil
	})
	var sessions sync.Map
	rpc.BindStream(registry, "TestService.TraceStream", func(r rpc.Request, _ *struct{}, in io.Reader, out *EchoArgs) error {
		if _, err := io.Copy(io.Discard, in); err != nil {
			return err
		}
		out.Value = trace.SpanContextFromContext(r).TraceID().String()
		return nil
	})
	rpc.Bind(registry, "TestService.TraceStreamCallback", func(r rpc.Request, _ *struct{}, out *EchoArgs) error {
		active, ok := sessions.Load(r.Endpoint)
		if !ok {
			return errors.New("no session")
		}
		st, err := active.(*server.Session).OpenStream(r, "Client.TraceStream", struct{}{})
		if err != nil {
			return err
		}
		defer st.Close()
		if err = st.CloseWrite(); err != nil {
			return err
		}
		return st.Result(out)
	})
	rpc.Bind(registry, "TestService.Reverse", func(r rpc.Request, q *struct{}, out *struct{ Size int64 }) error {
		active, ok := sessions.Load(r.Endpoint)
		if !ok {
			return errors.New("no session")
		}
		s, err := active.(*server.Session).OpenStream(r, "Client.Count", struct{}{})
		if err != nil {
			return err
		}
		defer s.Close()
		if _, err = s.Write([]byte("reverse")); err != nil {
			return err
		}
		return s.Result(out)
	})
	rpc.BindDuplex(registry, "TestService.Duplex", func(r rpc.Request, q *struct{}, s rpc.Duplex, a *struct{ Size int64 }) error {
		var err error
		a.Size, err = io.Copy(s, s)
		return err
	})
	rpc.BindStream(registry, "TestService.Stream", func(r rpc.Request, q *struct{}, s io.Reader, a *struct{ Size int64 }) error {
		var err error
		a.Size, err = io.Copy(io.Discard, s)
		return err
	})
	rpc.Bind(registry, "TestService.Echo", (&TestService{store}).Echo)
	registry.RequireRoles("TestService.Moderate", "moderator")
	rpc.Bind(registry, "TestService.Moderate", (&TestService{store}).Echo)
	rpc.Bind(registry, "TestService.Enter", func(r rpc.Request, _ *struct{}, _ *struct{}) error { return r.Session.SetRole(r, "moderator") })
	// Simulate an already committed logout whose confirmed reply arrives
	// after the caller has abandoned the wait. The timeout bounds the test.
	rpc.Bind(registry, "TestService.ResetDelayed", func(r rpc.Request, _ *struct{}, _ *struct{}) error {
		if err := r.Endpoint.Call("Client.Started", struct{}{}, &struct{}{}); err != nil {
			return err
		}
		select {
		case <-r.Done():
		case <-time.After(2 * time.Second):
			return errors.New("reset test did not receive cancellation")
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r), time.Second)
		defer cancel()
		return r.Session.Reset(ctx)
	})
	rpc.Bind(registry, "TestService.Reset", func(r rpc.Request, _ *struct{}, _ *struct{}) error { return r.Session.Reset(r) })
	rpc.Bind(registry, "TestService.Exit", func(r rpc.Request, _ *struct{}, _ *struct{}) error { return r.Session.ResetRole(r) })
	rpc.Bind(registry, "TestService.Fail", (&TestService{store}).Fail)
	rpc.Bind(registry, "TestService.Delay", (&TestService{store}).Delay)
	// A callback establishes that the request is already executing. Observing
	// another callback after cancellation distinguishes server-side signal
	// delivery from merely dropping the pending Promise.
	observeCancel := func(r rpc.Request, _ *struct{}, _ *struct{}) error {
		if err := r.Endpoint.Call("Client.Started", struct{}{}, &struct{}{}); err != nil {
			return err
		}
		<-r.Done()
		return r.Endpoint.Call("Client.Stopped", EchoArgs{Value: r.Err().Error()}, &struct{}{})
	}
	rpc.Bind(registry, "TestService.ObserveCancel", observeCancel)
	rpc.BindStream(registry, "TestService.WaitAfterFIN", func(r rpc.Request, q *struct{}, in io.Reader, out *struct{}) error {
		if _, err := io.Copy(io.Discard, in); err != nil {
			return err
		}
		return observeCancel(r, q, out)
	})
	rpc.Bind(registry, "TestService.Callback", (&TestService{store}).Callback)
	rpc.Bind(registry, "TestService.CancelCallback", (&TestService{store}).CancelCallback)
	rpc.Bind(registry, "TestService.BatchCallback", (&TestService{store}).BatchCallback)
	rpc.Bind(registry, "TestService.BroadcastBlob", func(req rpc.Request, data *struct{ Payload []byte }, _ *struct{}) error {
		sessions := rpc.NewSessions(16)
		sessions.Track(req.Endpoint)
		for i := range 9 {
			sessions.Broadcast(func(*rpc.Session) bool { return true }, "Client.Blob", struct {
				Index   int
				Payload []byte
			}{i, data.Payload})
		}
		return nil
	})
	rpc.Bind(registry, "TestService.BroadcastEvents", func(req rpc.Request, _ *struct{}, _ *struct{}) error {
		sessions := rpc.NewSessions(16)
		sessions.Track(req.Endpoint)
		for i := range 12 {
			sessions.Broadcast(func(*rpc.Session) bool { return true }, "Client.Event", i)
		}
		return nil
	})
	rpc.Bind(registry, "TestService.BrowserViewState", (&TestService{store}).BrowserViewState)
	rpc.Bind(registry, "TestService.BrowserRefresh", (&TestService{store}).BrowserRefresh)
	rpc.Bind(registry, "TestService.Download", (&TestService{store}).Download)
	rpc.Bind(registry, "TestService.Stats", (&TestService{store}).Stats)
	rpc.Bind(registry, "TestService.SideEffect", (&TestService{store}).SideEffect)
	if os.Getenv("SEAGULL_PERF_DIAGNOSTIC") == "1" && configurePerformance != nil {
		configurePerformance(ctx, mux, registry)
	}
	providers := []transport.Provider{provider}
	rtc := len(os.Args) > 3 && os.Args[3] == "webrtc"
	if rtc {
		rtcConfig := webrtctransport.Config{ID: "webrtc", IncludeLoopback: true}
		if os.Getenv("SEAGULL_TEST_STUN_BLACKHOLE") == "1" {
			// This UDP target is deliberately not a STUN server. Host
			// candidates should connect without waiting for its timeout.
			rtcConfig.ICEServers = []pionwebrtc.ICEServer{{URLs: []string{"stun:127.0.0.1:9"}}}
		}
		providers = append(providers, webrtctransport.New(rtcConfig))
	}
	var dictionary []byte
	if len(os.Args) > 1 && os.Args[1] != "" {
		dictionary, err = os.ReadFile(os.Args[1])
		if err != nil {
			panic(err)
		}
	}
	compression := rpc.Compression{}
	if len(dictionary) > 0 {
		compression = rpc.Compression{Mode: rpc.CompressionDictionary, Dictionary: dictionary}
	}
	linkConfig := seagull.ServerConfig{Providers: providers, SignPriv: priv, KeyID: "fixture", Priorities: map[string]int{"ws": 1, "webrtc": 2}, ResumptionIdentity: func(context.Context) (string, error) { return "fixture-user", nil }}

	config := server.Config{AllowPeer: func(from, to *server.Session, method string) bool { return method == "Peer.Echo" }, Registry: registry,
		OnSession: func(s *server.Session) {
			sessions.Store(s.Endpoint(), s)
			context.AfterFunc(s.Context(), func() { sessions.Delete(s.Endpoint()) })
		},
		Authorize: func(_ context.Context, credential []byte) (server.Authorization, error) {
			if string(credential) == "fixture-limited" {
				return server.Authorization{Permission: rpc.DenyOnly("SpeedTest.Run")}, nil
			}
			if string(credential) != "fixture-token" {
				return server.Authorization{}, errors.New("Credentials rejected")
			}
			return server.Authorization{}, nil
		},
	}
	var pqPublic string
	if os.Getenv("SEAGULL_TEST_V6") == "1" {
		pk, sk, err := mldsa65.GenerateKey(rand.Reader)
		if err != nil {
			panic(err)
		}
		linkConfig.MLDSAPrivateKey = sk.Bytes()
		pqPublic = base64.StdEncoding.EncodeToString(pk.Bytes())
	}
	controls.Listener = seagull.NewServer(linkConfig)
	srv, err := server.New(store, controls, compression)
	if err != nil {
		panic(err)
	}
	defer srv.Close()
	if err := srv.Start(ctx, config); err != nil {
		panic(err)
	}
	// The browser harness may use its own localhost port. This HTTP server
	// preserves the same Origin for the fixture.
	mux.HandleFunc("/test", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, "<!doctype html><title>Seagull fixture</title>")
	})
	if len(os.Args) > 2 {
		mux.Handle("/browser/", http.StripPrefix("/browser/", http.FileServer(http.Dir(os.Args[2]))))
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"pqPublic": pqPublic, "url": "ws" + host.URL[4:] + "/rpc", "http": host.URL, "pub": base64.StdEncoding.EncodeToString(pub)}); err != nil {
		panic(err)
	}
	<-ctx.Done()
}
