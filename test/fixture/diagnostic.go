package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// The runner includes this compilation unit only for local performance measurements.
func init() {
	configurePerformance = func(ctx context.Context, mux *http.ServeMux, reg *rpc.Registry) {
		p := diagnosticHandlers(ctx, mux)
		rpc.Bind(reg, "PerfService.Download", p.Download)
		rpc.Bind(reg, "PerfService.Upload", p.Upload)
	}
}

// PerfService is registered only in the opt-in local fixture.
type PerfService struct{ blocks map[int][]byte }
type PerfArgs struct {
	Size int
	Data []byte
}
type PerfReply struct {
	Data     []byte
	Received int
}

func (s *PerfService) Download(_ rpc.Request, in *PerfArgs, out *PerfReply) error {
	data, ok := s.blocks[in.Size]
	if !ok {
		return errors.New("invalid diagnostic block")
	}
	out.Data = data
	return nil
}
func (*PerfService) Upload(_ rpc.Request, in *PerfArgs, out *PerfReply) error {
	if len(in.Data) < 1 || len(in.Data) > 65536 {
		return errors.New("invalid diagnostic block")
	}
	out.Received = len(in.Data)
	return nil
}

type perfCommand struct {
	Kind       string `json:"kind"`
	Direction  string `json:"direction"`
	DurationMS int    `json:"durationMs"`
	Chunk      int    `json:"chunk"`
	High       uint64 `json:"high"`
	Low        uint64 `json:"low"`
}

func (c perfCommand) valid() bool {
	return (c.Direction == "upload" || c.Direction == "download") && c.DurationMS >= 100 && c.DurationMS <= 60000 &&
		(c.Chunk == 4096 || c.Chunk == 16384 || c.Chunk == 32768 || c.Chunk == 65536) && c.High >= uint64(c.Chunk) && c.High <= 4<<20 && c.Low < c.High
}

type perfRun struct {
	Bytes         uint64                      `json:"bytes"`
	Messages      uint64                      `json:"messages"`
	DurationMS    float64                     `json:"durationMs"`
	WriteMS       float64                     `json:"writeMs"`
	WaitMS        float64                     `json:"waitMs"`
	Waits         uint64                      `json:"waits"`
	MaxBuffered   uint64                      `json:"maxBuffered"`
	GapsMS        []float64                   `json:"gapsMs"`
	SCTP          []webrtc.SCTPTransportStats `json:"sctp"`
	started, last time.Time
	lastSCTP      time.Time
}

func (r *perfRun) observe(n int) {
	now := time.Now()
	if !r.last.IsZero() && len(r.GapsMS) < 10000 {
		r.GapsMS = append(r.GapsMS, float64(now.Sub(r.last))/1e6)
	}
	r.last = now
	r.Bytes += uint64(n)
	r.Messages++
}
func (r *perfRun) finish() { r.DurationMS = float64(time.Since(r.started)) / 1e6 }

func diagnosticHandlers(ctx context.Context, mux *http.ServeMux) *PerfService {
	service := &PerfService{blocks: make(map[int][]byte)}
	for _, size := range []int{4096, 16384, 32768, 65536} {
		b := make([]byte, size)
		_, _ = rand.Read(b)
		service.blocks[size] = b
	}
	mux.HandleFunc("/diagnostic/runtime", func(w http.ResponseWriter, r *http.Request) {
		var usage syscall.Rusage
		_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
		var memory runtime.MemStats
		runtime.ReadMemStats(&memory)
		_ = json.NewEncoder(w).Encode(map[string]any{"userSeconds": float64(usage.Utime.Sec) + float64(usage.Utime.Usec)/1e6, "systemSeconds": float64(usage.Stime.Sec) + float64(usage.Stime.Usec)/1e6, "heapBytes": memory.HeapAlloc, "gc": memory.NumGC, "goroutines": runtime.NumGoroutine(), "gomaxprocs": runtime.GOMAXPROCS(0), "numCPU": runtime.NumCPU()})
	})
	mux.HandleFunc("/diagnostic/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetReadLimit(1 << 20)
		var run perfRun
		for {
			kind, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if kind == websocket.BinaryMessage {
				run.observe(len(data))
				continue
			}
			var cmd perfCommand
			if json.Unmarshal(data, &cmd) != nil {
				return
			}
			if cmd.Kind == "finish" {
				run.finish()
				_ = conn.WriteJSON(map[string]any{"kind": "done", "server": run})
				continue
			}
			if !cmd.valid() {
				return
			}
			run = perfRun{started: time.Now()}
			if cmd.Direction == "upload" {
				_ = conn.WriteJSON(map[string]string{"kind": "ready"})
				continue
			}
			until := time.Now().Add(time.Duration(cmd.DurationMS) * time.Millisecond)
			for time.Now().Before(until) {
				begin := time.Now()
				if err := conn.WriteMessage(websocket.BinaryMessage, service.blocks[cmd.Chunk]); err != nil {
					return
				}
				run.WriteMS += float64(time.Since(begin)) / 1e6
				run.observe(cmd.Chunk)
			}
			run.finish()
			if conn.WriteJSON(map[string]any{"kind": "done", "server": run}) != nil {
				return
			}
		}
	})
	mux.HandleFunc("/diagnostic/dc", func(w http.ResponseWriter, r *http.Request) {
		var offer webrtc.SessionDescription
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 16384)).Decode(&offer) != nil {
			http.Error(w, "invalid offer", 400)
			return
		}
		settings := webrtc.SettingEngine{}
		settings.SetIncludeLoopbackCandidate(true)
		peer, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings)).NewPeerConnection(webrtc.Configuration{})
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		go func() { <-ctx.Done(); _ = peer.Close() }()
		peer.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
			if state == webrtc.PeerConnectionStateFailed || state == webrtc.PeerConnectionStateDisconnected {
				go peer.Close()
			}
		})
		peer.OnDataChannel(func(dc *webrtc.DataChannel) {
			var mu sync.Mutex
			var run perfRun
			running := false
			low := make(chan struct{}, 1)
			dc.OnBufferedAmountLow(func() {
				select {
				case low <- struct{}{}:
				default:
				}
			})
			dc.OnMessage(func(message webrtc.DataChannelMessage) {
				mu.Lock()
				defer mu.Unlock()
				if !message.IsString {
					run.observe(len(message.Data))
					if time.Since(run.lastSCTP) > time.Second {
						run.SCTP = append(run.SCTP, peer.SCTP().Stats())
						run.lastSCTP = time.Now()
					}
					return
				}
				var cmd perfCommand
				if json.Unmarshal(message.Data, &cmd) != nil {
					return
				}
				if cmd.Kind == "finish" {
					run.finish()
					run.SCTP = append(run.SCTP, peer.SCTP().Stats())
					data, _ := json.Marshal(map[string]any{"kind": "done", "server": run})
					_ = dc.SendText(string(data))
					return
				}
				if running || !cmd.valid() {
					return
				}
				run = perfRun{started: time.Now()}
				if cmd.Direction == "upload" {
					data, _ := json.Marshal(map[string]string{"kind": "ready"})
					_ = dc.SendText(string(data))
					return
				}
				running = true
				dc.SetBufferedAmountLowThreshold(cmd.Low)
				go func() {
					local := perfRun{started: time.Now()}
					until := time.Now().Add(time.Duration(cmd.DurationMS) * time.Millisecond)
					sampleAt := time.Now()
					for time.Now().Before(until) {
						queued := dc.BufferedAmount()
						if queued > local.MaxBuffered {
							local.MaxBuffered = queued
						}
						if queued >= cmd.High {
							begin := time.Now()
							timer := time.NewTimer(5 * time.Second)
							select {
							case <-low:
							case <-timer.C:
								return
							case <-ctx.Done():
								timer.Stop()
								return
							}
							timer.Stop()
							local.Waits++
							local.WaitMS += float64(time.Since(begin)) / 1e6
							continue
						}
						begin := time.Now()
						if dc.Send(service.blocks[cmd.Chunk]) != nil {
							return
						}
						local.WriteMS += float64(time.Since(begin)) / 1e6
						local.observe(cmd.Chunk)
						if time.Now().After(sampleAt) {
							local.SCTP = append(local.SCTP, peer.SCTP().Stats())
							sampleAt = time.Now().Add(time.Second)
						}
					}
					// Reliable ordered delivery: completion text follows every binary block.
					local.finish()
					data, _ := json.Marshal(map[string]any{"kind": "done", "server": local})
					_ = dc.SendText(string(data))
					mu.Lock()
					running = false
					mu.Unlock()
				}()
			})
		})
		if peer.SetRemoteDescription(offer) != nil {
			_ = peer.Close()
			http.Error(w, "remote description", 400)
			return
		}
		answer, err := peer.CreateAnswer(nil)
		if err != nil {
			_ = peer.Close()
			http.Error(w, "answer", 500)
			return
		}
		gathered := webrtc.GatheringCompletePromise(peer)
		if peer.SetLocalDescription(answer) != nil {
			_ = peer.Close()
			http.Error(w, "local description", 500)
			return
		}
		select {
		case <-gathered:
		case <-r.Context().Done():
			_ = peer.Close()
			return
		case <-time.After(10 * time.Second):
			_ = peer.Close()
			http.Error(w, "ICE timeout", 504)
			return
		}
		_ = json.NewEncoder(w).Encode(peer.LocalDescription())
	})
	return service
}
