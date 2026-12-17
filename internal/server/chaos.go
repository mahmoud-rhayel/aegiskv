package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/mahmoud-rhayel/aegiskv/internal/telemetry"
	"github.com/mahmoud-rhayel/aegiskv/internal/transport"
)

// Chaos limits keep the fault-injection API from becoming a denial-of-service
// primitive even for admins.
const (
	maxDown        = 60 * time.Second
	minDown        = 500 * time.Millisecond
	maxLatency     = 5000
	maxLoadTime    = 60 * time.Second
	maxConcurrency = 256
	maxLoadValue   = 4096
)

func (s *Server) handleCrash(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DownMs int64 `json:"down_ms"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, codes.InvalidArgument, err.Error())
		return
	}
	down := time.Duration(req.DownMs) * time.Millisecond
	if req.DownMs == 0 {
		down = 5 * time.Second
	}
	if down < minDown || down > maxDown {
		writeError(w, codes.InvalidArgument, "down_ms must be between 500 and 60000")
		return
	}
	if err := s.replica.crash(down); err != nil {
		writeErr(w, err)
		return
	}
	s.metrics.ChaosActions.WithLabelValues("crash").Inc()
	writeJSON(w, http.StatusAccepted, map[string]any{"crashed": true, "node_id": s.cfg.NodeID, "recover_in_ms": down.Milliseconds()})
}

func (s *Server) handleRecover(w http.ResponseWriter, _ *http.Request) {
	err := s.replica.recover()
	if err != nil && !errors.Is(err, errNotDown) {
		writeErr(w, err)
		return
	}
	s.metrics.ChaosActions.WithLabelValues("recover").Inc()
	writeJSON(w, http.StatusOK, map[string]any{"up": true, "was_down": err == nil})
}

func (s *Server) handleSetFaults(w http.ResponseWriter, r *http.Request) {
	var fs transport.FaultState
	if err := decodeJSON(r, &fs); err != nil {
		writeError(w, codes.InvalidArgument, err.Error())
		return
	}
	if fs.LatencyMs < 0 || fs.LatencyMs > maxLatency || fs.JitterMs < 0 || fs.JitterMs > maxLatency {
		writeError(w, codes.InvalidArgument, "latency_ms and jitter_ms must be between 0 and 5000")
		return
	}
	if fs.DropRate < 0 || fs.DropRate > 1 {
		writeError(w, codes.InvalidArgument, "drop_rate must be between 0 and 1")
		return
	}
	if len(fs.BlockedPeers) > len(s.cfg.Peers) {
		writeError(w, codes.InvalidArgument, "too many blocked peers")
		return
	}
	for _, p := range fs.BlockedPeers {
		if _, ok := s.cfg.Peers[p]; !ok || p == s.cfg.NodeID {
			writeError(w, codes.InvalidArgument, fmt.Sprintf("blocked peer %d is not another cluster member", p))
			return
		}
	}
	s.replica.faults.Set(fs)
	s.metrics.ChaosActions.WithLabelValues("faults").Inc()
	s.log.Warn("chaos: network faults injected", "faults", fs, "principal", principalFrom(r.Context()).Name)
	writeJSON(w, http.StatusOK, s.replica.faults.State())
}

func (s *Server) handleHeal(w http.ResponseWriter, _ *http.Request) {
	s.replica.faults.Heal()
	s.metrics.ChaosActions.WithLabelValues("heal").Inc()
	s.log.Info("chaos: network healed")
	writeJSON(w, http.StatusOK, s.replica.faults.State())
}

// ---------------------------------------------------------------- load generator

type loadParams struct {
	DurationMs  int64 `json:"duration_ms"`
	Concurrency int   `json:"concurrency"`
	ValueBytes  int   `json:"value_bytes"`
}

type loadStatus struct {
	Running     bool       `json:"running"`
	Until       *time.Time `json:"until,omitempty"`
	Concurrency int        `json:"concurrency,omitempty"`
	Completed   int64      `json:"completed"`
	Failed      int64      `json:"failed"`
}

// loadGen drives write traffic through this node ("Blast Write Traffic").
// Writes go through the normal Propose path, so they are replicated,
// forwarded to the leader when needed and fully durable.
type loadGen struct {
	s         *Server
	ctl       sync.Mutex // serialises start/stop
	mu        sync.Mutex // guards the fields below
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	until     time.Time
	conc      int
	completed atomic.Int64
	failed    atomic.Int64
}

func (g *loadGen) start(p loadParams) error {
	d := time.Duration(p.DurationMs) * time.Millisecond
	if p.DurationMs == 0 {
		d = 10 * time.Second
	}
	if p.Concurrency == 0 {
		p.Concurrency = 32
	}
	if p.ValueBytes == 0 {
		p.ValueBytes = 128
	}
	if d <= 0 || d > maxLoadTime || p.Concurrency < 1 || p.Concurrency > maxConcurrency || p.ValueBytes < 1 || p.ValueBytes > maxLoadValue {
		return errors.New("duration_ms must be 1..60000, concurrency 1..256, value_bytes 1..4096")
	}
	g.ctl.Lock()
	defer g.ctl.Unlock()
	g.stopLocked()
	g.mu.Lock()
	defer g.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	g.cancel, g.until, g.conc = cancel, time.Now().Add(d), p.Concurrency
	g.completed.Store(0)
	g.failed.Store(0)
	for w := 0; w < p.Concurrency; w++ {
		g.wg.Add(1)
		go g.worker(ctx, w, p.ValueBytes)
	}
	return nil
}

func (g *loadGen) worker(ctx context.Context, w, size int) {
	defer g.wg.Done()
	value := make([]byte, size)
	for seq := 0; ctx.Err() == nil; seq++ {
		_, _ = rand.Read(value)
		key := fmt.Sprintf("blast/%d/%d/%04d", g.s.cfg.NodeID, w, seq%1000)
		opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		start := time.Now()
		_, err := g.s.doPut(opCtx, []byte(key), value, 0)
		cancel()
		if ctx.Err() != nil {
			return // stopping; do not count the interrupted request
		}
		g.s.window.Observe(telemetry.OpPut, time.Since(start), err != nil)
		if err != nil {
			g.failed.Add(1)
			// Back off briefly while the cluster has no leader.
			select {
			case <-time.After(50 * time.Millisecond):
			case <-ctx.Done():
				return
			}
			continue
		}
		g.completed.Add(1)
	}
}

func (g *loadGen) stop() {
	g.ctl.Lock()
	defer g.ctl.Unlock()
	g.stopLocked()
}

func (g *loadGen) stopLocked() {
	g.mu.Lock()
	cancel := g.cancel
	g.cancel = nil
	g.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	g.wg.Wait()
}

func (g *loadGen) status() loadStatus {
	g.mu.Lock()
	defer g.mu.Unlock()
	st := loadStatus{Completed: g.completed.Load(), Failed: g.failed.Load()}
	if g.cancel != nil && time.Now().Before(g.until) {
		u := g.until
		st.Running, st.Until, st.Concurrency = true, &u, g.conc
	}
	return st
}

func (s *Server) handleLoad(w http.ResponseWriter, r *http.Request) {
	var p loadParams
	if err := decodeJSON(r, &p); err != nil {
		writeError(w, codes.InvalidArgument, err.Error())
		return
	}
	if err := s.load.start(p); err != nil {
		writeError(w, codes.InvalidArgument, err.Error())
		return
	}
	s.metrics.ChaosActions.WithLabelValues("load").Inc()
	writeJSON(w, http.StatusAccepted, s.load.status())
}

func (s *Server) handleStopLoad(w http.ResponseWriter, _ *http.Request) {
	s.load.stop()
	writeJSON(w, http.StatusOK, s.load.status())
}
