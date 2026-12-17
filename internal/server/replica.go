package server

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/mahmoud-rhayel/aegiskv/internal/metrics"
	"github.com/mahmoud-rhayel/aegiskv/internal/node"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
	"github.com/mahmoud-rhayel/aegiskv/internal/transport"
)

// ErrReplicaDown is returned while the replica is stopped (chaos crash).
var ErrReplicaDown = errors.New("replica is down")

// replica owns the Raft node, its transport and the peer listener, and can
// crash and recover them in-process. A crash stops the node without a
// leadership hand-off and closes the peer port, so the rest of the cluster
// observes exactly what a power loss looks like; recovery re-opens every
// file from disk through the normal crash-recovery path.
type replica struct {
	cfg       *Config
	log       *slog.Logger
	keyring   *seal.Keyring
	serverTLS *tls.Config
	clientTLS *tls.Config
	faults    *transport.Faults
	metrics   *metrics.Metrics

	mu        sync.RWMutex
	n         *node.Node
	tr        *transport.Transport
	peerSrv   *grpc.Server
	down      bool
	downUntil time.Time
	restartT  *time.Timer
	closed    bool
	fatal     chan error
}

func (r *replica) start() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.startLocked()
}

func (r *replica) startLocked() error {
	if r.closed {
		return errors.New("replica closed")
	}
	peers := map[uint64]string{}
	for id, addr := range r.cfg.Peers {
		if id != r.cfg.NodeID {
			peers[id] = addr
		}
	}
	tr, err := transport.New(transport.Config{ID: r.cfg.NodeID, Peers: peers, ClientTLS: r.clientTLS, Faults: r.faults, Logger: r.log})
	if err != nil {
		return err
	}
	var lis net.Listener
	for attempt := 0; ; attempt++ {
		lis, err = net.Listen("tcp", r.cfg.PeerAddr)
		if err == nil {
			break
		}
		if attempt >= 50 {
			return fmt.Errorf("listen on peer address %s: %w", r.cfg.PeerAddr, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	srv := grpc.NewServer(transport.ServerOptions(r.serverTLS)...)
	tr.Register(srv)
	n, err := node.Start(node.Config{
		ID: r.cfg.NodeID, Voters: r.cfg.Voters(), DataDir: filepath.Join(r.cfg.DataDir, "replica"),
		TickInterval: r.cfg.TickInterval, ElectionTicks: r.cfg.ElectionTicks,
		SnapshotEntries: r.cfg.SnapshotEntries, SnapshotTrailing: r.cfg.SnapshotTrailing,
		Keyring: r.keyring, Transport: tr, Logger: r.log, NoSync: r.cfg.NoSync, Hooks: r.metrics.Hooks(),
	})
	if err != nil {
		_ = lis.Close()
		tr.Stop()
		return err
	}
	go func() { _ = srv.Serve(lis) }()
	tr.Start()
	r.n, r.tr, r.peerSrv, r.down = n, tr, srv, false
	go r.watch(n)
	return nil
}

// watch escalates a fail-stop storage error to the process: the
// orchestrator restarts it and crash recovery runs from a clean slate.
func (r *replica) watch(n *node.Node) {
	<-n.Done()
	if msg := n.Failure(); msg != "" {
		select {
		case r.fatal <- errors.New(msg):
		default:
		}
	}
}

func (r *replica) stopLocked(graceful bool) {
	if r.n == nil {
		return
	}
	r.peerSrv.Stop()
	r.n.Stop(graceful)
	r.tr.Stop()
	r.n, r.tr, r.peerSrv = nil, nil, nil
}

// crash stops the replica abruptly and schedules recovery after downFor.
func (r *replica) crash(downFor time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down || r.n == nil {
		return ErrReplicaDown
	}
	r.stopLocked(false)
	r.down = true
	r.downUntil = time.Now().Add(downFor)
	r.restartT = time.AfterFunc(downFor, func() {
		if err := r.recover(); err != nil && !errors.Is(err, errNotDown) {
			r.log.Error("replica: recovery after crash failed", "error", err)
			select {
			case r.fatal <- err:
			default:
			}
		}
	})
	r.log.Warn("replica: crashed by chaos request", "down_for", downFor)
	return nil
}

var errNotDown = errors.New("replica is not down")

// recover restarts a crashed replica from disk.
func (r *replica) recover() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.down {
		return errNotDown
	}
	if r.restartT != nil {
		r.restartT.Stop()
	}
	if err := r.startLocked(); err != nil {
		return err
	}
	r.log.Info("replica: recovered from disk after crash")
	return nil
}

// current returns the running node or ErrReplicaDown.
func (r *replica) current() (*node.Node, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.down || r.n == nil {
		return nil, ErrReplicaDown
	}
	return r.n, nil
}

// Snapshot implements metrics.Source.
func (r *replica) Snapshot() (node.Status, map[uint64]transport.PeerStats, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.down || r.n == nil {
		return node.Status{ID: r.cfg.NodeID, Role: "down"}, nil, false
	}
	return r.n.Status(), r.tr.Stats(), true
}

func (r *replica) downInfo() (bool, time.Time) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.down, r.downUntil
}

func (r *replica) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.restartT != nil {
		r.restartT.Stop()
	}
	r.closed = true
	r.stopLocked(true)
}
