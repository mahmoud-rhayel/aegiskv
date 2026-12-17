// Package node runs one AegisKV replica: it owns the Raft core, drives it with
// a ticker, persists its output, ships messages through the transport,
// applies committed entries to the state machine and serves proposals and
// linearizable reads.
//
// Concurrency model: a single goroutine (run) owns the raft.RawNode and all
// replication state. Everything else communicates with it through channels,
// which keeps the core free of locks and makes the ordering contract of a
// Raft Ready (persist -> send -> apply -> advance) trivially correct.
package node

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
	"github.com/mahmoud-rhayel/aegiskv/internal/fsm"
	"github.com/mahmoud-rhayel/aegiskv/internal/raft"
	"github.com/mahmoud-rhayel/aegiskv/internal/raftstore"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
	"github.com/mahmoud-rhayel/aegiskv/internal/transport"
)

// Errors surfaced to API clients.
var (
	ErrStopped           = errors.New("node is stopped")
	ErrNoLeader          = errors.New("no leader available")
	ErrLeadershipChanged = errors.New("leadership changed before the operation completed; outcome unknown")
	ErrTimeout           = errors.New("operation timed out")
	// ErrForwardFailed means the request reached the leader but the reply was
	// lost (connection reset, leader crash): the outcome is unknown.
	ErrForwardFailed = errors.New("forwarded request failed after reaching the leader; outcome unknown")

	errReadRetry = errors.New("read index request unanswered; retrying")
)

// NotLeaderError reports that the node is not the leader.
type NotLeaderError struct{ Leader uint64 }

func (e *NotLeaderError) Error() string { return fmt.Sprintf("not leader (leader is %d)", e.Leader) }

// Hooks are optional observability callbacks.
type Hooks struct {
	OnFsync        func(time.Duration)
	OnApply        func(entries int, d time.Duration)
	OnLeaderChange func(lead uint64)
	OnSnapshot     func(index uint64, d time.Duration)
	OnProposal     func(ok bool)
}

// Config configures a node.
type Config struct {
	ID               uint64
	Voters           []uint64
	DataDir          string
	TickInterval     time.Duration
	ElectionTicks    int
	HeartbeatTicks   int
	SnapshotEntries  uint64
	SnapshotTrailing uint64
	Keyring          *seal.Keyring
	Transport        *transport.Transport
	Logger           *slog.Logger
	NoSync           bool
	Hooks            Hooks
}

func (c *Config) defaults() {
	if c.TickInterval == 0 {
		c.TickInterval = 50 * time.Millisecond
	}
	if c.ElectionTicks == 0 {
		c.ElectionTicks = 10
	}
	if c.HeartbeatTicks == 0 {
		c.HeartbeatTicks = 1
	}
	if c.SnapshotEntries == 0 {
		c.SnapshotEntries = 50000
	}
	if c.SnapshotTrailing == 0 {
		c.SnapshotTrailing = 5000
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
}

type proposeResult struct {
	res fsm.Result
	err error
}

type proposal struct {
	data  []byte
	done  chan proposeResult
	term  uint64
	index uint64
}

type readResult struct {
	index uint64
	err   error
}

type readReq struct {
	done    chan readResult
	index   uint64
	created time.Time
}

// Node is a running replica.
type Node struct {
	cfg   Config
	log   *slog.Logger
	rn    *raft.RawNode
	store *raftstore.Store
	fsm   *fsm.FSM
	tr    *transport.Transport

	recvc  chan raft.Message
	propc  chan *proposal
	readc  chan *readReq
	localc chan func()
	stopc  chan struct{}
	donec  chan struct{}
	once   sync.Once
	bg     sync.WaitGroup

	// Owned by the run goroutine.
	pending       map[uint64]*proposal
	reads         map[string][]*readReq
	waitApply     []*readReq
	readSeq       uint64
	snapshotting  bool
	lastSnapIndex uint64
	// Snapshot installation runs in the background so that the loop keeps
	// answering heartbeats; committed entries wait in backlog meanwhile.
	restoring   bool
	queuedSnap  *raft.SnapshotMeta // a newer snapshot that arrived meanwhile
	backlog     []raft.Entry
	fatal       error // set by a background completion; stops the loop
	lastPublish time.Time
	isLeader    bool
	lead        uint64

	status  atomic.Pointer[Status]
	failure atomic.Pointer[string]
}

// Start opens persistent state, reconciles it and starts the replica.
func Start(cfg Config) (*Node, error) {
	cfg.defaults()
	log := cfg.Logger // callers attach node identity attributes
	var walSealer *seal.Sealer
	if cfg.Keyring != nil {
		var err error
		if walSealer, err = cfg.Keyring.Sealer(seal.PurposeWAL); err != nil {
			return nil, err
		}
	}
	store, err := raftstore.Open(raftstore.Options{
		Dir: filepath.Join(cfg.DataDir, "wal"), Voters: cfg.Voters, Sealer: walSealer,
		NoSync: cfg.NoSync, OnSync: cfg.Hooks.OnFsync, Logger: log,
	})
	if err != nil {
		return nil, fmt.Errorf("node: open raft log: %w", err)
	}
	sm, err := fsm.Open(fsm.Options{Dir: cfg.DataDir, Keyring: cfg.Keyring, Logger: log})
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("node: open state machine: %w", err)
	}
	fail := func(err error) (*Node, error) {
		_ = sm.Close()
		_ = store.Close()
		return nil, err
	}
	// Reconcile the state machine with the log: if it is behind the latest
	// snapshot (crash during restore, or quarantined after corruption),
	// rebuild it from the snapshot file before replaying the log.
	snap, _ := store.Snapshot()
	if sm.Applied() < snap.Meta.Index {
		path := sm.SnapshotPath(snap.Meta.Index, snap.Meta.Term)
		log.Warn("node: state machine behind snapshot; restoring", "applied", sm.Applied(), "snapshot", snap.Meta.Index)
		if err := sm.Restore(path, snap.Meta.Index, snap.Meta.Term); err != nil {
			return fail(fmt.Errorf("node: restore from snapshot: %w", err))
		}
	}
	applied := sm.Applied()
	last, _ := store.LastIndex()
	if applied > last {
		return fail(fmt.Errorf("node: state machine applied index %d is ahead of the raft log (%d); refusing to start", applied, last))
	}
	// Commit-index-only hard-state updates are not fsynced; entries that were
	// applied were certainly committed, so never restart behind them.
	if hs := store.HardState(); hs.Commit < applied {
		hs.Commit = applied
		store.SetHardState(hs)
	}
	rn, err := raft.NewRawNode(&raft.Config{
		ID: cfg.ID, ElectionTick: cfg.ElectionTicks, HeartbeatTick: cfg.HeartbeatTicks,
		Storage: store, Applied: applied, MaxSizePerMsg: 1 << 20, MaxInflightMsgs: 256,
		PreVote: true, CheckQuorum: true, Logger: raftLogger{log},
	})
	if err != nil {
		return fail(err)
	}
	n := &Node{
		cfg: cfg, log: log, rn: rn, store: store, fsm: sm, tr: cfg.Transport,
		recvc: make(chan raft.Message, 8192), propc: make(chan *proposal, 4096),
		readc: make(chan *readReq, 4096), localc: make(chan func(), 1024),
		stopc: make(chan struct{}), donec: make(chan struct{}),
		pending: map[uint64]*proposal{}, reads: map[string][]*readReq{},
		lastSnapIndex: snap.Meta.Index,
	}
	n.publishStatus(true)
	if n.tr != nil {
		n.tr.SetHandler(n)
	}
	go n.run()
	log.Info("node started", "applied", applied, "last_index", last, "snapshot", snap.Meta.Index)
	return n, nil
}

// ID returns the node id.
func (n *Node) ID() uint64 { return n.cfg.ID }

// FSM exposes the state machine for local reads.
func (n *Node) FSM() *fsm.FSM { return n.fsm }

// Done is closed when the replica stops.
func (n *Node) Done() <-chan struct{} { return n.donec }

// Failure returns a non-empty message if the replica stopped due to an error.
func (n *Node) Failure() string {
	if p := n.failure.Load(); p != nil {
		return *p
	}
	return ""
}

func (n *Node) enqueueLocal(f func()) {
	select {
	case n.localc <- f:
	case <-n.stopc:
	}
}

func (n *Node) run() {
	defer close(n.donec)
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopc:
			n.failAll(ErrStopped)
			return
		case <-ticker.C:
			n.rn.Tick()
			n.expireReads()
		case m := <-n.recvc:
			n.step(m)
		drain:
			for i := 0; i < 512; i++ {
				select {
				case m := <-n.recvc:
					n.step(m)
				default:
					break drain
				}
			}
		case p := <-n.propc:
			batch := []*proposal{p}
		drainProps:
			for len(batch) < 1024 {
				select {
				case p := <-n.propc:
					batch = append(batch, p)
				default:
					break drainProps
				}
			}
			n.propose(batch)
		case r := <-n.readc:
			batch := []*readReq{r}
		drainReads:
			for len(batch) < 1024 {
				select {
				case r := <-n.readc:
					batch = append(batch, r)
				default:
					break drainReads
				}
			}
			n.readIndex(batch)
		case f := <-n.localc:
			f()
		}
		if err := n.handleReady(); err != nil {
			msg := err.Error()
			n.failure.Store(&msg)
			n.log.Error("node: fatal storage error; stopping replica (fail-stop)", "error", err)
			n.failAll(fmt.Errorf("replica failed: %w", err))
			n.publishStatus(true)
			return
		}
		n.publishStatus(false)
	}
}

func (n *Node) step(m raft.Message) {
	if err := n.rn.Step(m); err != nil && !errors.Is(err, raft.ErrProposalDropped) {
		n.log.Debug("node: step failed", "type", m.Type.String(), "from", m.From, "error", err)
	}
}

func (n *Node) propose(batch []*proposal) {
	lead, state, _ := n.rn.Basic()
	if state != raft.StateLeader {
		for _, p := range batch {
			p.done <- proposeResult{err: &NotLeaderError{Leader: lead}}
		}
		return
	}
	data := make([][]byte, len(batch))
	for i, p := range batch {
		data[i] = p.data
	}
	idx, term, err := n.rn.Propose(data...)
	if err != nil {
		// A leadership transfer is in progress; the client should retry.
		for _, p := range batch {
			p.done <- proposeResult{err: ErrNoLeader}
		}
		return
	}
	for i, p := range batch {
		p.index, p.term = idx+uint64(i), term // #nosec G115 -- i is a small slice index
		n.pending[p.index] = p
	}
}

func (n *Node) readIndex(batch []*readReq) {
	n.readSeq++
	ctx := make([]byte, 16)
	binary.BigEndian.PutUint64(ctx[0:8], n.cfg.ID)
	binary.BigEndian.PutUint64(ctx[8:16], n.readSeq)
	if err := n.rn.ReadIndex(ctx); err != nil {
		for _, r := range batch {
			r.done <- readResult{err: ErrNoLeader}
		}
		return
	}
	n.reads[string(ctx)] = batch
}

// expireReads fails read-index requests whose response was lost (dropped
// message, partitioned leader) so that callers re-issue them. Reads are
// idempotent, so retrying is always safe.
func (n *Node) expireReads() {
	cutoff := time.Now().Add(-time.Second)
	for k, rs := range n.reads {
		if len(rs) > 0 && rs[0].created.Before(cutoff) {
			for _, r := range rs {
				r.done <- readResult{err: errReadRetry}
			}
			delete(n.reads, k)
		}
	}
}

func (n *Node) failAll(err error) {
	for idx, p := range n.pending {
		p.done <- proposeResult{err: err}
		delete(n.pending, idx)
	}
	n.failReads(err)
	for _, r := range n.waitApply {
		r.done <- readResult{err: err}
	}
	n.waitApply = nil
}

func (n *Node) failReads(err error) {
	for k, rs := range n.reads {
		for _, r := range rs {
			r.done <- readResult{err: err}
		}
		delete(n.reads, k)
	}
}

func (n *Node) onSoftState(ss *raft.SoftState) {
	wasLeader := n.isLeader
	n.isLeader = ss.State == raft.StateLeader
	if ss.Lead != n.lead {
		n.lead = ss.Lead
		if n.cfg.Hooks.OnLeaderChange != nil {
			n.cfg.Hooks.OnLeaderChange(ss.Lead)
		}
		n.log.Info("node: leader changed", "leader", ss.Lead, "role", ss.State.String())
		// Raft discards pending read-index requests on a leader change.
		n.failReads(ErrLeadershipChanged)
	}
	if wasLeader && !n.isLeader {
		for idx, p := range n.pending {
			p.done <- proposeResult{err: ErrLeadershipChanged}
			delete(n.pending, idx)
		}
	}
}

func (n *Node) handleReady() error {
	if n.fatal != nil {
		return n.fatal
	}
	for n.rn.HasReady() {
		rd := n.rn.Ready()
		if rd.SoftState != nil {
			n.onSoftState(rd.SoftState)
		}
		sync := rd.MustSync
		if err := n.store.Save(rd.HardState, rd.Entries, rd.Snapshot, sync); err != nil {
			return fmt.Errorf("persist ready: %w", err)
		}
		if !rd.Snapshot.IsEmpty() {
			meta := rd.Snapshot.Meta
			if n.restoring {
				// Install the newest snapshot next; it supersedes any
				// entries buffered behind the current one.
				n.queuedSnap = &meta
				n.backlog = dropThrough(n.backlog, meta.Index)
			} else {
				n.startRestore(meta)
			}
		}
		if n.tr != nil {
			msgs := rd.Messages[:0:0]
			for _, m := range rd.Messages {
				if m.Type == raft.MsgSnap && m.Snapshot != nil {
					n.tr.SendSnapshot(m, n.fsm.SnapshotPath(m.Snapshot.Index, m.Snapshot.Term))
					continue
				}
				msgs = append(msgs, m)
			}
			n.tr.Send(msgs)
		}
		if n.restoring {
			n.backlog = append(n.backlog, rd.CommittedEntries...)
		} else if err := n.applyCommitted(rd.CommittedEntries); err != nil {
			return err
		}
		for _, rs := range rd.ReadStates {
			reqs := n.reads[string(rs.RequestCtx)]
			delete(n.reads, string(rs.RequestCtx))
			for _, r := range reqs {
				r.index = rs.Index
				n.waitApply = append(n.waitApply, r)
			}
		}
		n.releaseReads()
		n.rn.Advance(rd)
	}
	n.maybeSnapshot()
	return nil
}

// applyCommitted applies entries to the state machine and completes the
// local proposals they carry.
func (n *Node) applyCommitted(ents []raft.Entry) error {
	if len(ents) == 0 {
		return nil
	}
	start := time.Now()
	results, err := n.fsm.Apply(ents)
	if err != nil {
		return err
	}
	if n.cfg.Hooks.OnApply != nil {
		n.cfg.Hooks.OnApply(len(ents), time.Since(start))
	}
	for _, r := range results {
		p, ok := n.pending[r.Index]
		if !ok {
			continue
		}
		delete(n.pending, r.Index)
		if p.term != r.Term {
			p.done <- proposeResult{err: ErrLeadershipChanged}
			continue
		}
		p.done <- proposeResult{res: r}
	}
	return nil
}

// releaseReads completes linearizable reads whose index has been applied.
func (n *Node) releaseReads() {
	if len(n.waitApply) == 0 {
		return
	}
	applied := n.fsm.Applied()
	keep := n.waitApply[:0]
	for _, r := range n.waitApply {
		if r.index <= applied {
			r.done <- readResult{index: r.index}
		} else {
			keep = append(keep, r)
		}
	}
	n.waitApply = keep
}

// startRestore installs a snapshot into the state machine in the background.
// The Raft log already holds the snapshot, so the loop keeps ticking,
// answering heartbeats and accepting appends; applying waits.
func (n *Node) startRestore(meta raft.SnapshotMeta) {
	n.restoring = true
	n.backlog = dropThrough(n.backlog, meta.Index)
	path := n.fsm.SnapshotPath(meta.Index, meta.Term)
	n.bg.Add(1)
	go func() {
		defer n.bg.Done()
		start := time.Now()
		err := n.fsm.Restore(path, meta.Index, meta.Term)
		n.enqueueLocal(func() { n.restoreDone(meta, err, time.Since(start)) })
	}()
}

// restoreDone runs on the loop when a background install finishes.
func (n *Node) restoreDone(meta raft.SnapshotMeta, err error, dur time.Duration) {
	if err != nil {
		n.fatal = fmt.Errorf("install snapshot %d: %w", meta.Index, err)
		return
	}
	n.lastSnapIndex = max(n.lastSnapIndex, meta.Index)
	n.log.Info("node: snapshot installed", "index", meta.Index, "duration", dur)
	if next := n.queuedSnap; next != nil {
		n.queuedSnap = nil
		n.startRestore(*next)
		return
	}
	n.restoring = false
	ents := dropThrough(n.backlog, meta.Index)
	n.backlog = nil
	if err := n.applyCommitted(ents); err != nil {
		n.fatal = err
		return
	}
	n.releaseReads()
}

// dropThrough removes the entries a snapshot at index already covers.
func dropThrough(ents []raft.Entry, index uint64) []raft.Entry {
	for i, e := range ents {
		if e.Index > index {
			return ents[i:]
		}
	}
	return nil
}

func (n *Node) maybeSnapshot() {
	applied := n.fsm.Applied()
	if n.snapshotting || n.restoring || applied < n.lastSnapIndex+n.cfg.SnapshotEntries {
		return
	}
	term, err := n.store.Term(applied)
	if err != nil {
		return
	}
	job, err := n.fsm.BeginSnapshot(applied, term)
	if errors.Is(err, fsm.ErrSnapshotBusy) {
		return // a merge is running; retried after the next Ready
	}
	if err != nil {
		n.log.Warn("node: cannot begin snapshot", "error", err)
		return
	}
	n.snapshotting = true
	n.bg.Add(1)
	go func() {
		defer n.bg.Done()
		start := time.Now()
		_, err := job.Run()
		dur := time.Since(start)
		n.enqueueLocal(func() { n.snapshotDone(job.Index, err, dur) })
	}()
}

func (n *Node) snapshotDone(index uint64, err error, dur time.Duration) {
	n.snapshotting = false
	if err != nil {
		n.log.Warn("node: snapshot failed", "index", index, "error", err)
		return
	}
	if _, err := n.store.CreateSnapshot(index); err != nil {
		if !errors.Is(err, raft.ErrSnapOutOfDate) {
			n.log.Warn("node: record snapshot", "index", index, "error", err)
		}
		return
	}
	n.lastSnapIndex = index
	if index > n.cfg.SnapshotTrailing {
		if _, err := n.store.Compact(index - n.cfg.SnapshotTrailing); err != nil && !errors.Is(err, raft.ErrCompacted) {
			n.log.Warn("node: compact log", "error", err)
		}
	}
	if err := n.fsm.PruneSnapshots(2); err != nil {
		n.log.Warn("node: prune snapshots", "error", err)
	}
	if n.cfg.Hooks.OnSnapshot != nil {
		n.cfg.Hooks.OnSnapshot(index, dur)
	}
	n.log.Info("node: snapshot complete", "index", index, "duration", dur)
	n.bg.Add(1)
	go func() {
		defer n.bg.Done()
		if merged, err := n.fsm.MaybeMerge(); err != nil {
			n.log.Warn("node: merge failed", "error", err)
		} else if merged {
			n.log.Info("node: storage merge complete")
		}
	}()
}

// ---------------------------------------------------------------- public API

func (n *Node) proposeLocal(ctx context.Context, data []byte) (fsm.Result, error) {
	p := &proposal{data: data, done: make(chan proposeResult, 1)}
	select {
	case n.propc <- p:
	case <-ctx.Done():
		return fsm.Result{}, ctxErr(ctx)
	case <-n.stopc:
		return fsm.Result{}, ErrStopped
	}
	select {
	case r := <-p.done:
		if n.cfg.Hooks.OnProposal != nil {
			n.cfg.Hooks.OnProposal(r.err == nil)
		}
		return r.res, r.err
	case <-ctx.Done():
		return fsm.Result{}, ctxErr(ctx)
	case <-n.donec:
		return fsm.Result{}, ErrStopped
	}
}

// forwardOutcome classifies a failed forward that may have reached the
// leader. retry is true only when the leader provably refused before
// proposing; every other failure leaves the outcome unknown and must not be
// retried blindly, as that could apply the command twice.
func forwardOutcome(ctx context.Context, ferr error) (retry bool, err error) {
	if ctx.Err() != nil {
		return false, ctxErr(ctx)
	}
	st, _ := status.FromError(ferr)
	switch st.Code() {
	case codes.FailedPrecondition:
		return true, nil
	case codes.InvalidArgument:
		return false, fsm.ErrInvalidCommand
	case codes.DeadlineExceeded:
		return false, ErrTimeout
	case codes.Aborted:
		return false, ErrLeadershipChanged
	default:
		return false, fmt.Errorf("%w: %v", ErrForwardFailed, st.Code())
	}
}

func ctxErr(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return ErrTimeout
	}
	return ctx.Err()
}

// Propose replicates a command, forwarding to the leader when necessary,
// and returns once it is committed and applied.
func (n *Node) Propose(ctx context.Context, cmd []byte) (fsm.Result, error) {
	backoff := 25 * time.Millisecond
	for {
		res, err := n.proposeLocal(ctx, cmd)
		var nl *NotLeaderError
		switch {
		case err == nil:
			return res, res.Err
		case errors.As(err, &nl) && nl.Leader != 0 && nl.Leader != n.cfg.ID && n.tr != nil:
			idx, term, raw, ferr := n.tr.ForwardTo(ctx, nl.Leader, cmd)
			if ferr == nil {
				var ar aegisv1.ApplyResult
				if uerr := proto.Unmarshal(raw, &ar); uerr != nil {
					return fsm.Result{}, uerr
				}
				return fsm.Result{Index: idx, Term: term, Existed: ar.GetExisted()}, nil
			}
			if !errors.Is(ferr, transport.ErrNotSent) {
				if retry, err := forwardOutcome(ctx, ferr); !retry {
					return fsm.Result{}, err
				}
			}
		case errors.As(err, &nl), errors.Is(err, ErrNoLeader):
			// Election in progress: wait for a leader.
		default:
			return fsm.Result{}, err
		}
		select {
		case <-time.After(backoff):
			backoff = min(backoff*2, 400*time.Millisecond)
		case <-ctx.Done():
			return fsm.Result{}, ErrNoLeader
		case <-n.donec:
			return fsm.Result{}, ErrStopped
		}
	}
}

// LinearizableRead blocks until this replica's state machine reflects every
// write committed before the call (Raft ReadIndex), and returns that index.
func (n *Node) LinearizableRead(ctx context.Context) (uint64, error) {
	backoff := 25 * time.Millisecond
	for {
		r := &readReq{done: make(chan readResult, 1), created: time.Now()}
		select {
		case n.readc <- r:
		case <-ctx.Done():
			return 0, ctxErr(ctx)
		case <-n.stopc:
			return 0, ErrStopped
		}
		var res readResult
		select {
		case res = <-r.done:
		case <-ctx.Done():
			return 0, ctxErr(ctx)
		case <-n.donec:
			return 0, ErrStopped
		}
		if res.err == nil {
			return res.index, nil
		}
		if errors.Is(res.err, errReadRetry) {
			continue
		}
		if !errors.Is(res.err, ErrNoLeader) && !errors.Is(res.err, ErrLeadershipChanged) {
			return 0, res.err
		}
		select {
		case <-time.After(backoff):
			backoff = min(backoff*2, 400*time.Millisecond)
		case <-ctx.Done():
			return 0, ErrNoLeader
		case <-n.donec:
			return 0, ErrStopped
		}
	}
}

// TransferLeadership asks the cluster to move leadership to target (or to
// the most up-to-date follower when target is 0) and waits for it.
func (n *Node) TransferLeadership(ctx context.Context, target uint64) error {
	done := make(chan error, 1)
	n.enqueueLocal(func() {
		st := n.rn.Status()
		if st.SoftState.State != raft.StateLeader {
			done <- &NotLeaderError{Leader: st.SoftState.Lead}
			return
		}
		if target == 0 {
			var best uint64
			for id, pr := range st.Progress {
				if id != n.cfg.ID && (best == 0 || pr.Match > st.Progress[best].Match) {
					best = id
				}
			}
			target = best
		}
		if target == 0 || target == n.cfg.ID {
			done <- errors.New("no transfer target")
			return
		}
		n.rn.TransferLeader(target)
		done <- nil
	})
	select {
	case err := <-done:
		if err != nil {
			return err
		}
	case <-ctx.Done():
		return ctxErr(ctx)
	}
	for {
		if s := n.Status(); s.Lead != n.cfg.ID && s.Lead != 0 {
			return nil
		}
		select {
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
			return ctxErr(ctx)
		}
	}
}

// Stop shuts the replica down. If graceful and this node leads, leadership
// is handed off first to minimise unavailability.
func (n *Node) Stop(graceful bool) {
	if graceful && n.Status().Role == raft.StateLeader.String() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := n.TransferLeadership(ctx, 0); err != nil {
			n.log.Warn("node: leadership transfer before shutdown failed", "error", err)
		}
		cancel()
	}
	n.once.Do(func() { close(n.stopc) })
	<-n.donec
	n.bg.Wait()
	if n.tr != nil {
		n.tr.SetHandler(nil)
	}
	if err := n.store.Close(); err != nil {
		n.log.Warn("node: close raft log", "error", err)
	}
	if err := n.fsm.Close(); err != nil {
		n.log.Warn("node: close state machine", "error", err)
	}
	n.log.Info("node stopped", "graceful", graceful)
}

// ---------------------------------------------------------------- transport.Handler

// Step implements transport.Handler.
func (n *Node) Step(m raft.Message) {
	select {
	case n.recvc <- m:
	default:
		// Overloaded: dropping is safe, Raft retransmits.
	}
}

// ReceiveSnapshot implements transport.Handler.
func (n *Node) ReceiveSnapshot(_ context.Context, m raft.Message, r io.Reader, sha func() []byte) error {
	if _, err := n.fsm.ReceiveSnapshot(m.Snapshot.Index, m.Snapshot.Term, r, sha); err != nil {
		return err
	}
	select {
	case n.recvc <- m:
		return nil
	case <-n.stopc:
		return ErrStopped
	}
}

// ReportUnreachable implements transport.Handler.
func (n *Node) ReportUnreachable(id uint64) {
	select {
	case n.localc <- func() { n.rn.ReportUnreachable(id) }:
	default:
	}
}

// ReportSnapshot implements transport.Handler.
func (n *Node) ReportSnapshot(id uint64, failed bool) {
	// Snapshot outcomes must not be lost, or the follower stays paused.
	go n.enqueueLocal(func() { n.rn.ReportSnapshot(id, failed) })
}

// Forward implements transport.Handler: a follower forwards a command.
func (n *Node) Forward(ctx context.Context, cmd []byte) (uint64, uint64, []byte, error) {
	res, err := n.proposeLocal(ctx, cmd)
	var nl *NotLeaderError
	switch {
	case errors.As(err, &nl):
		return 0, 0, nil, status.Errorf(codes.FailedPrecondition, "not leader (leader is %d)", nl.Leader)
	case errors.Is(err, ErrNoLeader):
		// Rejected before entering the log (leadership transfer in flight).
		return 0, 0, nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, ErrLeadershipChanged), errors.Is(err, ErrStopped):
		return 0, 0, nil, status.Error(codes.Aborted, err.Error())
	case errors.Is(err, ErrTimeout):
		return 0, 0, nil, status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return 0, 0, nil, status.Error(codes.Canceled, err.Error())
	case err != nil:
		// Unknown failure after the proposal may have entered the log.
		return 0, 0, nil, status.Error(codes.Aborted, err.Error())
	}
	if res.Err != nil {
		return 0, 0, nil, status.Error(codes.InvalidArgument, res.Err.Error())
	}
	raw, err := proto.Marshal(&aegisv1.ApplyResult{Existed: res.Existed})
	if err != nil {
		return 0, 0, nil, err
	}
	return res.Index, res.Term, raw, nil
}

// ---------------------------------------------------------------- status

// PeerProgress is the leader's replication view of a follower.
type PeerProgress struct {
	ID           uint64 `json:"id"`
	Match        uint64 `json:"match"`
	Next         uint64 `json:"next"`
	State        string `json:"state"`
	RecentActive bool   `json:"recent_active"`
}

// LogEntry summarises a log entry for visualisation.
type LogEntry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Kind  string `json:"kind"`
	Key   string `json:"key,omitempty"`
}

// Status is a point-in-time snapshot of a replica.
type Status struct {
	ID            uint64         `json:"id"`
	Role          string         `json:"role"`
	Term          uint64         `json:"term"`
	Lead          uint64         `json:"leader_id"`
	Commit        uint64         `json:"commit_index"`
	Applied       uint64         `json:"applied_index"`
	FirstIndex    uint64         `json:"first_index"`
	LastIndex     uint64         `json:"last_index"`
	SnapshotIndex uint64         `json:"snapshot_index"`
	Keys          int            `json:"keys"`
	DataBytes     int64          `json:"data_bytes"`
	WALBytes      int64          `json:"wal_bytes"`
	Progress      []PeerProgress `json:"progress,omitempty"`
	LogWindow     []LogEntry     `json:"log_window"` // entries around Commit
	UpdatedAt     time.Time      `json:"updated_at"`
}

// Status returns the most recently published status.
func (n *Node) Status() Status {
	if s := n.status.Load(); s != nil {
		return *s
	}
	return Status{ID: n.cfg.ID, Role: "unknown"}
}

// Log entries around the commit index exported in Status.
const (
	statusLogBehind = 16
	statusLogAhead  = 32
)

func (n *Node) publishStatus(force bool) {
	now := time.Now()
	if !force && now.Sub(n.lastPublish) < 100*time.Millisecond {
		return
	}
	n.lastPublish = now
	st := n.rn.Status()
	snap, _ := n.store.Snapshot()
	stats := n.fsm.Stats()
	s := &Status{
		ID: n.cfg.ID, Role: st.SoftState.State.String(), Term: st.HardState.Term, Lead: st.SoftState.Lead,
		Commit: st.HardState.Commit, Applied: n.fsm.Applied(), FirstIndex: st.FirstIndex, LastIndex: st.LastIndex,
		SnapshotIndex: snap.Meta.Index, Keys: stats.Keys, DataBytes: stats.TotalBytes, WALBytes: n.store.Size(),
		UpdatedAt: now,
	}
	if n.failure.Load() != nil {
		s.Role = "failed"
	}
	for id, pr := range st.Progress {
		if id == n.cfg.ID {
			continue
		}
		s.Progress = append(s.Progress, PeerProgress{ID: id, Match: pr.Match, Next: pr.Next, State: pr.State.String(), RecentActive: pr.RecentActive})
	}
	sort.Slice(s.Progress, func(i, j int) bool { return s.Progress[i].ID < s.Progress[j].ID })
	// Export the entries around this node's commit point: that is where the
	// dashboard aligns every node's log, so lagging followers and the
	// leader's uncommitted tail stay visible side by side.
	lo := s.Commit - min(s.Commit, statusLogBehind)
	for _, e := range n.store.RangeEntries(lo, s.Commit+statusLogAhead) {
		le := LogEntry{Index: e.Index, Term: e.Term, Kind: "noop"}
		if e.Type == raft.EntryNormal && len(e.Data) > 0 {
			var cmd aegisv1.Command
			if proto.Unmarshal(e.Data, &cmd) == nil {
				switch cmd.GetOp() {
				case aegisv1.Command_OP_PUT:
					le.Kind = "put"
				case aegisv1.Command_OP_DELETE:
					le.Kind = "delete"
				}
				k := string(cmd.GetKey())
				if len(k) > 32 {
					k = k[:32]
				}
				le.Key = k
			}
		}
		s.LogWindow = append(s.LogWindow, le)
	}
	n.status.Store(s)
}

// raftLogger adapts slog to the raft.Logger interface.
type raftLogger struct{ l *slog.Logger }

func (r raftLogger) Debugf(f string, a ...any) { r.l.Debug(fmt.Sprintf(f, a...)) }
func (r raftLogger) Infof(f string, a ...any)  { r.l.Info(fmt.Sprintf(f, a...)) }
func (r raftLogger) Warnf(f string, a ...any)  { r.l.Warn(fmt.Sprintf(f, a...)) }
func (r raftLogger) Panicf(f string, a ...any) {
	msg := fmt.Sprintf(f, a...)
	r.l.Error(msg)
	panic(msg)
}
