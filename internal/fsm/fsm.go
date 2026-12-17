// Package fsm is AegisKV's replicated state machine. It decodes committed
// Raft entries into commands, applies them to the Bitcask engine, produces
// point-in-time snapshot files for log compaction and restores the engine
// from snapshots received from the leader.
package fsm

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
	"github.com/mahmoud-rhayel/aegiskv/internal/bitcask"
	"github.com/mahmoud-rhayel/aegiskv/internal/fsutil"
	"github.com/mahmoud-rhayel/aegiskv/internal/raft"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

const (
	kvDirName      = "kv"
	restoreDirName = "kv.restore"
	oldDirName     = "kv.old"
	snapDirName    = "snap"
	restoreMarker  = "RESTORE_COMPLETE"
)

// ErrInvalidCommand is the deterministic result for a malformed command.
var ErrInvalidCommand = errors.New("fsm: invalid command")

// Options configures the state machine.
type Options struct {
	// Dir is the node data directory; the FSM owns Dir/kv and Dir/snap.
	Dir         string
	Keyring     *seal.Keyring
	MaxFileSize int64
	Logger      *slog.Logger
	Now         func() time.Time
}

// Result is the outcome of applying one log entry.
type Result struct {
	Index   uint64
	Term    uint64
	Existed bool
	Err     error
}

// FSM is the state machine. Apply, BeginSnapshot and Restore must not run
// concurrently with each other (the node serialises them); reads are safe
// concurrently. Applied and Stats never wait for a restore, so the Raft loop
// can keep answering peers while a large snapshot is being installed.
type FSM struct {
	opts       Options
	kvDir      string
	snapDir    string
	dataSealer *seal.Sealer
	snapSealer *seal.Sealer
	log        *slog.Logger

	mu    sync.RWMutex // guards store (swapped by Restore)
	store *bitcask.Store

	applied atomic.Uint64                 // last applied index, readable without mu
	stats   atomic.Pointer[bitcask.Stats] // last stats, served while a restore holds mu
}

// Open opens the state machine, finishing an interrupted restore and
// quarantining a corrupt engine (the node then rebuilds from the latest
// snapshot plus the Raft log).
func Open(opts Options) (*FSM, error) {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	f := &FSM{
		opts:    opts,
		kvDir:   filepath.Join(opts.Dir, kvDirName),
		snapDir: filepath.Join(opts.Dir, snapDirName),
		log:     opts.Logger,
	}
	if opts.Keyring != nil {
		var err error
		if f.dataSealer, err = opts.Keyring.Sealer(seal.PurposeData); err != nil {
			return nil, err
		}
		if f.snapSealer, err = opts.Keyring.Sealer(seal.PurposeSnapshot); err != nil {
			return nil, err
		}
	}
	if err := fsutil.MkdirAll(f.snapDir); err != nil {
		return nil, err
	}
	if err := f.recoverRestore(); err != nil {
		return nil, err
	}
	store, err := f.openStore()
	if errors.Is(err, bitcask.ErrCorrupt) {
		quarantine := fmt.Sprintf("%s.corrupt-%d", f.kvDir, time.Now().Unix())
		f.log.Error("fsm: state machine storage is corrupt; quarantining and rebuilding from snapshot + log",
			"error", err, "quarantine", quarantine)
		if rerr := os.Rename(f.kvDir, quarantine); rerr != nil {
			return nil, fmt.Errorf("fsm: quarantine corrupt store: %w", rerr)
		}
		store, err = f.openStore()
	}
	if err != nil {
		return nil, err
	}
	f.store = store
	f.applied.Store(store.AppliedSeq())
	f.Stats() // prime the cache served while a restore holds the lock
	return f, nil
}

func (f *FSM) bitcaskOptions(dir string) bitcask.Options {
	return bitcask.Options{
		Dir: dir, MaxFileSize: f.opts.MaxFileSize, Sealer: f.dataSealer,
		Logger: f.log, Now: f.opts.Now,
	}
}

func (f *FSM) openStore() (*bitcask.Store, error) {
	return bitcask.Open(f.bitcaskOptions(f.kvDir))
}

// recoverRestore completes or discards a restore interrupted by a crash. The
// RESTORE_COMPLETE marker inside kv.restore is the commit point.
func (f *FSM) recoverRestore() error {
	restore := filepath.Join(f.opts.Dir, restoreDirName)
	old := filepath.Join(f.opts.Dir, oldDirName)
	if _, err := os.Stat(restore); err == nil {
		if _, err := os.Stat(filepath.Join(restore, restoreMarker)); err == nil {
			f.log.Warn("fsm: completing interrupted snapshot restore")
			if err := f.swapIn(); err != nil {
				return err
			}
		} else {
			f.log.Warn("fsm: discarding incomplete snapshot restore")
			if err := os.RemoveAll(restore); err != nil {
				return err
			}
		}
	}
	if err := os.RemoveAll(old); err != nil {
		return err
	}
	return nil
}

func (f *FSM) swapIn() error {
	restore := filepath.Join(f.opts.Dir, restoreDirName)
	old := filepath.Join(f.opts.Dir, oldDirName)
	if err := os.RemoveAll(old); err != nil {
		return err
	}
	if _, err := os.Stat(f.kvDir); err == nil {
		if err := os.Rename(f.kvDir, old); err != nil {
			return err
		}
	}
	if err := os.Rename(restore, f.kvDir); err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(f.kvDir, restoreMarker)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := fsutil.SyncDir(f.opts.Dir); err != nil {
		return err
	}
	return os.RemoveAll(old)
}

// Applied returns the last applied Raft index. It never blocks.
func (f *FSM) Applied() uint64 { return f.applied.Load() }

// EncodePut builds a PUT command.
func EncodePut(key, value []byte, expireAt int64) ([]byte, error) {
	return proto.Marshal(&aegisv1.Command{Op: aegisv1.Command_OP_PUT, Key: key, Value: value, ExpiresAtUnixMs: expireAt})
}

// EncodeDelete builds a DELETE command.
func EncodeDelete(key []byte) ([]byte, error) {
	return proto.Marshal(&aegisv1.Command{Op: aegisv1.Command_OP_DELETE, Key: key})
}

// decode parses and validates a command. Validation is deterministic so that
// every replica reaches the same verdict.
func decode(data []byte) (*aegisv1.Command, error) {
	var cmd aegisv1.Command
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return nil, ErrInvalidCommand
	}
	if len(cmd.Key) == 0 || len(cmd.Key) > bitcask.MaxKeySize || len(cmd.Value) > bitcask.MaxValueSize {
		return nil, ErrInvalidCommand
	}
	switch cmd.Op {
	case aegisv1.Command_OP_PUT, aegisv1.Command_OP_DELETE:
		return &cmd, nil
	default:
		return nil, ErrInvalidCommand
	}
}

// Apply applies committed entries in order. A returned error is fatal: the
// replica can no longer guarantee it matches its peers and must stop.
func (f *FSM) Apply(entries []raft.Entry) ([]Result, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	f.mu.RLock()
	store := f.store
	f.mu.RUnlock()

	results := make([]Result, len(entries))
	ops := make([]bitcask.Op, 0, len(entries))
	opIdx := make([]int, 0, len(entries))
	for i, e := range entries {
		results[i] = Result{Index: e.Index, Term: e.Term}
		if e.Type != raft.EntryNormal || len(e.Data) == 0 {
			continue
		}
		cmd, err := decode(e.Data)
		if err != nil {
			results[i].Err = err
			continue
		}
		op := bitcask.Op{Key: cmd.Key, Seq: e.Index}
		if cmd.Op == aegisv1.Command_OP_PUT {
			op.Type, op.Value, op.ExpireAt = bitcask.OpPut, cmd.Value, cmd.ExpiresAtUnixMs
		} else {
			op.Type = bitcask.OpDelete
		}
		ops = append(ops, op)
		opIdx = append(opIdx, i)
	}
	if len(ops) > 0 {
		existed, err := store.Apply(ops)
		if err != nil {
			return nil, fmt.Errorf("fsm: apply: %w", err)
		}
		for j, i := range opIdx {
			results[i].Existed = existed[j]
		}
	}
	last := entries[len(entries)-1].Index
	if store.AppliedSeq() < last {
		if err := store.MarkApplied(last); err != nil {
			return nil, fmt.Errorf("fsm: mark applied: %w", err)
		}
	}
	f.applied.Store(store.AppliedSeq())
	return results, nil
}

// Get reads a key from the local replica.
func (f *FSM) Get(key []byte) (value []byte, expireAt int64, found bool, err error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.store.Get(key)
}

// Scan lists keys from the local replica.
func (f *FSM) Scan(prefix, startAfter []byte, limit int, keysOnly bool) ([]bitcask.KV, bool, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.store.Scan(prefix, startAfter, limit, keysOnly)
}

// Stats returns engine statistics. While a restore is swapping engines it
// returns the last value instead of waiting.
func (f *FSM) Stats() bitcask.Stats {
	if !f.mu.TryRLock() {
		if st := f.stats.Load(); st != nil {
			return *st
		}
		f.mu.RLock() // only before the cache is primed in Open
	}
	st := f.store.Stats()
	f.mu.RUnlock()
	f.stats.Store(&st)
	return st
}

// MaybeMerge compacts the engine if enough space is reclaimable.
func (f *FSM) MaybeMerge() (bool, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if !f.store.NeedsMerge() {
		return false, nil
	}
	_, err := f.store.Merge()
	return err == nil, err
}

// SnapshotJob writes a snapshot file in the background.
type SnapshotJob struct {
	Index, Term uint64
	run         func() (string, error)
}

// Run writes the snapshot and returns the file path.
func (j *SnapshotJob) Run() (string, error) { return j.run() }

// ErrSnapshotBusy means a storage merge is running; try again later.
var ErrSnapshotBusy = errors.New("fsm: storage merge in progress; snapshot deferred")

// BeginSnapshot captures a point-in-time view at the current applied index
// (which the caller asserts is index, with term). Capturing is O(1) and never
// waits for a merge (ErrSnapshotBusy instead); the returned job performs the
// I/O and may run on another goroutine.
func (f *FSM) BeginSnapshot(index, term uint64) (*SnapshotJob, error) {
	f.mu.RLock()
	store := f.store
	f.mu.RUnlock()
	view, err := store.TryView()
	if errors.Is(err, bitcask.ErrBusy) {
		return nil, ErrSnapshotBusy
	}
	if err != nil {
		return nil, err
	}
	if view.Seq() != index {
		view.Close()
		return nil, fmt.Errorf("fsm: snapshot requested at %d but state machine is at %d", index, view.Seq())
	}
	now := f.opts.Now().UnixMilli()
	return &SnapshotJob{Index: index, Term: term, run: func() (string, error) {
		defer view.Close()
		// Make the engine durable through index before the caller compacts
		// the log behind the snapshot. The open view keeps the store from
		// being closed or swapped meanwhile.
		if err := store.Sync(); err != nil {
			return "", err
		}
		w, err := newSnapshotWriter(f.snapDir, index, term, f.snapSealer)
		if err != nil {
			return "", err
		}
		if err := view.ForEach(now, w.put); err != nil {
			w.abort()
			return "", err
		}
		return w.commit()
	}}, nil
}

// SnapshotPath returns where the snapshot (index, term) lives.
func (f *FSM) SnapshotPath(index, term uint64) string {
	return filepath.Join(f.snapDir, SnapshotName(index, term))
}

// Snapshots lists snapshot files, oldest first.
func (f *FSM) Snapshots() ([]SnapshotRef, error) { return listSnapshots(f.snapDir) }

// PruneSnapshots keeps only the newest keep snapshot files.
func (f *FSM) PruneSnapshots(keep int) error {
	refs, err := listSnapshots(f.snapDir)
	if err != nil {
		return err
	}
	for i := 0; i < len(refs)-keep; i++ {
		if err := os.Remove(refs[i].Path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// ReceiveSnapshot stores a snapshot streamed from the leader. The stream is
// written to a temporary file, its SHA-256 compared with the sender's digest
// and its structure fully validated before it is atomically published.
func (f *FSM) ReceiveSnapshot(index, term uint64, r io.Reader, wantSHA256 func() []byte) (string, error) {
	tmp, err := os.CreateTemp(f.snapDir, ".tmp-recv-*")
	if err != nil {
		return "", err
	}
	cleanup := func() { _ = tmp.Close(); _ = os.Remove(tmp.Name()) }
	hr := newHashingReader(r)
	if _, err := io.Copy(tmp, hr); err != nil {
		cleanup()
		return "", fmt.Errorf("fsm: receive snapshot: %w", err)
	}
	if want := wantSHA256(); len(want) != sha256.Size || !bytes.Equal(want, hr.h.Sum(nil)) {
		cleanup()
		return "", fmt.Errorf("%w: sha256 mismatch", ErrBadSnapshot)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return "", err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return "", err
	}
	info, err := readSnapshot(tmp, f.snapSealer, nil)
	if err != nil {
		cleanup()
		return "", err
	}
	if info.Index != index || info.Term != term {
		cleanup()
		return "", fmt.Errorf("%w: header says (%d,%d), message says (%d,%d)", ErrBadSnapshot, info.Index, info.Term, index, term)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmp.Name())
		return "", err
	}
	final := f.SnapshotPath(index, term)
	if err := os.Rename(tmp.Name(), final); err != nil {
		_ = os.Remove(tmp.Name())
		return "", err
	}
	return final, fsutil.SyncDir(f.snapDir)
}

// Restore replaces the state machine with the snapshot at path. The new
// engine is built beside the live one, which keeps serving reads meanwhile;
// only the final close-rename-reopen holds the lock. Must not run
// concurrently with Apply or BeginSnapshot.
func (f *FSM) Restore(path string, index, term uint64) error {
	info, err := ValidateSnapshotFile(path, f.snapSealer)
	if err != nil {
		return err
	}
	if info.Index != index || info.Term != term {
		return fmt.Errorf("%w: expected (%d,%d), file has (%d,%d)", ErrBadSnapshot, index, term, info.Index, info.Term)
	}
	restore := filepath.Join(f.opts.Dir, restoreDirName)
	if err := os.RemoveAll(restore); err != nil {
		return err
	}
	src, err := os.Open(filepath.Clean(path))
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()
	err = bitcask.Restore(f.bitcaskOptions(restore), index, func(put func(k, v []byte, exp int64) error) error {
		_, rerr := readSnapshot(src, f.snapSealer, put)
		return rerr
	})
	if err != nil {
		_ = os.RemoveAll(restore)
		return fmt.Errorf("fsm: restore: %w", err)
	}
	// The marker is the commit point: after a crash from here on,
	// recoverRestore finishes the swap.
	if err := fsutil.WriteFileAtomic(filepath.Join(restore, restoreMarker), []byte("ok"), 0o600); err != nil {
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.store.Close(); err != nil {
		return err
	}
	if err := f.swapIn(); err != nil {
		return err
	}
	s, err := f.openStore()
	if err != nil {
		return err
	}
	f.store = s
	f.applied.Store(s.AppliedSeq())
	f.log.Info("fsm: restored from snapshot", "index", index, "term", term, "keys", info.Records)
	return nil
}

// Close closes the engine.
func (f *FSM) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.store.Close()
}
