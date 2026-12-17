package fsm

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mahmoud-rhayel/aegiskv/internal/raft"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

func newFSM(t *testing.T, dir string, kr *seal.Keyring) *FSM {
	t.Helper()
	f, err := Open(Options{Dir: dir, Keyring: kr})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return f
}

func putEntry(t *testing.T, idx uint64, k, v string) raft.Entry {
	t.Helper()
	d, err := EncodePut([]byte(k), []byte(v), 0)
	if err != nil {
		t.Fatal(err)
	}
	return raft.Entry{Term: 1, Index: idx, Data: d}
}

func delEntry(t *testing.T, idx uint64, k string) raft.Entry {
	t.Helper()
	d, _ := EncodeDelete([]byte(k))
	return raft.Entry{Term: 1, Index: idx, Data: d}
}

func TestApplySemantics(t *testing.T) {
	f := newFSM(t, t.TempDir(), nil)
	defer f.Close()
	res, err := f.Apply([]raft.Entry{
		{Term: 1, Index: 1, Type: raft.EntryNoop},
		putEntry(t, 2, "a", "1"),
		putEntry(t, 3, "b", "2"),
		delEntry(t, 4, "a"),
		delEntry(t, 5, "zzz"),
		{Term: 1, Index: 6, Data: []byte{0xFF, 0xFF, 0xFF}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res[3].Existed || res[4].Existed {
		t.Fatalf("delete results: %+v %+v", res[3], res[4])
	}
	if !errors.Is(res[5].Err, ErrInvalidCommand) {
		t.Fatalf("garbage command not rejected: %+v", res[5])
	}
	if f.Applied() != 6 {
		t.Fatalf("applied %d, want 6", f.Applied())
	}
	if _, _, ok, _ := f.Get([]byte("a")); ok {
		t.Fatal("deleted key present")
	}
	if v, _, ok, _ := f.Get([]byte("b")); !ok || string(v) != "2" {
		t.Fatal("b missing")
	}
	// Trailing no-ops still advance the durable applied index.
	if _, err := f.Apply([]raft.Entry{{Term: 2, Index: 7, Type: raft.EntryNoop}}); err != nil {
		t.Fatal(err)
	}
	if f.Applied() != 7 {
		t.Fatalf("applied %d after noop, want 7", f.Applied())
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	for _, enc := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%v", enc), func(t *testing.T) {
			var kr *seal.Keyring
			if enc {
				kr, _ = seal.GenerateKeyring()
			}
			src := newFSM(t, t.TempDir(), kr)
			var ents []raft.Entry
			for i := 1; i <= 500; i++ {
				ents = append(ents, putEntry(t, uint64(i), fmt.Sprintf("key-%04d", i), fmt.Sprintf("value-%d", i)))
			}
			if _, err := src.Apply(ents); err != nil {
				t.Fatal(err)
			}
			job, err := src.BeginSnapshot(500, 1)
			if err != nil {
				t.Fatal(err)
			}
			// Writes after the view must not leak into the snapshot.
			_, _ = src.Apply([]raft.Entry{putEntry(t, 501, "key-0001", "changed")})
			path, err := job.Run()
			if err != nil {
				t.Fatal(err)
			}
			if enc {
				raw, _ := os.ReadFile(path)
				if bytes.Contains(raw, []byte("value-")) {
					t.Fatal("plaintext in encrypted snapshot")
				}
			}

			// Ship the file to another replica the way the transport does.
			dst := newFSM(t, t.TempDir(), kr)
			defer dst.Close()
			raw, _ := os.ReadFile(path)
			sum := sha256.Sum256(raw)
			recv, err := dst.ReceiveSnapshot(500, 1, bytes.NewReader(raw), func() []byte { return sum[:] })
			if err != nil {
				t.Fatal(err)
			}
			if err := dst.Restore(recv, 500, 1); err != nil {
				t.Fatal(err)
			}
			if dst.Applied() != 500 || dst.Stats().Keys != 500 {
				t.Fatalf("restored applied=%d keys=%d", dst.Applied(), dst.Stats().Keys)
			}
			if v, _, ok, _ := dst.Get([]byte("key-0001")); !ok || string(v) != "value-1" {
				t.Fatalf("snapshot not point-in-time: %q", v)
			}
			_ = src.Close()
		})
	}
}

func TestSnapshotTamperingRejected(t *testing.T) {
	kr, _ := seal.GenerateKeyring()
	src := newFSM(t, t.TempDir(), kr)
	defer src.Close()
	_, _ = src.Apply([]raft.Entry{putEntry(t, 1, "k", "v"), putEntry(t, 2, "k2", "v2")})
	job, _ := src.BeginSnapshot(2, 1)
	path, err := job.Run()
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)

	dst := newFSM(t, t.TempDir(), kr)
	defer dst.Close()
	// Wrong digest.
	if _, err := dst.ReceiveSnapshot(2, 1, bytes.NewReader(raw), func() []byte { return make([]byte, 32) }); !errors.Is(err, ErrBadSnapshot) {
		t.Fatalf("bad digest accepted: %v", err)
	}
	// Truncation (with a matching digest, e.g. from a malicious sender).
	trunc := raw[:len(raw)-20]
	sum := sha256.Sum256(trunc)
	if _, err := dst.ReceiveSnapshot(2, 1, bytes.NewReader(trunc), func() []byte { return sum[:] }); !errors.Is(err, ErrBadSnapshot) {
		t.Fatalf("truncated snapshot accepted: %v", err)
	}
	// Bit flip inside a record.
	flip := append([]byte(nil), raw...)
	flip[snapHeaderSize+20] ^= 1
	sum = sha256.Sum256(flip)
	if _, err := dst.ReceiveSnapshot(2, 1, bytes.NewReader(flip), func() []byte { return sum[:] }); !errors.Is(err, ErrBadSnapshot) {
		t.Fatalf("corrupted snapshot accepted: %v", err)
	}
	// Mismatched position.
	sum = sha256.Sum256(raw)
	if _, err := dst.ReceiveSnapshot(9, 9, bytes.NewReader(raw), func() []byte { return sum[:] }); !errors.Is(err, ErrBadSnapshot) {
		t.Fatalf("snapshot with wrong index accepted: %v", err)
	}
}

func TestInterruptedRestoreRecovery(t *testing.T) {
	dir := t.TempDir()
	f := newFSM(t, dir, nil)
	_, _ = f.Apply([]raft.Entry{putEntry(t, 1, "orig", "1")})
	_ = f.Close()

	// Incomplete restore (no marker): discarded, original data kept.
	_ = os.MkdirAll(filepath.Join(dir, restoreDirName), 0o700)
	f = newFSM(t, dir, nil)
	if _, _, ok, _ := f.Get([]byte("orig")); !ok {
		t.Fatal("original data lost after discarding incomplete restore")
	}
	if _, err := os.Stat(filepath.Join(dir, restoreDirName)); !os.IsNotExist(err) {
		t.Fatal("incomplete restore dir not removed")
	}
	job, _ := f.BeginSnapshot(1, 1)
	path, _ := job.Run()
	_, _ = f.Apply([]raft.Entry{putEntry(t, 2, "later", "x")})
	_ = f.Close()

	// Complete restore image with marker, crash before swap: rolled forward.
	other := newFSM(t, t.TempDir(), nil)
	_ = other.Restore(path, 1, 1)
	_ = other.Close()
	restored := filepath.Join(dir, restoreDirName)
	_ = os.Rename(filepath.Join(other.opts.Dir, kvDirName), restored)
	_ = os.WriteFile(filepath.Join(restored, restoreMarker), []byte("ok"), 0o600)
	f = newFSM(t, dir, nil)
	defer f.Close()
	if _, _, ok, _ := f.Get([]byte("later")); ok {
		t.Fatal("restore was not rolled forward")
	}
	if _, _, ok, _ := f.Get([]byte("orig")); !ok || f.Applied() != 1 {
		t.Fatalf("restored state wrong: applied=%d", f.Applied())
	}
}

func TestCorruptStoreIsQuarantined(t *testing.T) {
	dir := t.TempDir()
	f := newFSM(t, dir, nil)
	var ents []raft.Entry
	for i := 1; i <= 20; i++ {
		ents = append(ents, putEntry(t, uint64(i), fmt.Sprintf("k%d", i), "v"))
	}
	_, _ = f.Apply(ents)
	_ = f.Close()
	files, _ := filepath.Glob(filepath.Join(dir, kvDirName, "*.data"))
	raw, _ := os.ReadFile(files[0])
	raw[30] ^= 0xFF
	_ = os.WriteFile(files[0], raw, 0o600)

	f = newFSM(t, dir, nil)
	defer f.Close()
	if f.Applied() != 0 {
		t.Fatalf("quarantined store should restart empty, applied=%d", f.Applied())
	}
	q, _ := filepath.Glob(filepath.Join(dir, "kv.corrupt-*"))
	if len(q) != 1 {
		t.Fatal("corrupt store was not preserved for forensics")
	}
}

func TestPruneSnapshots(t *testing.T) {
	f := newFSM(t, t.TempDir(), nil)
	defer f.Close()
	for i := uint64(1); i <= 4; i++ {
		_, _ = f.Apply([]raft.Entry{putEntry(t, i, "k", "v")})
		job, err := f.BeginSnapshot(i, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := job.Run(); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.PruneSnapshots(2); err != nil {
		t.Fatal(err)
	}
	refs, _ := f.Snapshots()
	if len(refs) != 2 || refs[0].Index != 3 || refs[1].Index != 4 {
		t.Fatalf("snapshots after prune: %+v", refs)
	}
}

// Installing a large snapshot must not stall the Raft loop: Applied and Stats
// answer at once, and reads keep serving the old state until the swap.
func TestRestoreDoesNotBlockLoopCalls(t *testing.T) {
	kr, _ := seal.GenerateKeyring()
	src := newFSM(t, t.TempDir(), kr)
	defer src.Close()
	const n = 60000
	ents := make([]raft.Entry, 0, n)
	for i := 1; i <= n; i++ {
		ents = append(ents, putEntry(t, uint64(i), fmt.Sprintf("key-%06d", i), fmt.Sprintf("value-%0200d", i)))
	}
	if _, err := src.Apply(ents); err != nil {
		t.Fatal(err)
	}
	job, err := src.BeginSnapshot(n, 1)
	if err != nil {
		t.Fatal(err)
	}
	path, err := job.Run()
	if err != nil {
		t.Fatal(err)
	}

	dst := newFSM(t, t.TempDir(), kr)
	defer dst.Close()
	if _, err := dst.Apply([]raft.Entry{putEntry(t, 1, "old", "state")}); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)
	sum := sha256.Sum256(raw)
	recv, err := dst.ReceiveSnapshot(n, 1, bytes.NewReader(raw), func() []byte { return sum[:] })
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- dst.Restore(recv, n, 1) }()
	var calls int
	var worst time.Duration
	for restoring := true; restoring; {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			restoring = false
		default:
			start := time.Now()
			applied := dst.Applied()
			_ = dst.Stats()
			if d := time.Since(start); d > worst {
				worst = d
			}
			if applied != 1 && applied != n {
				t.Fatalf("applied = %d mid-restore", applied)
			}
			calls++
			time.Sleep(200 * time.Microsecond)
		}
	}
	t.Logf("%d probes during the restore, slowest %v", calls, worst)
	if worst > 50*time.Millisecond {
		t.Fatalf("Applied/Stats blocked for %v during restore", worst)
	}
	if dst.Applied() != n || dst.Stats().Keys != n {
		t.Fatalf("after restore applied=%d keys=%d", dst.Applied(), dst.Stats().Keys)
	}
	if _, _, ok, _ := dst.Get([]byte("old")); ok {
		t.Fatal("pre-snapshot state survived the restore")
	}
}
