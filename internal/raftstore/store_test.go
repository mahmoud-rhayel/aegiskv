package raftstore

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/mahmoud-rhayel/aegiskv/internal/raft"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
	"github.com/mahmoud-rhayel/aegiskv/internal/wal"
)

func ents(term, from, to uint64) []raft.Entry {
	var out []raft.Entry
	for i := from; i <= to; i++ {
		out = append(out, raft.Entry{Term: term, Index: i, Data: []byte(fmt.Sprintf("t%d-i%d", term, i))})
	}
	return out
}

func openStore(t *testing.T, dir string, sealer *seal.Sealer) *Store {
	t.Helper()
	s, err := Open(Options{Dir: dir, Voters: []uint64{1, 2, 3}, Sealer: sealer, SegmentSize: 1024})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return s
}

func TestPersistAndReplay(t *testing.T) {
	for _, enc := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%v", enc), func(t *testing.T) {
			var sealer *seal.Sealer
			if enc {
				kr, _ := seal.GenerateKeyring()
				sealer, _ = kr.Sealer(seal.PurposeWAL)
			}
			dir := t.TempDir()
			s := openStore(t, dir, sealer)
			if err := s.Save(raft.HardState{Term: 1, Vote: 2, Commit: 3}, ents(1, 1, 10), raft.Snapshot{}, true); err != nil {
				t.Fatal(err)
			}
			// A new leader overwrites a conflicting suffix starting at 6.
			if err := s.Save(raft.HardState{Term: 2, Vote: 3, Commit: 5}, ents(2, 6, 8), raft.Snapshot{}, true); err != nil {
				t.Fatal(err)
			}
			_ = s.Close()

			s = openStore(t, dir, sealer)
			defer s.Close()
			last, _ := s.LastIndex()
			if last != 8 {
				t.Fatalf("last index %d, want 8 (conflicting suffix not truncated)", last)
			}
			if term, _ := s.Term(7); term != 2 {
				t.Fatalf("term(7)=%d want 2", term)
			}
			if term, _ := s.Term(5); term != 1 {
				t.Fatalf("term(5)=%d want 1", term)
			}
			hs, voters, _ := s.InitialState()
			if hs != (raft.HardState{Term: 2, Vote: 3, Commit: 5}) || len(voters) != 3 {
				t.Fatalf("hard state %+v voters %v", hs, voters)
			}
		})
	}
}

func TestSnapshotCompactionRemovesSegments(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, nil)
	for i := uint64(0); i < 20; i++ {
		from := i*10 + 1
		if err := s.Save(raft.HardState{Term: 1, Commit: from + 9}, ents(1, from, from+9), raft.Snapshot{}, true); err != nil {
			t.Fatal(err)
		}
	}
	before, _ := wal.ListSegments(dir)
	if _, err := s.CreateSnapshot(150); err != nil {
		t.Fatal(err)
	}
	removed, err := s.Compact(140)
	if err != nil {
		t.Fatal(err)
	}
	after, _ := wal.ListSegments(dir)
	if removed == 0 || len(after) >= len(before) {
		t.Fatalf("no segments removed: before=%d after=%d", len(before), len(after))
	}
	_ = s.Close()

	s = openStore(t, dir, nil)
	defer s.Close()
	snap, _ := s.Snapshot()
	if snap.Meta.Index != 150 || snap.Meta.Term != 1 {
		t.Fatalf("snapshot meta %+v", snap.Meta)
	}
	first, _ := s.FirstIndex()
	last, _ := s.LastIndex()
	if first != 151 || last != 200 {
		t.Fatalf("after replay first=%d last=%d, want 151..200", first, last)
	}
	hs, _, _ := s.InitialState()
	if hs.Commit != 200 {
		t.Fatalf("commit %d", hs.Commit)
	}
	es, err := s.Entries(151, 201, 1<<30)
	if err != nil || len(es) != 50 {
		t.Fatalf("entries: %d %v", len(es), err)
	}
}

func TestInstallSnapshotFromLeader(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, nil)
	_ = s.Save(raft.HardState{Term: 1, Commit: 5}, ents(1, 1, 5), raft.Snapshot{}, true)
	snap := raft.Snapshot{Meta: raft.SnapshotMeta{Index: 100, Term: 4, Voters: []uint64{1, 2, 3}}}
	if err := s.Save(raft.HardState{Term: 4, Commit: 100}, nil, snap, true); err != nil {
		t.Fatal(err)
	}
	_ = s.Save(raft.HardState{Term: 4, Commit: 102}, ents(4, 101, 102), raft.Snapshot{}, true)
	_ = s.Close()
	s = openStore(t, dir, nil)
	defer s.Close()
	first, _ := s.FirstIndex()
	last, _ := s.LastIndex()
	if first != 101 || last != 102 {
		t.Fatalf("first=%d last=%d", first, last)
	}
	if term, _ := s.Term(100); term != 4 {
		t.Fatalf("snapshot term %d", term)
	}
}

// TestInstallSnapshotDiscardsDivergentTail covers a follower holding a stale,
// divergent tail when it receives a snapshot: the tail must not reappear
// after a restart even though it precedes the snapshot record in the WAL.
func TestInstallSnapshotDiscardsDivergentTail(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, nil)
	_ = s.Save(raft.HardState{Term: 1, Commit: 3}, ents(1, 1, 120), raft.Snapshot{}, true)
	snap := raft.Snapshot{Meta: raft.SnapshotMeta{Index: 100, Term: 3, Voters: []uint64{1, 2, 3}}}
	if err := s.Save(raft.HardState{Term: 3, Commit: 100}, nil, snap, true); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	s = openStore(t, dir, nil)
	defer s.Close()
	last, _ := s.LastIndex()
	if last != 100 {
		t.Fatalf("divergent tail survived restart: last index %d, want 100", last)
	}
}

func TestEncryptedWALHasNoPlaintext(t *testing.T) {
	kr, _ := seal.GenerateKeyring()
	sealer, _ := kr.Sealer(seal.PurposeWAL)
	dir := t.TempDir()
	s := openStore(t, dir, sealer)
	_ = s.Save(raft.HardState{Term: 1, Commit: 1}, []raft.Entry{{Term: 1, Index: 1, Data: []byte("TOP-SECRET-PAYLOAD")}}, raft.Snapshot{}, true)
	_ = s.Close()
	segs, _ := wal.ListSegments(dir)
	for _, seq := range segs {
		raw, _ := os.ReadFile(filepath.Join(dir, wal.SegmentName(seq)))
		if bytes.Contains(raw, []byte("TOP-SECRET")) {
			t.Fatal("plaintext entry data found in encrypted WAL")
		}
	}
}
