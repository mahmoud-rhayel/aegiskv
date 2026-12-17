// Package raftstore makes the Raft log durable. It layers the segmented WAL
// underneath raft.MemoryStorage: every Ready is appended to the WAL (and
// fsynced when Raft requires it) before the in-memory index is updated, and
// on startup the WAL is replayed to rebuild the index.
//
// WAL record types:
//
//	entry     a single log entry (later entries with the same index replace
//	          earlier ones, which is how conflicting suffixes are truncated)
//	hardstate term, vote and commit index
//	snapshot  snapshot metadata (index, term, voters)
//
// Every segment begins with the current snapshot metadata and hard state, so
// after log compaction whole segments can be deleted without losing them.
package raftstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/mahmoud-rhayel/aegiskv/internal/raft"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
	"github.com/mahmoud-rhayel/aegiskv/internal/wal"
)

const (
	recEntry     byte = 1
	recHardState byte = 2
	recSnapshot  byte = 3
)

// ErrCorrupt reports an undecodable record.
var ErrCorrupt = errors.New("raftstore: corrupt record")

// Options configures the store.
type Options struct {
	Dir         string
	Voters      []uint64
	Sealer      *seal.Sealer
	SegmentSize int64
	NoSync      bool
	OnSync      func(time.Duration)
	Logger      *slog.Logger
}

// Store is a durable raft.Storage.
type Store struct {
	*raft.MemoryStorage
	mu     sync.Mutex
	w      *wal.WAL
	segMax map[uint64]uint64 // segment seq -> highest entry index it contains
	log    *slog.Logger
}

// replayState reconstructs the log exactly as the runtime saw it.
type replayState struct {
	snap raft.SnapshotMeta
	hs   raft.HardState
	ents []raft.Entry // contiguous
}

func (rs *replayState) lastIndex() uint64 {
	if len(rs.ents) == 0 {
		return rs.snap.Index
	}
	return rs.ents[len(rs.ents)-1].Index
}

func (rs *replayState) addEntry(e raft.Entry) error {
	if e.Index <= rs.snap.Index {
		return nil // covered by a snapshot
	}
	if len(rs.ents) == 0 {
		// The first surviving entry may follow a gap left by compaction; a
		// later snapshot record (or final validation) accounts for it.
		rs.ents = append(rs.ents, e)
		return nil
	}
	first := rs.ents[0].Index
	switch {
	case e.Index > rs.lastIndex()+1:
		return fmt.Errorf("%w: gap in log: entry %d after %d", ErrCorrupt, e.Index, rs.lastIndex())
	case e.Index < first:
		rs.ents = append(rs.ents[:0], e)
	default:
		// Append, truncating any conflicting suffix being overwritten.
		rs.ents = append(rs.ents[:e.Index-first], e)
	}
	return nil
}

func (rs *replayState) addSnapshot(m raft.SnapshotMeta) {
	if m.Index <= rs.snap.Index {
		return
	}
	switch {
	case len(rs.ents) == 0:
	case rs.ents[0].Index > m.Index:
		// The snapshot's own entry was compacted away: a local snapshot whose
		// successors are still in the log.
	case rs.lastIndex() < m.Index:
		rs.ents = nil
	default:
		i := m.Index - rs.ents[0].Index
		if rs.ents[i].Term == m.Term {
			rs.ents = append([]raft.Entry(nil), rs.ents[i+1:]...) // local compaction
		} else {
			rs.ents = nil // log replaced by a snapshot from the leader
		}
	}
	rs.snap = m
}

// Open replays the WAL in opts.Dir and returns a ready store.
func Open(opts Options) (*Store, error) {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	s := &Store{
		MemoryStorage: raft.NewMemoryStorage(opts.Voters),
		segMax:        map[uint64]uint64{},
		log:           opts.Logger,
	}
	rs := &replayState{}
	w, err := wal.Open(wal.Options{
		Dir:         filepath.Clean(opts.Dir),
		SegmentSize: opts.SegmentSize,
		Sealer:      opts.Sealer,
		NoSync:      opts.NoSync,
		OnSync:      opts.OnSync,
		Logger:      opts.Logger,
		OnRotate:    s.segmentHeader,
	}, func(seq uint64, r wal.Record) error { return s.replay(rs, seq, r) })
	if err != nil {
		return nil, err
	}
	s.w = w
	if err := s.load(rs); err != nil {
		_ = w.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) load(rs *replayState) error {
	if len(rs.ents) > 0 && rs.ents[0].Index != rs.snap.Index+1 {
		return fmt.Errorf("%w: log starts at %d but snapshot covers up to %d", ErrCorrupt, rs.ents[0].Index, rs.snap.Index)
	}
	if rs.snap.Index > 0 {
		if err := s.MemoryStorage.ApplySnapshot(raft.Snapshot{Meta: rs.snap}); err != nil {
			return err
		}
	}
	if err := s.MemoryStorage.Append(rs.ents); err != nil {
		return err
	}
	if rs.hs.Commit > rs.lastIndex() {
		return fmt.Errorf("%w: hard state commit %d beyond last index %d", ErrCorrupt, rs.hs.Commit, rs.lastIndex())
	}
	s.MemoryStorage.SetHardState(rs.hs)
	return nil
}

func (s *Store) replay(rs *replayState, seq uint64, r wal.Record) error {
	switch r.Type {
	case recEntry:
		e, err := decodeEntry(r.Data)
		if err != nil {
			return err
		}
		if e.Index > s.segMax[seq] {
			s.segMax[seq] = e.Index
		}
		return rs.addEntry(e)
	case recHardState:
		hs, err := decodeHardState(r.Data)
		if err != nil {
			return err
		}
		rs.hs = hs
	case recSnapshot:
		meta, err := decodeSnapshot(r.Data)
		if err != nil {
			return err
		}
		rs.addSnapshot(meta)
	default:
		return fmt.Errorf("%w: unknown record type %d", ErrCorrupt, r.Type)
	}
	return nil
}

// segmentHeader is written at the start of every new segment.
func (s *Store) segmentHeader() []wal.Record {
	var recs []wal.Record
	if snap, _ := s.MemoryStorage.Snapshot(); !snap.IsEmpty() {
		recs = append(recs, wal.Record{Type: recSnapshot, Data: encodeSnapshot(snap.Meta)})
	}
	if hs := s.MemoryStorage.HardState(); !hs.IsEmpty() {
		recs = append(recs, wal.Record{Type: recHardState, Data: encodeHardState(hs)})
	}
	return recs
}

// Save durably persists the output of a Ready: snapshot metadata first, then
// entries, then the hard state. It must be called before the Ready's
// messages are sent.
func (s *Store) Save(hs raft.HardState, ents []raft.Entry, snap raft.Snapshot, sync bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	recs := make([]wal.Record, 0, len(ents)+2)
	if !snap.IsEmpty() {
		recs = append(recs, wal.Record{Type: recSnapshot, Data: encodeSnapshot(snap.Meta)})
	}
	var maxIdx uint64
	for _, e := range ents {
		recs = append(recs, wal.Record{Type: recEntry, Data: encodeEntry(e)})
		maxIdx = max(maxIdx, e.Index)
	}
	if !hs.IsEmpty() {
		recs = append(recs, wal.Record{Type: recHardState, Data: encodeHardState(hs)})
	}
	if len(recs) == 0 {
		return nil
	}
	if err := s.w.Append(recs...); err != nil {
		return err
	}
	if maxIdx > 0 {
		seq := s.w.ActiveSegment()
		if maxIdx > s.segMax[seq] {
			s.segMax[seq] = maxIdx
		}
	}
	if sync || !snap.IsEmpty() {
		if err := s.w.Sync(); err != nil {
			return err
		}
	}
	if !snap.IsEmpty() {
		if err := s.MemoryStorage.ApplySnapshot(snap); err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
			return err
		}
	}
	if err := s.MemoryStorage.Append(ents); err != nil {
		return err
	}
	if !hs.IsEmpty() {
		s.MemoryStorage.SetHardState(hs)
	}
	return nil
}

// CreateSnapshot durably records that the state machine snapshot at index
// exists. It does not discard log entries; see Compact.
func (s *Store) CreateSnapshot(index uint64) (raft.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap, err := s.MemoryStorage.CreateSnapshot(index)
	if err != nil {
		return raft.Snapshot{}, err
	}
	if err := s.w.Append(wal.Record{Type: recSnapshot, Data: encodeSnapshot(snap.Meta)}); err != nil {
		return raft.Snapshot{}, err
	}
	return snap, s.w.Sync()
}

// Compact discards in-memory entries before compactIndex and deletes WAL
// segments that contain only entries covered by the latest snapshot.
func (s *Store) Compact(compactIndex uint64) (removedSegments int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.MemoryStorage.Compact(compactIndex); err != nil && !errors.Is(err, raft.ErrCompacted) {
		return 0, err
	}
	snap, _ := s.MemoryStorage.Snapshot()
	active := s.w.ActiveSegment()
	seqs, err := wal.ListSegments(s.w.Dir())
	if err != nil {
		return 0, err
	}
	cut := active
	for _, seq := range seqs {
		if seq >= active || s.segMax[seq] > snap.Meta.Index {
			cut = seq
			break
		}
	}
	n, err := s.w.RemoveSegmentsBefore(cut)
	for seq := range s.segMax {
		if seq < cut {
			delete(s.segMax, seq)
		}
	}
	if n > 0 {
		s.log.Info("raftstore: compacted log", "snapshot_index", snap.Meta.Index, "segments_removed", n)
	}
	return n, err
}

// Size returns the WAL's on-disk size.
func (s *Store) Size() int64 { return s.w.Size() }

// Close syncs and closes the WAL.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Close()
}

func encodeEntry(e raft.Entry) []byte {
	b := make([]byte, 0, 17+len(e.Data))
	b = binary.LittleEndian.AppendUint64(b, e.Term)
	b = binary.LittleEndian.AppendUint64(b, e.Index)
	b = append(b, byte(e.Type))
	return append(b, e.Data...)
}

func decodeEntry(b []byte) (raft.Entry, error) {
	if len(b) < 17 {
		return raft.Entry{}, fmt.Errorf("%w: short entry", ErrCorrupt)
	}
	e := raft.Entry{
		Term:  binary.LittleEndian.Uint64(b[0:8]),
		Index: binary.LittleEndian.Uint64(b[8:16]),
		Type:  raft.EntryType(b[16]),
	}
	if len(b) > 17 {
		e.Data = append([]byte(nil), b[17:]...)
	}
	return e, nil
}

func encodeHardState(hs raft.HardState) []byte {
	b := make([]byte, 0, 24)
	b = binary.LittleEndian.AppendUint64(b, hs.Term)
	b = binary.LittleEndian.AppendUint64(b, hs.Vote)
	return binary.LittleEndian.AppendUint64(b, hs.Commit)
}

func decodeHardState(b []byte) (raft.HardState, error) {
	if len(b) != 24 {
		return raft.HardState{}, fmt.Errorf("%w: hard state", ErrCorrupt)
	}
	return raft.HardState{
		Term:   binary.LittleEndian.Uint64(b[0:8]),
		Vote:   binary.LittleEndian.Uint64(b[8:16]),
		Commit: binary.LittleEndian.Uint64(b[16:24]),
	}, nil
}

func encodeSnapshot(m raft.SnapshotMeta) []byte {
	b := make([]byte, 0, 20+8*len(m.Voters))
	b = binary.LittleEndian.AppendUint64(b, m.Index)
	b = binary.LittleEndian.AppendUint64(b, m.Term)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(m.Voters))) // #nosec G115 -- voter count is tiny
	for _, v := range m.Voters {
		b = binary.LittleEndian.AppendUint64(b, v)
	}
	return b
}

func decodeSnapshot(b []byte) (raft.SnapshotMeta, error) {
	if len(b) < 20 {
		return raft.SnapshotMeta{}, fmt.Errorf("%w: snapshot meta", ErrCorrupt)
	}
	m := raft.SnapshotMeta{Index: binary.LittleEndian.Uint64(b[0:8]), Term: binary.LittleEndian.Uint64(b[8:16])}
	n := binary.LittleEndian.Uint32(b[16:20])
	if int(n) != (len(b)-20)/8 || (len(b)-20)%8 != 0 {
		return raft.SnapshotMeta{}, fmt.Errorf("%w: snapshot voters", ErrCorrupt)
	}
	for i := 0; i < int(n); i++ {
		m.Voters = append(m.Voters, binary.LittleEndian.Uint64(b[20+8*i:]))
	}
	return m, nil
}
