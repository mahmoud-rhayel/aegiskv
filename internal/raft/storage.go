package raft

import "sync"

// Storage gives the core read access to the stable (persisted) log. The
// application writes to it after persisting a Ready. All methods must be
// safe to call from the goroutine driving the core.
type Storage interface {
	// InitialState returns the persisted HardState and voter set.
	InitialState() (HardState, []uint64, error)
	// Entries returns entries in [lo, hi), limited in total size by maxSize
	// but always containing at least one entry if any are available.
	Entries(lo, hi, maxSize uint64) ([]Entry, error)
	// Term returns the term of entry i, which must be in [FirstIndex()-1, LastIndex()].
	Term(i uint64) (uint64, error)
	// LastIndex returns the index of the last entry.
	LastIndex() (uint64, error)
	// FirstIndex returns the index of the first entry still available.
	FirstIndex() (uint64, error)
	// Snapshot returns the most recent snapshot.
	Snapshot() (Snapshot, error)
}

// MemoryStorage is an in-memory Storage. It is used directly by tests and as
// the in-memory index of the durable raftstore. ents[0] is a dummy entry
// holding the index and term of the last snapshot.
type MemoryStorage struct {
	mu        sync.RWMutex
	hardState HardState
	snapshot  Snapshot
	voters    []uint64
	ents      []Entry
}

// NewMemoryStorage creates an empty storage.
func NewMemoryStorage(voters []uint64) *MemoryStorage {
	return &MemoryStorage{ents: make([]Entry, 1), voters: append([]uint64(nil), voters...)}
}

// InitialState implements Storage.
func (ms *MemoryStorage) InitialState() (HardState, []uint64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.hardState, append([]uint64(nil), ms.voters...), nil
}

// SetHardState records the hard state.
func (ms *MemoryStorage) SetHardState(st HardState) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.hardState = st
}

// HardState returns the current hard state.
func (ms *MemoryStorage) HardState() HardState {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.hardState
}

// Entries implements Storage.
func (ms *MemoryStorage) Entries(lo, hi, maxSize uint64) ([]Entry, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	offset := ms.ents[0].Index
	if lo <= offset {
		return nil, ErrCompacted
	}
	if hi > ms.lastIndex()+1 {
		return nil, ErrUnavailable
	}
	if len(ms.ents) == 1 {
		return nil, ErrUnavailable
	}
	ents := ms.ents[lo-offset : hi-offset]
	return limitSize(ents, maxSize), nil
}

// Term implements Storage.
func (ms *MemoryStorage) Term(i uint64) (uint64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	offset := ms.ents[0].Index
	if i < offset {
		return 0, ErrCompacted
	}
	if int(i-offset) >= len(ms.ents) { // #nosec G115 -- bounded by log length
		return 0, ErrUnavailable
	}
	return ms.ents[i-offset].Term, nil
}

// LastIndex implements Storage.
func (ms *MemoryStorage) LastIndex() (uint64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.lastIndex(), nil
}

func (ms *MemoryStorage) lastIndex() uint64 {
	return ms.ents[0].Index + uint64(len(ms.ents)) - 1
}

// FirstIndex implements Storage.
func (ms *MemoryStorage) FirstIndex() (uint64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.ents[0].Index + 1, nil
}

// Snapshot implements Storage.
func (ms *MemoryStorage) Snapshot() (Snapshot, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.snapshot, nil
}

// ApplySnapshot replaces the log with a snapshot (used by followers that
// receive InstallSnapshot).
func (ms *MemoryStorage) ApplySnapshot(snap Snapshot) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if ms.snapshot.Meta.Index >= snap.Meta.Index {
		return ErrSnapOutOfDate
	}
	ms.snapshot = snap
	ms.ents = []Entry{{Term: snap.Meta.Term, Index: snap.Meta.Index}}
	if len(snap.Meta.Voters) > 0 {
		ms.voters = append([]uint64(nil), snap.Meta.Voters...)
	}
	return nil
}

// CreateSnapshot records a snapshot of the state machine at index i. The log
// is not compacted; call Compact separately.
func (ms *MemoryStorage) CreateSnapshot(i uint64) (Snapshot, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if i <= ms.snapshot.Meta.Index {
		return Snapshot{}, ErrSnapOutOfDate
	}
	offset := ms.ents[0].Index
	if i > ms.lastIndex() {
		return Snapshot{}, ErrUnavailable
	}
	ms.snapshot = Snapshot{Meta: SnapshotMeta{Index: i, Term: ms.ents[i-offset].Term, Voters: append([]uint64(nil), ms.voters...)}}
	return ms.snapshot, nil
}

// Compact discards all entries before compactIndex. compactIndex must not be
// greater than the applied index.
func (ms *MemoryStorage) Compact(compactIndex uint64) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	offset := ms.ents[0].Index
	if compactIndex <= offset {
		return ErrCompacted
	}
	if compactIndex > ms.lastIndex() {
		return ErrUnavailable
	}
	i := compactIndex - offset
	ents := make([]Entry, 1, uint64(len(ms.ents))-i)
	ents[0].Index = ms.ents[i].Index
	ents[0].Term = ms.ents[i].Term
	ents = append(ents, ms.ents[i+1:]...)
	ms.ents = ents
	return nil
}

// Append appends entries, truncating any conflicting suffix.
func (ms *MemoryStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	ms.mu.Lock()
	defer ms.mu.Unlock()
	first := ms.ents[0].Index + 1
	last := entries[0].Index + uint64(len(entries)) - 1
	if last < first {
		return nil // entirely compacted
	}
	if first > entries[0].Index {
		entries = entries[first-entries[0].Index:]
	}
	offset := entries[0].Index - ms.ents[0].Index
	switch {
	case uint64(len(ms.ents)) > offset:
		ms.ents = append([]Entry{}, ms.ents[:offset]...)
		ms.ents = append(ms.ents, entries...)
	case uint64(len(ms.ents)) == offset:
		ms.ents = append(ms.ents, entries...)
	default:
		return ErrUnavailable
	}
	return nil
}

// RangeEntries returns copies of the entries with lo <= index <= hi that are
// still in memory (sharing the data slices), for introspection.
func (ms *MemoryStorage) RangeEntries(lo, hi uint64) []Entry {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	offset := ms.ents[0].Index
	last := offset + uint64(len(ms.ents)) - 1
	lo = max(lo, offset+1)
	hi = min(hi, last)
	if lo > hi {
		return nil
	}
	out := make([]Entry, 0, hi-lo+1)
	for _, e := range ms.ents[lo-offset : hi-offset+1] {
		out = append(out, Entry{Term: e.Term, Index: e.Index, Type: e.Type, Data: e.Data})
	}
	return out
}

func limitSize(ents []Entry, maxSize uint64) []Entry {
	if len(ents) == 0 || maxSize == 0 {
		if len(ents) > 0 && maxSize == 0 {
			return ents[:1]
		}
		return ents
	}
	size := ents[0].size()
	var limit int
	for limit = 1; limit < len(ents); limit++ {
		size += ents[limit].size()
		if size > maxSize {
			break
		}
	}
	return ents[:limit]
}
