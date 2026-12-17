package bitcask

import (
	"fmt"
	"os"

	"github.com/google/btree"
)

// View is a consistent point-in-time view of the store, used to produce Raft
// snapshots without blocking writes. Creating a view is O(1): the keydir
// B-tree is cloned copy-on-write. While a view is open, merges are deferred so
// that the data files it references are not deleted. Close must be called.
type View struct {
	s    *Store
	tree *btree.BTreeG[*item]
	seq  uint64
	done bool
}

// View captures the current state, waiting for a running merge to finish.
func (s *Store) View() (*View, error) {
	s.fileGuard.RLock()
	return s.viewHeld()
}

// TryView is View without waiting: while a merge holds the data files it
// returns ErrBusy at once. Callers on a latency-critical path (the Raft loop)
// use it so that a long merge cannot stall them.
func (s *Store) TryView() (*View, error) {
	if !s.fileGuard.TryRLock() {
		return nil, ErrBusy
	}
	return s.viewHeld()
}

// viewHeld builds a view; the caller holds fileGuard for reading, which the
// view keeps until Close (or which is released here on error).
func (s *Store) viewHeld() (*View, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.fileGuard.RUnlock()
		return nil, ErrClosed
	}
	v := &View{s: s, tree: s.keydir.Clone(), seq: s.maxSeq}
	s.mu.Unlock()
	return v, nil
}

// Seq is the applied index the view reflects.
func (v *View) Seq() uint64 { return v.seq }

// Len is the number of keys in the view (including expired-but-uncompacted).
func (v *View) Len() int { return v.tree.Len() }

// ForEach visits every live (unexpired at nowMs) key in order.
func (v *View) ForEach(nowMs int64, fn func(key, value []byte, expireAt int64) error) error {
	var err error
	v.tree.Ascend(func(it *item) bool {
		if it.expireAt != 0 && nowMs >= it.expireAt {
			return true
		}
		v.s.mu.RLock()
		e, rerr := v.s.readLocked(it)
		v.s.mu.RUnlock()
		if rerr != nil {
			err = rerr
			return false
		}
		if ferr := fn(e.key, e.value, e.expireAt); ferr != nil {
			err = ferr
			return false
		}
		return true
	})
	return err
}

// Close releases the view.
func (v *View) Close() {
	if v.done {
		return
	}
	v.done = true
	v.s.fileGuard.RUnlock()
}

// Restore builds a brand new store in opts.Dir (which must not exist or be
// empty) from a stream of key/value pairs, stamping every record with seq.
// The caller swaps directories once Restore returns successfully.
func Restore(opts Options, seq uint64, fill func(put func(key, value []byte, expireAt int64) error) error) error {
	if ents, err := os.ReadDir(opts.Dir); err == nil && len(ents) > 0 {
		return fmt.Errorf("bitcask: restore target %s is not empty", opts.Dir)
	}
	s, err := Open(opts)
	if err != nil {
		return err
	}
	const batchSize = 512
	batch := make([]Op, 0, batchSize)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := s.Apply(batch)
		batch = batch[:0]
		return err
	}
	err = fill(func(key, value []byte, expireAt int64) error {
		batch = append(batch, Op{
			Type: OpPut, Key: append([]byte(nil), key...), Value: append([]byte(nil), value...),
			ExpireAt: expireAt, Seq: seq,
		})
		if len(batch) == batchSize {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err == nil {
		err = s.MarkApplied(seq)
	}
	if cerr := s.Close(); err == nil {
		err = cerr
	}
	return err
}
