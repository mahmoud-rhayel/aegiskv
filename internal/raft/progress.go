package raft

import "fmt"

// ProgressState is the replication mode the leader uses for a follower.
type ProgressState uint8

// Replication modes.
const (
	// ProgressProbe: the leader does not know the follower's last index and
	// sends at most one append per heartbeat interval while backtracking.
	ProgressProbe ProgressState = iota
	// ProgressReplicate: the follower is caught up; appends are pipelined up
	// to the inflight window.
	ProgressReplicate
	// ProgressSnapshot: the follower needs a snapshot; appends are paused
	// until the snapshot transfer completes.
	ProgressSnapshot
)

func (s ProgressState) String() string {
	switch s {
	case ProgressProbe:
		return "probe"
	case ProgressReplicate:
		return "replicate"
	case ProgressSnapshot:
		return "snapshot"
	default:
		return fmt.Sprintf("progress(%d)", uint8(s))
	}
}

// Progress is the leader's view of a follower's log.
type Progress struct {
	Match, Next     uint64
	State           ProgressState
	PendingSnapshot uint64
	RecentActive    bool
	ProbeSent       bool
	Inflights       *inflights
}

func (pr *Progress) resetState(state ProgressState) {
	pr.ProbeSent = false
	pr.PendingSnapshot = 0
	pr.State = state
	pr.Inflights.reset()
}

// BecomeProbe transitions into probe mode.
func (pr *Progress) BecomeProbe() {
	if pr.State == ProgressSnapshot {
		pendingSnapshot := pr.PendingSnapshot
		pr.resetState(ProgressProbe)
		pr.Next = max(pr.Match+1, pendingSnapshot+1)
	} else {
		pr.resetState(ProgressProbe)
		pr.Next = pr.Match + 1
	}
}

// BecomeReplicate transitions into pipelined replication.
func (pr *Progress) BecomeReplicate() {
	pr.resetState(ProgressReplicate)
	pr.Next = pr.Match + 1
}

// BecomeSnapshot pauses replication until snapshot snapi is installed.
func (pr *Progress) BecomeSnapshot(snapi uint64) {
	pr.resetState(ProgressSnapshot)
	pr.PendingSnapshot = snapi
}

// MaybeUpdate records an acknowledgement of index n.
func (pr *Progress) MaybeUpdate(n uint64) bool {
	updated := false
	if pr.Match < n {
		pr.Match = n
		updated = true
		pr.ProbeSent = false
	}
	pr.Next = max(pr.Next, n+1)
	return updated
}

// OptimisticUpdate advances Next after sending entries up to n.
func (pr *Progress) OptimisticUpdate(n uint64) { pr.Next = n + 1 }

// MaybeDecrTo handles a rejected append for index rejected, using matchHint
// (derived from the follower's conflict hint) to skip whole terms.
func (pr *Progress) MaybeDecrTo(rejected, matchHint uint64) bool {
	if pr.State == ProgressReplicate {
		if rejected <= pr.Match {
			return false // stale rejection
		}
		pr.Next = pr.Match + 1
		return true
	}
	if pr.Next-1 != rejected {
		return false // stale rejection
	}
	pr.Next = max(min(rejected, matchHint+1), 1)
	pr.ProbeSent = false
	return true
}

// IsPaused reports whether the leader should refrain from sending appends.
func (pr *Progress) IsPaused() bool {
	switch pr.State {
	case ProgressProbe:
		return pr.ProbeSent
	case ProgressReplicate:
		return pr.Inflights.full()
	case ProgressSnapshot:
		return true
	default:
		panic("unexpected progress state")
	}
}

// inflights is a bounded ring of the last indexes of in-flight appends.
type inflights struct {
	start, count, size int
	buffer             []uint64
}

func newInflights(size int) *inflights { return &inflights{size: size} }

func (in *inflights) add(index uint64) {
	if in.full() {
		panic("cannot add into a full inflights")
	}
	next := in.start + in.count
	if next >= in.size {
		next -= in.size
	}
	if next >= len(in.buffer) {
		newSize := len(in.buffer) * 2
		if newSize == 0 {
			newSize = 1
		} else if newSize > in.size {
			newSize = in.size
		}
		nb := make([]uint64, newSize)
		copy(nb, in.buffer)
		in.buffer = nb
	}
	in.buffer[next] = index
	in.count++
}

// freeLE frees inflight messages with last index <= to.
func (in *inflights) freeLE(to uint64) {
	if in.count == 0 || to < in.buffer[in.start] {
		return
	}
	idx := in.start
	var i int
	for i = 0; i < in.count; i++ {
		if to < in.buffer[idx] {
			break
		}
		idx++
		if idx >= in.size {
			idx -= in.size
		}
	}
	in.count -= i
	in.start = idx
	if in.count == 0 {
		in.start = 0
	}
}

func (in *inflights) freeFirstOne() { in.freeLE(in.buffer[in.start]) }

func (in *inflights) full() bool { return in.count == in.size }

func (in *inflights) reset() {
	in.count = 0
	in.start = 0
}
