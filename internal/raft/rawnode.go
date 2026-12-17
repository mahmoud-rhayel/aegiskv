package raft

// RawNode is the thread-unsafe driver interface to the Raft core. A single
// goroutine owns it (see internal/node).
type RawNode struct {
	raft       *raft
	prevSoftSt *SoftState
	prevHardSt HardState
}

// NewRawNode creates a node from persisted storage state.
func NewRawNode(c *Config) (*RawNode, error) {
	r, err := newRaft(c)
	if err != nil {
		return nil, err
	}
	return &RawNode{raft: r, prevSoftSt: r.softState(), prevHardSt: r.hardState()}, nil
}

// Tick advances logical time by one tick.
func (rn *RawNode) Tick() { rn.raft.tick() }

// Campaign starts an election immediately.
func (rn *RawNode) Campaign() error {
	return rn.raft.Step(Message{Type: MsgHup})
}

// Propose appends entries to the leader's log. It returns the index of the
// first proposed entry and the term in which it was proposed; the caller
// tracks completion by watching for that (index, term) to be applied.
func (rn *RawNode) Propose(data ...[]byte) (index, term uint64, err error) {
	if len(data) == 0 {
		return 0, 0, nil
	}
	if rn.raft.state != StateLeader {
		return 0, 0, ErrProposalDropped
	}
	ents := make([]Entry, len(data))
	for i, d := range data {
		ents[i] = Entry{Type: EntryNormal, Data: d}
	}
	if err := rn.raft.Step(Message{Type: MsgProp, From: rn.raft.id, Entries: ents}); err != nil {
		return 0, 0, err
	}
	last := rn.raft.raftLog.lastIndex()
	return last - uint64(len(data)) + 1, rn.raft.Term, nil
}

// Step delivers a message received from a peer.
func (rn *RawNode) Step(m Message) error {
	if m.Type.IsLocal() {
		return ErrStepLocalMsg
	}
	if _, ok := rn.raft.prs[m.From]; !ok {
		return ErrStepPeerNotFound
	}
	return rn.raft.Step(m)
}

// ReadIndex requests a linearizable read point identified by ctx. The result
// is delivered as a ReadState in a later Ready.
func (rn *RawNode) ReadIndex(ctx []byte) error {
	return rn.raft.Step(Message{Type: MsgReadIndex, Context: ctx})
}

// TransferLeader asks the leader to hand leadership to transferee.
func (rn *RawNode) TransferLeader(transferee uint64) {
	_ = rn.raft.Step(Message{Type: MsgTransferLeader, From: transferee})
}

// ReportUnreachable tells the leader a message to id could not be delivered.
func (rn *RawNode) ReportUnreachable(id uint64) {
	_ = rn.raft.Step(Message{Type: MsgUnreachable, From: id})
}

// ReportSnapshot reports the outcome of a snapshot transfer to id.
func (rn *RawNode) ReportSnapshot(id uint64, failed bool) {
	_ = rn.raft.Step(Message{Type: MsgSnapStatus, From: id, Reject: failed})
}

func (s *SoftState) equal(o *SoftState) bool {
	return o != nil && s.Lead == o.Lead && s.State == o.State
}

// HasReady reports whether a call to Ready would return useful work.
func (rn *RawNode) HasReady() bool {
	r := rn.raft
	if !r.softState().equal(rn.prevSoftSt) {
		return true
	}
	if hs := r.hardState(); !hs.IsEmpty() && hs != rn.prevHardSt {
		return true
	}
	if r.raftLog.hasPendingSnapshot() {
		return true
	}
	if len(r.msgs) > 0 || len(r.raftLog.unstableEntries()) > 0 || r.raftLog.hasNextCommittedEnts() {
		return true
	}
	return len(r.readStates) != 0
}

// Ready returns the outstanding work. The caller must process it and then
// call Advance before calling Ready again.
func (rn *RawNode) Ready() Ready {
	r := rn.raft
	rd := Ready{
		Entries:          r.raftLog.unstableEntries(),
		CommittedEntries: r.raftLog.nextCommittedEnts(r.maxCommittedSize),
		Messages:         r.msgs,
		ReadStates:       r.readStates,
	}
	if ss := r.softState(); !ss.equal(rn.prevSoftSt) {
		rd.SoftState = ss
		rn.prevSoftSt = ss
	}
	hs := r.hardState()
	if hs != rn.prevHardSt {
		rd.HardState = hs
	}
	if r.raftLog.hasPendingSnapshot() {
		rd.Snapshot = *r.raftLog.unstable.snapshot
	}
	rd.MustSync = len(rd.Entries) != 0 || hs.Vote != rn.prevHardSt.Vote || hs.Term != rn.prevHardSt.Term || !rd.Snapshot.IsEmpty()
	r.msgs = nil
	r.readStates = nil
	return rd
}

// Advance acknowledges that a Ready has been fully processed.
func (rn *RawNode) Advance(rd Ready) {
	r := rn.raft
	if !rd.HardState.IsEmpty() {
		rn.prevHardSt = rd.HardState
	}
	if !rd.Snapshot.IsEmpty() {
		r.raftLog.stableSnapTo(rd.Snapshot.Meta.Index)
		if rd.Snapshot.Meta.Index > r.raftLog.applied {
			r.raftLog.appliedTo(rd.Snapshot.Meta.Index)
		}
	}
	if n := len(rd.Entries); n > 0 {
		e := rd.Entries[n-1]
		r.raftLog.stableTo(e.Index, e.Term)
	}
	if n := len(rd.CommittedEntries); n > 0 {
		r.raftLog.appliedTo(rd.CommittedEntries[n-1].Index)
	}
}

// Status is a point-in-time summary of the node.
type Status struct {
	ID             uint64
	HardState      HardState
	SoftState      SoftState
	Applied        uint64
	FirstIndex     uint64
	LastIndex      uint64
	LeadTransferee uint64
	Progress       map[uint64]Progress
}

// Status returns the current status. Progress is populated on the leader.
func (rn *RawNode) Status() Status {
	r := rn.raft
	st := Status{
		ID:             r.id,
		HardState:      r.hardState(),
		SoftState:      *r.softState(),
		Applied:        r.raftLog.applied,
		FirstIndex:     r.raftLog.firstIndex(),
		LastIndex:      r.raftLog.lastIndex(),
		LeadTransferee: r.leadTransferee,
	}
	if r.state == StateLeader {
		st.Progress = make(map[uint64]Progress, len(r.prs))
		for id, pr := range r.prs {
			cp := *pr
			cp.Inflights = nil
			st.Progress[id] = cp
		}
	}
	return st
}

// Basic returns the leader, role and term without allocating.
func (rn *RawNode) Basic() (lead uint64, state StateType, term uint64) {
	return rn.raft.lead, rn.raft.state, rn.raft.Term
}
