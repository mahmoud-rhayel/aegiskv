package raft

import (
	"bytes"
	"errors"
	"math/rand"
	"sort"
)

// campaignType distinguishes election flavours.
type campaignType string

const (
	campaignPreElection campaignType = "CampaignPreElection"
	campaignElection    campaignType = "CampaignElection"
	campaignTransfer    campaignType = "CampaignTransfer"
)

// Config parameterises a Raft node.
type Config struct {
	// ID is this node's id (non-zero).
	ID uint64
	// ElectionTick is the number of ticks without leader contact after which
	// a follower campaigns. Randomised in [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is the number of ticks between leader heartbeats.
	HeartbeatTick int
	// Storage holds the stable log.
	Storage Storage
	// Applied is the last index applied to the state machine before restart.
	Applied uint64
	// MaxSizePerMsg limits the entry payload size of a single append.
	MaxSizePerMsg uint64
	// MaxCommittedSizePerReady limits committed entries returned per Ready.
	MaxCommittedSizePerReady uint64
	// MaxInflightMsgs limits pipelined appends per follower.
	MaxInflightMsgs int
	// PreVote enables the pre-vote phase.
	PreVote bool
	// CheckQuorum enables leader step-down and follower stickiness.
	CheckQuorum bool
	// Rand drives election jitter; defaults to a source seeded from ID.
	Rand *rand.Rand
	// Logger receives diagnostics.
	Logger Logger
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("raft: cannot use none as id")
	}
	if c.HeartbeatTick <= 0 {
		return errors.New("raft: heartbeat tick must be greater than 0")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("raft: election tick must be greater than heartbeat tick")
	}
	if c.Storage == nil {
		return errors.New("raft: storage cannot be nil")
	}
	if c.MaxInflightMsgs <= 0 {
		return errors.New("raft: max inflight messages must be greater than 0")
	}
	if c.MaxSizePerMsg == 0 {
		c.MaxSizePerMsg = 1 << 20
	}
	if c.MaxCommittedSizePerReady == 0 {
		c.MaxCommittedSizePerReady = 64 << 20
	}
	if c.Logger == nil {
		c.Logger = discardLogger{}
	}
	if c.Rand == nil {
		c.Rand = rand.New(rand.NewSource(int64(c.ID))) // #nosec G404 G115 -- election jitter, not security sensitive
	}
	return nil
}

type stepFunc func(r *raft, m Message) error

type raft struct {
	id uint64

	Term uint64
	Vote uint64

	readStates []ReadState
	raftLog    *raftLog

	maxMsgSize         uint64
	maxCommittedSize   uint64
	maxInflight        int
	prs                map[uint64]*Progress
	voters             []uint64
	state              StateType
	votes              map[uint64]bool
	msgs               []Message
	lead               uint64
	leadTransferee     uint64
	readOnly           *readOnly
	pendingReadIndexes []Message

	electionElapsed           int
	heartbeatElapsed          int
	checkQuorum               bool
	preVote                   bool
	heartbeatTimeout          int
	electionTimeout           int
	randomizedElectionTimeout int

	rand   *rand.Rand
	tick   func()
	step   stepFunc
	logger Logger
}

func newRaft(c *Config) (*raft, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	hs, voters, err := c.Storage.InitialState()
	if err != nil {
		return nil, err
	}
	if len(voters) == 0 {
		return nil, errors.New("raft: storage returned no voters")
	}
	r := &raft{
		id:               c.ID,
		lead:             None,
		raftLog:          newLog(c.Storage, c.Logger),
		maxMsgSize:       c.MaxSizePerMsg,
		maxCommittedSize: c.MaxCommittedSizePerReady,
		maxInflight:      c.MaxInflightMsgs,
		prs:              map[uint64]*Progress{},
		voters:           append([]uint64(nil), voters...),
		electionTimeout:  c.ElectionTick,
		heartbeatTimeout: c.HeartbeatTick,
		checkQuorum:      c.CheckQuorum,
		preVote:          c.PreVote,
		readOnly:         newReadOnly(),
		rand:             c.Rand,
		logger:           c.Logger,
	}
	sort.Slice(r.voters, func(i, j int) bool { return r.voters[i] < r.voters[j] })
	for _, id := range r.voters {
		r.prs[id] = &Progress{Next: 1, Inflights: newInflights(r.maxInflight)}
	}
	if !hs.IsEmpty() {
		r.loadState(hs)
	}
	if c.Applied > 0 {
		r.raftLog.appliedTo(c.Applied)
	}
	r.becomeFollower(r.Term, None)
	r.logger.Infof("raft %d: newRaft [peers: %v, term: %d, commit: %d, applied: %d, lastindex: %d, lastterm: %d]",
		r.id, r.voters, r.Term, r.raftLog.committed, r.raftLog.applied, r.raftLog.lastIndex(), r.raftLog.lastTerm())
	return r, nil
}

func (r *raft) hasLeader() bool { return r.lead != None }

func (r *raft) softState() *SoftState { return &SoftState{Lead: r.lead, State: r.state} }

func (r *raft) hardState() HardState {
	return HardState{Term: r.Term, Vote: r.Vote, Commit: r.raftLog.committed}
}

func (r *raft) quorum() int { return len(r.voters)/2 + 1 }

// send queues a message. Term is set automatically except for vote traffic,
// where the caller controls it explicitly.
func (r *raft) send(m Message) {
	if m.From == None {
		m.From = r.id
	}
	switch m.Type {
	case MsgVote, MsgVoteResp, MsgPreVote, MsgPreVoteResp:
		if m.Term == 0 {
			r.logger.Panicf("term should be set when sending %s", m.Type)
		}
	default:
		if m.Term != 0 {
			r.logger.Panicf("term should not be set when sending %s (was %d)", m.Type, m.Term)
		}
		// MsgProp and MsgReadIndex forwarded by followers carry no term.
		if m.Type != MsgProp && m.Type != MsgReadIndex {
			m.Term = r.Term
		}
	}
	r.msgs = append(r.msgs, m)
}

// sendAppend sends an append (or snapshot) to a follower if it is not paused.
func (r *raft) sendAppend(to uint64) { r.maybeSendAppend(to, true) }

func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool {
	pr := r.prs[to]
	if pr.IsPaused() {
		return false
	}
	lastIndex, nextIndex := pr.Next-1, pr.Next
	lastTerm, errt := r.raftLog.term(lastIndex)

	var ents []Entry
	var erre error
	if pr.State != ProgressReplicate || !pr.Inflights.full() {
		ents, erre = r.raftLog.entries(nextIndex, r.maxMsgSize)
	}
	if len(ents) == 0 && !sendIfEmpty {
		return false
	}
	if errt != nil || erre != nil {
		// The entries the follower needs were compacted: send a snapshot.
		if !pr.RecentActive {
			r.logger.Debugf("raft %d: ignore sending snapshot to %d since it is not recently active", r.id, to)
			return false
		}
		snap, err := r.raftLog.snapshot()
		if err != nil {
			if err == ErrSnapshotTemporarilyUnavailable {
				return false
			}
			panic(err)
		}
		if snap.IsEmpty() {
			r.logger.Panicf("need non-empty snapshot")
		}
		meta := snap.Meta
		r.send(Message{To: to, Type: MsgSnap, Snapshot: &meta})
		pr.BecomeSnapshot(meta.Index)
		r.logger.Infof("raft %d: sent snapshot [index: %d, term: %d] to %d", r.id, meta.Index, meta.Term, to)
		return true
	}
	r.send(Message{
		To: to, Type: MsgApp, Index: lastIndex, LogTerm: lastTerm,
		Entries: ents, Commit: r.raftLog.committed,
	})
	if n := len(ents); n != 0 {
		switch pr.State {
		case ProgressReplicate:
			last := ents[n-1].Index
			pr.OptimisticUpdate(last)
			pr.Inflights.add(last)
		case ProgressProbe:
			pr.ProbeSent = true
		default:
			r.logger.Panicf("raft %d: sending append in unhandled state %s", r.id, pr.State)
		}
	} else if pr.State == ProgressProbe {
		pr.ProbeSent = true
	}
	return true
}

func (r *raft) sendHeartbeat(to uint64, ctx []byte) {
	// Never advance a follower's commit index beyond what it has matched.
	commit := min(r.prs[to].Match, r.raftLog.committed)
	r.send(Message{To: to, Type: MsgHeartbeat, Commit: commit, Context: ctx})
}

func (r *raft) forEachPeer(f func(id uint64, pr *Progress)) {
	for _, id := range r.voters {
		if id != r.id {
			f(id, r.prs[id])
		}
	}
}

func (r *raft) bcastAppend() {
	r.forEachPeer(func(id uint64, _ *Progress) { r.sendAppend(id) })
}

func (r *raft) bcastHeartbeat() {
	ctx := r.readOnly.lastPendingRequestCtx()
	if ctx == "" {
		r.bcastHeartbeatWithCtx(nil)
	} else {
		r.bcastHeartbeatWithCtx([]byte(ctx))
	}
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	r.forEachPeer(func(id uint64, _ *Progress) { r.sendHeartbeat(id, ctx) })
}

// committedIndex returns the highest index replicated on a quorum.
func (r *raft) committedIndex() uint64 {
	matches := make([]uint64, 0, len(r.voters))
	for _, id := range r.voters {
		matches = append(matches, r.prs[id].Match)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	return matches[r.quorum()-1]
}

func (r *raft) maybeCommit() bool {
	return r.raftLog.maybeCommit(r.committedIndex(), r.Term)
}

func (r *raft) reset(term uint64) {
	if r.Term != term {
		r.Term = term
		r.Vote = None
	}
	r.lead = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.resetRandomizedElectionTimeout()
	r.abortLeaderTransfer()
	r.votes = map[uint64]bool{}
	for _, id := range r.voters {
		pr := r.prs[id]
		*pr = Progress{Match: 0, Next: r.raftLog.lastIndex() + 1, Inflights: pr.Inflights}
		pr.Inflights.reset()
		if id == r.id {
			pr.Match = r.raftLog.lastIndex()
		}
	}
	r.readOnly = newReadOnly()
	r.pendingReadIndexes = nil
}

func (r *raft) appendEntry(es ...Entry) {
	li := r.raftLog.lastIndex()
	for i := range es {
		es[i].Term = r.Term
		es[i].Index = li + 1 + uint64(i) // #nosec G115 -- slice index is non-negative
	}
	li = r.raftLog.append(es...)
	r.prs[r.id].MaybeUpdate(li)
	r.maybeCommit()
}

func (r *raft) tickElection() {
	r.electionElapsed++
	if r.promotable() && r.pastElectionTimeout() {
		r.electionElapsed = 0
		_ = r.Step(Message{From: r.id, Type: MsgHup})
	}
}

func (r *raft) tickHeartbeat() {
	r.heartbeatElapsed++
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if r.checkQuorum && !r.quorumActive() {
			r.logger.Warnf("raft %d: stepped down to follower since quorum is not active", r.id)
			r.becomeFollower(r.Term, None)
			return
		}
		if r.state == StateLeader && r.leadTransferee != None {
			r.abortLeaderTransfer()
		}
	}
	if r.state != StateLeader {
		return
	}
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		_ = r.Step(Message{From: r.id, Type: MsgBeat})
	}
}

// quorumActive reports whether a quorum was heard from since the last check
// and resets activity tracking.
func (r *raft) quorumActive() bool {
	active := 0
	for _, id := range r.voters {
		pr := r.prs[id]
		if id == r.id {
			active++
			continue
		}
		if pr.RecentActive {
			active++
		}
		pr.RecentActive = false
	}
	return active >= r.quorum()
}

func (r *raft) becomeFollower(term, lead uint64) {
	r.step = stepFollower
	r.reset(term)
	r.tick = r.tickElection
	r.lead = lead
	r.state = StateFollower
	r.logger.Infof("raft %d: became follower at term %d", r.id, r.Term)
}

func (r *raft) becomeCandidate() {
	if r.state == StateLeader {
		r.logger.Panicf("invalid transition [leader -> candidate]")
	}
	r.step = stepCandidate
	r.reset(r.Term + 1)
	r.tick = r.tickElection
	r.Vote = r.id
	r.state = StateCandidate
	r.logger.Infof("raft %d: became candidate at term %d", r.id, r.Term)
}

func (r *raft) becomePreCandidate() {
	if r.state == StateLeader {
		r.logger.Panicf("invalid transition [leader -> pre-candidate]")
	}
	// Pre-candidates do not change term or vote.
	r.step = stepCandidate
	r.votes = map[uint64]bool{}
	r.tick = r.tickElection
	r.lead = None
	r.state = StatePreCandidate
	r.logger.Infof("raft %d: became pre-candidate at term %d", r.id, r.Term)
}

func (r *raft) becomeLeader() {
	if r.state == StateFollower {
		r.logger.Panicf("invalid transition [follower -> leader]")
	}
	r.step = stepLeader
	r.reset(r.Term)
	r.tick = r.tickHeartbeat
	r.lead = r.id
	r.state = StateLeader
	// The leader's own progress is always in replicate mode.
	r.prs[r.id].BecomeReplicate()
	r.prs[r.id].RecentActive = true
	// Commit a no-op from the new term so that entries from earlier terms
	// become committed and ReadIndex can be served safely (§8).
	r.appendEntry(Entry{Type: EntryNoop})
	r.logger.Infof("raft %d: became leader at term %d", r.id, r.Term)
}

func (r *raft) hup(t campaignType) {
	if r.state == StateLeader {
		return
	}
	if !r.promotable() {
		return
	}
	if r.preVote && t != campaignTransfer {
		r.campaign(campaignPreElection)
	} else {
		r.campaign(t)
	}
}

func (r *raft) campaign(t campaignType) {
	var term uint64
	var voteMsg MessageType
	if t == campaignPreElection {
		r.becomePreCandidate()
		voteMsg = MsgPreVote
		// Pre-votes are requested for the next term without incrementing it.
		term = r.Term + 1
	} else {
		r.becomeCandidate()
		voteMsg = MsgVote
		term = r.Term
	}
	if _, _, won := r.poll(r.id, voteRespType(voteMsg), true); won == voteWon {
		// Single-node cluster.
		if t == campaignPreElection {
			r.campaign(campaignElection)
		} else {
			r.becomeLeader()
		}
		return
	}
	var ctx []byte
	if t == campaignTransfer {
		ctx = []byte(t)
	}
	r.forEachPeer(func(id uint64, _ *Progress) {
		r.send(Message{
			Term: term, To: id, Type: voteMsg,
			Index: r.raftLog.lastIndex(), LogTerm: r.raftLog.lastTerm(), Context: ctx,
		})
	})
}

type voteResult int

const (
	votePending voteResult = iota
	voteLost
	voteWon
)

func (r *raft) poll(id uint64, t MessageType, v bool) (granted, rejected int, result voteResult) {
	if _, ok := r.votes[id]; !ok {
		r.votes[id] = v
	}
	for _, vid := range r.voters {
		if g, ok := r.votes[vid]; ok {
			if g {
				granted++
			} else {
				rejected++
			}
		}
	}
	q := r.quorum()
	switch {
	case granted >= q:
		return granted, rejected, voteWon
	case rejected >= q || len(r.voters)-rejected < q:
		return granted, rejected, voteLost
	default:
		return granted, rejected, votePending
	}
}

func voteRespType(t MessageType) MessageType {
	switch t {
	case MsgVote:
		return MsgVoteResp
	case MsgPreVote:
		return MsgPreVoteResp
	default:
		panic("not a vote message: " + t.String())
	}
}

// Step advances the state machine with a message.
func (r *raft) Step(m Message) error {
	switch {
	case m.Term == 0:
		// local message
	case m.Term > r.Term:
		if m.Type == MsgVote || m.Type == MsgPreVote {
			force := bytes.Equal(m.Context, []byte(campaignTransfer))
			inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
			if !force && inLease {
				// Leader stickiness: we heard from a leader recently, so a
				// vote request from a higher term is likely from a node that
				// was partitioned. Ignore it without updating our term.
				r.logger.Infof("raft %d [term: %d] ignored %s from %d [term: %d]: lease not expired",
					r.id, r.Term, m.Type, m.From, m.Term)
				return nil
			}
		}
		switch {
		case m.Type == MsgPreVote:
			// Never change our term in response to a PreVote.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// A granted pre-vote carries the future term; we bump our term
			// only when the real election starts.
		default:
			r.logger.Infof("raft %d [term: %d] received %s with higher term %d from %d",
				r.id, r.Term, m.Type, m.Term, m.From)
			if m.Type == MsgApp || m.Type == MsgHeartbeat || m.Type == MsgSnap {
				r.becomeFollower(m.Term, m.From)
			} else {
				r.becomeFollower(m.Term, None)
			}
		}
	case m.Term < r.Term:
		if (r.checkQuorum || r.preVote) && (m.Type == MsgHeartbeat || m.Type == MsgApp) {
			// A stale leader keeps sending; reply so it learns the new term
			// and steps down (prevents a deadlock with CheckQuorum/PreVote).
			r.send(Message{To: m.From, Type: MsgAppResp})
		} else if m.Type == MsgPreVote {
			r.send(Message{To: m.From, Term: r.Term, Type: MsgPreVoteResp, Reject: true})
		}
		return nil
	}

	switch m.Type {
	case MsgHup:
		r.hup(campaignElection)
	case MsgVote, MsgPreVote:
		canVote := r.Vote == m.From ||
			(r.Vote == None && r.lead == None) ||
			(m.Type == MsgPreVote && m.Term > r.Term)
		if canVote && r.raftLog.isUpToDate(m.Index, m.LogTerm) {
			r.send(Message{To: m.From, Term: m.Term, Type: voteRespType(m.Type)})
			if m.Type == MsgVote {
				r.electionElapsed = 0
				r.Vote = m.From
			}
		} else {
			r.send(Message{To: m.From, Term: r.Term, Type: voteRespType(m.Type), Reject: true})
		}
	default:
		return r.step(r, m)
	}
	return nil
}

func stepLeader(r *raft, m Message) error {
	switch m.Type {
	case MsgBeat:
		r.bcastHeartbeat()
		return nil
	case MsgProp:
		if len(m.Entries) == 0 {
			r.logger.Panicf("raft %d: stepped empty MsgProp", r.id)
		}
		if r.leadTransferee != None {
			return ErrProposalDropped
		}
		r.appendEntry(m.Entries...)
		r.bcastAppend()
		return nil
	case MsgReadIndex:
		if len(r.voters) == 1 {
			r.respondReadIndex(m, r.raftLog.committed)
			return nil
		}
		// A new leader must commit an entry from its own term before it
		// knows the true commit index; defer reads until then.
		if !r.committedEntryInCurrentTerm() {
			r.pendingReadIndexes = append(r.pendingReadIndexes, m)
			return nil
		}
		r.startReadIndex(m)
		return nil
	case MsgTransferLeader:
		r.handleTransferLeader(m)
		return nil
	}

	pr := r.prs[m.From]
	if pr == nil {
		return nil
	}
	switch m.Type {
	case MsgAppResp:
		pr.RecentActive = true
		if m.Reject {
			nextProbeIdx := m.RejectHint
			if m.LogTerm > 0 {
				nextProbeIdx, _ = r.raftLog.findConflictByTerm(m.RejectHint, m.LogTerm)
			}
			if pr.MaybeDecrTo(m.Index, nextProbeIdx) {
				if pr.State == ProgressReplicate {
					pr.BecomeProbe()
				}
				r.sendAppend(m.From)
			}
			return nil
		}
		oldPaused := pr.IsPaused()
		if pr.MaybeUpdate(m.Index) {
			switch {
			case pr.State == ProgressProbe:
				pr.BecomeReplicate()
			case pr.State == ProgressSnapshot && pr.Match >= pr.PendingSnapshot:
				pr.BecomeProbe()
				pr.BecomeReplicate()
			case pr.State == ProgressReplicate:
				pr.Inflights.freeLE(m.Index)
			}
			if r.maybeCommit() {
				r.releasePendingReadIndexes()
				r.bcastAppend()
			} else if oldPaused {
				r.sendAppend(m.From)
			}
			for r.maybeSendAppend(m.From, false) {
			}
			if m.From == r.leadTransferee && pr.Match == r.raftLog.lastIndex() {
				r.sendTimeoutNow(m.From)
			}
		}
	case MsgHeartbeatResp:
		pr.RecentActive = true
		pr.ProbeSent = false
		if pr.State == ProgressReplicate && pr.Inflights.full() {
			pr.Inflights.freeFirstOne()
		}
		if pr.Match < r.raftLog.lastIndex() {
			r.sendAppend(m.From)
		}
		if len(m.Context) == 0 {
			return nil
		}
		// The leader acknowledged its own request in startReadIndex.
		acks := r.readOnly.recvAck(m.From, m.Context)
		if len(acks) < r.quorum() {
			return nil
		}
		for _, rs := range r.readOnly.advance(m) {
			r.respondReadIndex(rs.req, rs.index)
		}
	case MsgSnapStatus:
		if pr.State != ProgressSnapshot {
			return nil
		}
		if m.Reject {
			pr.PendingSnapshot = 0
		}
		pr.BecomeProbe()
		// Wait for the next heartbeat response before probing again.
		pr.ProbeSent = true
	case MsgUnreachable:
		if pr.State == ProgressReplicate {
			pr.BecomeProbe()
		}
	}
	return nil
}

func (r *raft) committedEntryInCurrentTerm() bool {
	return r.raftLog.zeroTermOnErrCompacted(r.raftLog.term(r.raftLog.committed)) == r.Term
}

func (r *raft) startReadIndex(m Message) {
	r.readOnly.addRequest(r.raftLog.committed, m)
	r.readOnly.recvAck(r.id, m.Context)
	r.bcastHeartbeatWithCtx(m.Context)
}

func (r *raft) releasePendingReadIndexes() {
	if len(r.pendingReadIndexes) == 0 || !r.committedEntryInCurrentTerm() {
		return
	}
	pending := r.pendingReadIndexes
	r.pendingReadIndexes = nil
	for _, m := range pending {
		r.startReadIndex(m)
	}
}

func (r *raft) respondReadIndex(req Message, index uint64) {
	if req.From == None || req.From == r.id {
		r.readStates = append(r.readStates, ReadState{Index: index, RequestCtx: req.Context})
		return
	}
	r.send(Message{Type: MsgReadIndexResp, To: req.From, Index: index, Context: req.Context})
}

func (r *raft) handleTransferLeader(m Message) {
	transferee := m.From
	if _, ok := r.prs[transferee]; !ok || transferee == r.id {
		return
	}
	if r.leadTransferee != None {
		if r.leadTransferee == transferee {
			return
		}
		r.abortLeaderTransfer()
	}
	r.electionElapsed = 0
	r.leadTransferee = transferee
	if r.prs[transferee].Match == r.raftLog.lastIndex() {
		r.sendTimeoutNow(transferee)
	} else {
		r.sendAppend(transferee)
	}
}

func (r *raft) sendTimeoutNow(to uint64) { r.send(Message{To: to, Type: MsgTimeoutNow}) }

func (r *raft) abortLeaderTransfer() { r.leadTransferee = None }

func stepCandidate(r *raft, m Message) error {
	myVoteResp := MsgVoteResp
	if r.state == StatePreCandidate {
		myVoteResp = MsgPreVoteResp
	}
	switch m.Type {
	case MsgProp:
		return ErrProposalDropped
	case MsgApp:
		r.becomeFollower(m.Term, m.From)
		r.handleAppendEntries(m)
	case MsgHeartbeat:
		r.becomeFollower(m.Term, m.From)
		r.handleHeartbeat(m)
	case MsgSnap:
		r.becomeFollower(m.Term, m.From)
		r.handleSnapshot(m)
	case myVoteResp:
		_, _, res := r.poll(m.From, m.Type, !m.Reject)
		switch res {
		case voteWon:
			if r.state == StatePreCandidate {
				r.campaign(campaignElection)
			} else {
				r.becomeLeader()
				r.bcastAppend()
			}
		case voteLost:
			r.becomeFollower(r.Term, None)
		}
	}
	return nil
}

func stepFollower(r *raft, m Message) error {
	switch m.Type {
	case MsgProp:
		// Client proposals are forwarded to the leader at the application
		// layer (with authentication context), not through Raft.
		return ErrProposalDropped
	case MsgApp:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleAppendEntries(m)
	case MsgHeartbeat:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleHeartbeat(m)
	case MsgSnap:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleSnapshot(m)
	case MsgTransferLeader:
		if r.lead == None {
			return nil
		}
		m.To = r.lead
		r.send(m)
	case MsgTimeoutNow:
		r.logger.Infof("raft %d [term %d] received MsgTimeoutNow from %d and starts an election to get leadership", r.id, r.Term, m.From)
		r.hup(campaignTransfer)
	case MsgReadIndex:
		if r.lead == None {
			return ErrProposalDropped
		}
		m.To = r.lead
		r.send(m)
	case MsgReadIndexResp:
		r.readStates = append(r.readStates, ReadState{Index: m.Index, RequestCtx: m.Context})
	}
	return nil
}

func (r *raft) handleAppendEntries(m Message) {
	if m.Index < r.raftLog.committed {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.raftLog.committed})
		return
	}
	if mlastIndex, ok := r.raftLog.maybeAppend(m.Index, m.LogTerm, m.Commit, m.Entries...); ok {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: mlastIndex})
		return
	}
	// Reject with a hint so the leader can skip a whole conflicting term.
	hintIndex := min(m.Index, r.raftLog.lastIndex())
	hintIndex, hintTerm := r.raftLog.findConflictByTerm(hintIndex, m.LogTerm)
	r.send(Message{
		To: m.From, Type: MsgAppResp, Index: m.Index, Reject: true,
		RejectHint: hintIndex, LogTerm: hintTerm,
	})
}

func (r *raft) handleHeartbeat(m Message) {
	r.raftLog.commitTo(m.Commit)
	r.send(Message{To: m.From, Type: MsgHeartbeatResp, Context: m.Context})
}

func (r *raft) handleSnapshot(m Message) {
	if m.Snapshot == nil {
		return
	}
	s := Snapshot{Meta: *m.Snapshot}
	if r.restore(s) {
		r.logger.Infof("raft %d: restored snapshot [index: %d, term: %d]", r.id, s.Meta.Index, s.Meta.Term)
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.raftLog.lastIndex()})
	} else {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.raftLog.committed})
	}
}

func (r *raft) restore(s Snapshot) bool {
	if s.Meta.Index <= r.raftLog.committed {
		return false
	}
	if r.state != StateFollower {
		r.logger.Warnf("raft %d attempted to restore snapshot as %s; should never happen", r.id, r.state)
		r.becomeFollower(r.Term+1, None)
		return false
	}
	if r.raftLog.matchTerm(s.Meta.Index, s.Meta.Term) {
		// We already have the entries: fast-forward the commit index.
		r.raftLog.commitTo(s.Meta.Index)
		return false
	}
	r.raftLog.restore(s)
	return true
}

func (r *raft) promotable() bool {
	_, ok := r.prs[r.id]
	return ok && !r.raftLog.hasPendingSnapshot()
}

func (r *raft) loadState(state HardState) {
	if state.Commit > r.raftLog.lastIndex() {
		r.logger.Panicf("raft %d state.commit %d is out of range [%d, %d]", r.id, state.Commit, r.raftLog.committed, r.raftLog.lastIndex())
	}
	// A snapshot may already imply a higher commit index than the stored
	// hard state; never move the commit index backwards.
	r.raftLog.committed = max(r.raftLog.committed, state.Commit)
	r.Term = state.Term
	r.Vote = state.Vote
}

func (r *raft) pastElectionTimeout() bool {
	return r.electionElapsed >= r.randomizedElectionTimeout
}

func (r *raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + r.rand.Intn(r.electionTimeout)
}

func (l *raftLog) hasPendingSnapshot() bool {
	return l.unstable.snapshot != nil && !l.unstable.snapshot.IsEmpty()
}
