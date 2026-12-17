package raft

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"testing"
)

// simNode is one replica in the deterministic simulation. Its MemoryStorage
// models durable state: everything written to it survives a crash, while the
// RawNode (volatile state) is rebuilt on restart.
type simNode struct {
	id      uint64
	storage *MemoryStorage
	rn      *RawNode
	applied [][]byte // state machine: ordered applied commands (durable)
	down    bool
	reads   map[string]uint64 // confirmed read index per request
}

type inflight struct {
	deliverAt int
	m         Message
}

// sim is a seeded, single-threaded cluster with a hostile network.
type sim struct {
	t         *testing.T
	rng       *rand.Rand
	nodes     map[uint64]*simNode
	ids       []uint64
	now       int
	queue     []inflight
	blocked   map[[2]uint64]bool
	dropRate  float64
	maxDelay  int
	leaders   map[uint64]uint64 // term -> leader (election safety)
	committed map[uint64][]byte // index -> command (state machine safety)
	snapEvery int
}

func newSim(t *testing.T, seed int64, n int) *sim {
	s := &sim{
		t: t, rng: rand.New(rand.NewSource(seed)), nodes: map[uint64]*simNode{},
		blocked: map[[2]uint64]bool{}, leaders: map[uint64]uint64{}, committed: map[uint64][]byte{},
		maxDelay: 1, snapEvery: 0,
	}
	for i := 1; i <= n; i++ {
		s.ids = append(s.ids, uint64(i))
	}
	for _, id := range s.ids {
		nd := &simNode{id: id, storage: NewMemoryStorage(s.ids), reads: map[string]uint64{}}
		s.nodes[id] = nd
		s.start(nd)
	}
	return s
}

func (s *sim) start(nd *simNode) {
	rn, err := NewRawNode(&Config{
		ID: nd.id, ElectionTick: 10, HeartbeatTick: 1, Storage: nd.storage,
		Applied: s.appliedIndex(nd), MaxInflightMsgs: 64, MaxSizePerMsg: 4096,
		PreVote: true, CheckQuorum: true, Rand: rand.New(rand.NewSource(s.rng.Int63())),
	})
	if err != nil {
		s.t.Fatalf("start node %d: %v", nd.id, err)
	}
	nd.rn = rn
	nd.down = false
}

// appliedIndex derives the applied index from the durable state machine.
func (s *sim) appliedIndex(nd *simNode) uint64 {
	snap, _ := nd.storage.Snapshot()
	base := snap.Meta.Index
	if base > uint64(len(nd.applied)) {
		return base
	}
	return uint64(len(nd.applied))
}

func (s *sim) crash(id uint64) {
	nd := s.nodes[id]
	nd.down = true
	nd.rn = nil
	nd.reads = map[string]uint64{}
}

func (s *sim) restart(id uint64) { s.start(s.nodes[id]) }

func (s *sim) partition(groups ...[]uint64) {
	s.blocked = map[[2]uint64]bool{}
	group := map[uint64]int{}
	for gi, g := range groups {
		for _, id := range g {
			group[id] = gi
		}
	}
	for _, a := range s.ids {
		for _, b := range s.ids {
			if group[a] != group[b] {
				s.blocked[[2]uint64{a, b}] = true
			}
		}
	}
}

func (s *sim) heal() { s.blocked = map[[2]uint64]bool{} }

func (s *sim) send(m Message) {
	if s.blocked[[2]uint64{m.From, m.To}] {
		return
	}
	if s.dropRate > 0 && s.rng.Float64() < s.dropRate {
		return
	}
	delay := 1
	if s.maxDelay > 1 {
		delay = 1 + s.rng.Intn(s.maxDelay)
	}
	s.queue = append(s.queue, inflight{deliverAt: s.now + delay, m: m})
}

// process drains a node's Ready following the persistence contract.
func (s *sim) process(nd *simNode) {
	for nd.rn != nil && nd.rn.HasReady() {
		rd := nd.rn.Ready()
		if rd.SoftState != nil && rd.SoftState.State == StateLeader {
			term := nd.rn.raft.Term
			if prev, ok := s.leaders[term]; ok && prev != nd.id {
				s.t.Fatalf("ELECTION SAFETY VIOLATED: term %d has leaders %d and %d", term, prev, nd.id)
			}
			s.leaders[term] = nd.id
		}
		// 1. Persist snapshot, hard state and entries.
		if !rd.Snapshot.IsEmpty() {
			if err := nd.storage.ApplySnapshot(rd.Snapshot); err != nil {
				s.t.Fatalf("apply snapshot: %v", err)
			}
			// Install the state machine image the leader sent.
			img := s.snapshotImage(rd.Snapshot.Meta.Index)
			nd.applied = append([][]byte(nil), img...)
		}
		if !rd.HardState.IsEmpty() {
			nd.storage.SetHardState(rd.HardState)
		}
		if err := nd.storage.Append(rd.Entries); err != nil {
			s.t.Fatalf("append: %v", err)
		}
		// 2. Send messages.
		for _, m := range rd.Messages {
			s.send(m)
		}
		// 3. Apply committed entries.
		for _, e := range rd.CommittedEntries {
			if e.Index != uint64(len(nd.applied))+1 {
				s.t.Fatalf("node %d applying index %d but state machine is at %d", nd.id, e.Index, len(nd.applied))
			}
			nd.applied = append(nd.applied, e.Data)
			if prev, ok := s.committed[e.Index]; ok {
				if !bytes.Equal(prev, e.Data) {
					s.t.Fatalf("STATE MACHINE SAFETY VIOLATED at index %d: %q vs %q", e.Index, prev, e.Data)
				}
			} else {
				s.committed[e.Index] = append([]byte(nil), e.Data...)
			}
		}
		for _, rs := range rd.ReadStates {
			nd.reads[string(rs.RequestCtx)] = rs.Index
		}
		nd.rn.Advance(rd)
		// Periodic log compaction forces snapshot installs for laggards.
		if s.snapEvery > 0 {
			applied := uint64(len(nd.applied))
			snap, _ := nd.storage.Snapshot()
			if applied >= snap.Meta.Index+uint64(s.snapEvery) {
				if _, err := nd.storage.CreateSnapshot(applied); err == nil {
					_ = nd.storage.Compact(applied)
				}
			}
		}
	}
}

// snapshotImage reconstructs the state machine at index from committed data.
func (s *sim) snapshotImage(index uint64) [][]byte {
	img := make([][]byte, index)
	for i := uint64(1); i <= index; i++ {
		d, ok := s.committed[i]
		if !ok {
			s.t.Fatalf("snapshot at %d references uncommitted index %d", index, i)
		}
		img[i-1] = d
	}
	return img
}

func (s *sim) tick() {
	s.now++
	for _, id := range s.ids {
		if nd := s.nodes[id]; !nd.down {
			nd.rn.Tick()
		}
	}
	s.deliver()
	for _, id := range s.ids {
		if nd := s.nodes[id]; !nd.down {
			s.process(nd)
		}
	}
}

func (s *sim) deliver() {
	// Deliver due messages in a seeded shuffled order to model reordering.
	var due, later []inflight
	for _, in := range s.queue {
		if in.deliverAt <= s.now {
			due = append(due, in)
		} else {
			later = append(later, in)
		}
	}
	s.queue = later
	s.rng.Shuffle(len(due), func(i, j int) { due[i], due[j] = due[j], due[i] })
	for _, in := range due {
		nd := s.nodes[in.m.To]
		if nd.down || s.blocked[[2]uint64{in.m.From, in.m.To}] {
			continue
		}
		if err := nd.rn.Step(in.m); err != nil && err != ErrProposalDropped {
			s.t.Fatalf("step %v: %v", in.m, err)
		}
		s.process(nd)
	}
	// Snapshot transfers complete instantly in the simulation: report them
	// as finished for every follower in snapshot state.
	for _, id := range s.ids {
		nd := s.nodes[id]
		if nd.down || nd.rn.raft.state != StateLeader {
			continue
		}
		for pid, pr := range nd.rn.raft.prs {
			if pr.State == ProgressSnapshot {
				nd.rn.ReportSnapshot(pid, false)
			}
		}
		s.process(nd)
	}
}

func (s *sim) leader() (uint64, bool) {
	var best uint64
	var bestTerm uint64
	for _, id := range s.ids {
		nd := s.nodes[id]
		if nd.down || nd.rn.raft.state != StateLeader {
			continue
		}
		if nd.rn.raft.Term >= bestTerm {
			best, bestTerm = id, nd.rn.raft.Term
		}
	}
	return best, best != 0
}

func (s *sim) propose(data []byte) bool {
	id, ok := s.leader()
	if !ok {
		return false
	}
	_, _, err := s.nodes[id].rn.Propose(data)
	if err != nil {
		return false
	}
	s.process(s.nodes[id])
	return true
}

func (s *sim) runUntil(maxTicks int, cond func() bool) bool {
	for i := 0; i < maxTicks; i++ {
		if cond() {
			return true
		}
		s.tick()
	}
	return cond()
}

// converged reports whether all live nodes applied the same log of length >= n.
func (s *sim) converged(n int) bool {
	var ref [][]byte
	for _, id := range s.ids {
		nd := s.nodes[id]
		if nd.down {
			continue
		}
		if len(nd.applied) < n {
			return false
		}
		if ref == nil {
			ref = nd.applied
			continue
		}
		if len(nd.applied) != len(ref) {
			return false
		}
	}
	return true
}

func countPayload(nd *simNode) int {
	n := 0
	for _, d := range nd.applied {
		if len(d) > 0 {
			n++
		}
	}
	return n
}

func TestSimSingleNodeCommits(t *testing.T) {
	s := newSim(t, 1, 1)
	if !s.runUntil(50, func() bool { _, ok := s.leader(); return ok }) {
		t.Fatal("single node never became leader")
	}
	for i := 0; i < 10; i++ {
		if !s.propose([]byte(fmt.Sprintf("cmd-%d", i))) {
			t.Fatal("proposal rejected")
		}
	}
	s.runUntil(10, func() bool { return countPayload(s.nodes[1]) == 10 })
	if countPayload(s.nodes[1]) != 10 {
		t.Fatalf("applied %d commands", countPayload(s.nodes[1]))
	}
}

func TestSimElectionAndReplication(t *testing.T) {
	for _, n := range []int{3, 5} {
		t.Run(fmt.Sprintf("nodes=%d", n), func(t *testing.T) {
			s := newSim(t, 42, n)
			if !s.runUntil(200, func() bool { _, ok := s.leader(); return ok }) {
				t.Fatal("no leader elected")
			}
			for i := 0; i < 100; i++ {
				s.propose([]byte(fmt.Sprintf("cmd-%d", i)))
				s.tick()
			}
			if !s.runUntil(200, func() bool {
				for _, id := range s.ids {
					if countPayload(s.nodes[id]) != 100 {
						return false
					}
				}
				return true
			}) {
				t.Fatal("cluster did not replicate all commands")
			}
		})
	}
}

// TestSimLeaderCrashFailover kills the leader and verifies a new leader with
// a higher term takes over and every committed entry survives.
func TestSimLeaderCrashFailover(t *testing.T) {
	s := newSim(t, 7, 5)
	s.runUntil(200, func() bool { _, ok := s.leader(); return ok })
	for i := 0; i < 20; i++ {
		s.propose([]byte(fmt.Sprintf("a-%d", i)))
	}
	s.runUntil(100, func() bool { return countPayload(s.nodes[s.ids[0]]) == 20 })
	old, _ := s.leader()
	oldTerm := s.nodes[old].rn.raft.Term
	s.crash(old)
	if !s.runUntil(300, func() bool { id, ok := s.leader(); return ok && id != old }) {
		t.Fatal("no new leader after crash")
	}
	nl, _ := s.leader()
	if s.nodes[nl].rn.raft.Term <= oldTerm {
		t.Fatal("new leader did not advance the term")
	}
	for i := 0; i < 20; i++ {
		s.propose([]byte(fmt.Sprintf("b-%d", i)))
	}
	s.restart(old)
	if !s.runUntil(500, func() bool {
		for _, id := range s.ids {
			if countPayload(s.nodes[id]) != 40 {
				return false
			}
		}
		return true
	}) {
		t.Fatal("restarted node did not catch up")
	}
}

// TestSimPreVotePreventsDisruption isolates a follower for a long time. With
// PreVote it must not inflate its term, so on rejoin the leader is undisturbed.
func TestSimPreVotePreventsDisruption(t *testing.T) {
	s := newSim(t, 9, 5)
	s.runUntil(200, func() bool { _, ok := s.leader(); return ok })
	lead, _ := s.leader()
	term := s.nodes[lead].rn.raft.Term
	var victim uint64
	for _, id := range s.ids {
		if id != lead {
			victim = id
			break
		}
	}
	var others []uint64
	for _, id := range s.ids {
		if id != victim {
			others = append(others, id)
		}
	}
	s.partition([]uint64{victim}, others)
	s.runUntil(500, func() bool { return false })
	if got := s.nodes[victim].rn.raft.Term; got != term {
		t.Fatalf("isolated node inflated its term to %d (leader term %d)", got, term)
	}
	s.heal()
	s.runUntil(100, func() bool { return false })
	if cur, _ := s.leader(); cur != lead || s.nodes[lead].rn.raft.Term != term {
		t.Fatalf("rejoining node disrupted leadership: leader %d term %d", cur, s.nodes[cur].rn.raft.Term)
	}
}

// TestSimCheckQuorumStepDown isolates the leader in a minority; it must step
// down, and the majority must elect a new leader that makes progress.
func TestSimCheckQuorumStepDown(t *testing.T) {
	s := newSim(t, 11, 5)
	s.runUntil(200, func() bool { _, ok := s.leader(); return ok })
	lead, _ := s.leader()
	minority := []uint64{lead}
	var majority []uint64
	for _, id := range s.ids {
		if id != lead {
			if len(minority) < 2 {
				minority = append(minority, id)
			} else {
				majority = append(majority, id)
			}
		}
	}
	s.partition(minority, majority)
	// A write to the old leader can never commit.
	_, _, _ = s.nodes[lead].rn.Propose([]byte("doomed"))
	s.process(s.nodes[lead])
	s.runUntil(300, func() bool { return false })
	if s.nodes[lead].rn.raft.state == StateLeader {
		t.Fatal("isolated leader did not step down (CheckQuorum)")
	}
	newLead, ok := s.leader()
	if !ok || !contains(majority, newLead) {
		t.Fatal("majority did not elect a leader")
	}
	s.propose([]byte("majority-write"))
	s.heal()
	if !s.runUntil(500, func() bool {
		for _, id := range s.ids {
			found := false
			for _, d := range s.nodes[id].applied {
				if string(d) == "doomed" {
					t.Fatal("uncommitted minority write was applied")
				}
				if string(d) == "majority-write" {
					found = true
				}
			}
			if !found {
				return false
			}
		}
		return true
	}) {
		t.Fatal("cluster did not converge after heal")
	}
}

func contains(ids []uint64, id uint64) bool {
	for _, v := range ids {
		if v == id {
			return true
		}
	}
	return false
}

// TestSimReadIndex checks that a read index is only confirmed by a leader
// that holds a quorum, and reflects every write acknowledged before it.
func TestSimReadIndex(t *testing.T) {
	s := newSim(t, 3, 3)
	s.runUntil(200, func() bool { _, ok := s.leader(); return ok })
	lead, _ := s.leader()
	for i := 0; i < 5; i++ {
		s.propose([]byte(fmt.Sprintf("w%d", i)))
	}
	s.runUntil(50, func() bool { return countPayload(s.nodes[lead]) == 5 })
	commit := s.nodes[lead].rn.raft.raftLog.committed
	// Read through a follower: forwarded to the leader.
	var follower uint64
	for _, id := range s.ids {
		if id != lead {
			follower = id
		}
	}
	if err := s.nodes[follower].rn.ReadIndex([]byte("r1")); err != nil {
		t.Fatal(err)
	}
	s.process(s.nodes[follower])
	if !s.runUntil(50, func() bool { _, ok := s.nodes[follower].reads["r1"]; return ok }) {
		t.Fatal("read index never confirmed")
	}
	if got := s.nodes[follower].reads["r1"]; got < commit {
		t.Fatalf("read index %d is behind commit %d", got, commit)
	}
	// An isolated leader cannot confirm reads.
	var rest []uint64
	for _, id := range s.ids {
		if id != lead {
			rest = append(rest, id)
		}
	}
	s.partition([]uint64{lead}, rest)
	_ = s.nodes[lead].rn.ReadIndex([]byte("r2"))
	s.process(s.nodes[lead])
	s.runUntil(30, func() bool { return false })
	if _, ok := s.nodes[lead].reads["r2"]; ok {
		t.Fatal("partitioned leader confirmed a read (stale read possible)")
	}
}

// TestSimLeadershipTransfer moves leadership to a chosen follower.
func TestSimLeadershipTransfer(t *testing.T) {
	s := newSim(t, 5, 3)
	s.runUntil(200, func() bool { _, ok := s.leader(); return ok })
	lead, _ := s.leader()
	target := s.ids[0]
	if target == lead {
		target = s.ids[1]
	}
	s.nodes[lead].rn.TransferLeader(target)
	s.process(s.nodes[lead])
	if !s.runUntil(100, func() bool { id, ok := s.leader(); return ok && id == target }) {
		t.Fatal("leadership was not transferred")
	}
}

// TestSimSnapshotCatchUp compacts logs aggressively so a node that was down
// must be brought back with InstallSnapshot.
func TestSimSnapshotCatchUp(t *testing.T) {
	s := newSim(t, 13, 3)
	s.snapEvery = 10
	s.runUntil(200, func() bool { _, ok := s.leader(); return ok })
	lead, _ := s.leader()
	var lagger uint64
	for _, id := range s.ids {
		if id != lead {
			lagger = id
			break
		}
	}
	s.crash(lagger)
	for i := 0; i < 60; i++ {
		s.propose([]byte(fmt.Sprintf("s%d", i)))
		s.tick()
	}
	s.runUntil(100, func() bool { return countPayload(s.nodes[lead]) == 60 })
	first, _ := s.nodes[lead].storage.FirstIndex()
	if first <= 2 {
		t.Fatal("leader log was not compacted")
	}
	s.restart(lagger)
	if !s.runUntil(500, func() bool { return countPayload(s.nodes[lagger]) == 60 }) {
		t.Fatalf("lagging node did not catch up via snapshot (applied %d)", countPayload(s.nodes[lagger]))
	}
}

// TestSimChaos is a randomized, seeded torture test: random crashes,
// restarts, partitions (including split-brain), message loss, reordering and
// delays, with log compaction. Safety invariants are asserted on every
// applied entry and every election; liveness is asserted after healing.
func TestSimChaos(t *testing.T) {
	seeds := 120
	if testing.Short() {
		seeds = 20
	}
	if v, err := strconv.Atoi(os.Getenv("AEGIS_SIM_SEEDS")); err == nil && v > 0 {
		seeds = v
	}
	for seed := int64(1); seed <= int64(seeds); seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			n := 3 + 2*int(seed%2) // alternate 3 and 5 nodes
			s := newSim(t, seed, n)
			s.snapEvery = 25
			s.maxDelay = 3
			s.dropRate = 0.05
			proposed := 0
			for step := 0; step < 1500; step++ {
				switch r := s.rng.Intn(100); {
				case r < 2:
					id := s.ids[s.rng.Intn(n)]
					down := 0
					for _, nd := range s.nodes {
						if nd.down {
							down++
						}
					}
					if !s.nodes[id].down && down < (n-1)/2 {
						s.crash(id)
					}
				case r < 5:
					for _, id := range s.ids {
						if s.nodes[id].down {
							s.restart(id)
							break
						}
					}
				case r < 7:
					perm := append([]uint64(nil), s.ids...)
					s.rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
					cut := 1 + s.rng.Intn(n-1)
					s.partition(perm[:cut], perm[cut:])
				case r < 10:
					s.heal()
				case r < 40:
					if s.propose([]byte(fmt.Sprintf("seed%d-op%d", seed, proposed))) {
						proposed++
					}
				}
				s.tick()
			}
			// Heal everything: the cluster must converge (liveness).
			s.heal()
			s.dropRate = 0
			for _, id := range s.ids {
				if s.nodes[id].down {
					s.restart(id)
				}
			}
			if !s.runUntil(2000, func() bool { _, ok := s.leader(); return ok }) {
				t.Fatal("no leader after healing")
			}
			// Uncommitted proposals may legitimately be lost when leadership
			// changes, so a client retries until its write is applied.
			finalApplied := func() bool {
				var lens []int
				for _, id := range s.ids {
					nd := s.nodes[id]
					if len(nd.applied) == 0 || string(nd.applied[len(nd.applied)-1]) != "final" {
						return false
					}
					lens = append(lens, len(nd.applied))
				}
				sort.Ints(lens)
				return lens[0] == lens[len(lens)-1]
			}
			ok := false
			for attempt := 0; attempt < 10 && !ok; attempt++ {
				s.runUntil(500, func() bool { _, ok := s.leader(); return ok })
				s.propose([]byte("final"))
				ok = s.runUntil(300, finalApplied)
			}
			if !ok {
				for _, id := range s.ids {
					nd := s.nodes[id]
					t.Logf("node %d applied=%d state=%v term=%d", id, len(nd.applied), nd.rn.raft.state, nd.rn.raft.Term)
				}
				t.Fatal("cluster failed to converge after healing")
			}
			// Every replica holds an identical state machine.
			ref := s.nodes[s.ids[0]].applied
			for _, id := range s.ids[1:] {
				got := s.nodes[id].applied
				for i := range ref {
					if !bytes.Equal(ref[i], got[i]) {
						t.Fatalf("replicas diverge at index %d", i+1)
					}
				}
			}
		})
	}
}
