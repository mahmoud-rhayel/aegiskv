// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm", 2014) as a
// deterministic state machine.
//
// The core performs no I/O, spawns no goroutines and reads no clocks: it is
// driven entirely by Tick (logical time), Step (incoming messages) and
// Propose/ReadIndex (client requests), and it emits its effects as a Ready
// batch (entries and hard state to persist, messages to send, committed
// entries to apply). This makes every scenario reproducible from a seed and
// lets the test-suite explore partitions, crashes and message loss
// exhaustively without timing flakiness.
//
// Beyond the basic algorithm the implementation includes the production
// extensions described in Ongaro's thesis:
//
//   - PreVote (§9.6): a node first checks it could win before incrementing
//     its term, so a partitioned node cannot disrupt a healthy cluster when it
//     rejoins.
//   - CheckQuorum (§6.2): a leader that cannot reach a quorum for an election
//     timeout steps down, and followers that recently heard from a leader
//     ignore vote requests (leader stickiness).
//   - ReadIndex (§6.4): linearizable reads without writing to the log.
//   - Leadership transfer (§3.10) for graceful shutdown.
//   - Log compaction and InstallSnapshot (§5) with flow control.
//   - Fast log backtracking using conflict term hints.
package raft

import (
	"errors"
	"fmt"
)

// None is a placeholder node id used when there is no leader or vote.
const None uint64 = 0

// StateType is the role of a node.
type StateType uint8

// Node roles.
const (
	StateFollower StateType = iota
	StatePreCandidate
	StateCandidate
	StateLeader
)

func (s StateType) String() string {
	switch s {
	case StateFollower:
		return "follower"
	case StatePreCandidate:
		return "pre-candidate"
	case StateCandidate:
		return "candidate"
	case StateLeader:
		return "leader"
	default:
		return fmt.Sprintf("state(%d)", uint8(s))
	}
}

// EntryType distinguishes client commands from internal entries.
type EntryType uint8

// Entry kinds.
const (
	EntryNormal EntryType = iota
	EntryNoop             // appended by a new leader to commit entries from earlier terms
)

// Entry is a log entry.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

func (e Entry) size() uint64 { return uint64(len(e.Data)) + 24 }

// HardState is the state that must be persisted before messages are sent.
type HardState struct {
	Term   uint64
	Vote   uint64
	Commit uint64
}

// IsEmpty reports whether h is the zero value.
func (h HardState) IsEmpty() bool { return h == HardState{} }

// SnapshotMeta identifies a snapshot.
type SnapshotMeta struct {
	Index  uint64
	Term   uint64
	Voters []uint64
}

// Snapshot is a state-machine snapshot. Its payload lives outside the core
// (in a file managed by the state machine); the core only tracks metadata.
type Snapshot struct {
	Meta SnapshotMeta
}

// IsEmpty reports whether the snapshot carries no position.
func (s Snapshot) IsEmpty() bool { return s.Meta.Index == 0 }

// MessageType enumerates Raft messages. Local messages never leave a node.
type MessageType uint8

// Message types.
const (
	MsgHup            MessageType = iota // local: start an election
	MsgBeat                              // local: leader should broadcast heartbeats
	MsgProp                              // local: propose entries
	MsgApp                               // append entries
	MsgAppResp                           // append entries response
	MsgVote                              // request vote
	MsgVoteResp                          // vote response
	MsgPreVote                           // pre-vote request
	MsgPreVoteResp                       // pre-vote response
	MsgSnap                              // install snapshot
	MsgSnapStatus                        // local: result of sending a snapshot
	MsgHeartbeat                         // heartbeat
	MsgHeartbeatResp                     // heartbeat response
	MsgReadIndex                         // read index request
	MsgReadIndexResp                     // read index response
	MsgUnreachable                       // local: peer could not be reached
	MsgTransferLeader                    // request leadership transfer
	MsgTimeoutNow                        // tell a follower to campaign immediately
)

var msgNames = [...]string{
	"MsgHup", "MsgBeat", "MsgProp", "MsgApp", "MsgAppResp", "MsgVote", "MsgVoteResp",
	"MsgPreVote", "MsgPreVoteResp", "MsgSnap", "MsgSnapStatus", "MsgHeartbeat",
	"MsgHeartbeatResp", "MsgReadIndex", "MsgReadIndexResp", "MsgUnreachable",
	"MsgTransferLeader", "MsgTimeoutNow",
}

func (t MessageType) String() string {
	if int(t) < len(msgNames) {
		return msgNames[t]
	}
	return fmt.Sprintf("MessageType(%d)", uint8(t))
}

// IsLocal reports whether a message type is node-local.
func (t MessageType) IsLocal() bool {
	switch t {
	case MsgHup, MsgBeat, MsgProp, MsgSnapStatus, MsgUnreachable:
		return true
	}
	return false
}

// Message is the unit of communication between Raft nodes.
type Message struct {
	Type       MessageType
	To         uint64
	From       uint64
	Term       uint64
	LogTerm    uint64
	Index      uint64
	Entries    []Entry
	Commit     uint64
	Snapshot   *SnapshotMeta
	Reject     bool
	RejectHint uint64
	Context    []byte
}

func (m Message) String() string {
	return fmt.Sprintf("%s %d->%d term=%d logterm=%d index=%d commit=%d entries=%d reject=%v",
		m.Type, m.From, m.To, m.Term, m.LogTerm, m.Index, m.Commit, len(m.Entries), m.Reject)
}

// ReadState is a confirmed read index: once the state machine has applied
// Index, a read identified by RequestCtx is linearizable.
type ReadState struct {
	Index      uint64
	RequestCtx []byte
}

// SoftState is volatile state that need not be persisted.
type SoftState struct {
	Lead  uint64
	State StateType
}

// Ready bundles everything the application must do after the core advanced:
//
//  1. persist HardState, Snapshot and Entries (fsync if MustSync);
//  2. send Messages;
//  3. apply Snapshot (if any) and then CommittedEntries to the state machine;
//  4. serve ReadStates once their index is applied;
//  5. call Advance.
type Ready struct {
	*SoftState
	HardState        HardState
	Snapshot         Snapshot
	Entries          []Entry
	CommittedEntries []Entry
	Messages         []Message
	ReadStates       []ReadState
	MustSync         bool
}

// Errors returned by the core.
var (
	ErrProposalDropped                = errors.New("raft: proposal dropped")
	ErrStepLocalMsg                   = errors.New("raft: cannot step raft local message")
	ErrStepPeerNotFound               = errors.New("raft: cannot step as peer not found")
	ErrCompacted                      = errors.New("raft: requested index is unavailable due to compaction")
	ErrUnavailable                    = errors.New("raft: requested entry at index is unavailable")
	ErrSnapOutOfDate                  = errors.New("raft: requested index is older than the existing snapshot")
	ErrSnapshotTemporarilyUnavailable = errors.New("raft: snapshot is temporarily unavailable")
)

// Logger is the logging interface used by the core.
type Logger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Panicf(format string, args ...any)
}

type discardLogger struct{}

func (discardLogger) Debugf(string, ...any) {}
func (discardLogger) Infof(string, ...any)  {}
func (discardLogger) Warnf(string, ...any)  {}
func (discardLogger) Panicf(format string, args ...any) {
	panic(fmt.Sprintf(format, args...))
}
