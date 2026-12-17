package transport

import (
	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
	"github.com/mahmoud-rhayel/aegiskv/internal/raft"
)

func toProto(m raft.Message) *aegisv1.RaftMessage {
	pm := &aegisv1.RaftMessage{
		Type: uint32(m.Type), To: m.To, From: m.From, Term: m.Term, LogTerm: m.LogTerm,
		Index: m.Index, Commit: m.Commit, Reject: m.Reject, RejectHint: m.RejectHint, Context: m.Context,
	}
	if len(m.Entries) > 0 {
		pm.Entries = make([]*aegisv1.Entry, len(m.Entries))
		for i, e := range m.Entries {
			pm.Entries[i] = &aegisv1.Entry{Term: e.Term, Index: e.Index, Type: aegisv1.EntryType(e.Type), Data: e.Data}
		}
	}
	if m.Snapshot != nil {
		pm.Snapshot = &aegisv1.SnapshotMeta{Index: m.Snapshot.Index, Term: m.Snapshot.Term, Voters: m.Snapshot.Voters}
	}
	return pm
}

func fromProto(pm *aegisv1.RaftMessage) (raft.Message, bool) {
	mt, ok := messageType(pm.GetType())
	if !ok {
		return raft.Message{}, false
	}
	m := raft.Message{
		Type: mt, To: pm.GetTo(), From: pm.GetFrom(), Term: pm.GetTerm(),
		LogTerm: pm.GetLogTerm(), Index: pm.GetIndex(), Commit: pm.GetCommit(), Reject: pm.GetReject(),
		RejectHint: pm.GetRejectHint(), Context: pm.GetContext(),
	}
	// Local-only message types must never arrive over the network.
	if m.Type.IsLocal() {
		return raft.Message{}, false
	}
	if n := len(pm.GetEntries()); n > 0 {
		m.Entries = make([]raft.Entry, n)
		for i, e := range pm.GetEntries() {
			var et raft.EntryType
			switch e.GetType() {
			case aegisv1.EntryType_ENTRY_TYPE_NORMAL:
				et = raft.EntryNormal
			case aegisv1.EntryType_ENTRY_TYPE_NOOP:
				et = raft.EntryNoop
			default:
				return raft.Message{}, false
			}
			m.Entries[i] = raft.Entry{Term: e.GetTerm(), Index: e.GetIndex(), Type: et, Data: e.GetData()}
		}
	}
	if s := pm.GetSnapshot(); s != nil {
		m.Snapshot = &raft.SnapshotMeta{Index: s.GetIndex(), Term: s.GetTerm(), Voters: s.GetVoters()}
	}
	return m, true
}

// messageType maps a wire value to a known message type without a narrowing
// conversion, rejecting anything out of range.
func messageType(v uint32) (raft.MessageType, bool) {
	for t := raft.MessageType(0); t <= raft.MsgTimeoutNow; t++ {
		if uint32(t) == v {
			return t, true
		}
	}
	return 0, false
}

// Category groups message types for telemetry and visualisation.
func Category(t raft.MessageType) string {
	switch t {
	case raft.MsgHeartbeat, raft.MsgHeartbeatResp:
		return "heartbeat"
	case raft.MsgApp, raft.MsgAppResp:
		return "append"
	case raft.MsgVote, raft.MsgVoteResp, raft.MsgPreVote, raft.MsgPreVoteResp:
		return "vote"
	case raft.MsgSnap:
		return "snapshot"
	default:
		return "other"
	}
}
