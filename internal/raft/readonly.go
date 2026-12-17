package raft

// readIndexStatus tracks a pending ReadIndex request on the leader.
type readIndexStatus struct {
	req   Message
	index uint64
	acks  map[uint64]bool
}

// readOnly implements the ReadIndex protocol (§6.4): the leader records its
// commit index for a read, confirms it is still leader by collecting
// heartbeat acknowledgements from a quorum, and only then releases the read.
type readOnly struct {
	pending map[string]*readIndexStatus
	queue   []string
}

func newReadOnly() *readOnly {
	return &readOnly{pending: map[string]*readIndexStatus{}}
}

func (ro *readOnly) addRequest(index uint64, m Message) {
	ctx := string(m.Context)
	if _, ok := ro.pending[ctx]; ok {
		return
	}
	ro.pending[ctx] = &readIndexStatus{index: index, req: m, acks: map[uint64]bool{}}
	ro.queue = append(ro.queue, ctx)
}

func (ro *readOnly) recvAck(id uint64, context []byte) map[uint64]bool {
	rs, ok := ro.pending[string(context)]
	if !ok {
		return nil
	}
	rs.acks[id] = true
	return rs.acks
}

// advance releases every request up to and including the one identified by
// m.Context: a quorum acknowledgement of a later heartbeat also confirms
// leadership for every earlier pending read.
func (ro *readOnly) advance(m Message) []*readIndexStatus {
	ctx := string(m.Context)
	var rss []*readIndexStatus
	found := false
	i := 0
	for _, okctx := range ro.queue {
		i++
		rs, ok := ro.pending[okctx]
		if !ok {
			panic("cannot find corresponding read state from pending map")
		}
		rss = append(rss, rs)
		if okctx == ctx {
			found = true
			break
		}
	}
	if found {
		ro.queue = ro.queue[i:]
		for _, rs := range rss {
			delete(ro.pending, string(rs.req.Context))
		}
		return rss
	}
	return nil
}

func (ro *readOnly) lastPendingRequestCtx() string {
	if len(ro.queue) == 0 {
		return ""
	}
	return ro.queue[len(ro.queue)-1]
}
