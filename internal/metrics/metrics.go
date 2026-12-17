// Package metrics exposes Prometheus metrics for one AegisKV node.
package metrics

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/mahmoud-rhayel/aegiskv/internal/node"
	"github.com/mahmoud-rhayel/aegiskv/internal/transport"
)

const ns = "aegis"

// Source provides live replica state for scrape-time gauges.
type Source interface {
	// Snapshot returns the current status, transport stats and whether the
	// replica is up. ok=false means it is down (e.g. chaos crash).
	Snapshot() (st node.Status, peers map[uint64]transport.PeerStats, up bool)
}

// Metrics bundles the node's instruments.
type Metrics struct {
	Registry *prometheus.Registry

	Requests        *prometheus.CounterVec
	RequestDuration *prometheus.HistogramVec
	AuthFailures    *prometheus.CounterVec
	RateLimited     *prometheus.CounterVec
	Panics          prometheus.Counter
	Proposals       *prometheus.CounterVec
	FsyncDuration   prometheus.Histogram
	ApplyDuration   prometheus.Histogram
	AppliedEntries  prometheus.Counter
	Snapshots       prometheus.Histogram
	LeaderChanges   prometheus.Counter
	ChaosActions    *prometheus.CounterVec
}

var latencyBuckets = []float64{
	0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5,
}

// New creates a registry with Go/process collectors and node instruments.
func New(nodeID uint64, src Source) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := &Metrics{
		Registry: reg,
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "requests_total", Help: "Client API requests by API, method and status code.",
		}, []string{"api", "method", "code"}),
		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Name: "request_duration_seconds", Help: "Client API request latency.", Buckets: latencyBuckets,
		}, []string{"api", "method"}),
		AuthFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "auth_failures_total", Help: "Rejected requests by reason.",
		}, []string{"reason"}),
		RateLimited: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "rate_limited_total", Help: "Requests rejected by the rate limiter.",
		}, []string{"api"}),
		Panics: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Name: "recovered_panics_total", Help: "Panics recovered in request handlers.",
		}),
		Proposals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: "raft", Name: "proposals_total", Help: "Local Raft proposals by outcome.",
		}, []string{"result"}),
		FsyncDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: ns, Subsystem: "wal", Name: "fsync_duration_seconds", Help: "WAL fsync latency.", Buckets: latencyBuckets,
		}),
		ApplyDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: ns, Subsystem: "fsm", Name: "apply_duration_seconds", Help: "Time to apply a batch of committed entries.", Buckets: latencyBuckets,
		}),
		AppliedEntries: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Subsystem: "fsm", Name: "applied_entries_total", Help: "Committed entries applied to the state machine.",
		}),
		Snapshots: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: ns, Subsystem: "raft", Name: "snapshot_duration_seconds", Help: "Snapshot creation time.",
			Buckets: prometheus.ExponentialBuckets(0.01, 2, 12),
		}),
		LeaderChanges: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Subsystem: "raft", Name: "leader_changes_total", Help: "Observed leader changes.",
		}),
		ChaosActions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "chaos_actions_total", Help: "Chaos actions executed on this node.",
		}, []string{"action"}),
	}
	reg.MustRegister(m.Requests, m.RequestDuration, m.AuthFailures, m.RateLimited, m.Panics, m.Proposals,
		m.FsyncDuration, m.ApplyDuration, m.AppliedEntries, m.Snapshots, m.LeaderChanges, m.ChaosActions,
		&stateCollector{src: src, nodeID: strconv.FormatUint(nodeID, 10)})
	return m
}

// Hooks returns node hooks wired to these instruments.
func (m *Metrics) Hooks() node.Hooks {
	return node.Hooks{
		OnFsync: func(d time.Duration) { m.FsyncDuration.Observe(d.Seconds()) },
		OnApply: func(n int, d time.Duration) {
			m.ApplyDuration.Observe(d.Seconds())
			m.AppliedEntries.Add(float64(n))
		},
		OnLeaderChange: func(uint64) { m.LeaderChanges.Inc() },
		OnSnapshot:     func(_ uint64, d time.Duration) { m.Snapshots.Observe(d.Seconds()) },
		OnProposal: func(ok bool) {
			if ok {
				m.Proposals.WithLabelValues("committed").Inc()
			} else {
				m.Proposals.WithLabelValues("failed").Inc()
			}
		},
	}
}

var (
	descUp        = prometheus.NewDesc(ns+"_node_up", "1 when the replica is running, 0 when it is down.", nil, nil)
	descTerm      = prometheus.NewDesc(ns+"_raft_term", "Current Raft term.", nil, nil)
	descLeader    = prometheus.NewDesc(ns+"_raft_is_leader", "1 when this node is the leader.", nil, nil)
	descLeaderID  = prometheus.NewDesc(ns+"_raft_leader_id", "Id of the leader this node follows (0 if none).", nil, nil)
	descRole      = prometheus.NewDesc(ns+"_raft_role", "Current role (1 for the active role).", []string{"role"}, nil)
	descCommit    = prometheus.NewDesc(ns+"_raft_commit_index", "Highest committed log index.", nil, nil)
	descApplied   = prometheus.NewDesc(ns+"_raft_applied_index", "Highest applied log index.", nil, nil)
	descFirst     = prometheus.NewDesc(ns+"_raft_first_index", "First index retained in the log.", nil, nil)
	descLast      = prometheus.NewDesc(ns+"_raft_last_index", "Last index in the log.", nil, nil)
	descSnap      = prometheus.NewDesc(ns+"_raft_snapshot_index", "Index of the latest snapshot.", nil, nil)
	descKeys      = prometheus.NewDesc(ns+"_storage_keys", "Live keys in the state machine.", nil, nil)
	descDataBytes = prometheus.NewDesc(ns+"_storage_data_bytes", "Bytes used by Bitcask data files.", nil, nil)
	descWALBytes  = prometheus.NewDesc(ns+"_wal_bytes", "Bytes used by the Raft WAL.", nil, nil)
	descMatch     = prometheus.NewDesc(ns+"_raft_peer_match_index", "Leader's match index per follower.", []string{"peer"}, nil)
	descLag       = prometheus.NewDesc(ns+"_raft_peer_lag_entries", "Entries a follower is behind the leader's commit.", []string{"peer"}, nil)
	descSent      = prometheus.NewDesc(ns+"_transport_messages_sent_total", "Raft messages sent.", []string{"peer", "type"}, nil)
	descRecv      = prometheus.NewDesc(ns+"_transport_messages_received_total", "Raft messages received.", []string{"peer", "type"}, nil)
	descDropped   = prometheus.NewDesc(ns+"_transport_messages_dropped_total", "Raft messages dropped (faults, overload).", []string{"peer"}, nil)
	descConnected = prometheus.NewDesc(ns+"_transport_peer_connected", "1 when the outbound stream to the peer is up.", []string{"peer"}, nil)
)

type stateCollector struct {
	src    Source
	nodeID string
}

func (c *stateCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descUp, descTerm, descLeader, descLeaderID, descRole, descCommit, descApplied,
		descFirst, descLast, descSnap, descKeys, descDataBytes, descWALBytes, descMatch, descLag, descSent, descRecv,
		descDropped, descConnected} {
		ch <- d
	}
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func (c *stateCollector) Collect(ch chan<- prometheus.Metric) {
	st, peers, up := c.src.Snapshot()
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	counter := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v, labels...)
	}
	gauge(descUp, b2f(up))
	role := st.Role
	if !up {
		role = "down"
	}
	for _, r := range []string{"follower", "pre-candidate", "candidate", "leader", "down"} {
		gauge(descRole, b2f(role == r), r)
	}
	if !up {
		return
	}
	gauge(descTerm, float64(st.Term))
	gauge(descLeader, b2f(st.Role == "leader"))
	gauge(descLeaderID, float64(st.Lead))
	gauge(descCommit, float64(st.Commit))
	gauge(descApplied, float64(st.Applied))
	gauge(descFirst, float64(st.FirstIndex))
	gauge(descLast, float64(st.LastIndex))
	gauge(descSnap, float64(st.SnapshotIndex))
	gauge(descKeys, float64(st.Keys))
	gauge(descDataBytes, float64(st.DataBytes))
	gauge(descWALBytes, float64(st.WALBytes))
	for _, p := range st.Progress {
		id := strconv.FormatUint(p.ID, 10)
		gauge(descMatch, float64(p.Match), id)
		lag := 0.0
		if st.Commit > p.Match {
			lag = float64(st.Commit - p.Match)
		}
		gauge(descLag, lag, id)
	}
	for peer, ps := range peers {
		id := strconv.FormatUint(peer, 10)
		for typ, v := range ps.Sent {
			counter(descSent, float64(v), id, typ)
		}
		for typ, v := range ps.Received {
			counter(descRecv, float64(v), id, typ)
		}
		counter(descDropped, float64(ps.Dropped), id)
		gauge(descConnected, b2f(ps.Connected), id)
	}
}
