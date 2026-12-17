package transport

import (
	"math/rand"
	"sort"
	"sync"
	"time"
)

// Faults is a fault injector used by the chaos-engineering features. It is
// consulted for every outbound and inbound peer message, so partitions are
// enforced symmetrically when the same rules are applied on both sides.
type Faults struct {
	mu       sync.RWMutex
	blocked  map[uint64]bool
	latency  time.Duration
	jitter   time.Duration
	dropRate float64
	isolated bool
	rng      *rand.Rand
}

// FaultState is a serialisable view of the injector.
type FaultState struct {
	BlockedPeers []uint64 `json:"blocked_peers"`
	LatencyMs    int64    `json:"latency_ms"`
	JitterMs     int64    `json:"jitter_ms"`
	DropRate     float64  `json:"drop_rate"`
	Isolated     bool     `json:"isolated"`
}

// NewFaults returns an injector with no faults.
func NewFaults() *Faults {
	return &Faults{blocked: map[uint64]bool{}, rng: rand.New(rand.NewSource(time.Now().UnixNano()))} // #nosec G404 -- fault injection, not security
}

// Set replaces the fault configuration.
func (f *Faults) Set(s FaultState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blocked = map[uint64]bool{}
	for _, id := range s.BlockedPeers {
		f.blocked[id] = true
	}
	f.latency = time.Duration(max(s.LatencyMs, 0)) * time.Millisecond
	f.jitter = time.Duration(max(s.JitterMs, 0)) * time.Millisecond
	f.dropRate = min(max(s.DropRate, 0), 1)
	f.isolated = s.Isolated
}

// SetIsolated cuts (or restores) all peer traffic; used to emulate a crash.
func (f *Faults) SetIsolated(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.isolated = v
}

// Heal clears every fault.
func (f *Faults) Heal() { f.Set(FaultState{}) }

// State returns the current configuration.
func (f *Faults) State() FaultState {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s := FaultState{
		LatencyMs: f.latency.Milliseconds(), JitterMs: f.jitter.Milliseconds(),
		DropRate: f.dropRate, Isolated: f.isolated, BlockedPeers: []uint64{},
	}
	for id := range f.blocked {
		s.BlockedPeers = append(s.BlockedPeers, id)
	}
	sort.Slice(s.BlockedPeers, func(i, j int) bool { return s.BlockedPeers[i] < s.BlockedPeers[j] })
	return s
}

// Drop reports whether a message exchanged with peer should be discarded.
func (f *Faults) Drop(peer uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.isolated || f.blocked[peer] {
		return true
	}
	return f.dropRate > 0 && f.rng.Float64() < f.dropRate
}

// Delay returns the artificial one-way latency to apply.
func (f *Faults) Delay() time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.latency
	if f.jitter > 0 {
		d += time.Duration(f.rng.Int63n(int64(f.jitter)))
	}
	return d
}

// Blocked reports whether traffic with peer is partitioned away (used for
// inbound traffic, where probabilistic drops are not applied a second time).
func (f *Faults) Blocked(peer uint64) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.isolated || f.blocked[peer]
}
