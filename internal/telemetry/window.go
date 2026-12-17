// Package telemetry keeps a short sliding window of request rates and
// latency quantiles for the live dashboard. Prometheus remains the source
// of truth for long-term metrics; this window answers "what is happening in
// the last few seconds" with zero external dependencies.
package telemetry

import (
	"math"
	"sync"
	"time"
)

// Op kinds tracked by the window.
const (
	OpPut = iota
	OpGet
	OpDelete
	OpScan
	numOps
)

const (
	slots = 8 // one-second slots retained
	// Latency histogram: bucket i covers [base*growth^i, base*growth^(i+1)).
	numBuckets = 96
	baseMicros = 10.0
	growth     = 1.15
)

var opNames = [numOps]string{"put", "get", "delete", "scan"}

type slot struct {
	sec    int64
	ops    [numOps]uint64
	errors uint64
	hist   [numBuckets]uint32
}

// Window aggregates observations into one-second slots.
type Window struct {
	mu    sync.Mutex
	slots [slots]slot
	now   func() time.Time
}

// NewWindow returns an empty window.
func NewWindow() *Window { return &Window{now: time.Now} }

func bucketFor(d time.Duration) int {
	us := float64(d.Microseconds())
	if us <= baseMicros {
		return 0
	}
	b := int(math.Log(us/baseMicros) / math.Log(growth))
	if b >= numBuckets {
		return numBuckets - 1
	}
	return b
}

func bucketUpper(i int) float64 { return baseMicros * math.Pow(growth, float64(i+1)) }

func (w *Window) slotFor(sec int64) *slot {
	s := &w.slots[sec%slots]
	if s.sec != sec {
		*s = slot{sec: sec}
	}
	return s
}

// Observe records one finished operation. Throughput and latency quantiles
// cover successful operations only; failures are counted separately, so a
// burst of fast rejections during an election is reported as errors rather
// than as throughput with an artificially low latency.
func (w *Window) Observe(op int, d time.Duration, err bool) {
	if op < 0 || op >= numOps {
		return
	}
	sec := w.now().Unix()
	w.mu.Lock()
	s := w.slotFor(sec)
	if err {
		s.errors++
	} else {
		s.ops[op]++
		s.hist[bucketFor(d)]++
	}
	w.mu.Unlock()
}

// Snapshot summarises the window.
type Snapshot struct {
	WindowSeconds int `json:"window_seconds"`
	// OpsPerSec and ByOp count successful operations only.
	OpsPerSec    float64            `json:"ops_per_sec"`
	ByOp         map[string]float64 `json:"by_op"`
	ErrorsPerSec float64            `json:"errors_per_sec"`
	P50Ms        float64            `json:"p50_ms"`
	P95Ms        float64            `json:"p95_ms"`
	P99Ms        float64            `json:"p99_ms"`
}

// Snapshot returns rates and quantiles over the last n complete seconds
// (the current, partial second is excluded so rates do not flicker).
func (w *Window) Snapshot(n int) Snapshot {
	if n <= 0 || n >= slots {
		n = slots - 1
	}
	cur := w.now().Unix()
	var ops [numOps]uint64
	var errs uint64
	var hist [numBuckets]uint64
	w.mu.Lock()
	for sec := cur - int64(n); sec < cur; sec++ {
		if sec < 0 {
			continue
		}
		s := &w.slots[sec%slots]
		if s.sec != sec {
			continue
		}
		for i := range ops {
			ops[i] += s.ops[i]
		}
		errs += s.errors
		for i := range hist {
			hist[i] += uint64(s.hist[i])
		}
	}
	w.mu.Unlock()
	out := Snapshot{WindowSeconds: n, ByOp: map[string]float64{}}
	var total uint64
	for i, c := range ops {
		total += c
		out.ByOp[opNames[i]] = float64(c) / float64(n)
	}
	out.OpsPerSec = float64(total) / float64(n)
	out.ErrorsPerSec = float64(errs) / float64(n)
	out.P50Ms = quantile(hist[:], total, 0.50)
	out.P95Ms = quantile(hist[:], total, 0.95)
	out.P99Ms = quantile(hist[:], total, 0.99)
	return out
}

func quantile(hist []uint64, total uint64, q float64) float64 {
	if total == 0 {
		return 0
	}
	rank := uint64(math.Ceil(q * float64(total)))
	var seen uint64
	for i, c := range hist {
		seen += c
		if seen >= rank {
			return math.Round(bucketUpper(i)/10) / 100 // micros -> ms, 2 decimals
		}
	}
	return math.Round(bucketUpper(len(hist)-1)/10) / 100
}
