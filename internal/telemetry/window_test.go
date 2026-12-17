package telemetry

import (
	"testing"
	"time"
)

func TestWindowRatesAndQuantiles(t *testing.T) {
	w := NewWindow()
	clock := time.Unix(10_000, 0)
	w.now = func() time.Time { return clock }
	for s := 0; s < 5; s++ {
		for i := 0; i < 100; i++ {
			d := time.Millisecond
			if i == 99 {
				d = 50 * time.Millisecond
			}
			w.Observe(OpPut, d, false)
			w.Observe(OpGet, 200*time.Microsecond, i%50 == 0)
		}
		clock = clock.Add(time.Second)
	}
	snap := w.Snapshot(5)
	// Two failed gets per second are errors, not throughput.
	if snap.OpsPerSec != 198 || snap.ByOp["put"] != 100 || snap.ByOp["get"] != 98 {
		t.Fatalf("rates: %+v", snap)
	}
	if snap.ErrorsPerSec != 2 {
		t.Fatalf("errors/s = %v", snap.ErrorsPerSec)
	}
	if snap.P50Ms < 0.2 || snap.P50Ms > 1.2 {
		t.Fatalf("p50 = %v", snap.P50Ms)
	}
	if snap.P99Ms < 1 || snap.P99Ms > 1.2 {
		t.Fatalf("p99 = %v", snap.P99Ms)
	}
	// Old data ages out.
	clock = clock.Add(20 * time.Second)
	if s := w.Snapshot(5); s.OpsPerSec != 0 || s.P99Ms != 0 {
		t.Fatalf("stale data reported: %+v", s)
	}
	w.Observe(99, time.Second, false) // ignored
}

func TestFailuresDoNotSkewLatency(t *testing.T) {
	w := NewWindow()
	clock := time.Unix(20_000, 0)
	w.now = func() time.Time { return clock }
	for i := 0; i < 50; i++ {
		w.Observe(OpPut, 10*time.Millisecond, false)
	}
	// An outage: many instant rejections.
	for i := 0; i < 5000; i++ {
		w.Observe(OpPut, time.Microsecond, true)
	}
	clock = clock.Add(time.Second)
	snap := w.Snapshot(1)
	if snap.OpsPerSec != 50 || snap.ErrorsPerSec != 5000 {
		t.Fatalf("rates: %+v", snap)
	}
	if snap.P50Ms < 9 || snap.P50Ms > 11.5 {
		t.Fatalf("p50 = %v, want ~10ms from successful requests only", snap.P50Ms)
	}
}

func TestBucketMonotonic(t *testing.T) {
	prev := -1
	for us := 1; us < 10_000_000; us *= 2 {
		b := bucketFor(time.Duration(us) * time.Microsecond)
		if b < prev {
			t.Fatalf("bucket for %dus = %d < %d", us, b, prev)
		}
		prev = b
	}
	if bucketFor(time.Hour) != numBuckets-1 {
		t.Fatal("overflow not clamped")
	}
}
