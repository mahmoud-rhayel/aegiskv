package bench

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeTarget struct {
	mu     sync.Mutex
	data   map[string][]byte
	puts   atomic.Int64
	gets   atomic.Int64
	failOn int64
}

func (f *fakeTarget) Put(_ context.Context, k, v []byte) error {
	n := f.puts.Add(1)
	if f.failOn > 0 && n > 100 && n%f.failOn == 0 { // fail only after the preload
		return errors.New("injected")
	}
	f.mu.Lock()
	f.data[string(k)] = v
	f.mu.Unlock()
	time.Sleep(100 * time.Microsecond)
	return nil
}

func (f *fakeTarget) Get(_ context.Context, k []byte) error {
	f.gets.Add(1)
	f.mu.Lock()
	_ = f.data[string(k)]
	f.mu.Unlock()
	return nil
}

func TestRunMeasuresMix(t *testing.T) {
	ft := &fakeTarget{data: map[string][]byte{}, failOn: 50}
	rep, err := Run(context.Background(), ft, Config{
		Duration: 500 * time.Millisecond, Warmup: 100 * time.Millisecond, Concurrency: 8,
		ValueSize: 32, Keys: 100, ReadRatio: 0.5, Preload: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(ft.data) != 100 {
		t.Fatalf("preload wrote %d keys", len(ft.data))
	}
	if rep.Reads.Count == 0 || rep.Writes.Count == 0 || rep.Writes.Errors == 0 || rep.FirstError == "" {
		t.Fatalf("report: %+v", rep)
	}
	if rep.Total.Count != rep.Reads.Count+rep.Writes.Count {
		t.Fatal("total mismatch")
	}
	w := rep.Writes
	if !(w.P50Ms <= w.P95Ms && w.P95Ms <= w.P99Ms && w.P99Ms <= w.P999Ms && w.P999Ms <= w.MaxMs) || w.P50Ms < 0.1 {
		t.Fatalf("percentiles not monotonic/plausible: %+v", w)
	}
	if rep.Total.Throughput <= 0 || rep.Duration < 0.45 {
		t.Fatalf("throughput/duration: %+v", rep)
	}
}

func TestRateLimitAndValidation(t *testing.T) {
	ft := &fakeTarget{data: map[string][]byte{}}
	rep, err := Run(context.Background(), ft, Config{Duration: time.Second, Concurrency: 4, Keys: 10, Rate: 200}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Total.Throughput > 260 {
		t.Fatalf("rate cap exceeded: %.0f ops/s", rep.Total.Throughput)
	}
	for _, bad := range []Config{{}, {Duration: time.Second}, {Duration: time.Second, Concurrency: 1}, {Duration: time.Second, Concurrency: 1, Keys: 1, ReadRatio: 2}} {
		if _, err := Run(context.Background(), ft, bad, nil); err == nil {
			t.Fatalf("config %+v accepted", bad)
		}
	}
}

func TestPercentileNearestRank(t *testing.T) {
	var s []time.Duration
	for i := 1; i <= 100; i++ {
		s = append(s, time.Duration(i)*time.Millisecond)
	}
	for p, want := range map[float64]time.Duration{0.5: 50 * time.Millisecond, 0.99: 99 * time.Millisecond, 0.999: 100 * time.Millisecond, 0.01: time.Millisecond} {
		if got := percentile(s, p); got != want {
			t.Errorf("p%v = %v, want %v", p, got, want)
		}
	}
	if percentile(nil, 0.5) != 0 {
		t.Error("empty percentile")
	}
}

// slowTarget fails any operation whose deadline is shorter than a full
// OpTimeout, the way a server fails a request whose deadline lapses first.
type slowTarget struct{ full time.Duration }

func (s slowTarget) op(ctx context.Context) error {
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) < s.full/2 {
		return context.DeadlineExceeded
	}
	select {
	case <-time.After(15 * time.Millisecond):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s slowTarget) Put(ctx context.Context, _, _ []byte) error { return s.op(ctx) }
func (s slowTarget) Get(ctx context.Context, _ []byte) error    { return s.op(ctx) }

// The end of the measured window must not cut in-flight operations short:
// doing so reported healthy requests as errors.
func TestWindowEdgeDoesNotCreateErrors(t *testing.T) {
	cfg := Config{Duration: 300 * time.Millisecond, Warmup: 50 * time.Millisecond, Concurrency: 16,
		ValueSize: 8, Keys: 10, ReadRatio: 0.5, OpTimeout: time.Second}
	rep, err := Run(context.Background(), slowTarget{full: cfg.OpTimeout}, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Total.Errors != 0 {
		t.Fatalf("%d spurious errors (%v): %s", rep.Total.Errors, rep.ErrorsByCode, rep.FirstError)
	}
	if rep.Total.Count == 0 {
		t.Fatal("no operations measured")
	}
	if rep.Duration < 0.299 || rep.Duration > 0.301 {
		t.Fatalf("duration = %v, want the window length", rep.Duration)
	}
}
