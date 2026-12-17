// Package bench is AegisKV's closed-loop load generator. Every operation's
// latency is recorded individually and percentiles are computed exactly
// from the sorted samples (no histogram approximation), so the numbers in
// the README are the numbers the run measured.
package bench

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/status"
)

// Target abstracts the store under test.
type Target interface {
	Put(ctx context.Context, key, value []byte) error
	Get(ctx context.Context, key []byte) error
}

// Config configures a run.
type Config struct {
	Duration    time.Duration
	Warmup      time.Duration
	Concurrency int
	ValueSize   int
	Keys        int
	// ReadRatio is the fraction of operations that are reads (0..1).
	ReadRatio float64
	// Rate caps total operations per second; 0 means unthrottled.
	Rate      float64
	OpTimeout time.Duration
	// Preload writes every key once before measuring reads.
	Preload bool
}

// Stats summarises one operation type.
type Stats struct {
	Count      int     `json:"count"`
	Errors     int     `json:"errors"`
	Throughput float64 `json:"throughput_ops_per_sec"`
	MeanMs     float64 `json:"mean_ms"`
	P50Ms      float64 `json:"p50_ms"`
	P95Ms      float64 `json:"p95_ms"`
	P99Ms      float64 `json:"p99_ms"`
	P999Ms     float64 `json:"p999_ms"`
	MaxMs      float64 `json:"max_ms"`
}

// Report is the result of a run.
type Report struct {
	StartedAt   time.Time `json:"started_at"`
	Duration    float64   `json:"duration_sec"`
	Concurrency int       `json:"concurrency"`
	ValueSize   int       `json:"value_size_bytes"`
	Keys        int       `json:"keys"`
	ReadRatio   float64   `json:"read_ratio"`
	GoMaxProcs  int       `json:"gomaxprocs"`
	Total       Stats     `json:"total"`
	Writes      Stats     `json:"writes"`
	Reads       Stats     `json:"reads"`
	FirstError  string    `json:"first_error,omitempty"`
	// ErrorsByCode counts failed operations by gRPC status code.
	ErrorsByCode map[string]int `json:"errors_by_code,omitempty"`
}

type workerResult struct {
	reads, writes           []time.Duration
	readErrors, writeErrors int
	firstErr                error
	codes                   map[string]int
}

func (c *Config) validate() error {
	switch {
	case c.Duration <= 0:
		return errors.New("bench: duration must be > 0")
	case c.Concurrency < 1 || c.Concurrency > 4096:
		return errors.New("bench: concurrency must be 1..4096")
	case c.ValueSize < 0 || c.ValueSize > 1<<20:
		return errors.New("bench: value size must be 0..1MiB")
	case c.Keys < 1:
		return errors.New("bench: keys must be >= 1")
	case c.ReadRatio < 0 || c.ReadRatio > 1:
		return errors.New("bench: read ratio must be within [0,1]")
	}
	if c.OpTimeout == 0 {
		c.OpTimeout = 5 * time.Second
	}
	return nil
}

func key(i int) []byte { return fmt.Appendf(nil, "bench/%08d", i) }

// Run executes the benchmark. progress, if non-nil, is called about once a
// second with the operations completed so far.
func Run(ctx context.Context, t Target, cfg Config, progress func(done int, elapsed time.Duration)) (*Report, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	value := make([]byte, cfg.ValueSize)
	if _, err := rand.Read(value); err != nil {
		return nil, err
	}
	if cfg.Preload && cfg.ReadRatio > 0 {
		if err := preload(ctx, t, cfg, value); err != nil {
			return nil, fmt.Errorf("bench: preload: %w", err)
		}
	}
	var limiter <-chan time.Time
	if cfg.Rate > 0 {
		tk := time.NewTicker(time.Duration(float64(time.Second) / cfg.Rate))
		defer tk.Stop()
		limiter = tk.C
	}

	// The measured window is [measureStart, runEnd). An operation counts if
	// it completes inside the window. Operations are never cancelled at the
	// window edge: cancelling them would turn healthy in-flight requests into
	// errors. Workers stop issuing at runEnd and stragglers are discarded.
	var (
		wg      sync.WaitGroup
		done    atomic.Int64
		results = make([]workerResult, cfg.Concurrency)
	)
	start := time.Now()
	measureStart := start.Add(cfg.Warmup)
	runEnd := measureStart.Add(cfg.Duration)
	stopc := make(chan struct{})
	stopTimer := time.AfterFunc(time.Until(runEnd), func() { close(stopc) })
	defer stopTimer.Stop()

	for w := 0; w < cfg.Concurrency; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var seed [16]byte
			_, _ = rand.Read(seed[:])
			rng := mrand.New(mrand.NewPCG(binary.LittleEndian.Uint64(seed[:8]), binary.LittleEndian.Uint64(seed[8:]))) // #nosec G404 -- workload shape only
			res := &results[w]
			res.reads = make([]time.Duration, 0, 4096)
			res.writes = make([]time.Duration, 0, 4096)
			for ctx.Err() == nil && time.Now().Before(runEnd) {
				if limiter != nil {
					select {
					case <-limiter:
					case <-stopc:
						return
					case <-ctx.Done():
						return
					}
				}
				k := key(rng.IntN(cfg.Keys))
				isRead := rng.Float64() < cfg.ReadRatio
				opCtx, opCancel := context.WithTimeout(ctx, cfg.OpTimeout)
				t0 := time.Now()
				var err error
				if isRead {
					err = t.Get(opCtx, k)
				} else {
					err = t.Put(opCtx, k, value)
				}
				t1 := time.Now()
				opCancel()
				switch {
				case ctx.Err() != nil:
					return // interrupted by the caller
				case !t1.Before(runEnd):
					return // completed after the window closed: not counted
				case t1.Before(measureStart):
					continue // warm-up
				}
				lat := t1.Sub(t0)
				switch {
				case err != nil && isRead:
					res.readErrors++
				case err != nil:
					res.writeErrors++
				case isRead:
					res.reads = append(res.reads, lat)
				default:
					res.writes = append(res.writes, lat)
				}
				if err != nil {
					if res.firstErr == nil {
						res.firstErr = err
					}
					if res.codes == nil {
						res.codes = map[string]int{}
					}
					res.codes[status.Code(err).String()]++
				}
				done.Add(1)
			}
		}(w)
	}
	if progress != nil {
		go func() {
			tk := time.NewTicker(time.Second)
			defer tk.Stop()
			for {
				select {
				case <-stopc:
					return
				case <-ctx.Done():
					return
				case <-tk.C:
					if el := time.Since(measureStart); el > 0 {
						progress(int(done.Load()), el)
					}
				}
			}
		}()
	}
	wg.Wait()
	elapsed := runEnd.Sub(measureStart)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	rep := &Report{
		StartedAt: measureStart.UTC(), Duration: elapsed.Seconds(), Concurrency: cfg.Concurrency,
		ValueSize: cfg.ValueSize, Keys: cfg.Keys, ReadRatio: cfg.ReadRatio, GoMaxProcs: runtime.GOMAXPROCS(0),
	}
	var reads, writes []time.Duration
	var rErr, wErr int
	for _, r := range results {
		reads = append(reads, r.reads...)
		writes = append(writes, r.writes...)
		rErr += r.readErrors
		wErr += r.writeErrors
		if r.firstErr != nil && rep.FirstError == "" {
			rep.FirstError = r.firstErr.Error()
		}
		for c, n := range r.codes {
			if rep.ErrorsByCode == nil {
				rep.ErrorsByCode = map[string]int{}
			}
			rep.ErrorsByCode[c] += n
		}
	}
	rep.Reads = summarize(reads, rErr, elapsed)
	rep.Writes = summarize(writes, wErr, elapsed)
	rep.Total = summarize(append(reads, writes...), rErr+wErr, elapsed)
	return rep, nil
}

func preload(ctx context.Context, t Target, cfg Config, value []byte) error {
	jobs := make(chan int)
	errc := make(chan error, cfg.Concurrency)
	var wg sync.WaitGroup
	for w := 0; w < min(cfg.Concurrency, 64); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				opCtx, cancel := context.WithTimeout(ctx, cfg.OpTimeout)
				err := t.Put(opCtx, key(i), value)
				cancel()
				if err != nil {
					errc <- err
					return
				}
			}
		}()
	}
	var err error
feed:
	for i := 0; i < cfg.Keys; i++ {
		select {
		case jobs <- i:
		case err = <-errc:
			break feed
		case <-ctx.Done():
			err = ctx.Err()
			break feed
		}
	}
	close(jobs)
	wg.Wait()
	if err == nil {
		select {
		case err = <-errc:
		default:
		}
	}
	return err
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// percentile uses the nearest-rank method on sorted samples.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(p*float64(len(sorted))+0.999999999) - 1
	rank = max(0, min(rank, len(sorted)-1))
	return sorted[rank]
}

func summarize(samples []time.Duration, errs int, elapsed time.Duration) Stats {
	s := Stats{Count: len(samples), Errors: errs}
	if len(samples) == 0 || elapsed <= 0 {
		return s
	}
	slices.Sort(samples)
	var sum time.Duration
	for _, v := range samples {
		sum += v
	}
	s.Throughput = float64(len(samples)) / elapsed.Seconds()
	s.MeanMs = ms(sum / time.Duration(len(samples)))
	s.P50Ms = ms(percentile(samples, 0.50))
	s.P95Ms = ms(percentile(samples, 0.95))
	s.P99Ms = ms(percentile(samples, 0.99))
	s.P999Ms = ms(percentile(samples, 0.999))
	s.MaxMs = ms(samples[len(samples)-1])
	return s
}
