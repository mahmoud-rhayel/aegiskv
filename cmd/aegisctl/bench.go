package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/mahmoud-rhayel/aegiskv/client"
	"github.com/mahmoud-rhayel/aegiskv/internal/bench"
)

type clientTarget struct {
	c     *client.Client
	stale bool
}

func (t clientTarget) Put(ctx context.Context, k, v []byte) error {
	_, err := t.c.Put(ctx, k, v, 0)
	return err
}

func (t clientTarget) Get(ctx context.Context, k []byte) error {
	var opts []client.ReadOption
	if t.stale {
		opts = append(opts, client.Stale())
	}
	_, err := t.c.Get(ctx, k, opts...)
	return err
}

func benchCmd(g *globals) *cobra.Command {
	var cfg bench.Config
	var out string
	var stale bool
	cmd := &cobra.Command{
		Use:   "bench",
		Short: "Run a closed-loop load test and report exact p50/p95/p99 latencies",
		Long: `Run a closed-loop load test against the cluster.

Each worker issues one request at a time. Latencies are recorded for every
operation and percentiles are computed exactly from the sorted samples.
Writes are linearizable and durable (fsync before acknowledgement); reads
are linearizable (ReadIndex) unless --stale is given.`,
		Args: cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			c, err := g.client()
			if err != nil {
				return err
			}
			defer c.Close()
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
			defer stop()
			fmt.Fprintf(os.Stderr, "bench: %d workers, %v (+%v warm-up), %d-byte values, %d keys, %.0f%% reads, %d endpoints\n",
				cfg.Concurrency, cfg.Duration, cfg.Warmup, cfg.ValueSize, cfg.Keys, cfg.ReadRatio*100, len(c.Endpoints()))
			rep, err := bench.Run(ctx, clientTarget{c: c, stale: stale}, cfg, func(done int, el time.Duration) {
				if el > 0 {
					fmt.Fprintf(os.Stderr, "  %5.1fs  %8d ops  %9.0f ops/s\n", el.Seconds(), done, float64(done)/el.Seconds())
				}
			})
			if err != nil {
				return err
			}
			if out != "" {
				raw, err := json.MarshalIndent(rep, "", "  ")
				if err != nil {
					return err
				}
				if err := os.WriteFile(out, append(raw, '\n'), 0o600); err != nil {
					return err
				}
			}
			if g.output == "json" {
				return printJSON(rep)
			}
			tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', tabwriter.AlignRight)
			fmt.Fprintln(tw, "OP\tCOUNT\tERRORS\tOPS/S\tMEAN ms\tP50 ms\tP95 ms\tP99 ms\tP99.9 ms\tMAX ms\t")
			for _, row := range []struct {
				name string
				s    bench.Stats
			}{{"write", rep.Writes}, {"read", rep.Reads}, {"total", rep.Total}} {
				if row.s.Count == 0 && row.s.Errors == 0 {
					continue
				}
				fmt.Fprintf(tw, "%s\t%d\t%d\t%.0f\t%.2f\t%.2f\t%.2f\t%.2f\t%.2f\t%.2f\t\n", row.name, row.s.Count, row.s.Errors,
					row.s.Throughput, row.s.MeanMs, row.s.P50Ms, row.s.P95Ms, row.s.P99Ms, row.s.P999Ms, row.s.MaxMs)
			}
			if err := tw.Flush(); err != nil {
				return err
			}
			for code, n := range rep.ErrorsByCode {
				fmt.Fprintf(os.Stderr, "errors %s: %d\n", code, n)
			}
			if rep.FirstError != "" {
				fmt.Fprintf(os.Stderr, "first error: %s\n", rep.FirstError)
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.DurationVar(&cfg.Duration, "duration", 30*time.Second, "measured duration")
	f.DurationVar(&cfg.Warmup, "warmup", 3*time.Second, "warm-up before measuring")
	f.IntVarP(&cfg.Concurrency, "concurrency", "c", 64, "concurrent workers")
	f.IntVar(&cfg.ValueSize, "value-size", 256, "value size in bytes")
	f.IntVar(&cfg.Keys, "keys", 100000, "key space size")
	f.Float64Var(&cfg.ReadRatio, "read-ratio", 0.5, "fraction of reads (0..1)")
	f.Float64Var(&cfg.Rate, "rate", 0, "cap total ops/s (0 = unthrottled)")
	f.BoolVar(&cfg.Preload, "preload", true, "write every key once before measuring")
	f.BoolVar(&stale, "stale", false, "use stale (local) reads")
	f.StringVar(&out, "out", "", "also write the JSON report to this file")
	return cmd
}
