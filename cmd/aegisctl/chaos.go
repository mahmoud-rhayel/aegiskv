package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
)

type httpAPI struct {
	g     *globals
	hc    *http.Client
	token string
	eps   []string
}

func (g *globals) httpAPI() (*httpAPI, error) {
	tok, err := g.loadToken()
	if err != nil {
		return nil, err
	}
	tlsCfg, err := pki.ClientConfig(pki.Files{CA: g.ca, Cert: g.cert, Key: g.key})
	if err != nil {
		return nil, err
	}
	return &httpAPI{g: g, token: tok, eps: splitList(g.httpEndpoints),
		hc: &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg}, Timeout: 15 * time.Second}}, nil
}

// endpoint returns the HTTPS gateway of node id (1-based, in list order).
func (a *httpAPI) endpoint(id int) (string, error) {
	if id < 1 || id > len(a.eps) {
		return "", fmt.Errorf("node %d: --http-endpoints lists %d nodes", id, len(a.eps))
	}
	return a.eps[id-1], nil
}

func (a *httpAPI) call(id int, method, path string, body any) (map[string]any, error) {
	ep, err := a.endpoint(id)
	if err != nil {
		return nil, err
	}
	var rd io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, ep+path, rd)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	if resp.StatusCode >= 300 {
		return out, fmt.Errorf("node %d: %s: %s", id, resp.Status, strings.TrimSpace(string(raw)))
	}
	return out, nil
}

// leader finds the current leader through any reachable node.
func (a *httpAPI) leader() (int, error) {
	for id := 1; id <= len(a.eps); id++ {
		st, err := a.call(id, "GET", "/v1/cluster/status", nil)
		if err != nil {
			continue
		}
		raft, _ := st["raft"].(map[string]any)
		if l, ok := raft["leader_id"].(float64); ok && l > 0 {
			return int(l), nil
		}
	}
	return 0, fmt.Errorf("no node reports a leader")
}

func parseNodes(s string, n int) ([]int, error) {
	var out []int
	for _, p := range splitList(s) {
		id, err := strconv.Atoi(p)
		if err != nil || id < 1 || id > n {
			return nil, fmt.Errorf("invalid node id %q", p)
		}
		out = append(out, id)
	}
	return out, nil
}

func chaosCmd(g *globals) *cobra.Command {
	cmd := &cobra.Command{Use: "chaos", Short: "Inject faults (nodes must run with --chaos; admin token required)"}

	var down time.Duration
	var target int
	crash := &cobra.Command{
		Use:   "crash",
		Short: "Crash a node (default: the leader) and recover it from disk later",
		RunE: func(_ *cobra.Command, _ []string) error {
			a, err := g.httpAPI()
			if err != nil {
				return err
			}
			if target == 0 {
				if target, err = a.leader(); err != nil {
					return err
				}
			}
			if _, err := a.call(target, "POST", "/v1/chaos/crash", map[string]any{"down_ms": down.Milliseconds()}); err != nil {
				return err
			}
			fmt.Printf("node %d crashed; recovering from disk in %v\n", target, down)
			return nil
		},
	}
	crash.Flags().DurationVar(&down, "down", 5*time.Second, "how long the node stays down")
	crash.Flags().IntVar(&target, "node", 0, "node id (0 = current leader)")

	var groupA string
	partition := &cobra.Command{
		Use:   "partition",
		Short: "Split the cluster into --group and everyone else",
		RunE: func(_ *cobra.Command, _ []string) error {
			a, err := g.httpAPI()
			if err != nil {
				return err
			}
			side, err := parseNodes(groupA, len(a.eps))
			if err != nil {
				return err
			}
			inA := map[int]bool{}
			for _, id := range side {
				inA[id] = true
			}
			for id := 1; id <= len(a.eps); id++ {
				var blocked []int
				for other := 1; other <= len(a.eps); other++ {
					if other != id && inA[other] != inA[id] {
						blocked = append(blocked, other)
					}
				}
				if _, err := a.call(id, "PUT", "/v1/chaos/faults", map[string]any{"blocked_peers": blocked}); err != nil {
					fmt.Printf("warning: %v\n", err)
				}
			}
			fmt.Printf("partitioned %v | rest\n", side)
			return nil
		},
	}
	partition.Flags().StringVar(&groupA, "group", "1,2", "node ids on one side of the partition")

	var latency, jitter time.Duration
	var drop float64
	slow := &cobra.Command{
		Use:   "latency",
		Short: "Add latency/jitter/loss to every node's outbound Raft traffic",
		RunE: func(_ *cobra.Command, _ []string) error {
			a, err := g.httpAPI()
			if err != nil {
				return err
			}
			for id := 1; id <= len(a.eps); id++ {
				if _, err := a.call(id, "PUT", "/v1/chaos/faults", map[string]any{
					"latency_ms": latency.Milliseconds(), "jitter_ms": jitter.Milliseconds(), "drop_rate": drop,
				}); err != nil {
					fmt.Printf("warning: %v\n", err)
				}
			}
			fmt.Printf("injected %v ± %v latency, %.0f%% loss\n", latency, jitter, drop*100)
			return nil
		},
	}
	slow.Flags().DurationVar(&latency, "latency", 150*time.Millisecond, "added one-way latency")
	slow.Flags().DurationVar(&jitter, "jitter", 50*time.Millisecond, "random extra latency")
	slow.Flags().Float64Var(&drop, "drop", 0, "message drop probability (0..1)")

	heal := &cobra.Command{
		Use:   "heal",
		Short: "Remove all network faults and recover crashed nodes",
		RunE: func(_ *cobra.Command, _ []string) error {
			a, err := g.httpAPI()
			if err != nil {
				return err
			}
			for id := 1; id <= len(a.eps); id++ {
				_, err1 := a.call(id, "DELETE", "/v1/chaos/faults", nil)
				_, err2 := a.call(id, "POST", "/v1/chaos/recover", nil)
				if err1 != nil || err2 != nil {
					fmt.Printf("warning: node %d: %v %v\n", id, err1, err2)
				}
			}
			fmt.Println("cluster healed")
			return nil
		},
	}

	var dur time.Duration
	var conc int
	load := &cobra.Command{
		Use:   "load",
		Short: "Blast write traffic from every node's built-in load generator",
		RunE: func(_ *cobra.Command, _ []string) error {
			a, err := g.httpAPI()
			if err != nil {
				return err
			}
			for id := 1; id <= len(a.eps); id++ {
				if _, err := a.call(id, "POST", "/v1/chaos/load", map[string]any{"duration_ms": dur.Milliseconds(), "concurrency": conc}); err != nil {
					fmt.Printf("warning: %v\n", err)
				}
			}
			fmt.Printf("blasting writes for %v with %d workers per node\n", dur, conc)
			return nil
		},
	}
	load.Flags().DurationVar(&dur, "duration", 10*time.Second, "load duration (max 60s)")
	load.Flags().IntVar(&conc, "concurrency", 32, "workers per node (max 256)")

	cmd.AddCommand(crash, partition, slow, heal, load)
	return cmd
}
