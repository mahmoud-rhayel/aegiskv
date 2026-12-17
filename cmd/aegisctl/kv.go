package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/mahmoud-rhayel/aegiskv/client"
	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
)

func (g *globals) loadToken() (string, error) {
	if g.token != "" {
		return g.token, nil
	}
	raw, err := os.ReadFile(g.tokenFile)
	if err != nil {
		return "", fmt.Errorf("read token file (set --token-file or AEGIS_TOKEN_FILE): %w", err)
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", errors.New("token file is empty")
	}
	return tok, nil
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func (g *globals) client() (*client.Client, error) {
	tok, err := g.loadToken()
	if err != nil {
		return nil, err
	}
	return client.New(client.Config{
		Endpoints: splitList(g.endpoints), CAFile: g.ca, CertFile: g.cert, KeyFile: g.key, Token: tok,
	})
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func ctx10() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 10*time.Second)
}

func putCmd(g *globals) *cobra.Command {
	var ttl time.Duration
	var fromFile string
	cmd := &cobra.Command{
		Use:   "put KEY [VALUE]",
		Short: "Store a value (reads stdin or --file when VALUE is omitted)",
		Args:  cobra.RangeArgs(1, 2),
		RunE: func(_ *cobra.Command, args []string) error {
			var value []byte
			switch {
			case len(args) == 2:
				value = []byte(args[1])
			case fromFile != "":
				var err error
				if value, err = os.ReadFile(fromFile); err != nil { // #nosec G304 -- the operator names the file to upload
					return err
				}
			default:
				return errors.New("provide VALUE or --file")
			}
			c, err := g.client()
			if err != nil {
				return err
			}
			defer c.Close()
			ctx, cancel := ctx10()
			defer cancel()
			h, err := c.Put(ctx, []byte(args[0]), value, ttl)
			if err != nil {
				return err
			}
			if g.output == "json" {
				return printJSON(map[string]any{"ok": true, "index": h.GetIndex(), "term": h.GetTerm(), "node_id": h.GetNodeId()})
			}
			fmt.Printf("OK (index %d, term %d, via node %d)\n", h.GetIndex(), h.GetTerm(), h.GetNodeId())
			return nil
		},
	}
	cmd.Flags().DurationVar(&ttl, "ttl", 0, "time to live, e.g. 30s (0 = never expires)")
	cmd.Flags().StringVar(&fromFile, "file", "", "read the value from this file")
	return cmd
}

func getCmd(g *globals) *cobra.Command {
	var stale bool
	cmd := &cobra.Command{
		Use:   "get KEY",
		Short: "Fetch a value (linearizable by default)",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			c, err := g.client()
			if err != nil {
				return err
			}
			defer c.Close()
			ctx, cancel := ctx10()
			defer cancel()
			var opts []client.ReadOption
			if stale {
				opts = append(opts, client.Stale())
			}
			resp, err := c.Get(ctx, []byte(args[0]), opts...)
			if err != nil {
				return err
			}
			if !resp.GetFound() {
				if g.output == "json" {
					_ = printJSON(map[string]any{"found": false})
				}
				return fmt.Errorf("key %q not found", args[0])
			}
			if g.output == "json" {
				return printJSON(map[string]any{"found": true, "value": string(resp.GetValue()), "expires_at_unix_ms": resp.GetExpiresAtUnixMs(), "read_index": resp.GetHeader().GetIndex()})
			}
			_, err = os.Stdout.Write(append(resp.GetValue(), '\n'))
			return err
		},
	}
	cmd.Flags().BoolVar(&stale, "stale", false, "serve from the contacted replica without a quorum check")
	return cmd
}

func delCmd(g *globals) *cobra.Command {
	return &cobra.Command{
		Use:     "del KEY",
		Aliases: []string{"delete", "rm"},
		Short:   "Delete a key",
		Args:    cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			c, err := g.client()
			if err != nil {
				return err
			}
			defer c.Close()
			ctx, cancel := ctx10()
			defer cancel()
			existed, err := c.Delete(ctx, []byte(args[0]))
			if err != nil {
				return err
			}
			if g.output == "json" {
				return printJSON(map[string]any{"deleted": existed})
			}
			if existed {
				fmt.Println("deleted")
			} else {
				fmt.Println("key did not exist")
			}
			return nil
		},
	}
}

func scanCmd(g *globals) *cobra.Command {
	var prefix, after string
	var limit uint32
	var keysOnly, stale bool
	cmd := &cobra.Command{
		Use:   "scan",
		Short: "List keys in order",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			c, err := g.client()
			if err != nil {
				return err
			}
			defer c.Close()
			ctx, cancel := ctx10()
			defer cancel()
			cons := aegisv1.Consistency_CONSISTENCY_LINEARIZABLE
			if stale {
				cons = aegisv1.Consistency_CONSISTENCY_STALE
			}
			resp, err := c.Scan(ctx, &aegisv1.ScanRequest{Prefix: []byte(prefix), StartAfter: []byte(after), Limit: limit, KeysOnly: keysOnly, Consistency: cons})
			if err != nil {
				return err
			}
			if g.output == "json" {
				items := make([]map[string]any, 0, len(resp.GetItems()))
				for _, it := range resp.GetItems() {
					items = append(items, map[string]any{"key": string(it.GetKey()), "value": string(it.GetValue())})
				}
				return printJSON(map[string]any{"items": items, "more": resp.GetMore()})
			}
			for _, it := range resp.GetItems() {
				if keysOnly {
					fmt.Println(string(it.GetKey()))
					continue
				}
				v := it.GetValue()
				shown := string(v)
				if !utf8.Valid(v) {
					shown = fmt.Sprintf("<%d bytes binary>", len(v))
				} else if len(shown) > 80 {
					shown = shown[:77] + "..."
				}
				fmt.Printf("%s\t%s\n", it.GetKey(), shown)
			}
			if resp.GetMore() {
				last := resp.GetItems()[len(resp.GetItems())-1].GetKey()
				fmt.Fprintf(os.Stderr, "(more results: --start-after %q)\n", last)
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&prefix, "prefix", "", "only keys with this prefix")
	f.StringVar(&after, "start-after", "", "resume after this key")
	f.Uint32Var(&limit, "limit", 100, "maximum results (<= 1000)")
	f.BoolVar(&keysOnly, "keys-only", false, "omit values")
	f.BoolVar(&stale, "stale", false, "serve from the contacted replica without a quorum check")
	return cmd
}

func statusCmd(g *globals) *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show every node's Raft state",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			c, err := g.client()
			if err != nil {
				return err
			}
			defer c.Close()
			ctx, cancel := ctx10()
			defer cancel()
			res := c.StatusAll(ctx)
			if g.output == "json" {
				out := make([]map[string]any, 0, len(res))
				for _, r := range res {
					m := map[string]any{"endpoint": r.Endpoint}
					if r.Err != nil {
						m["error"] = r.Err.Error()
					} else {
						m["status"] = r.Status
					}
					out = append(out, m)
				}
				return printJSON(out)
			}
			tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
			fmt.Fprintln(tw, "ENDPOINT\tID\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tSNAPSHOT\tKEYS")
			for _, r := range res {
				if r.Err != nil {
					fmt.Fprintf(tw, "%s\t-\tunreachable\t-\t-\t-\t-\t-\t-\n", r.Endpoint)
					continue
				}
				s := r.Status
				fmt.Fprintf(tw, "%s\t%d\t%s\t%d\t%d\t%d\t%d\t%d\t%d\n", r.Endpoint, s.GetId(), s.GetRole(), s.GetTerm(),
					s.GetLeaderId(), s.GetCommitIndex(), s.GetAppliedIndex(), s.GetSnapshotIndex(), s.GetKeys())
			}
			return tw.Flush()
		},
	}
}
