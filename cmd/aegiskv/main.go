// Command aegiskv runs an AegisKV node.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
	"github.com/mahmoud-rhayel/aegiskv/internal/server"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

// bindEnv lets every flag be set through AEGIS_<FLAG_NAME> so containers
// can be configured without command-line arguments. Explicit flags win.
func bindEnv(fs *pflag.FlagSet) error {
	var errs []error
	fs.VisitAll(func(f *pflag.Flag) {
		if f.Changed {
			return
		}
		env := "AEGIS_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v, ok := os.LookupEnv(env); ok {
			if err := fs.Set(f.Name, v); err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", env, err))
			}
		}
	})
	return errors.Join(errs...)
}

func newLogger(level, format string) (*slog.Logger, error) {
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("log level %q: %w", level, err)
	}
	opts := &slog.HandlerOptions{Level: lv}
	switch format {
	case "json":
		return slog.New(slog.NewJSONHandler(os.Stderr, opts)), nil
	case "text":
		return slog.New(slog.NewTextHandler(os.Stderr, opts)), nil
	}
	return nil, fmt.Errorf("log format %q: want json or text", format)
}

func serveCmd() *cobra.Command {
	var (
		cfg                    server.Config
		peers                  string
		logLevel, logFormat    string
		tlsCA, tlsCert, tlsKey string
	)
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run an AegisKV node",
		Long: `Run an AegisKV node.

Every flag can also be set with an environment variable named AEGIS_<FLAG>,
for example --tokens-file becomes AEGIS_TOKENS_FILE.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := bindEnv(cmd.Flags()); err != nil {
				return err
			}
			log, err := newLogger(logLevel, logFormat)
			if err != nil {
				return err
			}
			if cfg.Peers, err = server.ParsePeers(peers); err != nil {
				return err
			}
			cfg.TLS = pki.Files{CA: tlsCA, Cert: tlsCert, Key: tlsKey}
			cfg.Logger, cfg.Version = log, version
			srv, err := server.New(cfg)
			if err != nil {
				log.Error("startup failed", "error", err)
				return err
			}
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			if err := srv.Run(ctx); err != nil {
				log.Error("node stopped with error", "error", err)
				return err
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.Uint64Var(&cfg.NodeID, "node-id", 0, "this node's id (must appear in --peers)")
	f.StringVar(&peers, "peers", "", "cluster members as id=host:port of their peer listener, comma separated")
	f.StringVar(&cfg.DataDir, "data-dir", "/data", "directory for the WAL, snapshots and data files")
	f.StringVar(&cfg.ClientAddr, "client-addr", ":7000", "gRPC client API listen address (mTLS + token)")
	f.StringVar(&cfg.PeerAddr, "peer-addr", ":7001", "Raft peer listen address (mTLS, node certificates only)")
	f.StringVar(&cfg.HTTPAddr, "http-addr", ":8443", "HTTPS gateway listen address (mTLS; token for /v1)")
	f.StringVar(&tlsCA, "tls-ca", "", "CA certificate (PEM)")
	f.StringVar(&tlsCert, "tls-cert", "", "node certificate (PEM)")
	f.StringVar(&tlsKey, "tls-key", "", "node private key (PEM, mode 0600)")
	f.StringVar(&cfg.TokensFile, "tokens-file", "", "hashed API token file (mode 0600)")
	f.StringVar(&cfg.KeyFile, "encryption-key-file", "", "AES-256-GCM keyring; enables encryption at rest")
	f.Float64Var(&cfg.RateLimit, "rate-limit", 5000, "requests per second per principal (0 disables)")
	f.IntVar(&cfg.RateBurst, "rate-burst", 10000, "rate limiter burst per principal")
	f.Float64Var(&cfg.AuthFailRate, "auth-fail-rate", 5, "failed authentications per second allowed per source IP")
	f.BoolVar(&cfg.ChaosEnabled, "chaos", false, "enable fault-injection endpoints (admin role only)")
	f.BoolVar(&cfg.NoSync, "no-sync", false, "skip fsync (UNSAFE: for benchmarking storage overhead only)")
	f.Uint64Var(&cfg.SnapshotEntries, "snapshot-entries", 50000, "applied entries between snapshots")
	f.Uint64Var(&cfg.SnapshotTrailing, "snapshot-trailing", 5000, "log entries kept behind a snapshot for slow followers")
	f.DurationVar(&cfg.TickInterval, "tick", 50*time.Millisecond, "Raft tick interval")
	f.IntVar(&cfg.ElectionTicks, "election-ticks", 10, "ticks before a follower starts an election")
	f.StringVar(&logLevel, "log-level", "info", "debug, info, warn or error")
	f.StringVar(&logFormat, "log-format", "json", "json or text")
	return cmd
}

func healthcheckCmd() *cobra.Command {
	var url, ca, cert, key string
	cmd := &cobra.Command{
		Use:   "healthcheck",
		Short: "Probe a node's health endpoint over mTLS (exit status 0 when healthy)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := bindEnv(cmd.Flags()); err != nil {
				return err
			}
			tlsCfg, err := pki.ClientConfig(pki.Files{CA: ca, Cert: cert, Key: key})
			if err != nil {
				return err
			}
			c := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg}, Timeout: 3 * time.Second}
			resp, err := c.Get(url)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("unhealthy: %s", resp.Status)
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&url, "url", "https://127.0.0.1:8443/healthz", "health endpoint")
	f.StringVar(&ca, "tls-ca", "", "CA certificate")
	f.StringVar(&cert, "tls-cert", "", "client certificate")
	f.StringVar(&key, "tls-key", "", "client key")
	return cmd
}

func main() {
	root := &cobra.Command{
		Use:           "aegiskv",
		Short:         "AegisKV: a security-hardened, Raft-replicated key-value store",
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       version,
	}
	root.AddCommand(serveCmd(), healthcheckCmd())
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "aegiskv:", err)
		os.Exit(1)
	}
}
