// Package server assembles a complete AegisKV node: the replica (Raft +
// storage), the peer transport, the client gRPC API, the HTTPS gateway with
// health/metrics/chaos endpoints, and every security control in front of
// them (mTLS, bearer tokens with RBAC, rate limiting, input validation and
// panic recovery).
package server

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
)

// Config configures a node.
type Config struct {
	NodeID uint64
	// Peers maps every member id (including this node) to its peer address.
	Peers   map[uint64]string
	DataDir string

	ClientAddr string // gRPC client API (mTLS + token)
	PeerAddr   string // Raft transport (mTLS, node identities only)
	HTTPAddr   string // HTTPS gateway (mTLS; token for /v1)

	TLS        pki.Files
	TokensFile string
	// KeyFile enables AES-256-GCM encryption at rest when set.
	KeyFile string

	RateLimit    float64 // requests/second per principal; 0 disables
	RateBurst    int
	AuthFailRate float64 // failed authentications/second per source IP
	MaxBodyBytes int64

	ChaosEnabled     bool
	NoSync           bool
	SnapshotEntries  uint64
	SnapshotTrailing uint64
	TickInterval     time.Duration
	ElectionTicks    int

	Version string
	Logger  *slog.Logger
}

// Defaults fills unset fields.
func (c *Config) Defaults() {
	if c.ClientAddr == "" {
		c.ClientAddr = ":7000"
	}
	if c.PeerAddr == "" {
		c.PeerAddr = ":7001"
	}
	if c.HTTPAddr == "" {
		c.HTTPAddr = ":8443"
	}
	if c.RateBurst == 0 {
		c.RateBurst = 2000
	}
	if c.AuthFailRate == 0 {
		c.AuthFailRate = 5
	}
	if c.MaxBodyBytes == 0 {
		c.MaxBodyBytes = 1<<20 + 4096
	}
	if c.TickInterval == 0 {
		c.TickInterval = 50 * time.Millisecond
	}
	if c.ElectionTicks == 0 {
		c.ElectionTicks = 10
	}
	if c.Version == "" {
		c.Version = "dev"
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
}

// Validate checks the configuration for mistakes that would otherwise
// surface as confusing runtime failures.
func (c *Config) Validate() error {
	var errs []error
	if c.NodeID == 0 {
		errs = append(errs, errors.New("node id must be > 0"))
	}
	if _, ok := c.Peers[c.NodeID]; !ok {
		errs = append(errs, fmt.Errorf("peers must include this node (%d)", c.NodeID))
	}
	if n := len(c.Peers); n != 1 && n != 3 && n != 5 && n != 7 {
		errs = append(errs, fmt.Errorf("cluster size %d: use 1, 3, 5 or 7 voters", n))
	}
	for id, addr := range c.Peers {
		if _, _, err := net.SplitHostPort(addr); err != nil {
			errs = append(errs, fmt.Errorf("peer %d address %q: %w", id, addr, err))
		}
	}
	if c.DataDir == "" {
		errs = append(errs, errors.New("data dir is required"))
	}
	if c.TLS.CA == "" || c.TLS.Cert == "" || c.TLS.Key == "" {
		errs = append(errs, errors.New("TLS CA, certificate and key are required (mTLS is mandatory)"))
	}
	if c.TokensFile == "" {
		errs = append(errs, errors.New("a tokens file is required (authentication is mandatory)"))
	}
	if c.RateLimit < 0 || c.AuthFailRate < 0 {
		errs = append(errs, errors.New("rate limits must be >= 0"))
	}
	return errors.Join(errs...)
}

// Voters returns the sorted member ids.
func (c *Config) Voters() []uint64 {
	ids := make([]uint64, 0, len(c.Peers))
	for id := range c.Peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// ParsePeers parses "1=host:7001,2=host:7001,...".
func ParsePeers(s string) (map[uint64]string, error) {
	out := map[uint64]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		idStr, addr, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("peer %q: want id=host:port", part)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(idStr), 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("peer %q: invalid id", part)
		}
		if _, dup := out[id]; dup {
			return nil, fmt.Errorf("peer id %d listed twice", id)
		}
		out[id] = strings.TrimSpace(addr)
	}
	if len(out) == 0 {
		return nil, errors.New("no peers given")
	}
	return out, nil
}
