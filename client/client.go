// Package client is the Go SDK for AegisKV.
//
// Every connection uses mutual TLS and every call carries a bearer token.
// The client spreads requests across the configured endpoints and retries
// only when it is provably safe: reads are idempotent and are retried on any
// transient failure, while writes are retried only when the cluster reports
// that the request was not executed. A write that fails with Aborted or
// DeadlineExceeded has an unknown outcome and is returned to the caller.
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
)

// Config configures a client.
type Config struct {
	// Endpoints are gRPC client addresses (host:port) of cluster nodes.
	Endpoints []string
	// TLS is used as-is when set; otherwise CAFile/CertFile/KeyFile are
	// loaded (TLS 1.3, server verification and a client certificate).
	TLS                       *tls.Config
	CAFile, CertFile, KeyFile string
	// Token is the bearer token ("aegis_<id>_<secret>").
	Token string
	// RequestTimeout bounds each call when the context has no deadline.
	RequestTimeout time.Duration
	// MaxAttempts bounds retries across endpoints (default 2×endpoints).
	MaxAttempts int
}

// Client is safe for concurrent use.
type Client struct {
	cfg   Config
	conns []*grpc.ClientConn
	kv    []aegisv1.KVClient
	cl    []aegisv1.ClusterClient
	next  atomic.Uint64
}

type tokenCreds string

func (t tokenCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(t)}, nil
}
func (tokenCreds) RequireTransportSecurity() bool { return true }

// New connects to the cluster. Connections are established lazily.
func New(cfg Config) (*Client, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("client: at least one endpoint is required")
	}
	if cfg.Token == "" {
		return nil, errors.New("client: a bearer token is required")
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = 2 * len(cfg.Endpoints)
	}
	tlsCfg := cfg.TLS
	if tlsCfg == nil {
		var err error
		if tlsCfg, err = pki.ClientConfig(pki.Files{CA: cfg.CAFile, Cert: cfg.CertFile, Key: cfg.KeyFile}); err != nil {
			return nil, fmt.Errorf("client: TLS: %w", err)
		}
	}
	c := &Client{cfg: cfg}
	for _, ep := range cfg.Endpoints {
		conn, err := grpc.NewClient(ep,
			grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
			grpc.WithPerRPCCredentials(tokenCreds(cfg.Token)),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20)),
		)
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("client: endpoint %s: %w", ep, err)
		}
		c.conns = append(c.conns, conn)
		c.kv = append(c.kv, aegisv1.NewKVClient(conn))
		c.cl = append(c.cl, aegisv1.NewClusterClient(conn))
	}
	return c, nil
}

// Close releases all connections.
func (c *Client) Close() {
	for _, conn := range c.conns {
		_ = conn.Close()
	}
}

// Endpoints returns the configured endpoints.
func (c *Client) Endpoints() []string { return c.cfg.Endpoints }

// notExecuted reports whether err proves the request never ran.
func notExecuted(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	if st.Code() == codes.ResourceExhausted {
		return true
	}
	if st.Code() != codes.Unavailable {
		return false
	}
	msg := st.Message()
	// Server-generated: the replica refused before proposing.
	if strings.HasPrefix(msg, "replica is down") || strings.HasPrefix(msg, "no leader available") {
		return true
	}
	// Client-side dial failure: no bytes reached the server.
	return strings.Contains(msg, "Error while dialing") || strings.Contains(msg, "connection refused")
}

func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.Aborted, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	}
	return false
}

// do runs fn against endpoints in round-robin order with bounded retries.
func (c *Client) do(ctx context.Context, idempotent bool, fn func(ctx context.Context, i int) error) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.RequestTimeout)
		defer cancel()
	}
	start := int(c.next.Add(1) % uint64(len(c.kv))) // #nosec G115 -- modulo a small slice length
	var err error
	backoff := 20 * time.Millisecond
	for attempt := 0; attempt < c.cfg.MaxAttempts; attempt++ {
		i := (start + attempt) % len(c.kv)
		attemptCtx := ctx
		var cancel context.CancelFunc = func() {}
		if idempotent {
			// Bound each read attempt so one partitioned node cannot burn
			// the whole budget.
			attemptCtx, cancel = context.WithTimeout(ctx, 3*time.Second)
		}
		err = fn(attemptCtx, i)
		cancel()
		if err == nil {
			return nil
		}
		retry := notExecuted(err) || (idempotent && transient(err))
		if !retry || ctx.Err() != nil {
			return err
		}
		select {
		case <-time.After(backoff):
			backoff = min(backoff*2, 500*time.Millisecond)
		case <-ctx.Done():
			return err
		}
	}
	return err
}

// Put stores value under key. ttl 0 means no expiry.
func (c *Client) Put(ctx context.Context, key, value []byte, ttl time.Duration) (*aegisv1.ResponseHeader, error) {
	var h *aegisv1.ResponseHeader
	err := c.do(ctx, false, func(ctx context.Context, i int) error {
		resp, err := c.kv[i].Put(ctx, &aegisv1.PutRequest{Key: key, Value: value, TtlMs: ttl.Milliseconds()})
		h = resp.GetHeader()
		return err
	})
	return h, err
}

// Delete removes key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key []byte) (bool, error) {
	var existed bool
	err := c.do(ctx, false, func(ctx context.Context, i int) error {
		resp, err := c.kv[i].Delete(ctx, &aegisv1.DeleteRequest{Key: key})
		existed = resp.GetDeleted()
		return err
	})
	return existed, err
}

// ReadOption tunes reads.
type ReadOption func(*readOpts)

type readOpts struct{ stale bool }

// Stale serves the read from the contacted replica without a quorum check.
func Stale() ReadOption { return func(o *readOpts) { o.stale = true } }

func consistency(opts []ReadOption) aegisv1.Consistency {
	var o readOpts
	for _, f := range opts {
		f(&o)
	}
	if o.stale {
		return aegisv1.Consistency_CONSISTENCY_STALE
	}
	return aegisv1.Consistency_CONSISTENCY_LINEARIZABLE
}

// Get fetches key. Reads are linearizable unless Stale() is given.
func (c *Client) Get(ctx context.Context, key []byte, opts ...ReadOption) (*aegisv1.GetResponse, error) {
	var out *aegisv1.GetResponse
	err := c.do(ctx, true, func(ctx context.Context, i int) error {
		resp, err := c.kv[i].Get(ctx, &aegisv1.GetRequest{Key: key, Consistency: consistency(opts)})
		out = resp
		return err
	})
	return out, err
}

// Scan lists keys in order.
func (c *Client) Scan(ctx context.Context, req *aegisv1.ScanRequest) (*aegisv1.ScanResponse, error) {
	var out *aegisv1.ScanResponse
	err := c.do(ctx, true, func(ctx context.Context, i int) error {
		resp, err := c.kv[i].Scan(ctx, req)
		out = resp
		return err
	})
	return out, err
}

// NodeResult is one endpoint's status or error.
type NodeResult struct {
	Endpoint string
	Status   *aegisv1.NodeStatus
	Err      error
}

// StatusAll queries every endpoint concurrently.
func (c *Client) StatusAll(ctx context.Context) []NodeResult {
	out := make([]NodeResult, len(c.cl))
	done := make(chan int, len(c.cl))
	for i := range c.cl {
		go func(i int) {
			cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			resp, err := c.cl[i].Status(cctx, &aegisv1.StatusRequest{})
			out[i] = NodeResult{Endpoint: c.cfg.Endpoints[i], Status: resp.GetNode(), Err: err}
			done <- i
		}(i)
	}
	for range c.cl {
		<-done
	}
	return out
}
