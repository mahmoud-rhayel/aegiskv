package server

import (
	"context"
	"errors"
	"net"
	"runtime/debug"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
	"github.com/mahmoud-rhayel/aegiskv/internal/auth"
	"github.com/mahmoud-rhayel/aegiskv/internal/fsm"
	"github.com/mahmoud-rhayel/aegiskv/internal/node"
	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
	"github.com/mahmoud-rhayel/aegiskv/internal/telemetry"
)

type ctxKey int

const principalKey ctxKey = 1

func principalFrom(ctx context.Context) *auth.Principal {
	p, _ := ctx.Value(principalKey).(*auth.Principal)
	return p
}

// grpcPerms is the complete RBAC table for the client API. A method missing
// from this table is denied, so a newly added RPC can never be reachable
// without an explicit authorisation decision.
var grpcPerms = map[string]auth.Permission{
	aegisv1.KV_Put_FullMethodName:         auth.PermKVWrite,
	aegisv1.KV_Delete_FullMethodName:      auth.PermKVWrite,
	aegisv1.KV_Get_FullMethodName:         auth.PermKVRead,
	aegisv1.KV_Scan_FullMethodName:        auth.PermKVRead,
	aegisv1.Cluster_Status_FullMethodName: auth.PermClusterRead,
}

var grpcOps = map[string]int{
	aegisv1.KV_Put_FullMethodName:    telemetry.OpPut,
	aegisv1.KV_Get_FullMethodName:    telemetry.OpGet,
	aegisv1.KV_Delete_FullMethodName: telemetry.OpDelete,
	aegisv1.KV_Scan_FullMethodName:   telemetry.OpScan,
}

func remoteIP(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		if host, _, err := net.SplitHostPort(p.Addr.String()); err == nil {
			return host
		}
		return p.Addr.String()
	}
	return "unknown"
}

func certIdentity(ctx context.Context) (pki.Identity, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return pki.Identity{}, errors.New("no peer")
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return pki.Identity{}, errors.New("not TLS")
	}
	return pki.PeerIdentity(&info.State)
}

func (s *Server) recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if r := recover(); r != nil {
			s.metrics.Panics.Inc()
			s.log.Error("panic in gRPC handler", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
			resp, err = nil, status.Error(codes.Internal, "internal error")
		}
	}()
	return h(ctx, req)
}

func (s *Server) recoverStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) (err error) {
	defer func() {
		if r := recover(); r != nil {
			s.metrics.Panics.Inc()
			s.log.Error("panic in gRPC stream handler", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal error")
		}
	}()
	return h(srv, ss)
}

func (s *Server) denyStream(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
	return status.Error(codes.Unimplemented, "streaming is not supported")
}

func (s *Server) observeUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := h(ctx, req)
	d := time.Since(start)
	code := status.Code(err)
	s.metrics.Requests.WithLabelValues("grpc", info.FullMethod, code.String()).Inc()
	s.metrics.RequestDuration.WithLabelValues("grpc", info.FullMethod).Observe(d.Seconds())
	if op, ok := grpcOps[info.FullMethod]; ok && code != codes.Unauthenticated && code != codes.PermissionDenied {
		s.window.Observe(op, d, err != nil && code != codes.NotFound)
	}
	attrs := []any{"api", "grpc", "method", info.FullMethod, "code", code.String(), "duration_ms", float64(d.Microseconds()) / 1000, "remote", remoteIP(ctx)}
	if p := principalFrom(ctx); p != nil {
		attrs = append(attrs, "principal", p.Name)
	}
	switch code {
	case codes.OK, codes.NotFound, codes.Canceled:
		s.log.Debug("request", attrs...)
	case codes.Internal:
		s.log.Error("request", attrs...)
	default:
		s.log.Warn("request", attrs...)
	}
	return resp, err
}

// authenticate applies token verification, failure throttling, RBAC and
// per-principal rate limiting. It is shared by gRPC and HTTP.
//
// Failed attempts are budgeted per source IP. A source over budget gets
// ResourceExhausted instead of Unauthenticated, which tells well-behaved
// clients to back off and keeps log/CPU cost bounded. Valid tokens are
// always honoured, so legitimate clients sharing a NAT address with an
// attacker are not locked out; guessing a 256-bit secret is infeasible, so
// the throttle is about cost, not about protecting the secret.
func (s *Server) authenticate(ip, header string, need auth.Permission, api string) (*auth.Principal, codes.Code, string) {
	p, err := s.tokens.Authenticate(auth.ParseBearer(header))
	if err != nil {
		if !s.authFail.Allow(ip) {
			s.metrics.AuthFailures.WithLabelValues("throttled").Inc()
			return nil, codes.ResourceExhausted, "too many failed authentication attempts"
		}
		reason := "invalid_token"
		if errors.Is(err, auth.ErrMissingToken) {
			reason = "missing_token"
		}
		s.metrics.AuthFailures.WithLabelValues(reason).Inc()
		return nil, codes.Unauthenticated, "missing or invalid bearer token"
	}
	if !p.Can(need) {
		s.metrics.AuthFailures.WithLabelValues("forbidden").Inc()
		return p, codes.PermissionDenied, "role " + string(p.Role) + " lacks permission " + string(need)
	}
	if !s.limiter.Allow(p.TokenID) {
		s.metrics.RateLimited.WithLabelValues(api).Inc()
		return p, codes.ResourceExhausted, "rate limit exceeded"
	}
	return p, codes.OK, ""
}

func (s *Server) authUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	need, ok := grpcPerms[info.FullMethod]
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "method not permitted")
	}
	if _, err := certIdentity(ctx); err != nil {
		return nil, status.Error(codes.Unauthenticated, "client certificate required")
	}
	var header string
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get("authorization"); len(v) == 1 {
			header = v[0]
		}
	}
	p, code, msg := s.authenticate(remoteIP(ctx), header, need, "grpc")
	if code != codes.OK {
		return nil, status.Error(code, msg)
	}
	return h(context.WithValue(ctx, principalKey, p), req)
}

// ---------------------------------------------------------------- operations

func (s *Server) header(n *node.Node, index uint64) *aegisv1.ResponseHeader {
	st := n.Status()
	return &aegisv1.ResponseHeader{NodeId: s.cfg.NodeID, Term: st.Term, Index: index, LeaderId: st.Lead}
}

func (s *Server) doPut(ctx context.Context, key, value []byte, ttl time.Duration) (*aegisv1.ResponseHeader, error) {
	if err := validatePut(key, value, ttl); err != nil {
		return nil, err
	}
	n, err := s.replica.current()
	if err != nil {
		return nil, err
	}
	var expireAt int64
	if ttl > 0 {
		expireAt = time.Now().Add(ttl).UnixMilli()
	}
	cmd, err := fsm.EncodePut(key, value, expireAt)
	if err != nil {
		return nil, err
	}
	res, err := n.Propose(ctx, cmd)
	if err != nil {
		return nil, err
	}
	return s.header(n, res.Index), nil
}

func (s *Server) doDelete(ctx context.Context, key []byte) (*aegisv1.ResponseHeader, bool, error) {
	if err := validateKey(key); err != nil {
		return nil, false, err
	}
	n, err := s.replica.current()
	if err != nil {
		return nil, false, err
	}
	cmd, err := fsm.EncodeDelete(key)
	if err != nil {
		return nil, false, err
	}
	res, err := n.Propose(ctx, cmd)
	if err != nil {
		return nil, false, err
	}
	return s.header(n, res.Index), res.Existed, nil
}

// readBarrier makes a read linearizable unless the caller opted into stale
// reads, and returns the index the read reflects.
func (s *Server) readBarrier(ctx context.Context, n *node.Node, c aegisv1.Consistency) (uint64, error) {
	if c == aegisv1.Consistency_CONSISTENCY_STALE {
		return n.Status().Applied, nil
	}
	return n.LinearizableRead(ctx)
}

func (s *Server) doGet(ctx context.Context, key []byte, c aegisv1.Consistency) (*aegisv1.GetResponse, error) {
	if err := validateKey(key); err != nil {
		return nil, err
	}
	n, err := s.replica.current()
	if err != nil {
		return nil, err
	}
	idx, err := s.readBarrier(ctx, n, c)
	if err != nil {
		return nil, err
	}
	v, exp, found, err := n.FSM().Get(key)
	if err != nil {
		return nil, err
	}
	return &aegisv1.GetResponse{Header: s.header(n, idx), Found: found, Value: v, ExpiresAtUnixMs: exp}, nil
}

func (s *Server) doScan(ctx context.Context, req *aegisv1.ScanRequest) (*aegisv1.ScanResponse, error) {
	limit, err := validateScan(req.GetPrefix(), req.GetStartAfter(), int(req.GetLimit()))
	if err != nil {
		return nil, err
	}
	n, err := s.replica.current()
	if err != nil {
		return nil, err
	}
	idx, err := s.readBarrier(ctx, n, req.GetConsistency())
	if err != nil {
		return nil, err
	}
	kvs, more, err := n.FSM().Scan(req.GetPrefix(), req.GetStartAfter(), limit, req.GetKeysOnly())
	if err != nil {
		return nil, err
	}
	resp := &aegisv1.ScanResponse{Header: s.header(n, idx), More: more, Items: make([]*aegisv1.KeyValue, len(kvs))}
	for i, kv := range kvs {
		resp.Items[i] = &aegisv1.KeyValue{Key: kv.Key, Value: kv.Value, ExpiresAtUnixMs: kv.ExpireAt}
	}
	return resp, nil
}

// ---------------------------------------------------------------- gRPC services

// Put implements aegisv1.KVServer.
func (s *Server) Put(ctx context.Context, req *aegisv1.PutRequest) (*aegisv1.PutResponse, error) {
	if req.GetTtlMs() < 0 || req.GetTtlMs() > MaxTTL.Milliseconds() {
		return nil, grpcError(errBadTTL)
	}
	h, err := s.doPut(ctx, req.GetKey(), req.GetValue(), time.Duration(req.GetTtlMs())*time.Millisecond)
	if err != nil {
		return nil, grpcError(err)
	}
	return &aegisv1.PutResponse{Header: h}, nil
}

// Get implements aegisv1.KVServer.
func (s *Server) Get(ctx context.Context, req *aegisv1.GetRequest) (*aegisv1.GetResponse, error) {
	resp, err := s.doGet(ctx, req.GetKey(), req.GetConsistency())
	return resp, grpcError(err)
}

// Delete implements aegisv1.KVServer.
func (s *Server) Delete(ctx context.Context, req *aegisv1.DeleteRequest) (*aegisv1.DeleteResponse, error) {
	h, existed, err := s.doDelete(ctx, req.GetKey())
	if err != nil {
		return nil, grpcError(err)
	}
	return &aegisv1.DeleteResponse{Header: h, Deleted: existed}, nil
}

// Scan implements aegisv1.KVServer.
func (s *Server) Scan(ctx context.Context, req *aegisv1.ScanRequest) (*aegisv1.ScanResponse, error) {
	resp, err := s.doScan(ctx, req)
	return resp, grpcError(err)
}

// Status implements aegisv1.ClusterServer.
func (s *Server) Status(context.Context, *aegisv1.StatusRequest) (*aegisv1.StatusResponse, error) {
	st, _, up := s.replica.Snapshot()
	ns := &aegisv1.NodeStatus{
		Id: s.cfg.NodeID, Role: st.Role, Term: st.Term, LeaderId: st.Lead, CommitIndex: st.Commit,
		AppliedIndex: st.Applied, FirstIndex: st.FirstIndex, LastIndex: st.LastIndex,
		SnapshotIndex: st.SnapshotIndex, Keys: uint64(max(st.Keys, 0)), Version: s.cfg.Version,
	}
	if !up {
		ns.Role = "down"
	}
	for _, p := range st.Progress {
		ns.Peers = append(ns.Peers, &aegisv1.PeerProgress{Id: p.ID, Match: p.Match, Next: p.Next, State: p.State, RecentActive: p.RecentActive})
	}
	return &aegisv1.StatusResponse{Node: ns}, nil
}
