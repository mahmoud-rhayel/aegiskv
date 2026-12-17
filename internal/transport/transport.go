// Package transport carries Raft traffic between AegisKV nodes over gRPC with
// mutual TLS.
//
// Each peer gets a dedicated sender goroutine with a bounded queue and a
// long-lived client stream; messages are batched per stream write. The queue
// never blocks the Raft loop: if a peer is slow the oldest traffic is dropped,
// which Raft tolerates by design (retransmission happens via heartbeats and
// probes). Snapshots are streamed in chunks on a separate RPC.
//
// The server side authenticates the caller's certificate, requires a node
// identity and rejects any message whose From field differs from the
// authenticated node id, so a compromised client certificate cannot inject
// Raft traffic and one node cannot impersonate another.
package transport

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
	"github.com/mahmoud-rhayel/aegiskv/internal/raft"
)

// ErrNotSent wraps forwarding failures that certainly happened before the
// request reached the peer (fault-injected block, refused dial). Callers may
// safely retry those; any other failure leaves the outcome unknown.
var ErrNotSent = errors.New("transport: request was not sent")

const (
	queueSize     = 4096
	maxBatch      = 128
	chunkSize     = 256 << 10
	maxMsgBytes   = 64 << 20
	snapshotLimit = 10 * time.Minute
)

// Handler is implemented by the node to receive peer traffic.
type Handler interface {
	// Step delivers a Raft message. It must not block for long.
	Step(m raft.Message)
	// ReceiveSnapshot consumes a snapshot stream, persists it and steps m.
	ReceiveSnapshot(ctx context.Context, m raft.Message, r io.Reader, sha256 func() []byte) error
	// Forward proposes a command on the leader on behalf of a follower.
	Forward(ctx context.Context, cmd []byte) (index, term uint64, result []byte, err error)
	// ReportUnreachable and ReportSnapshot feed delivery outcomes back to
	// Raft flow control. They must not block.
	ReportUnreachable(id uint64)
	ReportSnapshot(id uint64, failed bool)
}

// Config configures a Transport.
type Config struct {
	ID uint64
	// Peers maps node id to dial address for every other member.
	Peers map[uint64]string
	// ClientTLS is the node's client-side mTLS configuration.
	ClientTLS *tls.Config
	Faults    *Faults
	Logger    *slog.Logger
}

// PeerStats are per-peer traffic counters.
type PeerStats struct {
	Sent      map[string]uint64 `json:"sent"`
	Received  map[string]uint64 `json:"received"`
	Dropped   uint64            `json:"dropped"`
	Connected bool              `json:"connected"`
}

type counters struct {
	heartbeat, append_, vote, snapshot, other atomic.Uint64
}

func (c *counters) inc(cat string) {
	switch cat {
	case "heartbeat":
		c.heartbeat.Add(1)
	case "append":
		c.append_.Add(1)
	case "vote":
		c.vote.Add(1)
	case "snapshot":
		c.snapshot.Add(1)
	default:
		c.other.Add(1)
	}
}

func (c *counters) snapshotMap() map[string]uint64 {
	return map[string]uint64{
		"heartbeat": c.heartbeat.Load(), "append": c.append_.Load(), "vote": c.vote.Load(),
		"snapshot": c.snapshot.Load(), "other": c.other.Load(),
	}
}

// Transport sends and receives Raft traffic.
type Transport struct {
	aegisv1.UnimplementedRaftTransportServer
	cfg     Config
	handler atomic.Pointer[handlerBox]
	peers   map[uint64]*peerConn
	log     *slog.Logger
	wg      sync.WaitGroup
	ctx     context.Context
	cancel  context.CancelFunc
}

type handlerBox struct{ h Handler }

type outMsg struct {
	m  raft.Message
	at time.Time
}

type peerConn struct {
	id       uint64
	addr     string
	t        *Transport
	conn     *grpc.ClientConn
	client   aegisv1.RaftTransportClient
	queue    chan outMsg
	sent     counters
	recv     counters
	dropped  atomic.Uint64
	healthy  atomic.Bool
	lastWarn atomic.Int64
}

// New creates a transport. Call Start to begin sending.
func New(cfg Config) (*Transport, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Faults == nil {
		cfg.Faults = NewFaults()
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{cfg: cfg, peers: map[uint64]*peerConn{}, log: cfg.Logger, ctx: ctx, cancel: cancel}
	for id, addr := range cfg.Peers {
		if id == cfg.ID {
			continue
		}
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(credentials.NewTLS(cfg.ClientTLS)),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMsgBytes), grpc.MaxCallSendMsgSize(maxMsgBytes)),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 5 * time.Second, PermitWithoutStream: true}),
		)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("transport: dial %d (%s): %w", id, addr, err)
		}
		t.peers[id] = &peerConn{
			id: id, addr: addr, t: t, conn: conn,
			client: aegisv1.NewRaftTransportClient(conn),
			queue:  make(chan outMsg, queueSize),
		}
	}
	return t, nil
}

// SetHandler installs the receiver of inbound traffic (nil detaches it).
func (t *Transport) SetHandler(h Handler) {
	if h == nil {
		t.handler.Store(nil)
		return
	}
	t.handler.Store(&handlerBox{h: h})
}

func (t *Transport) getHandler() (Handler, error) {
	b := t.handler.Load()
	if b == nil {
		return nil, status.Error(codes.Unavailable, "node is not running")
	}
	return b.h, nil
}

func (t *Transport) reportUnreachable(id uint64) {
	if h, err := t.getHandler(); err == nil {
		h.ReportUnreachable(id)
	}
}

func (t *Transport) reportSnapshot(id uint64, failed bool) {
	if h, err := t.getHandler(); err == nil {
		h.ReportSnapshot(id, failed)
	}
}

// Faults returns the fault injector.
func (t *Transport) Faults() *Faults { return t.cfg.Faults }

// Start launches the per-peer sender goroutines.
func (t *Transport) Start() {
	for _, p := range t.peers {
		t.wg.Add(1)
		go p.run()
	}
}

// Stop terminates senders and closes connections.
func (t *Transport) Stop() {
	t.cancel()
	t.wg.Wait()
	for _, p := range t.peers {
		_ = p.conn.Close()
	}
}

// Send enqueues messages without blocking.
func (t *Transport) Send(msgs []raft.Message) {
	now := time.Now()
	for _, m := range msgs {
		p, ok := t.peers[m.To]
		if !ok {
			continue
		}
		select {
		case p.queue <- outMsg{m: m, at: now}:
		default:
			p.dropped.Add(1)
			t.reportUnreachable(m.To)
		}
	}
}

// Stats returns per-peer counters.
func (t *Transport) Stats() map[uint64]PeerStats {
	out := make(map[uint64]PeerStats, len(t.peers))
	for id, p := range t.peers {
		out[id] = PeerStats{Sent: p.sent.snapshotMap(), Received: p.recv.snapshotMap(), Dropped: p.dropped.Load(), Connected: p.healthy.Load()}
	}
	return out
}

func (p *peerConn) warn(msg string, err error) {
	now := time.Now().UnixNano()
	if now-p.lastWarn.Load() > int64(5*time.Second) {
		p.lastWarn.Store(now)
		p.t.log.Warn(msg, "peer", p.id, "addr", p.addr, "error", err)
	}
}

func (p *peerConn) run() {
	defer p.t.wg.Done()
	var stream aegisv1.RaftTransport_StreamClient
	var cancelStream context.CancelFunc
	closeStream := func() {
		if stream != nil {
			_, _ = stream.CloseAndRecv()
			cancelStream()
			stream = nil
		}
	}
	defer closeStream()
	batch := make([]*aegisv1.RaftMessage, 0, maxBatch)
	for {
		var first outMsg
		select {
		case <-p.t.ctx.Done():
			return
		case first = <-p.queue:
		}
		pending := []outMsg{first}
	drain:
		for len(pending) < maxBatch {
			select {
			case om := <-p.queue:
				pending = append(pending, om)
			default:
				break drain
			}
		}
		batch = batch[:0]
		faults := p.t.cfg.Faults
		for _, om := range pending {
			if d := faults.Delay(); d > 0 {
				if wait := time.Until(om.at.Add(d)); wait > 0 {
					select {
					case <-time.After(wait):
					case <-p.t.ctx.Done():
						return
					}
				}
			}
			if faults.Drop(p.id) {
				p.dropped.Add(1)
				continue
			}
			batch = append(batch, toProto(om.m))
			p.sent.inc(Category(om.m.Type))
		}
		if len(batch) == 0 {
			continue
		}
		if stream == nil {
			ctx, cancel := context.WithCancel(p.t.ctx)
			s, err := p.client.Stream(ctx)
			if err != nil {
				cancel()
				p.healthy.Store(false)
				p.warn("transport: open stream failed", err)
				p.t.reportUnreachable(p.id)
				p.backoff()
				continue
			}
			stream, cancelStream = s, cancel
		}
		if err := stream.Send(&aegisv1.RaftBatch{Messages: batch}); err != nil {
			_, rerr := stream.CloseAndRecv()
			cancelStream()
			stream = nil
			if rerr != nil {
				err = rerr
			}
			p.healthy.Store(false)
			p.warn("transport: send failed", err)
			p.t.reportUnreachable(p.id)
			p.backoff()
			continue
		}
		p.healthy.Store(true)
	}
}

func (p *peerConn) backoff() {
	select {
	case <-time.After(100 * time.Millisecond):
	case <-p.t.ctx.Done():
	}
}

// SendSnapshot streams the snapshot file at path to m.To asynchronously and
// reports the outcome through OnSnapshotStatus.
func (t *Transport) SendSnapshot(m raft.Message, path string) {
	p, ok := t.peers[m.To]
	if !ok {
		return
	}
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		err := t.sendSnapshot(p, m, path)
		if err != nil {
			t.log.Warn("transport: snapshot transfer failed", "peer", m.To, "index", m.Snapshot.Index, "error", err)
		} else {
			t.log.Info("transport: snapshot transferred", "peer", m.To, "index", m.Snapshot.Index)
		}
		t.reportSnapshot(m.To, err != nil)
	}()
}

func (t *Transport) sendSnapshot(p *peerConn, m raft.Message, path string) error {
	if t.cfg.Faults.Blocked(p.id) {
		return errors.New("peer unreachable (fault injected)")
	}
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	ctx, cancel := context.WithTimeout(t.ctx, snapshotLimit)
	defer cancel()
	stream, err := p.client.InstallSnapshot(ctx)
	if err != nil {
		return err
	}
	h := sha256.New()
	buf := make([]byte, chunkSize)
	first := true
	for {
		n, rerr := io.ReadFull(f, buf)
		if n > 0 {
			h.Write(buf[:n])
			chunk := &aegisv1.SnapshotChunk{Data: append([]byte(nil), buf[:n]...)}
			if first {
				chunk.Message = toProto(m)
				first = false
			}
			if err := stream.Send(chunk); err != nil {
				_, cerr := stream.CloseAndRecv()
				if cerr != nil {
					return cerr
				}
				return err
			}
		}
		if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
			break
		}
		if rerr != nil {
			return rerr
		}
	}
	final := &aegisv1.SnapshotChunk{Sha256: h.Sum(nil)}
	if first {
		final.Message = toProto(m)
	}
	if err := stream.Send(final); err != nil {
		return err
	}
	ack, err := stream.CloseAndRecv()
	if err != nil {
		return err
	}
	if !ack.GetAccepted() {
		return errors.New("snapshot rejected by peer")
	}
	p.sent.inc("snapshot")
	return nil
}

// ForwardTo sends a command to the leader.
func (t *Transport) ForwardTo(ctx context.Context, to uint64, cmd []byte) (index, term uint64, result []byte, err error) {
	p, ok := t.peers[to]
	if !ok {
		return 0, 0, nil, fmt.Errorf("transport: unknown peer %d", to)
	}
	if t.cfg.Faults.Blocked(to) {
		return 0, 0, nil, fmt.Errorf("%w: peer %d unreachable (fault injected)", ErrNotSent, to)
	}
	resp, err := p.client.Forward(ctx, &aegisv1.ForwardRequest{Command: cmd})
	if err != nil {
		// A dial failure means no byte of the request left this process.
		if st, ok := status.FromError(err); ok && st.Code() == codes.Unavailable &&
			strings.Contains(st.Message(), "Error while dialing") {
			return 0, 0, nil, fmt.Errorf("%w: %v", ErrNotSent, err)
		}
		return 0, 0, nil, err
	}
	return resp.GetIndex(), resp.GetTerm(), resp.GetResult(), nil
}

// ---------------------------------------------------------------- server side

// ServerOptions returns hardened gRPC server options for the peer listener.
func ServerOptions(serverTLS *tls.Config) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(serverTLS)),
		grpc.MaxRecvMsgSize(maxMsgBytes),
		grpc.MaxSendMsgSize(maxMsgBytes),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.MaxConcurrentStreams(256),
	}
}

// Register attaches the transport service to a gRPC server.
func (t *Transport) Register(s *grpc.Server) { aegisv1.RegisterRaftTransportServer(s, t) }

// authenticate returns the verified node id of the caller.
func (t *Transport) authenticate(ctx context.Context) (uint64, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return 0, status.Error(codes.Unauthenticated, "no peer information")
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return 0, status.Error(codes.Unauthenticated, "connection is not mutual TLS")
	}
	id, err := pki.PeerIdentity(&info.State)
	if err != nil || id.Kind != pki.KindNode {
		return 0, status.Error(codes.PermissionDenied, "peer endpoint requires a node certificate")
	}
	if _, member := t.peers[id.NodeID]; !member {
		return 0, status.Errorf(codes.PermissionDenied, "node %d is not a cluster member", id.NodeID)
	}
	return id.NodeID, nil
}

// Stream implements aegisv1.RaftTransportServer.
func (t *Transport) Stream(srv aegisv1.RaftTransport_StreamServer) error {
	from, err := t.authenticate(srv.Context())
	if err != nil {
		return err
	}
	p := t.peers[from]
	for {
		batch, err := srv.Recv()
		if err == io.EOF {
			return srv.SendAndClose(&aegisv1.StreamAck{})
		}
		if err != nil {
			return err
		}
		h, herr := t.getHandler()
		for _, pm := range batch.GetMessages() {
			m, ok := fromProto(pm)
			if !ok {
				return status.Error(codes.InvalidArgument, "malformed raft message")
			}
			if m.From != from || m.To != t.cfg.ID {
				t.log.Warn("transport: rejecting spoofed raft message", "authenticated", from, "claimed_from", m.From, "to", m.To)
				return status.Error(codes.PermissionDenied, "message sender does not match certificate identity")
			}
			if t.cfg.Faults.Blocked(from) || herr != nil {
				p.dropped.Add(1)
				continue
			}
			p.recv.inc(Category(m.Type))
			h.Step(m)
		}
	}
}

// snapshotReader adapts the chunk stream to an io.Reader.
type snapshotReader struct {
	srv  aegisv1.RaftTransport_InstallSnapshotServer
	buf  []byte
	sum  []byte
	done bool
}

func (r *snapshotReader) Read(p []byte) (int, error) {
	for len(r.buf) == 0 {
		if r.done {
			return 0, io.EOF
		}
		chunk, err := r.srv.Recv()
		if err == io.EOF {
			r.done = true
			return 0, io.EOF
		}
		if err != nil {
			return 0, err
		}
		if chunk.GetMessage() != nil {
			return 0, errors.New("unexpected message in snapshot body")
		}
		if s := chunk.GetSha256(); len(s) > 0 {
			r.sum = s
		}
		r.buf = chunk.GetData()
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

// InstallSnapshot implements aegisv1.RaftTransportServer.
func (t *Transport) InstallSnapshot(srv aegisv1.RaftTransport_InstallSnapshotServer) error {
	from, err := t.authenticate(srv.Context())
	if err != nil {
		return err
	}
	first, err := srv.Recv()
	if err != nil {
		return err
	}
	m, ok := fromProto(first.GetMessage())
	if !ok || m.Type != raft.MsgSnap || m.Snapshot == nil || m.From != from || m.To != t.cfg.ID {
		return status.Error(codes.InvalidArgument, "first chunk must carry a valid MsgSnap from the authenticated node")
	}
	if t.cfg.Faults.Blocked(from) {
		return status.Error(codes.Unavailable, "partitioned (fault injected)")
	}
	h, err := t.getHandler()
	if err != nil {
		return err
	}
	r := &snapshotReader{srv: srv, buf: first.GetData(), sum: first.GetSha256()}
	if err := h.ReceiveSnapshot(srv.Context(), m, r, func() []byte { return r.sum }); err != nil {
		t.log.Warn("transport: rejected snapshot", "from", from, "error", err)
		return status.Errorf(codes.InvalidArgument, "snapshot rejected: %v", err)
	}
	t.peers[from].recv.inc("snapshot")
	return srv.SendAndClose(&aegisv1.SnapshotAck{Accepted: true})
}

// Forward implements aegisv1.RaftTransportServer.
func (t *Transport) Forward(ctx context.Context, req *aegisv1.ForwardRequest) (*aegisv1.ForwardResponse, error) {
	from, err := t.authenticate(ctx)
	if err != nil {
		return nil, err
	}
	// Both rejections below happen before the command is proposed, so they
	// use FailedPrecondition: the caller knows it is safe to retry.
	if t.cfg.Faults.Blocked(from) {
		return nil, status.Error(codes.FailedPrecondition, "partitioned (fault injected)")
	}
	h, err := t.getHandler()
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, "node is not running")
	}
	idx, term, res, err := h.Forward(ctx, req.GetCommand())
	if err != nil {
		return nil, err
	}
	return &aegisv1.ForwardResponse{Index: idx, Term: term, Result: res}, nil
}
