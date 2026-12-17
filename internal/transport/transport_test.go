package transport

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
	"github.com/mahmoud-rhayel/aegiskv/internal/raft"
)

type recorder struct {
	mu   sync.Mutex
	msgs []raft.Message
}

func (r *recorder) Step(m raft.Message) {
	r.mu.Lock()
	r.msgs = append(r.msgs, m)
	r.mu.Unlock()
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.msgs)
}

func (r *recorder) ReceiveSnapshot(_ context.Context, m raft.Message, rd io.Reader, _ func() []byte) error {
	_, err := io.Copy(io.Discard, rd)
	r.Step(m)
	return err
}

func (r *recorder) Forward(context.Context, []byte) (uint64, uint64, []byte, error) {
	return 7, 3, nil, nil
}
func (r *recorder) ReportUnreachable(uint64)    {}
func (r *recorder) ReportSnapshot(uint64, bool) {}

type fixture struct {
	dir  string
	ca   *pki.CA
	addr string
	tr   *Transport
	rec  *recorder
}

func writeIdentity(t *testing.T, dir, name string, ca *pki.CA, certPEM, keyPEM []byte) pki.Files {
	t.Helper()
	d := filepath.Join(dir, name)
	if err := os.MkdirAll(d, 0o700); err != nil {
		t.Fatal(err)
	}
	f := pki.Files{CA: filepath.Join(d, "ca.crt"), Cert: filepath.Join(d, "tls.crt"), Key: filepath.Join(d, "tls.key")}
	for path, data := range map[string][]byte{f.CA: ca.CertPEM(), f.Cert: certPEM, f.Key: keyPEM} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// newFixture serves node 1's transport; nodes 2 and 3 are members.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	fx := &fixture{dir: t.TempDir(), rec: &recorder{}}
	var err error
	if fx.ca, err = pki.NewCA("test", time.Hour); err != nil {
		t.Fatal(err)
	}
	c, k, err := fx.ca.IssueNode(1, []string{"127.0.0.1"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	files := writeIdentity(t, fx.dir, "node1", fx.ca, c, k)
	serverTLS, err := pki.ServerConfig(files)
	if err != nil {
		t.Fatal(err)
	}
	clientTLS, err := pki.ClientConfig(files)
	if err != nil {
		t.Fatal(err)
	}
	fx.tr, err = New(Config{ID: 1, Peers: map[uint64]string{2: "127.0.0.1:1", 3: "127.0.0.1:1"}, ClientTLS: clientTLS})
	if err != nil {
		t.Fatal(err)
	}
	fx.tr.SetHandler(fx.rec)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fx.addr = lis.Addr().String()
	srv := grpc.NewServer(ServerOptions(serverTLS)...)
	fx.tr.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return fx
}

func (fx *fixture) dial(t *testing.T, ca *pki.CA, certPEM, keyPEM []byte, name string) aegisv1.RaftTransportClient {
	t.Helper()
	files := writeIdentity(t, fx.dir, name, ca, certPEM, keyPEM)
	cfg, err := pki.ClientConfig(files)
	if err != nil {
		t.Fatal(err)
	}
	if ca != fx.ca {
		// Trust the real server so that only *our* certificate is foreign.
		pool, err := pki.LoadPool(filepath.Join(fx.dir, "node1", "ca.crt"))
		if err != nil {
			t.Fatal(err)
		}
		cfg.RootCAs = pool
	}
	conn, err := grpc.NewClient(fx.addr, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return aegisv1.NewRaftTransportClient(conn)
}

func sendBatch(c aegisv1.RaftTransportClient, msgs ...*aegisv1.RaftMessage) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := c.Stream(ctx)
	if err != nil {
		return err
	}
	if err := s.Send(&aegisv1.RaftBatch{Messages: msgs}); err != nil && err != io.EOF {
		return err
	}
	_, err = s.CloseAndRecv()
	return err
}

func heartbeat(from, to uint64) *aegisv1.RaftMessage {
	return toProto(raft.Message{Type: raft.MsgHeartbeat, From: from, To: to, Term: 1})
}

func TestStreamAcceptsAuthenticatedMember(t *testing.T) {
	fx := newFixture(t)
	c, k, _ := fx.ca.IssueNode(2, []string{"127.0.0.1"}, time.Hour)
	cl := fx.dial(t, fx.ca, c, k, "node2")
	if err := sendBatch(cl, heartbeat(2, 1), heartbeat(2, 1)); err != nil {
		t.Fatal(err)
	}
	if got := fx.rec.count(); got != 2 {
		t.Fatalf("delivered %d messages, want 2", got)
	}
	if st := fx.tr.Stats()[2]; st.Received["heartbeat"] != 2 {
		t.Fatalf("receive counters = %+v", st.Received)
	}
}

func TestStreamRejectsSpoofedSender(t *testing.T) {
	fx := newFixture(t)
	c, k, _ := fx.ca.IssueNode(2, []string{"127.0.0.1"}, time.Hour)
	cl := fx.dial(t, fx.ca, c, k, "node2")
	// Node 2 claims to be node 3.
	err := sendBatch(cl, heartbeat(3, 1))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("spoofed From: err = %v, want PermissionDenied", err)
	}
	// Node 2 addresses a message to node 3 through node 1.
	err = sendBatch(cl, heartbeat(2, 3))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("misrouted To: err = %v, want PermissionDenied", err)
	}
	if fx.rec.count() != 0 {
		t.Fatal("spoofed message reached the raft core")
	}
}

func TestStreamRejectsClientAndNonMemberCertificates(t *testing.T) {
	fx := newFixture(t)
	c, k, err := fx.ca.IssueClient("alice", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := sendBatch(fx.dial(t, fx.ca, c, k, "alice"), heartbeat(2, 1)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("client certificate on peer port: err = %v, want PermissionDenied", err)
	}
	c, k, _ = fx.ca.IssueNode(9, []string{"127.0.0.1"}, time.Hour)
	if err := sendBatch(fx.dial(t, fx.ca, c, k, "node9"), heartbeat(9, 1)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("non-member node: err = %v, want PermissionDenied", err)
	}
	if fx.rec.count() != 0 {
		t.Fatal("unauthorised message reached the raft core")
	}
}

func TestForeignCARejectedAtHandshake(t *testing.T) {
	fx := newFixture(t)
	rogue, err := pki.NewCA("rogue", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	c, k, _ := rogue.IssueNode(2, []string{"127.0.0.1"}, time.Hour)
	err = sendBatch(fx.dial(t, rogue, c, k, "rogue2"), heartbeat(2, 1))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("rogue CA: err = %v, want Unavailable (handshake failure)", err)
	}
	if fx.rec.count() != 0 {
		t.Fatal("message from a foreign CA reached the raft core")
	}
}

func TestTLS12Rejected(t *testing.T) {
	fx := newFixture(t)
	conn, err := tls.Dial("tcp", fx.addr, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12}) // #nosec G402 -- verifying the server refuses TLS 1.2
	if err == nil {
		_ = conn.Close()
		t.Fatal("server accepted a TLS 1.2 handshake")
	}
}

func TestForwardRequiresMembership(t *testing.T) {
	fx := newFixture(t)
	c, k, _ := fx.ca.IssueClient("mallory", time.Hour)
	_, err := fx.dial(t, fx.ca, c, k, "mallory").Forward(context.Background(), &aegisv1.ForwardRequest{Command: []byte("x")})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("client forwarding: err = %v, want PermissionDenied", err)
	}
	c, k, _ = fx.ca.IssueNode(3, []string{"127.0.0.1"}, time.Hour)
	resp, err := fx.dial(t, fx.ca, c, k, "node3").Forward(context.Background(), &aegisv1.ForwardRequest{Command: []byte("x")})
	if err != nil || resp.GetIndex() != 7 || resp.GetTerm() != 3 {
		t.Fatalf("member forwarding: %v %v", resp, err)
	}
	// A partitioned member is refused before anything is proposed.
	fx.tr.Faults().Set(FaultState{BlockedPeers: []uint64{3}})
	_, err = fx.dial(t, fx.ca, c, k, "node3b").Forward(context.Background(), &aegisv1.ForwardRequest{Command: []byte("x")})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("partitioned forwarding: err = %v, want FailedPrecondition", err)
	}
}

func TestConvertRejectsLocalAndUnknownTypes(t *testing.T) {
	for _, mt := range []raft.MessageType{raft.MsgHup, raft.MsgBeat, raft.MsgProp} {
		if !mt.IsLocal() {
			continue
		}
		if _, ok := fromProto(toProto(raft.Message{Type: mt, From: 2, To: 1})); ok {
			t.Fatalf("local message type %v accepted from the wire", mt)
		}
	}
	if _, ok := fromProto(&aegisv1.RaftMessage{Type: 250}); ok {
		t.Fatal("unknown message type accepted")
	}
	bad := toProto(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Entries: []raft.Entry{{Index: 1, Term: 1}}})
	bad.Entries[0].Type = 42
	if _, ok := fromProto(bad); ok {
		t.Fatal("unknown entry type accepted")
	}
	in := raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: 4, LogTerm: 3, Index: 9, Commit: 8,
		Entries: []raft.Entry{{Index: 10, Term: 4, Type: raft.EntryNoop}, {Index: 11, Term: 4, Data: []byte("x")}}}
	out, ok := fromProto(toProto(in))
	if !ok || out.Term != 4 || len(out.Entries) != 2 || out.Entries[0].Type != raft.EntryNoop || string(out.Entries[1].Data) != "x" {
		t.Fatalf("round trip mismatch: %+v", out)
	}
}

func TestFaultsDropAndDelay(t *testing.T) {
	f := NewFaults()
	if f.Drop(2) || f.Delay() != 0 {
		t.Fatal("fresh injector must be transparent")
	}
	f.Set(FaultState{BlockedPeers: []uint64{2}, LatencyMs: 20})
	if !f.Drop(2) || f.Drop(3) || !f.Blocked(2) {
		t.Fatal("blocked peer handling wrong")
	}
	if d := f.Delay(); d < 20*time.Millisecond {
		t.Fatalf("delay = %v", d)
	}
	f.SetIsolated(true)
	if !f.Drop(3) || !f.State().Isolated {
		t.Fatal("isolation must drop all traffic")
	}
	f.Heal()
	if f.Drop(2) || f.Drop(3) || f.Delay() != 0 {
		t.Fatal("heal must clear every fault")
	}
}
