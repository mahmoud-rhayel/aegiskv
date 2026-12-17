package client

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
)

// fakeKV answers Put and Get from a shared script, one error per call
// (nil = success), and records which endpoint each call reached.
type fakeKV struct {
	aegisv1.KVClient
	id     int
	script *script
}

type script struct {
	mu    sync.Mutex
	errs  []error
	calls []int
}

func (s *script) next(id int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, id)
	if len(s.errs) == 0 {
		return nil
	}
	err := s.errs[0]
	s.errs = s.errs[1:]
	return err
}

func (f fakeKV) Put(context.Context, *aegisv1.PutRequest, ...grpc.CallOption) (*aegisv1.PutResponse, error) {
	if err := f.script.next(f.id); err != nil {
		return nil, err
	}
	return &aegisv1.PutResponse{Header: &aegisv1.ResponseHeader{NodeId: uint64(f.id)}}, nil
}

func (f fakeKV) Get(context.Context, *aegisv1.GetRequest, ...grpc.CallOption) (*aegisv1.GetResponse, error) {
	if err := f.script.next(f.id); err != nil {
		return nil, err
	}
	return &aegisv1.GetResponse{Found: true}, nil
}

func newFake(endpoints int, errs ...error) (*Client, *script) {
	s := &script{errs: errs}
	c := &Client{cfg: Config{RequestTimeout: 5 * time.Second, MaxAttempts: 2 * endpoints}}
	for i := 0; i < endpoints; i++ {
		c.kv = append(c.kv, fakeKV{id: i, script: s})
	}
	return c, s
}

var (
	replicaDown = status.Error(codes.Unavailable, "replica is down; retry another node")
	noLeader    = status.Error(codes.Unavailable, "no leader available; retry shortly")
	dialFailed  = status.Error(codes.Unavailable, "connection error: desc = \"transport: Error while dialing: dial tcp: connection refused\"")
	connReset   = status.Error(codes.Unavailable, "error reading from server: connection reset by peer")
	limited     = status.Error(codes.ResourceExhausted, "rate limit exceeded")
	aborted     = status.Error(codes.Aborted, "leadership changed; outcome unknown")
	timedOut    = status.Error(codes.DeadlineExceeded, "deadline exceeded; outcome unknown")
	invalid     = status.Error(codes.InvalidArgument, "key too large")
)

// Writes are retried only when the error proves the request never ran;
// anything that may have executed is returned to the caller unchanged.
func TestWriteRetryContract(t *testing.T) {
	cases := []struct {
		name     string
		errs     []error
		wantCode codes.Code
		attempts int
	}{
		{"success", nil, codes.OK, 1},
		{"replica down then ok", []error{replicaDown}, codes.OK, 2},
		{"no leader then ok", []error{noLeader, noLeader}, codes.OK, 3},
		{"dial failure then ok", []error{dialFailed}, codes.OK, 2},
		{"rate limited then ok", []error{limited}, codes.OK, 2},
		{"leadership changed: outcome unknown", []error{aborted}, codes.Aborted, 1},
		{"timeout: outcome unknown", []error{timedOut}, codes.DeadlineExceeded, 1},
		{"connection reset: outcome unknown", []error{connReset}, codes.Unavailable, 1},
		{"invalid argument", []error{invalid}, codes.InvalidArgument, 1},
		{"refused everywhere", []error{replicaDown, replicaDown, replicaDown, replicaDown, replicaDown, replicaDown}, codes.Unavailable, 6},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, s := newFake(3, tc.errs...)
			_, err := c.Put(context.Background(), []byte("k"), []byte("v"), 0)
			if got := status.Code(err); got != tc.wantCode {
				t.Fatalf("code = %v (%v), want %v", got, err, tc.wantCode)
			}
			if len(s.calls) != tc.attempts {
				t.Fatalf("attempts = %d, want %d", len(s.calls), tc.attempts)
			}
			for i := 1; i < len(s.calls); i++ {
				if s.calls[i] == s.calls[i-1] {
					t.Fatalf("retry hit the same endpoint twice in a row: %v", s.calls)
				}
			}
		})
	}
}

// Reads are idempotent: transient failures, including timeouts and lost
// leadership, are retried on another endpoint.
func TestReadsRetryTransientErrors(t *testing.T) {
	c, s := newFake(3, timedOut, aborted, connReset)
	resp, err := c.Get(context.Background(), []byte("k"))
	if err != nil || !resp.GetFound() {
		t.Fatalf("Get = %v, %v", resp, err)
	}
	if len(s.calls) != 4 {
		t.Fatalf("attempts = %d, want 4", len(s.calls))
	}

	c, s = newFake(3, invalid)
	if _, err := c.Get(context.Background(), []byte("k")); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Get = %v, want InvalidArgument without retry", err)
	}
	if len(s.calls) != 1 {
		t.Fatalf("attempts = %d, want 1", len(s.calls))
	}
}

// Requests spread across endpoints in round-robin order.
func TestRoundRobin(t *testing.T) {
	c, s := newFake(3)
	for i := 0; i < 6; i++ {
		if _, err := c.Get(context.Background(), []byte("k")); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[int]int{}
	for _, id := range s.calls {
		seen[id]++
	}
	if len(seen) != 3 || seen[0] != 2 || seen[1] != 2 || seen[2] != 2 {
		t.Fatalf("distribution = %v, want 2 per endpoint", seen)
	}
}

// A cancelled or expired context stops the retry loop at once.
func TestContextStopsRetries(t *testing.T) {
	c, s := newFake(3, replicaDown, replicaDown, replicaDown, replicaDown, replicaDown, replicaDown)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Put(ctx, []byte("k"), []byte("v"), 0); err == nil {
		t.Fatal("Put succeeded with a cancelled context")
	}
	if len(s.calls) != 1 {
		t.Fatalf("attempts = %d after cancellation, want 1", len(s.calls))
	}
}

func TestNewValidatesConfig(t *testing.T) {
	if _, err := New(Config{Token: "x"}); err == nil {
		t.Fatal("New accepted no endpoints")
	}
	if _, err := New(Config{Endpoints: []string{"127.0.0.1:1"}}); err == nil {
		t.Fatal("New accepted no token")
	}
	if _, err := New(Config{Endpoints: []string{"127.0.0.1:1"}, Token: "x", CAFile: "/nonexistent/ca.crt"}); err == nil {
		t.Fatal("New accepted unreadable TLS material")
	}
}

func TestErrorClassifiers(t *testing.T) {
	for _, err := range []error{replicaDown, noLeader, dialFailed, limited} {
		if !notExecuted(err) {
			t.Errorf("notExecuted(%v) = false", err)
		}
	}
	for _, err := range []error{connReset, aborted, timedOut, invalid, errors.New("plain")} {
		if notExecuted(err) {
			t.Errorf("notExecuted(%v) = true", err)
		}
	}
	for _, err := range []error{connReset, aborted, timedOut, limited} {
		if !transient(err) {
			t.Errorf("transient(%v) = false", err)
		}
	}
	if transient(invalid) {
		t.Error("InvalidArgument classified as transient")
	}
}
