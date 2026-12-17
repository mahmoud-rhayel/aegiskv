package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mahmoud-rhayel/aegiskv/client"
	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
	"github.com/mahmoud-rhayel/aegiskv/internal/auth"
	"github.com/mahmoud-rhayel/aegiskv/internal/metrics"
	"github.com/mahmoud-rhayel/aegiskv/internal/node"
	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
	"github.com/mahmoud-rhayel/aegiskv/internal/telemetry"
	"github.com/mahmoud-rhayel/aegiskv/internal/transport"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

type testEnv struct {
	dir     string
	ca      *pki.CA
	tokens  map[auth.Role]string
	servers map[uint64]*Server
	cancel  map[uint64]context.CancelFunc
	done    map[uint64]chan error
	grpc    map[uint64]string
	http    map[uint64]string
	admin   pki.Files
}

func write(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func newEnv(t *testing.T, size int) *testEnv {
	t.Helper()
	env := &testEnv{
		dir: t.TempDir(), tokens: map[auth.Role]string{}, servers: map[uint64]*Server{},
		cancel: map[uint64]context.CancelFunc{}, done: map[uint64]chan error{},
		grpc: map[uint64]string{}, http: map[uint64]string{},
	}
	var err error
	if env.ca, err = pki.NewCA("server-test", time.Hour); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(env.dir, "ca.crt"), env.ca.CertPEM())
	c, k, err := env.ca.IssueClient("admin", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	env.admin = pki.Files{CA: filepath.Join(env.dir, "ca.crt"), Cert: filepath.Join(env.dir, "admin.crt"), Key: filepath.Join(env.dir, "admin.key")}
	write(t, env.admin.Cert, c)
	write(t, env.admin.Key, k)

	var recs []auth.TokenRecord
	for _, role := range []auth.Role{auth.RoleAdmin, auth.RoleReadWrite, auth.RoleReadOnly} {
		tok, rec, err := auth.NewToken(string(role)+"-user", role, 0)
		if err != nil {
			t.Fatal(err)
		}
		env.tokens[role] = tok
		recs = append(recs, rec)
	}
	if err := auth.WriteFile(filepath.Join(env.dir, "tokens.json"), &auth.File{Tokens: recs}, 0o600); err != nil {
		t.Fatal(err)
	}
	kr, err := seal.GenerateKeyring()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := seal.MarshalKeyring(kr)
	if err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(env.dir, "keys.json"), raw)

	peers := map[uint64]string{}
	for i := 1; i <= size; i++ {
		id := uint64(i)
		peers[id] = freeAddr(t)
		env.grpc[id] = freeAddr(t)
		env.http[id] = freeAddr(t)
		c, k, err := env.ca.IssueNode(id, []string{"127.0.0.1", "localhost"}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		write(t, filepath.Join(env.dir, fmt.Sprint("node", id), "node.crt"), c)
		write(t, filepath.Join(env.dir, fmt.Sprint("node", id), "node.key"), k)
	}
	for id := range peers {
		cfg := Config{
			NodeID: id, Peers: peers, DataDir: filepath.Join(env.dir, fmt.Sprint("node", id), "data"),
			ClientAddr: env.grpc[id], PeerAddr: peers[id], HTTPAddr: env.http[id],
			TLS: pki.Files{CA: filepath.Join(env.dir, "ca.crt"), Cert: filepath.Join(env.dir, fmt.Sprint("node", id), "node.crt"),
				Key: filepath.Join(env.dir, fmt.Sprint("node", id), "node.key")},
			TokensFile: filepath.Join(env.dir, "tokens.json"), KeyFile: filepath.Join(env.dir, "keys.json"),
			RateLimit: 0, AuthFailRate: 2, ChaosEnabled: true, NoSync: true, TickInterval: 20 * time.Millisecond,
			Logger: slog.New(slog.DiscardHandler), Version: "test",
		}
		s, err := New(cfg)
		if err != nil {
			t.Fatalf("node %d: %v", id, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		env.servers[id], env.cancel[id], env.done[id] = s, cancel, done
	}
	t.Cleanup(func() {
		for id, cancel := range env.cancel {
			cancel()
			if err := <-env.done[id]; err != nil {
				t.Errorf("node %d run: %v", id, err)
			}
		}
	})
	return env
}

func (e *testEnv) client(t *testing.T, role auth.Role) *client.Client {
	t.Helper()
	var eps []string
	for id := uint64(1); id <= uint64(len(e.grpc)); id++ {
		eps = append(eps, e.grpc[id])
	}
	c, err := client.New(client.Config{Endpoints: eps, CAFile: e.admin.CA, CertFile: e.admin.Cert, KeyFile: e.admin.Key, Token: e.tokens[role]})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func (e *testEnv) httpClient(t *testing.T, withCert bool) *http.Client {
	t.Helper()
	cfg, err := pki.ClientConfig(e.admin)
	if err != nil {
		t.Fatal(err)
	}
	if !withCert {
		cfg.GetClientCertificate = nil
		cfg.Certificates = nil
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}, Timeout: 10 * time.Second}
}

func (e *testEnv) do(t *testing.T, hc *http.Client, method string, id uint64, path, token string, body []byte) (int, map[string]any) {
	t.Helper()
	return e.doCT(t, hc, method, id, path, token, "application/json", body)
}

// doCT is do with an explicit Content-Type ("" sends none).
func (e *testEnv) doCT(t *testing.T, hc *http.Client, method string, id uint64, path, token, contentType string, body []byte) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, "https://"+e.http[id]+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out
}

func (e *testEnv) waitLeader(t *testing.T) uint64 {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for id, s := range e.servers {
			st, _, up := s.replica.Snapshot()
			if up && st.Role == "leader" {
				return id
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader")
	return 0
}

func TestServerEndToEnd(t *testing.T) {
	env := newEnv(t, 3)
	env.waitLeader(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("grpc_kv", func(t *testing.T) {
		c := env.client(t, auth.RoleReadWrite)
		for i := 0; i < 20; i++ {
			if _, err := c.Put(ctx, []byte(fmt.Sprintf("user/%02d", i)), []byte(fmt.Sprint("v", i)), 0); err != nil {
				t.Fatal(err)
			}
		}
		got, err := c.Get(ctx, []byte("user/07"))
		if err != nil || !got.GetFound() || string(got.GetValue()) != "v7" {
			t.Fatalf("get: %v %v", got, err)
		}
		stale, err := c.Get(ctx, []byte("user/07"), client.Stale())
		if err != nil || stale.GetHeader().GetNodeId() == 0 {
			t.Fatalf("stale get: %v %v", stale, err)
		}
		page, err := c.Scan(ctx, &aegisv1.ScanRequest{Prefix: []byte("user/"), Limit: 5})
		if err != nil || len(page.GetItems()) != 5 || !page.GetMore() || string(page.GetItems()[0].GetKey()) != "user/00" {
			t.Fatalf("scan: %v %v", page, err)
		}
		next, err := c.Scan(ctx, &aegisv1.ScanRequest{Prefix: []byte("user/"), StartAfter: []byte("user/04"), Limit: 100, KeysOnly: true})
		if err != nil || len(next.GetItems()) != 15 || next.GetMore() || len(next.GetItems()[0].GetValue()) != 0 {
			t.Fatalf("scan page 2: %v %v", next, err)
		}
		existed, err := c.Delete(ctx, []byte("user/07"))
		if err != nil || !existed {
			t.Fatalf("delete: %v %v", existed, err)
		}
		if again, err := c.Delete(ctx, []byte("user/07")); err != nil || again {
			t.Fatalf("second delete: %v %v", again, err)
		}
		if _, err := c.Put(ctx, []byte("ephemeral"), []byte("x"), 300*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
		if got, err := c.Get(ctx, []byte("ephemeral")); err != nil || got.GetFound() {
			t.Fatalf("expired key still visible: %v %v", got, err)
		}
	})

	t.Run("grpc_validation", func(t *testing.T) {
		c := env.client(t, auth.RoleAdmin)
		cases := []struct {
			name string
			err  error
		}{
			{"empty key", func() error { _, err := c.Put(ctx, nil, []byte("v"), 0); return err }()},
			{"huge key", func() error { _, err := c.Put(ctx, bytes.Repeat([]byte("k"), 2048), nil, 0); return err }()},
			{"huge value", func() error { _, err := c.Put(ctx, []byte("k"), make([]byte, 1<<20+1), 0); return err }()},
			{"negative ttl", func() error { _, err := c.Put(ctx, []byte("k"), nil, -time.Second); return err }()},
			{"scan limit", func() error { _, err := c.Scan(ctx, &aegisv1.ScanRequest{Limit: 5000}); return err }()},
		}
		for _, tc := range cases {
			if status.Code(tc.err) != codes.InvalidArgument {
				t.Errorf("%s: %v, want InvalidArgument", tc.name, tc.err)
			}
		}
	})

	t.Run("grpc_rbac", func(t *testing.T) {
		ro := env.client(t, auth.RoleReadOnly)
		if _, err := ro.Put(ctx, []byte("k"), []byte("v"), 0); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("readonly put: %v", err)
		}
		if _, err := ro.Get(ctx, []byte("user/01")); err != nil {
			t.Fatalf("readonly get: %v", err)
		}
		if res := ro.StatusAll(ctx); res[0].Err != nil || res[0].Status.GetVersion() != "test" {
			t.Fatalf("readonly status: %+v", res[0])
		}
	})

	t.Run("grpc_auth_failures_are_throttled", func(t *testing.T) {
		bad, err := client.New(client.Config{Endpoints: []string{env.grpc[1]}, CAFile: env.admin.CA, CertFile: env.admin.Cert,
			KeyFile: env.admin.Key, Token: "aegis_000000000000_" + strings.Repeat("A", 43), MaxAttempts: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer bad.Close()
		var codesSeen []codes.Code
		for i := 0; i < 15; i++ {
			_, err := bad.Get(ctx, []byte("k"))
			codesSeen = append(codesSeen, status.Code(err))
		}
		if codesSeen[0] != codes.Unauthenticated || codesSeen[len(codesSeen)-1] != codes.ResourceExhausted {
			t.Fatalf("auth failure codes = %v", codesSeen)
		}
		// A valid client behind the same address is not locked out.
		good := env.client(t, auth.RoleReadOnly)
		if _, err := good.Get(ctx, []byte("user/01")); err != nil {
			t.Fatalf("valid token rejected after another client's failures: %v", err)
		}
	})

	t.Run("http_api", func(t *testing.T) {
		hc := env.httpClient(t, true)
		admin, rw, ro := env.tokens[auth.RoleAdmin], env.tokens[auth.RoleReadWrite], env.tokens[auth.RoleReadOnly]
		if code, body := env.do(t, hc, "GET", 2, "/healthz", "", nil); code != 200 || body["status"] != "ok" {
			t.Fatalf("healthz: %d %v", code, body)
		}
		if code, body := env.do(t, hc, "GET", 2, "/readyz", "", nil); code != 200 || body["ready"] != true {
			t.Fatalf("readyz: %d %v", code, body)
		}
		if code, _ := env.do(t, hc, "GET", 2, "/v1/kv/user/01", "", nil); code != http.StatusUnauthorized {
			t.Fatalf("no token: %d", code)
		}
		if code, _ := env.do(t, hc, "PUT", 2, "/v1/kv/http/a?ttl=1h", ro, []byte("x")); code != http.StatusForbidden {
			t.Fatalf("readonly put: %d", code)
		}
		if code, body := env.do(t, hc, "PUT", 2, "/v1/kv/http/a?ttl=1h", rw, []byte("héllo")); code != 200 || body["ok"] != true {
			t.Fatalf("put: %d %v", code, body)
		}
		code, body := env.do(t, hc, "GET", 3, "/v1/kv/http/a", ro, nil)
		item, _ := body["item"].(map[string]any)
		if code != 200 || item["value"] != "héllo" || item["expires_at_unix_ms"] == nil {
			t.Fatalf("get: %d %v", code, body)
		}
		if code, _ := env.do(t, hc, "PUT", 2, "/v1/kv/bin", rw, []byte{0xff, 0xfe}); code != 200 {
			t.Fatalf("binary put: %d", code)
		}
		if _, body := env.do(t, hc, "GET", 1, "/v1/kv/bin", rw, nil); fmt.Sprint(body["item"]) != "map[key:bin value_base64://4=]" {
			t.Fatalf("binary get: %v", body)
		}
		if code, _ := env.do(t, hc, "GET", 1, "/v1/kv/missing", rw, nil); code != http.StatusNotFound {
			t.Fatalf("missing key: %d", code)
		}
		if code, body := env.do(t, hc, "GET", 1, "/v1/kv?prefix=http/&limit=10", ro, nil); code != 200 || len(body["items"].([]any)) != 1 {
			t.Fatalf("scan: %d %v", code, body)
		}
		if code, _ := env.do(t, hc, "PUT", 1, "/v1/kv/big", rw, make([]byte, 2<<20)); code != http.StatusBadRequest {
			t.Fatalf("oversized body: %d", code)
		}
		if code, _ := env.do(t, hc, "PUT", 1, "/v1/kv/k?ttl=-5s", rw, nil); code != http.StatusBadRequest {
			t.Fatalf("bad ttl: %d", code)
		}
		if code, _ := env.do(t, hc, "GET", 1, "/v1/kv?limit=99999", rw, nil); code != http.StatusBadRequest {
			t.Fatalf("bad limit: %d", code)
		}
		if code, _ := env.do(t, hc, "PUT", 1, "/v1/chaos/faults", admin, []byte(`{"latency_ms": 1, "evil": true}`)); code != http.StatusBadRequest {
			t.Fatalf("unknown JSON field: %d", code)
		}
		if code, _ := env.do(t, hc, "PUT", 1, "/v1/chaos/faults", rw, []byte(`{}`)); code != http.StatusForbidden {
			t.Fatalf("readwrite chaos: %d", code)
		}
		if code, _ := env.do(t, hc, "PUT", 1, "/v1/chaos/faults", admin, []byte(`{"blocked_peers":[1]}`)); code != http.StatusBadRequest {
			t.Fatalf("self block: %d", code)
		}
		if code, _ := env.do(t, hc, "GET", 1, "/nope", admin, nil); code != http.StatusNotFound {
			t.Fatalf("unknown path: %d", code)
		}
		// Admin endpoints accept only JSON, so a cross-site "simple" request
		// (form, text/plain, multipart: no CORS preflight) relayed by a
		// credential-injecting proxy can never trigger them.
		for _, ct := range []string{"", "text/plain", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x"} {
			if code, _ := env.doCT(t, hc, "POST", 1, "/v1/chaos/crash", admin, ct, nil); code != http.StatusUnsupportedMediaType {
				t.Fatalf("chaos crash with Content-Type %q: %d", ct, code)
			}
			if code, _ := env.doCT(t, hc, "POST", 1, "/v1/cluster/transfer-leader", admin, ct, []byte(`{}`)); code != http.StatusUnsupportedMediaType {
				t.Fatalf("transfer-leader with Content-Type %q: %d", ct, code)
			}
		}
		if code, _ := env.doCT(t, hc, "PUT", 1, "/v1/chaos/faults", admin, "application/json; charset=utf-8", []byte(`{}`)); code != 200 {
			t.Fatalf("JSON with parameters must be accepted: %d", code)
		}
		if code, body := env.do(t, hc, "GET", 1, "/readyz", "", nil); code != 200 || body["ready"] != true {
			t.Fatalf("node must still be up after refused chaos requests: %d %v", code, body)
		}
		if code, body := env.do(t, hc, "DELETE", 1, "/v1/kv/http/a", rw, nil); code != 200 || body["deleted"] != true {
			t.Fatalf("delete: %d %v", code, body)
		}
		resp, err := hc.Get("https://" + env.http[1] + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		for _, want := range []string{"aegis_raft_term", "aegis_requests_total", "aegis_wal_fsync_duration_seconds", "aegis_auth_failures_total", "go_goroutines"} {
			if !strings.Contains(string(raw), want) {
				t.Errorf("metrics missing %s", want)
			}
		}
		if resp.Header.Get("X-Content-Type-Options") != "nosniff" {
			t.Error("security headers missing")
		}
	})

	t.Run("mtls_required", func(t *testing.T) {
		hc := env.httpClient(t, false)
		if _, err := hc.Get("https://" + env.http[1] + "/healthz"); err == nil {
			t.Fatal("HTTPS accepted a connection without a client certificate")
		}
		conn, err := tls.Dial("tcp", env.grpc[1], &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13}) // #nosec G402 -- negative test
		if err == nil {
			// TLS 1.3 reports the missing certificate on first read.
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			_, err = conn.Read(make([]byte, 1))
			conn.Close()
		}
		if err == nil {
			t.Fatal("gRPC port accepted a connection without a client certificate")
		}
	})

	t.Run("chaos_crash_and_recover", func(t *testing.T) {
		hc := env.httpClient(t, true)
		admin := env.tokens[auth.RoleAdmin]
		lead := env.waitLeader(t)
		if code, body := env.do(t, hc, "POST", lead, "/v1/chaos/crash", admin, []byte(`{"down_ms": 1500}`)); code != http.StatusAccepted {
			t.Fatalf("crash: %d %v", code, body)
		}
		_, body := env.do(t, hc, "GET", lead, "/v1/cluster/status", admin, nil)
		if body["up"] != false || body["raft"].(map[string]any)["role"] != "down" {
			t.Fatalf("crashed node status: %v", body)
		}
		if code, _ := env.do(t, hc, "GET", lead, "/readyz", "", nil); code != http.StatusServiceUnavailable {
			t.Fatalf("crashed node ready: %d", code)
		}
		// The rest of the cluster elects a new leader and keeps serving.
		c := env.client(t, auth.RoleReadWrite)
		if _, err := c.Put(ctx, []byte("during-crash"), []byte("ok"), 0); err != nil {
			t.Fatalf("write during crash: %v", err)
		}
		deadline := time.Now().Add(15 * time.Second)
		for {
			st, _, up := env.servers[lead].replica.Snapshot()
			if up && st.Applied > 0 && st.Lead != 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("crashed node did not recover")
			}
			time.Sleep(50 * time.Millisecond)
		}
		got, err := c.Get(ctx, []byte("during-crash"))
		if err != nil || string(got.GetValue()) != "ok" {
			t.Fatalf("read after recovery: %v %v", got, err)
		}
	})

	t.Run("chaos_partition_and_load", func(t *testing.T) {
		hc := env.httpClient(t, true)
		admin := env.tokens[auth.RoleAdmin]
		if code, body := env.do(t, hc, "PUT", 3, "/v1/chaos/faults", admin, []byte(`{"blocked_peers":[1,2]}`)); code != 200 {
			t.Fatalf("partition: %d %v", code, body)
		}
		if code, _ := env.do(t, hc, "DELETE", 3, "/v1/chaos/faults", admin, nil); code != 200 {
			t.Fatalf("heal: %d", code)
		}
		if code, body := env.do(t, hc, "POST", 2, "/v1/chaos/load", admin, []byte(`{"duration_ms": 1500, "concurrency": 8, "value_bytes": 64}`)); code != http.StatusAccepted {
			t.Fatalf("load: %d %v", code, body)
		}
		time.Sleep(2500 * time.Millisecond)
		_, body := env.do(t, hc, "GET", 2, "/v1/cluster/status", admin, nil)
		load := body["load"].(map[string]any)
		if load["running"] != false || load["completed"].(float64) < 50 {
			t.Fatalf("load generator did not run: %v", load)
		}
		if code, _ := env.do(t, hc, "POST", 2, "/v1/chaos/load", admin, []byte(`{"concurrency": 100000}`)); code != http.StatusBadRequest {
			t.Fatalf("unbounded load accepted: %d", code)
		}
	})
}

// fakeSource satisfies metrics.Source for handler-level tests.
type fakeSource struct{}

func (fakeSource) Snapshot() (node.Status, map[uint64]transport.PeerStats, bool) {
	return node.Status{}, nil, false
}

func TestPanicRecovery(t *testing.T) {
	s := &Server{cfg: Config{MaxBodyBytes: 1024}, log: slog.New(slog.DiscardHandler), window: telemetry.NewWindow()}
	s.metrics = metrics.New(1, fakeSource{})
	h := s.middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/x", nil))
	if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "boom") {
		t.Fatalf("panic response: %d %s", rec.Code, rec.Body.String())
	}
	_, err := s.recoverUnary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/x"},
		func(context.Context, any) (any, error) { panic("kaboom") })
	if status.Code(err) != codes.Internal || strings.Contains(err.Error(), "kaboom") {
		t.Fatalf("gRPC panic: %v", err)
	}
}

func TestConfigValidation(t *testing.T) {
	if _, err := ParsePeers("1=a:1,2=b:2,3=c:3"); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "x=a:1", "1=a:1,1=b:2", "0=a:1", "1"} {
		if _, err := ParsePeers(bad); err == nil {
			t.Errorf("ParsePeers(%q) accepted", bad)
		}
	}
	c := Config{NodeID: 1, Peers: map[uint64]string{1: "a:1", 2: "b:2"}}
	c.Defaults()
	err := c.Validate()
	if err == nil || !strings.Contains(err.Error(), "cluster size") || !strings.Contains(err.Error(), "mTLS") || !strings.Contains(err.Error(), "tokens") {
		t.Fatalf("validate: %v", err)
	}
}
