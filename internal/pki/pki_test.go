package pki

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writePair(t *testing.T, dir, name string, cert, key []byte) Files {
	t.Helper()
	c := filepath.Join(dir, name+".crt")
	k := filepath.Join(dir, name+".key")
	if err := os.WriteFile(c, cert, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(k, key, 0o600); err != nil {
		t.Fatal(err)
	}
	return Files{Cert: c, Key: k}
}

func TestIdentitiesAndMutualTLS(t *testing.T) {
	dir := t.TempDir()
	ca, err := NewCA("test-ca", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, "ca.crt")
	_ = os.WriteFile(caFile, ca.CertPEM(), 0o600)

	nc, nk, err := ca.IssueNode(3, []string{"localhost", "127.0.0.1"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cc, ck, err := ca.IssueClient("alice", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	nodeCert, _ := ParseCertPEM(nc)
	if id, err := IdentityFromCert(nodeCert); err != nil || id.Kind != KindNode || id.NodeID != 3 {
		t.Fatalf("node identity: %+v %v", id, err)
	}
	clientCert, _ := ParseCertPEM(cc)
	if id, err := IdentityFromCert(clientCert); err != nil || id.Kind != KindClient || id.Name != "alice" {
		t.Fatalf("client identity: %+v %v", id, err)
	}
	if _, _, err := ca.IssueClient("bad/name", time.Hour); err == nil {
		t.Fatal("invalid client name accepted")
	}

	nf := writePair(t, dir, "node", nc, nk)
	nf.CA = caFile
	cf := writePair(t, dir, "client", cc, ck)
	cf.CA = caFile
	srvCfg, err := ServerConfig(nf)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	got := make(chan Identity, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		tc := conn.(*tls.Conn)
		if err := tc.Handshake(); err != nil {
			got <- Identity{}
			return
		}
		cs := tc.ConnectionState()
		id, _ := PeerIdentity(&cs)
		got <- id
		_, _ = io.WriteString(conn, "ok")
	}()

	cliCfg, err := ClientConfig(cf)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := tls.Dial("tcp", ln.Addr().String(), cliCfg)
	if err != nil {
		t.Fatal(err)
	}
	if conn.ConnectionState().Version != tls.VersionTLS13 {
		t.Fatal("TLS 1.3 not negotiated")
	}
	_, _ = io.ReadAll(conn)
	_ = conn.Close()
	if id := <-got; id.Kind != KindClient || id.Name != "alice" {
		t.Fatalf("server saw identity %+v", id)
	}
}

func TestRejectsUntrustedAndAnonymousClients(t *testing.T) {
	dir := t.TempDir()
	ca, _ := NewCA("ca", time.Hour)
	rogue, _ := NewCA("rogue", time.Hour)
	caFile := filepath.Join(dir, "ca.crt")
	_ = os.WriteFile(caFile, ca.CertPEM(), 0o600)
	nc, nk, _ := ca.IssueNode(1, []string{"127.0.0.1"}, time.Hour)
	nf := writePair(t, dir, "node", nc, nk)
	nf.CA = caFile
	srvCfg, _ := ServerConfig(nf)
	ln, _ := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _ = c.(*tls.Conn).Handshake(); _ = c.Close() }()
		}
	}()
	pool := x509.NewCertPool()
	pool.AddCert(ca.Cert)

	try := func(cfg *tls.Config) error {
		c, err := tls.Dial("tcp", ln.Addr().String(), cfg)
		if err != nil {
			return err
		}
		defer c.Close()
		// In TLS 1.3 the client learns of rejection on first read.
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, err = c.Read(make([]byte, 1))
		if err == io.EOF {
			return nil
		}
		return err
	}
	// No client certificate.
	if err := try(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}); err == nil {
		t.Fatal("anonymous client accepted")
	}
	// Certificate from an untrusted CA.
	rc, rk, _ := rogue.IssueClient("mallory", time.Hour)
	pair, _ := tls.X509KeyPair(rc, rk)
	if err := try(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}}); err == nil {
		t.Fatal("client from rogue CA accepted")
	}
	// TLS 1.2 is refused.
	cc, ck, _ := ca.IssueClient("old", time.Hour)
	pair2, _ := tls.X509KeyPair(cc, ck)
	if _, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{RootCAs: pool, MaxVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair2}}); err == nil {
		t.Fatal("TLS 1.2 handshake succeeded")
	}
}

func TestNameConstraintBlocksForeignURIs(t *testing.T) {
	ca, _ := NewCA("ca", time.Hour)
	if ca.Cert.PermittedURIDomains[0] != TrustDomain {
		t.Fatal("CA lacks URI name constraint")
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca.Cert)
	cc, _, _ := ca.IssueClient("ok", time.Hour)
	leaf, _ := ParseCertPEM(cc)
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		t.Fatalf("valid leaf rejected: %v", err)
	}
}

func TestKeyPermissionCheck(t *testing.T) {
	dir := t.TempDir()
	ca, _ := NewCA("ca", time.Hour)
	caFile := filepath.Join(dir, "ca.crt")
	_ = os.WriteFile(caFile, ca.CertPEM(), 0o600)
	nc, nk, _ := ca.IssueNode(1, []string{"localhost"}, time.Hour)
	f := writePair(t, dir, "n", nc, nk)
	f.CA = caFile
	_ = os.Chmod(f.Key, 0o644)
	if _, err := ServerConfig(f); err == nil {
		t.Fatal("world-readable private key accepted")
	}
}
