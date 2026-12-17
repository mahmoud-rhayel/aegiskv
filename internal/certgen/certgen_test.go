package certgen

import (
	"crypto/x509"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mahmoud-rhayel/aegiskv/internal/auth"
	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

func TestInitLayoutAndPermissions(t *testing.T) {
	out := filepath.Join(t.TempDir(), "certs")
	if _, err := Init(Options{Out: out, Nodes: 3, Encryption: true, Owner: Owner{-1, -1}}); err != nil {
		t.Fatal(err)
	}
	// Every private key and token is owner-only.
	err := filepath.Walk(out, func(p string, fi os.FileInfo, err error) error {
		if err != nil || fi.IsDir() {
			return err
		}
		secret := strings.HasSuffix(p, ".key") || strings.HasSuffix(p, ".token") || strings.HasSuffix(p, ".json") || strings.HasSuffix(p, "admin_password")
		if secret && fi.Mode().Perm() != 0o600 {
			t.Errorf("%s has mode %v", p, fi.Mode().Perm())
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Node certificates carry the node identity and requested SANs.
	raw, err := os.ReadFile(filepath.Join(out, "node2", "node.crt"))
	if err != nil {
		t.Fatal(err)
	}
	cert, err := pki.ParseCertPEM(raw)
	if err != nil {
		t.Fatal(err)
	}
	id, err := pki.IdentityFromCert(cert)
	if err != nil || id.Kind != pki.KindNode || id.NodeID != 2 {
		t.Fatalf("identity = %+v %v", id, err)
	}
	if !contains(cert.DNSNames, "aegis-2") || len(cert.IPAddresses) == 0 {
		t.Fatalf("SANs: %v %v", cert.DNSNames, cert.IPAddresses)
	}
	caRaw, _ := os.ReadFile(filepath.Join(out, "ca", "ca.crt"))
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caRaw)
	if _, err := cert.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}}); err != nil {
		t.Fatalf("node cert does not chain to the CA: %v", err)
	}
	// Tokens: the admin token authenticates against the nodes' hashed store,
	// and the dashboard token has admin rights (it drives chaos actions).
	store, err := auth.LoadStore(filepath.Join(out, "node1", "tokens.json"))
	if err != nil {
		t.Fatal(err)
	}
	for file, role := range map[string]auth.Role{"admin/admin.token": auth.RoleAdmin, "admin/readonly.token": auth.RoleReadOnly, "dashboard/dashboard.token": auth.RoleAdmin} {
		tok, _ := os.ReadFile(filepath.Join(out, file))
		p, err := store.Authenticate(strings.TrimSpace(string(tok)))
		if err != nil || p.Role != role {
			t.Fatalf("%s: %v %v", file, p, err)
		}
	}
	// Nodes never receive plaintext tokens or the CA key.
	entries, _ := os.ReadDir(filepath.Join(out, "node1"))
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".token") || e.Name() == "ca.key" {
			t.Fatalf("node directory contains %s", e.Name())
		}
	}
	if _, err := seal.LoadKeyringFile(filepath.Join(out, "node3", "keys.json")); err != nil {
		t.Fatal(err)
	}
	// Re-running never rotates credentials silently.
	if _, err := Init(Options{Out: out, Nodes: 3}); err == nil {
		t.Fatal("Init overwrote existing credentials")
	}
	res, err := Init(Options{Out: out, Nodes: 3, IfMissing: true})
	if err != nil || !res.Skipped {
		t.Fatalf("IfMissing: %+v %v", res, err)
	}
}

func TestParseOwner(t *testing.T) {
	if o, err := ParseOwner("65532:65532"); err != nil || o.UID != 65532 {
		t.Fatal(o, err)
	}
	if o, _ := ParseOwner(""); o.UID != -1 {
		t.Fatal("empty owner must mean unchanged")
	}
	for _, bad := range []string{"x", "1", "-1:2"} {
		if _, err := ParseOwner(bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
	if _, err := Init(Options{Out: t.TempDir(), Nodes: 9}); err == nil {
		t.Fatal("9 nodes accepted")
	}
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func TestParseServiceOwner(t *testing.T) {
	dir, o, err := ParseServiceOwner("grafana=472:0")
	if err != nil || dir != "grafana" || o.UID != 472 || o.GID != 0 {
		t.Fatalf("got %q %+v %v", dir, o, err)
	}
	for _, bad := range []string{"", "grafana", "=1:1", "../x=1:1", "a/b=1:1", "grafana=", "grafana=x:y", "grafana=-1:0"} {
		if _, _, err := ParseServiceOwner(bad); err == nil {
			t.Errorf("ParseServiceOwner(%q) accepted", bad)
		}
	}
}
