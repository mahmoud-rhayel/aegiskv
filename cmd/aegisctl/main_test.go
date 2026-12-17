package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mahmoud-rhayel/aegiskv/internal/auth"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

// run executes aegisctl with args and returns what it printed to stdout.
func run(t *testing.T, args ...string) (string, error) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	root := newRoot()
	root.SetArgs(args)
	runErr := root.Execute()
	os.Stdout = stdout
	_ = w.Close()
	var buf bytes.Buffer
	_, _ = io.Copy(&buf, r)
	return buf.String(), runErr
}

func TestCertsInitCreatesEveryCredential(t *testing.T) {
	out := filepath.Join(t.TempDir(), "certs")
	if _, err := run(t, "certs", "init", "--out", out, "--nodes", "3"); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{
		"ca/ca.crt", "ca/ca.key", "node1/ca.crt", "node1/node.crt", "node1/node.key", "node3/tokens.json",
		"node3/keys.json", "admin/client.crt", "admin/client.key", "admin/admin.token",
		"dashboard/dashboard.token", "prometheus/client.key", "grafana/admin_password",
	} {
		info, err := os.Stat(filepath.Join(out, f))
		if err != nil {
			t.Fatalf("missing %s: %v", f, err)
		}
		if strings.HasSuffix(f, ".key") || strings.HasSuffix(f, ".token") || strings.HasSuffix(f, ".json") ||
			strings.HasSuffix(f, "_password") {
			if perm := info.Mode().Perm(); perm&0o077 != 0 {
				t.Errorf("%s is readable by others: %v", f, perm)
			}
		}
	}
	// The CA key stays in ca/, which no service mounts.
	keys, _ := filepath.Glob(filepath.Join(out, "*", "ca.key"))
	if len(keys) != 1 || filepath.Base(filepath.Dir(keys[0])) != "ca" {
		t.Errorf("CA private key copies: %v", keys)
	}

	// --if-missing keeps existing material; without it, init refuses to
	// overwrite.
	before, _ := os.ReadFile(filepath.Join(out, "admin", "admin.token"))
	if _, err := run(t, "certs", "init", "--out", out, "--nodes", "3", "--if-missing"); err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(filepath.Join(out, "admin", "admin.token"))
	if !bytes.Equal(before, after) {
		t.Fatal("--if-missing replaced existing credentials")
	}
	if _, err := run(t, "certs", "init", "--out", out, "--nodes", "3"); err == nil {
		t.Fatal("init overwrote existing credentials")
	}
}

func TestTokenLifecycle(t *testing.T) {
	file := filepath.Join(t.TempDir(), "tokens.json")
	tok, err := run(t, "token", "create", "--file", file, "--name", "ci-reader", "--role", "readonly")
	if err != nil {
		t.Fatal(err)
	}
	tok = strings.TrimSpace(tok)
	raw, _ := os.ReadFile(file)
	if bytes.Contains(raw, []byte(tok)) {
		t.Fatal("token file stores the plaintext token")
	}
	store, err := auth.LoadStore(file)
	if err != nil {
		t.Fatal(err)
	}
	p, err := store.Authenticate(tok)
	if err != nil || p.Role != auth.RoleReadOnly {
		t.Fatalf("Authenticate = %+v, %v", p, err)
	}

	if _, err := run(t, "token", "create", "--file", file, "--name", "x", "--role", "superuser"); err == nil {
		t.Fatal("accepted an unknown role")
	}

	f, _ := auth.ReadFile(file)
	if _, err := run(t, "token", "revoke", "--file", file, "--id", f.Tokens[0].ID); err != nil {
		t.Fatal(err)
	}
	store, err = auth.LoadStore(file)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Authenticate(tok); err == nil {
		t.Fatal("revoked token still authenticates")
	}
}

func TestKeyringRotation(t *testing.T) {
	file := filepath.Join(t.TempDir(), "keys.json")
	if _, err := run(t, "keys", "generate", "--out", file); err != nil {
		t.Fatal(err)
	}
	kr, err := seal.LoadKeyringFile(file)
	if err != nil {
		t.Fatal(err)
	}
	first := kr.ActiveID()
	if _, err := run(t, "keys", "rotate", "--file", file); err != nil {
		t.Fatal(err)
	}
	kr, err = seal.LoadKeyringFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if kr.ActiveID() == first {
		t.Fatal("rotation kept the same active key")
	}
	if info, _ := os.Stat(file); info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("keyring is readable by others: %v", info.Mode().Perm())
	}
	if _, err := run(t, "keys", "generate", "--out", file); err == nil {
		t.Fatal("generate overwrote an existing keyring")
	}
}
