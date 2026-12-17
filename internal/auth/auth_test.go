package auth

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTokenLifecycleAndRBAC(t *testing.T) {
	adminTok, admin, err := NewToken("ops", RoleAdmin, 0)
	if err != nil {
		t.Fatal(err)
	}
	roTok, ro, err := NewToken("viewer", RoleReadOnly, 0)
	if err != nil {
		t.Fatal(err)
	}
	rwTok, rw, err := NewToken("app", RoleReadWrite, 0)
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewStore([]TokenRecord{admin, ro, rw})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		tok   string
		role  Role
		allow []Permission
		deny  []Permission
	}{
		{adminTok, RoleAdmin, []Permission{PermKVRead, PermKVWrite, PermClusterRead, PermClusterAdmin, PermChaos}, nil},
		{rwTok, RoleReadWrite, []Permission{PermKVRead, PermKVWrite, PermClusterRead}, []Permission{PermClusterAdmin, PermChaos}},
		{roTok, RoleReadOnly, []Permission{PermKVRead, PermClusterRead}, []Permission{PermKVWrite, PermClusterAdmin, PermChaos}},
	} {
		p, err := s.Authenticate(tc.tok)
		if err != nil {
			t.Fatalf("%s: %v", tc.role, err)
		}
		if p.Role != tc.role {
			t.Fatalf("role = %s, want %s", p.Role, tc.role)
		}
		for _, perm := range tc.allow {
			if !p.Can(perm) {
				t.Errorf("%s should allow %s", tc.role, perm)
			}
		}
		for _, perm := range tc.deny {
			if p.Can(perm) {
				t.Errorf("%s must deny %s", tc.role, perm)
			}
		}
	}
	var nilP *Principal
	if nilP.Can(PermKVRead) {
		t.Fatal("nil principal must have no permissions")
	}
}

func TestRejectsTamperedAndMalformedTokens(t *testing.T) {
	tok, rec, err := NewToken("app", RoleReadWrite, 0)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := NewStore([]TokenRecord{rec})
	flip := []byte(tok)
	flip[len(flip)-1] ^= 1
	if flip[len(flip)-1] == '_' || flip[len(flip)-1] == '-' {
		flip[len(flip)-1] = 'A'
	}
	other, _, _ := NewToken("x", RoleAdmin, 0)
	cases := []string{
		"", "aegis_", "Bearer x", string(flip), other,
		strings.Replace(tok, "aegis_", "aegix_", 1),
		tok + "A", tok[:len(tok)-1],
		"aegis_" + strings.Repeat("g", 12) + "_" + strings.Repeat("A", 43),
		strings.Repeat("a", 4096),
	}
	for _, c := range cases {
		if _, err := s.Authenticate(c); err == nil {
			t.Fatalf("token %q accepted", c)
		}
	}
	if _, err := s.Authenticate(""); err != ErrMissingToken {
		t.Fatalf("empty token: %v", err)
	}
}

func TestExpiry(t *testing.T) {
	tok, rec, err := NewToken("temp", RoleReadOnly, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := NewStore([]TokenRecord{rec})
	if _, err := s.Authenticate(tok); err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return time.Now().Add(2 * time.Minute) }
	if _, err := s.Authenticate(tok); err != ErrInvalidToken {
		t.Fatalf("expired token: %v", err)
	}
}

func TestStoreNeverHoldsPlaintext(t *testing.T) {
	tok, rec, _ := NewToken("app", RoleAdmin, 0)
	_, secret, ok := parseToken(tok)
	if !ok {
		t.Fatal("generated token does not parse")
	}
	if strings.Contains(rec.Hash, secret) || rec.Hash == secret {
		t.Fatal("record contains the secret")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "tokens.json")
	if err := WriteFile(path, &File{Tokens: []TokenRecord{rec}}, 0o600); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)
	if strings.Contains(string(raw), secret) {
		t.Fatal("token file contains the plaintext secret")
	}
}

func TestLoadStorePermissionsAndReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tokens.json")
	tok1, rec1, _ := NewToken("one", RoleReadOnly, 0)
	if err := WriteFile(path, &File{Tokens: []TokenRecord{rec1}}, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadStore(path); err == nil {
		t.Fatal("world-readable token file accepted")
	}
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	s, err := LoadStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Authenticate(tok1); err != nil {
		t.Fatal(err)
	}
	tok2, rec2, _ := NewToken("two", RoleAdmin, 0)
	if err := WriteFile(path, &File{Tokens: []TokenRecord{rec2}}, 0o600); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(time.Second)
	_ = os.Chtimes(path, future, future)
	if err := s.Reload(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Authenticate(tok1); err == nil {
		t.Fatal("revoked token still valid after reload")
	}
	if p, err := s.Authenticate(tok2); err != nil || p.Name != "two" {
		t.Fatalf("new token: %v %v", p, err)
	}
	// A corrupt file keeps the last good token set.
	if err := os.WriteFile(path, []byte("{nope"), 0o600); err != nil {
		t.Fatal(err)
	}
	future = future.Add(time.Second)
	_ = os.Chtimes(path, future, future)
	if err := s.Reload(); err == nil {
		t.Fatal("corrupt token file accepted")
	}
	if _, err := s.Authenticate(tok2); err != nil {
		t.Fatal("corrupt reload dropped the previous token set")
	}
}

func TestValidation(t *testing.T) {
	if _, _, err := NewToken("bad name!", RoleAdmin, 0); err == nil {
		t.Fatal("invalid name accepted")
	}
	if _, _, err := NewToken("ok", Role("root"), 0); err == nil {
		t.Fatal("unknown role accepted")
	}
	if _, err := ParseRole("ReadOnly"); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseRole("superuser"); err == nil {
		t.Fatal("unknown role parsed")
	}
	_, rec, _ := NewToken("a", RoleAdmin, 0)
	if _, err := NewStore([]TokenRecord{rec, rec}); err == nil {
		t.Fatal("duplicate ids accepted")
	}
	bad := rec
	bad.Hash = "zz"
	if _, err := NewStore([]TokenRecord{bad}); err == nil {
		t.Fatal("malformed hash accepted")
	}
	if got := ParseBearer("Bearer abc"); got != "abc" {
		t.Fatalf("ParseBearer = %q", got)
	}
	if got := ParseBearer("Basic abc"); got != "" {
		t.Fatalf("ParseBearer(basic) = %q", got)
	}
}

func BenchmarkAuthenticate(b *testing.B) {
	tok, rec, _ := NewToken("bench", RoleReadWrite, 0)
	s, _ := NewStore([]TokenRecord{rec})
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := s.Authenticate(tok); err != nil {
			b.Fatal(err)
		}
	}
}
