package seal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func mustRing(t *testing.T) *Keyring {
	t.Helper()
	kr, err := GenerateKeyring()
	if err != nil {
		t.Fatal(err)
	}
	return kr
}

func TestSealOpenRoundTrip(t *testing.T) {
	s, err := mustRing(t).Sealer(PurposeWAL)
	if err != nil {
		t.Fatal(err)
	}
	pt := []byte("the quick brown fox")
	aad := []byte("segment-1/offset-42")
	sealed := s.Seal(nil, pt, aad)
	if len(sealed) != len(pt)+s.Overhead() {
		t.Fatalf("sealed length %d, want %d", len(sealed), len(pt)+s.Overhead())
	}
	if bytes.Contains(sealed, pt) {
		t.Fatal("ciphertext contains plaintext")
	}
	got, err := s.Open(nil, sealed, aad)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, pt) {
		t.Fatalf("got %q want %q", got, pt)
	}
}

func TestNonceUniqueness(t *testing.T) {
	s, _ := mustRing(t).Sealer(PurposeData)
	a := s.Seal(nil, []byte("x"), nil)
	b := s.Seal(nil, []byte("x"), nil)
	if bytes.Equal(a, b) {
		t.Fatal("two seals of the same plaintext produced identical output (nonce reuse)")
	}
}

func TestTamperDetection(t *testing.T) {
	s, _ := mustRing(t).Sealer(PurposeData)
	sealed := s.Seal(nil, []byte("value"), []byte("aad"))
	for i := range sealed {
		mut := append([]byte(nil), sealed...)
		mut[i] ^= 0x01
		if _, err := s.Open(nil, mut, []byte("aad")); err == nil {
			t.Fatalf("bit flip at byte %d was not detected", i)
		}
	}
	if _, err := s.Open(nil, sealed, []byte("other-aad")); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("wrong AAD: got %v, want ErrDecrypt", err)
	}
	if _, err := s.Open(nil, sealed[:3], nil); !errors.Is(err, ErrShort) {
		t.Fatalf("short input: got %v, want ErrShort", err)
	}
}

func TestDomainSeparation(t *testing.T) {
	kr := mustRing(t)
	wal, _ := kr.Sealer(PurposeWAL)
	data, _ := kr.Sealer(PurposeData)
	sealed := wal.Seal(nil, []byte("secret"), nil)
	if _, err := data.Open(nil, sealed, nil); err == nil {
		t.Fatal("record sealed for WAL decrypted with data subkey")
	}
}

func TestRotationKeepsOldKeysReadable(t *testing.T) {
	kr := mustRing(t)
	old, _ := kr.Sealer(PurposeSnapshot)
	sealedOld := old.Seal(nil, []byte("v1"), nil)

	kr2, err := kr.Rotate()
	if err != nil {
		t.Fatal(err)
	}
	if kr2.ActiveID() != 2 {
		t.Fatalf("active id = %d, want 2", kr2.ActiveID())
	}
	s2, _ := kr2.Sealer(PurposeSnapshot)
	if got, err := s2.Open(nil, sealedOld, nil); err != nil || string(got) != "v1" {
		t.Fatalf("old record unreadable after rotation: %v", err)
	}
	sealedNew := s2.Seal(nil, []byte("v2"), nil)
	if _, err := old.Open(nil, sealedNew, nil); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("old ring opened record from new key: %v", err)
	}
}

func TestKeyFileRoundTripAndPermissions(t *testing.T) {
	kr := mustRing(t)
	data, err := MarshalKeyring(kr)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	p := filepath.Join(dir, "key.json")
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	kr2, err := LoadKeyringFile(p)
	if err != nil {
		t.Fatal(err)
	}
	s1, _ := kr.Sealer(PurposeWAL)
	s2, _ := kr2.Sealer(PurposeWAL)
	if _, err := s2.Open(nil, s1.Seal(nil, []byte("x"), nil), nil); err != nil {
		t.Fatalf("reloaded keyring cannot open: %v", err)
	}
	if err := os.Chmod(p, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadKeyringFile(p); err == nil {
		t.Fatal("world-readable key file was accepted")
	}
}

func TestKeyringValidation(t *testing.T) {
	if _, err := NewKeyring(1, nil); err == nil {
		t.Fatal("empty keyring accepted")
	}
	if _, err := NewKeyring(1, map[uint32][]byte{1: make([]byte, 16)}); err == nil {
		t.Fatal("short key accepted")
	}
	if _, err := NewKeyring(2, map[uint32][]byte{1: make([]byte, 32)}); err == nil {
		t.Fatal("missing active key accepted")
	}
	if _, err := ParseKeyring([]byte(`{"active":1,"keys":{"x":"AAAA"}}`)); err == nil {
		t.Fatal("invalid id accepted")
	}
}
