// Package seal implements authenticated encryption at rest for AegisKV.
//
// Design:
//
//   - A Keyring holds one or more 256-bit master keys, each identified by a
//     numeric key id. Exactly one key is active and used for new writes; the
//     others remain available for decryption, which makes key rotation an
//     online operation (new data is written with the new key, old data is
//     re-encrypted as compaction rewrites it).
//   - Master keys are never used directly. For each purpose (WAL, data files,
//     snapshots) a subkey is derived with HKDF-SHA256 so that a nonce or
//     ciphertext from one domain can never be replayed into another.
//   - Records are sealed with AES-256-GCM using a fresh random 96-bit nonce
//     per record. Callers bind every record to its physical position via the
//     additional authenticated data (AAD), which defeats splicing, reordering
//     and cross-file replay attacks.
//
// Sealed record layout: keyID (uint32, big endian) || nonce (12) || ciphertext || tag (16).
package seal

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
)

// KeySize is the required master key length in bytes (AES-256).
const KeySize = 32

// headerSize is the size of the key id prefix on every sealed record.
const headerSize = 4

// Purpose separates derived subkeys between storage domains.
type Purpose string

// Storage domains that derive independent subkeys.
const (
	PurposeWAL      Purpose = "wal"
	PurposeData     Purpose = "data"
	PurposeSnapshot Purpose = "snapshot"
)

var (
	// ErrKeyNotFound is returned when a record was sealed with a key id that is
	// not present in the keyring.
	ErrKeyNotFound = errors.New("seal: key id not found in keyring")
	// ErrDecrypt is returned when authentication of a sealed record fails.
	ErrDecrypt = errors.New("seal: message authentication failed")
	// ErrShort is returned for records too short to be valid.
	ErrShort = errors.New("seal: sealed record too short")
)

// Keyring is an immutable set of master keys with one active key.
type Keyring struct {
	active uint32
	keys   map[uint32][]byte
}

// NewKeyring builds a keyring. The active id must be present in keys and all
// keys must be exactly KeySize bytes. Key material is copied.
func NewKeyring(active uint32, keys map[uint32][]byte) (*Keyring, error) {
	if len(keys) == 0 {
		return nil, errors.New("seal: keyring is empty")
	}
	kr := &Keyring{active: active, keys: make(map[uint32][]byte, len(keys))}
	for id, k := range keys {
		if len(k) != KeySize {
			return nil, fmt.Errorf("seal: key %d has length %d, want %d", id, len(k), KeySize)
		}
		kr.keys[id] = append([]byte(nil), k...)
	}
	if _, ok := kr.keys[active]; !ok {
		return nil, fmt.Errorf("seal: active key %d not present in keyring", active)
	}
	return kr, nil
}

// ActiveID returns the id of the key used for new writes.
func (k *Keyring) ActiveID() uint32 { return k.active }

// IDs returns the key ids present in the keyring in ascending order.
func (k *Keyring) IDs() []uint32 {
	ids := make([]uint32, 0, len(k.keys))
	for id := range k.keys {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// keyFile is the on-disk JSON representation of a keyring.
type keyFile struct {
	Active uint32            `json:"active"`
	Keys   map[string]string `json:"keys"` // id -> base64(std) key
}

// MarshalKeyring serialises a keyring into the JSON key-file format.
func MarshalKeyring(k *Keyring) ([]byte, error) {
	kf := keyFile{Active: k.active, Keys: map[string]string{}}
	for id, key := range k.keys {
		kf.Keys[strconv.FormatUint(uint64(id), 10)] = base64.StdEncoding.EncodeToString(key)
	}
	return json.MarshalIndent(kf, "", "  ")
}

// ParseKeyring parses the JSON key-file format:
//
//	{"active": 2, "keys": {"1": "<base64>", "2": "<base64>"}}
func ParseKeyring(data []byte) (*Keyring, error) {
	var kf keyFile
	if err := json.Unmarshal(data, &kf); err != nil {
		return nil, fmt.Errorf("seal: parse key file: %w", err)
	}
	keys := make(map[uint32][]byte, len(kf.Keys))
	for sid, b64 := range kf.Keys {
		id, err := strconv.ParseUint(sid, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("seal: invalid key id %q: %w", sid, err)
		}
		raw, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, fmt.Errorf("seal: key %s is not valid base64: %w", sid, err)
		}
		keys[uint32(id)] = raw
	}
	return NewKeyring(kf.Active, keys)
}

// LoadKeyringFile reads a key file from disk. The file must not be readable
// by "other" users; group-readable files are accepted so that keys can be
// shared with a dedicated service group (as in the docker-compose setup).
func LoadKeyringFile(path string) (*Keyring, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("seal: stat key file: %w", err)
	}
	if st.Mode().Perm()&0o007 != 0 {
		return nil, fmt.Errorf("seal: key file %s is accessible by other users (mode %v); chmod 0600 or 0640", path, st.Mode().Perm())
	}
	data, err := os.ReadFile(path) // #nosec G304 -- operator supplied path, permissions verified above
	if err != nil {
		return nil, fmt.Errorf("seal: read key file: %w", err)
	}
	return ParseKeyring(data)
}

// Sealer encrypts and authenticates records for one storage purpose.
type Sealer struct {
	activeID uint32
	aeads    map[uint32]cipher.AEAD
}

// Sealer derives the per-purpose AEADs for every key in the ring.
func (k *Keyring) Sealer(p Purpose) (*Sealer, error) {
	s := &Sealer{activeID: k.active, aeads: make(map[uint32]cipher.AEAD, len(k.keys))}
	for id, master := range k.keys {
		info := "aegiskv/v1/" + string(p)
		sub, err := hkdf.Key(sha256.New, master, nil, info, KeySize)
		if err != nil {
			return nil, fmt.Errorf("seal: derive subkey: %w", err)
		}
		block, err := aes.NewCipher(sub)
		if err != nil {
			return nil, fmt.Errorf("seal: init AES: %w", err)
		}
		aead, err := cipher.NewGCMWithRandomNonce(block)
		if err != nil {
			return nil, fmt.Errorf("seal: init GCM: %w", err)
		}
		s.aeads[id] = aead
	}
	return s, nil
}

// Overhead is the number of bytes sealing adds to a plaintext.
func (s *Sealer) Overhead() int {
	return headerSize + s.aeads[s.activeID].Overhead()
}

// Seal encrypts plaintext with the active key, binding it to aad, and appends
// the sealed record to dst.
func (s *Sealer) Seal(dst, plaintext, aad []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, s.activeID)
	// The AEAD comes from cipher.NewGCMWithRandomNonce, which draws a fresh
	// random nonce from crypto/rand for every call and prepends it; the nil
	// nonce argument is required by that API.
	return s.aeads[s.activeID].Seal(dst, nil, plaintext, aad) // #nosec G407 -- nonce is generated internally per call
}

// Open authenticates and decrypts a sealed record, appending the plaintext to
// dst. The aad must match the value supplied to Seal exactly.
func (s *Sealer) Open(dst, sealed, aad []byte) ([]byte, error) {
	if len(sealed) < headerSize {
		return nil, ErrShort
	}
	id := binary.BigEndian.Uint32(sealed[:headerSize])
	aead, ok := s.aeads[id]
	if !ok {
		return nil, fmt.Errorf("%w: %d", ErrKeyNotFound, id)
	}
	if len(sealed)-headerSize < aead.Overhead() {
		return nil, ErrShort
	}
	out, err := aead.Open(dst, nil, sealed[headerSize:], aad)
	if err != nil {
		return nil, ErrDecrypt
	}
	return out, nil
}
