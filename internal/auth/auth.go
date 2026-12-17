// Package auth implements API-token authentication and role-based access
// control for AegisKV clients.
//
// Tokens have the form "aegis_<id>_<secret>": a 12-hex-character public
// identifier and a 256-bit random secret encoded as unpadded base64url. The
// server stores only SHA-256(domain || secret). Because the secret carries a
// full 256 bits of entropy, a fast hash is the right choice: there is nothing
// to brute-force, so key-stretching (bcrypt/argon2) would only add latency
// to every request without adding security. Verification uses
// crypto/subtle.ConstantTimeCompare, and unknown identifiers are compared
// against a dummy hash so timing does not reveal which ids exist.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mahmoud-rhayel/aegiskv/internal/fsutil"
)

// Role is a named set of permissions.
type Role string

// Built-in roles.
const (
	RoleAdmin     Role = "admin"
	RoleReadWrite Role = "readwrite"
	RoleReadOnly  Role = "readonly"
)

// Permission is a single capability checked by the API layer.
type Permission string

// Permissions.
const (
	PermKVRead       Permission = "kv:read"
	PermKVWrite      Permission = "kv:write"
	PermClusterRead  Permission = "cluster:read"
	PermClusterAdmin Permission = "cluster:admin"
	PermChaos        Permission = "chaos"
)

var rolePerms = map[Role]map[Permission]bool{
	RoleReadOnly:  {PermKVRead: true, PermClusterRead: true},
	RoleReadWrite: {PermKVRead: true, PermKVWrite: true, PermClusterRead: true},
	RoleAdmin:     {PermKVRead: true, PermKVWrite: true, PermClusterRead: true, PermClusterAdmin: true, PermChaos: true},
}

// ParseRole validates a role name.
func ParseRole(s string) (Role, error) {
	r := Role(strings.ToLower(strings.TrimSpace(s)))
	if _, ok := rolePerms[r]; !ok {
		return "", fmt.Errorf("auth: unknown role %q (want admin, readwrite or readonly)", s)
	}
	return r, nil
}

// Allows reports whether the role grants p.
func (r Role) Allows(p Permission) bool { return rolePerms[r][p] }

// Principal is an authenticated caller.
type Principal struct {
	Name    string `json:"name"`
	Role    Role   `json:"role"`
	TokenID string `json:"token_id"`
}

// Can reports whether the principal holds permission p.
func (p *Principal) Can(p2 Permission) bool { return p != nil && p.Role.Allows(p2) }

// Errors. They are deliberately coarse: callers must not learn whether a
// token id exists.
var (
	ErrMissingToken = errors.New("auth: missing bearer token")
	ErrInvalidToken = errors.New("auth: invalid token")
	ErrForbidden    = errors.New("auth: permission denied")
)

// TokenRecord is the persisted (hashed) form of a token.
type TokenRecord struct {
	ID      string    `json:"id"`
	Name    string    `json:"name"`
	Role    Role      `json:"role"`
	Hash    string    `json:"hash"`
	Created time.Time `json:"created"`
	Expires time.Time `json:"expires,omitempty"`
}

// File is the on-disk token store format.
type File struct {
	Tokens []TokenRecord `json:"tokens"`
}

const (
	tokenPrefix = "aegis_"
	idLen       = 12
	secretBytes = 32
	hashDomain  = "aegiskv-token-v1:"
)

var (
	idRe     = regexp.MustCompile(`^[0-9a-f]{12}$`)
	secretRe = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)
	nameRe   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._@-]{0,63}$`)
)

func hashSecret(secret string) []byte {
	h := sha256.Sum256([]byte(hashDomain + secret))
	return h[:]
}

// dummyHash equalises the work done for unknown token ids.
var dummyHash = hashSecret(strings.Repeat("A", 43))

// NewToken creates a token and its record. The plaintext token is returned
// exactly once and must be shown to the operator, never stored.
func NewToken(name string, role Role, ttl time.Duration) (token string, rec TokenRecord, err error) {
	if !nameRe.MatchString(name) {
		return "", TokenRecord{}, fmt.Errorf("auth: invalid token name %q", name)
	}
	if _, ok := rolePerms[role]; !ok {
		return "", TokenRecord{}, fmt.Errorf("auth: unknown role %q", role)
	}
	idRaw := make([]byte, idLen/2)
	secretRaw := make([]byte, secretBytes)
	if _, err := rand.Read(idRaw); err != nil {
		return "", TokenRecord{}, err
	}
	if _, err := rand.Read(secretRaw); err != nil {
		return "", TokenRecord{}, err
	}
	id := hex.EncodeToString(idRaw)
	secret := base64.RawURLEncoding.EncodeToString(secretRaw)
	rec = TokenRecord{ID: id, Name: name, Role: role, Hash: hex.EncodeToString(hashSecret(secret)), Created: time.Now().UTC()}
	if ttl > 0 {
		rec.Expires = rec.Created.Add(ttl)
	}
	return tokenPrefix + id + "_" + secret, rec, nil
}

func parseToken(tok string) (id, secret string, ok bool) {
	if !strings.HasPrefix(tok, tokenPrefix) || len(tok) > 128 {
		return "", "", false
	}
	rest := tok[len(tokenPrefix):]
	if len(rest) < idLen+1 || rest[idLen] != '_' {
		return "", "", false
	}
	id, secret = rest[:idLen], rest[idLen+1:]
	if !idRe.MatchString(id) || !secretRe.MatchString(secret) {
		return "", "", false
	}
	return id, secret, true
}

type entry struct {
	rec  TokenRecord
	hash []byte
}

// Store verifies tokens. It is safe for concurrent use and can reload its
// backing file without dropping requests.
type Store struct {
	mu      sync.RWMutex
	byID    map[string]entry
	path    string
	modTime time.Time
	now     func() time.Time
}

// NewStore builds a store from records (used by tests and embedding).
func NewStore(recs []TokenRecord) (*Store, error) {
	s := &Store{now: time.Now}
	if err := s.set(recs); err != nil {
		return nil, err
	}
	return s, nil
}

// LoadStore reads a token file. The file must not be accessible to "other"
// users, since it is a credential store.
func LoadStore(path string) (*Store, error) {
	s := &Store{path: path, now: time.Now}
	if err := s.reload(true); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) set(recs []TokenRecord) error {
	m := make(map[string]entry, len(recs))
	for _, r := range recs {
		if !idRe.MatchString(r.ID) {
			return fmt.Errorf("auth: token record has invalid id %q", r.ID)
		}
		if _, ok := rolePerms[r.Role]; !ok {
			return fmt.Errorf("auth: token %s has unknown role %q", r.ID, r.Role)
		}
		h, err := hex.DecodeString(r.Hash)
		if err != nil || len(h) != sha256.Size {
			return fmt.Errorf("auth: token %s has a malformed hash", r.ID)
		}
		if _, dup := m[r.ID]; dup {
			return fmt.Errorf("auth: duplicate token id %s", r.ID)
		}
		m[r.ID] = entry{rec: r, hash: h}
	}
	s.mu.Lock()
	s.byID = m
	s.mu.Unlock()
	return nil
}

func (s *Store) reload(force bool) error {
	fi, err := os.Stat(s.path)
	if err != nil {
		return fmt.Errorf("auth: token file: %w", err)
	}
	if fi.Mode().Perm()&0o007 != 0 {
		return fmt.Errorf("auth: token file %s is accessible by other users (mode %v); chmod 0600 or 0640", s.path, fi.Mode().Perm())
	}
	if !force && fi.ModTime().Equal(s.modTime) {
		return nil
	}
	f, err := ReadFile(s.path)
	if err != nil {
		return err
	}
	if err := s.set(f.Tokens); err != nil {
		return err
	}
	s.modTime = fi.ModTime()
	return nil
}

// Reload re-reads the backing file if it changed. A broken file leaves the
// previous token set in place.
func (s *Store) Reload() error {
	if s.path == "" {
		return nil
	}
	return s.reload(false)
}

// Len returns the number of tokens.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.byID)
}

// Authenticate verifies a bearer token in constant time.
func (s *Store) Authenticate(token string) (*Principal, error) {
	if token == "" {
		return nil, ErrMissingToken
	}
	id, secret, ok := parseToken(token)
	if !ok {
		// Burn the same work as a real comparison.
		subtle.ConstantTimeCompare(hashSecret(token), dummyHash)
		return nil, ErrInvalidToken
	}
	s.mu.RLock()
	e, found := s.byID[id]
	s.mu.RUnlock()
	want := dummyHash
	if found {
		want = e.hash
	}
	match := subtle.ConstantTimeCompare(hashSecret(secret), want) == 1
	if !found || !match {
		return nil, ErrInvalidToken
	}
	if !e.rec.Expires.IsZero() && s.now().After(e.rec.Expires) {
		return nil, ErrInvalidToken
	}
	return &Principal{Name: e.rec.Name, Role: e.rec.Role, TokenID: e.rec.ID}, nil
}

// ParseBearer extracts the token from an Authorization header value.
func ParseBearer(h string) string {
	const p = "bearer "
	if len(h) > len(p) && strings.EqualFold(h[:len(p)], p) {
		return strings.TrimSpace(h[len(p):])
	}
	return ""
}

// ReadFile loads a token file.
func ReadFile(path string) (*File, error) {
	raw, err := os.ReadFile(path) // #nosec G304 -- operator-supplied credential file path
	if err != nil {
		return nil, fmt.Errorf("auth: read token file: %w", err)
	}
	var f File
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, fmt.Errorf("auth: parse token file: %w", err)
	}
	return &f, nil
}

// MarshalFile encodes a token file.
func MarshalFile(f *File) ([]byte, error) {
	sort.SliceStable(f.Tokens, func(i, j int) bool { return f.Tokens[i].Created.Before(f.Tokens[j].Created) })
	raw, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

// WriteFile atomically writes a token file with mode perm.
func WriteFile(path string, f *File, perm fs.FileMode) error {
	raw, err := MarshalFile(f)
	if err != nil {
		return err
	}
	return fsutil.WriteFileAtomic(path, raw, perm)
}
