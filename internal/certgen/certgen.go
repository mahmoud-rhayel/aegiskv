// Package certgen bootstraps every credential a local AegisKV deployment
// needs: a development CA, per-node certificates, client certificates for
// operators and infrastructure, hashed API tokens and the encryption-at-rest
// keyring. Each consumer gets its own directory containing only what it
// needs, so containers can mount a single least-privilege subdirectory.
//
// Layout produced under Out:
//
//	ca/          ca.crt ca.key            (never mounted into services)
//	node<N>/     ca.crt node.crt node.key tokens.json keys.json
//	admin/       ca.crt client.crt client.key admin.token readwrite.token readonly.token
//	dashboard/   ca.crt client.crt client.key dashboard.token
//	prometheus/  ca.crt client.crt client.key
//	grafana/     admin_password
package certgen

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/mahmoud-rhayel/aegiskv/internal/auth"
	"github.com/mahmoud-rhayel/aegiskv/internal/fsutil"
	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

// Owner is a numeric uid/gid pair; -1 leaves ownership unchanged.
type Owner struct{ UID, GID int }

// Options configures credential generation.
type Options struct {
	Out   string
	Nodes int
	// NodeHosts are SAN templates; "{id}" is replaced by the node id.
	NodeHosts []string
	Validity  time.Duration
	// IfMissing makes Init a no-op when Out already holds a CA, so restarts
	// of an init container never rotate credentials underneath a cluster.
	IfMissing bool
	// Owner applies to all generated material. ServiceOwners overrides it
	// per top-level directory (for example "grafana" or "prometheus"), so a
	// third-party container can keep its own non-root user and still read
	// only its own directory.
	Owner         Owner
	ServiceOwners map[string]Owner
	Encryption    bool
}

// Result reports what Init did.
type Result struct {
	Skipped bool
	Dir     string
}

// Init generates all credentials.
func Init(o Options) (Result, error) {
	if o.Nodes < 1 || o.Nodes > 7 {
		return Result{}, errors.New("certgen: nodes must be between 1 and 7")
	}
	if o.Validity == 0 {
		o.Validity = 365 * 24 * time.Hour
	}
	if len(o.NodeHosts) == 0 {
		o.NodeHosts = []string{"aegis-{id}", "localhost", "127.0.0.1"}
	}
	caCert := filepath.Join(o.Out, "ca", "ca.crt")
	if _, err := os.Stat(caCert); err == nil {
		if o.IfMissing {
			return Result{Skipped: true, Dir: o.Out}, nil
		}
		return Result{}, fmt.Errorf("certgen: %s already exists; refusing to overwrite credentials", caCert)
	}
	ca, err := pki.NewCA("AegisKV Development CA", o.Validity)
	if err != nil {
		return Result{}, err
	}
	caKey, err := ca.KeyPEM()
	if err != nil {
		return Result{}, err
	}
	w := writer{root: o.Out, owner: o.Owner, overrides: o.ServiceOwners}
	w.file("ca/ca.crt", ca.CertPEM(), 0o644)
	w.file("ca/ca.key", caKey, 0o600)

	// API tokens: plaintext goes only to the consumers that use them;
	// nodes receive the hashed records.
	var recs []auth.TokenRecord
	tokens := map[string]string{}
	for _, t := range []struct {
		name string
		role auth.Role
	}{{"admin", auth.RoleAdmin}, {"readwrite", auth.RoleReadWrite}, {"readonly", auth.RoleReadOnly}, {"dashboard", auth.RoleAdmin}} {
		tok, rec, err := auth.NewToken(t.name, t.role, 0)
		if err != nil {
			return Result{}, err
		}
		tokens[t.name] = tok
		recs = append(recs, rec)
	}
	tokRaw, err := auth.MarshalFile(&auth.File{Tokens: recs})
	if err != nil {
		return Result{}, err
	}

	var keysRaw []byte
	if o.Encryption {
		kr, err := seal.GenerateKeyring()
		if err != nil {
			return Result{}, err
		}
		if keysRaw, err = seal.MarshalKeyring(kr); err != nil {
			return Result{}, err
		}
	}

	for i := 1; i <= o.Nodes; i++ {
		id := uint64(i) // #nosec G115 -- 1..7
		var hosts []string
		for _, h := range o.NodeHosts {
			hosts = append(hosts, strings.ReplaceAll(h, "{id}", fmt.Sprint(id)))
		}
		cert, key, err := ca.IssueNode(id, hosts, o.Validity)
		if err != nil {
			return Result{}, err
		}
		d := fmt.Sprintf("node%d/", id)
		w.file(d+"ca.crt", ca.CertPEM(), 0o644)
		w.file(d+"node.crt", cert, 0o644)
		w.file(d+"node.key", key, 0o600)
		w.file(d+"tokens.json", tokRaw, 0o600)
		if keysRaw != nil {
			w.file(d+"keys.json", keysRaw, 0o600)
		}
	}
	for _, c := range []struct {
		dir    string
		tokens []string
	}{{"admin", []string{"admin", "readwrite", "readonly"}}, {"dashboard", []string{"dashboard"}}, {"prometheus", nil}} {
		cert, key, err := ca.IssueClient(c.dir, o.Validity)
		if err != nil {
			return Result{}, err
		}
		w.file(c.dir+"/ca.crt", ca.CertPEM(), 0o644)
		w.file(c.dir+"/client.crt", cert, 0o644)
		w.file(c.dir+"/client.key", key, 0o600)
		for _, t := range c.tokens {
			w.file(c.dir+"/"+t+".token", []byte(tokens[t]+"\n"), 0o600)
		}
	}
	pw := make([]byte, 24)
	if _, err := rand.Read(pw); err != nil {
		return Result{}, err
	}
	w.file("grafana/admin_password", []byte(base64.RawURLEncoding.EncodeToString(pw)), 0o600)
	if w.err != nil {
		return Result{}, w.err
	}
	return Result{Dir: o.Out}, nil
}

type writer struct {
	root      string
	owner     Owner
	overrides map[string]Owner
	err       error
}

func (w *writer) ownerOf(rel string) Owner {
	top, _, _ := strings.Cut(rel, "/")
	if o, ok := w.overrides[top]; ok {
		return o
	}
	return w.owner
}

func (w *writer) file(rel string, data []byte, perm os.FileMode) {
	if w.err != nil {
		return
	}
	path := filepath.Join(w.root, filepath.FromSlash(rel))
	dir := filepath.Dir(path)
	if err := fsutil.MkdirAll(dir); err != nil {
		w.err = err
		return
	}
	if err := fsutil.WriteFileAtomic(path, data, perm); err != nil {
		w.err = err
		return
	}
	if owner := w.ownerOf(rel); owner.UID >= 0 && owner != (Owner{}) {
		for _, p := range []string{path, dir} {
			if err := os.Lchown(p, owner.UID, owner.GID); err != nil {
				w.err = fmt.Errorf("certgen: chown %s: %w", p, err)
				return
			}
		}
	}
}

// ParseServiceOwner parses "dir=uid:gid".
func ParseServiceOwner(s string) (string, Owner, error) {
	dir, owner, ok := strings.Cut(s, "=")
	if !ok || dir == "" || strings.ContainsAny(dir, `/\.`) {
		return "", Owner{}, fmt.Errorf("certgen: service owner %q: want dir=uid:gid", s)
	}
	o, err := ParseOwner(owner)
	if err != nil || o.UID < 0 {
		return "", Owner{}, fmt.Errorf("certgen: service owner %q: want dir=uid:gid", s)
	}
	return dir, o, nil
}

// ParseOwner parses "uid:gid"; empty means unchanged.
func ParseOwner(s string) (Owner, error) {
	if s == "" {
		return Owner{UID: -1, GID: -1}, nil
	}
	var o Owner
	if _, err := fmt.Sscanf(s, "%d:%d", &o.UID, &o.GID); err != nil || o.UID < 0 || o.GID < 0 {
		return Owner{}, fmt.Errorf("certgen: owner %q: want uid:gid", s)
	}
	return o, nil
}
