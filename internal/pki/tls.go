package pki

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Files locates a PEM CA bundle and a key pair on disk.
type Files struct {
	CA   string
	Cert string
	Key  string
}

// reloader serves a key pair from disk and transparently picks up rotated
// certificates (checked at most every few seconds), enabling certificate
// rotation without restarts.
type reloader struct {
	certFile, keyFile string
	mu                sync.Mutex
	cert              *tls.Certificate
	modCert, modKey   time.Time
	lastCheck         time.Time
}

func newReloader(certFile, keyFile string) (*reloader, error) {
	r := &reloader{certFile: filepath.Clean(certFile), keyFile: filepath.Clean(keyFile)}
	if err := r.load(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *reloader) load() error {
	cst, err := os.Stat(r.certFile)
	if err != nil {
		return err
	}
	kst, err := os.Stat(r.keyFile)
	if err != nil {
		return err
	}
	if kst.Mode().Perm()&0o007 != 0 {
		return fmt.Errorf("pki: private key %s is accessible by other users (mode %v)", r.keyFile, kst.Mode().Perm())
	}
	pair, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return fmt.Errorf("pki: load key pair: %w", err)
	}
	r.cert, r.modCert, r.modKey = &pair, cst.ModTime(), kst.ModTime()
	return nil
}

func (r *reloader) get() (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if time.Since(r.lastCheck) > 5*time.Second {
		r.lastCheck = time.Now()
		cst, err1 := os.Stat(r.certFile)
		kst, err2 := os.Stat(r.keyFile)
		if err1 == nil && err2 == nil && (!cst.ModTime().Equal(r.modCert) || !kst.ModTime().Equal(r.modKey)) {
			// Keep serving the previous pair if the new one is half-written.
			_ = r.load()
		}
	}
	return r.cert, nil
}

// LoadPool reads a PEM CA bundle into a cert pool.
func LoadPool(caFile string) (*x509.CertPool, error) {
	data, err := os.ReadFile(filepath.Clean(caFile))
	if err != nil {
		return nil, fmt.Errorf("pki: read CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, errors.New("pki: CA file contains no certificates")
	}
	return pool, nil
}

// ServerConfig returns a TLS 1.3 server configuration that requires and
// verifies client certificates issued by the CA.
func ServerConfig(f Files) (*tls.Config, error) {
	pool, err := LoadPool(f.CA)
	if err != nil {
		return nil, err
	}
	rl, err := newReloader(f.Cert, f.Key)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  pool,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return rl.get()
		},
	}, nil
}

// ClientConfig returns a TLS 1.3 client configuration presenting the key
// pair and trusting only the CA.
func ClientConfig(f Files) (*tls.Config, error) {
	pool, err := LoadPool(f.CA)
	if err != nil {
		return nil, err
	}
	rl, err := newReloader(f.Cert, f.Key)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return rl.get()
		},
	}, nil
}

// PeerIdentity extracts the identity from a completed TLS handshake.
func PeerIdentity(cs *tls.ConnectionState) (Identity, error) {
	if cs == nil || len(cs.VerifiedChains) == 0 || len(cs.VerifiedChains[0]) == 0 {
		return Identity{}, ErrNoIdentity
	}
	return IdentityFromCert(cs.VerifiedChains[0][0])
}
