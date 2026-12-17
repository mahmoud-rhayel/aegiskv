// Package pki issues and verifies the certificates that secure every AegisKV
// connection.
//
// Identities follow the SPIFFE URI convention inside a private trust domain:
//
//	spiffe://aegiskv.local/node/<id>      a cluster member
//	spiffe://aegiskv.local/client/<name>  an API client (CLI, dashboard, Prometheus)
//
// All keys are ECDSA P-256. TLS 1.3 is required and both sides authenticate
// (mutual TLS). Authorization decisions use the URI SAN, never the CN: the
// peer listener only accepts node identities, and a node may only send Raft
// messages that claim its own id.
package pki

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// TrustDomain is the SPIFFE trust domain of AegisKV identities.
const TrustDomain = "aegiskv.local"

// Kind is the category of an identity.
type Kind int

// Identity kinds.
const (
	KindUnknown Kind = iota
	KindNode
	KindClient
)

// Identity is an authenticated peer.
type Identity struct {
	Kind   Kind
	NodeID uint64
	Name   string
}

func (i Identity) String() string {
	switch i.Kind {
	case KindNode:
		return fmt.Sprintf("node/%d", i.NodeID)
	case KindClient:
		return "client/" + i.Name
	default:
		return "unknown"
	}
}

// ErrNoIdentity is returned when a certificate carries no AegisKV identity.
var ErrNoIdentity = errors.New("pki: certificate has no aegiskv identity")

// NodeURI returns the identity URI of a node.
func NodeURI(id uint64) *url.URL {
	return &url.URL{Scheme: "spiffe", Host: TrustDomain, Path: "/node/" + strconv.FormatUint(id, 10)}
}

// ClientURI returns the identity URI of a client.
func ClientURI(name string) *url.URL {
	return &url.URL{Scheme: "spiffe", Host: TrustDomain, Path: "/client/" + name}
}

// IdentityFromCert extracts the identity from a verified leaf certificate.
func IdentityFromCert(c *x509.Certificate) (Identity, error) {
	for _, u := range c.URIs {
		if u.Scheme != "spiffe" || u.Host != TrustDomain {
			continue
		}
		parts := strings.Split(strings.TrimPrefix(u.Path, "/"), "/")
		if len(parts) != 2 || parts[1] == "" {
			continue
		}
		switch parts[0] {
		case "node":
			id, err := strconv.ParseUint(parts[1], 10, 64)
			if err != nil || id == 0 {
				continue
			}
			return Identity{Kind: KindNode, NodeID: id}, nil
		case "client":
			return Identity{Kind: KindClient, Name: parts[1]}, nil
		}
	}
	return Identity{}, ErrNoIdentity
}

// CA is a certificate authority.
type CA struct {
	Cert *x509.Certificate
	Key  *ecdsa.PrivateKey
}

func serial() (*big.Int, error) {
	return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
}

func subjectKeyID(pub *ecdsa.PublicKey) []byte {
	der, _ := x509.MarshalPKIXPublicKey(pub)
	sum := sha256.Sum256(der)
	return sum[:20]
}

// NewCA creates a self-signed root CA restricted to issuing leaf certificates.
func NewCA(commonName string, validity time.Duration) (*CA, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	sn, err := serial()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          sn,
		Subject:               pkix.Name{CommonName: commonName, Organization: []string{"AegisKV"}},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(validity),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
		SubjectKeyId:          subjectKeyID(&key.PublicKey),
		// Name constraints: this CA may only vouch for identities in the
		// AegisKV trust domain.
		PermittedURIDomains: []string{TrustDomain},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &CA{Cert: cert, Key: key}, nil
}

// LoadCA parses a PEM certificate and PEM PKCS#8 private key.
func LoadCA(certPEM, keyPEM []byte) (*CA, error) {
	cert, err := ParseCertPEM(certPEM)
	if err != nil {
		return nil, err
	}
	blk, _ := pem.Decode(keyPEM)
	if blk == nil {
		return nil, errors.New("pki: no PEM block in CA key")
	}
	k, err := x509.ParsePKCS8PrivateKey(blk.Bytes)
	if err != nil {
		return nil, err
	}
	ek, ok := k.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("pki: CA key is not ECDSA")
	}
	return &CA{Cert: cert, Key: ek}, nil
}

// ParseCertPEM parses the first certificate in a PEM bundle.
func ParseCertPEM(data []byte) (*x509.Certificate, error) {
	blk, _ := pem.Decode(data)
	if blk == nil || blk.Type != "CERTIFICATE" {
		return nil, errors.New("pki: no certificate PEM block")
	}
	return x509.ParseCertificate(blk.Bytes)
}

// CertPEM returns the CA certificate in PEM form.
func (ca *CA) CertPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Cert.Raw})
}

// KeyPEM returns the CA private key in PEM PKCS#8 form.
func (ca *CA) KeyPEM() ([]byte, error) { return encodeKey(ca.Key) }

func encodeKey(k *ecdsa.PrivateKey) ([]byte, error) {
	der, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

func (ca *CA) issue(cn string, uri *url.URL, hosts []string, usages []x509.ExtKeyUsage, validity time.Duration) (certPEM, keyPEM []byte, err error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	sn, err := serial()
	if err != nil {
		return nil, nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:   sn,
		Subject:        pkix.Name{CommonName: cn, Organization: []string{"AegisKV"}},
		NotBefore:      now.Add(-5 * time.Minute),
		NotAfter:       now.Add(validity),
		KeyUsage:       x509.KeyUsageDigitalSignature,
		ExtKeyUsage:    usages,
		URIs:           []*url.URL{uri},
		SubjectKeyId:   subjectKeyID(&key.PublicKey),
		AuthorityKeyId: ca.Cert.SubjectKeyId,
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else if h != "" {
			tmpl.DNSNames = append(tmpl.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.Cert, &key.PublicKey, ca.Key)
	if err != nil {
		return nil, nil, err
	}
	kp, err := encodeKey(key)
	if err != nil {
		return nil, nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), kp, nil
}

// IssueNode issues a certificate usable as both TLS server and client for a
// cluster member, valid for the given DNS names / IP addresses.
func (ca *CA) IssueNode(id uint64, hosts []string, validity time.Duration) (certPEM, keyPEM []byte, err error) {
	return ca.issue(fmt.Sprintf("aegiskv-node-%d", id), NodeURI(id), hosts,
		[]x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, validity)
}

// IssueClient issues a client-only certificate.
func (ca *CA) IssueClient(name string, validity time.Duration) (certPEM, keyPEM []byte, err error) {
	if name == "" || strings.ContainsAny(name, "/ ") {
		return nil, nil, fmt.Errorf("pki: invalid client name %q", name)
	}
	return ca.issue("aegiskv-client-"+name, ClientURI(name), nil,
		[]x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, validity)
}
