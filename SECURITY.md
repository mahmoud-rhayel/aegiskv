# Security

AegisKV is built on the assumption that the network is hostile and that disks get lost.
This document covers how to report a vulnerability, the threat model the
design defends against, the cryptographic choices behind it, and the limits
you should know about before deploying it.

## Reporting a vulnerability

Please **do not open a public issue** for a security problem.

Report it privately through GitHub instead. Open the repository's
**Security** tab and choose **Report a vulnerability**. You can also use
[this link](https://github.com/mahmoud-rhayel/aegiskv/security/advisories/new).
The report stays visible only to the maintainers until an advisory is published.

A useful report includes:

- the affected version or commit,
- the component (for example `internal/auth` or the dashboard gateway),
- steps or a proof of concept to reproduce it,
- the impact as you understand it.

What to expect: an acknowledgement as soon as the report has been read. Then
an assessment together with you, a fix on the supported line, and a published
GitHub Security Advisory that credits you unless you prefer otherwise. Please
allow a reasonable time for a fix before any public disclosure.

| Version | Supported |
|---|---|
| 1.0.x | yes |
| older | no |

## Threat model

### What is protected

| Asset | Property |
|---|---|
| Stored keys and values | confidentiality (with encryption at rest), integrity, durability |
| The replicated log and cluster membership | integrity: only cluster members may take part in consensus |
| API tokens, certificates, the encryption keyring | confidentiality |
| Availability of the service | best effort, within the limits below |

### Trust boundaries

```mermaid
flowchart LR
    subgraph U[Untrusted]
        NET[Network<br/>attacker]
        WEB[Other web pages in<br/>the operator's browser]
        DISK[Stolen disk,<br/>volume or backup]
    end
    subgraph C[Controls]
        GW{{Dashboard gateway<br/>CSRF + DNS-rebinding guards}}
        MTLS{{Mutual TLS 1.3<br/>cluster CA only}}
        AUTH{{Token + RBAC<br/>rate limits · validation}}
        SEAL{{AES-256-GCM<br/>position-bound records}}
    end
    subgraph T[Trusted]
        NODES[(Cluster nodes)]
        CA[CA private key<br/>kept offline]
    end
    NET --> MTLS
    WEB --> GW --> MTLS
    MTLS --> AUTH --> NODES
    DISK --> SEAL --> NODES
    CA -. issues certificates .-> MTLS
```

### Adversaries in scope

| Adversary | Can | Cannot |
|---|---|---|
| **Network attacker** (passive or active, on any link) | observe and tamper with traffic, connect to any port | read or alter traffic (TLS 1.3); complete a handshake without a certificate from the cluster CA; downgrade to TLS 1.2 |
| **Unauthenticated party with a valid client certificate but no token** | open a connection | call any `/v1` or gRPC method; probe which token ids exist (unknown ids still cost a constant-time comparison); brute-force tokens (a 256-bit secret, and failures are rate limited per IP) |
| **Authenticated client with a lower role** | use its own role | write with a read-only token; use chaos or administrative endpoints without `admin` |
| **Client certificate holder posing as a node** | connect to the client API | join Raft: the peer listener accepts only `spiffe://aegiskv.local/node/<id>` identities of configured members |
| **A compromised node certificate** | speak as that one node | send Raft messages claiming another node's id (the transport checks `From` against the certificate) |
| **Thief of a disk, volume or backup** (encryption at rest enabled) | read the files | decrypt values, keys or log entries; modify, move, splice or replay records without detection |
| **Malicious web page** in a browser that can reach the dashboard | send cross-site requests to `localhost:3000` | trigger chaos actions or read cluster status (a custom header forces a CORS preflight that is refused, the `Host` allowlist defeats DNS rebinding, and the nodes accept only JSON on chaos calls) |
| **Abusive client** | send many or large requests | exceed its token bucket; send keys over 1 KiB, values over 1 MiB, or oversized bodies and headers; crash the process with a panic-inducing request (panics are recovered and counted) |
| **Compromised dependency** | ship malicious or vulnerable code | go unnoticed by `govulncheck` in CI for known vulnerabilities; slip in silently, because base images are pinned by digest and updates arrive as reviewed Dependabot pull requests |

### Out of scope

- **Root on a node, or access to its memory.** Such an attacker can read the
  keyring file, the in-memory key directory and the node's private key.
  Encryption at rest protects data that has left the machine, not a running node.
- **A compromised CA private key.** Whoever holds it can mint node and
  client identities. Keep it offline; the Docker deployment mounts it into no
  service (see below).
- **Byzantine nodes.** Raft tolerates crashed and partitioned nodes, not
  malicious ones. A node that holds valid credentials and lies about its log
  can corrupt the cluster. Protect node credentials accordingly.
- **Denial of service by an admin**, or volumetric floods below the
  transport layer. Rate limits bound per-principal abuse; they are not a DDoS shield.
- **Traffic analysis and metadata.** Encryption at rest hides contents, not
  the number of records, their sizes or access patterns.

## Controls and where they live

| Threat (STRIDE) | Control | Code |
|---|---|---|
| Spoofing a client | mTLS client certificate **and** bearer token on every request | `internal/server/server.go`, `internal/auth` |
| Spoofing a node | node-only URI SAN on the peer listener; per-message `From` check | `internal/transport/transport.go` |
| Tampering in transit | TLS 1.3 AEAD; TLS 1.2 and below are refused | `internal/pki/tls.go` |
| Tampering at rest | CRC-32C on every frame (accidental damage); AES-GCM tag with position-bound AAD (deliberate tampering); SHA-256 over snapshots | `internal/record`, `internal/seal`, `internal/fsm` |
| Repudiation | structured JSON logs with the authenticated principal and remote address on denied and failed requests | `internal/server` |
| Information disclosure | encryption at rest; tokens stored only as hashes; secret files created `0600`; no secret in logs, URLs or images | `internal/seal`, `internal/auth`, `internal/certgen` |
| Denial of service | per-principal token buckets, per-IP limits on failed authentication, bounded memory for limiter state (10,000 keys), size limits, gRPC stream and keepalive limits, HTTP header timeouts, bounded chaos parameters | `internal/ratelimit`, `internal/server` |
| Elevation of privilege | RBAC checked per request; chaos needs `admin` **and** the `--chaos` flag; dashboard gateway exposes only status and chaos paths, never the key-value API | `internal/auth`, `internal/server/httpapi.go`, `web/nginx.conf` |

Roles:

| Role | `kv:read` | `kv:write` | `cluster:read` | `cluster:admin` | `chaos` |
|---|:---:|:---:|:---:|:---:|:---:|
| `read-only` | ✓ | | ✓ | | |
| `read-write` | ✓ | ✓ | ✓ | | |
| `admin` | ✓ | ✓ | ✓ | ✓ | ✓ |

## Cryptographic choices

| Purpose | Choice | Why |
|---|---|---|
| Transport | **TLS 1.3 only**, mutual authentication, Go's `crypto/tls` defaults for cipher suites and key exchange | No downgrade surface. Every TLS 1.3 suite is an AEAD with forward secrecy. Go's defaults include the hybrid post-quantum `X25519MLKEM768` key exchange between Go peers |
| Certificates | **ECDSA P-256**, SPIFFE-style URI SANs; node certificates carry server and client auth usages, client certificates client auth only | Small and fast, and supported everywhere. Authorization uses the URI SAN, never the CN |
| Certificate rotation | key pairs are re-read from disk when they change (checked at most every 5 s) | Certificates can be renewed without a restart |
| API tokens | `aegis_<12-hex id>_<256-bit secret>` from `crypto/rand`; the server stores **SHA-256(domain ‖ secret)** | A 256-bit random secret cannot be brute-forced. A slow password hash (bcrypt, Argon2) would add latency to every request without adding security. The domain prefix separates these hashes from any other SHA-256 use |
| Token comparison | `crypto/subtle.ConstantTimeCompare`; unknown ids are compared against a dummy hash | Timing reveals neither the secret nor whether an id exists |
| Encryption at rest | **AES-256-GCM** with a fresh random 96-bit nonce per record (`cipher.NewGCMWithRandomNonce`) | A standard, hardware-accelerated AEAD. Random nonces need no counter state that a crash could roll back |
| Key separation | **HKDF-SHA256** derives one subkey per purpose (WAL, data, snapshots) from each master key | Ciphertext from one domain can never be accepted in another |
| Record binding | the AAD carries the file id, offset and record type | Records cannot be copied, moved, reordered or replayed from another file without failing authentication |
| Key rotation | keyrings hold several numbered master keys, one active (`aegisctl keys rotate`) | Rotation is online: new writes use the new key, old records stay readable, and merges re-encrypt them |
| Integrity of snapshots | SHA-256 over the file, verified before install, plus sealing when encryption is on | A truncated or altered snapshot is refused |
| Randomness | `crypto/rand` for every key, nonce, token and serial. `math/rand` only for election jitter, load generation and simulations (each annotated) | |

**Nonce budget.** With random 96-bit nonces, NIST SP 800-38D limits a single
key to 2³² encryptions. Each master key yields three independent subkeys,
so rotate the master key well before about four billion records have been
written in any one domain. In practice, rotate on a schedule.

## Secrets and credential handling

- **Nothing secret is committed.** `.gitignore` excludes keys, certificates,
  tokens, keyrings, `.env` files and data directories. The release history
  was scanned to confirm that no private key, certificate, token or other
  secret is tracked.
- **Local development.** `make certs` (that is, `aegisctl certs init --out certs`)
  creates a fresh CA, node and client certificates, three role tokens, a
  dashboard token and an encryption keyring. Private keys and tokens are
  written `0600`. Each token goes only to its owner's file, and the nodes
  store nothing but its hash (`tokens.json`). `aegisctl token create` prints
  a new token once and never stores it.
- **Docker deployment.** A one-shot `certgen` job writes everything into the
  `secrets` volume, one subdirectory per consumer, each owned by that
  service's user. Every service mounts **only its own subdirectory,
  read-only**. The CA key stays in `ca/`, which no running service mounts.
  The dashboard's token is loaded into nginx and never reaches the browser.
  Grafana's admin password is generated too, never hard-coded.
- **Revocation.** `aegisctl token revoke --id <id>` removes a token, and
  nodes reload the token file within 10 seconds.
- **Containers.** Distroless node and CLI images, an unprivileged nginx
  dashboard, and Prometheus and Grafana images, all pinned by digest. Each
  runs as a non-root user with read-only root filesystems, `cap_drop: [ALL]`,
  `no-new-privileges`, PID limits, and every port bound to `127.0.0.1`.

## Hardening for production

The Docker deployment is a complete demonstration, not a production
blueprint. Before running AegisKV with real data:

1. **Use your own PKI.** Issue short-lived certificates from a CA you
   control (for example SPIRE or an internal CA), and keep the CA key
   offline. The development CA's certificates are valid for a year.
2. **Turn chaos off.** Start nodes without `--chaos`, and do not deploy the
   dashboard gateway, which holds an admin token.
3. **Enable encryption at rest** with a keyring delivered by your secret
   manager or KMS, not stored beside the data. Rotate it on a schedule.
4. **Give every client its own token** with the narrowest role, and rotate tokens.
5. **Tune `--rate-limit`, `--rate-burst` and `--auth-fail-rate`** to your traffic.
6. **Alert on `aegiskv_auth_failures_total`, `aegiskv_rate_limited_total` and
   `aegiskv_recovered_panics_total`.**
7. **Keep the nodes on a private network.** Only the client port (7000) needs
   to be reachable by applications. The peer port (7001) should be reachable
   by other nodes only.

## Known limitations

- **No certificate revocation lists or OCSP.** A leaked certificate stays
  valid until it expires or the CA is replaced. Short certificate lifetimes
  are the mitigation. A stolen client certificate is still useless without a
  token.
- **Tokens are bearer credentials.** Anyone who holds one, together with a
  valid client certificate, acts with its role until it is revoked.
- **Successful requests are logged only at `debug` level.** Denied and
  failed requests are logged at `warn` and above. There is no separate
  tamper-evident audit log.
- **The in-memory key directory holds plaintext keys** of the state machine.
  This is inherent to serving reads from a running node.

## How security is verified

- **Tests.** The suites include, among others:
  - forged and malformed tokens, and wrong roles (`internal/auth`, `internal/server`);
  - spoofed Raft senders, client certificates on the peer port, foreign CAs
    and TLS 1.2 clients (`internal/transport`);
  - tampered, spliced and wrong-key ciphertext (`internal/seal`, `internal/wal`, `internal/bitcask`);
  - tampered snapshots (`internal/fsm`);
  - recovered panics, oversized bodies and unknown JSON fields (`internal/server`);
  - cross-site content types on admin endpoints (`internal/server`).
- **Static analysis.** CI runs `gosec` on every push to `main` and every
  pull request, with zero findings. Every `#nosec` annotation (46 in all,
  41 of them outside tests) carries a written justification, for example
  integer conversions bounded by an earlier check, or file paths that come
  from the operator's own configuration.
- **Dependencies.** CI runs `govulncheck` on the same events, and the scheduled
  [security workflow](.github/workflows/security.yml) re-runs it weekly so
  newly published vulnerabilities surface without a code change.
  Dependabot keeps Go modules, npm packages, GitHub Actions and base images current.
- **Concurrency.** The whole test suite runs under the race detector in CI.
