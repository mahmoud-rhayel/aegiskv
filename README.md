<p align="center">
  <img src="docs/assets/hero.svg" alt="AegisKV: a security-hardened, Raft-replicated key-value store" width="100%">
</p>

<p align="center">
  <a href="https://github.com/mahmoud-rhayel/aegiskv/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/mahmoud-rhayel/aegiskv/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="go.mod"><img alt="Go 1.26+" src="https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white"></a>
  <a href="https://github.com/mahmoud-rhayel/aegiskv/actions/workflows/security.yml"><img alt="Security scan" src="https://github.com/mahmoud-rhayel/aegiskv/actions/workflows/security.yml/badge.svg?branch=main"></a>
  <a href="SECURITY.md"><img alt="mTLS everywhere" src="https://img.shields.io/badge/security-mTLS%201.3%20%C2%B7%20RBAC%20%C2%B7%20AES--256--GCM-2ea44f"></a>
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
  <a href="https://mahmoud-rhayel.github.io/aegiskv/"><img alt="Live demo" src="https://img.shields.io/badge/live%20demo-GitHub%20Pages-8b5cf6?logo=github"></a>
</p>

**AegisKV** is a distributed key-value store written in Go. Every write is
replicated with Raft and fsynced by a majority before it is acknowledged,
reads are linearizable by default, and every byte on the wire travels over
mutual TLS 1.3. It ships with a cinematic **chaos console**: kill the leader,
split the cluster in two or inject latency, then watch the cluster
re-elect a leader, replicate and heal in real time.

<p align="center">
  <img src="docs/assets/demo.gif" alt="The chaos console driving the real 5-node cluster: write traffic, a leader crash, a split-brain partition and a heal" width="880">
  <br>
  <sub>Recorded from the real five-node Docker cluster: blast writes → kill the leader → split-brain partition (the minority stays a pre-candidate and cannot disrupt the majority) → heal. Try the in-browser simulation at <b><a href="https://mahmoud-rhayel.github.io/aegiskv/">mahmoud-rhayel.github.io/aegiskv</a></b>.</sub>
</p>

## Highlights

- **Raft from first principles.** A deterministic Raft core (`internal/raft`) with PreVote,
  CheckQuorum, ReadIndex reads, leadership transfer, snapshots with
  InstallSnapshot, and fast log back-tracking. It is verified by a seeded
  simulator over 120 chaos schedules and by a
  [Porcupine](https://github.com/anishathalye/porcupine) linearizability check
  against a real 5-node mTLS cluster under a nemesis.
- **Storage that survives a power cut.** A CRC-32C framed, segmented Raft
  WAL; a Bitcask state machine with hint files, crash-safe merges and TTLs;
  atomic snapshots. Torn tails are truncated, corruption in the middle of a
  log is a hard error, and the tests prove both.
- **Security by default.** mTLS 1.3 on every connection, including node to
  node. SPIFFE-style certificate identities, hashed API tokens with
  admin/read-write/read-only RBAC, per-principal rate limits, optional
  AES-256-GCM encryption at rest bound to each record's position, and
  hardened non-root distroless containers.
- **One command, zero configuration.** `docker compose up --build` generates
  a private CA, certificates, tokens and an encryption keyring. It then
  starts 5 nodes, the dashboard, Prometheus and a pre-provisioned Grafana.
- **Honest numbers.** A built-in closed-loop load generator records every
  latency sample. The figures below are real measurements, and the raw JSON
  is in [`docs/benchmarks/`](docs/benchmarks/).

## Quickstart

You need Docker Engine 26 or newer with Docker Compose v2. The full stack
used about 700 MiB of RAM at idle when measured.

```bash
git clone https://github.com/mahmoud-rhayel/aegiskv.git && cd aegiskv
```

```bash
docker compose up --build
```

| What | Where |
|---|---|
| Chaos console (live cluster) | <http://localhost:3000> |
| Grafana (anonymous viewer; admin password from `make creds`) | <http://localhost:3001> |
| Prometheus | <http://localhost:9090> |

Every port is bound to `127.0.0.1`. On first start, a one-shot `certgen` job
writes all credentials into a Docker volume. Each service mounts only its own
subdirectory of that volume, read-only. Nothing secret ever touches the repository.

Talk to the cluster with the bundled CLI. It runs inside the cluster network
with the admin credentials:

```bash
docker compose run --rm cli put greeting "hello, raft"
```

```bash
docker compose run --rm cli get greeting
```

```bash
docker compose run --rm cli status
```

```bash
docker compose run --rm cli bench --duration 10s --read-ratio 0.9
```

To use the CLI from the host instead, build it and copy the admin
credentials out of the volume (the stack must have started once):

```bash
make build creds
```

```bash
./bin/aegisctl status
```

## Architecture

```mermaid
flowchart LR
    subgraph clients[Clients]
        CLI[aegisctl / Go SDK]
        DASH[Chaos console<br/>nginx mTLS gateway]
        PROM[Prometheus]
    end
    subgraph cluster[AegisKV cluster · mutual TLS 1.3 on every edge]
        N1((Node 1<br/>leader))
        N2((Node 2))
        N3((Node 3))
        N4((Node 4))
        N5((Node 5))
    end
    CLI -- "gRPC :7000<br/>cert + token" --> N2
    DASH -- "HTTPS :8443<br/>cert + token" --> N1
    PROM -- "HTTPS :8443 /metrics<br/>cert" --> N3
    N1 <-- "Raft :7001" --> N2
    N1 <-- "Raft :7001" --> N3
    N1 <-- "Raft :7001" --> N4
    N1 <-- "Raft :7001" --> N5
```

Clients may talk to any node. Followers forward writes to the leader and
serve linearizable reads after confirming a read index with it, so clients
never need to know who leads. Inside a node, one goroutine owns the Raft
state. Each batch of Raft output is handled in a fixed order: persist, then
send, then apply, then advance:

```mermaid
flowchart TB
    API[gRPC / HTTPS API<br/>auth · RBAC · rate limit · validation] --> NODE
    subgraph NODE[node: single-goroutine Raft loop]
        direction LR
        RAFT[raft.RawNode<br/>pure state machine] -- Ready --> P[1 · persist<br/>WAL fsync]
        P --> S[2 · send<br/>mTLS gRPC streams]
        S --> A[3 · apply<br/>FSM]
        A --> ADV[4 · advance]
    end
    P --> WAL[(Raft WAL<br/>CRC-32C · AES-GCM)]
    A --> BC[(Bitcask<br/>keydir · hints · TTL)]
    BC -. every 50k entries .-> SNAP[(Snapshot)]
```

[`ARCHITECTURE.md`](ARCHITECTURE.md) covers the write and read paths,
snapshots and log compaction, crash recovery, the transport and the design
decisions in depth.

### Consistency and the client contract

| | Guarantee |
|---|---|
| Writes | Linearizable. Acknowledged only after a majority has fsynced the entry and the leader has applied it |
| Reads (default) | Linearizable via Raft ReadIndex: one heartbeat round, no disk write |
| Reads (`--stale`) | Served immediately by the local replica; may miss recent writes |

Every error tells the client what is safe to do next:

| gRPC code | Meaning | Retry a write? |
|---|---|---|
| `Unavailable` | refused before anything was proposed | yes, on another node |
| `ResourceExhausted` | rate limited | yes, after backing off |
| `Aborted`, `DeadlineExceeded` | outcome unknown (leader changed or timed out mid-request) | no, read back first |

The Go SDK in [`client/`](client/) follows this contract exactly. It never
silently retries a write that might have executed.

## Benchmarks

These numbers were measured on 2026-12-17 with `aegisctl bench` against the
Docker deployment. All five replicas, Prometheus, Grafana and the load
generator shared **one VM with 4 vCPUs (Intel Xeon @ 2.10 GHz), 15 GiB of
RAM and a virtio disk**. Every request used mTLS 1.3, a bearer token and
AES-256-GCM encryption at rest. Each write was fsynced on a majority. Values
were 256 bytes over 100,000 keys. Each run had a 3 s warm-up and a 30 s
measured window (20 s for the single-client runs).

| Workload | Op | ops/s | p50 ms | p95 ms | p99 ms | Errors |
|---|---|---:|---:|---:|---:|---:|
| 100% writes, 64 clients | write | **6,143** | 8.89 | 19.52 | 38.50 | 0 |
| 50/50, 64 clients | write | 3,259 | 8.23 | 18.43 | 38.62 | 0 |
| | read | 3,253 | 8.28 | 19.05 | 38.20 | 0 |
| 90% linearizable reads, 64 clients | write | 976 | 6.07 | 11.92 | 16.12 | 0 |
| | read | **8,782** | 5.96 | 11.98 | 16.81 | 0 |
| 90% stale reads, 64 clients | write | 1,770 | 8.95 | 20.43 | 34.76 | 0 |
| | read | **15,949** | 2.14 | 7.68 | 12.48 | 0 |
| 1 client, writes | write | 606 | 1.57 | 2.27 | 3.73 | 0 |
| 1 client, linearizable reads | read | 1,241 | 0.78 | 1.05 | 1.48 | 0 |

**Leader crash under load.** In this run, 64 clients wrote for 20 s while
the leader's replica was stopped abruptly (`aegisctl chaos crash`). A new
leader was elected **763 ms** later, based on node log timestamps. Over the
window, 110,198 writes succeeded (5,510 ops/s). Exactly **one** write failed:
it was in flight on the crashed leader and was reported as `Aborted`
(outcome unknown), not silently retried.
Latencies were p50 8.61 ms, p99 38.41 ms and p99.9 786 ms; the slowest
requests had waited out the election.

These numbers describe this deployment on this one shared machine. They
are not the ceiling of the design and not a comparison with any other
system. The raw reports, the methodology and the commands to reproduce them
are in [`docs/benchmarks/`](docs/benchmarks/).

## Security overview

| Layer | Control | Where |
|---|---|---|
| Transport | Mutual TLS 1.3 only (TLS 1.2 rejected), ECDSA P-256, a private CA | `internal/pki` |
| Peer identity | SPIFFE URI SANs (`spiffe://aegiskv.local/node/<id>`). The Raft port accepts only node certificates, and a node may only send messages as itself | `internal/transport` |
| Client authentication | Client certificate **and** bearer token (`aegis_<id>_<secret>`, 256-bit secret). Only SHA-256 hashes are stored, compared in constant time; lookups of unknown ids still compare against a dummy hash | `internal/auth` |
| Authorization | RBAC: `admin` (everything, including chaos), `read-write`, `read-only`. Token changes are hot-reloaded within 10 s | `internal/auth` |
| Abuse resistance | Per-principal token buckets, per-IP limits on failed authentication, bounded keys (1 KiB) and values (1 MiB), body and header limits, panic recovery | `internal/ratelimit`, `internal/server` |
| Data at rest | Optional AES-256-GCM with HKDF-derived per-purpose subkeys, a random nonce per record and AAD binding each record to its file and offset, with online key rotation | `internal/seal` |
| Supply chain | Distroless, non-root, read-only containers with no capabilities. Images pinned by digest. `gosec`, `govulncheck` and race tests in CI | `Dockerfile`, `.github/workflows` |

See [`SECURITY.md`](SECURITY.md) for the threat model, the cryptographic
choices and how to report a vulnerability.

## Chaos console

The dashboard in [`web/`](web/) (React 19, TypeScript, Tailwind CSS v4,
Motion) runs in two modes:

- **Live.** Served by `docker compose` at <http://localhost:3000>. It polls
  every node through an nginx gateway that holds the dashboard's client
  certificate, so the browser never sees a key. Its buttons call the nodes'
  admin-only fault-injection API.
- **Simulation.** Deployed to [GitHub Pages](https://mahmoud-rhayel.github.io/aegiskv/).
  A TypeScript Raft model runs entirely in the browser.

| Button | Live cluster | Shortcut |
|---|---|---|
| Kill Leader | stops the leader's replica abruptly; 8 s later it restarts from its on-disk state | `K` |
| Split-Brain Partition | isolates the leader plus one follower from the majority | `P` |
| Inject Latency | adds 120 ± 60 ms to every Raft link | `L` |
| Heal Cluster | clears every fault and restarts crashed nodes | `H` |
| Blast Write Traffic | 32 writers per node for 10 s, from each node's built-in load generator | `B` |

The console shows the topology with heartbeat and replication packets,
each node's role and term, a per-node Raft log aligned on the leader's
commit index, a role timeline, an event feed, and charts of throughput,
p99 latency and cluster health. The same faults can be scripted:
`aegisctl chaos crash | partition | latency | load | heal`.

<p align="center">
  <img src="docs/assets/dashboard.png" alt="The chaos console connected to the live cluster" width="880">
</p>

## Observability

- **Prometheus metrics** on every node, under the `aegiskv_` prefix. They cover
  requests by API, method and code; request latency; authentication failures;
  rate-limit rejections; recovered panics; Raft term, role, commit and apply
  indexes; per-follower replication lag; transport messages sent, received
  and dropped; leader changes; fsync, apply and snapshot durations; and chaos
  actions.
- **Grafana** opens on a pre-provisioned AegisKV dashboard with nothing to
  configure, no sign-up and no outbound calls.
- **Structured JSON logs** (`log/slog`), one line per event, with the node id on every line.

<p align="center">
  <img src="docs/assets/grafana.png" alt="Pre-provisioned Grafana dashboard" width="880">
</p>

## Using AegisKV

<details>
<summary><b>CLI</b> (<code>aegisctl</code>)</summary>

```text
aegisctl put KEY [VALUE] [--ttl 30s] [--file path]   store a value (stdin when VALUE is omitted)
aegisctl get KEY [--stale]                           linearizable by default
aegisctl del KEY
aegisctl scan [--prefix p] [--limit n]
aegisctl status                                      every node's role, term, leader, commit/apply/snapshot index, keys
aegisctl bench [-c 64] [--duration 30s] [--read-ratio 0.5] [--stale] [--preload]
aegisctl token create|revoke                         manage hashed API tokens
aegisctl keys generate|rotate                        manage the encryption-at-rest keyring
aegisctl certs init --out certs                      create a dev CA, certificates, tokens and keyring
aegisctl chaos crash|partition|latency|load|heal     fault injection (admin only)
```

Every flag can also be set as `AEGIS_<FLAG>`, for example `AEGIS_ENDPOINTS`. Pass
tokens with `--token-file`, never on the command line.
</details>

<details>
<summary><b>HTTPS JSON API</b></summary>

```text
GET    /v1/kv/{key}            read (?consistency=stale for a local read)
PUT    /v1/kv/{key}            write (raw body = value; ?ttl=30s)
DELETE /v1/kv/{key}
GET    /v1/kv?prefix=&limit=   ordered scan
GET    /v1/cluster/status      Raft state of the serving node
POST   /v1/cluster/transfer-leader
GET    /healthz  /readyz  /metrics
```

Every route requires a client certificate. Routes under `/v1` also need
`Authorization: Bearer <token>` with the matching role.
</details>

<details>
<summary><b>Go SDK</b></summary>

```go
c, err := client.New(client.Config{
    Endpoints: []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"},
    CAFile:    "certs/admin/ca.crt",
    CertFile:  "certs/admin/client.crt",
    KeyFile:   "certs/admin/client.key",
    Token:     token, // read from a file or secret store, never hard-coded
})
if err != nil {
    return err
}
defer c.Close()

if _, err := c.Put(ctx, []byte("user:42"), []byte(`{"name":"Ada"}`), time.Hour); err != nil {
    return err // Aborted or DeadlineExceeded means the outcome is unknown
}
res, err := c.Get(ctx, []byte("user:42")) // client.Stale() for a local read
```
</details>

## Project layout

| Path | What it is |
|---|---|
| `cmd/aegiskv` | the node binary (`serve`, `healthcheck`) |
| `cmd/aegisctl` | the operator CLI: KV, status, benchmarks, tokens, keys, certificates, chaos |
| `client/` | the Go SDK with the retry contract |
| `internal/raft` | the deterministic Raft core and its simulator tests |
| `internal/raftstore`, `internal/wal`, `internal/record` | the durable Raft log: segmented WAL with checksummed framing |
| `internal/bitcask`, `internal/fsm` | the state machine: storage engine, TTL, snapshots |
| `internal/seal` | AES-256-GCM encryption at rest and keyrings |
| `internal/node` | the Raft driver loop, forwarding, ReadIndex, snapshot install, cluster and linearizability tests |
| `internal/transport` | the mTLS gRPC peer transport and fault injection |
| `internal/server`, `internal/auth`, `internal/ratelimit`, `internal/pki` | the APIs, RBAC, limits and certificates |
| `internal/metrics`, `internal/telemetry`, `internal/bench` | Prometheus metrics, live windows and the load generator |
| `proto/`, `gen/` | the Protobuf contract and generated code |
| `web/` | the chaos console |
| `deploy/` | Prometheus and Grafana provisioning |

## Development

```bash
make help
```

| Target | Does |
|---|---|
| `make build` | builds `bin/aegiskv` and `bin/aegisctl` |
| `make test` | `go test -race ./...` |
| `make lint` | gofmt, `go vet`, staticcheck |
| `make sec` | gosec and govulncheck |
| `make check` | everything above, plus the dashboard's lint, type-check, tests and build |
| `make web-dev` | runs the dashboard dev server in simulation mode |
| `make up` / `make down` / `make status` | runs the Docker stack |
| `make bench` | runs a benchmark against the running stack |

The test suite exercises the system under faults rather than only on the
happy path:

- torn WAL and data-file tails, mid-log corruption, and tampered ciphertext;
- crashes in the middle of a merge, and interrupted snapshot restores;
- spoofed Raft senders, foreign CAs and TLS 1.2 clients;
- split-brain partitions, leader failover, and catch-up by snapshot;
- 120 seeded chaos schedules in the Raft simulator;
- a Porcupine-checked linearizability run against a real 5-node mTLS cluster.

CI runs all of it with `-race`, along with gosec, govulncheck and the
Docker end-to-end check in [`scripts/e2e.sh`](scripts/e2e.sh), on every push
to `main` and every pull request. Contributions are welcome; see
[`CONTRIBUTING.md`](CONTRIBUTING.md).

## License

[Apache License 2.0](LICENSE).
