# AegisKV architecture

This document explains how AegisKV is put together and why. It follows a
request from the network down to the disk, then covers replication,
snapshots, recovery, the security boundaries and the chaos tooling. Code
references are relative to the repository root.

## Contents

1. [The big picture](#1-the-big-picture)
2. [One node](#2-one-node)
3. [Write path](#3-write-path)
4. [Read path and consistency](#4-read-path-and-consistency)
5. [Raft](#5-raft)
6. [Storage](#6-storage)
7. [Snapshots and log compaction](#7-snapshots-and-log-compaction)
8. [Crash recovery](#8-crash-recovery)
9. [Transport](#9-transport)
10. [Failure semantics and the client contract](#10-failure-semantics-and-the-client-contract)
11. [Observability](#11-observability)
12. [Chaos engineering](#12-chaos-engineering)
13. [The dashboard](#13-the-dashboard)
14. [Design decisions](#14-design-decisions)

## 1. The big picture

A cluster is 3–7 identical nodes (5 in the Docker deployment). Every node runs
the same binary, `aegiskv serve`, and exposes three listeners:

| Port | Listener | Who may connect | Authentication |
|---|---|---|---|
| 7000 | gRPC client API (`aegis.v1.KV`, `aegis.v1.Cluster`) | API clients | mTLS client certificate **and** bearer token (RBAC) |
| 7001 | gRPC peer transport (`aegis.v1.RaftTransport`) | other nodes only | mTLS with a *node* identity; the Raft `From` field must match it |
| 8443 | HTTPS gateway (JSON API, health, metrics, chaos) | operators, Prometheus, the dashboard | mTLS; bearer token for `/v1/*` |

```mermaid
flowchart LR
    subgraph clients[Clients]
        CLI[aegisctl / Go SDK]
        DASH[Dashboard<br/>nginx gateway]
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

Clients may talk to **any** node. A follower forwards writes to the leader
over the peer transport and serves linearizable reads after confirming the
read index with the leader, so clients never need to track who leads.

## 2. One node

```mermaid
flowchart TB
    subgraph api[internal/server]
        GRPC[gRPC KV + Cluster<br/>grpcapi.go]
        HTTP[HTTPS gateway<br/>httpapi.go]
        SEC[recover → observe → authenticate<br/>→ authorize → rate-limit → validate]
        CHAOS[chaos.go]
    end
    subgraph core[internal/node]
        LOOP[run loop<br/>single goroutine owns raft.RawNode]
    end
    RAFT[internal/raft<br/>deterministic Raft core]
    RS[internal/raftstore<br/>durable log]
    WAL[internal/wal<br/>segmented, CRC-32C, sealed]
    FSM[internal/fsm<br/>state machine + snapshots]
    BC[internal/bitcask<br/>log-structured engine + B-tree keydir]
    TR[internal/transport<br/>per-peer streams, snapshots, forwarding]
    SEAL[internal/seal<br/>AES-256-GCM, HKDF subkeys]

    GRPC --> SEC
    HTTP --> SEC
    SEC --> LOOP
    CHAOS --> TR
    LOOP <--> RAFT
    LOOP --> RS --> WAL
    LOOP --> FSM --> BC
    LOOP <--> TR
    WAL -.-> SEAL
    BC -.-> SEAL
    FSM -.-> SEAL
```

The **run loop** (`internal/node/node.go`, `run`) is the heart of a node. One
goroutine owns the `raft.RawNode` and every piece of replication state
(pending proposals, outstanding reads, snapshot bookkeeping). Everything else
talks to it through channels: incoming Raft messages (`recvc`), proposals
(`propc`), read requests (`readc`) and closures that must run on the loop
(`localc`). That removes locks from the consensus path and makes the ordering
rule of a Raft `Ready` (persist → send → apply → advance) easy to see in
`handleReady`.

Nothing slow runs on the loop:

* Snapshot creation captures an O(1) copy-on-write view of the B-tree and
  writes the file in a background goroutine (`maybeSnapshot`).
* Installing a snapshot received from the leader also runs in the
  background (`startRestore`); committed entries are buffered meanwhile, so
  the node keeps answering heartbeats.
* Storage merges run in the background and never block snapshot capture
  (`bitcask.Store.TryView`).

## 3. Write path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (SDK)
    participant F as Follower N2
    participant L as Leader N1
    participant P as Followers N3..N5
    C->>F: KV.Put (mTLS + token)
    F->>F: authenticate, authorize kv:write,<br/>rate-limit, validate key/value/TTL
    F->>L: RaftTransport.Forward(command)
    L->>L: propose → append to log
    L->>L: WAL append + fsync (group commit)
    par replicate
        L->>F: MsgApp
        L->>P: MsgApp
    end
    F->>F: WAL append + fsync
    P->>P: WAL append + fsync
    F-->>L: MsgAppResp
    P-->>L: MsgAppResp
    L->>L: majority persisted → commit,<br/>apply to Bitcask
    L-->>F: Forward reply (index, term, result)
    F-->>C: PutResponse (header: index, term, node)
```

Details worth knowing:

* **Group commit.** The loop drains up to 1,024 queued proposals into one
  `Ready`, so one fsync covers many writes (`run`, `propose`).
* **Pipelining.** The leader streams appends to each follower without waiting
  for the previous batch to be acknowledged; progress tracking and flow
  control live in `internal/raft/progress.go`.
* **Validation is deterministic.** `fsm.decode` rejects malformed commands
  the same way on every replica, so a bad command cannot make replicas
  diverge; the API layer rejects it earlier with `InvalidArgument`.
* **Forwarding errors are classified** (`node.forwardOutcome`): only a
  refusal the leader issued *before* proposing (`FailedPrecondition`) is
  retried. A timeout, lost leadership or a broken connection after the
  request reached the leader is reported as *outcome unknown*, because
  retrying could apply the write twice.

## 4. Read path and consistency

| Consistency | How | Cost |
|---|---|---|
| **Linearizable** (default) | Raft ReadIndex: the leader records its commit index, confirms it is still leader with one heartbeat round, and the serving replica waits until it has applied that index before reading locally | one heartbeat round trip, no disk write |
| **Stale** (`--stale`, `CONSISTENCY_STALE`) | read the local replica immediately | local only; may miss recent writes |

Writes are linearizable: a write is acknowledged only after it is committed
on a majority and applied by the leader.

Linearizability is tested, not assumed. `internal/node/linearizability_test.go`
runs ten concurrent clients against a real five-node cluster over mutual TLS
while a nemesis goroutine kills leaders, restarts nodes, partitions minorities
or the leader, and heals. Snapshots are taken every 300 entries so that
catch-up by InstallSnapshot happens during the run. The recorded history is
then checked with the
[Porcupine](https://github.com/anishathalye/porcupine) linearizability
checker. (The test disables fsync to stay fast; its crashes are process
restarts, which keep the OS page cache, so the history is unaffected.)

## 5. Raft

`internal/raft` is a from-scratch implementation of Raft as a **deterministic
state machine**. It performs no I/O, starts no goroutines and reads no clocks;
it is driven only by `Tick`, `Step`, `Propose` and `ReadIndex`, and emits a
`Ready`. That makes every scenario reproducible from a seed:
`internal/raft/sim_test.go` simulates whole clusters with message loss,
partitions and crashes, without timing flakiness.

Beyond the core algorithm it implements the production extensions from
Ongaro's thesis:

| Feature | Why it matters here |
|---|---|
| **PreVote** (§9.6) | A node first asks whether it *could* win before bumping its term. A partitioned node that rejoins cannot force a healthy leader to step down. The dashboard shows this: minority nodes stay `PRE-CANDIDATE` at the old term. |
| **CheckQuorum** (§6.2) | A leader that cannot reach a majority for an election timeout steps down, so an isolated old leader stops accepting writes. Followers that recently heard from a leader ignore vote requests (leader stickiness). |
| **ReadIndex** (§6.4) | Linearizable reads without appending to the log. |
| **Leadership transfer** (§3.10) | `POST /v1/cluster/transfer-leader`, also used on graceful shutdown. |
| **Snapshots + InstallSnapshot** | Log compaction and catch-up for far-behind followers. |
| **Fast backtracking** | Conflict-term hints let a leader find the divergence point in one round trip per term instead of one per entry. |

Timing defaults (`--tick`, `--election-ticks`): 50 ms tick, 10-tick election
timeout (randomised 500–1,000 ms), heartbeat every tick.

## 6. Storage

Each node's data directory:

```
/data
├── wal/          Raft log: <seq>.wal segments (64 MiB), sealed records
├── kv/           Bitcask: <id>.data files (64 MiB) + <id>.hint files after merge
└── snap/         snapshot files <index>-<term>.snap (hex), newest two kept
```

### Record framing (`internal/record`)

Every on-disk format shares one frame: `length u32 | crc32c u32 | type u8 |
payload`. The CRC-32C (Castagnoli) checksum covers the type and payload, and
the length is bounded, so a corrupt length can never trigger a huge
allocation. Crash recovery classifies damage
(`record.ClassifyDamage`):

* **Torn write** (damage only at the tail of the newest file) → truncate. The
  write was never acknowledged.
* **Corruption followed by valid data** → `ErrCorrupt` and refuse to start.
  Silently truncating would drop acknowledged writes and break Raft's safety
  assumptions.

### Raft log (`internal/wal`, `internal/raftstore`)

A segmented write-ahead log. Appends are buffered and `Sync` flushes and
fsyncs, so one fsync commits a batch. `raftstore` layers it under the
in-memory `raft.MemoryStorage`. Every segment starts with the current
snapshot metadata and hard state, so whole segments can be deleted after
compaction without losing either.

### State machine engine (`internal/bitcask`)

A Bitcask-style log-structured hash table (Sheehy & Smith, 2010) with an
**ordered** in-memory key directory (a B-tree):

* **Writes** append a record to the active data file; the keydir points to
  the newest record of each key.
* **Reads** are one positioned read (`pread`).
* **Scans** walk the B-tree, so prefix scans and pagination are cheap.
* **TTL** is stored per record; expired keys are invisible to reads and
  dropped by merges.
* **Merge** rewrites immutable files without overwritten, deleted or expired
  records, and writes *hint files* for fast restarts. It starts when at
  least 32 MiB **and** 50% of the bytes on disk are dead.
* **Every record carries the Raft index that produced it.** Recovery
  resolves each key to its highest-index record regardless of file order,
  and the maximum index doubles as the persisted *applied index*. Data-file
  appends therefore need no per-write fsync: the Raft WAL is the source of
  truth, and after a crash the node replays the committed suffix of the log
  beyond the engine's applied index.

### Encryption at rest (`internal/seal`)

With `--encryption-key-file`, every WAL record, data-file record, hint record
and snapshot is sealed with AES-256-GCM:

* A keyring holds 256-bit master keys with numeric ids; one is active.
* Master keys are never used directly. HKDF-SHA256 derives one subkey per
  purpose (WAL, data, snapshot), so ciphertext from one domain cannot be
  replayed into another.
* Each record gets a fresh random 96-bit nonce
  (`cipher.NewGCMWithRandomNonce`).
* The AAD binds each record to its physical position (file id, offset,
  record type). A record copied, moved or reordered on disk fails
  authentication.
* Rotation (`aegisctl keys rotate`) is online: new writes use the new key,
  old records stay readable, and merges re-encrypt them as they rewrite data.

## 7. Snapshots and log compaction

```mermaid
flowchart LR
    A[applied index ≥ last snapshot + 50,000] --> B["TryView: O(1) copy-on-write<br/>clone of the B-tree"]
    B --> C[background: stream every live key<br/>into a sealed, SHA-256-summed file]
    C --> D[loop: record snapshot in the raft log,<br/>compact all but the last 5,000 entries]
    D --> E[background: merge if worthwhile]
    F[follower behind the compacted log] --> G[leader streams the file<br/>in 256 KiB chunks · InstallSnapshot]
    G --> H[follower verifies SHA-256,<br/>persists the snapshot metadata]
    H --> I[background: build a new engine beside the old one,<br/>commit marker, atomic directory swap]
    I --> J[apply the buffered committed entries]
```

* **Point-in-time without stopping writes.** `bitcask.Store.TryView` clones
  the keydir copy-on-write in O(1). The snapshot reflects exactly the applied
  index at that moment, while writes keep flowing into the live tree.
* **Never stall the loop.** If a merge holds the data files, `TryView`
  returns `ErrBusy` and the snapshot is retried after the next `Ready`.
* **Atomic restore.** The new engine is built in `kv.restore/`. A
  `RESTORE_COMPLETE` marker is the commit point, then `kv/` is swapped
  atomically. A crash before the marker discards the partial restore; a
  crash after it completes the swap on the next start
  (`fsm.recoverRestore`).
* **Cadence.** Snapshot every 50,000 applied entries and keep 5,000 trailing
  entries, so a briefly lagging follower catches up from the log instead of
  needing a full snapshot (`--snapshot-entries`, `--snapshot-trailing`).

## 8. Crash recovery

On start (`node.Start`):

1. Replay the Raft WAL. Torn tails are truncated; real corruption stops the
   node (fail-stop).
2. Open the engine. Torn tails of unsealed data files are truncated; damage
   inside sealed files is `ErrCorrupt`. A corrupt engine directory is
   quarantined (`kv.corrupt-<time>`) and rebuilt from the newest snapshot
   plus the log, since the Raft log and snapshots are the source of truth.
3. If the engine is behind the newest snapshot (for example a crash
   mid-restore), restore from the snapshot.
4. Raft re-delivers committed entries above the engine's applied index; they
   are applied again in order.

In the Docker deployment, recreating every container recovered all 78,638
keys from snapshots and WAL. The chaos API's `crash` closes a replica
abruptly and reopens it from disk, exercising this path on demand.

**Fail-stop.** Any storage error on the consensus path (WAL write, fsync,
apply, snapshot install) stops the replica and marks it failed
(`node.Failure`, role `failed`) rather than continuing with state that might
diverge from its peers.

## 9. Transport

`internal/transport` carries Raft traffic over gRPC:

* **One long-lived stream per peer**, fed by a dedicated sender goroutine
  with a bounded queue (4,096 messages) and batches of up to 128 messages per
  write. The Raft loop never blocks on a slow peer. When the queue is full
  the oldest traffic is dropped, which Raft tolerates (heartbeats and probes
  retransmit).
* **Snapshots** use a separate client-streaming RPC (`InstallSnapshot`) in
  256 KiB chunks. The receiver verifies a SHA-256 of the whole file before
  handing it to Raft.
* **Forwarding** (`Forward`) lets followers submit client writes to the
  leader.
* **Identity enforcement.** The server side requires a *node* certificate
  (`spiffe://aegiskv.local/node/<id>`) and drops any message whose `From`
  field differs from the authenticated id. A stolen client certificate
  cannot inject Raft traffic, and one node cannot impersonate another.

## 10. Failure semantics and the client contract

The API maps internal outcomes to gRPC codes with a precise meaning
(`internal/server/errors.go`):

| Code | Meaning | Safe to retry a write? |
|---|---|---|
| `Unavailable` ("replica is down", "no leader available") | refused before anything was proposed | **yes** |
| `ResourceExhausted` | rate limited | **yes** (after backing off) |
| `Aborted` | leadership changed, the replica stopped, or the connection to the leader broke mid-request: **outcome unknown** | no (read back first) |
| `DeadlineExceeded` | timed out: **outcome unknown** | no (read back first) |
| `InvalidArgument`, `Unauthenticated`, `PermissionDenied` | the request is wrong | no |

The Go SDK (`client/`) follows this contract (`client/client_test.go`).
Writes are retried on another endpoint only when the error proves the
request never ran. Reads, being idempotent, are also retried on transient
errors. Requests rotate round-robin across endpoints.

## 11. Observability

* **Metrics.** Each node exposes Prometheus metrics at `GET /metrics` over
  mTLS: request rate, latency and status by API and method, auth failures,
  rate limiting, recovered panics, Raft role, term, leader, commit, applied
  and snapshot indexes, per-peer match index and lag, proposals by outcome,
  leader changes, WAL fsync latency, apply latency and batch size, snapshot
  duration, keys and bytes on disk, and transport messages sent, received
  and dropped by type and peer.
* **Grafana.** The provisioned dashboard
  (`deploy/grafana/dashboards/aegiskv.json`, 25 panels) is the home
  dashboard.
* **Logs** are structured JSON (`log/slog`). Every failed request is logged
  with method, code, duration and remote address; secrets and tokens never
  appear in logs.
* **Benchmarks.** `aegisctl bench` is a closed-loop load generator that
  records every latency and computes exact percentiles
  ([docs/benchmarks](docs/benchmarks/README.md)).

## 12. Chaos engineering

Nodes started with `--chaos` expose fault injection on the HTTPS gateway.
Every endpoint requires the `chaos` permission (admin role) and is bounded so
that it cannot become a denial-of-service primitive.

| Endpoint | Effect |
|---|---|
| `POST /v1/chaos/crash` | stop the replica abruptly and restart it from disk after 0.5–60 s |
| `POST /v1/chaos/recover` | restart a crashed replica now |
| `PUT /v1/chaos/faults` | per-node network faults: block peers (partitions), latency + jitter (≤ 5 s), drop rate |
| `DELETE /v1/chaos/faults` | heal |
| `POST`/`DELETE /v1/chaos/load` | built-in write load (≤ 256 workers, ≤ 60 s) for demos |

Faults are applied inside the transport (`internal/transport/faults.go`) on
both send and receive, so a partition is symmetric even though each node
holds its own fault table.

## 13. The dashboard

`web/` is a React + TypeScript + Tailwind + Motion single-page app with two
data sources behind one interface (`web/src/model.ts`, `ClusterSource`):

* **Live** (`web/src/live/source.ts`). Polls every node's
  `/v1/cluster/status` every 500 ms through the nginx gateway in the
  dashboard container. Packets on the topology are derived from the deltas
  of each peer's transport counters (heartbeats, appends, votes,
  snapshots). Chaos buttons call the real fault-injection API. The browser
  never holds a credential: nginx terminates the dashboard's mTLS client
  certificate and injects its token, and only allow-listed paths on nodes
  1–7 are forwarded (`web/nginx.conf`). Because the gateway adds a
  credential, it also refuses requests other web pages could forge: every
  `/api` call must carry an `X-Aegis-Console` header (which forces a CORS
  preflight that the gateway rejects) and a `Host` from the
  `AEGIS_DASHBOARD_HOSTS` allowlist (which defeats DNS rebinding), and the
  nodes accept chaos calls only with a JSON content type.
* **Simulation** (`web/src/sim/raft.ts`). A faithful in-browser Raft model
  (PreVote, CheckQuorum, leases, ReadIndex-style reads, snapshots), driven by
  a fixed-step clock and rendered in slow motion. This is what GitHub Pages
  serves.

## 14. Design decisions

| Decision | Alternatives | Reasoning |
|---|---|---|
| Implement Raft from scratch as a pure state machine | use etcd/raft or hashicorp/raft | The project exists to demonstrate consensus engineering. A deterministic core makes the subtle cases (PreVote, CheckQuorum, ReadIndex, snapshots) testable by simulation. |
| Bitcask with a B-tree keydir | LSM tree | Single-seek reads, simple and robust crash recovery, natural fit for a Raft state machine (every record carries its log index). A B-tree instead of a hash map adds ordered scans and O(1) copy-on-write snapshots. The cost: keys must fit in memory. |
| No fsync on engine writes | fsync every apply | The Raft WAL is already fsynced and is the source of truth; the engine's applied index tells recovery where to resume. This halves fsyncs per write. |
| SHA-256 for API tokens | bcrypt/argon2 | Tokens carry 256 bits of randomness, so there is nothing to brute-force; a slow hash would only add latency to every request. Comparison is constant-time and unknown ids burn the same work. |
| TLS 1.3 only, ECDSA P-256 | TLS 1.2 compatibility | Every client is ours; there is no legacy to support. |
| Fail-stop on storage errors | best-effort continue | A replica that cannot trust its disk must not vote or serve. |
| Linearizable reads by default | stale by default | Correctness first; stale reads are an explicit opt-in that is 1.8× faster in the 90%-read benchmark. |
