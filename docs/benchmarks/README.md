# Benchmarks

Every number in this directory, and in the main README, was measured with the
built-in load generator (`aegisctl bench`) against the Docker deployment in
this repository. The raw JSON reports are kept next to this file so that each
figure can be checked.

## Environment (run of 2026-12-17)

| | |
|---|---|
| Machine | one VM: 4 vCPU Intel Xeon @ 2.10 GHz, 15 GiB RAM, virtio disk |
| Topology | 5 AegisKV nodes, Prometheus, Grafana, the dashboard **and the load generator** on that same VM (Docker 29.9.3) |
| Security | mutual TLS 1.3 on every connection (client to node and node to node), bearer token + RBAC on every request, AES-256-GCM encryption at rest |
| Durability | every replica fsyncs its Raft WAL before acknowledging an append, and a client write is acknowledged only after a majority has done so and the leader has applied it |
| Workload | 256-byte random values, 100,000-key space chosen uniformly, closed loop (each worker issues its next request when the previous one returns) |
| Window | 3 s warm-up, then 30 s measured (20 s for the single-client runs); only operations that complete inside the window are counted |
| Data set | fresh volumes, then each run starts with every key written once (`--preload`) unless it is write-only |

Because all five replicas and the client share four vCPUs and one disk, these
numbers describe this deployment on this machine, not the ceiling of the
design. They are not a comparison with any other system.

## Results

Latencies are client-observed, in milliseconds, computed exactly from every
recorded sample (nearest rank). Linearizable reads use Raft ReadIndex; stale
reads are served by whichever replica receives them.

| Workload | Op | ops/s | p50 | p95 | p99 | p99.9 | Errors |
|---|---|---:|---:|---:|---:|---:|---:|
| 100% writes, 64 clients | write | 6,143 | 8.89 | 19.52 | 38.50 | 81.65 | 0 |
| 50% reads / 50% writes, 64 clients | write | 3,259 | 8.23 | 18.43 | 38.62 | 108.78 | 0 |
| | read | 3,253 | 8.28 | 19.05 | 38.20 | 121.16 | 0 |
| 90% linearizable reads, 64 clients | write | 976 | 6.07 | 11.92 | 16.12 | 24.90 | 0 |
| | read | 8,782 | 5.96 | 11.98 | 16.81 | 25.12 | 0 |
| 90% stale reads, 64 clients | write | 1,770 | 8.95 | 20.43 | 34.76 | 59.97 | 0 |
| | read | 15,949 | 2.14 | 7.68 | 12.48 | 22.76 | 0 |
| 100% writes, 1 client | write | 606 | 1.57 | 2.27 | 3.73 | 6.82 | 0 |
| 100% linearizable reads, 1 client | read | 1,241 | 0.78 | 1.05 | 1.48 | 3.62 | 0 |

Totals: 6,143 ops/s (writes), 6,512 ops/s (50/50), 9,758 ops/s (90% linearizable
reads) and 17,719 ops/s (90% stale reads).

### Availability during a leader crash

64 clients wrote for 20 s; about 8 s in, the leader process was crashed
(`aegisctl chaos crash`, restarted from disk 5 s later).

| | |
|---|---|
| Leader crashed → new leader elected | 05:17:52.304 → 05:17:53.067 (**763 ms**, from node logs) |
| Successful writes | 110,198 (5,510 ops/s over the 20 s window) |
| Errors | **1** — `Aborted`: a write that was in flight on the crashed leader, reported as *outcome unknown* (never silently retried) |
| Latency | p50 8.61 ms, p99 38.41 ms, p99.9 786.18 ms, max 1,293 ms (requests that waited out the election) |

Requests that reached the dead node before the election were refused with
`Unavailable` ("replica is down") and retried by the client on another
endpoint, which is safe because the refusal proves they never executed.

## Files

| File | Run |
|---|---|
| [`writes.json`](2026-12-17/writes.json) | `bench --read-ratio 0` |
| [`mixed.json`](2026-12-17/mixed.json) | `bench --read-ratio 0.5` |
| [`reads90.json`](2026-12-17/reads90.json) | `bench --read-ratio 0.9` |
| [`reads90-stale.json`](2026-12-17/reads90-stale.json) | `bench --read-ratio 0.9 --stale` |
| [`c1-writes.json`](2026-12-17/c1-writes.json) | `bench -c 1 --duration 20s --read-ratio 0` |
| [`c1-reads.json`](2026-12-17/c1-reads.json) | `bench -c 1 --duration 20s --read-ratio 1` |
| [`failover.json`](2026-12-17/failover.json) | `bench --duration 20s --warmup 2s --read-ratio 0` while `chaos crash` ran |

## Reproduce

```bash
docker compose up --build -d
```

```bash
docker compose run --rm cli bench --read-ratio 0.9 --duration 30s
```

Add `-o json` for the full report, including per-operation statistics and
errors broken down by gRPC status code. `make bench ARGS="..."` does the same.
