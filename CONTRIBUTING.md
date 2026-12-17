# Contributing to AegisKV

Thank you for considering a contribution. Bug reports, fixes, tests,
documentation and new chaos scenarios are all welcome. This guide explains
how to get a working setup and what a change needs before it can be merged.

Security problems are the exception: please report them privately, as
described in [`SECURITY.md`](SECURITY.md), not in a public issue.

## Setup

| Tool | Version | Needed for |
|---|---|---|
| Go | 1.26 or newer (`go.mod` selects toolchain 1.27.5 automatically) | everything in Go |
| Node.js | 22 | the dashboard in `web/` |
| Docker Engine + Compose v2 | Engine 26 or newer | the full cluster, benchmarks |
| `protoc` 5.x, `protoc-gen-go` v1.36, `protoc-gen-go-grpc` v1.5 | only if you change `proto/` | `make proto` |

```bash
make tools
```

That installs the pinned versions of staticcheck, gosec and govulncheck
that CI uses.

## The development loop

```bash
make build test
```

```bash
make check
```

`make check` runs everything CI runs: gofmt, `go vet`, staticcheck, the
race-enabled test suite, gosec, govulncheck, and the dashboard's lint,
type-check, tests and build. A pull request should pass it locally first.

Useful variations:

| Command | What it is for |
|---|---|
| `go test -race -short ./...` | a faster loop: the Raft simulator runs 20 chaos seeds instead of 120 |
| `AEGIS_SIM_SEEDS=1000 go test -run TestSimChaos ./internal/raft` | a long randomized soak of the Raft core |
| `go test -race -run TestLinearizableUnderChaos -v ./internal/node` | the Porcupine linearizability check against a real 5-node mTLS cluster |
| `make web-dev` | the dashboard in simulation mode on <http://localhost:5173>, with hot reload |
| `make up`, then `make status`, `make bench`, `make down` | the full Docker stack |
| `make certs` | local credentials in `./certs` (ignored by git) for running nodes by hand |

## What a change needs

**Tests that prove it.** Fix a bug with a test that fails without the fix.
For storage, Raft and transport code, think about the failure path: a crash
halfway through, a torn write, a message that arrives twice or out of order,
a partition. The existing tests in `internal/wal`, `internal/bitcask`,
`internal/raft/sim_test.go` and `internal/node` show the patterns.

**Determinism where it matters.** `internal/raft` is a pure state machine:
no goroutines, clocks, I/O or randomness except through its inputs. Keep it
that way so the simulator can replay any schedule from a seed.

**The Ready contract.** In `internal/node`, Raft output is handled in a
fixed order: persist, send, apply, advance. Nothing blocking may run on
the Raft loop. Slow work, such as snapshot capture or snapshot install,
runs in the background and reports back through the loop.

**The error contract.** Clients rely on gRPC codes to decide whether a
write is safe to retry. `Unavailable` must mean "did not execute", and
`Aborted` or `DeadlineExceeded` must mean "outcome unknown". If you add a
failure mode, classify it in `internal/server/errors.go` and cover it in
the tests.

**Security hygiene.**

- Never commit keys, certificates, tokens or real data. `.gitignore` covers
  the usual paths; check `git status` anyway.
- Use `crypto/rand` for anything secret.
- Compare secrets with `crypto/subtle`.
- Validate input at the API boundary.
- Do not add a `#nosec` annotation without a justification after `--`
  that explains why the finding cannot apply.

**Honest numbers.** Any performance figure in the documentation must come
from a real `aegisctl bench` run. Commit its JSON report under
`docs/benchmarks/<date>/` and describe the machine it ran on.

**Generated code.** After editing `proto/`, run `make proto` and commit
the regenerated files in `gen/`.

## Commits and pull requests

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/):

```text
fix(node): install snapshots off the Raft loop

Explain what was wrong, why, and how the change fixes it.
Mention the test that proves it.
```

Common types are `feat`, `fix`, `perf`, `test`, `docs`, `build`, `ci` and
`refactor`. The scope is the package or area, for example `raft`, `bitcask`,
`server`, `dashboard` or `deploy`.

Keep each pull request focused on one change. Describe what changed and why,
how you tested it, and anything a reviewer should look at closely. CI must
be green before review.

## Reporting bugs

Open an issue with:

- the version (`aegisctl --version`) or commit,
- how you ran the cluster,
- what you did,
- what you expected and what happened,
- relevant log lines. Nodes log JSON; remove any tokens before posting.

## License

AegisKV is licensed under the [Apache License 2.0](LICENSE). By submitting
a contribution, you agree that it is provided under the same license, as
described in section 5 of the license.
