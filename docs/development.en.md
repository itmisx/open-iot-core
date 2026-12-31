# Development guide

## Architecture overview

```mermaid
flowchart LR
  subgraph Clients
    DEV["Devices<br/>mTLS 8883 · ALPN 443 · WSS"]
    SDK["boto3 / aws CLI<br/>SigV4"]
    OPS["Console / Admin API"]
  end

  subgraph One openiotd process
    direction TB
    BRK["broker<br/>connections and sessions"] --> RTR["router<br/>subscription tree and delivery"]
    AUTHZ["authz<br/>IoT Policy evaluation"]
    SHDW["shadow<br/>Device Shadow"]
    PKI["pki<br/>CA · issuance · revocation"]
    META["meta.Store.Apply<br/>sole metadata write path"]
    BUS["events<br/>single event source"]
  end

  RAFT["raft replication group<br/>dragonboat"]
  PEER["Other nodes<br/>mesh · same TLS connection"]

  DEV --> BRK
  SDK --> AUTHZ
  OPS --> AUTHZ
  BRK --> AUTHZ
  AUTHZ --> SHDW & PKI
  SHDW & PKI --> META
  META --> RAFT
  RTR <--> PEER
  RAFT <--> PEER
  BRK --> BUS
  BUS --> OUT["metrics · event stream · audit.log · device timeline"]
```

Several constraints hold throughout: the **sole path for metadata writes is
`meta.Store.Apply`** (cold-layer records and hot-view changes commit in the same replicated
log entry); instrumentation is **concentrated in the event bus alone**, where metrics
accumulate *before* the sampling gate rather than being derived from the event stream; and
single-node writes also go through a one-replica raft group, so standalone and clustered
deployments share one code path. The derivation is in
[`docs/prd/02-architecture.md`](prd/02-architecture.md).

The package layout and each package's responsibility are in section 3 of
[`CLAUDE.md`](../CLAUDE.md), which also lists the implementation constraints that cannot be
read off the code — gate-enforced conventions, the usual traps and their acceptance criteria.

## Commands

```bash
make gate      # Merge gate; must be entirely green
make test-quick # Everyday subset; skips the multi-node cluster tests
make test      # All tests, without race detection or coverage
make console   # Required after changing web/console/src/ or docs/tutorial/
make sim       # Simulation sweep (run after changing the broker; not in CI)
make fuzz-long # Long fuzz (run after changing mqtt/authz/shadow; not in CI)
make bench-e2e # End-to-end benchmarks (real processes; single node and cluster)
make help      # All targets
```

`make gate` = `fmt-check` `vet` `contract` `test-race` `cover-check` `cross` `fuzz-short`.
Coverage thresholds: `internal/mqtt`, `internal/authz` and `internal/shadow` at no less than
**95%**, overall no less than **85%**.

Tests in `internal/server` and `internal/cluster` run once, collecting race detection and coverage together, and the
result is shared by `test-race` and `cover-check`. To run just these two, put them in one
command: `make test-race cover-check`. The tests run in parallel across several processes. The degree of parallelism
follows the CPU core count; use `TEST_JOBS=1 make gate` to run them serially. On macOS, test
data is placed on a temporary RAM disk that is unmounted afterwards; set `TEST_RAMDISK=0` to use
the regular disk. Do not let the machine sleep or close its lid during a run; tests that span the
sleep fail with timeouts.

CI runs the same checks split across several machines; the final `gate` job verifies that no test
was left out and applies the coverage threshold.

## Suites outside the gate

The gate **depends only on the Go toolchain**. Suites that need Python, a JDK, a browser or
network access sit outside it and are run individually:

| Suite | What it verifies | Make target |
| --- | --- | --- |
| [`tests/device-sdk`](../tests/device-sdk/) | Whether the real AWS IoT Device SDK can connect and exchange messages | — |
| [`tests/aws-sdk`](../tests/aws-sdk/) | Real `boto3` and `aws` CLI against the control and data planes | — |
| [`tests/cluster`](../tests/cluster/) | A cluster of three real processes: a hard kill of the leader, membership changes, and **persistent sessions and offline queues across all three nodes** | `make cluster-test` |
| [`tests/console-e2e`](../tests/console-e2e/) | One full pass of the console in real Chromium, with no browser errors permitted | `make console-e2e` |
| `tests/examples` | The three SDK examples referenced by the tutorial, run against a temporary node | `make examples-test` |
| [`tests/bench`](../tests/bench/) | End-to-end benchmarks: one scenario set per deployment shape, with results and environment written out | `make bench-e2e` |

Performance figures are recorded in exactly one place, the
[throughput baseline](baseline/throughput.md); the memory baseline is
[`docs/baseline/memory.json`](baseline/memory.json), where measuring 10% above the recorded
value fails the gate.

## Contributing

- Read the corresponding chapter under `docs/prd/` first: an implementation may not bypass
  the interface contracts and behavioural boundaries defined there.
- **Any behavioural change must update the PRD** (recording decisions settled during
  implementation in its "实现期补充" / implementation-addendum subsection) **and
  `docs/TODO.md`**, where `[x]` requires all three of implemented, covered by tests, and
  green in the gate.
- Requirement IDs are never reused; a retired requirement keeps its line and is marked as
  such.
- Contributions use the DCO: include a `Signed-off-by` line with `git commit -s -m "..."`.
