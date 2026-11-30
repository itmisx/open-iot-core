<div align="center">

# open-iot-core

**Run an AWS IoT Core–compatible device data and management plane on your own infrastructure.**

MQTT broker, device registry, certificate PKI, Device Shadow, IoT Policy, an
AWS-compatible API and the admin console ship in one static binary. No Redis,
PostgreSQL or callback service is required.

[![license](https://img.shields.io/badge/license-Apache--2.0-blue?logo=apache&logoColor=white)](LICENSE) [![go](https://img.shields.io/badge/go-1.26-00ADD8?logo=go&logoColor=white)](go.mod) [![mqtt](https://img.shields.io/badge/MQTT-3.1.1%20%7C%205.0-6600cc?logo=mqtt&logoColor=white)](#-capability-matrix) [![cluster](https://img.shields.io/badge/cluster-dragonboat-4c6ef5)](#-architecture) [![image](https://img.shields.io/badge/image-ghcr.io-2496ED?logo=docker&logoColor=white)](https://github.com/itmisx/open-iot-core/pkgs/container/open-iot-core) [![ci](https://img.shields.io/github/actions/workflow/status/itmisx/open-iot-core/ci.yml?branch=main&logo=githubactions&logoColor=white&label=ci)](https://github.com/itmisx/open-iot-core/actions/workflows/ci.yml)

[简体中文](README.md) · **English**

<sub>Apache-2.0 · the same artifact for standalone and clustered deployments · linux/amd64, linux/arm64, darwin/arm64</sub>

</div>

![open-iot-core runtime overview showing node status, event counters and every effective quota](docs/images/02-overview.png)

<p align="center"><sub>Web console overview</sub></p>

## Why open-iot-core

| Scenario | What you get |
| --- | --- |
| **Move away from AWS IoT Core** | Keep the AWS IoT Device SDK on devices; point `boto3` and the `aws` CLI at a different endpoint |
| **Air-gapped, on-premises or data-residency deployments** | Run the broker, identity, authorization, shadows and management plane locally |
| **Avoid assembling an IoT platform from services** | MQTT, PKI, registry, policies, shadows, audit, metrics and a console in one process |
| **Use clustering without a commercial license** | Apache-2.0; metadata, shadows, persistent sessions and offline queues replicate across nodes |

### Evidence, not just a feature list

| Surface | Repository acceptance criterion |
| --- | --- |
| **Real client compatibility** | AWS IoT Device SDK, `boto3` and the `aws` CLI run against a temporary node |
| **Cluster failover** | Three real processes; kill the leader, elect another and continue writing; recover persistent sessions and offline queues on another node |
| **Protocol and concurrency correctness** | Race detector, deterministic simulation and short fuzzing; at least 95% coverage in MQTT, authorization and shadow packages |
| **Console usability** | 37 flows execute in real Chromium; browser errors and unhandled promise rejections fail the run |
| **Merge gate** | Formatting, static analysis, architecture contracts, race tests, coverage, cross-compilation and fuzzing run under `make gate` |
| **Performance data** | Throughput, latency, connection rate and per-connection memory come from one `make bench-e2e` run; script, environment record and raw data are all committed |

> [!NOTE]
> The project is currently **pre-1.0**. It connects real devices, but has no public
> production deployment yet. This is not a “production ready” claim; read the
> [known limitations](#-known-limitations) before deploying.

## Highlights

| | |
| --- | --- |
| 📦 **Single binary** | No CGO; the console is compiled into the same file via `go:embed`. No Redis, PostgreSQL or rule-engine sidecar |
| 🔌 **Reuse existing SDKs** | `boto3`, the `aws` CLI and the AWS IoT Device SDK work by pointing their endpoint at this node — no client code changes |
| 🔐 **Secure by default** | Mandatory TLS, mandatory authentication, fail-closed for new connections while the view is stale. Insecure options require three independent acknowledgement gates |
| 📖 **Specification first** | QoS 2, `sensor/#` matching `sensor`, retained delivery to wildcard subscriptions, the DUP flag — where AWS does not support these or deviates from the specification, this project follows OASIS |
| 🧩 **Three direct dependencies** | `bbolt`, `yaml/v3`, `dragonboat`. The console has only `react` and `react-dom` |
| 🪪 **Apache-2.0** | Not BSL / SSPL / ELv2; clustering is not charged separately |
| 🔍 **Explainable authorization** | A policy dry-run returns the decision, the index of the matching statement, the resolved value of every policy variable, and a remediation suggestion — verifiable without connecting a real device |

## Quick start

Start a standalone node with Docker Compose. No separate `init` command is needed:

```bash
git clone https://github.com/itmisx/open-iot-core.git
cd open-iot-core/deploy/standalone/compose
docker compose up -d

# Print the admin token required by the console
docker compose exec openiotd openiotd admin token
```

The console is at **<http://127.0.0.1:9090/>** and the MQTT mTLS endpoint is
`127.0.0.1:8883`. Data is kept in a Docker volume.

Running from source requires Go but does not require Node:

```bash
go build -o openiotd ./cmd/openiotd
./openiotd init --data-dir ./data
./openiotd cert issue --data-dir ./data --thing dev-001 --policy device-scoped
./openiotd serve --data-dir ./data
```

See [Deployment](#-deployment) for standalone, clustered, Docker and Kubernetes paths.

<details>
<summary><b>🧯 Common causes of a failed first connection</b> — check here first when you get <code>NotAuthorized</code></summary>

<br>

The `device-scoped` policy written by `init` allows exactly one prefix, scoped to the device name:

```
Connect     clientId must equal the device name
Publish     $aws/things/<device-name>/*
Subscribe   $aws/things/<device-name>/*
```

Two usages are therefore rejected — **this matches AWS behaviour and is not a fault**:

- a random `clientId` (the default in most GUI clients);
- subscribing to a flat topic such as `sensors/temp` — a flat topic cannot be scoped per device, any device could read and write the same topic, and policy variables would lose their meaning.

The real cause is recorded in the server log's "connection denied" / "authorization denied"
lines (with action, resource, decision, the matching statement index and the resolved value
of every policy variable). It can also be verified through the console's **policy debugger**,
without connecting a real device.

</details>

<details>
<summary><b>🔧 Pointing <code>boto3</code> and the <code>aws</code> CLI at this node</b></summary>

<br>

`endpoint_url` **must include the `/api/aws` prefix**. Without it the request lands on the
console index page and returns HTML; the error reads `invalid character '<'`, which does not
indicate the real cause.

The region must be in the node's allow-list; credentials are access keys issued from the
console's "Access control" page. The full procedure is in the **tutorial** inside the console
(global actions, right of the title bar); its source is under `docs/tutorial/`.

</details>

### Using AWS policies with explicit regions and accounts

Policies such as `arn:aws:iot:{region}:{account_id}:client/...`, `topic/...` and
`topicfilter/...` work without configuring `iot.region` or `iot.account`.
Private deployments ignore these two ARN fields for **both Allow and Deny**.
Partition, service, resource type, resource path, policy variables and conditions are still checked.
For example, `arn:aws:iot:ap-southeast-1:123456789012:client/device-001` matches
connections from `device-001` with the default configuration.

This deliberately differs from AWS authorization: region and account cannot isolate local
resources. A Deny for the same path in another region or account still applies, and explicit
Deny takes precedence. `iot.region` and `iot.account` remain available for ARNs returned by
local APIs and use defaults when omitted. China-region policies using `aws-cn` still require
a matching `iot.partition`. SigV4 verification through `aws_api.region` is unchanged.

Format reference: [AWS IoT Core action resources](https://docs.aws.amazon.com/iot/latest/developerguide/iot-action-resources.html).

## 📐 Architecture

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

Several constraints hold throughout: the **sole path for metadata writes is `meta.Store.Apply`**
(cold-layer records and hot-view changes commit in the same replicated log entry);
instrumentation is **concentrated in the event bus alone**, where metrics accumulate *before*
the sampling gate rather than being derived from the event stream; and single-node writes also
go through a one-replica raft group, so standalone and clustered deployments share one code
path. The derivation is in `docs/prd/02-architecture.md`.

## 📦 Capability matrix

> A vague compatibility claim damages credibility more than a missing feature. The table below
> lists **only what is implemented, covered by tests and green in the merge gate**.

| Domain | Contents |
| --- | --- |
| 🔡&nbsp;**Protocol** | MQTT 3.1.1 and 5.0, full feature set; QoS 0/1/2; retained; will messages (including Will Delay Interval); session expiry; all MQTT 5 properties; shared subscriptions `$share/` |
| 🔌&nbsp;**Endpoints** | 8883 mTLS (enabled by default); 443 ALPN `x-amzn-mqtt-ca`; 443 WSS `/mqtt` + SigV4 (the latter two are disabled by default and cannot bind the same address) |
| 🔐&nbsp;**Authn&nbsp;&#8288;/&#8288;&nbsp;authz** | X.509 client certificates; IoT Policy with all policy variables; SigV4 (control plane `iot`, data plane `iotdata`, WebSocket `iotdevicegateway`) |
| 🪪&nbsp;**PKI** | Built-in CA issuance, CSR issuance, registering your own CA, certificate state machine, disconnecting live connections on revocation |
| 👥&nbsp;**Platform** | Device Shadow (classic and named, with per-leaf metadata timestamps and 409 version conflicts) |
| 📇&nbsp;**Registry** | Thing CRUD; certificate-to-device association; search (disabled by default) |
| 🤝&nbsp;**Compatibility&nbsp;surface** | Control-plane and data-plane actions under `/api/aws`; usable by pointing the `aws` CLI and `boto3` at this node |
| 🛠️&nbsp;**Admin&nbsp;plane** | `/api/admin/v1`: listing and kicking connections, SSE event stream, policy dry-run, device timeline, shadow read/write, access-key issuance, cluster membership changes |
| 🖥️&nbsp;**Console** | Overview, devices, certificates, connections, policies, event stream, shadow, MQTT test client and capture, access control, tutorial; Chinese and English; light and dark themes |
| 📊&nbsp;**Observability** | Prometheus `/metrics` (self-implemented text format); OTLP/HTTP JSON tracing (disabled by default); `audit.log`; `events.jsonl` device timeline; device presence events on `$aws/events/presence/{connected\|disconnected}/{clientId}` (AWS-shaped payload, including `disconnectReason`) |
| 🌐&nbsp;**Clustering** | Metadata replicated by quorum through dragonboat; cross-node message mesh; cross-node shadow consistency; **persistent sessions and offline queues replicated through session partition groups**; retained messages eventually consistent over the mesh broadcast; admin fan-out; membership changes without restart; cross-node shared subscription groups |
| 🏗️&nbsp;**Build** | No CGO; cross-compiles for linux/amd64, linux/arm64, darwin/arm64; the console is embedded in the same binary via `go:embed` |

<details>
<summary><b>⚖️ Deliberate differences from AWS</b> — where porting deviations concentrate, listed individually</summary>

<br>

| Item | AWS behaviour | This project |
| --- | --- | --- |
| QoS 2 | Unsupported; no PUBACK/SUBACK when QoS 2 is requested | Full PUBREC/PUBREL/PUBCOMP |
| Does `sensor/#` match `sensor` | No (contrary to the MQTT requirement that `#` match the parent level) | Matches, per the OASIS specification |
| Retained delivery to wildcard subscriptions | Unsupported; the topic must match exactly | Delivered, per the specification |
| DUP flag | Unsupported; redelivery may change the packet ID and does not set DUP | Sets DUP and preserves the packet ID, per the specification |
| MQTT 5 server redirect `0x9C`/`0x9D` | Unsupported | Supported. This is the only graceful mechanism for cluster rebalancing and rolling upgrades |
| Disconnecting live connections on revocation | Immediate disconnection not guaranteed | Disconnected, **bounded by `max_view_staleness`** |
| Message ordering | Message and ACK ordering not guaranteed | Ordered for one publisher to one topic within a node; batch-ordered across nodes |
| Policy dry-run and explanation | None; only after-the-fact log inspection | Returns the decision, the matching statement index, the resolved value of every policy variable, and a remediation suggestion |
| `DescribeEndpoint` | Returns an ATS domain | Returns this node's configured endpoint; `endpointType` is accepted but semantically local |
| Default quotas | The vendor's commercial tiers | Defaults aligned with AWS so behaviour stays predictable |
| Certificate-to-device association | Many-to-many | **One-to-one**; `AttachThingPrincipal` overwrites the previous binding. The authorization path uses it to resolve `${iot:Connection.Thing.ThingName}`, and a policy variable can only hold one value |

</details>

<details>
<summary><b>🚫 Explicitly out of scope</b> — not planned for any release</summary>

<br>

| Excluded | Alternative |
| --- | --- |
| Edge runtimes such as Greengrass | The single binary itself can be deployed as an edge node |
| IoT Analytics / Events / SiteWise / TwinMaker / FleetWise | Separate products; analytics belongs to your own systems |
| IoT Wireless (LoRaWAN / Sidewalk) | None |
| Device Defender ML anomaly detection | Metrics sinks are covered under observability; detection belongs to your own systems |
| Secure Tunneling | `$aws/things/<device-name>/tunnels/notify` is routed as an ordinary topic — no error, and no tunnel semantics |
| Device Location | None |
| Device Advisor / Fleet Hub | Fleet Hub's capabilities are covered by this project's console |
| SiteWise asset-model topics | None |
| Cognito, full IAM, STS | Only SigV4 verification is compatible; the identity model is a local IAM-lite |
| AWS ecosystem rule actions (lambda, dynamodb, kinesis, firehose, sns, sqs, step-functions, timestream, opensearch, cloudwatch, iot-analytics, iot-events, iot-sitewise, salesforce, location) | These actions are not provided |
| Commands (`$aws/commands/...`) | Not implemented |
| CloudTrail, Resource Groups, tag-based billing APIs | Local structured audit log |
| Device protocol gateways other than MQTT (CoAP, LwM2M, MQTT-SN, STOMP) | Not provided. AWS IoT Core itself supports only MQTT and HTTPS |
| MQTT over QUIC | A non-standard extension. Available for inter-node transport, not exposed to devices |
| Bridging to other MQTT brokers | Not offered as a core feature |
| Per-node connection density comparable to EMQX | Targeting 100k–500k connections per node; larger scale relies on horizontal scaling and offloading TLS termination |

</details>

## 📊 Benchmarks

Produced by a single command on one **Apple M3 Pro (11 cores / 36 GiB / macOS 26.3 /
go1.24.4)**; the script, the per-run raw data and the environment record are all in the
repository (re-measured 2026-11-28). The message-plane rows, non-persistent connects
and memory per connection come from one command:

```bash
RESULTS=docs/baseline/throughput make bench-e2e
```

**The persistent-connect and shadow rows go through consensus and need enough
concurrency to be measured at all**, so they come from two attribution scripts driven
along a concurrency ladder (`tests/bench/connect-stage-ab.sh`,
`tests/bench/shadow-attribution.sh`; three runs each, median, a fresh cluster per
invocation). The top rungs of the zero-loss ceilings also need rungs beyond the default
ladder — every rung names its command and raw data on the results page.

| Scenario | Single node (whole machine) | Three-node cluster (one machine, **total**) |
| --- | --- | --- |
| **One-to-one QoS 0, zero-loss ceiling** | **225,005 msg/s**, p50 1.30 ms, p99 6.84 ms | same node **150,004** (lower bound), p50 0.14 ms, p99 1.30 ms<br>cross-node **130,002** (lower bound), p50 0.80 ms, p99 2.46 ms |
| **One-to-one QoS 1** (16 in flight, **clean session**) | 100k offered → **99,997 msg/s**, zero loss, p50 0.38 ms, p99 15.68 ms | cross-node, 40k offered → **40,000**, zero loss, p50 0.51 ms |
| **One-to-one QoS 1, persistent subscriber** (16 in flight) | **2,870 msg/s** (median of ten rungs over two runs; 6k–20k offered all measured the same figure), zero loss, p50 552 ms | same-node **1,206 msg/s** (400 persistent subscribers), zero loss, p50 4.5 s |
| **Fan-out** (1 → 1000 subscribers × 100 msg/s) | **100,007 msg/s**, p50 1.92 ms, p99 6.84 ms | cross-node **100,000**, p50 2.46 ms, p99 7.18 ms |
| **Connects, non-persistent session** (concurrency 256) | **24,911 conn/s**, 12,000 held, p50 7.0 ms | **23,185 conn/s**, 6,000 held, p50 10.4 ms |
| **Connects, persistent session** | same as above (standalone skips consensus) | **10,461 conn/s** (concurrency 2048, 6,000 held, 4 shards), p50 153–159 ms, p99 255–309 ms |
| **Memory per connection** | **2,315 bytes** (heap growth ÷ connections, at 12,000 held) | — |
| **Shadow updates** (through the replicated log) | **13,392 updates/s** (concurrency 800), p50 55.8 ms, p99 100.2 ms | **16,652 updates/s** (concurrency 3200, 4 shards), p50 179.9 ms, p99 265.7 ms |

Every ladder rung, the raw JSONL and the measurement protocol are in
[`docs/baseline/throughput.md`](docs/baseline/throughput.md).

## 🚨 Known limitations

- Currently pre-1.0, with no public production deployment references.
- Some behaviours differ from AWS IoT Core; see [compatibility notes](docs/limitations.en.md#compatibility-and-diagnostics).
- Cluster failures can limit message delivery. Review [deployment limitations and validation coverage](docs/limitations.en.md) before production deployment.

## 💻 CLI

```
openiotd init          Initialize the data directory, generate the CA and server certificate (--if-needed is repeatable)
openiotd serve         Start the node
openiotd cert issue    Issue and register a device certificate (via the admin API while the node runs; effective at once)
openiotd cert revoke   Revoke a device certificate (requires a running node; --offline is for pre-first-boot only)
openiotd config print  Print the effective configuration after all four layers
openiotd config env    List the available environment variables
openiotd admin token   Print the admin token (--rotate generates and installs a new one)
openiotd version       Print the version
```

Configuration precedence: **defaults < configuration file < environment variables < flags**.
Unknown fields in the configuration file cause startup to fail rather than being ignored.
A sample configuration is in [`examples/openiotd.yaml`](examples/openiotd.yaml).

> [!NOTE]
> `init` and `serve` are two steps, and **`serve` will not initialize the directory**:
> a `serve` that silently creates an empty cluster because `data_dir` was mistyped presents
> as "every device fails authentication", with no way to observe the real cause. In all four
> deployment manifests, init is a preparatory step of the orchestrator and carries
> `--if-needed`, so with an orchestrator it is still a single command.

## 🐳 Deployment

`deploy/` is split into standalone and cluster layers; each manifest states what it provides and what it does **not**:

| Manifest | Description |
| --- | --- |
| [`standalone/compose/`](deploy/standalone/compose/) | Single node, one `docker compose up -d` |
| [`standalone/docker/`](deploy/standalone/docker/) | Single node, plain docker commands, easy to embed in existing scripts |
| [`cluster/compose/`](deploy/cluster/compose/) | Three nodes on one machine, for verifying cluster behaviour — **not** high availability |
| [`cluster/k8s/`](deploy/cluster/k8s/) | Three nodes across machines, **verified only on a single-node cluster** (the cross-failure-domain part is unverified) |

The image is `ghcr.io/itmisx/open-iot-core`, built and pushed by a tag-triggered pipeline for
linux/amd64 and linux/arm64, running as non-root. Build locally with `make image`.

> [!CAUTION]
> Read "One decision to make first" in [`deploy/README.md`](deploy/README.md) before deploying:
> **`pki.server_hosts`** requires re-initialization if
> changed afterwards, and re-initialization replaces the entire trust chain — every certificate
> already issued becomes invalid. Clustering adds two hard constraints (the replication chain is
> independent of the device CA; all three nodes share one device CA), documented in
> [`deploy/cluster/README.md`](deploy/cluster/README.md).

## 🔒 Security

TLS and authentication are enabled by default. Admin APIs use Bearer token authentication.

The data directory contains CA private keys and access credentials, without application-level
encryption. Restrict access to the directory and its backups, and configure disk or storage-volume
encryption as appropriate for your deployment.

See the [deployment guide](deploy/README.md#安全配置) for security configuration and
[SECURITY.md](SECURITY.md) for vulnerability reporting. Please do not disclose vulnerability
details in public issues.

## 📚 Documentation

| Location | Description |
| --- | --- |
| [`docs/prd/`](docs/prd/) | **Requirements baseline**: 18 requirement documents plus a README index, every requirement with a stable ID. Where code conflicts with it, the code is the defect |
| [`docs/TODO.md`](docs/TODO.md) | Progress ledger; records what has been implemented, does not define what should be |
| [`docs/tutorial/`](docs/tutorial/) | Source of the in-console tutorial (parallel Chinese and English trees) |
| [`deploy/README.md`](deploy/README.md) | Required reading before deployment |
| [`docs/baseline/`](docs/baseline/) | Published baselines: memory (compared by the gate) and end-to-end throughput (outside the gate) |
| [`CLAUDE.md`](CLAUDE.md) | Working notes for this repository |

## 🧪 Development

```bash
make gate      # Merge gate; must be entirely green
make test      # Fast regression
make console   # Required after changing web/console/src/ or docs/tutorial/
make sim       # Simulation sweep (run after changing the broker; not in CI)
make fuzz-long # Long fuzz (run after changing mqtt/authz/shadow; not in CI)
make bench-e2e # End-to-end benchmarks (real processes; single node and cluster)
make help      # All targets
```

`make gate` = `fmt-check` `vet` `contract` `test-race` `cover-check` `cross` `fuzz-short`.
Coverage thresholds: `internal/mqtt`, `internal/authz` and `internal/shadow` at no less than
**95%**, overall no less than **85%**.

The gate **depends only on the Go toolchain**. Suites that need Python, a JDK, a browser or
network access sit outside it and are run individually:

| Suite | What it verifies | Make target |
| --- | --- | --- |
| [`tests/device-sdk`](tests/device-sdk/) | Whether the real AWS IoT Device SDK can connect and exchange messages | — |
| [`tests/aws-sdk`](tests/aws-sdk/) | Real `boto3` and `aws` CLI against the control and data planes | — |
| [`tests/cluster`](tests/cluster/) | A cluster of three real processes: a hard kill of the leader, membership changes, and **persistent sessions and offline queues across all three nodes** | `make cluster-test` |
| [`tests/console-e2e`](tests/console-e2e/) | One full pass of the console in real Chromium, with no browser errors permitted | `make console-e2e` |
| `tests/examples` | The three SDK examples referenced by the tutorial, run against a temporary node | `make examples-test` |
| [`tests/bench`](tests/bench/) | End-to-end benchmarks: one scenario set per deployment shape, with results and environment written out | `make bench-e2e` |

Before contributing, read the corresponding chapter under `docs/prd/`: an implementation may not
bypass the interface contracts and behavioural boundaries defined there. **Any behavioural
change must update the PRD** (recording decisions settled during implementation in its
"实现期补充" / implementation-addendum subsection) **and `docs/TODO.md`**.

## 📄 License and attribution

This project is licensed under the **Apache License 2.0**; see [LICENSE](LICENSE) for the full
text. It does not use BSL, SSPL, ELv2 or any other source-available license, and clustering is
not charged separately.

Contributions use the **DCO** (Developer Certificate of Origin) rather than a CLA. Include a
`Signed-off-by` line when committing:

```bash
git commit -s -m "..."
```

### Third-party

There are only three direct runtime dependencies, all pure Go and free of CGO:

| Dependency | Purpose | License |
| --- | --- | --- |
| [`go.etcd.io/bbolt`](https://github.com/etcd-io/bbolt) | Local storage engine (metadata cold layer, sessions, retained messages, shadows) | MIT |
| [`go.yaml.in/yaml/v3`](https://github.com/yaml/go-yaml) | Configuration file parsing | Apache-2.0 and MIT |
| [`github.com/lni/dragonboat/v4`](https://github.com/lni/dragonboat) | Multi-node consensus | Apache-2.0 |

`dragonboat` brings in a number of indirect dependencies (its Pebble log store and related
libraries); their licenses can be inspected through `go.mod` / `go.sum`. The console's only
runtime dependencies are `react` and `react-dom`.

The shape of the compatibility API refers to the **botocore** service model
(<https://github.com/boto/botocore>, Apache License 2.0, Copyright Amazon.com, Inc. or its
affiliates). This project does not reproduce AWS documentation; all descriptions of fields and
behaviour are written independently.

### Trademarks

This project is not affiliated with, endorsed by, or sponsored by Amazon Web Services.
"AWS", "Amazon Web Services" and "AWS IoT Core" are trademarks of Amazon.com, Inc. or its
affiliates; they appear here solely to describe compatibility, and are not used as the project
name, a domain name, or a logo element. Describe this project externally as an
**"AWS IoT Core–compatible API"**.
