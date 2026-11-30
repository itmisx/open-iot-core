<div align="center">

# open-iot-core

**Run an AWS IoT Core–compatible device and management platform on your own machines.**

An MQTT broker, device registry, certificate PKI, Device Shadow, IoT Policy authorization,
an AWS-compatible API and a web console, all in one static binary. No Redis, PostgreSQL or
callback service required.

[![license](https://img.shields.io/badge/license-Apache--2.0-blue?logo=apache&logoColor=white)](LICENSE) [![go](https://img.shields.io/badge/go-1.26-00ADD8?logo=go&logoColor=white)](go.mod) [![mqtt](https://img.shields.io/badge/MQTT-3.1.1%20%7C%205.0-6600cc?logo=mqtt&logoColor=white)](docs/capabilities.en.md) [![cluster](https://img.shields.io/badge/cluster-dragonboat-4c6ef5)](docs/capabilities.en.md) [![image](https://img.shields.io/badge/image-ghcr.io-2496ED?logo=docker&logoColor=white)](https://github.com/itmisx/open-iot-core/pkgs/container/open-iot-core) [![ci](https://img.shields.io/github/actions/workflow/status/itmisx/open-iot-core/ci.yml?branch=main&logo=githubactions&logoColor=white&label=ci)](https://github.com/itmisx/open-iot-core/actions/workflows/ci.yml)

[简体中文](README.md) · **English**

</div>

![open-iot-core console overview showing node status, event counters and every effective quota](docs/images/02-overview.png)

## Quick start

Start a standalone node with Docker Compose. No separate `init` is needed:

```bash
git clone https://github.com/itmisx/open-iot-core.git
cd open-iot-core/deploy/docker
docker compose up -d

# Print the admin token the console asks for
docker compose exec openiotd openiotd admin token
```

The console is at **<http://127.0.0.1:9090/>**, the MQTT mTLS endpoint at
`127.0.0.1:8883`, and data lives in a Docker volume.

Running from source needs Go, but not Node:

```bash
go build -o openiotd ./cmd/openiotd
./openiotd init --data-dir ./data
./openiotd cert issue --data-dir ./data --thing dev-001 --policy device-scoped
./openiotd serve --data-dir ./data
```

Devices keep using the AWS IoT Device SDK; for `boto3` and the `aws` CLI, point
`endpoint_url` at `https://<node>/api/aws`. If the first connection returns
`NotAuthorized`, or the SDK reports `invalid character '<'`, see
[connection troubleshooting](docs/troubleshooting.en.md) — neither is a fault.

## What it does

- **One file to deploy** — no CGO, the console compiled in via `go:embed`; the same artifact
  for standalone and clustered deployments, on linux/amd64, linux/arm64 and darwin/arm64.
- **Reuse existing SDKs** — the AWS IoT Device SDK, `boto3` and the `aws` CLI only need a
  different endpoint; no client code changes.
- **Full identity and authorization** — mutual X.509 authentication, SigV4, IoT Policy with
  all policy variables; policies can be dry-run, returning the decision, the matching
  statement and the resolved value of every variable.
- **Device registry and Device Shadow** — Thing and certificate management, classic and named
  shadows, per-leaf timestamps and version conflicts.
- **Clustering, open source** — Apache-2.0, not BSL/SSPL. Metadata, shadows, persistent
  sessions and offline queues replicate across nodes; membership changes need no restart.
- **Console and observability included** — a bilingual console, Prometheus metrics, OTLP
  tracing, an audit log, device timelines and presence events.
- **Specification first** — QoS 2, retained delivery to wildcard subscriptions, the DUP flag:
  where AWS does not support these or deviates from the specification, this project follows
  OASIS. Every difference is listed in
  [capabilities and compatibility](docs/capabilities.en.md).

## Documentation

| What you want to do | Where to look |
| --- | --- |
| Deploy one node or a three-node cluster | [`deploy/`](deploy/README.md): [`docker/`](deploy/docker/) in one command, [`k8s/`](deploy/k8s/) for three nodes |
| Configure the CA, server certificates and device certificates | [certificate configuration](deploy/README.md#证书配置) |
| Connect devices and AWS SDKs | the tutorial inside the console (right of the title bar); its source is in [`docs/tutorial/`](docs/tutorial/) |
| See what is supported and how it differs from AWS | [capabilities and compatibility](docs/capabilities.en.md) |
| Debug a failed connection or API call | [connection troubleshooting](docs/troubleshooting.en.md) |
| Know the boundaries before production | [deployment limitations and validation coverage](docs/limitations.en.md) |
| Develop, run the tests and the gate | [development guide](docs/development.en.md) |
| Understand why it is built this way | [`docs/prd/`](docs/prd/) for the requirements baseline, [`CLAUDE.md`](CLAUDE.md) for repository conventions |

## CLI

```
openiotd init          Initialize the data directory, generate the CA and server certificate (--if-needed is repeatable)
openiotd serve         Start the node
openiotd cert issue    Issue and register a device certificate (through the admin API while the node runs; effective at once)
openiotd cert revoke   Revoke a device certificate (requires a running node; --offline is for pre-first-boot only)
openiotd awskey create Issue an access key for the compatibility surface (requires a running node)
openiotd config print  Print the effective configuration after all four layers
openiotd config env    List the available environment variables
openiotd admin token   Print the admin token (--rotate generates and installs a new one)
openiotd version       Print the version
```

Configuration precedence: **defaults < configuration file < environment variables < flags**.
Unknown fields in the configuration file fail startup rather than being ignored; a sample is
in [`examples/openiotd.yaml`](examples/openiotd.yaml).

> [!NOTE]
> `init` initializes the data directory and `serve` starts an existing node;
> **`serve` never initializes**. A `serve` that silently creates an empty cluster because
> `data_dir` was mistyped presents as "every device fails authentication", with no way to
> observe the real cause. The standalone Compose manifest folds the step in via the image's
> `OPENIOTD_AUTO_INIT`.

## Performance

One node sustains a zero-loss ceiling of **225,000 msg/s** one-to-one at QoS 0, using
**2,315 bytes** of memory per connection (Apple M3 Pro, 2026-11-28). The three-node cluster,
QoS 1, fan-out, connect and shadow figures, the measurement machine, every ladder rung and
the raw data are in the [throughput baseline](docs/baseline/throughput.md), reproducible with
one command:

```bash
RESULTS=docs/baseline/throughput make bench-e2e
```

## Project status and security

This is **pre-1.0**: it connects real devices, issues and revokes certificates and replicates
across nodes, but it has no public production deployment yet, so there is no "production
ready" claim. Read [deployment limitations and validation coverage](docs/limitations.en.md)
before deploying: delivery boundaries during cluster failures, the eventual-consistency window
for retained messages, the bound on revocation propagation and how far the Kubernetes
manifests have been validated are all recorded there.

TLS and authentication are on by default; admin APIs use Bearer tokens. The data directory
holds CA private keys and access credentials with no application-level encryption — restrict
access to the directory and its backups, and configure disk or volume encryption as your
deployment requires; see [security configuration](deploy/README.md#安全配置). Please do not
disclose vulnerability details in public issues.

## License and attribution

**Apache License 2.0** ([LICENSE](LICENSE)). Not BSL, SSPL, ELv2 or any other
source-available license, and clustering is not charged separately. Contributions use the
**DCO** rather than a CLA: include a `Signed-off-by` line (`git commit -s`).

There are three direct runtime dependencies, all pure Go:
[`bbolt`](https://github.com/etcd-io/bbolt) (MIT, local storage engine),
[`yaml/v3`](https://github.com/yaml/go-yaml) (Apache-2.0 and MIT, configuration parsing) and
[`dragonboat/v4`](https://github.com/lni/dragonboat) (Apache-2.0, multi-node consensus).
`dragonboat` brings in several indirect dependencies whose licenses can be inspected through
`go.mod` / `go.sum`; the console's only runtime dependencies are `react` and `react-dom`.
The shape of the compatibility API refers to the **botocore** service model
(<https://github.com/boto/botocore>, Apache License 2.0, Copyright Amazon.com, Inc. or its
affiliates); this project does not reproduce AWS documentation, and all descriptions of fields
and behaviour are written independently.

This project is not affiliated with, endorsed by, or sponsored by Amazon Web Services.
"AWS", "Amazon Web Services" and "AWS IoT Core" are trademarks of Amazon.com, Inc. or its
affiliates; they appear here solely to describe compatibility, and are not used as the project
name, a domain name, or a logo element. Describe this project externally as an
**"AWS IoT Core–compatible API"**.
