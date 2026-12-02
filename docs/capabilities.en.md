# Capabilities and compatibility

What `open-iot-core` supports, how it deliberately differs from AWS IoT Core, and what it
will never provide. The README covers positioning and getting started; compatibility
detail lives here.

> A vague compatibility claim damages credibility more than a missing feature. The table
> below lists **only what is implemented, covered by tests and green in the merge gate**.

## Capability matrix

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
| 🌐&nbsp;**Clustering** | Metadata replicated by quorum through dragonboat; cross-node message mesh; cross-node shadow consistency; **persistent sessions and offline queues replicated through session partition groups**; retained messages eventually consistent over the mesh broadcast and repaired by digest reconciliation; admin fan-out; metadata membership changes without restart (a new member does not carry the data plane, see [deployment limitations](limitations.en.md)); cross-node shared subscription groups |
| 🏗️&nbsp;**Build** | No CGO; cross-compiles for linux/amd64, linux/arm64, darwin/arm64; the console is embedded in the same binary via `go:embed` |

## Deliberate differences from AWS

Where porting deviations concentrate, listed individually.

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

### Policy ARNs with explicit regions and accounts

Policies such as `arn:aws:iot:{region}:{account_id}:client/...`, `topic/...` and
`topicfilter/...` work without configuring `iot.region` or `iot.account`.
Private deployments ignore these two ARN fields for **both Allow and Deny**.
Partition, service, resource type, resource path, policy variables and conditions are still
checked. For example, `arn:aws:iot:ap-southeast-1:123456789012:client/device-001` matches
connections from `device-001` with the default configuration.

This deliberately differs from AWS authorization: region and account cannot isolate local
resources. A Deny for the same path in another region or account still applies, and explicit
Deny takes precedence. `iot.region` and `iot.account` remain available for ARNs returned by
local APIs and use defaults when omitted. China-region policies using `aws-cn` still require
a matching `iot.partition`. SigV4 verification through `aws_api.region` is unchanged.

Format reference: [AWS IoT Core action resources](https://docs.aws.amazon.com/iot/latest/developerguide/iot-action-resources.html).

## Explicitly out of scope

Not planned for any release.

| Excluded | Alternative |
| --- | --- |
| Edge runtimes such as Greengrass | The single binary itself can be deployed as an edge node |
| IoT Analytics / Events / SiteWise / TwinMaker / FleetWise | Separate products; analytics belongs to your own systems |
| IoT Wireless (LoRaWAN / Sidewalk) | None |
| Device Defender ML anomaly detection | Metrics sinks are listed in the observability row above; detection belongs to your own systems |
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

## Related documents

- Requirements baseline (the authoritative compatibility matrix): [`docs/prd/04-compatibility.md`](prd/04-compatibility.md)
- Delivery boundaries under cluster failure and validation coverage: [deployment limitations](limitations.en.md)
- When a connection or an API call fails: [connection troubleshooting](troubleshooting.en.md)
