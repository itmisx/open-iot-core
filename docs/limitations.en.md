# Deployment limitations and validation coverage

The project is currently pre-1.0, with no public production deployment references. This document covers data consistency, failure behaviour and completed validation.

## Data and consistency

- **Session persistence and publish acknowledgements**: subscriptions are persisted before SUBACK, outbound QoS 1/2 before transmission, and online-backlog and offline-queue claims are transactional. Acknowledgements cover only the connection's own session state. Subscriber queue limits, migration or storage failures are not returned as publish failures. Cross-node forwarding is asynchronous and batched per peer. See [MQTT reliability notes](mqtt-reliability.md) for upgrade requirements.
- **Offline subscriptions on failed nodes**: sessions and existing offline queues are replicated, but enqueueing new messages depends on the subscription route at the device's last connection node. While that node is down, new messages for those offline devices are not queued. Queueing resumes when the node recovers or the device reconnects elsewhere (MQTT-128, CLU-111).
- **Retained messages**: mesh broadcasts provide eventual consistency across nodes. Subscribers on another node may receive stale or empty results before a broadcast arrives. Dropped broadcasts are repaired by digest reconciliation: every node carries a digest of its retained set in the periodic announcement and requests a full dump from a peer after a sustained mismatch (MQTT-163). Reconciliation only judges while the local set is quiescent and is rate-limited per peer, so repair is not immediate. Three metrics apply: `retained_broadcast_dropped` (dropped broadcasts), `retained_digest_mismatch_total` (digest mismatches, **non-zero in normal operation** -- digests differ while a broadcast is in flight) and `retained_resync_total` (full dumps requested as a result). Drops rising while resyncs stay flat means reconciliation is not working.
- **Cross-node reads**: followers apply committed changes asynchronously, so reads on other nodes may temporarily lag.
- **Presence events**: `$aws/events/presence/...` events originate on the device's connection node. Cross-node forwarding requires wildcard subscriptions; exact subscriptions receive only local device events (ARCH-017). Backends can subscribe to `$aws/events/presence/+/+`. Node shutdown or forced termination does not emit compensating `disconnected` events. Online status needs timeout or heartbeat checks.
- **Duplicate client IDs**: cross-node exclusion is eventually consistent, with a propagation window of one mesh round trip during which duplicate connections may exist.

## Availability

- **Revocation propagation**: the propagation bound is governed by `max_view_staleness`, defaulting to 30 seconds, or zero on a single node. A node that remains stale beyond the threshold rejects new connections; existing connections are not disconnected solely because its view is stale.
- **Loss of quorum**: certificate issuance and revocation are unavailable. Device connections, subscriptions and messaging remain subject to view-staleness checks and their respective storage operations.
- **Fault tolerance**: quorum is `floor(member count / 2) + 1`. Three or four nodes tolerate one failed node; tolerating two failures requires at least five nodes.
- **A member added online joins metadata only and does not carry the data plane** (CLU-201). Membership change adds the new node to the metadata group, where it catches up on things, certificates and policies and serves admin reads. Session and shadow shard membership, however, is fixed when the cluster is cold-started, and there is no per-shard replica migration, so the new node is not part of those shards. It therefore stalls at `shards: waiting for the session partition group to elect a leader`, returns 503 from `/readyz`, and never mounts its MQTT listeners (an unready node accepts no devices, CLU-032). **Scaling out requires rebuilding the cluster with the new node included**; online membership change is currently only useful for replacing a metadata replica. With a non-zero selective replication factor (`session_replication_factor` / `shadow_replication_factor`), online membership change is rejected outright (CLU-200).

## Compatibility and diagnostics

- See [capabilities and compatibility](capabilities.en.md), including deliberate differences from AWS and capabilities explicitly out of scope.
- **Strict compatibility mode**: `aws_strict` has no configuration entry yet, so it cannot be used to switch to AWS behaviour (CMP-002, CMP-003).
- **TLS diagnostics**: handshake metrics are available through `openiot_tls_handshakes_total{result=...}`, `tls_handshake_in_flight`, `tls_handshake_peak` and `tls_handshake_capacity`. Detailed handshake failure causes are not yet logged. MQTT connection and authorization rejections are logged.

## Validation coverage

- **Performance**: throughput and latency are not merge gates. See the [throughput baseline](baseline/throughput.md) for environments, raw data and measurement protocols. TLS connection measurements are in [connect-mtls.jsonl](baseline/throughput/connect-mtls.jsonl); Docker Linux connection-density measurements are in [connect-linux-docker.jsonl](baseline/throughput/connect-linux-docker.jsonl), which reached 200,000 concurrent connections. Cross-machine performance testing has not been completed.
- **Kubernetes**: manifests were validated on a single-node Docker Desktop v1.34.1 cluster, covering certificates and Secrets, PVC permissions, replication certificates, three-node elections, follower write forwarding, failover after forced leader termination, recovery after Pod deletion, and persistent-session and offline-queue recovery across Pods. Deployment across failure domains has not been validated. Anti-affinity was removed for single-node testing. See the [Kubernetes deployment guide](../deploy/k8s/README.md).
