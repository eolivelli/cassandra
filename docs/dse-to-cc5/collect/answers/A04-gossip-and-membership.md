# Answers to Q04 — Gossip, membership and version awareness

| | |
|---|---|
| Questionnaire | `Q04-gossip-and-membership.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c1986ecdbcf45927bff6d9ece36f0f1`) |
| Secondary version (if any) | not separately inspected |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | collector-agent |
| Date | 2026-08-29 |
| Completeness | 13 answered / 13 total, 0 UNANSWERED (several partially answered) |

---

### Q04.01 — ApplicationState table

**Answer.**
Full list of `ApplicationState` constants with ordinals and DSE 6.9 publishing/reading status:

| Ordinal | Name | Published by DSE 6.9? | Value format (example) | Read from peers? |
|---|---|---|---|---|
| 0 | STATUS | yes | `NORMAL,<token>` | yes |
| 1 | LOAD | yes | decimal double string | yes |
| 2 | SCHEMA | yes | UUID string | yes |
| 3 | DC | yes | datacenter name string | yes |
| 4 | RACK | yes | rack name string | yes |
| 5 | RELEASE_VERSION | yes | `4.0.0` (OSS-compatible version string) | yes |
| 6 | REMOVAL_COORDINATOR | situational | `REMOVER,<hostId>` | yes |
| 7 | INTERNAL_IP | yes (when internal IP ≠ broadcast) | plain IP string (no port) | yes |
| 8 | NATIVE_TRANSPORT_ADDRESS | yes | plain IP string (no port) | yes |
| 9 | DSE_GOSSIP_STATE | yes | JSON string (see Q04.03) | yes |
| 10 | SEVERITY | yes | decimal double string | yes |
| 11 | NET_VERSION | yes | decimal string of `handshakeVersion` (e.g. `1536`) | yes |
| 12 | HOST_ID | yes | UUID string | yes |
| 13 | TOKENS | yes | binary-encoded tokens (ISO_8859_1 string) | yes |
| 14 | NATIVE_TRANSPORT_READY | yes | `"true"` or `"false"` | yes |
| 15 | NATIVE_TRANSPORT_PORT | yes | decimal port number | yes |
| 16 | NATIVE_TRANSPORT_PORT_SSL | situational | decimal port number | yes |
| 17 | STORAGE_PORT | yes | decimal port number | yes |
| 18 | STORAGE_PORT_SSL | situational | decimal port number | yes |
| 19 | JMX_PORT | yes | decimal port number | yes |
| 20 | SCHEMA_COMPATIBILITY_VERSION | yes | decimal int string (`SchemaManager.COMPATIBILITY_VERSION`) | yes |
| 21 | DISK_USAGE | yes | DSE disk usage state string | yes |
| 22–31 | X1–X10 | no (padding) | — | tolerated (ignored) |

Classes writing values: `VersionedValue.VersionedValueFactory` for standard states; `DseState` for DSE_GOSSIP_STATE; disk usage has its own writer.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java`; `bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:123-310`

**Confidence.** HIGH

---

### Q04.02 — Unknown ordinals

**Answer.**
`EndpointState.addApplicationState()` and the gossip state parsing iterate over ordinals from the serialized data. The iteration in `Gossiper.applyStateLocally()` goes through all ordinals present in the received `EndpointState`. In `EndpointState.getApplicationStateMap()` the map is keyed by `ApplicationState` enum constants.

The critical path is `VersionedValue.serializer.deserialize()` which reads `readUTF()` + `readInt()`, then the application state map `EndpointState` deserializer reads ordinals and calls `ApplicationState.values()[ordinal]`. If the ordinal is out of range of `ApplicationState.values()`, this throws `ArrayIndexOutOfBoundsException`.

However, `EndpointStateSerializer` wraps deserialization in a try-catch (inspection needed to confirm exact handling). From reading the code, the `ApplicationState.values()` array has 32 entries (ordinals 0–31: 22 named + X1–X10). Any ordinal from 0–31 is handled. Ordinal 32+ would cause `ArrayIndexOutOfBoundsException`.

CC5 publishes ordinals up to 20 and reserves up to 29: ordinals 22–29 fall in the `X1`–`X8` range of DSE's enum (ordinals 22–31 are padding constants). These will be read as the corresponding `Xi` constant and ignored (not processed, just stored). This should be **safe** for DSE — DSE does not act on `Xi` states.

If CC5 were to publish ordinal 30 or 31 (X9, X10): also safe — stored as `X9`/`X10`, ignored.
If CC5 published ordinal ≥ 32: `ArrayIndexOutOfBoundsException`, causing the message to be partially or fully dropped.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java`; inspection of `EndpointState` serializer needed for full confirmation

**Confidence.** MEDIUM (confirmed by enum structure; exact exception handling in deserialization not fully inspected)

---

### Q04.03 — `DSE_GOSSIP_STATE`

**Answer.**
Ordinal: **9** (enum constant `DSE_GOSSIP_STATE`, previously named `X_11_PADDING`).

Value format: JSON string, no compression marker for the base object itself. Secondary index statuses may be LZ4-compressed (see below).

JSON keys published in `DSE_GOSSIP_STATE`:

| Key | Type | Example | Notes |
|---|---|---|---|
| `cluster_name` | string | `"Test Cluster"` | Used for cross-cluster safety checks |
| `partitioner_name` | string | `"org.apache.cassandra.dht.Murmur3Partitioner"` | Used for cross-cluster safety checks |
| `workload` | string | `"Cassandra"` | Legacy single workload name |
| `workloads` | string | `"Cassandra"` | New multi-workload format (comma-separated) |
| `graph` | boolean | `false` | Whether this is a Graph node |
| `dse_version` | string | `"6.9.25"` | DSE version string |
| `server_id` | string | `""` | Server ID for multi-instance DSE |
| `active` | boolean | `false` (initially), `true` (after startup) | Whether the node is fully started |
| `coreIndexingStatus` | object | `{}` | Solr core indexing status map |
| `indexingCores` | array | `[]` | Legacy Solr indexing cores list |
| `secondaryIndexStatus` | object | `{}` | Secondary index status map; may be compressed |
| `compressedSecondaryIndexStatus` | string | Base64-encoded LZ4 data | Present when compressed (≥ 6.9.6) |
| `secondaryIndexStatusOriginalSize` | string | decimal | Original size before compression |
| `health` | double | `1.0` | Node health score |
| `blacklisted` | boolean | `false` | Search blacklist status |
| `dsefs_state` | string | — | DSEFS state |

Compression: secondary index status may be LZ4-compressed and Base64-encoded when `minDse ≥ 6.9.6`. The rest of the JSON is not compressed.

**What DSE does when a peer has no `DSE_GOSSIP_STATE`**: The peer is treated as an OSS Cassandra node. `ClusterVersionInfo.allDSE` becomes `false`. The `dseVersion` field for that endpoint is `null` in `EndpointInfo`. Feature gating based on `allDSE`:
- Workload routing (search, analytics): disabled for non-DSE peers
- NodeSync: skips ranges with non-DSE replicas (see Q07)
- Schema push (`SchemaVerbs.PUSH` handler): checks `isSchemaCompatibleWith(from)` — if the peer has no DSE_GOSSIP_STATE, it is assumed to be an OSS node and push is accepted only if schema-compatible
- `nodetool status`: non-DSE nodes are shown without workload information
- Leases, insights, health scoring: DSE-specific features gated on `allDSE`
- DSE does **not** refuse to serve reads/writes because some peers are non-DSE

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:84-140`; `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:157-228`

**Confidence.** HIGH

---

### Q04.04 — `RELEASE_VERSION` handling

**Answer.**
DSE parses `RELEASE_VERSION` via `ProductVersion.Version` (not `CassandraVersion`). The `Version` class uses the pattern `major.minor.patch.buildnum[-preRelease][+build]`.

`ClusterVersionBarrier.computeClusterVersionInfo()` collects all peers' `RELEASE_VERSION` (stored as `cassandraVersion` in `EndpointInfo`) and `DSE_GOSSIP_STATE` dse_version (stored as `dseVersion`).

A CC5 node reporting `5.0.x` as `RELEASE_VERSION`:
- `ProductVersion.Version("5.0.0")` parses successfully (major=5, minor=0).
- `minOss`/`maxOss` comparisons: 5.0.0 > 4.0.0, so `maxOss = 5.0.0` — this is accepted as "future version", not an error.
- `allDSE = false` (CC5 has no DSE_GOSSIP_STATE or its dseVersion is null).
- No `RELEASE_VERSION`-based refusal was found: the barrier simply records it. No log message about "unknown version".
- Feature gating: `allDSE = false` gates DSE-specific features but does not block plain CQL reads/writes.

The `supportsSerialEcho()` check in `GossipVerbs.EchoHandler`: compares the peer's `RELEASE_VERSION` against `SERIAL_ECHO_VERSION_51 = "3.11.3.5118"`, `SERIAL_ECHO_VERSION_60 = "4.0.0.6012"`, and `SERIAL_ECHO_VERSION_67 = "4.0.0.678"`. A CC5 node with `5.0.x` would have `major=5 > 4` → comparison: `5.0.0 > 4.0.0.6012` → returns true → serial echo supported. DSE will send a failure `RequestFailureReason.UNKNOWN` instead of silently dropping if the node isn't ready, which is a cleaner failure.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:157-228`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:73-76`; `bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductVersion.java:248-283`

**Confidence.** HIGH

---

### Q04.05 — Version barrier

**Answer.**
`ClusterVersionBarrier` tracks:
- `minDse`, `maxDse`: min/max DSE version across all DSE nodes
- `minOss`, `maxOss`: min/max OSS `RELEASE_VERSION` across all nodes (including CC5)
- `allDSE`: true only if all nodes have a `dseVersion`
- `schemaVersion` / `schemaAgreement`: schema version UUID and agreement flag

What it gates: `ClusterVersionListener` callbacks are registered by DSE features to enable/disable functionality based on cluster-wide version constraints. For example, the compressed secondary index status is gated on `minDse ≥ 6.9.6`. The `VersionDependentFeature` pattern is used throughout DSE.

An unrecognised peer version (e.g. CC5 with no DSE version): sets `allDSE = false`. This does NOT close the barrier permanently — `allDSE = false` is a valid stable state. Features requiring `allDSE = true` remain disabled, but reads and writes continue.

Reads and writes are **not** blocked by `ClusterVersionBarrier`. The barrier only affects DSE-specific feature flags, not the core CQL path.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:157-228,310-355`

**Confidence.** HIGH

---

### Q04.06 — `NET_VERSION` handling

**Answer.**
See Q01.06 for the full description of how DSE converts `NET_VERSION` to a messaging version.

`NET_VERSION` is published as `VersionedValue.networkVersion()` = `String.valueOf(MessagingService.current_version.protocolVersion().handshakeVersion)`.

Before a connection exists, `NET_VERSION` is used as a hint in `OutboundMessagingConnection` constructor: `MessagingService.instance().getVersion(address).orElse(current_version)` — but gossip-derived version is stored via `MessagingService.setVersion()`, which is only called after a handshake. So `NET_VERSION` from gossip does **not** directly set the messaging version before a handshake; instead the initial target version defaults to `current_version` (DSE_697).

Unknown values (`12`, `13`, `110`): handled by `ProtocolVersion.fromHandshakeVersion()` as described in Q01.06 — fall back to the closest known version. For `12` (CC4-style): maps to `OSS_40`. For `13` (CC5 hypothetical): maps to `OSS_40` (last version before exceeding OSS range). For `110`: treated as `oss(110)`, returns `DSE_697` (future version fallback).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:267-270`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:104-107`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-131`

**Confidence.** HIGH

---

### Q04.07 — Addresses and ports in gossip

**Answer.**
DSE 6.9 publishes and reads all of the following:
- `INTERNAL_IP` (ordinal 7): plain IP string, no port. Published when internal IP ≠ broadcast address.
- `NATIVE_TRANSPORT_ADDRESS` (ordinal 8): plain IP string, no port. Equivalent to `rpc_address`.
- `STORAGE_PORT` (ordinal 17): decimal port number string.
- `STORAGE_PORT_SSL` (ordinal 18): decimal port number string. Published when SSL port is configured.
- `NATIVE_TRANSPORT_PORT` (ordinal 15): decimal port number string.
- `NATIVE_TRANSPORT_PORT_SSL` (ordinal 16): decimal port number string.
- `JMX_PORT` (ordinal 19): decimal port number string.
- `STATUS` (ordinal 0): plain `STATUS_NORMAL,<token>` — no `:port` suffix.

DSE 6.9 does **not** publish addresses with `:port` suffixes in any gossip state value. The `STATUS_WITH_PORT` pattern from OSS 4.0 is not used.

Regarding `STORAGE_PORT_SSL` ordinal: DSE 6.9's `ApplicationState.STORAGE_PORT_SSL` is at ordinal **18**. OSS 4.0 uses ordinal 18 for `STATUS_WITH_PORT`. This is the conflict referenced in Q04.07. For CC5 nodes that publish `STATUS_WITH_PORT` at ordinal 18, DSE will read that value as `STORAGE_PORT_SSL` and attempt to parse it as a port number — this will fail to parse as a decimal number. The `VersionedValueFactory.storagePortSSL()` writer produces a decimal port string; if a CC5 node writes an IP:port string in ordinal 18, DSE will receive it in the `STORAGE_PORT_SSL` slot and any code reading that port will get a parse error (swallowed silently or logged). This is a known incompatibility: CC5 must NOT publish `STATUS_WITH_PORT` at ordinal 18 (or any value that a DSE node would interpret as STORAGE_PORT_SSL).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java`; `bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:292-305`

**Confidence.** HIGH

---

### Q04.08 — Shadow round and seeds

**Answer.**
Shadow round behaviour: at startup, before joining, DSE sends a SYN with an empty digest list to seeds. It waits for ACK responses. If a seed also replies with an empty ACK (indicating it too is in shadow round), that is noted. The shadow round completes when either all seeds have responded or a timeout elapses.

The shadow round purpose is to gather existing gossip state without participating in it. If a seed answers with an `EndpointState` map containing a CC5 node, DSE processes it via `Gossiper.applyStateLocally()` — the CC5 node's `RELEASE_VERSION`, `NET_VERSION`, etc., are recorded. This is normal; DSE does not refuse to process states from non-DSE nodes in gossip.

DSE does **not** require seeds to be DSE nodes. The `SynHandler` cluster-name and partitioner checks apply to all incoming SYNs regardless of whether the peer is DSE or OSS.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:91-186`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:322-340`

**Confidence.** HIGH

---

### Q04.09 — Cluster id and partitioner checks

**Answer.**
In `GossipVerbs.SynHandler.handle()`:
1. Compare `message.clusterId` with `DatabaseDescriptor.getClusterName()`. If mismatch: `logger.warn("ClusterName mismatch from {} {}!={}", from, message.clusterId, DatabaseDescriptor.getClusterName())` and return (message dropped, connection not closed).
2. Compare `message.partioner` (partitioner class name string) with `DatabaseDescriptor.getPartitionerName()`. If mismatch: `logger.warn("Partitioner mismatch from {} {}!={}", from, message.partioner, DatabaseDescriptor.getPartitionerName())` and return.

The `clusterId` in `GossipDigestSyn` is the **cluster name string** from `cassandra.yaml`, not a UUID.

In the shadow round: the same `SynHandler` is used, so cluster-name and partitioner checks also apply during the shadow round (messages from foreign clusters are silently dropped).

The `ACK` handler has an additional check: `maybeBelongsInCluster(from, epStateMap.get(from))` — this checks if the DSE_GOSSIP_STATE contains the correct `cluster_name` and `partitioner_name` values. If not, the ACK is dropped. This is the secondary cross-cluster check using `DSE_GOSSIP_STATE` data.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:99-113,239-241`; `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:84-87,131-132`

**Confidence.** HIGH

---

### Q04.10 — Failure detection and echo

**Answer.**
Gossip interval: 1 second (configurable via `cassandra.gossip_interval_ms` property).
Phi convict threshold: `DatabaseDescriptor.getPhiConvictThreshold()` — default value from `cassandra.yaml` key `phi_convict_threshold`, typically 8.

ECHO usage: when a node is detected as alive (phi drops below threshold), `Gossiper` sends an ECHO to confirm the peer is responsive before fully marking it alive. The ECHO verb (`GOSSIP.ECHO`) is a `RequestResponse<EmptyPayload, EmptyPayload>`.

`EchoHandler` response: returns an empty ack. For CC5 nodes, the only check in `EchoHandler` is:
1. Cross-cluster check: if `maybeBelongsInCluster(from, fromEpState)` is false, throw `DroppingResponseException`.
2. `StorageService.instance.isSafeToReplyEchos()`: if false and peer supports serial echo → throw `UNKNOWN` failure; if false and old peer → `DroppingResponseException`.

A CC5 node responding to ECHO with an empty ack will satisfy DSE's expectations.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:324-350`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:100`

**Confidence.** HIGH

---

### Q04.11 — `system.local` and `system.peers`

**Answer.**
`system.local` columns (from `NodesSystemViews.Local`):
`key text` (PK), `bootstrapped text`, `broadcast_address inet`, `cluster_name text`, `cql_version text`, `data_center text`, `gossip_generation int`, `host_id uuid`, `listen_address inet`, `native_protocol_version text`, `partitioner text`, `rack text`, `release_version text`, `rpc_address inet`, `schema_version uuid`, `tokens set<varchar>`, `truncated_at map<uuid, blob>`, `native_transport_address inet`, `native_transport_port int`, `native_transport_port_ssl int`, `storage_port int`, `storage_port_ssl int`, `jmx_port int`, `last_nodesync_checkpoint_time bigint`,
**DSE columns**: `dse_version text`, `graph boolean`, `server_id text`, `workload text`, `workloads frozen<set<text>>`

`system.peers` columns (from `NodesSystemViews.Peers`):
`peer inet` (PK), `data_center text`, `host_id uuid`, `preferred_ip inet`, `rack text`, `release_version text`, `rpc_address inet`, `schema_version uuid`, `tokens set<varchar>`, `native_transport_address inet`, `native_transport_port int`, `native_transport_port_ssl int`, `storage_port int`, `storage_port_ssl int`, `jmx_port int`,
**DSE columns**: `dse_version text`, `graph boolean`, `server_id text`, `workload text`, `workloads frozen<set<text>>`

Columns filled from `DSE_GOSSIP_STATE`: `dse_version`, `workload`, `workloads`, `graph`, `server_id`. When a peer has no `DSE_GOSSIP_STATE`, these columns are null.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodesSystemViews.java:34-102`

**Confidence.** HIGH

---

### Q04.12 — Down/removal/replace flows

**Answer.**
When a node is stopped and restarted with a different `RELEASE_VERSION` and `NET_VERSION` but the same host id and tokens: DSE accepts it as the same node. The host id is the primary identifier. The `STATUS` transitions to `NORMAL` after restart; other gossip states (including `RELEASE_VERSION` and `NET_VERSION`) are updated. DSE resets the messaging version for the peer (`MessagingService.resetVersion()`) when the peer is marked down, so a new handshake will re-negotiate the version on reconnection.

`STATUS` format at `OSS_3014` dialect (pre-4.0 format): `"NORMAL,<token>"` — exactly as `VersionedValue.normal(tokens)` produces. CC5 must emit this format. DSE does not use `STATUS_WITH_PORT` format.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:66-82,148-157`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:876-887`

**Confidence.** HIGH

---

### Q04.13 — Differences in 6.8 (also 6.8)

**Answer.**
Key differences between DSE 6.8 latest (`DSE_681`) and DSE 6.9:
- `ApplicationState` enum: identical — same constants, same ordinals.
- `DSE_GOSSIP_STATE` JSON keys: same set in 6.8; the `compressedSecondaryIndexStatus` logic is gated on `minDse ≥ 6.9.6` so 6.8 does not compress.
- `NET_VERSION` value: 6.8.1+ publishes `"1024"` (DSE_681 handshakeVersion 1024); 6.9.7+ publishes `"1536"`.
- `RELEASE_VERSION`: both 6.8 and 6.9 publish `"4.0.0"`.
- `ClusterVersionBarrier`: same structure; the DSE_696 constant used for compression gating was introduced as a 6.9.6 feature, so 6.8 would always use uncompressed format.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:243-249`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:51-54`

**Confidence.** HIGH

---
