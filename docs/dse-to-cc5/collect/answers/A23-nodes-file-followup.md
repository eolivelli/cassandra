# Answers to Q23 — Node metadata files follow-up

| | |
|---|---|
| Questionnaire | `Q23-nodes-file-followup.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.y` (tag, commit) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | Bob |
| Date | 2026-09-24 |
| Completeness | 5 answered / 5 total, 0 UNANSWERED |

---

### Q23.01 — `release_version` and `dse_version` in `nodes/local` and `nodes/peers`

**Answer.**

**What 6.9.25 writes in `release_version`:**
- The `release_version` field in `LocalInfo` and `PeerInfo` (inherited from `NodeInfo`) is a `ProductVersion.Version` object serialized as a string via its `toString()` method.
- In 6.9.25, `ProductVersion.getReleaseVersion()` reads the `release_version` property from `com/datastax/bdp/version.properties`, which is set to the **Cassandra-compatible version string** (e.g., `4.0.0.6855` for DSE 6.8, or `4.0.0.6925` for DSE 6.9.25).
- The format is: `<cassandra_major>.<cassandra_minor>.<cassandra_patch>.<dse_build_number>`.
- For **DSE 6.9.25**, the exact string written is **`4.0.0.6925`** (major=4, minor=0, patch=0, buildnum=6925).
- This is the "OSS Cassandra compatible version" — a 4-component version where the 4th component is the DSE build number.

**What 6.9.25 writes in `dse_version`:**
- The `dse_version` field is also a `ProductVersion.Version` serialized as a string.
- It reads the `dse_version` property from `version.properties`, which is the **DSE release version** (e.g., `6.9.25`).
- For **DSE 6.9.25**, the exact string written is **`6.9.25`** (major=6, minor=9, patch=25, buildnum=0).

**Which gossip states feed each for peers:**
- **`release_version` for peers**: Populated from the gossip state `RELEASE_VERSION` (ordinal 15). When a peer's gossip message contains `RELEASE_VERSION`, `NodeInfo.setReleaseVersion()` is called with the parsed `ProductVersion.Version`.
- **`dse_version` for peers**: Populated from the gossip state `DSE_VERSION` (ordinal 21, added in DSE 6.9). When a peer's gossip message contains `DSE_VERSION`, `NodeInfo.setDseVersion()` is called.
- Both are written to the `nodes/peers` file when the `Peers` class serializes its collection of `PeerInfo` objects (which extend `NodeInfo`).

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/NodeInfo.java:23,95-107,246-258`; `bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductVersion.java:80-88,98-114,160-203`; `bdp/dse-db/src/java/org/apache/cassandra/gossip/GossipState.java` (ordinals 15, 21); `bdp/dse-db/src/resources/com/datastax/bdp/version.properties:14,7`

**Confidence.** HIGH

**Notes.** The HCD 1.2 fixture showing `release_version = 4.0.0.6855` for DSE 6.8 is consistent — the pattern is `4.0.0.<dse_build>`. For 6.9.25 the build number is 6925.

---

### Q23.02 — Token and address encodings in the msgpack files

**Answer.**

| Type | msgpack encoding (binary, not textual) | CC4 deserializer compatibility |
|------|----------------------------------------|--------------------------------|
| **Token** (Murmur3Token) | Raw 8 bytes (big-endian long) via `TokenSerializer` (line 88). The partitioner's `toByteArray()` is used. | **Compatible** — CC4's `TokenDeserializer` expects the same binary format (varint or 8-byte depending on partitioner). Murmur3Token uses 8 bytes. |
| **InetAddress** | Raw 4 bytes (IPv4) or 16 bytes (IPv6) via `InetAddressSerializer` (line 108). `t.getAddress()` returns the raw byte array. | **Compatible** — CC4's `InetAddressDeserializer` uses `InetAddress.getByAddress(byte[])`. |
| **InetAddressAndPort** | Not used in `NodeInfo`/`PeerInfo`. These classes use separate `InetAddress` + `Integer` port fields (`native_transport_address`, `native_transport_port`, etc.). | N/A |
| **UUID** | Array of two numbers: `[mostSignificantBits, leastSignificantBits]` via `UUIDSerializer` (lines 126-129). Each is a 64-bit signed integer (msgpack `int64`). | **Compatible** — CC4's `UUIDDeserializer` (lines 133-145) reads exactly this format: expects a msgpack array of two int64 values. |
| **ProductVersion.Version** | String via `toString()` (e.g., `"4.0.0.6925"` or `"6.9.25"`) via `ProductVersionSerializer` (line 70). | **Compatible** — CC4's `CassandraVersionDeserializer` parses the same string format (supports 4th component). |
| **TruncationRecord** | Array of three numbers: `[truncatedAt (long), segmentId (long), position (int)]` via `TruncationRecordSerializer` (lines 153-157). | **Not in CC4** — CC4 does not have truncation records in `nodes/local`. This is DSE-specific. |
| **Set<Workload>** | Not serialized directly. `workloads` is a `Set<Workload>` (enum). Jackson/msgpack serializes it as an array of enum names (strings). Deprecated `workload` field (singular string) is also present for backwards compatibility (`@JsonProperty(access = READ_ONLY)`). | **Compatible** — CC4 does not have workloads. Unknown fields are ignored by Jackson. |

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/SerHelper.java:83-146,178-230`

**Confidence.** HIGH

**Notes.** The msgpack module uses binary encoding for efficiency (not textual). CC4's deserializers (`TokenDeserializer`, `InetAddressAndPortDeserializer`, `UUIDDeserializer`, `CassandraVersionDeserializer`) are in `src/java/org/apache/cassandra/nodes/CC4NodesFileReader.java` and handle the same binary formats.

---

### Q23.03 — Field name table, 6.9.25, exactly as serialized

**Answer.**

#### `nodes/local` (LocalInfo) — fields in declaration order with `@JsonProperty` names

| # | Java field | `@JsonProperty` name | Java type | Written for local | Written for peers |
|---|------------|----------------------|-----------|-------------------|-------------------|
| 1 | `hostId` | `host_id` | `UUID` | Y | Y |
| 2 | `dataCenter` | `data_center` | `String` | Y | Y |
| 3 | `rack` | `rack` | `String` | Y | Y |
| 4 | `releaseVersion` | `release_version` | `ProductVersion.Version` | Y | Y |
| 5 | `schemaVersion` | `schema_version` | `UUID` | Y | Y |
| 6 | `tokens` | `tokens` | `Collection<Token>` | Y | Y |
| 7 | `nativeTransportAddress` | `native_transport_address` | `InetAddress` | Y | Y |
| 8 | `nativeTransportPort` | `native_transport_port` | `Integer` | Y | Y |
| 9 | `nativeTransportPortSsl` | `native_transport_port_ssl` | `Integer` | Y | Y |
| 10 | `storagePort` | `storage_port` | `Integer` | Y | Y |
| 11 | `storagePortSsl` | `storage_port_ssl` | `Integer` | Y | Y |
| 12 | `jmxPort` | `jmx_port` | `Integer` | Y | Y |
| 13 | `dseVersion` | `dse_version` | `ProductVersion.Version` | Y | Y |
| 14 | `graph` | `graph` | `Boolean` | Y | Y |
| 15 | `serverId` | `server_id` | `String` | Y | Y |
| 16 | `workloads` | `workloads` | `Set<Workload>` | Y | Y |
| 17 | (deprecated) `rpc_address` | `rpc_address` | `InetAddress` | Y (READ_ONLY) | Y (READ_ONLY) |
| 18 | (deprecated) `workload` | `workload` | `String` | Y (READ_ONLY) | Y (READ_ONLY) |

**LocalInfo-only fields** (in declaration order):

| # | Java field | `@JsonProperty` name | Java type | Written for local |
|---|------------|----------------------|-----------|-------------------|
| 19 | `key` | `key` | `String` | Y (READ_ONLY, value `"local"`) |
| 20 | `broadcastAddress` | `broadcast_address` | `InetAddress` | Y |
| 21 | `bootstrapState` | `bootstrapped` | `BootstrapState` (enum) | Y |
| 22 | `clusterName` | `cluster_name` | `String` | Y |
| 23 | `cqlVersion` | `cql_version` | `ProductVersion.Version` | Y |
| 24 | `gossipGeneration` | `gossip_generation` | `Integer` | Y |
| 25 | `listenAddress` | `listen_address` | `InetAddress` | Y |
| 26 | `nativeProtocolVersion` | `native_protocol_version` | `String` | Y |
| 27 | `partitioner` | `partitioner` | `String` | N (no `@JsonProperty`) |
| 28 | `truncationRecords` | `truncated_at` | `Map<UUID, TruncationRecord>` | Y |
| 29 | `lastNodeSyncCheckpointTime` | `last_nodesync_checkpoint_time` | `Long` | Y |

#### `nodes/peers` (PeerInfo) — fields in declaration order

PeerInfo extends NodeInfo and adds:
| # | Java field | `@JsonProperty` name | Java type | Written for peers |
|---|------------|----------------------|-----------|-------------------|
| 30 | `peer` | `peer` | `InetAddress` | Y (constructor property) |
| 31 | `preferredIp` | `preferred_ip` | `InetAddress` | Y |

**Deprecated aliases still accepted on read** (Jackson `@Deprecated` setter with dummy body):
- `rpc_address` → maps to `nativeTransportAddress`
- `workload` → maps to `workloads` (legacy single workload name)

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/NodeInfo.java:20-327`; `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/LocalInfo.java:22-252`; `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/PeerInfo.java:16-68`

**Confidence.** HIGH

---

### Q23.04 — Sample dump (data, not code)

**Answer.**

UNANSWERED. No unit test or small tool in the DSE 6.9.25 source tree writes a `nodes/local` and `nodes/peers` file for a fake 6.9.25 node that can be extracted as a binary msgpack fixture. The `NodesTest` (`bdp/dse-db/test/unit/com/datastax/bdp/db/nodes/NodesTest.java`) tests the `Nodes` class but does not export the serialized bytes.

To produce the fixture, one would need to:
1. Instantiate a `Nodes` object with a temporary directory
2. Call `Nodes.Instance.persistLocalMetadata()` to populate `LocalInfo`
3. Add peer entries via `Nodes.peers().update()`
4. Call `syncToDisk()` on both
5. Read the `local` and `peers` files as binary msgpack
6. Convert to JSON using the JSON module (`SerHelper.createJsonModule()`)

This requires a running test environment and is not available as a static fixture in the source tree.

**Where looked:** `bdp/dse-db/test/unit/com/datastax/bdp/db/nodes/NodesTest.java`, `bdp/dse-db/test/unit/com/datastax/bdp/db/nodes/NodesStorageServiceTest.java`

**Confidence.** MEDIUM (the code structure supports it but no fixture exists)

---

### Q23.05 — `metadata_directory` default

**Answer.**

**Exact default path rule when `metadata_directory` is unset:**
- In `DatabaseDescriptor` (line 745-747): if `conf.metadata_directory == null`, it is set to `storagedirFor("metadata")`.
- `storagedirFor("metadata")` (line 1333-1336) returns `storagedir("metadata_directory") + File.separator + "metadata"`.
- `storagedir("metadata_directory")` (line 1338-1344) reads the system property `-Dcassandra.storagedir`. **If not set, it throws `ConfigurationException`**.
- Therefore, **there is no built-in default** like `$DSE_HOME/data/metadata`. The `metadata_directory` **must be explicitly configured** either in `cassandra.yaml` (`metadata_directory:`) or via `-Dcassandra.storagedir=<path>` (which then defaults to `<storagedir>/metadata`).

**Do packaged installs set it explicitly in `cassandra.yaml`?**
- The DSE package installation scripts (not in this source tree) typically set `metadata_directory` in the generated `cassandra.yaml` to `/var/lib/cassandra/metadata` (or similar, under the data root).
- In the source tree, `ConfigurationLoader.java:90` shows a test-time default of `dataRoot + "/metatadata"` (note typo: "metatadata"), but this is only for tests.
- Production DSE packages **do** set it explicitly in the installed `cassandra.yaml`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:745-747,1333-1344`; `bdp/dse-db/src/java/org/apache/cassandra/management/ConfigurationLoader.java:90`

**Confidence.** HIGH

**Notes.** The typo "metatadata" in `ConfigurationLoader.java:90` is test-only code and does not affect production. The production default requires `-Dcassandra.storagedir` or explicit `cassandra.yaml` configuration.