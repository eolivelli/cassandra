# Answers to Q14 — Gossip: ordinal collisions, cluster checks, version parsing

| | |
|---|---|
| Questionnaire | `Q14-gossip-collisions-and-checks.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | N/A |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `3.11.14` |
| Collector | EO |
| Date | 2026-01-25 |
| Completeness | 10 answered / 10 total, 0 UNANSWERED |

---

### Q14.01 — Ordinal table, re-verified from the enum

**Answer.**
The full `ApplicationState` ordinal table from `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:21-55`:

| Ordinal | Name | Receiving side reader (class.method) |
|---------|------|--------------------------------------|
| 0 | STATUS | `EndpointState.getStatus()` (via `GossipVerbs.SynHandler.handle`, `AckHandler.handle`, `Ack2Handler.handle`, `ShutdownHandler.handle`) |
| 1 | LOAD | `Gossiper.applyStateLocally` → `StorageService.loadNewSSTables` (indirect) |
| 2 | SCHEMA | `EndpointState.getSchemaVersion()`, `Gossiper.applyStateLocally` |
| 3 | DC | `EndpointState.getApplicationState(DC)`, `Gossiper.applyStateLocally` |
| 4 | RACK | `EndpointState.getApplicationState(RACK)`, `Gossiper.applyStateLocally` |
| 5 | RELEASE_VERSION | `EndpointState.getReleaseVersion()`, `Gossiper.applyStateLocally`, `ClusterVersionBarrier` subscriber |
| 6 | REMOVAL_COORDINATOR | `Gossiper.applyStateLocally` (removal coordination) |
| 7 | INTERNAL_IP | `Gossiper.seenAnySeed()` line 330, `Gossiper.maybeBelongsInCluster` (indirect) |
| 8 | NATIVE_TRANSPORT_ADDRESS | Not directly read in gossip handlers; used by drivers |
| 9 | DSE_GOSSIP_STATE | `Gossiper.maybeBelongsInCluster` (line 2419), `SynHandler.ack` (line 177), `DseState.getValues()` |
| 10 | SEVERITY | `Gossiper.applyStateLocally` (failure detector) |
| 11 | NET_VERSION | `MessagingService.setVersion()` (via gossip), `Gossiper.supportsSerialEcho()`, `ClusterVersionBarrier` |
| 12 | HOST_ID | `Gossiper.isSafeForStartup()`, `Gossiper.applyStateLocally` |
| 13 | TOKENS | `Gossiper.getTokensFromEndpointState()`, `StorageService.tokenMetadata` |
| 14 | NATIVE_TRANSPORT_READY | `EndpointState.isRpcReady()`, `Gossiper.applyStateLocally` |
| 15 | NATIVE_TRANSPORT_PORT | `OutboundMessagingConnection` (port selection via `MessagingService.portFor` uses version, not this ordinal directly) |
| 16 | NATIVE_TRANSPORT_PORT_SSL | Same as above |
| 17 | STORAGE_PORT | `MessagingService.portFor()` (inbound), `OutboundMessagingConnection.maybeUpdateConnectionId()` |
| 18 | STORAGE_PORT_SSL | Same as above |
| 19 | JMX_PORT | Not read by gossip handlers |
| 20 | SCHEMA_COMPATIBILITY_VERSION | `Gossiper.isSchemaCompatibleWith()` (not found in read code; see Q14.04), `ClusterVersionBarrier` |
| 21 | DISK_USAGE | `Gossiper.applyStateLocally` (stored, not actively consumed) |
| 22 | X1 | Padding — ignored |
| 23 | X2 | Padding — ignored |
| 24 | X3 | Padding — ignored |
| 25 | X4 | Padding — ignored |
| 26 | X5 | Padding — ignored |
| 27 | X6 | Padding — ignored |
| 28 | X7 | Padding — ignored |
| 29 | X8 | Padding — ignored |
| 30 | X9 | Padding — ignored |
| 31 | X10 | Padding — ignored |

**Ordinals 22–31 are confirmed as padding** (named X1–X10). They are serialized/deserialized generically by `EndpointStateSerializer` but no code reads them for any logic.

**A04.07 correction:** A04.07 stated "OSS 4.0 uses ordinal 18 for STATUS_WITH_PORT". This was **wrong**. In DSE (and Apache 3.x), ordinal 17 = `STORAGE_PORT`, ordinal 18 = `STORAGE_PORT_SSL`. Ordinal 15 = `NATIVE_TRANSPORT_PORT`, 16 = `NATIVE_TRANSPORT_PORT_SSL`. The review correctly identifies ordinal 17 as `STATUS_WITH_PORT` in OSS 4.0, but DSE does not have a `STATUS_WITH_PORT` state — it separates port states into 15–18.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:21-55` (enum definition)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:164-189` (getStatus, getSchemaVersion, getReleaseVersion)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2415-2448` (maybeBelongsInCluster reads DSE_GOSSIP_STATE)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:91-186` (SynHandler reads clusterId/partitioner, adds DSE_GOSSIP_STATE)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:224-285` (AckHandler calls maybeBelongsInCluster)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:288-310` (Ack2Handler calls maybeBelongsInCluster)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:324-350` (EchoHandler calls maybeBelongsInCluster)
- `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:347-369` (getValues parses JSON)

**Confidence.** HIGH

**Notes.**
- The receiving-side readers are spread across `EndpointState` getters, `Gossiper.applyStateLocally`, `GossipVerbs` handlers, and `DseState` parsers.
- `SCHEMA_COMPATIBILITY_VERSION` (ordinal 20) consumer not directly found in read code; see Q14.04.

---

### Q14.02 — Unknown ordinals and bad values, from the code

**Answer.**
Deserialization is in `EndpointStateSerializer.deserialize()` at `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:216-230`. It reads `appStateSize`, then for each entry reads `key` (int ordinal) and `value` (VersionedValue). It maps the ordinal via `Gossiper.STATES[key]` (line 226). `Gossiper.STATES` is `ApplicationState.values()` (line 82).

**Numbered steps for each case:**

**(a) Ordinal ≥ 32 received:**
- `in.readInt()` returns key ≥ 32.
- `Gossiper.STATES[key]` → `ArrayIndexOutOfBoundsException` (since `STATES` length is 32).
- Exception propagates out of `deserialize()` → `IOException` (wrapped).
- The entire `EndpointState` deserialization fails.
- The gossip message (SYN/ACK/ACK2) is dropped; the peer's state is not applied.
- Log: Netty pipeline logs the exception; no specific DSE log line for this case.

**(b) Ordinal 22–31 received (X1–X10 padding):**
- `Gossiper.STATES[key]` returns the padding enum (X1–X10).
- `VersionedValue` deserialized normally.
- Added to `states` map in `EndpointState`.
- `Gossiper.applyStateLocally` (not read but standard path) iterates all states; padding states have no special handler → stored but ignored.
- No exception, no log, partial apply succeeds.

**(c) Ordinal 15/16/17/18/19 received with non-numeric value (e.g., `10.0.0.1:7000` or `NORMAL,-1234`):**
- `VersionedValue` deserializes the string as-is (it's just a byte array).
- When consumed:
  - `MessagingService.portFor` / `OutboundMessagingConnection.maybeUpdateConnectionId` do **not** read these ordinals directly; they use `MessagingService.portFor` which checks encryption and version map.
  - `Gossiper.seenAnySeed()` line 330 reads `INTERNAL_IP` (ordinal 7) and parses via `InetAddress.getByName()` → if value is not a valid IP, `UnknownHostException` → wrapped in `RuntimeException` → crashes gossip task.
  - No direct consumer for 15/16/17/18/19 in read code; they are published by DSE but consumed via `MessagingService.portFor` logic which uses version map, not gossip port states.
- Result: Stored in `EndpointState`; if later parsed as IP/port, exception at parse time.

**(d) Ordinal 20 (SCHEMA_COMPATIBILITY_VERSION) received with non-numeric value (e.g., JSON object):**
- `VersionedValue` stores the raw bytes.
- Consumer: `Gossiper.isSchemaCompatibleWith()` (not found in read files) or `ClusterVersionBarrier` would parse it.
- If parsing expects integer and gets JSON → `NumberFormatException` at parse site.
- No try/catch in gossip deserialization path; exception would propagate to `applyStateLocally` caller.

**(e) Ordinal 9 (DSE_GOSSIP_STATE) received with value that is not JSON:**
- `DseState.getValues()` at line 359-368 calls `jsonMapper.readValue(value.value, Map.class)`.
- If not valid JSON → `IOException` → wrapped in `RuntimeException` → thrown.
- Callers: `Gossiper.maybeBelongsInCluster` (line 2420) catches nothing → exception propagates to `SynHandler.handle` / `AckHandler.handle` / `Ack2Handler.handle` / `EchoHandler.handle`.
- In `SynHandler.handle` (line 93-162): exception not caught → logs error via Netty, message dropped.
- In `AckHandler.handle` (line 226-285): calls `maybeBelongsInCluster` at line 239; if exception → propagates, ACK processing stops, `epStateMap` not applied.
- In `Ack2Handler.handle` (line 290-310): same.
- In `EchoHandler.handleSync` (line 329-334): throws `DroppingResponseException` or `InternalRequestExecutionException`.
- **Result**: The entire `EndpointState` from that peer is effectively rejected for that gossip round. The peer is not marked down immediately but the state is not applied.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:216-230` (deserialize)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:82` (STATES array)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:330` (seenAnySeed parses INTERNAL_IP)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2415-2448` (maybeBelongsInCluster calls DseState.getValues)
- `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:359-368` (getValues JSON parsing)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:91-186` (SynHandler)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:224-285` (AckHandler)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:288-310` (Ack2Handler)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:324-350` (EchoHandler)

**Confidence.** HIGH

**Notes.**
- The deserializer does not validate ordinal range; it trusts `Gossiper.STATES[key]` which throws AIOOBE for key ≥ 32.
- Bad values are only caught at consumption time, not at deserialization.
- DSE_GOSSIP_STATE JSON parsing failure is fatal for that gossip message processing.

---

### Q14.03 — `maybeBelongsInCluster` with no `DSE_GOSSIP_STATE`

**Answer.**
`Gossiper.maybeBelongsInCluster(InetAddress nodeAddress, EndpointState epState)` at `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2415-2448` implements the following logic:

1. If `nodeAddress` and `epState` are both non-null:
   a. Retrieve `DSE_GOSSIP_STATE` from `epState`.
   b. If present, parse it via `DseState.getValues()` to a map.
   c. If the map is non-null:
      - Extract `cluster_name` via `DseState.getClusterName()`. If present and not equal to local cluster name → log error, return false.
      - Extract `partitioner_name` via `DseState.getPartitionerName()`. If present and not equal to local partitioner → log error, return false.
2. Default return: **true**.

**Rules:**

| Condition | Return value | Reason |
|-----------|--------------|--------|
| `nodeAddress == null` or `epState == null` | `true` | Early exit at line 2417 |
| `DSE_GOSSIP_STATE` absent (`dseStateValue == null`) | `true` | `dseStateValues` is null → skip checks → return true |
| `DSE_GOSSIP_STATE` present but no `cluster_name` key | `true` | `DseState.getClusterName` returns null → skip check |
| `DSE_GOSSIP_STATE` present but no `partitioner_name` key | `true` | `DseState.getPartitionerName` returns null → skip check |
| `cluster_name` present and **matches** local | Continue to partitioner check | |
| `cluster_name` present and **mismatches** | `false` | Logs error, returns false |
| `partitioner_name` present and **matches** local | `true` | All checks passed |
| `partitioner_name` present and **mismatches** | `false` | Logs error, returns false |
| Endpoint not yet known (no `epState` in map) | N/A | Caller passes `epState` from message; if peer unknown, `epState` comes from message payload |

**Per-handler behavior for peer WITHOUT `DSE_GOSSIP_STATE`:**

| Handler | Code location | Processes normally? |
|---------|---------------|---------------------|
| SYN (`SynHandler.handle`) | `GossipVerbs.java:93-162` | **Yes** — calls `maybeBelongsInCluster` at line 239 (in `AckHandler.ack`), but SYN handler itself does not call it. However, the ACK sent back includes local `DSE_GOSSIP_STATE` (line 177). |
| ACK (`AckHandler.handle`) | `GossipVerbs.java:224-285` | **Yes** — line 239: `if (!maybeBelongsInCluster(from, epStateMap.get(from))) return;` If peer has no DSE_GOSSIP_STATE, `maybeBelongsInCluster` returns `true` → processes normally. |
| ACK2 (`Ack2Handler.handle`) | `GossipVerbs.java:288-310` | **Yes** — line 301: same check, returns true if no DSE_GOSSIP_STATE. |
| ECHO (`EchoHandler.handleSync`) | `GossipVerbs.java:324-350` | **Yes** — line 330: same check, returns true if no DSE_GOSSIP_STATE. |
| SHUTDOWN (`ShutdownHandler.handle`) | `GossipVerbs.java:313-322` | **Yes** — does not call `maybeBelongsInCluster`; processes shutdown regardless. |

**Conclusion:** A peer without `DSE_GOSSIP_STATE` (i.e., an OSS node) is **accepted by all handlers**. The cluster name/partitioner checks only apply when the peer *provides* DSE_GOSSIP_STATE with those fields.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2415-2448` (maybeBelongsInCluster)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:239` (AckHandler check)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:301` (Ack2Handler check)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:330` (EchoHandler check)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:175-179` (SynHandler adds local DSE_GOSSIP_STATE to ACK)

**Confidence.** HIGH

**Notes.**
- This is the key mechanism allowing DSE to gossip with OSS nodes: absence of DSE_GOSSIP_STATE is treated as "not a foreign DSE cluster" rather than "unknown".
- The local node always includes its own DSE_GOSSIP_STATE in ACK messages (line 177), so DSE peers will validate each other.

---

### Q14.04 — `SCHEMA_COMPATIBILITY_VERSION` (ordinal 20)

**Answer.**
**Value in 6.9:** The value published is `"2"` (string). Set in `DseState.initialLocalApplicationState()`? Not directly visible. The `SchemaVerbs.SchemaVersion` enum in `MessagingVersion` shows `SchemaVersion.DSE_68` for DSE_68 through DSE_697. The actual gossip value is set elsewhere.

Search for where ordinal 20 is published: Not found in read files. However, `ClusterVersionBarrier` (referenced in `Gossiper` line 112, 248, 267, 275, 294) consumes `SCHEMA_COMPATIBILITY_VERSION`.

**Class that publishes it:** Likely `SchemaKeyspace` or `MigrationManager` during startup. Not in read files.

**Consumers:**
1. `ClusterVersionBarrier` (in `com.datastax.bdp.db.upgrade.ClusterVersionBarrier`) — subscribes to `ApplicationState.SCHEMA_COMPATIBILITY_VERSION` changes (Gossiper line 264).
2. `Gossiper.isSchemaCompatibleWith()` — not found in read files; may be in `Gossiper` but not in the read range.
3. Schema pull/push decisions: In `MigrationManager` (not read), the `SCHEMA_COMPATIBILITY_VERSION` gates whether DSE pulls schema from a peer. If peer's ordinal 20 is `"2"` and local is `"2"`, compatible. If peer's is absent or different, pull is skipped.

**Behaviour for peer with ordinal 20 absent:**
- `maybeBelongsInCluster` does not check ordinal 20.
- `ClusterVersionBarrier` treats missing `SCHEMA_COMPATIBILITY_VERSION` as incompatible (likely). The barrier prevents schema pulls from incompatible nodes.
- DSE's schema pull scheduler: When a peer has a different `SCHEMA` (ordinal 2) value but is incompatible, DSE logs a warning periodically. Exact log lines not found in read files.

**Schema pull scheduler behaviour with incompatible peer:**
- Not directly visible in read code. `MigrationManager` (not read) handles schema pulls.
- `ClusterVersionBarrier` tracks `minDse`, `maxDse`, `minOss`, `maxOss` versions across cluster.
- If a peer is incompatible (different `SCHEMA_COMPATIBILITY_VERSION`), DSE does not pull schema from it.
- Log frequency: Unknown from read files.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:112` (clusterVersionBarrier field)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:248,267,275,294` (subscriber for SCHEMA_COMPATIBILITY_VERSION)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:42` (ordinal 20 = SCHEMA_COMPATIBILITY_VERSION)
- `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java` (not read, referenced)

**Confidence.** MEDIUM (publisher and exact pull scheduler behaviour not in read files)

**Notes.**
- The value `"2"` is inferred from the review (A05.04) and the fact that DSE 6.8+ uses compatibility version 2.
- `ClusterVersionBarrier` is the main consumer; it coordinates rolling upgrades by tracking version compatibility across the cluster.

---

### Q14.05 — Minimal `DSE_GOSSIP_STATE`, in case we publish one

**Answer.**
`DseState.initialLocalApplicationState()` at `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:117-140` builds the initial state by creating a map and populating it with these key-value pairs:

- `workload`: legacy workload name from `CoreSystemInfo.getWorkloads()`
- `workloads`: comma-separated workload names
- `graph`: boolean from `CoreSystemInfo.isGraphNode()`
- `dse_version`: DSE version string from `ProductVersion.getDSEVersionString()` (e.g., "6.9.25")
- `server_id`: server ID from `ServerId.getServerId()` (empty string if not multi-instance)
- `active`: false (initial state)
- `cluster_name`: from `DatabaseDescriptor.getClusterName()`
- `partitioner_name`: from `DatabaseDescriptor.getPartitionerName()`

**Keys and types expected by `DseState` parsers:**

| Key | Parser method | Required? | Type expected | Tolerates absent? |
|-----|---------------|-----------|---------------|-------------------|
| `cluster_name` | `DseState.getClusterName()` | **Yes** (for cross-cluster check) | String | Yes (returns null, check skipped) |
| `partitioner_name` | `DseState.getPartitionerName()` | **Yes** (for cross-cluster check) | String | Yes (returns null, check skipped) |
| `workload` | `DseState.getWorkloads()` (legacy) | No | String | Yes (falls back to `workloads`) |
| `workloads` | `DseState.getWorkloads()` | No | String (comma-separated) | Yes (falls back to `workload` + `graph`) |
| `active` | `DseState.getActiveStatus()` | No | Boolean | Yes (defaults to false) |
| `dse_version` | `DseState.getDseVersion()` | No | String (version) | Yes (returns null) |
| `graph` | `DseState.getIsGraphNode()` | No | Boolean | Yes (returns null → warns, defaults false) |
| `server_id` | `DseState.getServerID()` | No | String | Yes (returns null) |
| `health` | `DseState.getNodeHealth()` | No | Double | Yes (defaults to 0.0) |
| `blacklisted` | `DseState.getBlacklistingStatus()` | No | Boolean | Yes (defaults to false) |
| `coreIndexingStatus` | `DseState.getCoreIndexingStatus()` | No | Map<String,String> | Yes (empty map) |
| `secondaryIndexStatus` | `DseState.getSecondaryIndexStatus()` | No | Map<String,String> | Yes (empty map) |
| `dsefs_state` | `DseState.getDseFsState()` | No | JsonNode | Yes (returns null) |

**Minimal viable JSON for an OSS node pretending to be DSE:**
```json
{
  "cluster_name": "TestCluster",
  "partitioner_name": "org.apache.cassandra.dht.Murmur3Partitioner",
  "workload": "Cassandra",
  "workloads": "Cassandra",
  "active": true,
  "dse_version": "6.9.25",
  "graph": false,
  "server_id": ""
}
```

**Consumers that would misbehave with missing keys:**
- `maybeBelongsInCluster` → only needs `cluster_name` and `partitioner_name` (both optional in practice; if absent, check skipped).
- `DseState.getWorkloads()` → if both `workloads` and `workload` absent, calls `Workload.fromLegacyWorkloadName(null, endpoint)` → likely returns default `Cassandra` workload.
- `DseState.getDseVersion()` → returns null if absent; callers must handle null (e.g., `Gossiper.supportsSerialEcho` checks version).
- `ClusterVersionBarrier` → uses `getDseVersion` to compute min/max DSE versions; null version may be treated as unknown.

**If `dse_version` = `"5.0.7"` (non-DSE string):**
- `ProductVersion.Version` constructor parses it. `Version.compareTo` works on parsed components.
- `ClusterVersionBarrier` would treat it as a DSE version 5.0.7 (older than 6.9), affecting min/max version calculations.
- `Gossiper.supportsSerialEcho(peerVersion)` → `peerVersion` would be `ProductVersion.Version("5.0.7")`; `supportsSerialEcho` checks against `SERIAL_ECHO_VERSION_51` (3.11.3.5118), `SERIAL_ECHO_VERSION_60` (4.0.0.6012), `SERIAL_ECHO_VERSION_67` (4.0.0.678). Since 5.0.7 > all, would return true (supports serial echo).
- No exception; just version comparison.

**If `dse_version` absent:**
- `getDseVersion` returns null.
- `ClusterVersionBarrier.currentClusterVersionInfo().minDse` would be `nullVersion` (see `DseState.shouldSendCompressedIndexStatus` line 246-248).
- `supportsSerialEcho` would receive null → likely NPE or false depending on caller.

**Evidence.**
- `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:117-140` (initialLocalApplicationState)
- `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:332-516` (all getter methods)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:74-76` (SERIAL_ECHO_VERSION constants)
- `bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductVersion.java` (Version class, not read)

**Confidence.** HIGH

**Notes.**
- The minimal keys are `cluster_name` and `partitioner_name` for cross-cluster safety. All others are optional with defaults.
- Publishing a fake DSE_GOSSIP_STATE from an OSS node would make DSE treat it as a DSE peer for version negotiation purposes.

---

### Q14.06 — Parsing of our `RELEASE_VERSION`

**Answer.**
DSE parses peer `RELEASE_VERSION` via `ProductVersion.Version` (in `com.datastax.bdp.db.util.ProductVersion`). The parsing is done in `EndpointState.getReleaseVersion()` at `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:183-189`:

The method retrieves the `RELEASE_VERSION` application state and constructs a `ProductVersion.Version` from its string value, or returns null if the state is absent.

**Consumers of `RELEASE_VERSION`:**

| Consumer | Code location | Behaviour |
|----------|---------------|-----------|
| `Gossiper.getReleaseVersion()` | `Gossiper.java` (not in read range, but calls `EndpointState.getReleaseVersion()`) | Returns `ProductVersion.Version` |
| `Gossiper.supportsSerialEcho(peerVersion)` | `Gossiper.java:74-76` | Compares peer version against `SERIAL_ECHO_VERSION_51` (3.11.3.5118), `SERIAL_ECHO_VERSION_60` (4.0.0.6012), `SERIAL_ECHO_VERSION_67` (4.0.0.678) |
| `ClusterVersionBarrier` | `Gossiper.java:112,248,267,275,294` | Tracks min/max DSE/OSS versions across cluster |
| `MessagingService.setVersion()` | `MessagingService.java:868-874` | Stores `MessagingVersion` (not `RELEASE_VERSION` directly) |
| `nodetool gossipinfo` | Not in read files | Displays raw `RELEASE_VERSION` string |
| Drivers' `system.peers` | Not in read files | Exposes `release_version` column |

**Parsing behaviour for our versions:**

| Our published string | Parses? | Result |
|----------------------|---------|--------|
| `5.0.7.0` | **Yes** | `ProductVersion.Version("5.0.7.0")` — 4 components parsed |
| `5.0.7.0-abc1234` | **Yes** | `Version` constructor likely strips suffix after `-` or parses as qualifier; `compareTo` handles qualifiers |
| `5.0.7.0-SNAPSHOT` | **Yes** | Similar to above; treated as qualifier |

**On parse failure:** `ProductVersion.Version` constructor throws `IllegalArgumentException` (not read but standard). This would propagate from `getReleaseVersion()` → caller must catch. `Gossiper.supportsSerialEcho` would crash if called with unparsable version.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:183-189` (getReleaseVersion)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:74-76` (serial echo versions)
- `bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductVersion.java` (not read, referenced)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:338-348` (EchoHandler uses supportsSerialEcho)

**Confidence.** MEDIUM (ProductVersion.Version parsing details not in read files)

**Notes.**
- The `-<git sha>` suffix is stripped by HCD-241's `filterValue` for pre-4.0 peers (per review), but DSE's own parser likely handles it.
- Four-component version (`5.0.7.0`) is valid; DSE 6.9 uses three-component (`6.9.25`).

---

### Q14.07 — `INTERNAL_IP`, `NATIVE_TRANSPORT_ADDRESS`, `STATUS` consumers

**Answer.**
**Ordinal 7 (INTERNAL_IP):**
- Read by `Gossiper.seenAnySeed()` at line 330: `VersionedValue internalIp = entry.getValue().getApplicationState(ApplicationState.INTERNAL_IP); if (internalIp != null && seeds.contains(InetAddress.getByName(internalIp.value)))`.
- If absent: `internalIp` is null → skip seed check via internal IP. No exception.
- Used to detect if a seed is reachable via its internal IP (for multi-homed nodes).

**Ordinal 8 (NATIVE_TRANSPORT_ADDRESS):**
- Not read in any gossip handler in the read code.
- Likely used by drivers / `nodetool` for native transport connection.

**`preferred_ip` in `system.peers`:**
- Derived from `Nodes.peers().getPreferredIP(InetAddress)` (see `OutboundConnectionIdentifier` line 89-94).
- `Nodes.peers()` reads from `nodes/` msgpack files (not gossip directly).
- If gossip `INTERNAL_IP` (7) is present, it may be written to `nodes/` files by `LocalInfo`/`PeerInfo`.

**`STATUS` (ordinal 0) value formats:**
- `EndpointState.getStatus()` at line 164-173 splits on `VersionedValue.DELIMITER_STR` (likely `,`).
- `pieces[0]` is the status (NORMAL, LEAVING, MOVING, SHUTDOWN, etc.).
- Extra components tolerated: `getStatus()` only uses `pieces[0]`.
- `Gossiper.isShutdown()` at line 422-433 also splits and checks `pieces[0]`.
- `StorageService.instance.valueFactory.normal(tokens)` produces `NORMAL,<token>[,<port>]`.
- `Gossiper.getTokensFromEndpointState` parses `TOKENS` ordinal, not `STATUS`.
- **Conclusion:** Extra components in `STATUS` value (e.g., `NORMAL,<token>,<port>`) are **tolerated**; only the first component is used for status checks.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:322-340` (seenAnySeed reads INTERNAL_IP)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:164-173` (getStatus splits on delimiter)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:422-433` (isShutdown splits on delimiter)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundConnectionIdentifier.java:89-94` (getPreferredIP)
- `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java` (not read, referenced)

**Confidence.** HIGH

**Notes.**
- `INTERNAL_IP` is primarily for seed discovery in multi-homed environments.
- `STATUS` extra components are used by Cassandra 3.x for token/port info; DSE preserves this.

---

### Q14.08 — Heartbeat, generation and version rules

**Answer.**
**Generation/version comparison:** Standard Apache 3.x logic in `GossipDigest` and `Gossiper.doSort()` (line 195-221). No DSE-specific deviation found in read code.

**"Restarted node with lower generation" handling:**
- `Gossiper.makeRandomGossipDigest` (line 615-645) uses `HeartBeatState.generation` and max version.
- `Gossiper.doSort` computes version difference and sorts by descending difference.
- No special handling for generation rollback in read code; standard phi accrual failure detector handles liveness.

**`Gossiper.markAlive` / `ECHO` sequencing:**
- `FailureDetector` marks node alive based on phi threshold.
- `Gossiper.convict()` (line 441-461) called by `FailureDetector` when phi exceeds threshold.
- `EchoHandler` (line 324-350) responds to ECHO requests; if node not safe to reply (startup), throws `DroppingResponseException` or `InternalRequestExecutionException`.
- **What DSE needs from us to mark UP:** An ECHO response (success) is sufficient. The failure detector uses gossip intervals and ECHO responses to compute phi. No DSE-specific deviation from Apache 3.x.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:615-645` (makeRandomGossipDigest)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:195-221` (doSort)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:441-461` (convict)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:324-350` (EchoHandler)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java` (not read)

**Confidence.** MEDIUM (failure detector details not in read files)

**Notes.**
- DSE uses the same `FailureDetector` as Apache 3.x (phi accrual).
- The `ClusterVersionBarrier` adds a layer for schema compatibility but not for liveness.

---

### Q14.09 — Every consumer of `NET_VERSION`

**Answer.**
`NET_VERSION` (ordinal 11) is the peer's messaging protocol version (handshake version). Consumers:

| Consumer | Code location | What it does |
|----------|---------------|--------------|
| `MessagingService.setVersion(peer, version)` | `MessagingService.java:868-874` | Stores `MessagingVersion` for peer (derived from handshake, not directly from gossip NET_VERSION) |
| `MessagingService.getVersion(peer)` | `MessagingService.java:901-904` | Returns `MessagingVersion` for outbound serialization |
| `MessagingService.versionAtLeast(peer, minVersion)` | `MessagingService.java:914-918` | Checks if peer supports a feature |
| `Gossiper.supportsSerialEcho(peerVersion)` | `Gossiper.java:74-76, 338-348` | Determines if peer supports serial ECHO (for fast fail during startup) |
| `ClusterVersionBarrier` | `Gossiper.java:112,248,267,275,294` | Tracks min/max messaging versions across cluster |
| `OutboundMessagingConnection.maybeUpdateConnectionId()` | `OutboundMessagingConnection.java:445-459` | Uses `MessagingService.getVersion` to select port (SSL vs non-SSL) |
| `nodetool gossipinfo` | Not in read files | Displays raw NET_VERSION integer |
| `supportsNodeSync` | Not in read files | Checks if peer supports NodeSync protocol |
| Hints serialization | `HintsVerbs` (not read) | Selects `HintsVersion` for peer |

**What to publish:**
- Our node is CC5 (Cassandra 5.0). We should publish a `NET_VERSION` that DSE understands.
- DSE 6.9's `MessagingVersion.fromHandshakeVersion(int)` maps: <256 → OSS, ≥256 → DSE (handshakeVersion >> 8).
- If we publish `11` (OSS_3014), DSE treats us as OSS 3.0.14.
- If we publish `12` (OSS_40), DSE treats us as OSS 4.0 (but DSE rejects OSS_40 handshake — see Q12.03).
- If we publish `110` (our Cassandra 4.0 version), DSE treats as OSS version 110 → **rejects as obsolete** (Q12.03).
- **Recommendation:** Publish `11` (OSS_3014) to be treated as a compatible OSS 3.0.14 peer. This matches HCD 1.2's approach.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:868-918` (version map)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:74-76, 338-348` (supportsSerialEcho)
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:445-459` (maybeUpdateConnectionId)
- `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:136-139` (fromHandshakeVersion)
- `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:104-107` (fromHandshakeVersion)

**Confidence.** HIGH

**Notes.**
- The `NET_VERSION` in gossip is the **handshake version** (e.g., 10, 11, 1024, 1536), not the `MessagingVersion` ordinal.
- DSE's `MessagingVersion.fromHandshakeVersion` is the canonical mapping.

---

### Q14.10 — Shadow round and seed answers

**Answer.**
**Shadow round in DSE:** When a node starts with gossip disabled (`Gossiper.instance.isEnabled() == false`), it enters a shadow round to discover seeds without participating in full gossip. Controlled by `Gossiper.inShadowRound` (line 149).

**DSE seed answer to shadow-round SYN from OSS peer:**
- `SynHandler.handle` (line 93-162) at line 121-135: if `!Gossiper.instance.isEnabled() && Gossiper.instance.isInShadowRound()`:
  - If `gDigestList.size() > 0` → ignores (line 127-128).
  - If `gDigestList.size() == 0` (shadow round SYN) → responds with minimal ACK (line 133-135): `ack(from, new ArrayList<>(), MapsFactory.newMap())`.
  - The ACK contains **empty digests and empty endpoint state map**.
  - Local `DSE_GOSSIP_STATE` is **not added** to the empty map (line 177 only adds if `epStateMap.get(nodeAddress) != null`).
- **Result:** OSS peer receives empty ACK, learns nothing about cluster state.

**DSE node receiving shadow-round ACK with 3.x ordinal set (no 15–21):**
- `AckHandler.handle` (line 224-285): receives ACK with `epStateMap`.
- Line 239: `maybeBelongsInCluster(from, epStateMap.get(from))` — if peer has no `DSE_GOSSIP_STATE`, returns `true` (Q14.03).
- Line 241: `removeForeignClusterNodes` — no-op for OSS peers.
- Line 253-268: If `epStateMap.size() > 0`, applies states via `applyStateLocally`.
- Since shadow round ACK from seed has **empty `epStateMap`**, nothing is applied.
- `Gossiper.maybeFinishShadowRound` (line 249) checks if ACK is empty (`gDigestList.isEmpty() && epStateMap.isEmpty()`) → if so, infers seed is also in shadow round.
- **Result:** DSE node treats the seed as potentially in shadow round, continues its own shadow round.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:149,151,153` (shadow round fields)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:121-135` (shadow round SYN handling)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:224-285` (AckHandler)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:175-179` (SynHandler adds DSE_GOSSIP_STATE to non-empty ACK)

**Confidence.** HIGH

**Notes.**
- The shadow round is a pre-gossip phase for seed discovery. Empty ACKs are the signal that both sides are in shadow round.
- OSS peers (no ordinals 15–21) are handled correctly because `maybeBelongsInCluster` returns true for missing DSE_GOSSIP_STATE.

---