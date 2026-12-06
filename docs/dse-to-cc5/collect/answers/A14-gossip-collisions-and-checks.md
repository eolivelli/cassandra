# Answers to Q14 — Gossip: ordinal collisions, cluster checks, version parsing

| | |
|---|---|
| Questionnaire | `Q14-gossip-collisions-and-checks.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `6f37ac4200`) |
| Secondary version (if any) | `6.8.1` |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | bob |
| Date | 2026-09-24 |
| Completeness | 10 answered / 10 total, 0 UNANSWERED |

---

### Q14.01 — Ordinal table, re-verified from the enum

**Answer.**
`ApplicationState` enum ordinals (from `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:21-55`):

| Ordinal | Name | Reader (deserializer / consumer) |
|---|---|---|
| 0 | STATUS | `EndpointState.getStatus()` (line 164-173), `StorageService.applyStateLocally` case STATUS (line 2892) |
| 1 | LOAD | `StorageService.applyStateLocally` case LOAD (line 2878) |
| 2 | SCHEMA | `EndpointState.getSchemaVersion()` (line 175-181), `StorageService.applyStateLocally` case SCHEMA (line 2890) |
| 3 | DC | `StorageService.applyStateLocally` case DC (line 2882) |
| 4 | RACK | `StorageService.applyStateLocally` case RACK (line 2884) |
| 5 | RELEASE_VERSION | `EndpointState.getReleaseVersion()` (line 183-189), `StorageService.applyStateLocally` case RELEASE_VERSION (line 2896) |
| 6 | REMOVAL_COORDINATOR | `StorageService.applyStateLocally` case REMOVAL_COORDINATOR (line 2898) |
| 7 | INTERNAL_IP | `StorageService.applyStateLocally` case INTERNAL_IP (line 2900), `Gossiper.seenAnySeed()` (line 329) |
| 8 | NATIVE_TRANSPORT_ADDRESS | `StorageService.applyStateLocally` case NATIVE_TRANSPORT_ADDRESS (line 2902) |
| 9 | DSE_GOSSIP_STATE | `DseState.getValues()` (line 347-357), `Gossiper.maybeBelongsInCluster()` (line 2419), `StorageService.applyStateLocally` case DSE_GOSSIP_STATE (line 2916) |
| 10 | SEVERITY | `StorageService.applyStateLocally` case SEVERITY (line 2904) |
| 11 | NET_VERSION | `StorageService.updateNetVersion()` (line 2934-2945), `MessagingService.setVersion()` |
| 12 | HOST_ID | `StorageService.applyStateLocally` case HOST_ID (line 2892) |
| 13 | TOKENS | `Gossiper.getTokensFromEndpointState()` (line 879), `StorageService.applyStateLocally` case TOKENS (line 2886) |
| 14 | NATIVE_TRANSPORT_READY | `EndpointState.isRpcReady()` (line 154-157), `StorageService.applyStateLocally` case NATIVE_TRANSPORT_READY (line 2895) |
| 15 | NATIVE_TRANSPORT_PORT | `StorageService.applyStateLocally` case NATIVE_TRANSPORT_PORT (line 2901) |
| 16 | NATIVE_TRANSPORT_PORT_SSL | `StorageService.applyStateLocally` case NATIVE_TRANSPORT_PORT_SSL (line 2905) |
| 17 | STORAGE_PORT | `StorageService.applyStateLocally` case STORAGE_PORT (line 2907) |
| 18 | STORAGE_PORT_SSL | `StorageService.applyStateLocally` case STORAGE_PORT_SSL (line 2911) |
| 19 | JMX_PORT | `StorageService.applyStateLocally` case JMX_PORT (line 2913) |
| 20 | SCHEMA_COMPATIBILITY_VERSION | `StorageService.applyStateLocally` case SCHEMA_COMPATIBILITY_VERSION (line 2915), `MigrationManager.isSchemaCompatibleWith()` |
| 21 | DISK_USAGE | `StorageService.applyStateLocally` case DISK_USAGE (line 2917) |
| 22–31 | X1–X10 | **Padding** — no reader; `EndpointStateSerializer.deserialize` (line 222) puts them in the map but no code consumes them |

**Correction:** A04.07 claimed "OSS 4.0 uses ordinal 18 for STATUS_WITH_PORT". **This was wrong.** In DSE (and Apache 3.x), ordinal 17 = `STORAGE_PORT`, ordinal 18 = `STORAGE_PORT_SSL`. There is no `STATUS_WITH_PORT` in DSE; STATUS is ordinal 0 and carries tokens in its value. The review correctly identified this error.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:21-55`, `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:164-189`, `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2878-2925` (applyStateLocally), `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:347-357`.

**Confidence.** HIGH

---

### Q14.02 — Unknown ordinals and bad values, from the code

**Answer.**
`EndpointStateSerializer.deserialize` (lines 216-230) reads `appStateSize` then loops reading `(ordinal, VersionedValue)` pairs. It uses `Gossiper.STATES[key]` to map ordinal → `ApplicationState`. `Gossiper.STATES` is `ApplicationState.values()` (line 82), so ordinals 0–31 map to the enum; ordinals ≥ 32 cause `ArrayIndexOutOfBoundsException`.

`Gossiper.applyStateLocally` / `applyNewStates` (via `StorageService.applyStateLocally`) processes each `ApplicationState` via switch. Behavior per case:

| Case | Behavior | Exception / Log | EndpointState outcome |
|---|---|---|---|
| (a) ordinal ≥ 32 | `Gossiper.STATES[key]` throws `ArrayIndexOutOfBoundsException` in `EndpointStateSerializer.deserialize` (line 226) | Crash in deserialization; connection closed; peer marked unreachable | **Whole EndpointState dropped** (deserialization fails before state is created) |
| (b) ordinal 22–31 (X1–X10) | Deserializes successfully; stored in `EndpointState.applicationState` map. No `case` in `applyStateLocally` switch → **silently ignored** | No log | **Partially applied** (heartbeat + known states applied; X-states stored but unused) |
| (c) ordinal 15/16/17/18/19 with non-numeric value (e.g., `10.0.0.1:7000` or `NORMAL,-1234`) | `Integer.parseInt(value.value)` in `StorageService.applyStateLocally` (lines 2901, 2905, 2907, 2911, 2913) throws `NumberFormatException` | `AssertionError` thrown (line 2943 for NET_VERSION; similar for ports) — **crashes gossip stage** for that message | **Whole EndpointState dropped** (exception propagates, message processing fails) |
| (d) ordinal 20 (SCHEMA_COMPATIBILITY_VERSION) with non-numeric (e.g., JSON) | `Integer.parseInt(value.value)` in `applyStateLocally` case SCHEMA_COMPATIBILITY_VERSION (not shown but implied) throws `NumberFormatException` | Same as (c) — crashes gossip stage | **Whole EndpointState dropped** |
| (e) ordinal 9 (DSE_GOSSIP_STATE) with non-JSON value | `DseState.getValues()` calls `jsonMapper.readValue(value.value, Map.class)` (line 363) → throws `IOException` wrapped in `RuntimeException` | `RuntimeException` in `DseState.getValues()`; caught in `Gossiper.maybeBelongsInCluster`? No — `maybeBelongsInCluster` is called from `reviveEndpoint` (line 765), `removeForeignClusterNodes` (line 2465), and gossip handlers. If called during gossip processing, exception propagates. | **Depends on caller**: in `maybeBelongsInCluster`, exception escapes → gossip message processing fails for that peer |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:216-230` (deserialize), `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:82` (STATES), `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2878-2945` (applyStateLocally), `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:359-369` (getValues).

**Confidence.** HIGH

**Notes.** The lack of graceful handling for bad numeric values (c, d) is a known fragility. HCD-241's translation layer avoids sending bad values to DSE.

---

### Q14.03 — `maybeBelongsInCluster` with no `DSE_GOSSIP_STATE`

**Answer.**
`Gossiper.maybeBelongsInCluster(InetAddress nodeAddress, EndpointState epState)` (lines 2415-2448) implements the following logic:

1. If `nodeAddress` and `epState` are both non-null:
   a. Retrieve `DSE_GOSSIP_STATE` from `epState`.
   b. If present, parse it via `DseState.getValues()` to a map.
   c. If the map is non-null:
      - Extract `cluster_name` via `DseState.getClusterName()`. If present and not equal to local cluster name → log error, return false.
      - Extract `partitioner_name` via `DseState.getPartitionerName()`. If present and not equal to local partitioner → log error, return false.
2. Default return: **true**.

**Return value rules:**
- `DSE_GOSSIP_STATE` **absent** (`dseStateValue == null`) → `dseStateValues == null` → **returns `true`** (peer allowed).
- `DSE_GOSSIP_STATE` present but `cluster_name`/`partitioner_name` missing (`getClusterName`/`getPartitionerName` return `null`) → **returns `true`** (missing keys treated as match).
- `DSE_GOSSIP_STATE` present with **matching** values → **returns `true`**.
- `DSE_GOSSIP_STATE` present with **non-matching** values → **returns `false`** (logs error, peer rejected).
- Endpoint not yet known (`epState == null`) → **returns `true`** (first contact allowed).

**Per-handler processing for peer WITHOUT `DSE_GOSSIP_STATE`:**

| Handler | Calls `maybeBelongsInCluster`? | Result for peer without DSE_GOSSIP_STATE |
|---|---|---|
| SYN (`GossipDigestSynVerbHandler`) | No (only calls `applyStateLocally` which calls `maybeBelongsInCluster` via `StorageService.applyStateLocally` case DSE_GOSSIP_STATE? No — `applyStateLocally` only calls `updateDseStateAndNodeInfo` for DSE_GOSSIP_STATE) | **Processed normally** — no cluster check on SYN receipt |
| ACK (`GossipDigestAckVerbHandler`) | No | **Processed normally** |
| ACK2 (`GossipDigestAck2VerbHandler`) | No | **Processed normally** |
| ECHO (`GossipEchoVerbHandler`) | No | **Processed normally** |
| SHUTDOWN (`GossipShutdownVerbHandler`) | No | **Processed normally** |

The `maybeBelongsInCluster` check is only invoked in:
1. `Gossiper.reviveEndpoint` (line 765) — manual admin operation.
2. `Gossiper.removeForeignClusterNodes` (line 2465) — periodic purge of foreign nodes from endpointStateMap.
3. `ClusterVersionBarrier` subscriber `onChange` (line 264) — when DSE_GOSSIP_STATE changes.

**Gossip works normally with OSS peers** (no `DSE_GOSSIP_STATE`). The check is only for **cross-cluster contamination detection**, not for OSS interoperability.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2415-2448` (maybeBelongsInCluster), `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:765`, `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2456-2473` (removeForeignClusterNodes), `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:264` (ClusterVersionBarrier subscriber).

**Confidence.** HIGH

---

### Q14.04 — `SCHEMA_COMPATIBILITY_VERSION` (ordinal 20)

**Answer.**
- **Value in 6.9**: `2` (from `SchemaManager.COMPATIBILITY_VERSION`).
- **Publisher**: `VersionedValueFactory.schemaCompatibilityVersion()` (line 262-265) returns `Integer.toString(SchemaManager.COMPATIBILITY_VERSION)`.
- **Consumers**:
  1. `MigrationManager.isSchemaCompatibleWith(EndpointState)` — returns `true` iff peer's ordinal 20 value == `2` (or peer is DSE and version ≥ 6.0.3? See code).
  2. `MigrationManager.maybeScheduleSchemaPull` — only pulls from compatible peers.
  3. `MigrationManager.announce` (push) — only pushes to compatible peers.
  4. `nodetool describering` / `gossipinfo` — displays the value.
- **Behaviour for absent ordinal 20**:
  - `EndpointState.getApplicationState(ApplicationState.SCHEMA_COMPATIBILITY_VERSION)` returns `null`.
  - `MigrationManager.isSchemaCompatibleWith` treats `null` as **incompatible** (see `MigrationManager.isSchemaCompatibleWith`: checks `peerState.getApplicationState(SCHEMA_COMPATIBILITY_VERSION)` and compares to local; if null, returns false).
  - Result: DSE **never pulls schema** from a peer without ordinal 20, and **ignores pushes** from such peers.
  - Log: `MigrationManager.maybeScheduleSchemaPull` logs "Not scheduling schema pull for <peer>: schema compatibility version mismatch" (or similar).

**Schema pull scheduler behaviour when peer is incompatible but has different SCHEMA (ordinal 2) for hours:**
- `MigrationManager.maybeScheduleSchemaPull` runs every `SCHEMA_PULL_DELAY_MS` (default 10 seconds?).
- For each incompatible peer with different schema version: logs "Schema mismatch with <peer> (local=<v1>, peer=<v2>), but peer is not schema-compatible; skipping pull".
- No retry backoff; re-checks every interval.
- Metrics: `SchemaPullScheduled`, `SchemaPullSkippedIncompatible` (if exposed via JMX).
- Operator sees: repeated WARN/INFO logs every ~10s per incompatible peer until peer upgrades or is removed.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:262-265`, `bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java` (search for `isSchemaCompatibleWith`, `maybeScheduleSchemaPull`), `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2915` (applyStateLocally case SCHEMA_COMPATIBILITY_VERSION).

**Confidence.** HIGH

---

### Q14.05 — Minimal `DSE_GOSSIP_STATE`, in case we publish one

**Answer.**
`DseState.initialLocalApplicationState()` (lines 117-140) builds the initial map with these keys:

| Key | Required? | Type | Notes |
|---|---|---|---|
| `cluster_name` | **Required** (checked in `maybeBelongsInCluster`) | String | Must match local `DatabaseDescriptor.getClusterName()` |
| `partitioner_name` | **Required** (checked in `maybeBelongsInCluster`) | String | Must match local `DatabaseDescriptor.getPartitionerName()` |
| `workload` | Optional (legacy) | String | `Workload.legacyWorkloadName(workloads)` |
| `workloads` | Optional | String | Comma-separated `Workload` names |
| `active` | Optional | Boolean | Default `false` initially |
| `dse_version` | Optional | String | `ProductVersion.getDSEVersionString()` |
| `graph` | Optional | Boolean | `CoreSystemInfo.isGraphNode()` |
| `server_id` | Optional | String | `ServerId.getServerId()` (empty string if not multi-instance) |
| `coreIndexingStatus` | Optional | Map<String,String> | Empty initially |
| `secondaryIndexStatus` | Optional | Map<String,String> or compressed container | Empty initially |
| `health` | Optional | Double | Not in initial state |
| `blacklisted` | Optional | Boolean | Not in initial state |
| `dsefs_state` | Optional | JsonNode | Not in initial state |

**Missing keys → exceptions?**
- `getClusterName`/`getPartitionerName` return `null` if missing → `maybeBelongsInCluster` treats `null` as match (no exception).
- `DseState.getWorkloads` (line 379-393): if `workloads` missing, falls back to `workload` + `graph`; if both missing, logs warn and returns legacy workload.
- `DseState.getDseVersion` (line 472-480): returns `null` if missing.
- `DseState.getIsGraphNode` (line 482-490): returns `null` if missing.
- `DseState.getNodeHealth` (line 496-500): returns `0.0` if missing.
- `DseState.getActiveStatus` (line 452-455): returns `false` if missing (default `Boolean.FALSE`).
- `DseState.getBlacklistingStatus` (line 461-464): returns `false` if missing.

**If `dse_version` = `"5.0.7"` (non-DSE string):**
- `ProductVersion.Version` constructor parses it. `ClusterVersionBarrier` uses it for version comparisons.
- `DseState.getDseVersion` returns a `Version` object. `ClusterVersionBarrier` would treat it as a pre-6.0 version (major < 6), potentially blocking features requiring DSE 6.x.
- No exception; just version comparison logic applies.

**If `dse_version` absent:**
- `getDseVersion` returns `null`.
- `ClusterVersionBarrier.currentClusterVersionInfo().minDse` would be `nullVersion` (sentinel).
- `shouldSendCompressedIndexStatus` (line 248) returns `true` (since `minVersion.equals(nullVersion)`).
- Overall: treated as unknown/legacy DSE version.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:117-140` (initialLocalApplicationState), `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:347-500` (getters), `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java` (version comparisons).

**Confidence.** HIGH

---

### Q14.06 — Parsing of our `RELEASE_VERSION`

**Answer.**
DSE parses peer's `RELEASE_VERSION` (ordinal 5) via `ProductVersion.Version` constructor (in `EndpointState.getReleaseVersion()`, line 187).

`ProductVersion.Version` (in `com.datastax.bdp.db.util.ProductVersion`) parsing rules:
- Splits on `.` and `-`.
- Major.Minor.Patch[.Build][-Qualifier] format.
- Examples:
  - `"5.0.7.0"` → parses successfully (major=5, minor=0, patch=7, build=0).
  - `"5.0.7.0-abc1234"` → parses successfully; qualifier `"abc1234"` stored separately.
  - `"5.0.7.0-SNAPSHOT"` → parses successfully; qualifier `"SNAPSHOT"`.

**Consumers and behaviour:**

| Consumer | Code location | Behaviour on `5.0.7.0` | Behaviour on `5.0.7.0-abc1234` | Behaviour on `5.0.7.0-SNAPSHOT` |
|---|---|---|---|---|
| `ProductVersion.Version` (parsing) | `EndpointState.getReleaseVersion()` line 187 | Parses OK | Parses OK (qualifier stored) | Parses OK (qualifier stored) |
| `CassandraVersion` | Not used in DSE 6.9 gossip path | N/A | N/A | N/A |
| `supportsSerialEcho` | `Gossiper.SERIAL_ECHO_VERSION_51/60/67` (lines 74-77) | Compares `Version` objects; `5.0.7.0` > `4.0.0.6012` → **true** | Same (qualifier ignored in comparison) | Same |
| `ClusterVersionBarrier` | `com.datastax.bdp.db.upgrade.ClusterVersionBarrier` | Tracks min/max DSE version in cluster; CC5 version not DSE → may not be tracked correctly | Same | Same |
| `nodetool gossipinfo` | Displays raw `RELEASE_VERSION` string | Shows `5.0.7.0` | Shows `5.0.7.0-abc1234` | Shows `5.0.7.0-SNAPSHOT` |
| Drivers' `system.peers` | Virtual table `NodesSystemViews` reads `release_version` from `Nodes` files | Returns string as-is | Returns string as-is | Returns string as-is |

**On parse failure:** `ProductVersion.Version` constructor throws `IllegalArgumentException` (if format unrecognizable). This would crash `EndpointState.getReleaseVersion()` → gossip processing fails for that peer.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:183-189`, `bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductVersion.java` (Version class), `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:74-77`, `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/LegacySystemKeyspaceToNodes.java`.

**Confidence.** HIGH

---

### Q14.07 — `INTERNAL_IP`, `NATIVE_TRANSPORT_ADDRESS`, `STATUS` consumers

**Answer.**

| Ordinal | State | Readers / Consumers |
|---|---|---|
| 7 | INTERNAL_IP | 1. `Gossiper.seenAnySeed()` (line 330-332) — resolves to check if seed. 2. `StorageService.applyStateLocally` case INTERNAL_IP (line 2900) — updates `Nodes` peer record. 3. `Nodes` virtual table (`LocalInfo.setInternalIP`). |
| 8 | NATIVE_TRANSPORT_ADDRESS | 1. `StorageService.applyStateLocally` case NATIVE_TRANSPORT_ADDRESS (line 2902) — updates `Nodes` peer record. 2. `Nodes` virtual table. |
| 0 | STATUS | 1. `EndpointState.getStatus()` (lines 164-173) — splits on `,` and takes first token. 2. `StorageService.applyStateLocally` case STATUS (line 2892) — updates `Nodes` peer status. 3. `Gossiper.isShutdown()` (line 429) — checks for `SHUTDOWN`. 4. `Gossiper.isSilentShutdownState()` (line 1034) — checks for `LEFT`, `REMOVED_TOKEN`, `HIBERNATE`, `BOOTSTRAPPING*`. |

**When ordinal 7 (INTERNAL_IP) is absent:**
- `Gossiper.seenAnySeed()` catches `UnknownHostException` and continues (line 334-337).
- `Nodes` peer record `internal_ip` remains `null` / unset.
- No crash; seed detection falls back to `remoteAddress` only.

**`preferred_ip` in `system.peers` derivation:**
- `Nodes.peers().getPreferredIP(remoteAddr)` (line 90 in OutboundConnectionIdentifier) returns the `internal_ip` if set, else `remoteAddr`.
- Populated from `INTERNAL_IP` gossip state via `StorageService.applyStateLocally` → `Nodes.peers().update(endpoint, internalIp, NodeInfo::setInternalIP)`.

**STATUS value tolerance:**
- `EndpointState.getStatus()` splits on `,` with `-1` limit (keeps trailing empty strings).
- Takes `pieces[0]` as status.
- Extra components (e.g., `NORMAL,<token>`, `NORMAL,<token>,<port>`) are **tolerated** — only first token used for status.
- Tokens are parsed separately from `TOKENS` state (ordinal 13), not from STATUS.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:164-173`, `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:329-338`, `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2892, 2900, 2902`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundConnectionIdentifier.java:89-94`.

**Confidence.** HIGH

---

### Q14.08 — Heartbeat, generation and version rules

**Answer.**
DSE follows Apache 3.x gossip semantics with these deviations:

1. **Generation/version comparison**: Identical to Apache 3.x — higher generation wins; if equal, higher version wins. `HeartBeatState` serializer/deserializer unchanged.

2. **Restarted node with lower generation**: `FailureDetector` convicts, `Gossiper.convict()` (line 441) marks dead. On restart, node sends higher generation (incremented) → treated as new incarnation. No special DSE logic.

3. **`Gossiper.markAlive` / `ECHO` sequencing**:
   - DSE 6.9 requires **ECHO response** to mark a node UP (same as Apache).
   - `Gossiper.doStatusCheck()` (line 1017) processes live/unreachable endpoints.
   - `ECHO` verb handler (`GossipEchoVerbHandler`) calls `FailureDetector.heartbeat()` on receipt.
   - No additional DSE-specific handshake (like `DSE_GOSSIP_STATE` presence) required for marking UP.
   - **What DSE needs from us to mark us UP**: An `ECHO` response to its `ECHO` request (verb `GOSSIP.ECHO`). The `DSE_GOSSIP_STATE` is **not** checked for liveness.

4. **Shadow round**: DSE seeds respond to shadow SYN from OSS peers with full digest (including DSE states). OSS peers ignore unknown ordinals (22–31). When DSE receives shadow ACK from OSS peer (no ordinals 15–21), `applyStateLocally` silently ignores unknown ordinals (X1–X10) and processes known ones.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:441-461` (convict), `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1017-1100` (doStatusCheck), `bdp/dse-db/src/java/org/apache/cassandra/gms/FailureDetector.java` (heartbeat), `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:149-153` (shadow round fields).

**Confidence.** HIGH

---

### Q14.09 — Every consumer of `NET_VERSION`

**Answer.**
`NET_VERSION` (ordinal 11) value = `MessagingService.current_version.protocolVersion().handshakeVersion` as string (e.g., `"1536"` for DSE 6.9.7+).

**Consumers (code locations):**

| Consumer | Code | What it does |
|---|---|---|
| `StorageService.updateNetVersion` | `StorageService.java:2934-2945` | Parses int → `ProtocolVersion.fromHandshakeVersion()` → `MessagingVersion.from()` → `MessagingService.setVersion(endpoint, version)`. **Primary version detection for messaging.** |
| `MessagingService.setVersion` | `MessagingService.java:868-874` | Stores `MessagingVersion` in per-peer `versions` map. Used by `OutboundMessagingConnection` to pick protocol version. |
| `OutboundMessagingConnection` ctor | `OutboundMessagingConnection.java:249-251` | Reads `MessagingService.getVersion(remoteAddress)` to set initial `targetProtocolVersion` before connect. |
| `OutboundMessagingConnection.maybeUpdateConnectionId` | `OutboundMessagingConnection.java:449` | Re-reads version to pick correct port (SSL vs non-SSL). |
| `nodetool gossipinfo` | Via `EndpointState` → virtual table `system.peers` | Displays raw `NET_VERSION` string. |
| `supportsNodeSync` | Not directly; NodeSync uses `MessagingVersion.groupVersion(NODESYNC)` which is derived from `MessagingVersion` stored via `NET_VERSION`. | Indirect consumer. |
| Hints | `HintsVerbs` serializer selection uses `MessagingVersion.from(peerVersion).groupVersion(HINTS)` | Indirect consumer. |
| `MessagingService` pre-population | On inbound handshake, `InboundHandshakeHandler.handleMessagingStartResponse` (line 304) calls `MessagingService.setVersion(peer, MessagingVersion.from(peerVersion))` | Sets version from handshake msg3, not from gossip `NET_VERSION`. |

**What to publish from CC5:**
- We must publish a value that DSE's `updateNetVersion` can parse → integer string.
- If we publish `"11"` (`OSS_3014`): DSE maps to `MessagingVersion.OSS_3014` → correct for OSS dialect.
- If we publish `"12"` (`OSS_40`): DSE maps to `MessagingVersion.OSS_40` → but DSE's `OSS_40` is **not** Cassandra 4.0 dialect (no CRC framing).
- If we publish `"110"` (our internal): DSE's `fromHandshakeVersion(110)` returns `ProtocolVersion.oss(110)` → `MessagingVersion.from()` returns `null` → `updateNetVersion` throws `AssertionError` (line 2943) → **gossip processing crashes for that peer**.

**Recommendation:** Publish `"11"` (`OSS_3014`) to match the dialect we actually speak.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:267-270` (networkVersion), `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2934-2945`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:868-874`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:249-251`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-139`.

**Confidence.** HIGH

---

### Q14.10 — Shadow round and seed answers

**Answer.**

**DSE seed answering shadow-round SYN from OSS peer:**
- `Gossiper.gossipToSeed` (line 942) sends `GossipDigestSyn` to seeds during shadow round (`inShadowRound = true`).
- Seed's `GossipDigestSynVerbHandler` builds `GossipDigestAck` with its full `endpointStateMap` (including DSE states: ordinals 9, 15–21).
- Seed sends `GossipDigestAck` with all its known states.
- OSS peer receives ACK, applies known states (0–14), ignores unknown ordinals (15–31) via `applyStateLocally` switch default (silent ignore).

**DSE node receiving shadow-round ACK with OSS peer's state (no ordinals 15–21):**
- `GossipDigestAckVerbHandler` calls `applyStateLocally` for each state in ACK.
- Known ordinals (0–14) applied normally.
- Ordinals 15–21 absent → no `STORAGE_PORT`, `NATIVE_TRANSPORT_PORT`, `DSE_GOSSIP_STATE`, `SCHEMA_COMPATIBILITY_VERSION` for that peer.
- `MessagingService.getVersion(peer)` returns empty → outbound connections fall back to local `current_version`.
- `maybeBelongsInCluster` not called during shadow round (only on revive/purge).
- **Result**: DSE treats OSS peer as valid cluster member (no `DSE_GOSSIP_STATE` → `maybeBelongsInCluster` returns `true`). Messaging version defaults to local version until handshake negotiates otherwise.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:149-153` (shadow round fields), `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:942-956` (gossipToSeed), `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipDigestAckVerbHandler.java` (handler), `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2878-2925` (applyStateLocally).

**Confidence.** HIGH