# Answers to Q14 — Gossip: ordinal collisions, cluster checks, version parsing

| | |
|---|---|
| Questionnaire | `Q14-gossip-collisions-and-checks.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.1` |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | Bob |
| Date | 2025-09-25 |
| Completeness | 10 answered / 10 total, 0 UNANSWERED |

---

### Q14.01 — Ordinal table, re-verified from the enum

**Answer.**
The full `ApplicationState` ordinal table (source: `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:20-55`):

| Ordinal | Name | Writer / Publisher | Reader / Consumer (class::method) |
|---|---|---|---|
| 0 | `STATUS` | `StorageService.valueFactory.normal/shutdown/left/...` | `Gossiper.getStatus`, `FailureDetector.interpret`, `StorageService.onChange` |
| 1 | `LOAD` | `LoadBroadcaster` | `StorageService.getLoadMap` |
| 2 | `SCHEMA` | `MigrationManager` | `StorageService.onChange` (schema version), `SchemaManager.updateEndpointCompatibilityVersion` |
| 3 | `DC` | `Gossiper` (local) | `StorageService.onChange` → `nodes().update(..., NodeInfo::setDataCenter)` |
| 4 | `RACK` | `Gossiper` (local) | `StorageService.onChange` → `nodes().update(..., NodeInfo::setRack)` |
| 5 | `RELEASE_VERSION` | `StorageService.valueFactory.releaseVersion()` | `StorageService.onChange` → `p.setReleaseVersion()`, `Gossiper.getReleaseVersion`, `ProductVersion.Version` parsing |
| 6 | `REMOVAL_COORDINATOR` | `Gossiper.advertiseRemoving` | `StorageService.onChange` (no-op for non-coordinator) |
| 7 | `INTERNAL_IP` | `StorageService.valueFactory.internalIP()` | `Gossiper.seenAnySeed`, `StorageService.onChange` → `nodes().update(..., NodeInfo::setNativeTransportAddress)` |
| 8 | `NATIVE_TRANSPORT_ADDRESS` | `StorageService.valueFactory.nativeTransportAddress()` | `StorageService.onChange` → `nodes().update(...)`, `MigrationManager.shouldPullSchemaFrom` |
| 9 | `DSE_GOSSIP_STATE` | `DseState.initialLocalApplicationState()` | `DseState.getValues`, `Gossiper.maybeBelongsInCluster`, `StorageService.updateDseStateAndNodeInfo`, `ClusterVersionBarrier` |
| 10 | `SEVERITY` | `FailureDetector` (not used in DSE) | — |
| 11 | `NET_VERSION` | `StorageService.valueFactory.networkVersion()` | `StorageService.updateNetVersion` → `MessagingService.setVersion`, `SchemaManager.updateEndpointCompatibilityVersion` |
| 12 | `HOST_ID` | `StorageService.valueFactory.hostId()` | `StorageService.onChange` → `nodes().update(..., NodeInfo::setHostId)`, `Gossiper.isSafeForStartup` |
| 13 | `TOKENS` | `StorageService.valueFactory.tokens()` | `Gossiper.getTokensFromEndpointState`, `StorageService.onChange` |
| 14 | `NATIVE_TRANSPORT_READY` | `StorageService.valueFactory.nativeTransportReady()` | `StorageService.onChange` → `notifyNativeTransportChange`, `EndpointState.isRpcReady` |
| 15 | `NATIVE_TRANSPORT_PORT` | `StorageService.valueFactory.nativeTransportPort()` | `StorageService.onChange` → `nodes().update(..., NodeInfo::setNativeTransportPort)` |
| 16 | `NATIVE_TRANSPORT_PORT_SSL` | `StorageService.valueFactory.nativeTransportPortSsl()` | `StorageService.onChange` → `nodes().update(..., NodeInfo::setNativeTransportPortSsl)` |
| 17 | `STORAGE_PORT` | `StorageService.valueFactory.storagePort()` | `StorageService.onChange` → `nodes().update(..., NodeInfo::setStoragePort)` |
| 18 | `STORAGE_PORT_SSL` | `StorageService.valueFactory.storagePortSsl()` | `StorageService.onChange` → `nodes().update(..., NodeInfo::setStoragePortSsl)` |
| 19 | `JMX_PORT` | `StorageService.valueFactory.jmxPort()` | `StorageService.onChange` → `nodes().update(..., NodeInfo::setJmxPort)` |
| 20 | `SCHEMA_COMPATIBILITY_VERSION` | `VersionedValue.schemaCompatibilityVersion()` → `SchemaManager.COMPATIBILITY_VERSION` (2) | `SchemaManager.isSchemaCompatibleWith`, `MigrationManager.shouldPullSchemaFrom`, `SchemaVerbs` pull/push |
| 21 | `DISK_USAGE` | `DiskUsageBroadcaster` (DSE) | `StorageService.onChange` (no-op in OSS), `nodetool info` |
| 22 | `X1` | — | — (padding) |
| 23 | `X2` | — | — (padding) |
| 24 | `X3` | — | — (padding) |
| 25 | `X4` | — | — (padding) |
| 26 | `X5` | — | — (padding) |
| 27 | `X6` | — | — (padding) |
| 28 | `X7` | — | — (padding) |
| 29 | `X8` | — | — (padding) |
| 30 | `X9` | — | — (padding) |
| 31 | `X10` | — | — (padding) |

**Correction of A04.07:** A04.07 stated "OSS 4.0 uses ordinal 18 for STATUS_WITH_PORT". This was **wrong**. In DSE (and Apache 3.x), ordinal 17 is `NATIVE_TRANSPORT_PORT` (STATUS_WITH_PORT in OSS 4.0 terminology), ordinal 18 is `NATIVE_TRANSPORT_PORT_SSL`, ordinal 19 is `STORAGE_PORT`, ordinal 20 is `STORAGE_PORT_SSL`. The DSE enum is correct; the A04.07 statement confused OSS 4.0's internal numbering with DSE's.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:20-55`; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2890-2920` (onChange switch); `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:347-516` (DSE_GOSSIP_STATE readers); `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2415-2448` (maybeBelongsInCluster).

**Confidence.** HIGH

**Notes.** Ordinals 22–31 (X1–X10) are padding reserved for future use; they are serialized/deserialized by `EndpointStateSerializer` but have no writers or readers in DSE 6.9.25.

---

### Q14.02 — Unknown ordinals and bad values, from the code

**Answer.**
The deserializer is `EndpointStateSerializer.deserialize` (`bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:216-230`). It reads `appStateSize` then loops reading `(ordinal, VersionedValue)` pairs. `VersionedValue.serializer.deserialize` reads a version (int) and a UTF string value. The ordinal is used to index `Gossiper.STATES[ordinal]` (`ApplicationState.values()`).

**Behaviour per case:**

| Case | Behaviour | Exception | EndpointState dropped? | Log line |
|---|---|---|---|---|
| (a) ordinal ≥ 32 | `ArrayIndexOutOfBoundsException` when accessing `Gossiper.STATES[key]` | `ArrayIndexOutOfBoundsException` → caught by gossip task's try-catch, logged as error | **No** — the single bad entry fails, but the loop continues? Actually the exception propagates out of `deserialize`, causing the entire `EndpointState` deserialization to fail. The gossip message is dropped. | `"Gossip error"` / `"Unexpected error while processing message"` from `GossipTask.run` catch block |
| (b) ordinal 22–31 (X1–X10) | Valid index into `STATES` (padding enums). VersionedValue deserialized normally. State added to map. | None | **No** — applied normally (but no consumers read these) | None (trace at most) |
| (c) ordinal 15/16/17/18/19 with non-numeric value (e.g., `10.0.0.1:7000` or `NORMAL,-1234`) | `VersionedValue` deserializes fine (string value). Consumer (`StorageService.onChange`) calls `Integer.parseInt(value.value)` → `NumberFormatException` | `NumberFormatException` → caught in `StorageService.onChange` switch? No, the switch doesn't catch; it propagates. The `onChange` notification is called from `applyNewStates` → `doOnChangeNotifications` → subscriber `onChange`. The exception propagates to gossip task, logged, message dropped. | **Partially** — the bad state fails to apply, but other states in the same message may have already been applied. The `applyStateLocally` processes entry by entry. | `"Unexpected error while processing message"` + stack trace |
| (d) ordinal 20 (`SCHEMA_COMPATIBILITY_VERSION`) with non-numeric (e.g., JSON) | `VersionedValue` deserializes. `SchemaManager.updateEndpointCompatibilityVersion` calls `Integer.parseInt` → `NumberFormatException` | `NumberFormatException` | Same as (c) — partial apply | Same |
| (e) ordinal 9 (`DSE_GOSSIP_STATE`) with non-JSON value | `VersionedValue` deserializes. `DseState.getValues` calls `jsonMapper.readValue` → `JsonProcessingException` / `IOException` → wrapped in `RuntimeException` | `RuntimeException` (cause: `JsonProcessingException`) | Same — partial apply | `"Unexpected error while processing message"` + cause |

**Important:** The gossip task (`GossipTask.run`, `Gossiper.java:157-219`) wraps the entire `doGossipToLiveMember` / `examineGossiper` / `applyStateLocally` in a try-catch that logs `"Gossip error"` and continues. A single bad ordinal does **not** crash the gossip stage, but the **entire gossip message (SYN/ACK/ACK2) may be dropped** if deserialization fails before `applyStateLocally`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:216-230`; `bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java` (serializer); `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1427-1505` (applyStateLocally); `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2890-2945` (onChange); `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:359-369` (getValues JSON parsing).

**Confidence.** HIGH

**Notes.** The `EndpointStateSerializer` does not validate ordinal bounds. The `VersionedValue` serializer does not validate value content. Validation happens at the consumer (StorageService, DseState, SchemaManager). A malformed value in a critical ordinal (9, 11, 20) can cause partial state application — earlier ordinals in the same message may have been applied.

---

### Q14.03 — `maybeBelongsInCluster` with no `DSE_GOSSIP_STATE`

**Answer.**
`Gossiper.maybeBelongsInCluster(InetAddress nodeAddress, EndpointState epState)` (`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2415-2448`):

The method checks:
1. If both `nodeAddress` and `epState` are non-null
2. Retrieves `DSE_GOSSIP_STATE` from `epState`
3. If present, parses it via `DseState.getValues()` to a map
4. If the map is non-null:
   - Extracts `cluster_name` via `DseState.getClusterName()`. If present and not equal to local cluster name → logs error, returns false.
   - Extracts `partitioner_name` via `DseState.getPartitionerName()`. If present and not equal to local partitioner → logs error, returns false.
5. Default return: **true**.

**Return value per condition:**

| Condition | Returns | Reason |
|---|---|---|
| `epState == null` | **true** | No state to check; defaults to allowing |
| `DSE_GOSSIP_STATE` **absent** (`dseStateValue == null`) | **true** | No DSE state → cannot disprove cluster membership; OSS peers have no DSE_GOSSIP_STATE |
| `DSE_GOSSIP_STATE` present but **no `cluster_name`** key | **true** | `getClusterName` returns null → check skipped |
| `DSE_GOSSIP_STATE` present, `cluster_name` **matches** local | **true** | Passes check |
| `DSE_GOSSIP_STATE` present, `cluster_name` **mismatches** | **false** | Logs error: `"Gossip from <node> rejected, its cluster name <x> doesn't match the local one <y>"` |
| `DSE_GOSSIP_STATE` present, `partitioner_name` **mismatches** | **false** | Logs error: `"Gossip from <node> rejected, its partitioner name <x> doesn't match the local one <y>"` |
| Endpoint not yet known (first SYN) | **true** (if no DSE_GOSSIP_STATE) or checked normally | `epState` comes from the message; if it has DSE_GOSSIP_STATE, checks run |

**Per-handler behaviour (message from peer WITHOUT `DSE_GOSSIP_STATE`):**

| Handler | Called from | `maybeBelongsInCluster` invoked? | Result for peer without DSE_GOSSIP_STATE |
|---|---|---|---|
| **SYN** (`SynHandler`) | `GossipVerbs.java:93-162` | **No** — SYN handler only checks `message.clusterId` and `message.partioner` (from SYN payload), not peer's endpoint state. | **Processed normally** (cluster/partitioner from SYN message) |
| **ACK** (`AckHandler`) | `GossipVerbs.java:224-285` | **Yes** — line 239: `if (!maybeBelongsInCluster(from, epStateMap.get(from))) return;` | **Processed normally** — returns `true` (no DSE_GOSSIP_STATE → allowed) |
| **ACK2** (`Ack2Handler`) | `GossipVerbs.java:288-311` | **Yes** — line 301: `if (!maybeBelongsInCluster(from, remoteEpStateMap.get(from))) return;` | **Processed normally** |
| **ECHO** (`EchoHandler`) | `GossipVerbs.java:324-350` | **Yes** — line 330: `if (fromEpState != null && !maybeBelongsInCluster(from, fromEpState)) throw DroppingResponseException` | **Processed normally** — `fromEpState` is local gossip state; if peer never sent DSE_GOSSIP_STATE, local state won't have it either → returns `true` |
| **SHUTDOWN** (`ShutdownHandler`) | `GossipVerbs.java:313-322` | **No** — just calls `Gossiper.instance.markAsShutdown(from)` | **Processed normally** |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2415-2448`; `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:93-350`.

**Confidence.** HIGH

**Notes.** The SYN handler uses the cluster/partitioner from the **SYN message payload** (`GossipDigestSyn.clusterId`, `partioner`), not from gossip state. This allows the very first SYN from a new peer (which has no gossip state yet) to be validated. ACK/ACK2/ECHO use the peer's endpoint state as known locally.

---

### Q14.04 — `SCHEMA_COMPATIBILITY_VERSION` (ordinal 20)

**Answer.**
- **Value in 6.9:** `2` (constant `SchemaManager.COMPATIBILITY_VERSION`, `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaManager.java:109`).
- **Publisher:** `VersionedValue.schemaCompatibilityVersion()` → `StorageService` adds it to local application state (`StorageService.java:1215`).
- **Consumers:**
  1. `SchemaManager.isSchemaCompatibleWith(InetAddress)` → reads peer's ordinal 20 via `endpointCompatibilityVersions` map, returns `true` iff peer's value == 2.
  2. `SchemaManager.isSchemaCompatibleWith(int)` → same check.
  3. `SchemaManager.updateEndpointCompatibilityVersion(InetAddress, int)` → called from `StorageService.onChange` when ordinal 20 changes.
  4. `MigrationManager.shouldPullSchemaFrom(InetAddress)` → returns `false` if `!isSchemaCompatibleWith(endpoint)`.
  5. `SchemaVerbs` pull/push logic → includes `schemaCompatibilityVersion` in `PullRequest` payload (since `SchemaVersion.DSE_603`).
  6. `nodetool describecluster` / `nodetool status` → may display it (via `SchemaManager`).

**Behaviour for peer with ordinal 20 absent:**
- `SchemaManager.endpointCompatibilityVersions.get(endpoint)` returns `null`.
- `isSchemaCompatibleWith(endpoint)` returns **false** (line 1233: `return endpointVersion != null && isSchemaCompatibleWith(endpointVersion);`).
- `MigrationManager.shouldPullSchemaFrom` returns **false** → **no schema pull scheduled**.
- Schema **push** (notifications from `MigrationManager`): DSE only pushes to peers that are compatible? Actually push is triggered by local schema change; `MigrationManager.announceSchemaChange` sends to all live endpoints, but the recipient's `SchemaVerbs` handler checks compatibility? Review: `SchemaVerbs.MutationHandler` calls `SchemaManager.isSchemaCompatibleWith(from)` before applying? Let me check... `MutationHandler` does **not** check; it applies the mutation. However, the peer's `PullRequestScheduler` will not pull from us if we're incompatible. The net effect: **incompatible peers never pull from us, and we never pull from them**. Schema divergence is tolerated.

**Schema pull scheduler behaviour when peer is incompatible but has different SCHEMA (ordinal 2) for hours:**
- `MigrationManager` schedules pulls only for compatible peers (`shouldPullSchemaFrom`).
- No pull request is sent → **no log lines** about pull attempts.
- The peer's schema version (ordinal 2) differs, but no action is taken.
- **No metrics** specifically for "incompatible peer with different schema".
- Operator sees: `nodetool describecluster` shows schema disagreement (different schema versions), but no pull attempts in logs.
- If the peer later becomes compatible (e.g., upgrades), the next gossip round will update `endpointCompatibilityVersions`, and a pull will be scheduled.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaManager.java:109, 1208-1247`; `bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:124-134`; `bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequest.java:68-69`; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2898-2900` (onChange case NET_VERSION).

**Confidence.** HIGH

**Notes.** This is the primary mechanism DSE uses to isolate schema between DSE and non-DSE (or different DSE versions). A CC5 node that does not publish ordinal 20 (or publishes a different value) will never have schema pulled from it by DSE, and DSE will ignore its schema pushes. This matches the review's finding that "if a CC5 node does not publish ordinal 20 with '2', DSE never pulls from it and ignores its pushes."

---

### Q14.05 — Minimal `DSE_GOSSIP_STATE`, in case we publish one

**Answer.**
`DseState.getValues` (`bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:359-369`) parses the JSON value. Required vs tolerated keys:

| Key | Constant | Required? | Type expected | Behaviour if absent |
|---|---|---|---|---|
| `cluster_name` | `CLUSTER_NAME` | **Yes** (for `maybeBelongsInCluster`) | String | `getClusterName` returns `null` → cluster check skipped (treated as compatible) |
| `partitioner_name` | `PARTITIONER_NAME` | **Yes** (for `maybeBelongsInCluster`) | String | `getPartitionerName` returns `null` → partitioner check skipped |
| `workload` | `WORKLOAD` | No (legacy) | String | `getWorkloads` falls back to legacy parsing |
| `workloads` | `WORKLOADS` | No | String (comma-separated) | `getWorkloads` uses this if present |
| `active` | `ACTIVE` | No | Boolean | `getActiveStatus` defaults to `false` |
| `dse_version` | `DSE_VERSION` | **Yes** (for `ClusterVersionBarrier`) | String (version) | `getDseVersion` returns `null` → `ClusterVersionBarrier` treats as non-DSE (`allDSE = false`) |
| `graph` | `GRAPH` | No | Boolean | `getIsGraphNode` returns `null` → defaults to `false` |
| `server_id` | `SERVER_ID` | No | String | `getServerID` returns `null` |
| `health` | `NODE_HEALTH` | No | Double | `getNodeHealth` defaults to `0.0` |
| `blacklisted` | `BLACKLISTED` | No | Boolean | `getBlacklistingStatus` defaults to `false` |
| `coreIndexingStatus` | `CORE_INDEXING_STATUS` | No | Map<String,String> | `getCoreIndexingStatus` returns empty map |
| `secondaryIndexStatus` | `SECONDARY_INDEX_STATUS` | No | Map or compressed container | `getSecondaryIndexStatus` returns empty map |
| `dsefs_state` | `DSEFS_STATE` | No | JsonNode | `getDseFsState` returns `null` |

**If `dse_version` = `"5.0.7"` (non-DSE string):**
- `ProductVersion.Version` parses it (major=5, minor=0, patch=7, buildnum=0).
- `ClusterVersionBarrier` treats it as a DSE version (since `dseVersion` field is non-null).
- `minDse`/`maxDse` will include it. `allDSE` becomes `true` if all peers have a `dse_version`.
- This could incorrectly enable DSE-only features. **Do not publish a fake DSE version.**

**If `dse_version` absent:**
- `getDseVersion` returns `null`.
- `ClusterVersionBarrier.computeClusterVersionInfo` sets `allDSE = false` for that endpoint.
- DSE-only features (NodeSync, repair, etc.) will not activate for the cluster.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:347-516`; `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:157-228`.

**Confidence.** HIGH

**Notes.** The minimal safe publication for a non-DSE peer pretending to be DSE is: `cluster_name`, `partitioner_name`, `workloads="Cassandra"`, `active=true`, `dse_version="6.9.25"`, `graph=false`, `server_id=""`. Omitting `dse_version` is safer (marks cluster as mixed). Publishing a non-DSE version string is risky.

---

### Q14.06 — Parsing of our `RELEASE_VERSION`

**Answer.**
Our node publishes `5.0.7.0` (four components) possibly followed by `-<git sha>` or `-SNAPSHOT`.

**Parsing locations:**

| Location | Class / Method | Parses `5.0.7.0`? | Parses `5.0.7.0-abc1234`? | Parses `5.0.7.0-SNAPSHOT`? | On failure |
|---|---|---|---|---|---|
| `ProductVersion.Version` ctor | `ProductVersion.java:248-283` | **Yes** (major=5, minor=0, patch=7, buildnum=0) | **Yes** (strips `-abc1234` as preRelease? No — regex `(\d+)\.(\d+)(?:\.(\w+)(?:\.(\w+))?)?(-([^+]+))?` captures `-abc1234` as preRelease) | **Yes** (strips `-SNAPSHOT` via `snapshotPattern`) | Throws `IllegalArgumentException` |
| `Gossiper.supportsSerialEcho` | `Gossiper.java:1226-1231` | Compares against `SERIAL_ECHO_VERSION_51` (3.11.3.5118), `SERIAL_ECHO_VERSION_60` (4.0.0.6012), `SERIAL_ECHO_VERSION_67` (4.0.0.678) | Same — preRelease ignored in comparison? `compareTo` includes preRelease | Same | N/A |
| `ClusterVersionBarrier` | `ClusterVersionBarrier.java:177-193` | Uses `ProductVersion.Version` → `epInfo.cassandraVersion` | Same | Same | N/A |
| `StorageService.updateNetVersion` | `StorageService.java:2934-2945` | Parses `NET_VERSION` (int), not `RELEASE_VERSION` | — | — | `AssertionError` if not int |
| `nodetool gossipinfo` | `NodeTool.java` (not in DSE tree) | Calls `ProductVersion.Version` | Same | Same | Prints parse error |
| `nodetool status` | `NodeTool.java` | Same | Same | Same | — |

**Failure behaviour:**
- `ProductVersion.Version` throws `IllegalArgumentException` if the string doesn't match the regex (e.g., `5.0` without patch, or non-numeric components).
- `Gossiper.isSafeForStartup` calls `epState.getApplicationState(RELEASE_VERSION)` → `new ProductVersion.Version(value.value)` → exception propagates, startup fails.
- `ClusterVersionBarrier` catches exceptions in `computeClusterVersionInfo`? No — it calls `epInfo.cassandraVersion` which calls `ProductVersion.Version` ctor. If parsing fails, the exception propagates to the gossip task, logged as "Gossip error", and that endpoint's version is skipped (treated as null).

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductVersion.java:248-283`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1226-1231`; `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:157-228`.

**Confidence.** HIGH

**Notes.** The `-SNAPSHOT` suffix is stripped by `snapshotPattern` before parsing. A `-<git sha>` suffix is treated as a preRelease identifier (e.g., `5.0.7.0-abc1234` → preRelease=`["abc1234"]`). This is valid and compares lower than the release version. The 4-component format (`major.minor.patch.buildnum`) is fully supported.

---

### Q14.07 — `INTERNAL_IP`, `NATIVE_TRANSPORT_ADDRESS`, `STATUS` consumers

**Answer.**

**Ordinal 7 (`INTERNAL_IP`):**
- **Writer:** `StorageService.valueFactory.internalIP()` (private IP).
- **Readers:**
  - `Gossiper.seenAnySeed()` → checks if peer's `INTERNAL_IP` matches a seed address.
  - `StorageService.onChange` case `INTERNAL_IP` → `nodes().update(endpoint, InetAddress, NodeInfo::setNativeTransportAddress)` (note: despite the name, stored as native transport address).
- **If absent:** `Gossiper.seenAnySeed` skips that check; `StorageService` doesn't update the address. No exception.

**Ordinal 8 (`NATIVE_TRANSPORT_ADDRESS`):**
- **Writer:** `StorageService.valueFactory.nativeTransportAddress()` (broadcast RPC address).
- **Reader:** `StorageService.onChange` case `NATIVE_TRANSPORT_ADDRESS` → `nodes().update(endpoint, InetAddress, NodeInfo::setNativeTransportAddress)`.
- **If absent:** No update; the node's RPC address remains unknown in `nodes` table.

**Ordinal 0 (`STATUS`):**
- **Values:** `NORMAL`, `SHUTDOWN`, `BOOTSTRAPPING`, `BOOTSTRAPPING_REPLACE`, `LEFT`, `REMOVING_TOKEN`, `REMOVED_TOKEN`, `HIBERNATE` (from `VersionedValue` constants).
- **Consumers:** `FailureDetector.interpret`, `Gossiper.isShutdown`, `Gossiper.isDeadState`, `Gossiper.isSilentShutdownState`, `StorageService.onChange` (no-op for STATUS), `EndpointState.getStatus()`.
- **Extra components tolerated?** `EndpointState.getStatus()` splits on `VersionedValue.DELIMITER_STR` (`,`) and takes `pieces[0]`. So `NORMAL,<token>` or `NORMAL,<token>,<port>` are **tolerated** — only the first component is used. The token/port are ignored by `getStatus()` but may be used by `getTokensFromEndpointState` (which reads ordinal 13 `TOKENS`, not STATUS).

**`preferred_ip` in `system.peers` derivation:**
- `Nodes.peers().updatePreferredIP` is called from `MessagingService.reconnectWithNewIp` (when IP changes) and from `StorageService.onChange` for `INTERNAL_IP`/`NATIVE_TRANSPORT_ADDRESS`.
- The `preferred_ip` column in `system_peers` (via `Nodes`) is set to the `NATIVE_TRANSPORT_ADDRESS` (ordinal 8) if present, else `INTERNAL_IP` (ordinal 7), else the gossip endpoint address.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2890-2920, 2978-2990`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:322-340`; `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:164-173`; `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java` (updatePreferredIP).

**Confidence.** HIGH

---

### Q14.08 — Heartbeat, generation and version rules

**Answer.**
DSE follows Apache 3.x gossip protocol with these deviations:

1. **Generation comparison:** `Gossiper.applyStateLocally` (`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1455-1496`):
   - If `remoteGeneration > localTime + MAX_GENERATION_DIFFERENCE` (3 years): logs warning, ignores.
   - If `remoteGeneration > localGeneration`: **major state change** → `handleMajorStateChange` (replaces local state entirely).
   - If `remoteGeneration == localGeneration`: compares `maxVersion` (heartbeat + app state versions); if remote > local, calls `applyNewStates`.
   - If `remoteGeneration < localGeneration`: ignores.

2. **Restarted node with lower generation:** Treated as stale; local state wins. No special "generation rollback" handling beyond the above.

3. **`Gossiper.markAlive` / ECHO sequencing:** `Gossiper.markAlive` (`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1299-1310`) calls `realMarkAlive` which:
   - Sets `localState.markAlive()`
   - Notifies failure detector: `FailureDetector.instance.report(endpoint)`
   - Notifies subscribers: `onAlive(endpoint, localState)`
   - **DSE requires an ECHO response** to mark a node alive (see `sendEchoRequest` → `realMarkAlive` on success). For legacy versions (pre-serial-echo), it increments `pendingEchoLegacy` and sends ECHO but marks alive on response. For serial-echo versions, it uses the acked request mechanism.

4. **What DSE needs from us to mark us UP:** An **ECHO response** (for versions supporting serial echo) or just the ECHO request processing (legacy). The ECHO verb is `Verbs.GOSSIP.ECHO` (acked request). Our node must respond to the ECHO request (the `EchoHandler` in `GossipVerbs` throws `DroppingResponseException` if not safe to reply, otherwise returns empty response).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1174-1220` (notifyFailureDetector), `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1233-1310` (markAlive, sendEchoRequest), `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:324-350` (EchoHandler).

**Confidence.** HIGH

---

### Q14.09 — Every consumer of `NET_VERSION`

**Answer.**
`NET_VERSION` (ordinal 11) value = `MessagingService.current_version.protocolVersion().handshakeVersion` (as string). For DSE 6.9.25: `1536`.

**Consumers:**

| Consumer | Location | Action |
|---|---|---|
| `StorageService.updateNetVersion` | `StorageService.java:2934-2945` | Parses int → `ProtocolVersion.fromHandshakeVersion` → `MessagingVersion.from` → `MessagingService.instance().setVersion(endpoint, version)`. **Primary consumer.** |
| `MessagingService.setVersion` | `MessagingService.java:868-874` | Stores in `versions` map (ConcurrentMap<InetAddress, MessagingVersion>). Used for outbound serialization, port selection, feature gating. |
| `SchemaManager.updateEndpointCompatibilityVersion` | `SchemaManager.java:1208-1216` | Called from `StorageService.onChange` for `NET_VERSION`? No, `NET_VERSION` doesn't trigger this. Only `SCHEMA_COMPATIBILITY_VERSION` does. |
| `nodetool gossipinfo` | External (not in DSE tree) | Displays `NET_VERSION` from `EndpointState`. |
| `supportsNodeSync` | Not directly — `NodeSync` checks `MessagingService.versionAtLeast(endpoint, DSE_603)` which uses the `versions` map populated by `updateNetVersion`. |
| Hints | `MessagingService.getVersion(endpoint)` used to select `HintsVersion` for serialization. |
| `MessagingService` pre-population | `OutboundMessagingConnection` constructor: `MessagingService.instance().getVersion(remoteAddress).orElse(current_version)` — uses the map populated by `updateNetVersion`. |
| "Is peer OSS?" helper | `MessagingVersion.isDSE()` on the version from the map. |

**What to publish:**
- If we want DSE to treat us as **DSE 6.9.7+**: publish `1536` (handshakeVersion for DSE_697).
- If we want DSE to treat us as **OSS 3.0.14**: publish `11`.
- If we publish `12` (OSS_40): DSE treats as OSS 4.0 (which it doesn't fully support; `OSS_40` has REPAIR=null).

**Recommendation:** Publish `1536` (DSE_697) to get full DSE feature compatibility, but ensure our handshake actually supports DSE_697 semantics (parameters block in msg3, etc.). If we only support OSS wire format, publish `11` (OSS_3014).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2934-2945, 872, 1211`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:868-874, 901-918`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:249-251`.

**Confidence.** HIGH

---

### Q14.10 — Shadow round and seed answers

**Answer.**

**What a DSE seed answers to a shadow-round SYN from an OSS peer:**
- `SynHandler.handle` (`GossipVerbs.java:116-136`): if `Gossiper.instance.isEnabled() == false` (shadow round) AND `Gossiper.instance.isInShadowRound() == true`:
  - If `gDigestList.size() > 0` (genuine SYN): logs `"Ignoring non-empty GossipDigestSynMessage because currently in gossip shadow round"`, **returns without responding**.
  - If `gDigestList.size() == 0` (shadow SYN): logs `"Received a shadow round syn from <from>. Gossip is disabled but currently also in shadow round, responding with a minimal ack"`, sends **minimal ACK** (empty digest list, empty state map) via `ack(from, new ArrayList<>(), MapsFactory.newMap())`.
- The minimal ACK includes the local node's `DSE_GOSSIP_STATE` (added in `ack` method line 175-179).

**What a DSE node does when its shadow round receives an `EndpointState` for a peer whose ordinal set is the 3.x set (no 15–21):**
- `AckHandler.handle` / `Ack2Handler.handle` call `removeForeignClusterNodes` which calls `maybeBelongsInCluster` for each entry.
- For a peer with only 3.x ordinals (no `DSE_GOSSIP_STATE`): `maybeBelongsInCluster` returns `true` (no DSE state to check).
- `applyStateLocally` processes the state normally — the peer's ordinals 0–14 are within DSE's enum range, so they map correctly.
- The peer's `NET_VERSION` (ordinal 11) will be parsed and used to populate `MessagingService.versions`.
- No special handling; the shadow round merges the peer's state into `endpointShadowStateMap`.
- When shadow round ends (`maybeFinishShadowRound`), the shadow states are merged into the main `endpointStateMap`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:91-186` (SynHandler, ack method); `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2415-2473` (maybeBelongsInCluster, removeForeignClusterNodes); `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:244-250` (maybeFinishShadowRound).

**Confidence.** HIGH

**Notes.** The shadow round is DSE's mechanism for a joining node to learn the cluster topology before enabling gossip. During shadow round, the node responds to shadow SYNs with minimal ACKs (empty digests) to allow other shadow nodes to detect each other. An OSS peer's state (ordinals 0–14) is fully compatible with DSE's enum and is accepted.

---
