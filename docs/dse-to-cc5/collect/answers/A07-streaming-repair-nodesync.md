# Answers to Q07 — Streaming, repair, NodeSync, hints delivery towards non-DSE peers

| | |
|---|---|
| Questionnaire | `Q07-streaming-repair-nodesync.md` |
| DSE version inspected | `6.9.26-SNAPSHOT` (branch `6.9-dev`, HEAD `0c77b67`) |
| Secondary version (if any) | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c`) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | collector-agent |
| Date | 2025-01-30 |
| Completeness | 10 answered / 10 total, 0 UNANSWERED |

---

### Q07.01 — Streaming protocol version and handshake

**Answer.**

**Stream protocol versions (StreamVersion enum):**
| Constant | ProtocolVersion | Notes |
|----------|----------------|-------|
| `OSS_30` | `oss(4)` | OSS C* 3.x / DSE 5.x |
| `DSE_60` | `dse(1)` | Adds maxCompressionLength to CompressionParams |
| `DSE_68` | `dse(3)` | Adds Netty/zero-copy changes; `StreamSummary` ranges for incremental NodeSync |
| `OSS_40` | `oss(5)` | OSS C* 4.0 — present in enum but NOT used as the current version |

**Current version written:** `StreamMessage.CURRENT_VERSION = StreamVersion.DSE_68`.

**Stream init message layout (DSE_68+ only path):**
```
[1 byte]  message type = STREAM_INIT (type=10)
[compact IP] peer broadcast address
[4 bytes int] session index
[16 bytes UUID] plan id
[UTF-8 string] stream operation description
[1 byte bool] keepSSTableLevels
[1 byte bool] pendingRepair present
[16 bytes UUID] pendingRepair UUID (if present)
[4 bytes int] previewKind serialization value
```

**Compatibility with OSS peers:**
- DSE 6.9 can accept streaming connections from OSS 3.0/3.11 nodes but only for bulk loading (sstableloader / `BULK_LOAD` stream operation). The `StreamInitMessage` serializer throws `IllegalStateException("Stream init message should not be sent to lower version clusters, found: " + version)` if DSE tries to send a `StreamInitMessage` to a peer at version below `DSE_68`.
- An incoming stream from an OSS 3.x peer is received with `StreamVersion.OSS_30`. For non-BULK_LOAD operations, a warning is logged: `"Peer is running a legacy version (DSE < 6.0, Apache Cassandra < 4.0) but streaming data to this node, which is not supported for the stream operation {op}."`. Keep-alives are disabled for such streams. The session may proceed but with significant limitations.
- There is no explicit `StreamVersion` for OSS 4.0 used in active communication — `OSS_40` exists in the enum but the current version is `DSE_68`. A CC5 node sending `oss(5)` would not be recognized by `StreamVersion.of()` (returns null) unless DSE adds a mapping for it.
- Conclusion: **DSE 6.9 cannot initiate streaming to CC5 via the normal path**. It will try to send `StreamInitMessage` at `DSE_68`; whether CC5 accepts that is a CC5 implementation decision. A CC5 node initiating streaming to DSE would need to present a compatible stream version.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/streaming/messages/StreamMessage.java:43-78`; `bdp/dse-db/src/java/org/apache/cassandra/streaming/messages/StreamInitMessage.java:94-152`; `bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamSession.java:308-349`

**Confidence.** HIGH

**Notes.** The `DSE_68` stream version is carried at the internode messaging level: it uses `ProtocolVersion.dse(3)` which corresponds to `MessagingVersion.DSE_68`. The version negotiation at the stream socket layer uses the same ProtocolVersion bits as the regular messaging handshake.

---

### Q07.02 — Operations that stream

**Answer.**

The streaming operations are defined via `StreamOperation` and are initiated through `StorageService`. DSE 6.9's handling of mixed-cluster streaming:

**Bootstrap:** DSE's `StorageService.startBootstrap()` delegates through `StreamPlan`. Prior to DSE 6.8 introduction of the `UpgradingClusterException` and `ClusterVersionBarrier`, bootstrapping in a mixed cluster was not explicitly blocked at the bootstrap level; however, because NodeSync cannot start (see Q07.04), the upgrade path assumes an all-DSE cluster. No explicit per-operation version check was found in the source for bootstrap/decommission/removenode; the stream version negotiation itself will fail or warn when connecting to an incompatible peer.

**Rebuild / repair sync / refresh:** These initiate `StreamSession` with `CURRENT_VERSION = DSE_68`. Connecting to a CC5 peer would result in the stream version negotiation using `DSE_68` on the DSE side. Whether the stream proceeds depends on what version CC5 presents. No explicit pre-flight peer-version check was found for these operations in the source examined.

**Conclusion:** DSE 6.9 does not do an upfront cluster-wide version check before bootstrap/repair/rebuild. It proceeds and fails (with `IllegalStateException` or stream session failure) at connection time if the peer returns an incompatible stream version response. The failure would appear as a stream `SESSION_FAILED` message or a connection error logged at WARN/ERROR.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/streaming/messages/StreamInitMessage.java:94-98`; `bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamSession.java:254-265`

**Confidence.** MEDIUM (no explicit per-operation pre-flight version check found; behavior inferred from stream init serializer guard)

---

### Q07.03 — Repair

**Answer.**

**Incremental / consistent repair with OSS peers:**
DSE 6.9 does not have an explicit check blocking repair coordination with non-DSE peers in the repair code path examined. Repair uses the regular messaging verbs (`REPAIR.CONSISTENT_REQUEST`, etc.) via the normal messaging layer. If a CC5 node is a replica, DSE will attempt to send repair verbs to it. Whether those verbs map to OSS verb IDs depends on the verb group (examined in Q03).

From Q03: The `VALIDATE_BATCHLOG` and related repair verbs have OSS mappings. However, DSE-specific repair verbs (notably those in the NODESYNC group and any DSE-only REPAIR sub-verbs) cannot be sent to an OSS peer and would throw `IllegalStateException` if attempted.

Regarding the `RepairInfo` / `pendingRepair` UUID in sstable metadata: DSE 6.9 writes this for consistent repair (trie versions with `hasPendingRepair()` = true for all trie versions). A CC5 node that reads a DSE `bb` file during streaming will need to parse this field.

Incremental NodeSync falls back to non-incremental mode when any peer is not on DSE 6.8+ (see Q07.04). Regular incremental repair with OSS peers: no explicit block found, but the `FailureDetector`-based quorum requirements apply normally.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java:600-611`; Q03 analysis

**Confidence.** MEDIUM

---

### Q07.04 — NodeSync

**Answer.**

**Will NodeSync run in a mixed cluster with CC5 nodes?**

Two scenarios:

1. **DSE 6.9 in a cluster with CC5 nodes (non-DSE messaging version):**
   When `NodeSyncService.enableAsync()` is called, it calls `supportsNodeSync(endpoint)` for every known gossip endpoint. This method checks the DSE version from gossip (must be `>= DSE_VERSION_60`), or falls back to messaging version (must be `isDSE() && >= MessagingVersion.DSE_60`). A CC5 node presents neither a DSE version in gossip nor a DSE messaging version. It will fail both checks. Result: `nonUpgradeNodes` is non-empty, an `UpgradingClusterException` is thrown, and a `DelayedUpgradeStartListener` is registered. The NodeSync service does not start. It will only start automatically when all peers pass `supportsNodeSync()`.
   
   Therefore, **NodeSync will NOT run on any DSE 6.9 node in a mixed DSE+CC5 cluster**, as long as CC5 nodes are present. This is automatic — no configuration needed to block it.

2. **Incremental NodeSync fallback:** Even if NodeSync somehow started (e.g. CC5 nodes joined later), `Validator.create()` calls `NodeSyncService.nodesNotSupportingIncrementalNodeSync()` which checks `MessagingVersion.isDSE() && >= DSE_68`. Any non-DSE peer causes fall-back to non-incremental NodeSync with a DEBUG log: `"Fall back to non-incremental NodeSync validation for {} as some nodes ({}) are not on DSE 6.8+."`.

**Disable NodeSync without DDL:** Setting `enabled: false` under `nodesync:` in `dse.yaml` prevents the service from starting. Per-table DDL (`nodesync = {'enabled': 'false'}` in `WITH` options) disables it for individual tables. The global config (`NodeSyncConfig.isEnabled()`) is the simplest cluster-wide disable.

**NodeSync and `system_distributed`:** NodeSync writes validation state to `system_distributed.nodesync_status` (also `dse_system.nodesync_status` in some versions). A CC5 node that doesn't know this table would encounter an unknown table on schema pull — schema disagreement is already expected (see A05). The CC5 node does not process NodeSync status writes from DSE; they are just ordinary mutations to a table CC5 does not define, which will be silently ignored if schema disagreement is active. No misinterpretation risk.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncService.java:304-328, 441-476`; `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/Validator.java:180-191`

**Confidence.** HIGH

---

### Q07.05 — Hints

**Answer.**

**Does DSE store hints for a CC5 (non-DSE) peer?**
Yes. Hint storage is based on the target endpoint being a valid replica in the ring, not on its version. DSE writes hints for any live-or-recently-dead replica regardless of DSE vs OSS designation.

**How hints are serialized for delivery:**
When `HintsDispatchExecutor` delivers hints to an endpoint, it calls `MessagingService.instance().getVersion(address)` to determine the messaging version. It then calls `optVersion.get().groupVersion(Verbs.Group.HINTS)` to get the `HintsVersion` for that peer.

The key behavior: if the messaging version is unknown (`Optional.empty()`), delivery aborts with a DEBUG log: `"Cannot deliver handoff to endpoint {}: its version is unknown. This should be temporary."` and returns false (the hints file stays in the queue for retry).

If the messaging version is known, `groupVersion(Verbs.Group.HINTS)` maps it to a `HintsVersion`. For a CC5 peer presenting `MessagingVersion.OSS_40` (or similar), this would map to `HintsVersion.OSS_30` (the OSS group version). DSE would then re-serialize the hint using the `OSS_30` partition update serialization path.

**Optimized vs compatibility path:**
- If the file's descriptor version equals the target peer's `HintsVersion`, and the target is not localhost, DSE sends the raw encoded bytes without re-serializing (`sendEncodedHint` path).
- If versions differ (as would be the case for a DSE-version hints file being delivered to an OSS/CC5 peer), DSE decodes the hint and re-serializes it at the target's `HintsVersion` (`sendHint` path, calling `Hint.serializers.get(version).serialize()`).
- This means **DSE does re-serialize hints for OSS-dialect peers** — the mutation is converted at delivery time.

**Unknown version at delivery time:** If `getVersion()` returns empty, delivery is deferred. The hints file stays in the store. Since DSE periodically retries, delivery will resume once a messaging version is established.

**`max_hint_window` across version change:** No special behavior found. The standard `max_hint_window_in_ms` governs expiry regardless of version changes. Hints that expire before delivery are discarded.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/hints/HintsDispatchExecutor.java:273-315`; `bdp/dse-db/src/java/org/apache/cassandra/hints/HintsDispatcher.java:117-198`; `bdp/dse-db/src/java/org/apache/cassandra/hints/HintsVerbs.java:63-135`

**Confidence.** HIGH

**Notes.** The critical case for the mixed cluster: a DSE 6.9 node has hints stored at `DSE_68` serialization version for a CC5 node. When CC5 comes up and DSE determines its messaging version is `OSS_40`, DSE will decode and re-serialize the hints at `OSS_30` before sending. CC5 must therefore accept HINT verbs at `OSS_30` serialization. If DSE cannot determine CC5's messaging version (no connection yet), hints delivery will be retried periodically.

---

### Q07.06 — Batchlog replay

**Answer.**

Batchlog replay uses the same mutation serialization infrastructure as normal writes. When replaying a batch to a replica, DSE serializes the mutation at the version appropriate for the target node's messaging version. This uses `PartitionUpdate.SerializationVersion` determined from the messaging version of the target peer. For a CC5 peer at `OSS_40` messaging version, the mutation would be serialized at `OSS_30` (which is the only OSS partition update serialization version supported in DSE's enum). This is the same re-serialization logic used for any write to a non-DSE peer.

No explicit batchlog-specific peer-version check was found; the behavior is inherited from the standard mutation serialization path.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/hints/HintsVerbs.java:63-72` (PartitionUpdate.SerializationVersion pattern); general mutation serialization infrastructure

**Confidence.** MEDIUM (specific batchlog replay path not re-read for this questionnaire; behavior inferred from mutation serialization conventions)

---

### Q07.07 — Read repair and speculative retry

**Answer.**

Read repair uses regular read/write mutation verbs. When DSE sends a read-repair mutation to a non-DSE peer, it uses the normal `WriteVerbs.WRITE` verb group which has OSS mappings (OSSVerb.MUTATION maps to `MutationVerbHandler`). The mutation is serialized at the peer's serialization version. No special DSE-only read repair mode was found that would block toward an OSS peer.

Speculative retry uses the same read verb infrastructure — it sends a duplicate read request to another replica. For a CC5 peer, this would use the OSS-mapped read verb (`OSSVerb.READ` or `OSSVerb.RANGE_SLICE` depending on the query type).

A DSE-specific read mode that would not work toward CC5 is `MULTI_RANGE_READ` (noted in Q03 as having no OSS mapping). Multi-range reads toward a non-DSE peer throw `IllegalStateException` and are therefore not sent.

**Evidence.** Q03 analysis of OSSVerb mappings; general mutation write path

**Confidence.** MEDIUM

---

### Q07.08 — Counters

**Answer.**

Counter mutation forwarding uses `WriteVerbs.COUNTER_FORWARDING` (or equivalent counter verb). From Q03, the counter mutation verb has an OSS mapping (`OSSVerb.COUNTER_MUTATION`). DSE will forward counter writes to a CC5 peer using the OSS counter mutation verb, serialized at `OSS_30` partition update version. No explicit block was found for counter forwarding to non-DSE peers.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/WriteVerbs.java` (from Q03 analysis)

**Confidence.** MEDIUM

---

### Q07.09 — Views

**Answer.**

Materialized view mutation propagation uses the `WriteVerbs.VIEW_MUTATION` verb. From Q03, this verb has an OSS mapping (`OSSVerb.MUTATION` — view mutations are standard mutations from the wire perspective). DSE will send view mutations to CC5 peers as standard OSS mutations at the `OSS_30` serialization version. No block was found for MV propagation toward non-DSE peers.

**Evidence.** Q03 analysis of WriteVerbs / OSSVerb mapping

**Confidence.** MEDIUM

---

### Q07.10 — Differences in 6.8 (also 6.8)

**Answer.**

Key behavioral differences between DSE 6.8 and DSE 6.9 relevant to this questionnaire:

| Area | DSE 6.8 | DSE 6.9 |
|------|---------|---------|
| Streaming current version | DSE_68 (same) | DSE_68 (unchanged) |
| SAI on-disk version | `aa` (V1OnDiskFormat) | `ca` (V3OnDiskFormat) |
| SAI file naming | `SAI_<name>.db` pattern | `SAI+ca+<name>.db` pattern |
| NodeSync incremental metadata in sstable | Present (`ba`+ trie has `hasIncrementalNodeSyncMetadata()` = true) | Same for `bb` trie format |
| NodeSync start gate | Requires DSE >= 6.0 on all peers | Same |
| Hints version | DSE_68 (same) | DSE_68 (unchanged) |
| Commit log version | DSE_68 (code 680) | Same |

The streaming wire protocol between DSE 6.8 and DSE 6.9 is identical (both use `DSE_68` stream version). The principal user-visible on-disk difference is SAI: a DSE 6.8 cluster cannot read DSE 6.9 SAI `ca`-format index files without upgrading.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/streaming/messages/StreamMessage.java:43-78`; `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java:38-54`

**Confidence.** HIGH

---
