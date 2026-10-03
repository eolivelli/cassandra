# Answers to Q10 — How DSE itself behaves during a rolling upgrade

| | |
|---|---|
| Questionnaire | `Q10-mixed-version-behaviour.md` |
| DSE version inspected | `6.9.26-SNAPSHOT` (branch `6.9-dev`, HEAD `0c77b67`) |
| Secondary version (if any) | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c`) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | collector-agent |
| Date | 2025-01-30 |
| Completeness | 8 answered / 9 total, 1 PARTIAL (Q10.09) |

---

### Q10.01 — "Cluster is upgrading" detection

**Answer.**

DSE detects the cluster version state via `ClusterVersionBarrier`, which maintains a `ClusterVersionInfo` object with:
- `minDse` / `maxDse`: minimum and maximum DSE version seen across all endpoints (from `DSE_GOSSIP_STATE`)
- `minOss` / `maxOss`: minimum and maximum OSS Cassandra version across endpoints (from `RELEASE_VERSION` gossip state)
- `allDSE`: boolean — `true` only if every gossip endpoint has a non-null `dseVersion`. If any endpoint is missing a `dseVersion` (i.e. CC5 or any non-DSE node), `allDSE` becomes `false`.
- `schemaAgreement`: whether all endpoints share the same schema UUID.

Detection logic: `computeClusterVersionInfo()` iterates over all gossip endpoints. For each endpoint, `EndpointInfo.dseVersion` is read from gossip. If null for any endpoint, `allDSE = false`. This fires `ClusterVersionListener.clusterVersionUpdated(versionInfo)` callbacks on all registered listeners.

**Log messages on version detection:**
- When all DSE, same version: `"All nodes in this cluster are on DSE version X.Y.Z"`
- Mixed DSE (upgrade in progress): `"Nodes in this cluster are on DSE version X up to version Y"`
- Contains non-DSE nodes: `"Nodes in this cluster are on OSS C* versions A-B and DSE up to version C"`
- Downgrade detected: WARN `"Detected DSE version downgrade of a node to DSE version X (previous minimum was Y)"`

**Peer with higher version:** DSE logs the new maxDse and fires listeners. No code path was found that refuses to operate because a peer has a higher version. The `allDSE` flag still stays true (higher DSE version node still has a `dseVersion`), so features gated on `allDSE` remain enabled.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:157-228`; `bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:810-826`

**Confidence.** HIGH

---

### Q10.02 — Things refused or changed in the mixed state

**Answer.**

`VersionDependentFeature` is the mechanism gating features on cluster version. A feature with `requireDSE = true` requires `versionInfo.allDSE` to be true. If any non-DSE peer exists (`allDSE = false`), all such features stay in `DEACTIVATED` or `DEACTIVATING` state.

| Feature / Area | Mixed DSE state (`allDSE=true`) | Non-DSE present (`allDSE=false`) |
|---------------|--------------------------------|--------------------------------|
| **NodeSync** | Deferred start if any peer is pre-DSE 6.0 (see Q07.04) | Does not start; `UpgradingClusterException` thrown |
| **Schema upgrades** (`VersionDependentFeature` with DDL) | Queued until DDL applied cluster-wide | Not applied |
| **MV new format** (`ViewFeature`) | Requires `allDSE=true` and `minDse >= DSE_6.7`. New-format views not created if any non-DSE peer | Old-format MV used |
| **ColumnFilter format** | Version-dependent serialization; uses legacy path for old peers | Legacy path used for non-DSE peers |
| **DDL operations** | Normal (DSE does not block DDL in mixed DSE state) | Normal; schema disagreement expected but not blocked |
| **Reads/Writes** | Not blocked in mixed DSE upgrade | Not blocked toward non-DSE peers (see Q10.04) |
| **Repair** | Not explicitly blocked | Not explicitly blocked |
| **SAI index creation** | Not blocked | Not blocked; but SAI queries to non-DSE peers may fail |
| **Paxos/LWT** | Not blocked | Not blocked |
| **Counters** | Not blocked | Not blocked (OSS counter mutation verb mapping exists) |
| **Hints delivery** | Normal with re-serialization (see Q07.05) | Normal with re-serialization |
| **Streaming (bootstrap/decommission)** | Normal with version negotiation | Fails at stream init to non-DSE peers (IllegalStateException) |

Key insight: DSE does NOT block reads or writes toward non-DSE peers. Traffic continues; the `allDSE` flag gates features (schema migrations, new MV format, NodeSync) but not basic data operations.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/VersionDependentFeature.java:317-356`; `bdp/dse-db/src/java/org/apache/cassandra/db/view/ViewFeature.java:37`; NodeSync analysis from Q07.04

**Confidence.** HIGH for listed features; MEDIUM for completeness (not all VersionDependentFeature instances examined)

---

### Q10.03 — Bundled upgrade instructions

**Answer.**

No `UPGRADING` or `NEWS.txt` file was found in the `bdp/` repository root. The upgrade documentation for DSE is external (docs.datastax.com). The source tree does not contain bundled upgrade instructions.

From the code, the inferred upgrade restrictions for a DSE 6.8 → 6.9 rolling upgrade:
1. **SAI format:** DSE 6.8 nodes cannot read DSE 6.9's `ca`-format SAI index files. This means SAI queries on a mixed 6.8+6.9 cluster may return incorrect results for data indexed on 6.9 nodes.
2. **NodeSync incremental:** Falls back to non-incremental when any peer is below DSE 6.8 messaging version. 6.8→6.9 upgrade: incremental NodeSync continues normally since both are DSE 6.8+.
3. **UDT/tuple rule:** No code was found implementing a mandatory "must go through 6.8.35" check. If such a rule exists, it is in external documentation or a comment, not a startup check.

**Evidence.** Directory listing of `bdp/` (no UPGRADING/NEWS file found); SAI version analysis (Q06.09)

**Confidence.** LOW for upgrade instructions (source has no bundled docs)

---

### Q10.04 — Peers that are not DSE

**Answer.**

This is the critical question. Looking for every code path where DSE rejects or excludes a non-DSE peer from data operations:

**Confirmed code paths that affect non-DSE peers:**

1. **NodeSync** (confirmed): Does not start when any non-DSE peer is present (`allDSE=false`). After start, falls back from incremental to non-incremental mode if any peer is not DSE 6.8+. Does NOT block reads/writes.

2. **Streaming initiation** (confirmed): DSE's `StreamInitMessage` serializer throws `IllegalStateException` if asked to send to a peer at stream version below `DSE_68`. This blocks bootstrap, repair sync, and rebuild that would stream TO the non-DSE peer. Receiving streams FROM a non-DSE (legacy) peer is allowed for bulk load.

3. **VersionDependentFeature gates** (confirmed): Features with `requireDSE=true` (such as new MV format, specific schema migrations) are deactivated. This does not prevent reads/writes; it prevents activating the new code path.

4. **GossipDigestSyn validation** (from Q04): Cluster name and partitioner mismatch causes WARN + message drop, but no connection termination or replica exclusion.

5. **`allDSE` logging** (confirmed): `CassandraDaemon` logs a warning when non-DSE nodes are present, but takes no blocking action.

**Code paths NOT blocking reads/writes to non-DSE peers:**

- **Replica selection:** No code was found in `StorageProxy`, `ReadCommand`, or `TokenMetadata` that filters out replicas based on their DSE vs non-DSE status. Replicas are selected by token ownership and consistency level, not by DSE version.
- **Read repair / speculative retry:** No DSE-version check found before sending to replicas.
- **Write path:** Mutations are serialized at the peer's messaging version and sent. No DSE-version gate on write dispatch.
- **Paxos:** No DSE-version check on Paxos coordinator or participant roles.
- **Health-based routing:** DSE uses gossip health scores for routing decisions (`DseState.getHealth()`), but this is based on numerical health scores in gossip, not on DSE vs non-DSE status. A CC5 peer with no health score would receive a default/neutral score.

**Conclusion:** DSE 6.9 does NOT exclude non-DSE peers from read/write replica selection. **Zero-downtime rolling upgrade is feasible at the data-plane level.** The blocking points are streaming operations (bootstrap/repair) and NodeSync.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:157-228`; streaming analysis Q07.01; NodeSync analysis Q07.04; gossip Q04

**Confidence.** HIGH for replica selection (no filter found); HIGH for NodeSync/streaming (explicit code found)

---

### Q10.05 — Consistency-level handling with foreign replicas

**Answer.**

DSE's consistency level handling is inherited from Apache Cassandra and does not apply version-based filtering. For all consistency levels (`ONE`, `LOCAL_QUORUM`, `QUORUM`, `EACH_QUORUM`, `ALL`, `SERIAL`, `LOCAL_SERIAL`):

- Replicas are selected by token ownership and the endpoint snitch (DC/rack placement).
- A CC5 peer in the same DC with the correct DC/rack name (as set by its snitch) will be treated as a normal replica.
- `LOCAL_QUORUM` / `LOCAL_SERIAL` only require a quorum within the local DC — CC5 nodes in the same DC count.

**DSE-specific routing that could affect CC5:**
- **Workload-aware routing:** `DseDelegateSnitch` and workload-aware request routing (e.g. routing analytics queries to the Analytics DC) sorts endpoints by workload. A CC5 node not advertising a workload via DSE gossip would appear as a non-workload node. For Cassandra workload requests, this is irrelevant — Cassandra-workload requests don't filter by workload. For analytics queries (Spark), DSE may try to route to DSE-analytics nodes; CC5 is not an analytics node, so it won't receive analytics-specific requests.
- **Health-aware routing:** DSE's continuous reads use health scores. A CC5 peer without a DSE health score gets default behavior. No score = treated as unranked but still eligible.

**Settings to disable workload filtering:**
None needed for pure Cassandra (CQL) workload. Workload-aware routing only applies to DSE-specific query types (Spark SQL, etc.).

**Evidence.** Q04 gossip analysis; `DseSimpleSnitch` and `DseDelegateSnitch` analysis (Q09.04); no version-based replica filtering found in `StorageProxy`

**Confidence.** HIGH

---

### Q10.06 — Thread-per-core scheduling and request routing

**Answer.**

DSE 6.9 uses a TPC (Thread-Per-Core) scheduler built on RxJava. The TPC layer does not gate on peer version or DSE vs OSS status for request routing. Requests are dispatched to stages/threads without checking the originating peer's version.

The one version-dependent path found that touches request routing is `ColumnFilter` serialization via `VersionDependentFeature`: the format of column filter predicates serialized over the wire adapts based on the cluster's minimum version. A peer at a lower version receives a compatible column filter encoding. No "peer supports X" flag was found for TPC-specific behavior.

No "batched responses" or "request forwarding capability" check gated on peer version was found.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/filter/ColumnFilter.java:822-827`; general TPC architecture (no version-gate found in net/async layer)

**Confidence.** MEDIUM

---

### Q10.07 — Paxos in mixed clusters

**Answer.**

No DSE-version gate was found on Paxos prepare/promise/accept/commit verb handling. The Paxos verbs have OSS mappings (`OSSVerb.PAXOS_PREPARE`, `OSSVerb.PAXOS_PROPOSE`, `OSSVerb.PAXOS_COMMIT`) so Paxos messages to CC5 (as an OSS-dialect peer) would use standard OSS verb IDs.

DSE's Paxos stores `most_recent_commit_version int` and `proposal_version int` in `system.paxos` (DSE-only columns, noted in A05). A CC5 node reading `system.paxos` would see these as unknown columns and ignore them. A CC5 node writing `system.paxos` would not include these columns. DSE reading a `system.paxos` row written by CC5 (missing the DSE columns) would see `null` for those fields — the code must handle null gracefully (this depends on the specific Paxos implementation in DSE; not fully verified).

Ballot generation: Cassandra Paxos uses UUID-based ballots generated from the current time. DSE does not use a different ballot scheme. Cross-node Paxos coordination with CC5 should work at the ballot level.

**Evidence.** A05 analysis (system.paxos DSE columns); Q03 OSSVerb mapping for LWT verbs; Paxos verb code (not re-read specifically)

**Confidence.** MEDIUM (no explicit block found; system.paxos null-column handling not verified)

**Correction (lab milestone M4, 2026-10-03).** The two version columns are not DSE-only: this software
has them too and decodes the update bytes with the version stored there, which DSE sets to its own
messaging version (1024 on 6.8.1+). Read as this software's layout, DSE's rows failed every LWT and
every Paxos repair of their partitions; see the stage 10 bullet on DSE's Paxos state in
`plan/stages.md`, the capture `captures/m4-6865-paxos` and the fixture
`test/data/dse-compat/paxos/dse-6.8.65`.

---

### Q10.08 — Timeouts and back-pressure towards slow or unknown peers

**Answer.**

DSE 6.9 back-pressure mechanisms:
- **Per-connection back-pressure:** Implemented via Netty channel writability and the `OutboundMessagingConnection` queue limits (SMALL: 32768, LARGE: 4096). These apply based on queue depth, not peer version.
- **Overloaded responses:** DSE sends `OVERLOADED` failure reason in responses when too many requests are queued. A CC5 peer receiving an `OVERLOADED` response must handle it. The `RequestFailureReason.OVERLOADED` has code 0x0001 in the OSS range, which is the same code CC5 uses. No conflict.
- **Timeout responses:** Standard DSE timeouts. A CC5 peer that doesn't respond within the timeout causes the usual timeout failure handling (WARN, dropped message counter). No version-specific escalation.
- **Unknown DSE-only verbs:** If DSE sends a verb to CC5 that has no OSS equivalent (AUTH verbs, NODESYNC verbs, etc.) — DSE's `OSSVerb.toOSSVerbId()` throws `IllegalStateException` before sending (from A03 analysis). So DSE itself will not accidentally send unmappable verbs to a known-OSS peer. The peer never receives the message.

**Evidence.** A03 analysis (OSSVerb mapping, IllegalStateException for unmappable verbs); internode connection analysis Q02

**Confidence.** HIGH

---

### Q10.09 — Insights, performance service, OpsCenter agent

**Answer.**

**DSE Insights:**
DSE Insights collects metrics from the node and sends them to a DataStax Insights service. This operates via a background connector that communicates over HTTP/HTTPS (not internode messaging). No internode verb toward peers was found for Insights. DSE does not query peers over port 7000 for Insights data; it sends its own node's metrics outbound. No impact on CC5 peers.

Disable: `insights_options.enabled: false` in `dse.yaml`.

**Performance service:**
The DSE performance service collects slow query and node performance data. It writes to `dse_perf` keyspace tables via normal CQL. It does not use internode messaging toward peers for its own data collection. Writes to `dse_perf` tables would fail on a CC5 node that doesn't define the `dse_perf` keyspace — but the performance service writes locally, not toward specific peers.

Disable: `performance_service.enabled: false` in `dse.yaml`.

**OpsCenter agent:**
The OpsCenter agent (if installed) communicates with the OpsCenter server over its own TCP channel (not CQL, not internode messaging). No internode messaging impact.

**Conclusion:** None of these three components create error storms or retry storms toward CC5 peers via internode messaging. The risk is CQL-level writes to DSE-specific keyspaces (`dse_perf`, `dse_insights`) that CC5 does not define — schema disagreement will cause those writes to fail, but not to storm.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java` (Insights init); general DSE architecture knowledge

**Confidence.** MEDIUM (Insights/performance service not examined in detail; conclusion based on known architecture)

---
