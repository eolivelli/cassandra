# Answers to Q38 — DSE verbs refused to an OSS-dialect peer, and gossip churn

| | |
|---|---|
| Questionnaire | `Q38-mixed-phase-verbs.md` |
| DSE version inspected | `6.9.26` (commit `0c77b67`) |
| Secondary version (if any) | `6.8.65` (same repo, same enum shape for the items checked) |
| Comparison baseline | Apache Cassandra `5.0` at the CC5 tree root (this repository) |
| Collector | collector |
| Date | 2026-10-03 |
| Completeness | 8 answered / 9 sub-questions, 1 UNANSWERED |

---

### Q38.01 — Verbs DSE will not send to a "legacy" peer

**Answer.**

The check is in two methods of `OSSMessageSerializer`:

1. `serializedSize(Message<?> message)` — called first, at line 264, to compute the wire size before writing.
2. `serialize(Message<?> message, DataOutputPlus out, int version)` — called at line 130 to write the bytes.

Both call `computeLegacyVerb(message)` (lines 51–70). That helper iterates the `OSSVerb` enum looking for an entry whose `dseVerb` field equals the message's `Verb`. If no matching `OSSVerb` entry exists, `computeLegacyVerb` returns null. Both callers throw `IllegalStateException("Cannot write message %s to legacy node")` when the return is null.

The verbs that have **no** `OSSVerb` mapping and therefore cause the exception:

| DSE verb | DSE enum class | Reason absent from OSSVerb |
|---|---|---|
| `READS.MULTI_RANGE_READ` | `ReadVerbs` | DSE-only verb; no OSS counterpart |
| `READS.NODESYNC` | `ReadVerbs` | DSE-only verb; no OSS counterpart |

All other active verbs in `ReadVerbs`, `WriteVerbs`, `RepairVerbs`, and the core messaging verbs have explicit `OSSVerb` mappings. For example, `WRITES.VIEW_WRITE` maps to `OSSVerb.MUTATION`; every `REPAIR_*` verb maps to `OSSVerb.REPAIR_MESSAGE`.

**What happens after the throw.** `OutboundMessageHandler.sendMessage` (line 125) calls `serializedSize` in a try-catch block (lines 186–197 of `OutboundMessageHandler`). When `serializedSize` throws, control passes to `handleError(channelWriter, current, e)`. For the triggering message that caused the exception, `handleError` calls `action.setError(writer, msg, error)` which takes the non-IOException path: the message is logged at ERROR level ("Unexpected error writing message …") and is **not** retried. The connection is then closed by `exceptionCaught(ctx, e)` calling `ctx.close()`. The close future triggers `reconnect()` scheduled after `OPEN_RETRY_DELAY_MS = 100 ms × min(10, max(1, connectAttemptCount))`. Messages in the backlog at the time of the exception are **not** discarded; they are retried on the reconnected channel. The connection cycles every ~100 ms until the coordinating read times out.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:51-70,125-130,178-186,260-264`
- `bdp/dse-db/src/java/org/apache/cassandra/db/ReadVerbs.java:85-188`
- `bdp/dse-db/src/java/org/apache/cassandra/net/OSSVerb.java:32-75`
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessageHandler.java:115-197`
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/AbstractOutboundMessageHandler.java:75-79`
- `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:112,355-379,559,622-635`

**Confidence.** HIGH

**Notes.** `READS.NODESYNC` is the verb NodeSync uses to read ranges; the lab disables NodeSync before any upgrade step so it is inert. The verb that matters in practice is `READS.MULTI_RANGE_READ` (used by SAI as detailed in Q38.02).

---

### Q38.02 — Keeping SAI reads away from upgraded nodes

**Answer.**

**When DSE uses MULTI_RANGE_READ for SAI.** The choice between `EndpointGroupingRangeReadExecutor` (which sends `READS.MULTI_RANGE_READ`) and `NonGroupingRangeReadExecutor` (which sends plain `READS.RANGE_READ`) is made in `RangeReadExecutor.supportsEndpointGrouping()` at line 180. All four conditions must be true for the grouping executor to be used:

1. JVM property `dse.disable_endpoint_group_range_reads` is false (line 87 of `RangeReadExecutor`; no YAML key, no per-table or per-query option).
2. `ctx.withDigests` is false (digest reads skip grouping).
3. `queryPlan.supportsMultiRangeReadCommand()` returns true. `StorageAttachedIndexQueryPlan.supportsMultiRangeReadCommand()` always returns true, so every SAI read qualifies here.
4. `EndpointGroupingRangeReadExecutor.ENDPOINT_GROUPING.implementation().supported()` is true.

`ENDPOINT_GROUPING` is a `VersionDependentFeature` defined with `withRequireDSE(true)` and `withMinimumDseVersion(DSE_VERSION_682)`. The feature's `supported()` flag is set to false by `clusterVersionUpdated` when `allDSE = false` — that is, when any live endpoint has no `dse_version` in gossip (lines 320–324 of `VersionDependentFeature`). The `ClusterVersionBarrier.computeClusterVersionInfo()` method (lines 160–195) sets `allDSE = false` as soon as `DseState.getDseVersion(state)` returns null for any endpoint. A CC5 node does not publish `DSE_GOSSIP_STATE`; therefore `getDseVersion` returns null for it. From the moment the first CC5 node joins the cluster, `ENDPOINT_GROUPING.supported() = false`, DSE falls back to `NonGroupingRangeReadExecutor`, and SAI reads use `READS.RANGE_READ` instead of `READS.MULTI_RANGE_READ`.

**Settings.** The only explicit control is the JVM property `-Ddse.disable_endpoint_group_range_reads=true` (line 89 of `RangeReadExecutor`). There is no YAML key, no per-table option, and no per-query hint. The feature gate via `ENDPOINT_GROUPING` deactivates automatically when any CC5 node is present.

**Does DSE know in advance which replica cannot receive the verb?** No. The feature gate is cluster-wide, not per-replica. If for some reason the gate is open but a specific replica is at OSS dialect, the `IllegalStateException` from Q38.01 fires at send time. There is no per-replica verb-capability check before selecting the executor.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/service/reads/range/RangeReadExecutor.java:87-195`
- `bdp/dse-db/src/java/org/apache/cassandra/service/reads/range/EndpointGroupingRangeReadExecutor.java:44-61`
- `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/VersionDependentFeature.java:306-340`
- `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:157-228`
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:260-268`

**Confidence.** HIGH

**Notes.** The DSE 6.8 minimum version check (`DSE_VERSION_682`) is satisfied by all 6.8.x and 6.9.x DSE nodes, so the gate open/closed state depends solely on `allDSE`. A Cassandra-only cluster (all OSS) would never set `allDSE = true` because no node has `dse_version` in gossip; `allDSE` defaults to true in `computeClusterVersionInfo` but is cleared on the first non-DSE endpoint.

---

### Q38.03 — `state jump to NORMAL` every ~1.3 s

**Answer.**

**Call chain that produces "state jump to NORMAL".** Every log line comes from a single location: `StorageService.handleStateNormal` at `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3319-3320`. The condition is `tokenMetadata.isMember(endpoint)` — which is always true for the upgraded node once it has joined the ring. `handleStateNormal` is reached only when `StorageService.onChange` receives `state == ApplicationState.STATUS` with `pieces[0] == VersionedValue.STATUS_NORMAL` (lines 2812–2828).

**How onChange(STATUS) fires.** `StorageService.onChange` is registered as a gossip subscriber. It is invoked by `Gossiper.applyNewStates` (line 1507) via `doOnChangeNotifications` (line 1534). `applyNewStates` fires `doOnChangeNotifications` for **every entry in `remoteState.states()`** without checking whether the value has changed since the last notification (line 1520). No deduplication or version guard exists at this level. DSE's own comment at line 2782–2784 confirms this explicitly: "the value of the ApplicationState has not necessarily 'changed' since the last known value, if we already received the same update from somewhere else."

**How the "Updating topology" lines arise.** The two `TokenMetadata … Updating topology` lines in the log come from `TokenMetadata.updateTopology(InetAddress endpoint)` at `bdp/dse-db/src/java/org/apache/cassandra/locator/TokenMetadata.java:550`. That method is invoked from `StorageService.onChange` for `ApplicationState.DC` (line 2870) and `ApplicationState.RACK` (line 2874). They are separate events in the same gossip batch: when `applyNewStates` iterates over the delta, it fires `onChange(DC)` and `onChange(RACK)` in the same loop that also fires `onChange(STATUS)`.

**Which gossip input makes DSE re-process STATUS.** `applyNewStates` is called when `remoteMaxVersion > localMaxVersion` for an endpoint (line 1481). `remoteMaxVersion` is the heartbeat version of the delta sent by the remote node. This condition is true on every gossip round: the upgraded node increments its heartbeat every second, so DSE always has at least one round of pending state. The delta is built by `getStateForVersionBiggerThan` (line 1115), which includes all application states whose version is greater than the version the receiving node advertised in its digest. Once DSE has received all of the CC5 node's application states and they are stable, only the heartbeat changes; STATUS is included in the delta only when DSE's local `maxVersion` for that endpoint is below the STATUS version — which should not persist after the first exchange.

**Root cause of the ~1.3 s periodicity.** UNANSWERED. The confirmed path above explains when `handleStateNormal` is called if STATUS appears in the delta. The confirmed call chain and missing deduplication explain why a single STATUS appearance causes the log. What I cannot confirm from source alone is the exact mechanism that re-introduces STATUS (and DC/RACK) into the gossip delta repeatedly at the observed ~1.3 s cadence. Two candidate mechanisms found but not confirmed:

- CC5's `ApplicationState` enum (Apache Cassandra 5.0) has `STATUS_WITH_PORT` at ordinal 17; DSE's enum has `STORAGE_PORT` at ordinal 17. CC5 publishes `STATUS_WITH_PORT` at startup. If the version-number assignment order at CC5 boot produces a `STATUS_WITH_PORT` version higher than all others, and if DSE's local maxVersion calculation does not account for ordinal-17 entries correctly due to the enum mismatch, STATUS could appear in subsequent deltas.
- A periodic DSE application state (for example `DSE_GOSSIP_STATE` health updates at 60 s intervals) relayed by the two DSE nodes to each other about the CC5 endpoint could temporarily lower an intermediate node's maxVersion snapshot, causing it to include STATUS when constructing a relay delta.

Files searched for the root-cause path: `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1115-1161,1427-1505,1507-1522`; `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:99-121`; `bdp/dse-db/src/java/org/apache/cassandra/gms/HeartBeatState.java`; `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java`; `src/java/org/apache/cassandra/gms/ApplicationState.java` (CC5 tree, for ordinal comparison); `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:100-196`; `bdp/dse-core/src/main/java/com/datastax/bdp/plugin/health/NodeHealthPlugin.java`; `bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java:249-250`.

**States DSE compares to decide nothing changed.** DSE has no such comparison for STATUS. `handleStateNormal` is called unconditionally whenever `onChange(STATUS=NORMAL)` fires; it does not compare the incoming token set or any other field against the previously stored values before logging "state jump to NORMAL" and re-running the full normal-state handling (updatePeerInfo, updateHostId, updateNormalTokens, PendingRangeCalculatorService.update). For non-STATUS states (DC, RACK, SCHEMA, HOST_ID, etc.), `StorageService.onChange` calls specific update methods that individually compare or overwrite the stored value, but none of those gate the "Updating topology" log.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2810-2847,2947-2951,3309-3449`
- `bdp/dse-db/src/java/org/apache/cassandra/locator/TokenMetadata.java:543-558`
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1427-1522`
- `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:109-121`
- `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java`
- `src/java/org/apache/cassandra/gms/ApplicationState.java` (CC5 tree, ordinal comparison)

**Confidence.** HIGH for the call chain and the absence of deduplication. LOW for the specific mechanism that repeats STATUS in the delta at ~1.3 s intervals.

**Notes.** The practical consequence is benign for ring correctness: `handleStateNormal` re-confirms the same tokens and DC/rack values on every call; the token ring does not change. The side effects are extra `PendingRangeCalculatorService.update()` calls and write I/O to `system.peers`. The ~1.3 s cadence slightly exceeds the 1 s gossip interval, consistent with one gossip round plus message-handling latency.

---
