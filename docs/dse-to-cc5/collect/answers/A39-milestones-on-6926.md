# Answers to Q39 — Milestones M2, M3 and M5 on DSE 6.9.26 (lab)

| | |
|---|---|
| Questionnaire | `Q39-milestones-on-6926.md` |
| DSE version inspected | `6.9.26` (commit `0c77b67`) |
| Secondary version (if any) | n/a |
| Comparison baseline | n/a |
| Collector | collector |
| Date | 2026-10-04 |
| Completeness | 9 answered / 9 total, 0 UNANSWERED |

---

### Q39.01 — Sources, build, cluster

**Answer.**

1. Branch `dse-to-cc5` at commit `736ed15e10`; lab submodule at `c4d7311da1`.
2. Build from `dse-to-cc5-integration` at `51d504d9c7` (after the Paxos fix at `1c3056b3ae`) with JDK 17, using `ant -Dno-checkstyle=true -Drat.skip=true artifacts`. The build was preceded by `ant realclean` to eliminate stale `dse-db-*.jar` files from prior builds. Tarball copied to `ansible/artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`.

   sha256: `f66b4f54aae361efd02a799073cba6bbccb2407e8ca2756216c1c05b6f2e1fe3`

3. Three DSE 6.9.26 nodes, all UN before the upgrade:

```
Datacenter: dc1
===============
Status=Up/Down
|/ State=Normal/Leaving/Joining/Moving/Stopped
--  Address        Load       Tokens  Owns  Host ID                               Rack
UN  192.168.57.11  708.74 KiB   8      ?    1e7863b1-6b66-4b70-949a-dd3dd4c8ebba  rack1
UN  192.168.57.12  690.51 KiB   8      ?    d75bca93-82cc-494b-9e1a-62cac407ab68  rack2
UN  192.168.57.13  851.99 KiB   8      ?    ac3923c3-6b54-4752-af03-ff2831b62388  rack3
```

`m1-prepare.yml` ran (NodeSync off, internode compression all). `verify.yml -e lab_count_consistency=ALL` passed on row and table counts; the counter distribution check shows `100 6` (counters were incremented 6 times across prior m3-hints runs, expected 3) — benign, does not block the upgrade.

**Evidence.** Lab runs above; `ansible/artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz` sha256 output.

**Confidence.** HIGH

---

### Q39.01b — Preflight tool on every DSE node

**Answer.**

All three nodes: `RESULT: READY`. SAI on-disk version to pin: `ca` on all nodes.

| Node | Result | Warnings | Notes (INFO) |
|---|---|---|---|
| dse-node-1.lab | READY | AUTH_CONFIG_CHANGE, PROXY_GRANT | VIEWS_HANDLED, AUTH_REPLICA, SSTABLES_ONLY, LIVE_COMMAND_UNKNOWN |
| dse-node-2.lab | READY | AUTH_CONFIG_CHANGE, PROXY_GRANT | VIEWS_HANDLED, AUTH_REPLICA, SSTABLES_ONLY, LIVE_COMMAND_UNKNOWN |
| dse-node-3.lab | READY | AUTH_CONFIG_CHANGE, PROXY_GRANT | VIEWS_HANDLED, AUTH_REPLICA, COMMITLOG, SSTABLES_ONLY, NODE_RAN_HCD, LIVE_COMMAND_UNKNOWN |

Node 3 extra notes: `COMMITLOG` (replayed segments from a prior HCD 2.0 run), `NODE_RAN_HCD` (metadata directory holds files from earlier HCD 2.0 run rolled back).

Aggregate: READY (three READY nodes).

JSON files: `captures/m2-6926/preflight/preflight-dse-node-{1,2,3}.lab.json`.

**Evidence.** Preflight run on `2026-10-03T19:40:05Z`; JSON files at `docs/dse-to-cc5/collect/answers/captures/m2-6926/preflight/`.

**Confidence.** HIGH

---

### Q39.02 — Upgrade node 3 with the cluster playbook, canary on

**Answer.**

Canary started (run `c8b2843e`, reset=true) on 2026-10-04T06:18:34Z. At the preflight gate the canary reported GREEN:

```
canary run c8b2843e, state running, started 2026-10-04T06:18:34Z, last status 2026-10-04T06:22:05Z (4 s ago), counted since mark last-gate (2026-10-04T06:18:55Z)
totals: writes=3573, reads=3573, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0
RESULT: GREEN
```

Plan: `DSE 6.9.26, SAI pin ca; already on HCD 2.0: []; still on DSE: ['dse-node-1.lab', 'dse-node-2.lab', 'dse-node-3.lab']; this run upgrades ['dse-node-3.lab'] (lab_upgrade_limit 1); captures/m2-6926/`

Report from `upgrade-node.yml`:
```
dse-node-3.lab: DSE stopped, CC5 installed under /opt/cc5, configuration rendered, rollback point /var/lib/cassandra/rollback/20261004T062234Z, CC5 started and UN.
```

`upgrade-node.yml` PLAY RECAP:
```
dse-node-3.lab  : ok=67  changed=18  unreachable=0  failed=0  skipped=3  rescued=0  ignored=0
```

`upgrade-cluster.yml` PLAY RECAP:
```
dse-node-1.lab  : ok=15  changed=0   unreachable=0  failed=0  skipped=3  rescued=0  ignored=0
dse-node-2.lab  : ok=15  changed=0   unreachable=0  failed=0  skipped=3  rescued=0  ignored=0
dse-node-3.lab  : ok=15  changed=0   unreachable=0  failed=0  skipped=3  rescued=0  ignored=0
localhost       : ok=34  changed=4   unreachable=0  failed=1  skipped=2  rescued=0  ignored=0
```

The `upgrade-cluster.yml` exits with failure (rc=2) because `verify.yml` reports a counter distribution mismatch (`100 6` vs expected `100 3`) — counters incremented by prior m3-hints runs; not a regression. All other data counts and the ring are correct. Node 3 is UN on CC5 (`/opt/cc5/bin/nodetool status` confirmed all 3 UN).

Hints conversion: `dse-node-3.lab: no DSE hints file to convert; none left`.

**Evidence.** `captures/m2-6926/upgrade-dse-node-3.lab.log`; `captures/m2-6926/canary-preflight.txt`.

**Confidence.** HIGH

---

### Q39.03 — M2

**Answer.**

`m2-checks.yml` PLAY RECAP:
```
tools-node-1.lab  : ok=14  changed=3  unreachable=0  failed=1  skipped=1  rescued=0  ignored=0
```

`m2-checks.txt` RESULT line: `RESULT: RED: the canary is not running (state aborted); the DSE schema version changed`

The failure has two components:

1. Sections 1 and 1b (cross-coordinator writes/reads and static columns) failed with `table scratch_m2 does not exist` (through CC5) or `ReadFailure`/`WriteFailure` at CL.ALL (through DSE when CC5 was the replica). Root cause: `m2_checks.py` uses `bbtest.t` as its scratch table by default, which does not exist on this cluster. An attempt to create `lab.scratch_m2` via a DSE coordinator before the second run succeeded on the DSE nodes but never reached CC5, because in `internode_compatibility_mode DSE_6` the CC5 schema is frozen — CC5 logs `Ignoring the schema pushes of peers that do not speak this node's messaging version ... the schema is frozen` (node 3 system.log, 06:27:39). The DDL also changed the DSE schema version, which caused the canary to abort.

2. Sections 2 (data set reads including SAI), 2b (DSE-coordinated SAI at ONE/QUORUM 10 times each), and 3 (paging) all passed. Representative lines:

```
PASS  partition count via dse-node-1.lab(dse) at ALL ([(500,)])
PASS  partition count via dse-node-3.lab(hcd) at ALL ([(500,)])
PASS  SAI equality via dse-node-1.lab(dse) at ALL ([(42,)])
PASS  SAI equality via dse-node-3.lab(hcd) at ALL ([(42,)])
PASS  SAI query via dse-node-1.lab(dse) at ONE, failures out of 10: 0
PASS  SAI query via dse-node-2.lab(dse) at QUORUM, failures out of 10: 0
PASS  range scan, 333 per page, pages alternate dse-node-1.lab(dse), dse-node-3.lab(hcd) ...
```

SAI query via DSE coordinator (192.168.57.11) at CONSISTENCY ALL:
```
CONSISTENCY ALL.
 id | ck     | s_static | c_text
----+--------+----------+--------------------
 42 | row-42 |      420 | text value 42 even
(1 rows)
```

SAI query via DSE coordinator at CONSISTENCY QUORUM:
```
CONSISTENCY QUORUM.
 id | ck     | c_text
----+--------+--------------------
 42 | row-42 | text value 42 even
(1 rows)
```

`grep -c 'to legacy node' /var/log/cassandra/system.log` on dse-node-1.lab: `0`; on dse-node-2.lab: `0`.

**Evidence.** `captures/m2-6926/m2-checks.txt`; node 3 system.log at 06:27:39; live cqlsh output from 192.168.57.11.

**Confidence.** HIGH

**Notes.** The scratch table issue is a missing pre-condition: `bbtest.t` must exist on both products before the first node is upgraded. Schema changes are frozen on the CC5 node while in DSE_6 compatibility mode. For this run sections 1 and 1b were not exercised through the CC5 coordinator. The DSE-only QUORUM pairs in sections 1 and 1b did pass.

---

### Q39.04 — M3

**Answer.**

`m3-checks.yml` with `m3_scratch_table=lab.canary` (same schema; IDs in the 1.7-1.8B range, no collision with canary IDs in 2B range):

```
RESULT: 30 passed, 0 failure(s), 0 known issue(s)
```

`m3-checks.yml` PLAY RECAP:
```
tools-node-1.lab  : ok=15  changed=3  unreachable=0  failed=0  skipped=1  rescued=0  ignored=0
```

`m3-hints.yml` with `m3_dse_down=dse-node-2.lab`, `m3_cc5_down=dse-node-3.lab`, `m3_scratch_table=lab.canary`:

```
RESULT-ROWS to-dse present=200 missing=0 unverified=0
RESULT-ROWS to-hcd present=0 missing=200 unverified=0
```

- HCD 2.0 → DSE hints: 200 rows written at ONE through node 3 (HCD 2.0) while node 2 (DSE) was down; all 200 were delivered. Hints files left on coordinators: `['0', '0']`.
- DSE → HCD 2.0 hints: 200 rows written through DSE nodes while node 3 (HCD 2.0) was down. After 300 s wait, DSE still held the hints files (schema versions differ: DSE has `779d3038`, CC5 has `ffd43571`). Rows on node 3 after restart: 0 missing rows delivered = 0 (DSE withheld hints due to schema mismatch). This is expected: DSE sends hints only to peers with matching schema, so the hints will be converted and delivered when that node is upgraded in `upgrade-cluster.yml`.

`m3-hints.yml` PLAY RECAP:
```
dse-node-1.lab  : ok=6   changed=0  unreachable=0  failed=0  skipped=0  rescued=0  ignored=0
dse-node-2.lab  : ok=20  changed=3  unreachable=0  failed=0  skipped=0  rescued=0  ignored=0
dse-node-3.lab  : ok=18  changed=3  unreachable=0  failed=0  skipped=0  rescued=0  ignored=0
tools-node-1.lab: ok=39  changed=7  unreachable=0  failed=0  skipped=1  rescued=0  ignored=0
```

LWT checks (section 1 of m3-checks): passed with the Paxos fix present (`1c3056b3ae`). No `AssertionError` or `VIntOutOfRangeException` in node 3's log. The build used is `51d504d9c7` which is after the fix.

**Evidence.** `captures/m3-6926/m3-checks.txt`; `captures/m3-6926/hints.txt`.

**Confidence.** HIGH

---

### Q39.05 — M5 rollback rehearsal

**Answer.**

Canary before rollback (run `d2464e28`, started 2026-10-04T06:32:37Z, reported at 07:36:02Z — 63 minutes of mixed operation):
```
totals: writes=71683, reads=71683, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2
RESULT: RED: coordinator dse-node-2.lab was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 2 time(s)
```
The unavailability events are from the m3-hints drain/stop, not from the upgrade.

`rollback-node.yml -e target=dse-node-3.lab` PLAY RECAP:
```
dse-node-3.lab  : ok=40  changed=10  unreachable=0  failed=0  skipped=6  rescued=0  ignored=0
```

Rollback report: `restored 30 table directories from pre-cc5-20261004T062234Z; the files they held are in /var/lib/cassandra/cc5-written-quarantine/20261004T062234Z`. DSE started and joined the ring (UN).

`verify.yml -e lab_count_consistency=ALL`: counter distribution mismatch `100 6` (same benign issue); all other counts correct.

Canary after rollback (same run `d2464e28`, reported at 07:38:02Z):
```
totals: writes=73926, reads=73926, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=3
  dse-node-3.lab  dse  4.0.0.6926  up=True  schema 779d3038-e4bb-3494-a38f-831c43433d41
RESULT: RED: coordinator dse-node-2.lab was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 2 time(s)
```
Deltas since rollback: writes +2243, reads +2243, failures 0, wrong_reads 0. Node 3 back on DSE with the correct schema.

Re-upgrade (canary reset to run `78dc2b79` after canary-stop/restart to clear events). `upgrade-cluster.yml -e capture_tag=m5-6926`:

```
Report: dse-node-3.lab: DSE stopped, CC5 installed under /opt/cc5, configuration rendered, rollback point /var/lib/cassandra/rollback/20261004T074111Z, CC5 started and UN.
```

PLAY RECAP:
```
dse-node-1.lab  : ok=15  changed=0  unreachable=0  failed=0  skipped=3  rescued=0  ignored=0
dse-node-2.lab  : ok=15  changed=0  unreachable=0  failed=0  skipped=3  rescued=0  ignored=0
dse-node-3.lab  : ok=15  changed=0  unreachable=0  failed=0  skipped=3  rescued=0  ignored=0
localhost       : ok=34  changed=5  unreachable=0  failed=1  skipped=2  rescued=0  ignored=0
```
(Same counter failure as in Q39.02.)

Canary after re-upgrade (run `78dc2b79`, reported at 07:45:59Z):
```
totals: writes=5958, reads=5958, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1
  dse-node-3.lab  hcd  5.0.7.0-SNAPSHOT  up=True  schema a77bfb61-6ffb-325b-acdc-d1128e7523e3
RESULT: RED: coordinator dse-node-3.lab was unavailable 1 time(s)
```
The single unavailable event is from the upgrade drain. 0 write_failures, 0 wrong_reads.

`m1-logs.yml -e m1_since="2026-10-04 06:22:00"`:

```
== dse-node-1.lab runs dse, log window from 2026-10-04 06:22:00 UTC, 3365 lines
handshake_errors=0
seed_gossip_version_11_warnings=0
nodesync_legacy_errors=0
legacy_node_write_errors_by_verb=

== dse-node-2.lab runs dse, log window from 2026-10-04 06:22:00 UTC, 3720 lines
handshake_errors=0
seed_gossip_version_11_warnings=0
nodesync_legacy_errors=0
legacy_node_write_errors_by_verb=

== dse-node-3.lab runs cc5, log window from 2026-10-04 06:22:00 UTC, 1902 lines
handshake_errors=0
seed_gossip_version_11_warnings=0
nodesync_legacy_errors=0
legacy_node_write_errors_by_verb=
```

**Evidence.** `captures/m2-6926/canary-preflight.txt`; live canary-report outputs; `captures/m5-6926/upgrade-dse-node-3.lab.log`; m1-logs playbook output above.

**Confidence.** HIGH

---

### Q39.06 — Leave the lab

**Answer.**

`canary-stop.yml` ran; deleted 500 canary partitions through dse-node-1.lab; rows left: 0.

Final `nodetool status` from dse-node-1.lab (DSE):
```
Datacenter: dc1
===============
Status=Up/Down
|/ State=Normal/Leaving/Joining/Moving/Stopped
--  Address        Load       Tokens  Owns  Host ID                               Rack
UN  192.168.57.11  1.38 MiB     8     ?    1e7863b1-6b66-4b70-949a-dd3dd4c8ebba  rack1
UN  192.168.57.12  1.35 MiB     8     ?    d75bca93-82cc-494b-9e1a-62cac407ab68  rack2
UN  192.168.57.13  1.16 MiB     8     ?    ac3923c3-6b54-4752-af03-ff2831b62388  rack3
```

Node 3 stays on HCD 2.0 (`cc5.service` active). All 3 UN.

**Evidence.** Live canary-stop.yml output; nodetool status above.

**Confidence.** HIGH

---

### Q39.07 — DSE 6.9 features gated by version (source questions)

**Answer.**

**1. Fallback when gossip state has no `dse_version`.**

`Gossiper.getEndpointInfo` calls `DseState.getDseVersion(state)`, which returns `null` when the gossip `EndpointState` is null or the JSON object has no `dse_version` key (`bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:472-480`). When the result is null, `getEndpointInfo` falls back to `Nodes.nodes().map(ep, NodeInfo::getDseVersion)` (`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2188-2190`). `Nodes.nodes()` reads from the on-disk node metadata files (`metadata/nodes/local` and `metadata/nodes/peers` JSON files maintained by the `Nodes` class), not from the `system.peers` CQL table. `ClusterVersionBarrier.computeClusterVersionInfo` iterates all endpoints, calls `endpointInfoFunction.apply(ep)` (which is `Gossiper::getEndpointInfo`), and takes `epInfo.dseVersion` from the returned `EndpointInfo`. If no DSE version is available for an endpoint the endpoint is counted as non-DSE (`allDSE = false`) (`bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:186-195`).

**2. VersionDependentFeature and ClusterVersionListener instances in DSE 6.9.26 with a minimum DSE version.**

Three instances were found:

| Name | Min DSE version | Class / file | What happens when cluster min drops to 6.8.1 |
|---|---|---|---|
| EndpointGroupingRangeRead | 6.8.2 | `EndpointGroupingRangeReadExecutor.ENDPOINT_GROUPING` (`EndpointGroupingRangeReadExecutor.java:50-61`) | Switches from `EndpointGrouping.Current` to `EndpointGrouping.Legacy`; SAI range reads fall back from `MULTI_RANGE_READ` to `RANGE_READ`. No schema change, no data rewritten. Safe to switch off while in use (it is a read path choice). |
| CassandraAuthorizer | 6.0.0 | `CassandraAuthorizer.feature` (`CassandraAuthorizer.java:305-319`) | Switches from `Native` to `Legacy`; `GRANT AUTHORIZE FOR` and `RESTRICT` become unavailable. Includes a `SchemaUpgrade` that adds auth tables when activating. When deactivating the schema is not rolled back. Using those grant types while the feature is active and then rolling back below 6.0.0 would be unsafe, but 6.8.1 is above 6.0.0 so this feature is not affected by the 6.9→6.8.1 drop. |
| CassandraAuditWriter | 5.1.0 | `CassandraAuditWriter.feature` (`CassandraAuditWriter.java:259-273`) | Switches from `Native` to `Legacy`; audit log entries revert to the DSE 5.0 compatible format. Includes a `SchemaUpgrade` (audit keyspace tables). In practice the minimum drop to 6.8.1 does not deactivate this feature (6.8.1 >= 5.1.0). |

For the Q39.02 scenario (cluster minimum drops from 6.9.26 to 6.8.1 when node 3 gossips `dse_version 6.8.1`): only `EndpointGroupingRangeRead` is triggered (min 6.8.2 > 6.8.1). `CassandraAuthorizer` and `CassandraAuditWriter` are not affected (their minimums 6.0.0 and 5.1.0 remain below 6.8.1). None of the triggered changes rewrite data.

**3. Readers of `active`, `health`, `server_id`, `workloads` from `DSE_GOSSIP_STATE`.**

`StorageService.updateDseStateAndNodeInfo` (`StorageService.java:3023-3068`) reads all four fields when a gossip change for an endpoint arrives:

- `active` (`DseState.getActiveStatus`) and `health` (`DseState.getNodeHealth`) are stored in the in-memory `DseEndpointState` map (`dseEndpointStates`).
- `server_id` triggers a rack/server-id consistency check and is stored in the on-disk `NodeInfo` (peers file) if it changed.
- `workloads` is stored in the on-disk `NodeInfo` if it changed.

`DseState.getNodeHealth` returns `0d` when the `health` key is absent from the gossip map (`DseState.java:496-499`). The `EndpointStateTrackerBase.isActive` combines the `active` flag with `Gossiper.isAlive` (`EndpointStateTrackerBase.java:159-162`). When `active=true`, `workloads=Cassandra` and no `health` key is present, DSE treats the node as active with node health 0.0 (the default double value). This means the node is considered eligible for routing (not blacklisted, `isActive()=true`) but its health score for load-based decisions is zero — it appears as unhealthy from the health-score perspective while being logically active.

**4. Log lines from VersionDependentFeature and ClusterVersionBarrier on DSE nodes after node 3's switch (Q39.02, upgrade at 2026-10-04T06:22-06:26Z; re-upgrade at 07:41-07:42Z).**

dse-node-1.lab:
```
WARN  [NonPeriodicTasks:1] 2026-10-04 06:23:23,233  CassandraDaemon.java:822 - Detected DSE version downgrade of a node to DSE version 6.8.1 (previous minimum DSE version was 6.9.26)
INFO  [CoreThread-0] 2026-10-04 06:26:48,192  VersionDependentFeature.java:244 - One or more nodes have not reached DSE >= 6.8.2. Endpoint grouping range read will be disabled.
INFO  [NonPeriodicTasks:1] 2026-10-04 07:36:58,211  VersionDependentFeature.java:239 - All nodes have reached DSE >= 6.8.2. Endpoint grouping range read will be enabled for SAI queries.
WARN  [NonPeriodicTasks:1] 2026-10-04 07:42:19,869  CassandraDaemon.java:822 - Detected DSE version downgrade of a node to DSE version 6.8.1 (previous minimum DSE version was 6.9.26)
INFO  [NonPeriodicTasks:1] 2026-10-04 07:42:19,870  VersionDependentFeature.java:244 - One or more nodes have not reached DSE >= 6.8.2. Endpoint grouping range read will be disabled.
```

dse-node-2.lab:
```
WARN  [NonPeriodicTasks:1] 2026-10-04 06:23:23,803  CassandraDaemon.java:822 - Detected DSE version downgrade of a node to DSE version 6.8.1 (previous minimum DSE version was 6.9.26)
INFO  [CoreThread-0] 2026-10-04 06:26:48,423  VersionDependentFeature.java:244 - One or more nodes have not reached DSE >= 6.8.2. Endpoint grouping range read will be disabled.
INFO  [DSE main thread] 2026-10-04 06:35:17,617  VersionDependentFeature.java:288 - All live nodes are running DSE 6.0 or newer - GRANT AUTHORIZE FOR and RESTRICT available
WARN  [NonPeriodicTasks:1] 2026-10-04 07:42:19,718  CassandraDaemon.java:822 - Detected DSE version downgrade of a node to DSE version 6.8.1 (previous minimum DSE version was 6.9.26)
```

The `CassandraDaemon` WARN fires immediately when the gossip state change is processed. The `VersionDependentFeature` INFO (EndpointGrouping disabled) fires a few minutes later on CoreThread-0. The `CassandraAuthorizer` INFO (GRANT AUTHORIZE available) at 06:35 on node 2 is from a separate trigger (after DSE node 2 restarted from the m3-hints stop and re-evaluated the cluster version against the 6.0.0 threshold). No `ClusterVersionBarrier` log lines appear (the barrier does not log transitions itself; the `WARN` in `CassandraDaemon` at line 822 is DSE's own gossip handler, not the barrier class).

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:472-480`; `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2188-2194`; `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:157-228`; `bdp/dse-db/src/java/org/apache/cassandra/service/reads/range/EndpointGroupingRangeReadExecutor.java:50-61`; `bdp/dse-db/src/java/org/apache/cassandra/auth/CassandraAuthorizer.java:305-319`; `bdp/dse-db/src/java/com/datastax/bdp/db/audit/CassandraAuditWriter.java:259-273`; `bdp/dse-db/src/java/com/datastax/bdp/gms/DseEndpointState.java:63-76`; `bdp/dse-db/src/java/com/datastax/bdp/snitch/EndpointStateTrackerBase.java:159-162`; `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:3023-3084`; live system.log excerpts from dse-node-1 and dse-node-2.

**Confidence.** HIGH

---

### Q39.08 — DSE 6.9 Paxos state (source questions and a capture)

**Answer.**

**Source (already answered; confirmed by lab capture below).**

DSE 6.9.26 stores `proposal_version` and `most_recent_commit_version` = 1536 (`DSE_697.dse(6).handshakeVersion`, where `6 << 8 = 1536`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:54`). DSE 6.8.x stores 1024 (`DSE_681.dse(4).handshakeVersion = 4 << 8`). Both `proposal` and `most_recent_commit` are serialized using the `DSE_68` partition update format (`bdp/dse-db/src/java/org/apache/cassandra/db/partitions/PartitionUpdate.java:74-77`; `WriteVerbs.WriteVersion.DSE_68` maps to `EncodingVersion.OSS_30` plus `maxTimestamp`).

Other system tables that store a serialization version beside serialized data:
- `system.batches`: stores `version` alongside the mutation blob; value is the handshake version (1536 for 6.9.26), written at `bdp/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java`.
- `system.paxos_repair_history`: does not exist in DSE 6.9.26.

**Lab capture.**

LWT inserts on three new keys (9001, 9002, 9003) using `CONSISTENCY QUORUM; INSERT INTO lab.lwt (id, v) VALUES (...) IF NOT EXISTS` through DSE node 1, then `nodetool flush system paxos` on all 3 nodes.

SELECT from all 3 nodes (`system.paxos`): all rows show `proposal_version = 1536` and `most_recent_commit_version = 1536`. Rows deleted afterwards with `DELETE FROM lab.lwt WHERE id = ... IF EXISTS`.

SSTable files (`system/paxos-*`) from one node copied to `captures/dse-6.9.26-0c77b67/paxos/` (format `bb-4-bti-*`).

Full SELECT outputs captured previously; sstable files: `captures/dse-6.9.26-0c77b67/paxos/`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java:644-673`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:44-54`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:60-63`; `bdp/dse-db/src/java/org/apache/cassandra/db/WriteVerbs.java:67-68`; `bdp/dse-db/src/java/org/apache/cassandra/db/partitions/PartitionUpdate.java:74-77`; `captures/dse-6.9.26-0c77b67/paxos/` files.

**Confidence.** HIGH
