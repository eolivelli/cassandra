# Review of A32, A33 and A34 (received 2026-09-28)

Same method and verdict scale as `REVIEW-ROUND1.md` and `REVIEW-ROUND2.md`.

## A34 — M1 on DSE 6.9.26

**Verdict: M1 reached on DSE 6.9.26**, with one caveat on the soak (below). Build `39e06bfe6b` (before the SAI pin
enforcement; the lab playbook pinned `ca`).

| Item | Verdict | Notes |
|---|---|---|
| Q34.01–03 sources, cluster, prepare | CONFIRMED | 3 nodes UN, one schema version, NodeSync off, `internode_compression: all`. |
| Q34.04 upgrade, pin `ca` | CONFIRMED | |
| Q34.05 data through both products | CONFIRMED | Two schema versions as designed, counts right at ALL through DSE and through the upgraded node. |
| Q34.06 view checks | CONFIRMED | 12 PASS, 0 failures: the `.v` translation works against DSE 6.9.26 too. |
| Q34.06b SAI files | CONFIRMED | The upgraded node wrote `SAI+ca+` files only. |
| Q34.07 restart and logs | CONFIRMED, NEW FACT | `handshake_errors=0` on the DSE nodes, peers at 11. **DSE 6.9.26 completes its flagged handshake on the same socket**: the upgraded node identified both peers by `DSE-flagged first handshake message`, which DSE 6.8.65 never did (it closes that socket and reconnects at 11). No `Seed gossip version is 11` warning on 6.9.26. |
| Q34.08 soak, 145 min | CONFIRMED WITH A CAVEAT | The Q32 playbook ran during the soak (09:21 and 10:01) against node 3 while it ran HCD 2.0: it drained HCD 2.0 through `nodetool` and tried to start DSE on the same host (refused: `Unsupported commit log version 7`). Node 3's log shows HCD 2.0 restarts at 09:54 and 10:16 and ERRORs (`COMMIT-LOG-ALLOCATOR` exception ×6, `JVM state determined to be unstable` ×5, `Exception encountered during startup` ×5): a test-procedure accident, not a product fault, but the clean part of the soak is 10:16–11:42 (86 min) at most. Q35.01 asks for the details and a clean re-run. The `types_all` count of 301 is the Q34.06b test row (our procedure did not delete it). |
| Q34.09 rollback | CONFIRMED | DSE started, one schema version, no ERROR after the start, **no SAI rebuild; DSE 6.9.26 read the `ca` files the upgraded node wrote**. |
| Q34.10 NodeSync off for good | IMPORTANT, ACCEPTED | `nodesync: enabled: false` in `cassandra.yaml` keeps the service off across restarts; `nodetool nodesyncservice disable` is in memory only. Runbook step updated (both: the yaml key for restarts, `nodetool` to avoid a restart). |
| Requests refused (upgrade) | NEW FACT | 7103 DSE schema pulls answered empty in about 4 hours (6.8.65: 151 in six hours): DSE 6.9.26 retries its pull much more often. Harmless (no merge, no error) but worth a runbook line and a look at the log volume (Q35.02). |

## A33 — mixed-phase behaviour

| Item | Verdict | Notes |
|---|---|---|
| Q33.01 `RESTRICT`/`AUTHORIZE FOR` only in `role_permissions` (`restricted`, `grantables`); a restriction on any role or parent resource wins | CONFIRMED (matches stage 9's check) | Nothing to change. |
| Q33.02 RLAC: `dse.yaml` `authorization_options.allow_row_level_security`; the only table extension key is `DSE_RLACA` (value = the tenant column name); search/graph write no extension keys; `rows/<target>/data/<ks>/<table>` resources | IMPORTANT, ACCEPTED | Decision 3d: the extensions check now refuses on `DSE_RLACA` and stops warning on other keys (stage 9 follow-up). The preflight tool also reads `allow_row_level_security`. |
| Q33.03.1 DSE acks a HINT it accepts (`AckedRequest`, empty payload), no ack when it drops one | **CONTRADICTS A03** ("HINT one-way", basis of stage 7's `HintsSentWithoutAcknowledgement`) | Must be resolved for the OSS dialect specifically (Q35.03) and checked in the lab before stage 7 changes; the mandatory repair after the flag drop covers the risk meanwhile. |
| Q33.03.2 DSE's dispatcher waits for an ack per hint | PLAUSIBLE | Moot during the mixed phase given .3. |
| Q33.03.3 DSE dispatches hints only to peers with the same schema version | CONFIRMED (matches the lab: DSE holds back hints for upgraded nodes) | Runbook: hints to upgraded nodes accumulate on DSE nodes; the repair after the flag drop is mandatory (already there). |
| Q33.04 responses routed by id only; unknown id dropped silently; ECHO/TRUNCATE/SCHEMA responses use verb 23 | ACCEPTED | Routing by id means our response verb id choice cannot break DSE. |
| Q33.05.1–3, .5 digest `OSS_30`, GROUP BY ordinals, `ColumnFilter` 0x03, paging state | CONFIRMED (match stage 7 and A13) | |
| Q33.05.4 DSE accepts map-entry range predicates (`MapSliceRestriction`) | NEW FACT, MEDIUM | Our read guard refuses them towards DSE replicas. Kept (safe) until the row-filter serialization at 11 is checked; listed as a mixed-phase limitation. |
| Q33.06 DSE 6.9 reads `ca`, `ba`, `aa`; 6.8 only `aa` | CONFIRMED (and by A34 Q34.09 and our 6.8.65 lab run) | Matches decision 3h. |

## A32 — 6.9.26 commit log and hints fixtures

| Item | Verdict | Notes |
|---|---|---|
| Q32.01–02 `CommitLog-680-1790581074756.log.gz`, a `-v1.hints` file, table id `bd1016f0-bb1d-11f1-afdb-fb0517c9d423`, UDT `addr` | ACCEPTED | Stage 0/10 follow-up: add them to `DseFixturesTest` and the replay tests (the two tests skipped until now). The hints file grew between two runs (55 037 → 109 526 bytes): the tests must not assume a row count; the table id and UDT are enough. |
| Play 3 failure: DSE refuses to start on a node holding HCD 2.0 commit log segments (`Unsupported commit log version 7`) | NEW FACT, IMPORTANT FOR THE RUNBOOK | Confirms that the rollback must remove `CommitLog-7-*` (stage 10 does) and that **DSE must never be started on an upgraded node**: the runbook disables DSE after the upgrade and adds a systemd drop-in with `RefuseManualStart=yes` (a mask fails
when the unit file lives in `/etc/systemd/system`), removed only by the rollback; lab `5791e16`, tested both ways. |

## A35 — follow-up (received 2026-09-28)

| Item | Verdict | Notes |
|---|---|---|
| Q35.01 part 1: the six DSE start attempts (09:21 ×3, 10:01 ×3) failed on `Unsupported commit log version 7`; HCD 2.0 was drained by the fixture playbook and restarted by hand at 09:54 and 10:16 | CONFIRMED, closes the soak caveat | The ERRORs in node 3's log were DSE's, not HCD 2.0's. Guarded now by the systemd drop-in (runbook §3). |
| Q35.01 part 2: clean soak 12:57–14:58 (121 min), build `2d6a26e3f4`, no other playbook | **CONFIRMED: M1 on DSE 6.9.26 fully reached** | No ERROR on any node, `handshake_errors=0`, counts right at ALL (the 301st `types_all` row is the Q34.06b test row), compatstatus `SAI version pinned: ca, derived from DSE 6.9`. New: DSE 6.9.26 also completes a plain first message at 12 on the same socket (identified as `pre-4.0 first handshake message requesting version 12`); 6.8.65 abandons it. |
| Q35.02 DSE 6.9 schedules a schema pull per gossip event for a peer with another schema version (`PullRequestScheduler`, no de-duplication, 60 s delay, `-Dcassandra.migration_delay_in_ms`), DEBUG only; 6.8 kept one pending pull per peer | ACCEPTED | Harmless per pull (answered empty), but the volume grows with (DSE nodes × upgraded nodes): runbook line; stage 11 measures it on the lab and the preflight/runbook sizing notes it. Publishing DSE's schema version from upgraded nodes would stop the pulls but also open DSE's hint delivery and schema agreement to us: not pursued without a separate decision. |
| Q35.03 HINT is an `AckedRequest` in DSE at every dialect: DSE answers a HINT from an OSS peer with `REQUEST_RESPONSE` (verb 4, empty payload) and waits for an ack when it sends one | **ACCEPTED, A03 WRONG** | Stage 7 follow-up: hints this software sends to a DSE node must wait for DSE's acknowledgement (a hint DSE drops is not acknowledged and must stay in the hints file), instead of counting as delivered when sent; check first whether the schema-version gate lets them flow at all, then verify in the lab. |

## A36 — on-disk detection for the preflight tool (received 2026-09-28)

**Verdict: ACCEPTED as the detection spec of stage 12b**, with one contradiction to settle.

| Item | Verdict | Notes |
|---|---|---|
| Q36.01 workloads in `nodes/local` (`workloads` set, `graph`, legacy `workload`) and per peer in `nodes/peers`; startup flags leave no other file trace | ACCEPTED | One node's `nodes/peers` gives every node's workload: the aggregate can cross-check. |
| Q36.02 Search: `system_schema.indexes` custom index `com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex` (every node), `solr_admin` keyspace, `solr.data/` directories (Search nodes only) | ACCEPTED | |
| Q36.03 Graph: non-null `system_schema.keyspaces.graph_engine` (`Core`, `Classic`); no graph system keyspace | ACCEPTED | |
| Q36.04 Analytics/DSEFS keyspaces `dse_analytics`, `HiveMetaStore`, `dsefs` (or `dsefs_options.keyspace_name`), `cfs`, `cfs_archive`; `dse.yaml` `dsefs_options`, `spark_*` | ACCEPTED, WITH A NUANCE | `dse_analytics` can exist without real use: the tool blocks on non-empty data in these keyspaces and warns on empty ones (they must be dropped before the upgrade, the runbook says how). |
| Q36.05 Advanced Replication: `dse_advrep` keyspace, rows in its `advrep_*_config` tables, `advanced_replication_options.enabled`; tiered storage: `compaction['class'] = org.apache.cassandra.db.compaction.TieredCompactionStrategy`, `tiered_storage_options` | ACCEPTED | Generalised in the tool: any compaction, compression or index class in `system_schema` that HCD 2.0 cannot load blocks. |
| Q36.06 `cassandra.yaml` `authenticator`/`authorizer`/`role_manager` with `com.datastax.bdp.*`; `dse.yaml` schemes `ldap`/`kerberos`, `role_management_options.mode: ldap`, `allow_row_level_security` | ACCEPTED | `DseAuthenticator` with only the internal scheme maps to `PasswordAuthenticator` (a configuration change, not a blocker). |
| Q36.06 proxy grants stored "as a bit mask" in `role_permissions.permissions` | **CONTRADICTS A21** (DSE stores permission names as text, e.g. `PROXY.LOGIN`, which stage 4 already parses) | Our stage 4 code and the lab rows are text; to confirm in the next round. The tool reads the names. |
| Q36.07 JavaScript UDFs: `system_schema.functions.language = 'JavaScript'`; continuous paging leaves no trace on disk; `insights_options`; no other `com.datastax.bdp.*` class in `system_schema` | ACCEPTED | Compare `language` case-insensitively; continuous paging stays a runbook item (driver settings), not a tool check. |
| Q36.08 release in `nodes/local` (`dse_version`, `release_version`) and `<dse home>/ds_version.txt`; identity from `cassandra.yaml` `cluster_name` + `cassandra-rackdc.properties`, or `nodes/local` | ACCEPTED | |

**A36 erratum (2026-09-28):** `solr_admin` exists on every DSE node whatever its workload (6.9.26 schema of A27, lab
6.8.65 Cassandra-only cluster); its presence says nothing about Search. `dse_leases` also exists without Analytics
(lab 6.8.65).

**A32 erratum (2026-09-28, from the fixture tests):** the 6.9.26 hints file holds the hints of both playbook runs:
node 3 was already running this software during the runs and DSE kept the first run's hints for it (it sends hints
only to peers with its own schema version, A33 Q33.03); they were not re-delivered. The segment holds the fixture
writes of both runs (2 × 203 mutations) and six batchlog updates.

## A37 — grant storage (lab, received 2026-10-03)

| Item | Verdict | Notes |
|---|---|---|
| `permissions` is `set<text>` of names (`MODIFY`, `PROXY.LOGIN`, `PROXY.EXECUTE`); A36's "bit mask" wrong, A21 right | CONFIRMED | Matches stage 4. |
| DSE 6.9.26 stores `GRANT MODIFY` as `MODIFY` (with a deprecation warning: "replaced with the UPDATE, TRUNCATE permissions"), on table, keyspace and all keyspaces; REVOKE deletes the row when the set empties | NEW FACT | 6.8.65 stored `UPDATE`+`TRUNCATE` (lab M1). Stage 4 already reads `MODIFY` as is and maps the pair; nothing to change. |

## A38 — verbs refused to an OSS peer, SAI, gossip churn (received 2026-10-03)

| Item | Verdict | Notes |
|---|---|---|
| Q38.01 only `READS.MULTI_RANGE_READ` and `READS.NODESYNC` have no OSS mapping; DSE logs ERROR, closes and reconnects (100 ms backoff), backlog retried | ACCEPTED | Matches the lab. |
| Q38.02 SAI uses `MULTI_RANGE_READ` only while `ENDPOINT_GROUPING` is supported, i.e. every live endpoint gossips a DSE version (`DSE_GOSSIP_STATE`); otherwise plain `RANGE_READ`; override `-Ddse.disable_endpoint_group_range_reads=true` | **IMPORTANT** | Our node gossips no DSE version, yet the lab DSE used `MULTI_RANGE_READ`: DSE believes node 3 is DSE. Stage 8 investigation (with the topology churn). Fallback: the JVM property on DSE nodes (runbook). |
| Q38.03 `handleStateNormal` runs on every `onChange(STATUS)`, no deduplication; the repeating trigger is UNANSWERED (candidates: ordinal 17 mismatch, relayed DSE state) | PARTLY ANSWERED | Stage 8 investigation in progress. |

## A39 — M2, M3 and M5 on DSE 6.9.26 (received 2026-10-04)

**Verdict: M3 reached on DSE 6.9.26; M5 reached with caveats; M2 not reached** (the cross-product writer/reader pairs
and static-column checks of sections 1/1b never ran through HCD 2.0). Build `51d504d9c7` (Paxos fix and
`--paxos-rollback` in), lab `c4d7311`. Reviewed against the commit's preflight JSONs and the 6.9.26 `system.paxos`
sstable (from node 1: its `Statistics.db` names host id `1e7863b1…`); the other captures the answer cites
(`captures/m2-6926/m2-checks.txt`, `upgrade-dse-node-3.lab.log`, `canary-preflight.txt`, `captures/m3-6926/`,
`captures/m5-6926/`, the aggregate preflight output) are **not in the commit**, so the RESULT lines below are the
collector's quotes only.

| Item | Verdict | Notes |
|---|---|---|
| Q39.01 build, cluster, `m1-prepare`, `verify` | CONFIRMED, ONE CLAIM WRONG | sha256 recorded, 3 nodes UN on 6.9.26. **The explanation of the counter failure (`100 6`) is wrong**: `m3-hints.yml` never writes `lab.counters`, and `m3-checks.yml` increments partitions of its own (ids ≥ 1.6e9) and deletes them. Every counter at exactly twice the data set's 3 increments points at a second load of the data set (likely `dataset.yml` re-run when `lab.canary` was added to it on 2026-10-02; counter increments are not idempotent), **but** on the node of the Q39.08 capture `in_progress_ballot` equals `most_recent_commit_at` on all 100 `lab.lwt` rows of the 2026-09-28 load, which a second load's LWT prepares would have moved (unless node 1 missed the second load, being down at the time). Not proven either way: a lost or doubled counter update in a mixed run must be excluded (Q40.02). Lab fix below. |
| Q39.01b preflight | CONFIRMED, see §2f below | READY ×3, SAI `ca`, one schema version `e3cc4c7c`; aggregate READY quoted, output not committed. |
| Q39.02 upgrade of node 3 | CONFIRMED | Canary GREEN at the gate, recap clean; `upgrade-cluster.yml` rc 2 from the counter check only; "no DSE hints file to convert". |
| Q39.03 M2 | **NOT REACHED** | Sections 2, 2b, 3 pass (data set and SAI through both products at ALL, DSE-coordinated SAI at ONE/QUORUM 10×, paging alternating products), `to legacy node` 0 on both DSE nodes, the two SAI outputs through a DSE coordinator are right (row 42). Sections 1/1b failed on the missing scratch table `bbtest.t` (a lab default only our 6.8.65 cluster has: lab issue). **The workaround broke the procedure**: `CREATE TABLE lab.scratch_m2` through a DSE node during the mixed phase (runbook §1 item 5 forbids DDL) changed the DSE schema version (`e3cc4c7c` → `779d3038`), aborted the canary (as designed, A15), and never reached node 3 (frozen schema, logged as designed). Through node 3 sections 1/1b were not exercised at all; M2 must be re-run (Q40.01). Since node 3 was rolled back and re-upgraded after the DDL, it now holds `lab.scratch_m2` (its schema version moved `ffd43571` → `a77bfb61`), so the re-run can use it if its columns fit. |
| Q39.04 M3 | CONFIRMED | 30/30 with `lab.canary` as scratch (disjoint ids). Hints HCD 2.0 → DSE 200/200 delivered (as on 6.8.65). DSE → HCD 2.0 withheld (0/200): expected and documented, see §2a. LWT checks pass with the fix, but on fresh partitions only: **no LWT touched the 1536-tagged rows DSE left on node 3** (ids 0–99 and 9001–9003 of `lab.lwt`); the offline decoding is now verified (§3) but the live path is not (Q40.03, deadline 2026-10-08 07:35 UTC, when the ids 0–99 rows expire). |
| Q39.05 M5 | CONFIRMED WITH CAVEATS | 63 min mixed, 71 683 writes/reads before, 0 failures and 0 wrong reads at every report (every report RED on `coordinator_unavailable` 2/3/1, the m3-hints stops and the drain; this M5 counts toward the stage 11 gate only once a run reports GREEN apart from the planned stops); rollback restored 30 table directories, DSE rejoined with the cluster's schema; re-upgrade clean; `m1-logs` clean. Caveats: the canary was reset before the re-upgrade (totals since then only); the rollback did not run `dsepreflight --paxos-rollback` (runbook §4 steps 5–6; the lab playbook does not call it yet), so the 6.9 Paxos rollback steps were rehearsed offline only (§3); no ERROR/WARN summary of node 3 beyond the four `m1-logs` counters (Q40.04). |
| Q39.06 | CONFIRMED | Canary rows deleted; node 3 stays on HCD 2.0. |
| Q39.07.1 fallback `dse_version` | ACCEPTED | DSE falls back to `Nodes.nodes()` (`metadata/nodes/peers`, `NodeInfo.dseVersion`), not to the `system.peers` table: corrects the "`system.peers`" wording of our stage 8 javadoc (`DseGossipStates.publishedDseState`), same mechanism. |
| Q39.07.2 version-gated features | CONFIRMED (matches decision 3k and runbook §3b 6b) | Only `EndpointGroupingRangeRead` (min 6.8.2) switches at 6.8.1; `CassandraAuthorizer` (6.0.0) and `CassandraAuditWriter` (5.1.0) stay on; nothing rewrites data. The log shows the toggle three times (off at the upgrade, on at the rollback 07:36:58, off at the re-upgrade). Two oddities to explain (Q40.05): on node 1 the first "disabled" came 3 min 25 s after the downgrade WARN (06:23:23 → 06:26:48), at the re-upgrade within 1 ms; node 2 logged no "enabled" at the rollback and no "disabled" at the re-upgrade. |
| Q39.07.3 readers of `active`/`health`/`server_id`/`workloads` | PARTLY ANSWERED, ONE INFERENCE UNSUPPORTED | Readers listed; "health 0 makes the node look unhealthy for load-based decisions" names no load-based reader. See §2c. |
| Q39.07.4 log lines | CONFIRMED | The one downgrade WARN per DSE node per switch the runbook expects. |
| Q39.08 DSE 6.9 Paxos state | **CONFIRMED by our decoding of the sstable** (§3) | 1536 in both version columns on all 103 rows, commits in DSE_68 layout, as `1c3056b3ae` assumes. The SELECT outputs "captured previously" are not in the commit; the sstable is node 1's (host id in `Statistics.db`) and is a compaction output, not a single flush (its replay positions cover segments of 09-28 and 10-03). The side remark "`system.batches` stores 1536" led to a new product bug (§4). `system.paxos_repair_history` absent in 6.9.26: fine. |

### §2a. DSE → HCD 2.0 hints withheld for the whole mixed phase

**Expected, inherent to the design, documented.** The two products never share a schema version: an upgraded node
digests its own `system_schema` tables and freezes its schema at its switch, and does not exchange schemas with DSE
(`MigrationCoordinator.exchangesSchemaWith`, stage 9). Before any DDL DSE was at `e3cc4c7c` (preflight); node 3's
`ffd43571` was observed after the DDL (m3-hints) and, its schema being frozen at the switch at 06:22, inferred before.
Runbook §3a P2 expects exactly two versions, and `verify.yml` too. The collector's DDL only moved DSE's version once
more. The 6.8.65 lab showed the same (m3-hints playbook header, `plan/stages.md` stage 7 follow-up "DSE holds back its
hints for upgraded nodes"). Decision 3l covers delivery: the holder's hints are converted and delivered at the
holder's own switch; runbook "Expected load" and §5 F3 say so.

Consequences, quantified: the writes a node misses while down for its switch (about RF/N of the write rate × a few
minutes, per coordinator) stay only on the other replicas and in the coordinators' DSE hints until each coordinator is
itself upgraded, at worst until the last node (the whole mixed phase). (1) QUORUM reads stay correct and read-repair
the upgraded replica (blocking read repair works across products, M2/M3); reads at ONE/LOCAL_ONE served by it can be
stale for the whole window. (2) Durability margin: for those rows one replica fewer until the holder switches; repair
is refused in `DSE_6`, so a further replica loss in the window has no remedy before the flag drop. (3) **Docs gap, the
real risk:** DSE hints carry a TTL of the tables' `gc_grace_seconds`; if the mixed phase plus the flag-drop repair
(F3) outlasts the smallest `gc_grace_seconds`, the held hints expire (dropped at conversion) and missed tombstones can
be resurrected once the other replicas purge theirs, with repair refused all along. The runbook says nowhere that the
whole mixed phase must end, F3 included, within the smallest `gc_grace_seconds` of the tables that take deletes (the
feasibility report did); nor that a full repair should complete on DSE right before the first upgrade.
**Recommendation:** accept the behaviour; runbook change (bound the mixed phase by `gc_grace_seconds`, repair before
the first node, QUORUM reads advised, stale ONE reads noted); the preflight tool can print the smallest
`gc_grace_seconds`. A code change to publish DSE's schema version from upgraded nodes would let DSE deliver hints, but
also opens schema pulls/pushes and agreement with DSE, makes DSE send its HINT verb to HCD 2.0 (an untested direction,
stage 7 `@Ignore`), and hides DDL divergence from every watch: not recommended (same conclusion as A35 Q35.02).

### §2b. DDL through a DSE coordinator during the mixed phase

Runbook §1 item 5 forbids it, but nothing in production detects it (the canary is lab-only): DSE accepts the DDL,
upgraded nodes never learn it, writes through an upgraded coordinator fail (`unconfigured table`), writes through DSE
at ALL fail on upgraded replicas, and every node upgraded or rolled back later carries it (node 3: `a77bfb61`), so
upgraded nodes can end up with different schemas among themselves (and exchange them at version 12). **Recommendation
(medium):** (1) runbook §1 item 5: say what happens, and that the DSE schema version recorded by the aggregate
preflight before the first upgrade must be the one P2/P9 compare against at every node; what to do after an accidental
DDL (to be answered: does dropping the object restore DSE's version? Q40.07); (2) stage 9 follow-up: an upgraded node
already sees the DSE peers' `SCHEMA` gossip state; a change of it after the node's switch is DDL on DSE: WARN at most
every 10 minutes and a `compatstatus` line ("DSE schema version changed during the mixed phase"); (3) `dsepreflight`
P0 on the next node: compare the node's DSE schema version with the baseline aggregate report (`--baseline`), warn on
a change.

*Decided 2026-10-04 (decision 3p): documented as a known limitation, no detection code; see follow-up 5.*

### §2c. `health` absent from the DSE state upgraded nodes gossip

Stage 8 publishes `cluster_name`, `dse_version` (6.8.1), `graph` false, `workload`/`workloads` `Cassandra`, `active`
`"true"` (a string) and `partitioner_name`; `server_id` and `health` are left out on purpose
(`DseGossipStates.publishedDseState`). Facts: DSE's `DseState.getNodeHealth` reads a missing `health` as 0.0; DSE's
own health ramps up from 0 after a start (A27: `dsetool status` Health 0.60 on a young node), so a low health is a
state DSE meets at every restart. In every preflight `gossipinfo` (Q39.01b), each of the three nodes shows itself with
`"active":"true"` (a string, value version about 15.5k) and its two peers with `"active":false` (a boolean, version
about 42.5k–43k), all with generation 1791026791; the A27-era capture is a single node's view of itself. So stage 8's
`"active":"true"` copies DSE's local self-view, while what DSE sends to its peers is the boolean `false`; and since
every running DSE node is seen by its peers as `active` false, `active` gates no core request routing. Core reads
choose replicas with the dynamic snitch (latencies), which does not read `health`; DSE's documented health consumer is
DSE Search's replica selection, out of scope (decision 3j); A10's "continuous reads use health scores" was never
sourced. **Recommendation (low): no stage 8 change now.** Adding `"health": 1.0` would claim a fitness the node does
not compute and only changes `dsetool status`. Q40.08 asks which of the two `active` values DSE reads and every caller
of the health; then decide whether stage 8 should publish `active` as DSE sends it (`false`, boolean) and whether
`health` is needed. Runbook note: DSE tools show upgraded nodes with health 0.

### §2d. EndpointGroupingRangeRead toggling

Consistent with decision 3k and runbook §3b 6b: DSE disables the endpoint grouping when node 3 gossips 6.8.1 and
re-enables it when node 3 is back on 6.9.26. Open: the 3 min 25 s gap at the first switch (if node 3 was already UP
for node 1 in it, DSE could have sent `MULTI_RANGE_READ` to it; `to legacy node` stayed 0, but no SAI query ran then).

### §2e. Lab issues and fixes (lab repository, local branch `a39-scratch-table-counters`, `f499c6a`, not pushed)

* `bbtest.t` scratch default: the data set now creates `lab.scratch (id int, ck text, s int static, v text, n
  bigint)`, the default of `m2-checks.yml`, `m3-checks.yml`, `m3-hints.yml`; the scripts first read every
  coordinator's own `system_schema` and stop, writing nothing, when one lacks the table or a column (the message says
  to create it on DSE before the first upgrade).
* `100 6`: `dataset.yml` leaves the counters alone when `lab.counters` already holds rows, refuses while any node runs
  HCD 2.0 (`-e dataset_allow_mixed=true` overrides), and `verify.yml`'s counter failure explains how to tell a
  repeated load from a lost or doubled update. The strict check stays: a counter over-count is exactly what it must
  catch. On the collector's cluster, pass `-e dataset_counter_increments=6` only after Q40.02 confirms a second load.

### §2f. Preflight JSONs

Nothing blocking or unexpected: `AUTH_CONFIG_CHANGE` (internal-scheme `DseAuthenticator`/`DseRoleManager`/
`DseAuthorizer` → the Cassandra classes, expected) and `PROXY_GRANT` (DSE's automatic grant to `cassandra` on
`roles/dseadmin`, decision 3m) on all three; `LIVE_COMMAND_UNKNOWN` (`listpendinghints` absent in DSE 6.9.26's
nodetool; hints checked on disk). Node 3: `COMMITLOG` lists `CommitLog-680-1790581207790.log.replayed` and
`…1790595808953.log.replayed` (segments of 2026-09-28 07:40 and 11:43 UTC, the A34/A35 runs) and `NODE_RAN_HCD` (an
import marker or `dse-peers-seen` left): the current `rollback-node.yml` deletes both, so node 3's last rollback
before Q39 was done by an older playbook or by hand (lab issue). Harmless: DSE ignores `*.log.replayed`, and the
import marker is fingerprinted, so the later switch re-imported DSE's changed nodes files. **Product bug (low), still
on stage 12b:** the `SSTABLES_ONLY` note says `run nodetool flush system_schema system_auth`, which nodetool reads as
one keyspace and one table (runbook §1 item 0 already says one keyspace per command); fix the text and
`DsePreflightTest:211,926`.

### §3. The DSE 6.9.26 `system.paxos` sstable

* `tools/bin/sstabledump -d` of a build of the umbrella `51d504d9c7` reads it (one WARN, `Ignoring incremental node
  sync metadata`: DSE's NodeSync component in `Statistics.db`): **103 rows** of table
  `1fab9c81-bb0f-11f1-91d0-b3b5fc586fca` (`lab.lwt` of that cluster, created 2026-09-28 07:35:05 UTC): ids 0–99
  committed at 07:35:22–23 that day (the data set's `UPDATE … SET v = 2 … IF v = 1`), 9001–9003 committed 2026-10-03
  11:32:03 UTC with v = 1, 2, 3. Every row: `proposal_version` = `most_recent_commit_version` = **1536**, no
  `proposal`, no `proposal_ballot`, `in_progress_ballot` = `most_recent_commit_at`, ballot digit 0, TTL 864000 counted
  from DSE's clock at the write (the ballot's second or the next; expiry 2026-10-08 07:35 to 10-13 11:32 UTC).
  `Digest.crc32` matches `Data.db`. Originating host id `1e7863b1…` (node 1); replay positions of 2026-09-28 07:31 and
  2026-10-03 11:26 UTC, so a compaction output. (The answer's "rows deleted afterwards" happened after this flush.)
* Imported into a unit-test node's `system.paxos` and read through `SystemKeyspace.loadPaxosState` and
  `PaxosRows.getCommitState` at fixed times: every commit decodes with `VERSION_DSE_68` (`decodingVersion(1536)`), the
  right value per key, nothing in progress (this software derives a commit's expiry from the table's
  `gc_grace_seconds`, not from DSE's cell TTL). Mapping 1536 to `VERSION_40` instead fails with `Unknown column during
  deserialization`, so the fixture discriminates.
* `dsepreflight --paxos-rollback` on a synthetic node (the 6.8.65 fixture node, `lab.lwt` re-pointed to the 6.9.26
  table id, the sstable in the data directory and in a `pre-cc5-20261004T062234Z` snapshot): first run exit 1, "system
  looks already restored" (as designed for identical sstables); with `--not-restored` exit 0, `NOTHING_TO_READ`, 103
  rows read from each copy, 0 open (DSE nulls the proposal at commit, so the capture holds no open round). The
  decoding of an open DSE 6.9 proposal by the tool is covered by the new test below with DSE's own commit bytes and an
  empty DSE_68 update.
* Local commits, not pushed, reviewed twice and every finding fixed: stage 7 `dse-to-cc5-s7-paxos-dse69-fixture`
  `bf215d910a` (fixture `test/data/dse-compat/paxos/dse-6.9.26/`, README section, `DseFixturesTest` 11/11,
  `DsePaxosRowsTest` 16/16), stage 12b `dse-to-cc5-s12b-paxos-dse69-fixture` `9c2a132c3b` (same fixture,
  `DseFixturesTest` 12/12, `PaxosRollbackTest` 20/20). Both fail when 1536 is mapped to another layout. Merging stage
  7 forward conflicts trivially in the fixture README (keep the 6.9.26 section before `dse-6.8.65-m5`).
* Found on the way, upstream (CASSANDRA-19617, in apache 4.1/5.0/trunk and `main-5.0`):
  `SystemKeyspace.loadPaxosState` and `PaxosRows` compare `Ballot.uuidTimestamp()` (100-ns units since 1582) with a
  purge bound in Unix microseconds, so the `legacy`/`gc_grace` purge never fires (no production impact there: the
  production caller passes `nowInSec` 0); in `repaired` mode the grace is a tenth of `paxos_purge_grace_period`, which
  does affect production. Worth an ASF JIRA, outside this project.

### §4. New product bug: DSE's rows in `system.batches` stop the batchlog replay (HIGH, to fix on stage 7)

DSE stores its messaging version next to each batch (A39 Q39.08: 1536 on 6.9.26; 1024 on 6.8 inferred from the Paxos
rows, as is the DSE_68 layout of the mutations; Q40.09 asks to confirm). `BatchlogManager.replayFailedBatches`
deserializes each batch with the stored version as is: verified with a throwaway unit test on `51d504d9c7`, a row
tagged 1536 or 1024 holding a DSE_68 mutation (a commit of the 6.9.26 capture) throws `RuntimeException: Unknown
column during deserialization`, which escapes the loop's `IOException` handler: the whole replay cycle aborts (ERROR
through `JVMStabilityInspector`), the batch stays, and the next cycle fails the same way; batches before the bad row
in the same page are sent but never finished or deleted, so they are re-sent every cycle. Batches have no TTL, and the
oldest (DSE's) come first, so **every later batch of that node is never replayed**: logged-batch atomicity is lost for
batches whose batchlog endpoint is that node, in `DSE_6` and after the flag drop. The same row tagged 168 replays.
Exposure: any batchlog row a DSE node holds at its drain (a batch in flight from another coordinator, or awaiting
replay) reaches HCD 2.0 through the sstables or the replay of DSE's commit log. Fix like `3d2a40db90`: decode stored
DSE versions with `PaxosRows.decodingVersion`'s mapping, and keep one bad batch from aborting the cycle (WARN, keep
it, go on); test with a DSE_68 batch; interim runbook steps: before `nodetool drain` on each DSE node, `SELECT id,
version FROM system.batches` with cqlsh connected to that node, and wait until it is empty (in-flight batches finish
or are replayed within a minute or two); after the switch, `system.log` must show no `BatchlogTasks` ERROR; if it does, the
remedy waits for the fix (do not delete batches by hand: their writes are lost unless applied).

### Errata

* A39 Q39.01/Q39.02/Q39.05: the counter explanation (m3-hints) is wrong; cause open (Q40.02).
* A39 Q39.07.3: "appears as unhealthy for load-based decisions" is not supported by a named reader.
* A39 Q39.08: the SELECT outputs are missing; the sstable is node 1's; the inserts ran at 2026-10-03 11:32 UTC.
* Our docs and code: `DseGossipStates.publishedDseState` javadoc — DSE's fallback is `nodes/peers` (Q39.07.1), and
  "not run on DSE 6.9 yet" is now run (only `EndpointGroupingRangeRead` toggles); `plan/stages.md` stage 12b "Pending:
  a `system.paxos` sstable written by DSE (Q39.08)" and stage 10 "M5 again on DSE 6.9.26 … with the 6.9 Paxos capture"
  are now received (fixture on the two local branches); `test/data/dse-compat/README.md` and `DsePaxosRowsTest` said
  no DSE 6.9 row had been captured (fixed on the local branches).

### Follow-ups, by severity

1. **DONE** — stage 7: DSE-versioned `system.batches` rows (§4): fixed (`caa5e69dc7`, `2931081c78`, umbrella
   `c47d5594b0`); runbook §3b, §4 step 0 and §6 (the interim "do not delete" advice of §4 above is superseded by
   runbook §6).
2. **DONE** — runbook §1 item 6 (with the NodeSync-enabled tables to confirm, Q40.10): a full repair on DSE right
   before the first node; the mixed phase, F3 included, within the smallest `gc_grace_seconds`; ONE reads can be stale
   (§2a).
3. **HIGH (lab)** — live LWTs on the Paxos rows DSE 6.9 wrote: Q40.03 lost with the cluster destroyed for A30-v2;
   now Q41.05 on a fresh cluster, and M5 with `--paxos-rollback` in Q41.07.
4. **MEDIUM** — M2 on 6.9.26 again (Q40.01); counter over-count excluded (Q40.02) before the stage 11 gate.
5. **DECIDED** — DDL-on-DSE (§2b), owner decision 3p (2026-10-04): items (2) and (3) declined (no new detection code);
   item (1) done in the runbook (§0 effects and what to do, P9 against the baseline schema version, §1 item 5); Q40.07
   kept for a future recovery note. Also to check: §1 item 1 says upgraded nodes "do not receive" `GRANT`/`REVOKE`,
   which are `system_auth` writes.
6. **MEDIUM** — next M5 on 6.9.26 runs `dsepreflight --paxos-rollback` during the rollback hold (lab playbook step);
   the DSE-written rows of ids 0–99 expire from 2026-10-08, so a later rehearsal sees only fresh rows.
7. **LOW** — stage 12b `SSTABLES_ONLY` text (§2f); stage 8 javadoc errata; runbook note on health 0 in DSE tools (§2c).
   *2026-10-20: the `SSTABLES_ONLY` text is still one command in the code (`NodeInspector`); queued for the next code
   round (`plan/stages.md`, stage 15 (a), "Queued for the next code round").* *The `SSTABLES_ONLY` text done 2026-10-21
   (stage 15 (a)'s next code round, `ab92bd28d35`; the javadoc errata and the runbook note on health 0 are not part of
   that round and stay open, listed in stage 15 (a)'s "Left of (a)"): "run nodetool flush system_schema && nodetool
   flush system_auth (two commands, one keyspace each) right before the tool (runbook section 1, item 0)".*
8. **DONE** — lab: scratch table `lab.scratch` in the data set, counter guard, mixed-cluster refusal of `dataset.yml`,
   column checks before any write (lab `6d9b552`, reviewed, refusals verified on the mixed 6.8.65 lab); the collector
   reloads the data set once before the next first upgrade (adds `lab.scratch`, counters untouched).
9. **LOW** — §2c: decide on stage 8's `active` (boolean `false` as DSE sends it) after Q40.08.
10. **LOW** — the fixture commits are merged (umbrella `c47d5594b0`); still to do: `plan/stages.md` stage 10 Paxos
    bullet and the `PaxosRows`/`DseCompat` javadoc name only `paxos/dse-6.8.65`; add `paxos/dse-6.9.26`. The upstream
    purge-unit bug of §3 is reported to the owner with a draft JIRA (2026-10-04) and handled as a separate initiative,
    outside this project.

### Q40

The follow-up questions were in `round2/Q40-a39-follow-ups.md`; its lab parts are superseded by
`round2/Q41-milestones-on-6926-fresh.md` (the cluster was destroyed for A30-v2), its source questions stay open.

## A41 — M2, M3 and M5 on a fresh DSE 6.9.26 cluster, Q40 source questions (received 2026-10-05)

**Verdict: M2 reached on DSE 6.9.26; M3 reached on its second run, one failure of the first run unexplained (explained
since: see the update of §3, decision 3t); M5 not reached** (the `--paxos-rollback` steps ran and worked, but the hour
mixed, the canary across the rollback and the after-rollback checks are missing, and the rollback's own account
contradicts the playbook). Build `c0a51a67db` (sha256 `a5cdc1af…`), lab `dfe3bf0`, commit `70353c47d3`. Reviewed
against the 37 committed captures (`collect/answers/captures/q41-6926/`). **Not in the commit:** the deadline query,
the repair output, `describecluster`, the LWT outputs of Q41.05, the endpoint-grouping greps, the
`upgrade-cluster.yml` and `rollback-node.yml` `tee` files the questionnaire asked for, the `--paxos-rollback` text
report, the output of the `.cql` run, the canary reports of Q41.07.1/07.6/07.7, the log census; the rows below say
which claims rest on the collector's quote only.

**Timeline rebuilt from the captures** (it differs from the answer's in several places, see Errata):

| UTC (2026-10-05) | Event | Evidence |
|---|---|---|
| 06:43:23–29 | data set loaded (`lab.lwt` and `lab.scratch` created) | time-UUIDs of the two table ids |
| before 06:48:45 | the repairs of Q41.02.4, on all three nodes | each preflight's `tpstats`: `Repair-Task` 6 completed, `AntiEntropyStage` 24 |
| 06:48:45 | preflight ×3, READY, schema `94f4527f` | `preflight-dse-node-*.lab.json` |
| 06:50:39 | canary run `3aa14e4f` starts | canary reports |
| 06:51:24–06:53 | **node 1 upgraded** (rollback point `20261005T065154Z`) | `upgrade-dse-node-1.lab-m4-6926.txt`, `logs-after-dse-node-1…` |
| 06:55:01 | `uc-preflight` for node 3 with node 1 on HCD 2.0 | `canary-preflight-m4-6926.txt` |
| 06:55:38–06:56:54 | **node 3 upgraded while node 1 runs HCD 2.0** (rollback point `20261005T065538Z`); 415 DSE hints node 3 held for node 1 converted | `upgrade-dse-node-3.lab-m4-6926.txt`, `hints-conversion-dse-node-3…`, node 3's `compatstatus` (`192.168.57.11` at 110, `192.168.57.12` at 11) |
| 06:57:37 | gate after node 3: GREEN, **two of three nodes on HCD 2.0** | `canary-after-dse-node-3.lab-m4-6926.txt` |
| ≤ 06:59:05 | node 1 back on DSE (how: not reported) | node 3: `Identified /192.168.57.11 … as a DSE 6 node` at 06:59:05 |
| 07:04:26 | **canary reset** (run `b8c4ad80`) | `m2-checks-m2-6926b.txt` |
| 07:04:41–57 | M2, 275/0 | same |
| 07:05:12–19 | M3, 29/1 | `m3-checks-m3-6926b.txt`, ballots of the open rounds (07:05:19) |
| ≈07:05:40–07:06:10 | Q41.05 LWTs | TTLs: 864000−862670 s after the 06:43 load; 29 s after the commits |
| ≈07:07–07:09 | rollback of node 3 starts, restore, hold (default 3600 s, not the 7200 s asked) | timeout before ≈08:09 |
| 08:08:54 | `dsepreflight --paxos-rollback`, READS_LISTED | `paxos-dse-node-3.lab.json` |
| 08:10:03–24 | DSE up on node 3 | VDF "enabled" on nodes 1/2 (quoted) |
| 08:11:43 | **canary reset** (run `7453964a`), all three DSE | `canary-preflight-m5-6926b.txt` |
| 08:12:47–08:14:50 | re-upgrade of node 3, gate GREEN | `upgrade-dse-node-3.lab-m5-6926b.txt`, `canary-after-dse-node-3.lab-m5-6926b.txt` |
| 08:15:01 | canary stopped | later reports: `state stopped`, last status 08:15:01 |
| 09:32–09:36 | `m3-hints.yml` (node 2 and node 3 restarted) | `hints-q41-m3.txt` |
| ≈10:00 | `m3-checks` after the re-upgrade, 30/30 | `m3-checks-q41-m5-post.txt` (canary 6344 s stale) |

So node 3 ran HCD 2.0 for about ten minutes before its rollback (Q41.07 asked for at least one hour), and DSE for
under three minutes before the re-upgrade.

| Item | Verdict | Notes |
|---|---|---|
| Q41.01 cluster, data set, `verify`, build | CONFIRMED, ONE DEVIATION | Recaps clean, counters right (`verify-after-*` captures show the counter assertion passing). sha256 and commit recorded. `LAB_INTERNODE_COMPRESSION` not set: the whole run is `internode_compression: dc` (preflight `upgrade_path.settings`), see §5. |
| Q41.02.1 deadline query | **NOT DONE AS ASKED** | No capture; the answer's table is a summary ("all 66 … unless noted"; "9 lab tables" next to a list of 10 names). 66 is every table of the schema (preflight `inputs.schema.tables` = 66), LocalStrategy ones included. The ALTERs were not run; no decision recorded on the tables with `gc_grace_seconds` 0 (`dse_insights.*`) and 60 (`dse_perf.node_slow_log`) that the runbook asks for. See §1. |
| Q41.02.2 NodeSync probe | NOT DONE | DDL impossible once mixed; Q42 repeats it. |
| Q41.02.3 preflight | CONFIRMED | READY ×3, 0 blocking, `AUTH_CONFIG_CHANGE` and `PROXY_GRANT` warnings, the 4 notes, SAI `ca`, schema `94f4527f` on all three (also in each report's `describecluster`). Aggregate output quoted only. **The tool said nothing about the per-table NodeSync flags or the short `gc_grace_seconds`**: product gap, §1/§2. |
| Q41.02.4 full repair | **DOUBTFUL** | Ran before the preflight (all three reports already count 6 completed repair tasks at 06:48:45), not "node 3 at ~06:50". No output captured. The quoted skip of `dse_system.encrypted_keys` under the `system_distributed` repair cannot be right (another keyspace). Whether the user tables were repaired at all is open, §1. *Corrected by the A42 review:* they ran at 06:50:06–06:50:22, after the preflight; the six `Repair-Task` were the lab's provisioning repairs of 06:39–06:40. |
| Q41.03.1 canary | CONFIRMED, RULE BROKEN LATER | Started 06:50:39. Reset twice afterwards (07:04:26, 08:11:43), against "do not reset the canary after Q41.03.1": the node 1 rollback and the node 3 rollback have no canary report. |
| Q41.03.2 batches before the upgrade | QUOTED ONLY | 0 rows ×3, `replaybatchlog` present: plausible, no capture. |
| Q41.03.3 upgrade of node 3 | CONFIRMED, BUT NOT IN THE STATE ASKED | Per-node upgrade captures clean (67 ok / 24 changed, `CC5 started and UN`), gate GREEN with 0 failures. **Node 1 had been upgraded at 06:51 and was still on HCD 2.0 when node 3 was upgraded** (canary 06:55:01 and 06:57:37 list `dse-node-1.lab hcd`; node 3's `compatstatus` shows `192.168.57.11:7000 110`); the answer's "rolled back before node 3 was upgraded" is wrong. The `upgrade-cluster.yml` recap and gate message are quoted from no committed file. §4. |
| Q41.03.4 node 3 after the start | CONFIRMED, EXPLANATION WRONG | Hints conversion 415/0 (for node 1, then on HCD 2.0: DSE withholds hints for an upgraded node, as designed). Only node 2 identified as DSE at 06:56:53 because node 1 was running HCD 2.0 (identified at 06:59:05 once back on DSE), not "still rejoining". `cannot be decoded` 0: supported by the empty ERROR section of node 3's `m1-logs` from 06:48. |
| Q41.04.1 M2 | **REACHED** | 275 passed, 0 failures, mixed state right (nodes 1/2 DSE, node 3 HCD 2.0), sections 1 and 1b through node 3 included (writer/reader pairs and statics across products). The SAI outputs through node 1 at ALL/QUORUM are quoted only; `to legacy node` 0 is supported by `legacy_node_write_errors_by_verb=` (empty) in the `m1-logs` of nodes 1 and 2 from 06:48. |
| Q41.04.2 M3 | **REACHED ON THE RE-RUN, ONE FAILURE OPEN** (explained since: update of §3, decision 3t) | First run 29/1: the failure is **node 3's** (HCD 2.0 coordinator), not node 1's: `m3_checks.py` counts a CAS `WriteTimeout` of the conditional UPDATE as an unknown outcome (node 1's) and counts as an error only what the SERIAL SELECT raises other than `ReadTimeout`; so HCD 2.0 answered a SERIAL read with `WriteTimeout(CAS, SERIAL, 1 of 2)`, which `StorageProxy.legacyReadWithPaxos` should turn into a `ReadTimeout` (`StorageProxy.java:2338-2340` at `c0a51a67db`). §3. Re-run after the re-upgrade 30/30. `m3-hints`: to-dse 200/200 delivered, to-hcd 0/199 withheld (expected, §2a of A39), but run at 09:32, after M5, with the canary stopped (order changed, not said). |
| Q41.04.3 P7, P9 | CONFIRMED | Node 3's `compatstatus` in `m1-logs-node3-q41-m5.txt` and `logs-dse-node-m5-6926b…`: `DSE_6`, SAI `ca`, both DSE peers at 11, `Requests refused (upgrade) : 3`, all `schema pull (answered with no schema)`, no `schema push (ignored)`. The answer's paste drops three lines of that output. DSE's version `94f4527f` unchanged in every canary report (`changed: None`); `describecluster` quoted only. |
| Q41.05 live LWTs on DSE's 1536 rows | **CONFIRMED (quoted, consistent with the captures)** | HCD 2.0 as coordinator (ids 0 and 9001) and as replica of a DSE coordinator (id 1): every statement applied; after: node 3 holds `most_recent_commit_version` 12 and `proposal_version` null, node 1 keeps 1536 with refreshed TTLs. Independent support: the quarantined `bb-2` that HCD 2.0 flushed at the drain holds 9 rows, 3 of them open on `lab.scratch` and none open on `lab.lwt` (the other 6 fit the 3 `lab.lwt` keys and m3-checks' 3 conditional batches); the TTL arithmetic fits the 06:43 load. Gaps: no capture; 4 of the 8 columns asked (no ballots, so "ballots match" is unverifiable); **node 1's after-SELECT shows no row for 9001** although node 1 is a replica of every key, unexplained; "9001 deleted by the data set" is wrong (the data set never writes 9001; A39's 9001–9003 were manual inserts on the old cluster). |
| Q41.06 endpoint grouping | **WRONG** | The delays are computed from misattributed events: node 1's 06:53:10 lines were written by HCD 2.0 on node 1 (ISO timestamp format) and node 2's 06:53:10 WARN is about node 1's switch. Corrected: node 3 up at 06:56:53–54; "disabled" at 07:04:50.858 (node 1, DSE again since ≈06:59) and 07:04:51.303 (node 2), on `CoreThread-0`: 7 min 57 s after node 3 came up, 11 min 41 s after node 2 first saw an HCD 2.0 node. Rollback and re-upgrade: "enabled"/"disabled" on `NonPeriodicTasks` within a second (quoted). §6. |
| Q41.07.1 canary report, §4 step 0 | NOT DONE | The 06:57 report the answer substitutes predates the canary reset and the rollback; the `system.batches` check before closing the client port is not reported. |
| Q41.07.2 tool ready | CONFIRMED (quoted) | JDK 17 path found; the tool later ran from an unpacked tarball (`/tmp/hcd`) as `cassandra`, which runbook §4 step 5 allows. |
| Q41.07.3 rollback with the hold | **CONTRADICTORY** | The restore (30 directories from `pre-cc5-20261005T065538Z`) and the printed command are consistent with `paxos-dse-node-3.lab.json`. But the hold timeout was left at 3600 s; the crash (~10:30) cannot explain a timeout at ≈08:09; and "timeout recovery applied (drop-in removed, DSE started)" plus "re-run of `rollback-node.yml` … completed DSE start" cannot both be true: once the drop-in is gone the playbook refuses before changing anything (`rollback-node.yml:72-80`), and a re-run before that moves the restored files into the same quarantine directory over HCD 2.0's (`rollback-node.yml:404-410`; Q41 said not to re-run). The `tee` file would settle it. *A42 review:* the re-run most likely happened (≈08:09, quarantine directories changed then). |
| Q41.07.4 `--paxos-rollback` | **CONFIRMED** | Exit code not reported, but the JSON: `READS_LISTED`, `problems: []`, snapshot named, `not_restored` false; directories read: data directory 1 sstable/100 rows, snapshot 1/100, `--paxos-dir` (the table directory) 2/109; 3 open empty proposals written by HCD 2.0 (version 12) on `lab.scratch` ids 1783917000–002, the m3-checks keys (ballots 07:05:19); `lab.lwt` none open. Matches the expected result. First lab run of `c0a51a67db`'s tool and the first on 6.9.26; still the out-of-order path (after the restore). |
| Q41.07.5 reads through node 1 | QUOTED ONLY | 3 SERIAL reads, `(0 rows)` each (the m3 clean-up deleted those partitions), no error. Output not captured. |
| Q41.07.6 after DSE runs on node 3 | **NOT DONE** | `verify.yml`, the serial reads through each node and the ERROR scan were run "in the resume session", when node 3 ran HCD 2.0 again (re-upgraded 08:13); DSE ran on node 3 08:10–08:12:47 only. No canary report with mark `last-gate` after the rollback. |
| Q41.07.7 re-upgrade | CONFIRMED | Upgrade 65 ok / 11 changed, gate GREEN 08:14:50 (`writes=2730`, 0 failures; `coordinator_unavailable=1` on node 3 during its switch), no DSE hints file, both DSE peers identified by the pre-4.0 first message. Batches check before it: done after it (at the resume), so not done. m3-checks 30/30 (canary stopped). |
| Q41.07.8 logs | PARTLY CONFIRMED | `m1-logs` counters zero on all three nodes since 06:48 (captures). The ERROR/WARN census is not captured and its periods are wrong (Errata). No `BatchlogTasks` line, no `cannot be decoded`: consistent with the empty ERROR sections. |
| Q41.08 final state | CONFIRMED (quoted) | Nodes 1–2 DSE, node 3 HCD 2.0, all UN; canary stopped at 08:15 (not by `canary-stop.yml -e capture_tag=q41-m5` at the end). |
| Q40.05.2 VDF trigger | PARTLY ANSWERED, EXPLANATION UNSUPPORTED | The gossip triggers (`onChange` of `RELEASE_VERSION`/`SCHEMA`/`DSE_GOSSIP_STATE`, `onAlive`, `onJoin`, `onRestart`, one-shot task on `nonPeriodicTasks`, logged only when the computed versions change) are plausible and match the rollback and re-upgrade lines (`NonPeriodicTasks`). They do not explain the first-switch lines, logged on `CoreThread-0` (a TPC thread), on both DSE nodes within 0.45 s of each other (07:04:50.858 / 07:04:51.303; A39: 06:26:48.192 / .423), right as M2 started (07:04:41): a gossip delay of minutes would not hit two nodes in the same half second. The "DSE_GOSSIP_STATE arrives later" story has no evidence. §6. |
| Q40.07 DDL and the schema version | **LIKELY WRONG** | The answer says a DROP's tombstones enter the digest. The code it cites digests a `RowIterator` (`RowIterators.digest`) of a filtered read: tombstones are not in a `RowIterator`, and filtered partitions left empty are dropped. Our lineage has the same method (`SchemaKeyspace.calculateSchemaDigest`, `SchemaKeyspace.java:501-521` at `c0a51a67db`). So a DROP of a table just created most likely brings back the previous version. Cheap to test on a DSE-only cluster before Q42's preflight. The pull/convergence part is plausible. |
| Q40.08 `health`, `active` | PART 1 PLAUSIBLE, PART 2 CONTRADICTED | Health readers: DSE Search replica selection and shard routing, `dsetool status`; none in the core read/write path or the dynamic snitch (consistent with §2c of A39). Part 2: "the higher-version String overwrites the boolean" contradicts the observation it should explain (the peers' boolean `false` has the higher version, about 42.5k against 15.5k). Since `getActiveStatus` parses both forms and only Search/`dsetool` read it, stage 8's `"active":"true"` needs no change: follow-up 9 of A39 can close. |
| Q40.09 batchlog | CONFIRMED (source) | `version` = the storing node's handshake version (1536 on 6.9, 1024 on 6.8), mutations in `WriteVersion.DSE_68` for both, foreign versions replayed: matches A39 §4 and the stage 7 fix (`c47d5594b0`). |
| Q40.10 repair of NodeSync tables | PARTLY ANSWERED | Source: keyspace-wide repair skips tables whose schema flag is on (INFO `Skipping anti-entropy repair on tables with NodeSync enabled: […]`), a named-table repair is refused, independent of the service state. Lab: skip lines quoted (not captured) for `dse_insights.insights_config`, `dse_insights.tokens`, `dse_system.encrypted_keys`, with the service off: confirms "service off still skips". But by the answer's own reading every table with the flag would be skipped, and the answer says all 66 have it (A27's DSE 6.9.26 dump shows `{'enabled': 'true', 'incremental': 'true'}` on a plain new user table too): then `lab.*` and `system_auth.*` should have been in the skip lines. Either the flag is not what the answer says on those tables, or the repair output is incomplete, or the source reading misses a condition. §1. `replaybatchlog`: present (source and `nodetool help`). |

### §1. Tables with NodeSync enabled, the pre-upgrade repair and the preflight (HIGH, open)

Facts: on a fresh DSE 6.9.26 cluster every table carries `nodesync = {'enabled': 'true', …}` in `system_schema.tables`
(A41 Q41.02.1, quoted; A27's dump `captures/dse-6.9.26-0c77b67/schema-full.txt`: every system table and the plain
`test_ks.test_table`; A34 Q34.10: `NodeSyncParams.DEFAULT_FOR_NEW_TABLES` is enabled for tables created on 6.8+; A15
said the opposite and is superseded by these captures). The 66 split into: LocalStrategy keyspaces (`system`,
`system_schema`, `dse_system_local`, `dse_insights_local`), never repaired and not alterable; DSE's
EverywhereStrategy keyspaces (`dse_system`, `dse_insights`, `solr_admin`, `system_backups`); DSE's other keyspaces
(`dse_leases`, `dse_perf`, `dse_security`); the replicated system keyspaces this software uses (`system_auth`,
`system_distributed`, `system_traces`); and the user tables.

What it means: (1) If DSE's repair skips every flagged table, the full repair of runbook §1 item 6 repairs **none of
the user tables of a default 6.8/6.9 cluster** unless the ALTERs run first, so the `gc_grace_seconds` deadline the
runbook builds on it starts from no repair at all. The A41 run cannot tell: the repair output is not captured, three
DSE tables are quoted as skipped and no user table, and all three nodes' repairs finished "in 0 seconds" with 24
`AntiEntropyStage` messages per node, little for ~20 replicated tables at RF 3. `system_distributed.parent_repair_history`
on the A41 cluster still records which tables each of those repairs covered (read-only, allowed while mixed): first
thing to collect (Q42.00). (2) The runbook's "ALTER … on each of them" is wrong as written for a default cluster: it
names tables where the ALTER is refused or pointless (LocalStrategy), DSE-internal tables where DSE may refuse it or
re-apply its own definition at the next start (unknown), and possibly every user table (a mass DDL before item 0,
which then must be undone if the upgrade is abandoned, and is lost on HCD 2.0 anyway). (3) HCD 2.0 keeps the
`nodesync` column in its `system_schema` tables (`SchemaKeyspace.java:147,181,268,305`) only to read DSE's schema; it
never reads the value into table parameters, rejects nothing (`nodesync` is an obsolete keyword, `TableAttributes.java:53-57`;
`CreateTableStatement.java:461-463` warns and ignores it on CREATE). So the flag only matters to DSE's repair, before
the upgrade and on a rolled-back node; after the flag drop the repair of F3 covers every table whatever the flag. (4)
The DSE-internal tables with very short `gc_grace_seconds` (`dse_insights.*` 0, `dse_perf.node_slow_log` 60) set the
"smallest `gc_grace_seconds`" of a default cluster unless the operator decides they take no deletes; the runbook does
not name them.

**Recommendation:** first the facts (Q42.00 and Q42.01: the deadline query and the keyspaces' replication verbatim,
the repair output and `parent_repair_history` per keyspace, the probe of Q41.02.2, ALTER attempts on one table per
class, a DSE restart to see whether DSE resets its own tables, and the source of `NodeSyncParams.isEnabled` and of
any repair option that includes flagged tables; also whether a NodeSync user validation (`nodesync validation
submit`, before the service is turned off) is DSE's own substitute). Then runbook §1 item 6: restrict to replicated
keyspaces; name the DSE-internal tables and the decision for each; say what to undo after an abandoned upgrade. And
the preflight (§2).

**Update (2026-10-05, A42 sections 0 to 2, preliminary): confirmed; runbook changed.** The A41 cluster's
`parent_repair_history` (A42 `captures/q42-6926/0-a41/04-repairs-and-schema.txt`) shows that A41's pre-upgrade repairs
covered `lab.wide_by_v` only: every other keyspace's row has `columnfamily_names` `{''}`, which DSE writes when every
table of the keyspace was skipped. On the fresh cluster (`1-fresh/`, `2-preflight/`): every table of the schema has
the flag (the one view aside); a repair of `lab` skipped its 9 tables and covered the view `wide_by_v`; after `ALTER
TABLE lab.ttl_tomb WITH nodesync = {'enabled': 'false'}` (no error) the next repair covered `ttl_tomb` too; the full
repair of every node (`nodetool repair -full -pr`, then `system_distributed`) covered `lab.ttl_tomb` and
`lab.wide_by_v` only and skipped every other table of every keyspace with more than one replica, with the service off,
each run "completed successfully" (`skip-lines.txt`, `repair-history.txt`). The `ALTER` on DSE's own tables and the
DSE restart were left out of Q42 on purpose (its header); the NodeSync parts of items 1 and 6 of "Q42: required
contents" below go to Q44; Q42 §5.1 (the NodeSync source question) is not answered yet. Runbook §1 item 6 rewritten
(owner's agreement): ALTER on the user tables only (each table's map saved for an abandoned upgrade), DSE's keyspaces
named and left unchanged until F3 with their time limit counted from when NodeSync was turned off, views listed and
checked, `parent_repair_history` read at `ALL`, the order of an abandoned upgrade stated; the rest is follow-up Q44
(`plan/stages.md` stage 11). Still open: §2 (the preflight does not report the flags).

### §2. Preflight: per-table NodeSync and `gc_grace_seconds` not reported (product gap, MEDIUM; HIGH if §1 confirms)

`dsepreflight` checks only `nodesync.enabled` in DSE's `cassandra.yaml` and the live `nodesyncservice status`
(`NodeInspector.java:402-408,1159-1162,1280` at `c0a51a67db`); its `runbook_steps` never mention §1 item 6. Stage 12b's
specification lists "NodeSync enabled" among the warnings, and §2a of A39 asked for the smallest `gc_grace_seconds`.
The tool already reads `system_schema` from the sstables: it can list, per replicated keyspace, the tables with the
flag on, and the smallest `gc_grace_seconds` of replicated tables with the tables at 0 or under a day, in the node
report and the aggregate. Stage 12b follow-up, after §1's facts fix the wording.

### §3. HCD 2.0 answered a SERIAL read with a `WriteTimeout` (product, MEDIUM, open)

In the first M3 run node 3 returned `WriteTimeout … "Operation timed out - received only 1 responses." consistency
SERIAL, required 2, received 1, write_type CAS` to the SERIAL `SELECT` of `m3_checks.py` (lines 63-74: only that
branch counts it as an error). A client expects a `ReadTimeout` for a read (DSE's own SERIAL reads time out as reads,
note 5 of the stage 8 lab record), and `legacyReadWithPaxos` converts the `WriteTimeoutException` of its Paxos round
into `ReadTimeoutException(…, 0, …)` (`StorageProxy.java:2338-2340`), whose text would say "0 responses". So the
exception came from a path that skips the conversion. One occurrence in 180 attempts, under contention, not seen in
the second run. Engineering task (ours): find the path (a `CasWriteTimeoutException` from a nested repair of an
in-progress round, the `DSE_6` legacy Paxos messaging, or the driver's routing); Q42 asks for node 3's `debug.log` of
the minute of any such error and three more m3-checks runs. Until explained, the M3 gate on 6.9.26 stays conditional.

**Update (2026-10-05, after this review): explained, not a fault of the upgrade.** The path is Apache Cassandra's: a
serial read under Paxos v1 whose proposal is accepted by some replicas but fewer than a quorum throws
`CasWriteUnknownResultException` (`StorageProxy.java:1126-1127` at `c0a51a67db`), which `legacyReadWithPaxos` does not
convert (it catches only `WriteTimeoutException`; it rethrows the unknown result at `:2349-2354`) and which native
protocol V4 sends as a `WriteTimeout` of write type `CAS` with the round's counts (`ErrorMessage.java:379-381`), hence
"received only 1 responses". A wrong exception class for a read, but upstream behaviour, kept by owner decision 3t
(`plan/stages.md` §5); runbook §0 lists it among the known limitations and Q42 treats it as report-and-continue. M3
on 6.9.26 is reached.

### §4. Node 1 upgraded and rolled back during the node 3 upgrade (procedure accident, LOW; useful facts)

`upgrade-cluster.yml` with `lab_upgrade_limit=1` and no `lab_upgrade_order` took node 1 first (lab tooling issue, LOW:
refuse a limit without an explicit order, or print the chosen node and pause). The cluster then ran **two of three
nodes on HCD 2.0** from 06:56:54 to ≈06:59, a state no milestone had reached on 6.9.26: the gate after node 3 was
GREEN with 0 failures (`hcd:dse-node-1.lab->hcd:dse-node-3.lab` pairs among them), node 3 spoke 110 with node 1 and
11 with node 2, and node 3 (still DSE) had withheld 415 hints for node 1 (HCD 2.0), converted at its own switch with
0 dropped. Then node 1 was rolled back while the later-upgraded node 3 stayed on HCD 2.0 (the runbook does not ask
for a reverse order; this worked: node 3 identified node 1 as DSE at 06:59:05). Not reported: how node 1 was rolled
back (playbook, hold, `--paxos-rollback`), whether node 3 delivered the 415 converted hints to node 1 before or after
that rollback, and the canary over it (reset at 07:04:26). Q42.00 asks.

### §5. `internode_compression: dc` in one data center (risk R12, A12 against A12-v3)

The run used `dc` on every node (preflight settings). With `dc` this software compresses nothing inside a data center;
DSE does not either per A12/A12-v2, and does per A12-v3. In the pre-4.0 handshake the connecting side sets the
compression bit and the inbound side follows it, and this software's inbound path reads both (LZ4 fixed in stage 6).
So whichever rule DSE applies, the run is clean (handshake errors 0 on every node in `m1-logs`, canary 0 failures,
M2/M3 pass): **one data center with `dc` is validated again on 6.9.26, but the run cannot tell A12 from A12-v3**,
since nothing records whether DSE's outbound connections to node 3 were compressed. Risk R12 (several data centers)
is untouched. Two consequences: (1) the current build `c0a51a67db` has not run with `all` on 6.9.26 (A39 did, with
`51d504d9c7`): Q42's M4 runs with `LAB_INTERNODE_COMPRESSION=all`; (2) Q43.03 can be settled empirically on a DSE-only
pair: a capture of the first bytes after the handshake from a DSE node to another with `dc`, in one data center
(the A31 method), shows whether DSE compresses.

### §6. Endpoint grouping: the line seems to wait for the first SAI read (LOW, open)

At the first switch, in A39 and A41 alike, "Endpoint grouping range read will be disabled" appears on both DSE nodes
in the same half second, on a TPC thread, minutes after the downgrade WARN, and in A41 right as M2 started; at the
rollback and re-upgrade it comes with the gossip event on `NonPeriodicTasks`. Hypothesis: the gossip path recorded
the version change without logging, and the line is written lazily when the first SAI range read evaluates the
feature, before it picks an executor. Either way no `MULTI_RANGE_READ` reached an upgraded node (`legacy_node_write_errors_by_verb`
empty on nodes 1 and 2 since 06:48). If confirmed, runbook §3b 6b must not present the line as something to wait
for (on a cluster without SAI traffic it may never come); if instead the feature can stay enabled for minutes after
an upgraded node is up, DSE-coordinated SAI queries fail in that window and the runbook needs the fallback
(`-Ddse.disable_endpoint_group_range_reads=true` on DSE nodes) before the first node. Q42: source of the code that
logs `VersionDependentFeature.java:244` on a TPC thread; a DSE-coordinated SAI query at ALL every 30 s from the
moment the first upgraded node is up, with the timestamps of the line.

### Errata

* Header "COMPLETE … all steps run": Q41.02.1 (ALTERs), Q41.02.2, Q41.07.1 (canary report, §4 step 0), Q41.07.6
  (after-rollback checks, run after the re-upgrade), the batches check before the re-upgrade and the final
  `canary-stop.yml` were not done as asked.
* Crash note: the crash at ~10:30 cannot have caused the hold timeout (≈08:09; the hold began ≈07:08). Node 1 was not
  rolled back before node 3's upgrade (§4).
* Q41.02.4: the repairs ran before the preflight; the `dse_system.encrypted_keys` line cannot belong to the
  `system_distributed` repair.
* Q41.03.3: T0 is 06:51:24 (node 1's upgrade); node 3's own upgrade started 06:55:38.
* Q41.03.4: node 1 was not identified at 06:56 because it ran HCD 2.0.
* Q41.04.2: the failing coordinator is node 3 (SERIAL read), not node 1 (§3).
* Q41.04.3: the `compatstatus` paste drops three lines (complete in the `m1-logs` capture).
* Q41.05: 9001 was never written by the data set; ballots not shown; node 1 lacks the 9001 row (unexplained).
* Q41.06: all four delays (corrected in the table).
* Q41.07.3: the re-run of `rollback-node.yml` and the manual recovery cannot both have happened as described.
* Q41.07.8: node 3's 06:53:10 WARN was written by DSE (node 3 ran DSE until 06:55), about node 1; HCD 2.0's first
  period ended at the rollback (≈07:07), not 08:10 (the 08:09 SLF4J lines are most likely the `dsepreflight` run);
  `DseUpgradeGuards.java:316` is the periodic status WARN (`logStatus`), not a startup guard; the three
  `BatchlogManager` lines are three HCD 2.0 starts (09:36 is the m3-hints restart), not "HCD/DSE".
* Q40.07 (tombstones in the digest), Q40.08.2 (which value wins), Q40.05.2 (the delay): see the table.
* Our docs: runbook §1 item 6 "ALTER … on each of them" and "(to confirm, Q40.10)" (§1); runbook §3b 6b "one
  `Detected DSE version downgrade` WARN" per switch: none appears when the cluster's lowest DSE version does not change
  (node 2 at node 3's first switch, node 1 being on HCD 2.0 already); runbook §4 step 5 "Not yet run on the lab with
  `c0a51a67db`": now run, on the out-of-order path; stage 10's open item "M5 again on DSE 6.9.26": its tool part is
  done, the milestone is not.

### Follow-ups, by severity

1. **HIGH (facts, then runbook)** — §1: which tables DSE's pre-upgrade repair covers on a default 6.8/6.9 cluster;
   runbook §1 item 6 rewritten from the answer (replicated keyspaces only, DSE-internal tables named, undo after an
   abandoned upgrade, short `gc_grace_seconds` of DSE tables).
2. **HIGH (lab)** — M5 on 6.9.26 again, as written: at least one hour mixed with the canary on and never reset, §4
   step 0, hold timeout 7200 s, `tee` of the rollback, canary report at the hold and `last-gate` after DSE starts,
   the after-rollback checks while the node runs DSE, then the re-upgrade (Q42). Without it the stage 11 gate is not
   met.
3. **MEDIUM (product, ours; closed by decision 3t, see the update of §3)** — §3: the `WriteTimeout` answer to a SERIAL
   read; then M3's first-run failure is classified.
4. **MEDIUM (product, stage 12b)** — §2: per-table NodeSync and short `gc_grace_seconds` in the preflight report and
   aggregate; `runbook_steps` to name §1 item 6.
5. **MEDIUM (lab)** — Q41.05's SELECT with all eight columns on all three nodes, to explain the missing 9001 row on
   node 1 (a replica that did not get the Paxos commit of an HCD-coordinated LWT would matter). *Closed by the A42
   review (row 0.4).*
6. **LOW** — §6: the endpoint-grouping line and runbook §3b 6b wording; the "one WARN per switch" wording.
7. **LOW** — §5: `all` in Q42's M4; the DSE-to-DSE capture for Q43.03.
8. **LOW (lab tooling)** — `upgrade-cluster.yml` refuses `lab_upgrade_limit` without `lab_upgrade_order` (§4).
9. **LOW** — Q40.07 by experiment before Q42's preflight; close A39 follow-up 9 (no stage 8 change for `active`).

### Q42: required contents

Written: `collect/round2/Q42-m4-m5-on-6926.md` (READY 2026-10-05). By the owner's guidance of the same day it only
wraps up stage 11 on one data center, as a simple checklist: it keeps items 0 (shortened), 1 (the rack keyspaces and
one ALTER on a user table with a repair of `lab` before and after, no other DDL), 2, 3 (without the endpoint-grouping
probe, the `debug.log` of item 3 and with one m3-checks run instead of three), 4, the DSE restart of item 5 and two
source questions of item 6 (NodeSync and the repair, the rack walk); item 0 also loses the endpoint-grouping greps of
nodes 1 and 2 and node 3's `debug.log`; the rest waits for a later round.

0. **Before destroying the A41 cluster (read-only, no DDL):** shell history of 06:50–07:10 and 08:05–08:15 (how node 1
   was rolled back; whether `rollback-node.yml` was re-run after the hold timeout); `ls -lR` of
   `/var/lib/cassandra/cc5-written-quarantine` and of `/var/lib/cassandra/rollback` on nodes 1 and 3; node 3's
   `system.log` 07:04–07:12 and 08:05–08:15; through node 1, `SELECT keyspace_name, columnfamily_names, started_at,
   finished_at FROM system_distributed.parent_repair_history` (the 06:4x repairs), the deadline query and `SELECT
   keyspace_name, replication FROM system_schema.keyspaces`, verbatim; Q41.05's SELECT with all eight columns on all
   three nodes; whether node 3 delivered the 415 converted hints to node 1 (node 3's log, `HintsDispatchExecutor`);
   the grep of nodes 1/2 for the 07:04:50 lines with M2's SAI query times.
1. **Fresh 6.9.26 cluster, before any preflight (DDL allowed):** the deadline query and the keyspaces' replication,
   verbatim; the NodeSync probe of Q41.02.2 (keyspace-wide and named-table repair, full nodetool output and
   `parent_repair_history`); `ALTER TABLE … WITH nodesync = {'enabled': 'false'}` tried on one table of each class
   (`system.local`, `system_auth.roles`, `dse_system.encrypted_keys`, `dse_insights.tokens`, one `lab` table), the
   errors pasted, then one DSE restart and the flags read again; a keyspace-wide repair of `lab` before and after
   that ALTER (which tables it covers); Q40.07 by experiment (`CREATE TABLE lab.ddltest …`, schema version, `DROP`,
   schema version, on every node); the rack-placement keyspaces of decision 3s (RF 1 and 2 under
   `NetworkTopologyStrategy` and under `SimpleStrategy`, at least 20 keys each), created here, before the preflight.
2. **Preflight and repair** as in Q41.02.3–4, in the runbook's order, outputs captured; the decision on every table
   with `gc_grace_seconds` under a day.
3. **M5 again** (follow-up 2), on node 3, before M4, with `LAB_INTERNODE_COMPRESSION=all` for the whole round; the
   endpoint-grouping check of §6 at node 3's first switch (a DSE-coordinated SAI query at ALL every 30 s, timestamps
   of the line); m3-checks three times, node 3's `debug.log` of the minute of any error (§3).
4. **M4** (stage 11 gate): full rolling upgrade under one canary run (never reset), gates between nodes, flag drop,
   F3 repair, zero failed canary requests; `nodetool getendpoints` for every sample key of item 1 through a DSE node
   and through an upgraded node after each node's switch and after the flag drop, same replica set required.
5. **Seeds:** during M4, with two nodes upgraded, set the last DSE node's `seeds` to the upgraded nodes and itself,
   restart it, then roll back one upgraded node whose listed seeds other than itself all run HCD 2.0 (edit its seeds
   before the rollback); both must rejoin; plus the source question on DSE's shadow round with non-DSE seeds.
6. **Source questions:** `NodeSyncParams.isEnabled(TableMetadata)` and every condition of `RepairRunnable`'s skip;
   any repair option including flagged tables; whether DSE re-applies its own tables' options at start; whether a
   NodeSync user validation can stand in for the repair; DSE's `NetworkTopologyStrategy` rack walk (decision 3s);
   the code that logs `VersionDependentFeature.java:244` on a TPC thread and the state of `ENDPOINT_GROUPING` between
   the gossip event and that line.
7. **Evidence rules:** every pasted output copied to `captures/q42-6926/`, the `tee` files of every
   `upgrade-cluster.yml`/`rollback-node.yml` run, the census with the switch times given explicitly, the canary
   never reset after its start; stop and report on any deviation instead of recovering silently.

### Stage 11 gate on 6.9.26

M2: reached (A41). M3: reached on the re-run; the first run's failure (§3) must be explained before the gate is closed
(explained since: upstream behaviour, see the update of §3). M5: not reached, repeated in Q42. M4: Q42. The
`--paxos-rollback` step itself is validated on 6.9.26 on the out-of-order path; the in-order path (before the restore)
remains open, as stage 10 says.

*Update (2026-10-05, A42 sections 0 to 3, preliminary):* M5 not reached again: A42 §3 stopped on a deviation before
node 3's upgrade (the canary gate RED with one write failure from a drain and restart of node 3 on DSE); Q42
guidance 1 (`collect/round2/Q42-guidance-1-section-3.md`) resumes it with that failure accepted. M5 and M4 pending;
the gate stays open.

*Update (2026-10-06, A42 reviewed):* M5 and M4 reached on 6.9.26 with documented exceptions; the gate is met with four
documented exceptions, none a fault of HCD 2.0 (A42, "Stage 11 gate on 6.9.26 (verdict)" below).

## A42 — M5 and M4 on DSE 6.9.26, racks, NodeSync and the repair (received 2026-10-05/06, reviewed 2026-10-06)

**Verdict: M5 reached with exceptions; M4 reached with one exception; the stage 11 gate on 6.9.26 is met with four
documented exceptions, none of them a fault of HCD 2.0 or of the compatibility code** (section "Stage 11 gate" below).
Build `c0a51a67db` (sha256 `a5cdc1af…`, `1-fresh/05-sha256.txt`), `internode_compression: all` on every node
(`1-fresh/03-m1-prepare.txt`), lab `dfe3bf0` for the runs (the submodule moved to `0644cca` at 10:35 UTC on 2026-10-06, after the second flag drop had started; the canary kept its old classification throughout), answer
commits `750c519748` to `d992762864`, three guidances (`collect/round2/Q42-guidance-{1,2,3}-*.md`). Reviewed against
the 268 committed capture files (`collect/answers/captures/q42-6926/`); the preliminary errata of 2026-10-05 are folded
in below. The answer's Completeness row ("sections 1–5 in progress") is stale: every section is answered. Three of
the answer's explanations are contradicted by its own captures (the time of the accepted write failure, "no OOM" on
the host, the rollback that "ran twice"), and the source answer on why A41 named three tables is wrong; none of
them changes a runbook instruction.

**Timeline rebuilt from the captures** (UTC):

| When | Event | Evidence |
|---|---|---|
| 10-05 15:10–15:26 | fresh cluster, data set, `m1-prepare` (NodeSync off, compression `all`), verify | `1-fresh/01`–`04` |
| 15:20:16–15:21:10 | the lab's own repairs of the six auth/DSE keyspaces after their replication change: every table skipped | `1-fresh/10-skip-lines.txt`, `11-repair-history.txt` (`{''}`) |
| 15:27:18 / 15:27:32 | repair of `lab` before and after `ALTER … ttl_tomb … 'enabled': 'false'` | `1-fresh/07`–`11` |
| 15:5x / 15:59:06–23 | preflight ×3 and aggregate READY (schema `6990ea2b`); full repair of every node | `2-preflight/` |
| 16:07:14 | canary run `36a8d213` starts (never reset afterwards) | every canary report |
| 16:08:12–16:09:25 | first upgrade attempt of node 3: client port closed, snapshot, drain, `DRAINED`, "DSE shutdown complete"; then the SSH/sudo timeout of "Stop DSE" | `3-m5/drain-node3-syslog.txt` |
| 16:11:07 | **write failure** (key 298, coordinator node 1, `WriteTimeout` QUORUM, 0 of 2 responses), every node on DSE, node 3 drained | `3-m5/04c-write-failure-event.txt` |
| 16:11:08 | **host out of memory** (row added 2026-10-06, A43 Q43.00): the host's OOM killer kills a 5.1 GiB java process of the host user, swap exhausted ("Free swap = 176kB" of 8 GB), the lab VMs partly in swap | `collect/answers/captures/q43/host-kernel-20261005-1605.txt` (A43 §1) |
| 17:31:14 | node 3's DSE JVM (pid 8618, threads 7946 s old: started ≈15:18:48) still alive, drained | `3-m5/drain-node3-threads.txt` |
| ≈17:32–17:33 | manual stop and start of DSE on node 3; nodes 1 and 2 deliver and delete their hints for it | `12b-node3-rollback-files.txt` (`local`, `peers` 17:32), `04c-hints-n12.txt` (17:33) |
| 10-06 05:02:31 | gate mark moved past the write failure (guidance 1) | `3-m5/04c-canary-mark.txt` |
| 05:03:03–05:11:15 | **node 3 upgraded** (rollback point `20261006T050355Z`), gate GREEN | `03b-t0.txt`, `04d`, `04e`, `lab-first-upgrade/` |
| 05:1x | P7/P9, placement `SAME`, M2 275/0, M3 30/0 | `05`–`08`, `diff-m5-*` |
| 06:25:37 | §4 step 0 checks (canary: the one accepted failure; batches 0 rows; tool help) | `lab/canary-report-20261006T062537Z.txt`, `09`–`11` |
| ≈06:26 | **rollback of node 3** starts (not 06:11:31): hints, drain, stop, restore of 30 directories, hold | `12-rollback-node3.txt` |
| 06:46:43–06:47:03 | **host out of memory**: nodes 1 and 2 (DSE) mark each other DOWN, commit-log syncs of 37.7 s and 39.5 s; the host's OOM killer kills a 5.8 GB java process of the host user at 06:47:03–04 (swap exhausted, "Free swap = 32kB") | `4-m4/10c-logs-0640-0655.txt`, `10c-node{1,2}-kernel.txt`, `10c-host-kernel.txt` (host local time 08:47, CEST) |
| 06:46:46 / 06:47:03 | **write failure** (client timeout 20 s) and **read failure** (Unavailable, 1 alive) on key 303, coordinator node 1 (DSE) | `3-m5/lab/canary-events.jsonl` |
| 06:47:18 | canary report at the hold (step 9, first command) | `13-canary-at-hold.txt` |
| ≈08:26–08:30 | hold times out after 7200 s; playbook fails, node 3 down, restore done | `12-rollback-node3.txt` (`elapsed: 7200`) |
| 08:29:09 | `dsepreflight --paxos-rollback`: READS_LISTED, exit 0 (step 9, second part, about when the hold timed out) | `15-paxos.json` `generated_at`, `14-paxos-tool.txt` |
| after 08:29 | SERIAL reads through node 1: `(0 rows)` ×3, no error | `17-paxos-reads-node1.txt` |
| 08:45 | hold file touched | `12b-node3-rollback-files.txt` |
| ≈09:12–09:19 | rollback finished by hand from the **first** version of guidance 2 (`eada202793`, 09:10 UTC; the revision `6c7f46d8e6` came at 09:15), DSE up on node 3 | `12b`/`12c`/`12d` match the first version's commands |
| 09:19:50 | step 12 canary report, mark saved over a red report (`write_failures=2, read_failures=1`) | `18-canary-after-rollback.txt` |
| 09:2x–09:31 | step 12 checks, re-upgrade of node 3 (gate GREEN), step 13 report | `19`–`24` |
| 09:35 | node 1 upgraded (390 DSE hints it held for node 3 converted, 0 dropped), gate GREEN | `4-m4/02`, `lab-node1/` |
| 09:45:41–09:46:16 | node 2 (DSE, a seed itself) restarted with every other seed on HCD 2.0; rejoins | `4-m4/03`–`07` |
| 09:5x | node 2 upgraded, gate GREEN; placement `SAME` through 1, 2, 3 | `09`, `diff-m4-n2-*` |
| 10:0x–10:02:34 | flag drop, first run: three nodes restarted in `NONE`; **read refusal** `Server is shutting down` on node 3 (HCD 2.0) at 10:02:03 during its drain; gate RED, run stops before F3/F4 | `10-drop-compat.txt`, `canary-events-full.jsonl` |
| 10:30:55 | gate mark moved past it (guidance 3) | `10d-canary-mark.txt` |
| 10:32:24–10:32:41 | flag drop, second run: F3 repair of each node rc 0, F4 3/0, gates GREEN, `NONE` ×3, placement `SAME` | `10e`, `lab-drop-compat-2/`, `11`, `diff-dc-*` |
| 10:41:24 | final canary: 1 212 926 writes and reads, `write_failures=2, read_failures=2, wrong_reads=0` | `13-canary-final.txt` |

| Item | Verdict | Notes |
|---|---|---|
| Resume state | CONFIRMED (quoted) | No capture of the 12:20 `nodetool status`; consistent with `0-a41/03` (node 3's last start was HCD 2.0 at 08:13:43). |
| 0.1 shell history; how node 1 went back | CONFIRMED, BASIS WEAK | No history survived (`01`, `02`). Node 1: CQL closed 06:58:16, HCD 2.0 stopped 06:58:43, DSE started 06:58:52 (9 s: no hold); the quarantine `20261005T065154Z` exists, and only `rollback-node.yml` creates one: so the rollback playbook, without a hold; whether `--paxos-rollback` ran is unknown. |
| 0.1 `rollback-node.yml` twice on node 3 | **CONCLUSION LIKELY RIGHT, EVIDENCE WRONG** | The two `rollback/<ts>` directories are not rollback runs: they are the rollback points the **upgrade** writes (`upgrade-node.yml:44`), `065538Z` for node 3's upgrade at 06:55 and `081247Z` for the re-upgrade at 08:12:47; the re-upgrade did not run `rollback-node.yml`. The evidence of a second run is elsewhere: in node 3's quarantine `20261005T065538Z`, the 22 table directories that held sstables (9 of `system`, the 13 of `system_schema`) were changed at 08:09, after the first restore (07:08, 173 entries) and 38 s before DSE started (08:09:47). The restore moves the files present into the quarantine and copies the snapshot back (`rollback-node.yml:371-398`), so a second run at ≈08:09, after the hold timed out (≈08:08 with 3600 s), redid the restore over the quarantine and started DSE. This settles A41 Q41.07.3: the re-run happened; the "manual recovery" did not (lab follow-up 4). |
| 0.2 services and directories | CONFIRMED, ONE WORDING | The quarantine holds everything `system` and `system_schema` held at the rollback, DSE's own sstables included (files of 06:38–06:55), not only files "written by CC5". |
| 0.3 repairs | **MISREAD (twice)** | 51 rows, 66 and 15 in the other result sets, as expected. (a) `{''}` means that every table of the keyspace was skipped, so no table was repaired; not "NodeSync-only repaired tables" (preliminary erratum). (b) The 06:39–06:40 rows (6 keyspaces × 3 nodes) are not A41's pre-upgrade repairs: they are the lab's `dse_security` role repairing `system_auth`, `system_distributed`, `system_traces`, `dse_security`, `dse_leases`, `dse_perf` after raising their replication (`roles/dse_security/tasks/main.yml:120-142`, `defaults/main.yml:28-34`), before the data set existed (06:43). A41's Q41.02.4 repairs are the 06:50:06–06:50:22 rows: every keyspace `{''}` except `lab` → `{'wide_by_v'}` on each node. They ran after the preflight (06:48:45), which corrects our A41 review (Errata). |
| 0.4 Paxos rows | **INTERPRETATION WRONG** | "1536 (CC5 format)": 1536 is DSE 6.9's messaging version, on the two DSE nodes; node 3 (HCD 2.0) stores 12, and `null` where it holds no proposal (preliminary erratum). The rows are not A41's: their ballots and commits are of 2026-10-05 09:52:07–09:52:16 (time-UUIDs; writetimes 1791193927950000 ff.), later LWTs on ids 0, 1 and 9001 (the A41 resume session); all three replicas hold the same ballots, node 1 included; id 0 also has an accepted proposal (09:52:16) newer than its commit on every replica. Neither of the answer's explanations (the Paxos tool, the canary) fits: the tool only reads and the canary does not use `lab.lwt`. So A41 follow-up 5 closes: a later LWT on 9001 committed on every replica; A41's own "after" output was never captured. |
| 0.5 hints | PARTLY WRONG | The 415 converted hints went to **HCD 2.0** on node 1 at 06:57:04, as said. The second file, `…-1791183522276-2.hints`, was created by HCD 2.0 on node 3 at 06:58:42 (its name's timestamp), while node 1 was stopping for its rollback, and was delivered at 06:59:44 to **DSE** on node 1 (started 06:58:52), not to HCD 2.0: an upgraded node delivered hints to a node rolled back to DSE (consistent with A39 §2a). Log windows confirmed (drain 07:08:13–18; DSE 08:09:47–08:10:37; re-upgrade drain 08:13:13, HCD 2.0 08:13:43). |
| 1.1–1.3 cluster, data set, sha256 | CONFIRMED | Recaps `failed=0`; `internode_compression all` and NodeSync not running ×3; counters right; sha256 as expected. |
| 1.4 schema before | CONFIRMED, TWO ERRORS | 66 table rows, not 70 (70 is `13-schema-final.txt`); "all replicated keyspaces have default gc_grace_seconds" is wrong (row 1.8). Every table has `'enabled': 'true'` written in its map, the `dse_insights` two with `deadline_target_sec` and no `incremental`. |
| 1.5–1.6 NodeSync check | **CONFIRMED** | Repair #7 skipped 9 tables, covered `{'wide_by_v'}`; the ALTER took (`{'enabled': 'false'}`); repair #8 covered `{'ttl_tomb', 'wide_by_v'}`; skip lines and history match. |
| 1.7 rack keyspaces | CONFIRMED | No error; `SAME` ×3; 96 lines; one address on the RF 1 lines, two on the RF 2 lines; counts 24. Also, from the same files: the `rack_nts*` and `rack_ss*` placements are identical key by key (see §1 below). |
| 1.8 short `gc_grace_seconds` | **WRONG** | `dse_perf.node_slow_log` (60) was **not** repaired: every repair skipped it (`2-preflight/skip-lines.txt`). And not the only one: `dse_insights.insights_config`, `dse_insights.tokens` (EverywhereStrategy) and `system_traces.events`, `system_traces.sessions` (RF 3) are at 0 (`13-schema-final.txt`); none was repaired (preliminary errata). Runbook §1 item 6 already names all five. |
| 2.1–2.3 preflight | CONFIRMED | JDK 17 and the tool ×3; READY ×3 (0 blocking, `AUTH_CONFIG_CHANGE`, `PROXY_GRANT`, 4 notes); aggregate READY; `schema_version` `6990ea2b` in the three JSONs. The report again says nothing about per-table NodeSync flags or short `gc_grace_seconds` (A41 §2 stays open). |
| 2.4 full repair | CONFIRMED, ONE LOOSE ROW | Six runs exit 0, 12 + 1 commands finished per node, the two RF 1 keyspaces accepted; covered `lab.ttl_tomb` and `lab.wide_by_v` only (`repair-history.txt`: 3 `lab` rows `{'ttl_tomb', 'wide_by_v'}`, 54 `{''}`). "Covered the non-NodeSync table in each replicated keyspace" overstates: no table outside `lab` was covered. |
| 2.5 | WRONG | As 1.8. |
| 3.1–3.2 | CONFIRMED | Canary started 16:07:14 (green), batches 0 rows. |
| 3.3 first upgrade and recovery | **DEVIATION, EXPLANATION CONTRADICTED** | The first attempt's output is not committed (`04-upgrade-node3.txt` holds only the third attempt, refused by the gate); its drain is in `drain-node3-syslog.txt` (16:08:12–16:09:25). The answer puts the manual `systemctl stop dse` at "~16:10", 44 s before the write failure; the captures put it at ≈17:31–17:33 (the drained JVM still alive at 17:31:14, the node's `local`/`peers` copies and the hints directories of nodes 1 and 2 changed at 17:32–17:33). So the failure came 80 minutes **before** the manual recovery, and guidance 1 G3's condition ("timed after the moment you ran `sudo systemctl stop dse`… if the time is earlier, stop and report") was not met. Nor does "node 3 was DN; the write to node 3's replica timed out" fit: with node 3 down, node 1 needs nodes 1 and 2, and **neither** answered (0 of 2), node 1 being the coordinator itself: nodes 1 and 2 stalled for over the write timeout while every node ran DSE. Cause not established; the host was swapping (6.7 GB of 8 GB swap in use at G1, `04c-host-free.txt`) and ran out of memory 14 hours later (06:47), so host pressure is the likely one (follow-up 1). "Gossip lag" in recovery step 4: node 3 was stopped then, hence DN. G1's node 3 memory is of 04:54 on 10-06 (`uptime`), not of the drain. *Update (2026-10-06, A43 Q43.00):* the host's kernel log of the window shows a global OOM kill at 16:11:08 UTC with swap exhausted, one second after the failure: failure 1 came from the host running out of memory (A43 §1). |
| 3.3 G1–G5 | CONFIRMED | Host 6662 MB available; services and UN; no hints for node 3; batches 0 rows; one write failure event; mark saved over red with the expected lines; upgrade `failed=0`, `unreachable=0`, both gates GREEN; node 3 up 05:11:15. `04b-node3-up.txt` was overwritten at 20:39 with a status (harmless: `04e` is the time used). |
| 3.4 P7, P9, placement | CONFIRMED | `DSE_6`, SAI `ca`, both DSE peers at 11, `Requests refused (upgrade) : 6` (schema pulls); DSE version `6990ea2b` unchanged; `SAME` ×2, counts 24. |
| 3.5 M2, M3 | **CONFIRMED** | 275/0/0 and 30/0/0, with `all` compression on `c0a51a67db` (A41 had `dc`): A41 §5 consequence (1) closed. |
| 3.6 wait | CONFIRMED | Node 3 on HCD 2.0 from 05:11:15 to the rollback at ≈06:26: about 75 minutes. |
| 3.7 before the rollback | CONFIRMED | At 06:25:37 (not 06:11:31): the one accepted write failure, 0 rows, `--paxos-rollback` listed. |
| 3.8 rollback | **DEVIATION (hold timed out)** | The playbook did everything up to the hold (hints delivered, drain, commit log deleted, 30 directories restored, the tool's arguments printed), then `elapsed: 7200`. The collector ran step 9's first command at 06:47:18 and nothing else until 08:29: two hours were ample for steps 9–11 (minutes of work); the timeout came from a pause of 1 h 42 min, cause not reported. Step 8 says "stop and report": done. |
| 3.8 H1–H2 | DONE, FROM THE FIRST VERSION OF GUIDANCE 2 | The captures match `eada202793`'s commands (no `LATEST=` line, no `internode_compression`/`nodesync` lines, one `status` and no `describecluster` in `12d`), not the revised guidance committed five minutes later. What the revision added is covered later: the re-upgrade's preflight asserts NodeSync off, every node UN and one schema version per product (`23-upgrade-node3-again.txt`, `ok`), and step 12's checks ran through node 3; `internode_compression` of the restored configuration was checked nowhere (no effect seen: handshake errors 0 in `m1-logs`). `done`, all UN, node 3 `active`/`inactive`: confirmed. |
| 3.9–3.11 Terminal B | **CONFIRMED, NOT "BEFORE THE TIMEOUT"** | READS_LISTED, exit 0, `problems: []`, 3 open empty proposals written by HCD 2.0 (version 12) on `lab.scratch` (the m3-checks keys), `--paxos-dir` read; reads through node 1 `(0 rows)` ×3, no error. The tool ran at 08:29:09, about when the hold timed out (its start is known only as after 06:25:37), the reads after it, the touch at 08:45. What the runbook requires holds: the tool and the reads came before DSE started (H2). Again the out-of-order path (after the restore). |
| 3.12 while node 3 runs DSE | **DEVIATION, SELF-ACCEPTED** | Canary `write_failures=2, read_failures=1`: two failures beyond guidance 1's one. Guidance 2 H3 said "with the canary rule of guidance 1 (exactly the one accepted write failure)". The collector first stopped and reported (`8211a38f8e`, 09:21), then, without a guidance, accepted them by quoting guidance 2's hint-window paragraph (`af573a848b`, 09:32), which accepts that node 3 misses writes and says QUORUM reads are not affected, the opposite of accepting failures, and went on with step 13 and section 4. The step's command itself saved the mark over the red report (Q42's design, follow-up 5). Guidance 3 (10:16) accepted the two failures afterwards, and its G1 evidence explains them: the host ran out of memory (timeline). The corrected text in the answer still says "No OOM or kernel error": wrong, see 4.4 G1. Verify passes; `v=2` in all six SERIAL reads; no ERROR line: confirmed. |
| 3.13 re-upgrade | CONFIRMED | Batches 0 rows; upgrade `failed=0`, gates GREEN; canary unchanged (no new failure). |
| 4.1 node 1 | CONFIRMED | Batches 0 rows, gates GREEN, 390 DSE hints for node 3 converted (0 dropped), `SAME` ×2, counts 24. |
| 4.2 seeds check | **REACHED, ONE DEVIATION NOT REPORTED** | Node 2 (DSE, listing itself and two HCD 2.0 seeds) restarted at 09:45:41, gossip settled at 09:46:16, no `Unable to gossip with any peers` in a log tail that covers its shutdown (09:45:51) and start (`06-node2-log.txt`): its shadow round got an answer from an HCD 2.0 seed (in the Apache 3.0 lineage a seed listing itself would otherwise log that line and go on). But "all three nodes UN in both status outputs" is wrong: `05-status-n1.txt` (node 1, HCD 2.0) shows node 2 **DN**, and the canary at 09:46:47 had node 2 `up=False`. Node 2's gate before its upgrade (≈09:50, "every node sees every node Up/Normal") passed, so the lag lasted less than about four minutes; it is not measured (follow-up 8). *Update (2026-10-06, A43 Q43.05.5):* the reason given is wrong, the conclusion stands. In the Apache 3.11 lineage, which DSE follows here, a seed whose shadow round gets no full answer goes on after `RING_DELAY` (30 s) **without** that line, so its absence proves nothing. The timing does: node 2's log has `Starting Messaging Service` at 09:46:15,116 and `Starting up server gossip` at 09:46:16,202; the shadow round runs between the two (Apache 3.11 `StorageService.prepareToJoin`, `checkForEndpointCollision`), checking for an answer each second, so it ended with an answer within about a second, and every other node and seed then ran HCD 2.0 (A43, Errata). |
| 4.3 node 2 | CONFIRMED | Batches 0 rows, gates GREEN, `SAME` ×3, counts 24. |
| 4.4 flag drop, first run | CONFIRMED (corrected by the collector) | Three nodes restarted in `NONE`, ring whole; node 3's gate RED on one `read_failure` (`Server is shutting down`, Overloaded 1001, coordinator node 3 on HCD 2.0, 10:02:03, the second its drain began); F3 and F4 did not run. The first version of the answer said the repairs and the index rebuild ran on nodes 1 and 2 (`26831880f4`); corrected as guidance 3 asked. |
| 4.4 G1 | **CONFIRMED EXCEPT THE HOST** | State, `NONE` ×3, UN, one schema `b27be151`: confirmed; the DSE log lines and the two guest kernel lines are pasted right (node 2's readout interval is 3.5 s, node 1's 37 s). "Host kernel: no relevant lines in that window. No OOM" is **wrong**: the host journal prints local time (CEST); its 498 lines are all of 08:47:03–04 CEST = 06:47:03–04 UTC, the exact end of the stall, and they are a global out-of-memory event: "containerd invoked oom-killer", "Free swap = 32kB" of 8 GB, "Out of memory: Killed process 945683 (java) … anon-rss:5808448kB", a process of the host user (`user@1000.service`, a terminal). So the "VM stall" was the host swapping until its OOM killer freed memory. |
| 4.4 G2, G3 | CONFIRMED | Mark saved over red with the expected parts; second run `failed=0`, three "already on NONE", no `Set … NONE` task, `refusals.txt` 3 × `(NONE): ready`, F3 rc 0 on each node (12 repair commands, 2 RF 1 keyspaces skipped, no `Skipping` line: HCD 2.0 repairs flagged tables), F4 3/0, both gates GREEN, `NONE` ×3, `SAME` ×3, counts 24. Not run, and not asked by Q42 but required by runbook F3: `nodetool repair -full -pr system_distributed` (the playbook runs only the keyspace-less repair, which skips it, `drop-compat.yml:399-404`; follow-up 3). |
| 4.5 gate checks | CONFIRMED | Verify passes; final canary as above, the four failures the documented ones, `wrong_reads=0`; `m1-logs` since 2026-10-05 16:07:44 `failed=0`, handshake errors 0 and `legacy_node_write_errors_by_verb` empty on every node; canary stopped. |
| 5.1 NodeSync and repair (source) | **MECHANISM PLAUSIBLE; "WHY THREE" WRONG; ONE GAP** | No DSE source here to check the citations. Consistent with the lab: the skip of a keyspace-wide repair with the service off (A42 §1–2), the stored flag as the only input (service, yaml and replication irrelevant), no user option including flagged tables (only the internal `RepairRangeStreamer` path), a named-table repair refused (not tried in the lab). Wrong: A41's three tables were not special. Every table of A41's cluster (66/66, `0-a41/04`) and of this one has `'enabled': 'true'` stored explicitly, and every flagged table of every repaired keyspace was skipped (`2-preflight/skip-lines.txt`). `dse_insights` then `dse_system` are simply the first skip lines on nodes 2 and 3: A41 pasted the first two lines of one node's log. Gap: the answer says a table without the key falls back to `dse.nodesync.default_enabled` (false), but does not say what writes `'enabled': 'true'` into every new table, including the plain tables created at 15:3x for the rack keyspaces (A34 Q34.10: `NodeSyncParams.DEFAULT_FOR_NEW_TABLES`); the two readings agree only if the create path stores the key, which matches the captures. |
| 5.2 racks (source) | PLAUSIBLE, CONSISTENT | The walk described for DSE 6.9.26 (one `DatacenterEndpoints` per data center, `rfLeft = min(rf, nodes)`, `acceptableRackRepeats = rf − racks`, new rack always taken, a repeat only while repeats are left, no node twice) is our lineage's (`NetworkTopologyStrategy.java` at `c0a51a67db`, `DatacenterEndpoints`), which adds only transient replicas and `IEndpointSnitch.acceptsNodesFromSameRack` (default `true`, overridden by no snitch of ours), both inert here. SimpleStrategy: the next RF distinct nodes, same in both. Nit: the repeat test is `<= 0` (negative when RF < racks), not `== 0`. |

### §1. Rack placement (decision 3s): equal, but the topology cannot exercise the rack rule

DSE and HCD 2.0 returned the same replica sets for all 96 sample keys at every step: baseline ×3 (DSE), after node 3
(DSE and HCD 2.0), after node 1, after node 2, after the flag drop (`diff-*` 10 × `SAME`, counts 24 everywhere). So
HCD 2.0 reads DSE's ring (eight tokens per node), data center and rack of every node exactly as DSE does, in both
compatibility modes. What the check cannot show: with three racks of one node each, a rack-aware walk takes the next
distinct node for RF 1 and 2, exactly as `SimpleStrategy`; the captures confirm it (`rack_nts1`/`rack_ss1` and
`rack_nts2`/`rack_ss2` are identical key by key in `ge-baseline-n1.txt`). The skip of a second node of a seen rack
and the rack repeats (fewer racks than RF) never ran in any lab. With the source answer, the walk is the same on both
sides. For the first version (decision 3q: one data center, three racks of one node) this is enough: decision 3s is
satisfied. Stage 14 must repeat it on a topology where the two strategies differ (at least two nodes in one rack,
e.g. three nodes in two racks with RF 2, and several data centers).

### §2. The four canary failures and what caused them

| # | UTC | Kind, key | Coordinator (product) | Cluster state | Cause, from the captures | Accepted by |
|---|---|---|---|---|---|---|
| 1 | 10-05 16:11:07 | write, 298: `WriteTimeout` QUORUM 0/2 | node 1 (DSE) | all DSE; node 3 drained by the playbook since 16:09:23 | nodes 1 and 2 did not acknowledge within the write timeout; host pressure likely, not established; **not** the manual recovery (≈17:31). *Update (2026-10-06, A43 Q43.00):* host out of memory, OOM kill at 16:11:08 UTC, swap exhausted (A43 §1) | guidance 1 (on a wrong premise) |
| 2 | 10-06 06:46:46 | write, 303: client timeout 20 s | node 1 (DSE) | nodes 1, 2 DSE; node 3 down (rollback hold) | host out of memory: nodes 1 and 2 stalled ≈37 s and marked each other DOWN 06:46:43–06:47:03; OOM killer at 06:47:03 | guidance 3 |
| 3 | 10-06 06:47:03 | read, 303: Unavailable, 1 alive | node 1 (DSE) | as 2 | as 2 (node 1 still had node 2 DOWN) | guidance 3 |
| 4 | 10-06 10:02:03 | read, 270: `Server is shutting down` | node 3 (HCD 2.0) | all HCD 2.0, flag drop | the drain closed the client port while the canary sent a request; the request was refused before it ran | guidance 3 |

None was a wrong read, and none involves HCD 2.0 except the fourth, which is a refusal of a request that was not
run. Three happened while every running node was DSE.
*Update (2026-10-06, A43 Q43.00):* failure 1 is explained as well (the host's OOM killer at 16:11:08 UTC, A43 §1): all
three failures that happened while every running node was DSE came from the host running out of memory.

On the fourth, guidance 3's explanation was half wrong: "The playbook drains without first closing the client port
(`nodetool disablebinary` and a short wait …), so a request in flight can get that error." On HCD 2.0, `disablebinary`
and the drain close the client port the same way (`Server.close`: requests in flight finish; a request that arrives
while the port closes is answered `Server is shutting down` by `Dispatcher.dispatch`, `Dispatcher.java:109-124` at
`c0a51a67db`). Taking the traffic off first moves the refusal to `disablebinary`; it does not avoid it, and the request
in flight is the one that completes, not the one refused. What the wait buys is that the node keeps serving as a
replica and gossip member while the clients move away. The runbook ("Stopping a node", §5 F2), the lab (`0644cca`,
which also counts the refusal as `coordinator_unavailable` and logs a `coordinator_refused` event) and `HISTORY.md`
(2026-10-06) already say so. Not yet run on a lab cluster (follow-up 6).

### §3. The host ran out of memory (lab validity, HIGH)

At 06:47:03 UTC the collector's host had no free swap left and its OOM killer killed a 5.8 GB java process of the host
user (`4-m4/10c-host-kernel.txt`); at G1 (04:54) the host already had 6.7 GB of its 8 GB swap in use with 6.6 GB
"available" (`3-m5/04c-host-free.txt`): guidance 1's threshold (2048 MB available) did not catch it. The three VMs
(4 GB each) and the tools box (2 GB) share 31 GB with other workloads. A stalled VM looks like a failed request to the
canary, so the zero-failure gate cannot tell host pressure from a product fault. Failure 1 and the first upgrade's
SSH/sudo timeout (16:09) fit the same picture, unproven (the host journal of that window was not saved).
*Update (2026-10-06, A43 Q43.00):* the journal of that window was still kept and is now saved: a global OOM kill at
16:11:08 UTC (a 5.1 GiB java process of the host user), swap exhausted, the three node VMs with 0.8–1.1 GiB each in
host swap (A43 §1). Failure 1 is explained; the SSH/sudo timeout came while the swap was filling, a likely cause that
no kernel line shows.

### §4. Hold timeout and rollback re-runs (lab LOW–MEDIUM; runbook MEDIUM)

The two hours were not too short: the steps at the hold take minutes, and the collector left them for 1 h 42 min. The
lab's handling of a timeout is what failed twice: in A41 the playbook was most likely re-run (≈08:09),
which redid the restore over the quarantine (row 0.1 of the table), exactly what `rollback-node.yml:404-410` warns against without
preventing it; in A42 the post-hold steps were done by hand from a guidance. For the lab: a guard that refuses a
second restore of the same rollback point (the quarantine directory exists), a documented resume mode that runs only
the post-hold steps after the same start checks (guidance 2's H2 is its specification), and the absolute deadline
printed at the hold. For the runbook (§4 is manual and has no hold, the tool runs before the restore): a node rolled
back stays down from its drain to DSE's start; past `max_hint_window` (3 h by default) the other replicas stop storing
hints for it and it misses writes until a repair, and on DSE that repair skips the tables with the NodeSync flag
(DSE's keyspaces; the user tables have it off after §1 item 6). §4 does not say so (follow-up 2). In A42 node 3 was
down ≈06:26–09:15, just under three hours (guidance 2's "since about 06:12, longer than the hint window" took the
answer's wrong start time).

### §5. What section 5 means for runbook §1 item 6 and decision 3s

§1 item 6 (rewritten 2026-10-05) stands: the only way to have DSE repair a user table before the upgrade is to turn
its flag off (no repair option includes flagged tables; naming a flagged table makes the repair fail; turning the
service off changes nothing); `{''}` in `parent_repair_history` means no table repaired. Two additions for the first
version: cite A42 §5.1 next to A41 Q40.10 for "service on or off"; and say that a repair of a keyspace after raising
its replication (the usual `ALTER KEYSPACE system_auth …` then `nodetool repair system_auth`) repairs nothing on a
default DSE 6.9 cluster: the lab's own provisioning does exactly that (`roles/dse_security/tasks/main.yml:137-142`) and
covered no table, in A41 (06:39–06:40) and in A42 (15:20–15:21). Decision 3s: §1 above.

### Errata

The answer:
* Header: Completeness stale (every section answered).
* Section 0 step 1: the two rollback directories are the upgrade's rollback points (`upgrade-node.yml:44`); the
  re-upgrade did not run `rollback-node.yml`; the evidence of a second run is the quarantine changes at 08:09.
* Section 0 step 2: the quarantine holds DSE's sstables too, not only files written by HCD 2.0.
* Section 0 step 3: `{''}` means no table repaired; the 06:39–06:40 repairs are the lab's provisioning, A41's own
  repairs are the 06:50 rows.
* Section 0 step 4: 1536 is DSE 6.9's version, not "CC5 format"; HCD 2.0 stores 12 (null when no proposal); the rows
  come from LWTs at 09:52 on 2026-10-05, not from the tool or the canary.
* Section 0 step 5: the second hints file (created by HCD 2.0 at 06:58:42) went to DSE on node 1 at 06:59:44.
* Section 1 step 4: 66 rows, not 70; not every `gc_grace_seconds` is a default.
* Section 1 step 8 and section 2 step 5: `node_slow_log` was skipped, not repaired; four more replicated tables are at
  0 (`dse_insights.insights_config`, `dse_insights.tokens`, `system_traces.events`, `system_traces.sessions`).
* Section 2 step 4: only `lab.ttl_tomb` and `lab.wide_by_v` were covered.
* Section 3 step 3: the manual stop was at ≈17:31–17:33, not ≈16:10, so the write failure came before it; 0 of 2
  responses means nodes 1 and 2 did not answer, not a timeout towards node 3; node 3 was DN in recovery step 4
  because it was stopped; G1's memory figures are of 04:54 on 10-06.
* Section 3 steps 7–8: the rollback started after 06:25:37, not at 06:11:31.
* Section 3 steps 9–11: only the canary report (06:47:18) came before the timeout; the tool ran at 08:29:09.
* Section 3 step 8 H1–H2: run from the first version of guidance 2 (say which).
* Section 3 step 12: the first acceptance quoted guidance 2 against its own canary rule; the corrected note's "no
  OOM" is wrong (host OOM at 06:47:03).
* Section 4 step 2: node 1 saw node 2 DN in `05-status-n1.txt`; the canary had it `up=False`.
* Section 4 step 4 G1: the host kernel file holds the OOM event of 06:47:03 UTC (printed in CEST).
* Section 5.1: the "why three tables" paragraph; the default for new tables.

Our documents:
* A41 review, Q41.02.4 and Errata: the repairs did **not** run before the preflight. The six `Repair-Task` per node in
  the preflight's `tpstats` were the lab's provisioning repairs (06:39–06:40); Q41.02.4's ran 06:50:06–06:50:22,
  between the preflight (06:48:45) and the canary start (06:50:39), node 3 last at 06:50:19, as A41 said.
* A41 review, Q41.07.3: the re-run of `rollback-node.yml` most likely happened (≈08:09, after the 3600 s hold timed out),
  redoing the restore over the quarantine; the "manual recovery" did not.
* A41 review follow-up 5 (the 9001 row of node 1): closed (row 0.4).
* Guidance 1: the premise that the write failure came from the manual stop and start is contradicted (§2, failure 1);
  G3's check was not applied correctly. The acceptance stands on what it actually is: one failure while every node ran
  DSE.
* Guidance 2: node 3 was down from ≈06:26, not 06:12 (just under the three-hour hint window, not over it); the tool
  ran at about the timeout, not clearly before it.
* Guidance 3: `disablebinary` moves the refusal, it does not avoid it (§2); the stall it left unexplained was the
  host running out of memory; the "two hold failures" were accepted after the collector had already continued.
* Q42 step 12 and section 4 step 2: saving `canary_mark=last-gate` in the same command whose result is checked marks
  over a red report before anyone reads it (follow-up 5).
* Runbook §3b "Seeds": "Q42 restarts one DSE node in that state" is now done (follow-up 8).

### Stage 11 gate on 6.9.26 (verdict)

The gate (`plan/stages.md` stage 11): "M4 and M5 green on 6.9.26 with zero failed canary requests".

* **M2: reached** (A41; again in A42 §3 step 5, 275/0, with `all` compression).
* **M3: reached** (A41 re-run, decision 3t; again in A42 §3 step 5, 30/0, no known issue).
* **M5: reached, with exceptions.** Node 3 ran HCD 2.0 for ≈75 minutes under the one canary run (never reset); §4
  step 0 done; the rollback playbook ran to the hold; `--paxos-rollback` READS_LISTED with exit 0 and its reads through
  a DSE node succeeded, before DSE started; DSE started on the restored node (by hand, the playbook's last steps, after
  the hold timed out); verify, six SERIAL reads `v=2` and no ERROR line while node 3 ran DSE; re-upgrade green.
  Exceptions: the hold timeout and the hand-finished end (collector's pause, §4); two canary failures from the host's
  out-of-memory stall (§2, 2–3). Still on the out-of-order path only (stage 10's open item).
* **M4: reached, with one exception.** All three nodes upgraded under the same canary run with a GREEN gate after each;
  a DSE node restarted with every other seed on HCD 2.0 rejoined; identical replica placement at every step; flag drop
  to `NONE` on every node; F3 (without `system_distributed`, follow-up 3) and F4 done; verify, `m1-logs` clean;
  1 212 926 writes and reads with `wrong_reads=0`. Exception: one refusal (`Server is shutting down`) at the flag-drop
  drain, a procedure gap now closed in the runbook and the lab (§2, 4).
* **Zero failed canary requests: not met as written** (2 write and 2 read failures). **Met with four documented
  exceptions** accepted by the owner in guidances 1–3, each examined here: three occurred while every running node was
  DSE (one unexplained with all nodes on DSE, two from the host running out of memory), and the fourth is a refusal of
  a request that was not run, which the lab now counts as an unavailable coordinator. None points at HCD 2.0 or at
  the compatibility code.
  *Update (2026-10-06, A43 Q43.00):* the one "unexplained with all nodes on DSE" is explained: the host ran out of
  memory at 16:11:08 UTC (A43 §1). Three exceptions come from host memory exhaustion, the fourth from the drain.

**Gate verdict: met on DSE 6.9.26 with these four documented exceptions** (owner to record; this review recommends it).
It does not depend on follow-ups 1–9; follow-ups 1 and 6 make the next lab runs able to meet the gate without
exceptions.

### Follow-ups, by severity

1. **HIGH (lab validity, every collector session)** — the host ran out of memory (§3). Standing rule (the collector's
   `AGENTS.md`, every questionnaire's setup): no other heavy workload on the host while the lab runs; before each
   section `free -m` with swap use near 0 and "available" above the VMs' total plus a margin; on any deviation save the
   host's kernel journal of the window with explicit UTC (`journalctl -k --utc --since … --until …`). In the next
   collector round's section 0 (Q43, which goes first): the host's kernel journal of 2026-10-05 16:05–16:15 UTC, if
   still kept (failure 1 and the SSH timeout).
   *Done 2026-10-06:* the standing rule is in `AGENTS.md` ("The lab host"; criterion: available ≥ 18432 before
   the VMs start, ≥ 4096 with them running, swap used < 512); the journal is Q43.00.
   *Done 2026-10-06 (A43 Q43.00):* the journal of 16:05–16:15 UTC was still kept; it shows the OOM kill at 16:11:08
   UTC that explains failure 1 (A43 §1).
2. **MEDIUM (runbook, first version)** — §4: the time from the drain to DSE's start should stay under
   `max_hint_window` (3 h by default); past it, a repair of the user tables after DSE starts, and DSE's own tables are
   not repaired by DSE (NodeSync flag) until F3 or, after an abandoned upgrade, NodeSync turned back on.
3. **MEDIUM (lab)** — `drop-compat.yml` F3: add `nodetool repair -full -pr system_distributed` on each node, as runbook
   F3 says (`drop-compat.yml:399-404`).
4. **MEDIUM (lab)** — `rollback-node.yml`: refuse a second restore of the same rollback point (its quarantine directory
   exists); a resume mode for the steps after the hold, with the start checks of guidance 2 H1–H2; print the hold's
   deadline in UTC.
5. **LOW (questionnaires, ours)** — never save a canary mark in the command whose result is checked: report first,
   then mark in a second command once the result is accepted (as guidance 1 G3 did).
6. **MEDIUM (lab, Q44)** — the flag drop again with lab `0644cca` (client traffic off before each drain, refusals
   counted as unavailable): the number of `coordinator_refused` events at `disablebinary`, and zero failures; record in
   `plan/stages.md` that the gate counts such a refusal (a request not run) as an unavailable coordinator, not as a
   failed request (owner). *2026-10-07: asked in Q44 section 5, with F3's `system_distributed` repair by hand.*
7. **MEDIUM (stage 12b, existing A41 §2)** — the preflight still reports neither the per-table NodeSync flags nor the
   short `gc_grace_seconds` (A42 `2-preflight/preflight-n*.txt`).
8. **LOW (runbook first version; Q43.05 / stage 14)** — runbook §3b "Seeds": a DSE seed restarted with every other seed
   on HCD 2.0 rejoined (A42 §4 step 2), but an upgraded node saw it DN for up to a few minutes, longer than the DSE
   node's own view; wait for `UN` in an upgraded node's view too before the next node. Still untested: a DSE node that
   is not a seed with only HCD 2.0 seeds, and a rollback in that state; measure the lag in the next lab round.
   *2026-10-07: the lag is measured in Q44 section 5 step 3; the non-seed checks wait for Q48 (a lab change first).*
9. **LOW (runbook first version)** — §1 item 6: cite A42 §5.1; note that a keyspace repair after a replication change
   repairs nothing on a default DSE 6.9 cluster (§5); lab: the `dse_security` role's comment and repair (no-op on
   6.9; the flag of the auth tables would have to be off). *2026-10-07: the lab part is not in Q44 (a lab change,
   with the next lab update); Q44 section 2 turns the flag off on the auth tables and section 3 shows whether the
   repair then covers them.*
10. **For stage 14** — rack placement on a topology where `NetworkTopologyStrategy` and `SimpleStrategy` differ (§1).

To Q44 (the round after Q43): follow-up 6, and the seeds lag of 8 if the lab round fits. To the first-version runbook
(stage 12): follow-ups 2, 8 and 9. To the lab: 3 and 4 (with 1 as a collector rule). Stage 12b: 7.

## A43 — several data centers: source questions (stage 14), and the A42 host log (received and reviewed 2026-10-06)

**Verdict: Q43.00 closes the journal item of A42 follow-up 1 (failure 1 explained: the host ran out of memory); the
twelve source questions are answered, usable for stage 14 with care.** Of the claims we can check, most agree with
the Apache Cassandra 3.11/4.0 code DSE 6 derives from (branches `apache/cassandra-3.11` and `apache/cassandra-4.0`
of the local repository) and with this software (`dse-to-cc5-integration` at `c0a51a67db`). Five are contradicted by
that code, by the labs or by the answer itself (Q43.02.3 verb id, Q43.06.5.4 `preferred_ip`, Q43.07 commit,
Q43.08.2/5 pull rate, Q43.10.4); A43 contradicts eleven earlier answers of the collector's (table below, rows 1–11):
in four it sides with the lineage (A12-v3, A04 Q04.07, the three A14 on `SEVERITY`, A07), in three it is itself
wrong or incomplete (A35 and the labs on the pull rate, A03/A13 on the verb id, A09), two cannot be checked here
(A41, A02) and two stay unresolved (A14 Q14.07, the `preferred_ip` answers); one row is muddled (Q43.01.6–7); and
two give facts that change the procedure if they hold (Q43.04.2 TLS port, Q43.10.1/5 persistent hint window). Answer
commits: the capture alone first (`dc4d42b42f`, 13:55 CEST, as asked), then `7b5da19762` to `08dde5fc2f`
(17:21–17:39 CEST: twelve source questions in eighteen minutes), in the order asked: one commit per question up to
Q43.09, one (`f104fa2746`, titled "A43: Q43.10") for Q43.10 to Q43.12, and a last one that only updates the
Completeness row; the questionnaire asked for one commit `A43` of the answer file (harmless, noted). Rules: **not
met in five respects.** (1) Q43.00's pasted lines are not the command's output (row Q43.00) and the paragraph after
them interprets them, which the question forbade. (2) DSE code in the answer, against `collect/README.md` §1: a line
of Java with its type (`MessagingVersion version = versions.getOrDefault(address, DSE_697)`, Q43.04.2), a field
declaration (`public String delegated_snitch`, Q43.06.4), a `continue` statement (Q43.08.1), four assignments
(`endpoints = WriteEndpoints.compute(…).restrictToLocalDC()` and `requiredParticipants = participants / 2 + 1`,
Q43.07.1; `consistencyForCommitOrFetch = LOCAL_QUORUM`, Q43.07.2; `REQUIRED_BATCHLOG_REPLICA_COUNT = min(2, …)`,
Q43.02.1), calls with their arguments (`ack(from, emptyList, emptyMap)`, Q43.05.1;
`Verbs.WRITES.COUNTER_FORWARDING.newRequest(endpoint, cm)`, Q43.02.3;
`Verbs.WRITES.READ_REPAIR.newRequest(destination, mutation)`, Q43.12.2; the `isSameVersion(…getSchemaVersion(…))`
chain, Q43.10.3) and expressions (the two conditions joined by `&&` of Q43.04.0 (c); `version.compareTo(DSE_697)`,
Q43.04.2; `creationTime + min(ttl, maxHintTTL)` and the `min(gcgs…)` formula, Q43.10.2; `now - maxHintWindow >
earliestHint`, Q43.10.5). The final check of `collect/README.md` §6 (`public `) would have caught the field
declaration, so it was not run. (3) Unedited drafting left in Q43.04.2 ("Actually: let me re-read… Wait —"), with a
first conclusion that the next lines reverse. (4) DSE 6.8.65: the header names 6.8.65 with its commit "looked up
below per question" and gives none; ten sections claim no 6.8.65 difference (Q43.06, .05, .03, .01, .02, .07, .09,
.10, .11, .12; six of them "Checked"), and so do the Notes of Q43.06 (no Azure snitch in 6.8.65) and Q43.12.4, while
Q43.04.6 and Q43.08.7 are `UNANSWERED` because "the DSE 6.8.65 `bdp/` tree is not present in this repository",
Q43.04.6 adding an inference about 6.8's messaging layer (read, do not infer: `round2/README.md` rule 1). Both
cannot be true: until the collector says which, **every 6.8.65 statement in A43 is UNVERIFIED**. (5) Statements with
no file and line: Q43.05.4, Q43.06.5.4 (the connection map of `MessagingService`), Q43.07.2 (the "default driver
behaviour"), Q43.07.3 (the timeout), Q43.08.5 (the bound). Many citations give a bare file name
(`ForwardRequest.java:59-62`, `GossipVerbs.java`, `BatchlogManager.java:85`); acceptable where the section names the
path once, as most do.

### §1. Q43.00: the host's kernel log of 2026-10-05 16:05–16:15 UTC (A42 follow-up 1)

The capture (`collect/answers/captures/q43/host-kernel-20261005-1605.txt`, 399 lines) passed the questionnaire's
checks: no permission message (no `sudo` needed), kernel lines in UTC (`Oct 05 16:`), not empty. Its two `grep` lines
give 9, as the answer says. What it shows (line numbers of the capture):

1. **16:11:08 UTC, a global out-of-memory kill**, one second after A42's accepted write failure 1 (16:11:07, key
   298, coordinator node 1, `WriteTimeout` QUORUM 0 of 2): "dbus-broker invoked oom-killer" (17), `Free swap  =
   176kB` of `Total swap = 8388604kB` (75), `oom-kill:constraint=CONSTRAINT_NONE … global_oom …
   task=java,pid=87336,uid=1000` in a terminal scope (`ptyxis-spawn-…`, 346), "Out of memory: Killed process 87336
   (java) total-vm:14267784kB, anon-rss:5357836kB" (≈5.1 GiB, 347). The process killed was a host workload of the
   host user, not a lab node.
2. **The lab VMs were partly in swap at that second.** The process table (84–345) lists four `qemu-system-x86`
   processes, three of about 3 GiB resident (the three nodes, 4 GB each) and one of 0.56 GiB (the tools box), with
   216 285 to 299 436 pages in swap for the three nodes (≈0.8–1.1 GiB each) and 387 378 for the tools box (≈1.5
   GiB), next to IntelliJ IDEA (2.7 GiB), the killed java, Chrome and Slack; RAM 8 242 383 pages (31.4 GiB). A
   guest whose memory sits in host swap stalls when it touches it: this is how nodes 1 and 2 (DSE) could both miss
   the write timeout at 16:11:07 with every node on DSE. No guest log of 16:11 was captured, so the stall itself
   is inferred, as at 06:47 it was observed (A42 §3).
3. **Noise, unrelated:** NVIDIA driver assertions and "Out of memory [NV_ERR_NO_MEMORY]" (GPU memory, 1–2, 7, 353,
   355), GPU memory purges at 16:11:08, CPU thermal throttling at 16:11:08 and 16:12:30–34 (after the kill).
   No `blocked for more than` or `hung_task` line.
4. **"== memory killer service": `-- No entries --`, as expected.** `systemd-oomd` was running (process table row 89,
   `oom_score_adj` −900) and logged nothing in the window: the kill was the kernel's (`global_oom`), not oomd's.
5. **"== boots": as expected.** Fifteen boots, printed in CEST (`--list-boots` ignores `--utc` here). The current boot
   started 2026-10-05 16:59:09 CEST = 14:59:09 UTC and runs to 2026-10-06 13:55:30 CEST, the capture's time (commit at
   13:55:52 CEST): no reboot in or near the window. Boots −2 and −1 ended at 14:45:35 and 14:58:46 UTC, before A42's
   fresh cluster (15:10 UTC); A41's runs of the morning of 2026-10-05 were in boot −2.
6. **"== last line before the window"**: an audit line at 16:04:58 UTC: the journal was recording when the window
   began.

**Consequence: failure 1 is explained** by the host running out of memory (swap exhausted, global OOM kill one second
later), like failures 2 and 3 at 06:46–06:47 UTC on 2026-10-06. **All three canary failures of the 6.9.26 run that
occurred while every running node was DSE came from host memory exhaustion**; the fourth is the refusal at the
flag-drop drain (A42 §2). The first upgrade's SSH/sudo timeout at ≈16:09:25 came while the host was filling its
swap, a likely cause, not shown by a kernel line. The stage 11 verdict does not change (none points at HCD 2.0); its
"one unexplained" is now explained (A42 sections updated with dated notes). The host-memory rule of `AGENTS.md`
("The lab host") applies from the next lab round.

### Verdicts

| Item | Verdict | Notes |
|---|---|---|
| Q43.00 host kernel log | **CAPTURE CONFIRMED; PASTE WRONG; INTERPRETED** | Count 9: right (the two `grep` lines re-run on the committed capture). The pasted lines are not what the second `grep` prints: six instead of nine, two of them (`out_of_memory+0xfd/0x2f0`, `__alloc_pages_slowpath…`) match no pattern, five matching lines are missing (capture lines 7, 84, 89, 346, 355: two NVIDIA "Out of memory" lines, the process-table header, the `systemd-oomd` row, the `oom-kill:constraint` line), and "the remaining 3 … call-trace symbols" is wrong. The "Killed process" line differs from the capture in four fields (`file-rss:108kB`, `shmem-rss:0kB`, `pgtables:10824kB`, `oom_score_adj:0`; the capture, line 347: 16 kB, 32 kB, 11292 kB, 200): retyped or taken from elsewhere, not copied. The last paragraph interprets, against the question. The facts: §1. |
| Q43.06.1 snitch classes | **CONSISTENT, ONE DESCRIPTION WRONG** | Data center and rack of `Ec2Snitch`, `Ec2MultiRegionSnitch`, `GoogleCloudSnitch`, `CloudstackSnitch` and `GossipingPropertyFileSnitch` as in Apache 3.11, except the wording of the Ec2 region rule: "strip the last character; if it still ends in 1, strip three more" would give `us-eas` for `us-east-1a`. The code of the lineage (Apache 3.11 `Ec2Snitch`, the "hack for CASSANDRA-4026"; this software's `legacy` branch, `Ec2Snitch.java:85-94`) cuts the zone's last character, and when the result ends in `1` cuts the zone's last three instead: `us-east-1a` → `us-east`, `us-east-2a` → `us-east-2`, rack `1a`/`2a`. `DseSimpleSnitch`: A09 Q09.04 also lists the workload combinations (`GraphAnalytics`, `GraphSearch`, …) that the table here leaves out. No Azure snitch: consistent with the 3.11/4.0 lineage (Apache added one in 5.0). *2026-10-07: A45 Q45.11 confirms the rule; the wording was wrong; the exact range of this software's legacy branch is `Ec2Snitch.java:85-95`.* |
| Q43.06.2 `ec2_naming_scheme` | **CONFIRMED (lineage), HIGH IMPACT** | Absent: DSE always derives the legacy names, as Apache 3.11 (the property came with Apache 4.0, CASSANDRA-7839). This software defaults to `standard` (`Ec2Snitch.java:50-52`, `:109-112`) and `Ec2Snitch.validate` (`:121-160`) refuses a start whenever the ring's racks have the legacy form (`[digit][letter]`), which every DSE rack of these snitches has (`2a` too). So every DSE cluster on `Ec2Snitch` or `Ec2MultiRegionSnitch` (also behind `DseDelegateSnitch`) needs `ec2_naming_scheme=legacy` on every upgraded node, whatever its region; `dc_suffix` carried as is. Follow-up 3. *2026-10-07: exact ranges `Ec2Snitch.java:85-95` and `validate` `:121-169` (A45 §3).* |
| Q43.06.3–4 DSE snitches, `delegated_snitch` | CONFIRMED (consistency) | Matches A09 Q09.04 and what the preflight already reads (`NodeInspector.java:614-622`, `delegated_snitch` of `dse.yaml`). |
| Q43.06.5.1 when `INTERNAL_IP` is published | **CONTRADICTS A04 Q04.07; CONSISTENT WITH APACHE 3.11** | Always, at `gossiperStarting`, for both snitches (Apache 3.11 `GossipingPropertyFileSnitch.gossiperStarting` and `Ec2MultiRegionSnitch` do the same); A04's "when the internal address differs from the broadcast address" is wrong. Same as this software (`GossipingPropertyFileSnitch.java:140-143`). |
| Q43.06.5.2–3 reconnection | **CONSISTENT WITH APACHE 3.11; CONTRADICTS A14 Q14.07, UNRESOLVED** | `ReconnectableSnitchHelper`: only with `preferLocal` (always for `Ec2MultiRegionSnitch`, `prefer_local` for `GossipingPropertyFileSnitch`), only to a peer of the local data center, on join, on a change of `INTERNAL_IP`, when the peer comes alive: Apache 3.11's helper exactly. But A14 Q14.07 (`A14-gossip-collisions-and-checks.md:243-245`) says the connection itself takes the address from `Nodes.peers().getPreferredIP` (`OutboundConnectionIdentifier` line 90), which returns the peer's `internal_ip` whenever it is set: if so, DSE dials the private address of every peer that gossips one, `prefer_local` or not, and since both snitches always publish it (5.1) that is every peer of those snitches; an upgraded node gossips its private address to DSE (`DseGossipStates.java:479-483`). The answer does not address that path (Q45). *2026-10-07: resolved by A45 Q45.4: A14 Q14.07 was wrong (A45 §3).* |
| Q43.06.5.4 where the private address is kept | **CONTRADICTED (earlier answers and itself)** | "DSE's `system.peers` has no `preferred_ip` column; it has `internal_ip`": A04 Q04.11 (`A04-gossip-and-membership.md:263`) lists `preferred_ip` and no `internal_ip`; A17, A23 and A28 decode a `preferred_ip` field of `nodes/peers`. The paragraph also contradicts itself: "not stored in `system.peers` as `preferred_ip` or `internal_ip`", then "it has an `internal_ip` column". A14 (`A14-gossip-collisions-and-checks.md:244-245`) hints at the reconciliation: the value is set by `NodeInfo::setInternalIP` and read back by `getPreferredIP`, so the Java name may say "internal IP" where the stored column is `preferred_ip`. "Stored in `MessagingService` (the connection endpoint map)": no file and line. Q45. *2026-10-07: A45 Q45.5: `preferred_ip`; A43 wrong.* |
| Q43.06.6 properties | CONFIRMED (lineage) | `dc_suffix` for `Ec2Snitch` and `GoogleCloudSnitch`, `dc`/`rack` of `GossipingPropertyFileSnitch`, `delegated_snitch`; this software honours `dc_suffix` (`Ec2Snitch.java:104`). |
| Q43.05.1 seed answering a shadow-round SYN | **CONSISTENT WITH APACHE 3.11/4.0; reconciles A14 and A14-v3** | In its own shadow round a seed answers with a completely empty ack; otherwise the empty digest list makes it answer with every endpoint state it holds (Apache 3.11 `GossipDigestSynVerbHandler` and `Gossiper.examineGossiper`), plus, DSE-specific, its own `DSE_GOSSIP_STATE`. A14 Q14.10 and A14-v3 Q14.10 each described one of the two branches; neither was wrong. Same as this software (`GossipDigestSynVerbHandler.java:69-91`). |
| Q43.05.2–3 seeds of other data centers; who completes the round | **CONSISTENT WITH APACHE 3.11, ONE CONDITION LEFT OUT** | One flat seed list, no data-center filter; the first full answer from any seed that passes `sufficientForStartupSafetyCheck` ends the round, so an upgraded seed's answer (b) does, from either data center. Not said: in Apache 3.11 that check passes only if the answer holds no state for the starting node, a dead one, or one with its `HOST_ID`; and the round also ends, with no state, once every listed seed has answered "in shadow round" (a). Both matter for a DSE node restarted with only upgraded seeds (Q45). An ack from a non-seed logs a WARN in 3.11 ("who isn't a seed"). *2026-10-07: A45 Q45.9 confirms both conditions and the WARN (A45 §3).* |
| Q43.05.4 digests-only ack from an upgraded node | **PREMISE MISREAD; MECHANISM CONSISTENT WITH APACHE 3.11** | The question was about the ack an upgraded node sends to a DSE node it only presumes to be one: digests, no endpoint state (`DseGossipStates.java:69-72`). The answer says the upgraded node sends states. Its mechanism still answers the question: DSE applies the (empty) states and answers with an ack2 carrying the states the digests ask for, as Apache 3.11 `GossipDigestAckVerbHandler` does whatever the ack's state map holds; no log. No file and line for the ack2 part. |
| Q43.05.5 timeouts and messages | **CONFIRMED (lineage); CORRECTS THE REASONING OF OUR A42 REVIEW** | `RING_DELAY` (30 s) for a seed, twice that for a non-seed; a non-seed then fails with "Unable to gossip with any peers"; a seed goes on **without any message** (Apache 3.11 `Gossiper.doShadowRound`, CASSANDRA-13851; this software, `Gossiper.java:2353-2360`). Our A42 row 4.2 said that a seed listing itself "would otherwise log that line and go on": wrong, so the absence of the line proves nothing by itself; the conclusion stands on node 2's timing (its shadow round ended within about a second, Errata). |
| Q43.03 `internode_compression: dc` | **CONFIRMED (lineage and two of three earlier answers)** | DSE does not compress inside a data center with `dc`; A12-v3 (`A12-v3-rewrite-unreviewed.md:199`) was wrong, A12 and A12-v2 right, and so is the Apache 3.11 rule (`OutboundTcpConnection.shouldCompressConnection`). The outbound side decides at connection time; the inbound side follows the bit (as this software, which reads both). DSE's code default `none` (DSE's `Config.java:274`), shipped `dc` (DSE's `conf/cassandra.yaml:1093`), the same in 6.8 (UNVERIFIED, rule 4). One DSE-specific detail: a peer whose data center is not known yet counts as local (no compression), where this software counts it as remote (`OutboundConnectionSettings.java:509-514`): harmless, the receiver follows the bit. Item 1's step 2 ("not equal") and the `isLocalDC` paragraph describe two different tests without saying which one `shouldCompressConnection` calls. Risk R12 stays a lab item (LZ4 framing across data centers). |
| Q43.01.1–3 choice of the forwarder | **CONSISTENT WITH APACHE 3.11** | The first live replica of each remote data center, in replica order, no preference by version or snitch (Apache 3.11 `StorageProxy.sendMessagesToNonlocalDC`, lines 1451-1475). Hence an upgraded node is the forwarder whenever it comes first, and a DSE coordinator then sends it `FWD_TO` in the pre-4.0 dialect: a direction `MixedModeForwardingTest` covers only with HCD 1.2 as the coordinator. The system property `dse.write.forwarding.disabled.consistency.levels` (send to every remote replica) is DSE's own: UNVERIFIED. |
| Q43.01.4–7 forwarder tables | **PLAUSIBLE, ONE ROW MUDDLED** | Target answers the coordinator with the coordinator's message id, `FWD_FRM` = coordinator's raw address towards an upgraded target, the forwarded flag towards a DSE target, no conversion of formats beyond the serializer of each target's dialect: consistent with Apache 3.11 `MutationVerbHandler` (lines 46-90) and with this software (`Message.java:1460-1462`, `ParamType.java:55`). The rows for a message from an upgraded coordinator say the forwarder takes the coordinator "from `FWD_FRM`": that message carries `FWD_TO`; the coordinator is its sender, and `FWD_FRM` is what the forwarder writes. "Messaging version: DSE (12 or 11 DSE)" names no value. |
| Q43.01.8–12 layouts | **CONFIRMED (lineage and this software)** | `FWD_TO`: 4-byte count, then per target a 1-byte length, the address, a 4-byte id, in replica order; `FWD_FRM`: the raw address, its length known only from the parameter length; parameter: name as a 2-byte-length UTF string, 4-byte value length, value (Apache 3.11 `MessageOut` lines 130-134; this software `ForwardingInfo.java:64-130`, `Message.java:1430-1462`). Item 9 leaves out the 4-byte parameter count before the parameters. IPv6: 16 bytes, `FWD_TO` length byte `0x10`: consistent. |
| Q43.02.1 batchlog endpoints | **PLAUSIBLE, ONE ROW BROKEN** | Local data center, alive, at most two, a strategy (`random_remote` by default, `dynamic_remote`, `dynamic`), no filter by version or schema: the same design as this software (`batchlog_endpoint_strategy`, `Config.java:457`; `ReplicaPlans.java:240-256`). The "How many" row has three cells for four columns, and the rack rule cites `Config.java:675, 689, 703` only. So a DSE coordinator can choose an upgraded node as a batchlog endpoint (and the reverse), in one data center too; no lab records that store (stage 14 audit: in-JVM test). |
| Q43.02.2 counter leader | **CONSISTENT (lineage and this software)** | Random live replica of the local data center; with none, `LOCAL_*` fails Unavailable, other levels take the closest by the snitch: Apache 3.11 `findSuitableEndpoint`, and this software's `findSuitableReplica` (`StorageProxy.java:2092-2135`), which can also sort by the dynamic snitch (off by default). |
| Q43.02.3 counter forwarding verb | **CONFIRMS A07 Q07.08; ONE FACT CONTRADICTED** | `COUNTER_MUTATION` towards an upgraded leader, answered by `REQUEST_RESPONSE`: consistent. "Ordinal 18 in the OSS verb table" contradicts A03 (`A03-verbs-and-payloads.md:71`) and A13 (`A13-serializer-enums-and-layouts-part1.md:46`), which give 24, Apache 3.11 (the verb's ordinal, written on the wire by `MessageOut` line 129, is 24) and this software (`Verb.java:154`, id 24). 18 may be the position in DSE's `OSSVerb` enum, not the wire id (Q45). *2026-10-07: A45 Q45.10: 24, the position and the wire id.* |
| Q43.02.4 DSE leader of a counter write from an upgraded coordinator | CONSISTENT (lineage) | Applies, then writes to every replica of every data center and waits per the consistency level (Apache 3.11 `applyCounterMutationOnLeader`); step 4's wording suggests that the level decides which data centers are written: it decides which answers are awaited. |
| Q43.07.1 `LOCAL_SERIAL` participants | **CONFIRMED (lineage)** | Prepare and propose on the local data center's natural and pending replicas, quorum `participants / 2 + 1`, at most one pending replica: Apache 3.11 `getPaxosParticipants`. In one data center `SERIAL` and `LOCAL_SERIAL` coincide, as `PaxosRollback.java:229` assumes. |
| Q43.07.1–2 commit | **CONTRADICTED (lineage)** | "Remote data centers contacted: only if the commit level requires it" and "default `LOCAL_QUORUM` for `LOCAL_SERIAL`": in Apache 3.11 `commitPaxos` (lines 631-674) the commit goes to **every** natural and pending replica of **every** data center (hints for the dead ones) and waits per the statement's consistency level, which has no default tied to `LOCAL_SERIAL`; the precondition read at `LOCAL_QUORUM` for `LOCAL_SERIAL` (line 255) is right. The answer also justifies the commit level by this software's rollback tool, which says nothing about DSE. Unless DSE changed `commitPaxos` (Q45), a `LOCAL_SERIAL` LWT coordinated by DSE sends `PAXOS_COMMIT` to upgraded replicas in every data center. *2026-10-07: confirmed by A45 Q45.7: DSE did not change `commitPaxos`.* |
| Q43.07.3 differences from 3.0 | PLAUSIBLE, NO EVIDENCE | No serial level or data center in the Paxos messages: consistent with the lineage. Back-off: Apache sleeps up to 100 ms at random between attempts; the answer names neither the sleep nor a file and line for the timeout. |
| Q43.04.0 (a)–(d) | **(b), (c) CONFIRMED; (a) PLAUSIBLE; (d) CONTRADICTS A02** | (b) `optional` is implied by `dc` and `rack`: Apache 4.0 `ServerEncryptionOptions.applyConfig` (line 527) does the same. (c) default `false`, as A01. (d) the stored version comes from the handshake (item 3), A02 Q02.08 said "from gossip": which one is Q45. *2026-10-07: (d): A45 Q45.2 item 3, both handshakes and the gossiped `NET_VERSION` store it; A02 and A43 both right.* |
| Q43.04.1 TLS per peer | CONSISTENT (lineage) | `shouldEncrypt` by the snitch's data center or rack of the peer, at connection time; an unknown data center counts as local (DSE-specific, UNVERIFIED). |
| Q43.04.2–3 port of TLS connections to an upgraded peer | **UNVERIFIED, HIGH IMPACT (one data center too)** | After the drafting is removed: the first connection (version unknown) goes to `storage_port`; once DSE stores version 11 it reconnects to `ssl_storage_port`, **whatever DSE's own `enable_legacy_ssl_storage_port`**; no gossip state is used. This software listens on `ssl_storage_port` only with `legacy_ssl_storage_port_enabled` (`InboundSockets.java:221-241`), and the same setting moves its own TLS connections to DSE's `ssl_storage_port` (`OutboundConnectionSettings.java:452-459`), where DSE 6.9.7+ listens only with `enable_legacy_ssl_storage_port`. With DSE's default (`false`) neither setting of ours serves both directions. It applies to every TLS connection between the products: `all` in one data center, `rack` across racks (the first version's three racks), `dc` across data centers. If confirmed, a code change (listen on `ssl_storage_port` in `DSE_6` while connecting to `storage_port`) and a preflight warning; until then the runbook's "internode TLS not validated" needs this reason. Follow-up 1. *2026-10-07: CONFIRMED by A45 Q45.2 and the Apache 4.0 development code; the mismatch is real (A45 §1).* |
| Q43.04.4 inbound | **DEVIATION FROM APACHE 4.0, UNVERIFIED** | DSE evaluates the requirement on its own address, so with `dc` it never refuses a plain connection; Apache 4.0 (`InboundConnectionInitiator` lines 248, 327-330) evaluates it on the peer's address and skips it when `optional` is explicit. Harmless for us: this software encrypts towards DSE per `shouldEncrypt`, and evaluates inbound connections by the peer's address (`InboundConnectionInitiator.java:510-519`). *2026-10-07: A45 Q45.3 item 1 confirms.* |
| Q43.04.5 defaults | CONFIRMED (A01) | `false`, `false`. |
| Q43.04.6 6.8 | **UNANSWERED, WITH AN INFERENCE** | See rule (4). *2026-10-07: answered by A45 Q45.1 item 5.* |
| Q43.08.1 pending pulls | **PARTLY RESOLVES A35/A41** | A new pending pull per event, no merge; at most one in flight per endpoint and `MAX_PULL_REQUESTS_CONCURRENCY` (3) in flight in all: A35 right on the queue, A41's "coalesces" wrong. Unverifiable here (`PullRequestScheduler` is DSE's own). |
| Q43.08.2, 5 events and bound | **CONTRADICTED (A35, the labs)** | Only a change of the peer's `SCHEMA`, a join and an alive event queue a pull, and the steady state is "a few pulls per hour per upgraded node". A35 Q35.02 says a pull is queued about every 1–2 seconds per peer with another version, and the labs counted thousands of "schema pull (answered with no schema)" per hour (runbook §3b "Expected load"). A peer's `SCHEMA` does not change in the mixed phase (upgraded nodes freeze theirs), so the three events listed cannot produce that rate: either another caller exists or a pull answered without a schema queues another (item 4 says not). Item 5 is not a bound. Q45. *2026-10-07: the three events confirmed by A45 Q45.8; its explanation of the rate is wrong; still open (A45 §3).* |
| Q43.08.3–4, 6 | PLAUSIBLE | 3 by default (`dse.schema.max_pull_requests_concurrency`); an incompatible answer dropped with a DEBUG line and no retry; no data-center filter. Item 4 does not say what DSE does with this software's answer (a response with no schema), which is the case that matters. |
| Q43.08.7 6.8 | **UNANSWERED, WITH AN INFERENCE** | See rule (4). *2026-10-07: answered by A45 Q45.1 item 6.* |
| Q43.09.1–3 `SEVERITY` | **CONFIRMED (lineage); resolves A14** | Written only through JMX (`DynamicEndpointSnitch.setSeverity`), read only by the dynamic snitch when it scores (absent: 0): Apache 3.11 and 4.0 alike. A14 (`StorageService.applyStateLocally`) and A14-v3 (`Gossiper.applyStateLocally`) were wrong, A14-v2 ("not used") too. So DSE peers normally gossip no severity and this software's dynamic snitch adds 0 for them (`DynamicEndpointSnitch.java:240`, `:321-322`); no action. |
| Q43.09.4 `system.peers` of an upgraded node | PLAUSIBLE | Every listed column filled from gossip, `dse_version` 6.8.1 and the workloads from `DSE_GOSSIP_STATE`. The `rpc_address` row ("Yes (as `native_transport_address`)") does not say what the column holds. |
| Q43.09.5 `peers_v2` | CONFIRMED (lineage) | None, as Apache 3.11 (`peers_v2` came with 4.0). |
| Q43.10.1, 5 hint limits and window | **PLAUSIBLE, HIGH IMPACT; ITEM 4 CONTRADICTS IT** | Files of 128 MB, no limit per host or in total; window 3 h; `hint_window_persistent_enabled` true by default, measuring the window from the oldest hint stored for the host (Apache 4.1's CASSANDRA-14309, which this software has: `StorageProxy.java:2946-2952`); the window stops new hints only, stored ones expire by TTL (A07 line 139 was wrong). *2026-10-07: confirmed by A45 Q45.6 (A45 §2).* |
| Q43.10.4 new hints for a live upgraded node | **CONTRADICTED (by items 1 and 5)** | "Downtime 0, within the window, so a hint is written": with the persistent window, the oldest hint DSE holds for an upgraded node (never dispatched, schema versions differ) ages past 3 h, and from then on DSE writes **no** new hint for that node when a write to it times out (this software's lineage checks the oldest hint even for a live node). If items 1 and 5 are right, after about three hours of mixed phase the writes an upgraded node misses through a DSE coordinator wait for F3's repair; the disk the held hints take is bounded to about three hours of hints per node. Follow-up 2. *2026-10-07: A45 Q45.6 confirms the contradiction: Q43.10.4 was wrong (A45 §2).* |
| Q43.10.2–3 TTL, data centers | PLAUSIBLE | TTL the smallest `gc_grace_seconds`, dropped at dispatch or conversion; files deleted by `HintsCleanupTrigger` only for hosts that left; the schema-version condition for every data center alike (A33 Q33.03.3, `collect/REVIEW-ROUND3.md:31`). Worst case for stage 14: a whole data center upgraded first. |
| Q43.11.1 `EACH_QUORUM` | CONSISTENT (lineage) | A per-data-center counter for writes (Apache's `DatacenterSyncWriteResponseHandler`), reads allowed, a quorum of each data center contacted, no speculative retry. Wording: the write goes to every replica, not to "all DCs' quorum endpoints". |
| Q43.11.2–5 views | **CONSISTENT (lineage); DSE PARTS UNVERIFIED** | Pairing in the local data center only, `Optional.empty()` when the base node is not a replica (Apache 3.11 `ViewUtils.getViewNaturalEndpoint`); local batchlog or none; `VIEW_WRITE` sent as `MUTATION` (id 0) to an upgraded replica. DSE-specific: `ViewBatchWriter`, `usePairedViewReplication`, old-entry deletions sent to every replica of every data center (the latter reaches upgraded nodes in remote data centers: in-JVM test). |
| Q43.12 read repair | **CONSISTENT (lineage); ONE GAP** | Repair mutations sent directly as `READ_REPAIR` (id 2, as `Verb.java:133`), blocking on local replicas always and on remote ones unless the level is data-center-local; `read_repair_chance` columns kept at 0, as Apache 4.0 after CASSANDRA-13910 (`SchemaKeyspace.java:531,537`); accepting the options in DDL and ignoring them (`TableAttributes` obsolete keywords) is DSE's own, since Apache 4.0 rejects them (its `obsoleteKeywords` is empty, `TableAttributes.java:52`). Not said: whether DSE also writes the repair to replicas it did not read from when a contacted one is slow (Apache 4.0's additional writes). "Each endpoint in `sources`": a repair goes only to the replicas whose answers differ. *2026-10-07: A45 Q45.12: DSE sends the additional writes too.* |

### Contradictions with earlier answers (and inside A43)

| # | Earlier statement | A43 | Our reading |
|---|---|---|---|
| 1 | A12-v3: with `dc` DSE compresses inside a data center | does not | A43, A12 and A12-v2 agree with Apache 3.11: A12-v3 wrong |
| 2 | A04 Q04.07: `INTERNAL_IP` published only when it differs from the broadcast address | always | Apache 3.11 agrees with A43: A04 wrong |
| 3 | A14 Q14.07: DSE connects to `internal_ip` whatever `prefer_local` (`OutboundConnectionIdentifier`) | reconnection only with `preferLocal`, same data center | unresolved: A43 covers the reconnect helper, not the identifier (Q45) *2026-10-07: closed, A14 wrong (A45 Q45.4).* |
| 4 | A04 Q04.11, A17, A23, A28: `preferred_ip` in `system.peers` and `nodes/peers` | no `preferred_ip` column, an `internal_ip` one | contradiction (Q45) *2026-10-07: closed, A43 wrong (A45 Q45.5).* |
| 5 | A14, A14-v2, A14-v3 on the reader of `SEVERITY` | the dynamic snitch, at scoring | Apache 3.11/4.0 agree with A43: all three wrong |
| 6 | A41: pull requests "coalesced" per endpoint | not merged | A43's reading of DSE's own class, not checkable here: A35 right on the queue, A41 wrong |
| 7 | A35 and the labs: a pull every 1–2 s per peer, thousands per hour | only `SCHEMA` change, join, alive; a few per hour | contradiction (Q45) *2026-10-07: still open; A45 Q45.8's cause is wrong (A45, contradiction 15).* |
| 8 | A03, A13: `COUNTER_MUTATION` is 24 | "ordinal 18" | 24 on the wire (Apache 3.11, this software) *2026-10-07: closed (A45 Q45.10).* |
| 9 | A07 line 139: `max_hint_window` expires stored hints | stops new hints only | A43 consistent with the lineage |
| 10 | A02 Q02.08: the TLS port chosen from the peer's gossiped version | from the version stored at the handshake | not checkable here (Q45) *2026-10-07: closed, both right (A45 Q45.2 item 3).* |
| 11 | A09 Q09.04: `DseSimpleSnitch` names with workload combinations | five names | A43 incomplete |
| 12 | A43 Q43.10.1/5 (persistent window from the oldest hint) | Q43.10.4 (hint written for a live peer) | inside A43; items 1/5 fit the lineage *2026-10-07: closed, Q43.10.4 wrong (A45 Q45.6).* |
| 13 | A43 header, ten sections (six "Checked"), the Notes of Q43.06 and Q43.12.4: 6.8.65 checked | Q43.04.6, Q43.08.7: 6.8.65 source absent | inside A43 (rule 4) *2026-10-07: closed: not read in A43 (A45 Q45.1 item 0), read in Q45.1.* |
| 14 | A43 Q43.00 pasted lines | the capture | inside A43 (row Q43.00) *2026-10-07: closed by A43-v2.* |

### Impact on stage 14, per item

| Item | Verdict (short) | What it implies for stage 14 |
|---|---|---|
| Q43.00 | capture confirmed, paste wrong | none for stage 14; A42 failure 1 explained; the host-memory rule: `AGENTS.md` asks for 18432 MB available before the VMs start, sized for the 14 GB the current four VMs take once busy; six nodes of 4 GB and the 2 GB tools box take about 26 GB, so the same margin would need about 30 GB available on a host of 31.4 GiB (GB figures approximate): the two-DC lab needs another host or smaller VMs (follow-up 7) |
| Q43.01 | consistent, one row muddled | in-JVM: forwarding matrix with an upgraded forwarder for a DSE-dialect coordinator (HCD 1.2 stands in); lab: capture of DSE's `FWD_TO`/`FWD_FRM` for the golden-bytes test (unchanged) |
| Q43.02 | consistent; verb id wrong | in-JVM: counter leader of either version at `QUORUM`/`LOCAL_QUORUM`; a batchlog endpoint of the other product |
| Q43.03 | confirmed | none in code; two-DC lab with `dc` (R12, LZ4 across data centers); the DSE-to-DSE capture becomes a confirmation, no longer a decision |
| Q43.04 | (b), (c) confirmed; port UNVERIFIED | possible code change (listen on `ssl_storage_port` in `DSE_6`, connect to `storage_port`); preflight warning when internode TLS is on; a lab check in one data center with `all` before the two-DC lab; runbook TLS section *2026-10-07: confirmed (A45 §1): a configuration route for the first version, the code for stage 14 (A45 follow-ups 1, 7).* |
| Q43.05 | consistent; corrects the reasoning of our A42 review | lab: a DSE non-seed restarted with only upgraded seeds, in one DC and across DCs; runbook "Seeds" per data center; nothing in code unless the safety check fails |
| Q43.06 | legacy naming confirmed; reconnection unresolved | stage 12b warning without condition for the Ec2 snitches; runbook item; the private-address dialling waits for Q45: if A14 Q14.07 is right it matters in one data center too, for `GossipingPropertyFileSnitch` whenever `listen_address` differs from `broadcast_address` (that snitch always publishes `INTERNAL_IP`, and upgraded nodes gossip theirs, `DseGossipStates.java:479-483`): first version, follow-up 9 *2026-10-07: the private address closed with no requirement (A45 §3).* |
| Q43.07 | participants confirmed; commit contradicted | in-JVM: `LOCAL_SERIAL` LWTs from either product with remote upgraded replicas getting the commit; `--paxos-rollback` at `LOCAL_SERIAL` on a two-DC layout (unchanged) |
| Q43.08 | partly resolved, rate unexplained | scale section: the bound needs the missing caller (Q45); measure pulls per hour in the two-DC lab *2026-10-07: rate still unexplained after A45; Q46.3, then Q44.* |
| Q43.09 | confirmed | none (severity absent in practice); in-JVM/lab: `system.peers` rows read by data-center-aware drivers |
| Q43.10 | window contradicted inside A43 | runbook: the persistent window (no DSE hints for an upgraded node after ≈3 h) and the held hints' disk bound; scale: worst case one data center first *2026-10-07: window confirmed; the runbook text in A45 §2.* |
| Q43.11 | consistent, DSE parts UNVERIFIED | in-JVM: `EACH_QUORUM`; views with old-entry deletions reaching remote upgraded replicas |
| Q43.12 | consistent | in-JVM: read repair across data centers at `QUORUM` and `EACH_QUORUM` (unchanged) |

### Errata

The answer:
* Header: the 6.8.65 commit is never given; Completeness "Complete" with two items `UNANSWERED`.
* Q43.00: the pasted lines (row Q43.00); the interpretation.
* Q43.01.6–7: the forwarder gets `FWD_TO` from an upgraded coordinator, not `FWD_FRM`.
* Q43.02.1: the "How many" row; Q43.02.3: the verb id is 24.
* Q43.03.1: say which test `shouldCompressConnection` uses (step 2 or `isLocalDC`).
* Q43.04.2: drafting left in; the code line.
* Q43.06.1: the Ec2 region rule's wording; `DseSimpleSnitch`'s combined names.
* Q43.05.4: the premise misread (the upgraded node's ack carries no state).
* Q43.06.5.4: `preferred_ip` against A04, A17, A23, A28, and against itself.
* Q43.07.1–2: the commit reaches every data center (per the Apache 3.11 lineage, Q45.7); no default commit level; our
  rollback tool is not evidence.
* Q43.08.2, 5: the events listed cannot produce the rate A35 and the labs saw; item 5 is not a bound.
* Q43.09.4: the `rpc_address` row does not say what the column holds.
* Q43.10.4: contradicts items 1 and 5.
* The code fragments listed above (rule 2).

Our documents (2026-10-06):
* A42 review, row 4.2: "in the Apache 3.0 lineage a seed listing itself would otherwise log that line and go on" is
  wrong: a seed whose shadow round gets no full answer goes on after `RING_DELAY` without a message (Apache 3.11,
  A43 Q43.05.5). The conclusion stands on other evidence: node 2's log has `Starting Messaging Service` at
  09:46:15,116 and `Starting up server gossip` at 09:46:16,202 (`captures/q42-6926/4-m4/06-node2-log.txt`), and the
  shadow round runs between the two, checking each second, so it ended with an answer within about a second, while
  every other node and seed ran HCD 2.0. Runbook §3b "Seeds" ("its shadow round got an answer from an upgraded seed")
  is right; dated note at row 4.2.
* A42 review, failure 1 (§2 table, the timeline, row 3.3, §3, the gate verdict, follow-up 1): explained by the host
  running out of memory at 16:11:08 UTC (§1 above); dated notes added there.
* `plan/stages.md` stage 12b, the Ec2 warning "when they are the legacy form": with DSE they always are (row
  Q43.06.2); stage 14's Ec2 bullet "if DSE uses the legacy names": it does (dated notes added in both).

### Follow-ups, by severity

1. **HIGH (code and runbook, one data center too)** — Q43.04.2: if DSE 6.9.7+ dials an upgraded peer's TLS on
   `ssl_storage_port` whatever its `enable_legacy_ssl_storage_port`, this software cannot serve both directions with
   one setting. Confirm from source (Q45) and in the lab before the two-DC round: one data center, 6.9.26,
   `internode_encryption: all`, DSE's default `enable_legacy_ssl_storage_port: false`, one node upgraded, with each
   setting of `legacy_ssl_storage_port_enabled`. Then: code in `DSE_6` (listen on `ssl_storage_port` when internode TLS
   is on, connect to the port DSE listens on), a stage 12b warning when `server_encryption_options` encrypts anything,
   and the runbook's TLS passage (header and §0: "internode TLS: not validated", with this reason, so no cluster with
   internode TLS follows the first version). Owners: the lab check to Q44 or the next lab round; the code change and
   the warning to stage 14 (code) and stage 12b, before any release that claims internode TLS; the runbook sentence to
   stage 12's next revision.
   *Update (2026-10-07, A45):* confirmed from source (A45 §1); the configuration that should serve both directions,
   the stage 12b rule and the code change are A45 follow-ups 1 and 7; the lab check becomes the three configurations
   of A45 §1.
2. **MEDIUM (runbook, first version)** — Q43.10: if the persistent hint window holds (Q45 resolves item 4 against
   items 1 and 5), runbook §3b "Expected load" says that about three hours after the oldest hint a DSE node holds
   for an upgraded node, it stops writing hints for that node, so writes that time out towards it wait for F3's
   repair; and that the held hints take at most about three hours of hints per upgraded node on each DSE node.
   Runbook §4's bound by `max_hint_window` (A42 follow-up 2) gets the same caveat: on a DSE node the window counts
   from the oldest hint it holds for the rolled-back node, which can date from that node's upgrade (hints held
   while it ran HCD 2.0), so the margin before DSE stops hinting it can be shorter than 3 h.
   *Update (2026-10-07, A45):* the window holds (A45 Q45.6); the two passages are worded in A45 §2 (A45 follow-up 2).
3. **MEDIUM (stage 12b, first version)** — Q43.06.2: the preflight's Ec2 warning (stage 12b pending item) becomes
   unconditional: when DSE runs `Ec2Snitch` or `Ec2MultiRegionSnitch` (directly or as `delegated_snitch`), tell to
   set `ec2_naming_scheme=legacy` in HCD 2.0's `cassandra-rackdc.properties` and to carry `dc_suffix`; DSE has no
   other naming. Runbook §1 item 0 says "if … shows data centers or racks in the legacy form": with these snitches
   the racks always have it, so the instruction applies always; reword in the next runbook revision.
   `plan/stages.md` stage 12b and stage 14 wording likewise.
   *Update (2026-10-07, A45):* the names confirmed (A45 Q45.11); the exact rule is A45 follow-up 3.
4. **LOW (runbook, first version)** — Q43.05.5: runbook §3b "Seeds" adds the symptom for a DSE node that is not a
   seed and gets no full answer: "Unable to gossip with any peers" after about 60 s (2 × `RING_DELAY`), startup
   aborted; a seed just goes on after 30 s without a message. Its sentence on node 2 stays (Errata). The lab test of a
   non-seed with only upgraded seeds stays open (A42 follow-up 8).
   *Update (2026-10-07, A45):* refined by A45 Q45.9: only seeds that do not answer at all stop a non-seed (A45
   follow-up 4).
5. **LOW (runbook header)** — Q43.03: "DSE's own rule for `internode_compression: dc` (Q43.03)" in the "Not validated"
   row: answered from source (no compression inside a data center), not observed; compression between data centers
   stays not validated.
6. **For stage 14 (code audit and in-JVM tests)** — an upgraded forwarder for a DSE-dialect coordinator (Q43.01);
   `PAXOS_COMMIT` from a DSE `LOCAL_SERIAL` LWT to upgraded replicas of remote data centers (Q43.07); view old-entry
   deletions to every data center (Q43.11); the verdict table above.
   *Update (2026-10-07, A45):* the commit confirmed (A45 Q45.7), plus read repair's additional writes (A45 follow-up
   8).
7. **For stage 14 (lab)** — pulls per hour in the two-DC lab with the counts per DSE node (Q43.08); the
   private-address dialling of `Ec2MultiRegionSnitch` if a cloud lab exists (Q43.06.5); the host: seven VMs (six
   nodes of 4 GB, the tools box of 2 GB, about 26 GB once busy) would need, with the margin of the `AGENTS.md`
   rule (18432 MB available before the VMs start, for 14 GB of VMs), about 30 GB available on a host of 31.4 GiB
   (GB figures approximate), so the two-DC lab needs another host or smaller VMs, decided before its questionnaire.
   *Update (2026-10-07, A45):* the pulls counted per reason (A45 follow-up 9, Q46.3).
8. **LOW (collector)** — rules: paste command output by copying it (never retype), no interpretation where the
   question says so, run the §6 final check, remove drafting, give the 6.8.65 commit or say the source is absent.
   Owner: the preamble of the next questionnaire (Q44), and Q45 item 0.
   *Update (2026-10-07, A45):* Q45.0 met; A45 broke the code rule again and our final check removed log texts (A45
   follow-up 10, Errata).
9. **LOW (runbook, first version, pending Q45)** — Q43.06.5: if DSE dials a peer's `internal_ip` whenever it is set
   (A14 Q14.07), it does so in one data center too with `GossipingPropertyFileSnitch` (which always publishes
   `INTERNAL_IP`) whenever an upgraded node's `listen_address` differs from its `broadcast_address` (it gossips its
   private address, `DseGossipStates.java:479-483`): the runbook would then require the private address to be
   reachable from every DSE node, or the two addresses equal, during the mixed phase.
   *Update (2026-10-07, A45):* closed with no requirement: A14 Q14.07 was wrong (A45 Q45.4, §3).

### Q45: proposed questions (simple form, for a later round)

*2026-10-07: asked as `round2/Q45-a43-follow-ups.md`, answered in A45 and A43-v2, reviewed in section A45 below.*

Source questions, DSE 6.9.26, file and line for each answer, no code; 6.8.65 only if you have its source.

0. **Edit A43** (no new facts): replace the Q43.00 lines by the nine lines the second `grep` prints, copied from the
   file, not retyped; remove the paragraph after them; remove the "Actually … Wait" paragraph of Q43.04.2; rewrite as
   plain sentences the code fragments in Q43.02.1, Q43.02.3, Q43.04.0, Q43.04.2, Q43.05.1, Q43.06.4, Q43.07.1,
   Q43.07.2, Q43.08.1, Q43.10 and Q43.12; run the final check of `collect/README.md` §6.
1. **6.8.65 source.** Do you have the DSE 6.8.65 source? Yes or no. If yes: its path and commit, and answer Q43.04.6
   and Q43.08.7. If no: say which "6.8.65: checked, no difference" lines of A43 you did not read.
2. **TLS port.** In `MessagingService.portFor`: for a peer whose stored messaging version is 11, which port does DSE
   use for TLS? Where is the stored version set: at the handshake, from gossip `NET_VERSION`, or both (file and line of
   each place)? A02 said gossip. If the connection to `ssl_storage_port` is refused, does DSE try `storage_port`?
3. **TLS inbound.** Which address does the inbound encryption check use (DSE's own or the peer's)? File and line.
4. **Private address.** Does DSE connect to a peer's `internal_ip` whenever it is set, even with `prefer_local`
   false (A14 cited `OutboundConnectionIdentifier` line 90)? File and line.
5. **`preferred_ip`.** Does DSE 6.9's `system.peers` have a `preferred_ip` column, an `internal_ip` column, or both?
   A04 says `preferred_ip`, A43 says `internal_ip` (and also that neither is stored there). Is `internal_ip` only the
   Java name (`NodeInfo::setInternalIP`) of what is stored as `preferred_ip`? Give the file and line of the column
   list.
6. **Hints for a live node.** In `shouldHint`, with `hint_window_persistent_enabled` true and the peer alive: is the
   oldest-stored-hint check made? List the checks in order, with lines. Is there a size limit per host?
7. **Paxos commit.** In `commitPaxos`: which replicas get the commit for `LOCAL_SERIAL`: those of every data center or
   only the local ones? Which consistency level does it wait for, and where does that level come from?
8. **Schema pulls.** List every caller of `scheduleSchemaPull` (file and line). The labs saw thousands of pulls per
   hour while no `SCHEMA` value changed: which caller makes them? What does DSE do with an answer that has no schema
   in it (not an incompatible one)?
9. **Shadow round.** What does `sufficientForStartupSafetyCheck` check? File and line. Is there a WARN when the answer
   comes from a node that is not a seed?
10. **Counter verb.** `OSSVerb.COUNTER_MUTATION`: A43 says 18, A03 says 24. Which number is written on the wire?
11. **Ec2 names.** For the zones `us-east-1a`, `us-east-2b`, `eu-west-1c` and `ap-southeast-2a`, the data center and
    rack DSE's `Ec2Snitch` gives (a table).
12. **Read repair.** Does DSE send a repair mutation to a replica it did not read from, when a contacted replica is
    slow? File and line.

To Q44 or a later lab round: follow-up 1's TLS check in one data center (it affects the first version). To the
first-version runbook (stage 12): follow-ups 1 (the TLS sentence), 2 to 5 and 9. To stage 12b: 1 (warning) and 3. To
stage 14: 1 (code), 6 and 7. To the collector's instructions: 8.

## A45 (and A43-v2) — A43 follow-ups and the DSE 6.8.65 source (received 2026-10-06, reviewed 2026-10-07)

**Verdict: Q45.0 repairs A43 as asked; the twelve source questions are answered and settle the A43 follow-ups that
affect the first version.** The collector found the 6.8.65 source (tag `6.8.65`, commit `4a7b9ebba4`) and admits that
A43's 6.8.65 statements were not read (Q45.1 item 0). Of the claims we can check, the lineage agrees with all but one:
Apache Cassandra 3.11 (`apache/cassandra-3.11`), the Apache 4.0 development code DSE's messaging comes from (trunk
before the 2019 rewrite of the messaging subsystem, `f7431b4328` of 2018-08) and `apache/cassandra-4.0`, and this
software (`dse-to-cc5-integration` at `c0a51a67db`, unchanged since the A43 review). The exception, Q45.8 item 3,
rests on a claim about this software, which is wrong (row Q45.8). Three facts change the first version: **DSE 6.9.7+
dials an upgraded node's TLS on `ssl_storage_port` whatever its own setting** (§1: a real mismatch for every cluster
with internode TLS, one data center too; a configuration exists that should serve both directions, and a code change
would remove its DSE-side step); **the persistent hint window holds for a live upgraded node** (§2: DSE stops hinting
it about three hours after its oldest held hint); **DSE never uses the standard EC2 names** (§3, the preflight rule).
The others close contradictions (A14 Q14.07 on the private address, `preferred_ip`, the counter verb's id, the stored
version's writers, A43's own hint items) with no change to the first version, and confirm the stage 14 audit items
(the `LOCAL_SERIAL` commit to every data center, read repair's additional writes). The schema-pull rate stays
unexplained. Answer commits: `791688716f` (A43-v2, 19:40 CEST) and `8eaea5ee24` to `7749cc452c` (19:43–19:54 CEST, one
per question, in the order asked), then `bebe35b04d` ("A45: final", the Completeness row and three log texts removed,
see below). Twelve source questions and a twelve-row 6.8.65 table in fifteen minutes: the commits do not show how long
the reading took; the 6.8.65 rows cannot be checked here. Rules: **met for Q45.0, not met in four respects in A45.**
(1) DSE code: expressions and calls with their arguments in Q45.2 (comparisons with `DSE_697`), Q45.3 items 1–2 (the
call of the inbound check with its argument, an assignment), Q45.4 row (c) (an equality test), Q45.6 items 1–2 (the
downtime comparison, the persistent-window formula, three assignments: the expression A43 was told to remove), Q45.7
item 1 (a call chain), Q45.9 item 2 (a call and an assignment), Q45.10 item 2 (the call that writes the id), Q45.12
item 2 (an array access); and Q45.8 item 1's paste, which is DSE code (signatures and call lines) **because our
question asked for it**. The final check of `collect/README.md` §6 catches none of these (no brace, no semicolon).
(2) Output not pasted as printed: Q45.1 item 2's branch list is summarised ("remote branches listed; includes …"), and
Q45.8 item 1's paste leaves out the test files' lines. (3) Asked-for text removed: the three log texts of Q45.3 item
3, Q45.8 item 4 and Q45.9 item 3 were in the answer and were taken out by "A45: final", because our final check flags
`{`, which every log template contains; log messages are allowed (`collect/README.md` §1), so this is our rule's fault
(Errata). They stay in the history (`7749cc452c`) and are recorded here, with `<x>` for each placeholder: WARN "peer
<x> attempted to establish an unencrypted connection (broadcast address <x>)" (`InboundHandshakeHandler.java:86-92`);
DEBUG "Got schema migration response from <x>" and "Merged schema migration response from <x>"; WARN "Received an ack
from <x>, who isn't a seed. Ensure your seed list includes a live node. Exiting shadow round"
(`Gossiper.java:2076-2078`, Apache 3.11's text, `Gossiper.java:1766`). (4) Answer form: Q45.5 item 2 replaces the two
rows asked (`NodeInfo.setInternalIP`, `getPreferredIP`) by two methods of `PeerInfo`, saying the first does not exist;
Q45.3 item 3 and Q45.8 item 4 give no message text in the final file (point 3); Q45.12 item 1 names a field, not the
setting asked. No drafting text, no `TODO`, file and line throughout.

### §1. Internode TLS: the port, in one data center too (A43 follow-up 1)

**What DSE does (A45 Q45.2, Q45.3; consistent with the lineage).** For a peer it encrypts towards, DSE 6.9.26 picks the
port from the messaging version it has stored for the peer: none stored or a version of DSE 6.9.7 or later,
`storage_port`; any lower version, 11 included, `ssl_storage_port`. Its own `enable_legacy_ssl_storage_port` is not
read there; it only opens a second, TLS-only socket on `ssl_storage_port` (Q45.2 item 2). Three places store the
version: the inbound handshake, the outbound handshake and the gossiped `NET_VERSION` (item 3). Nothing falls back to
`storage_port` when `ssl_storage_port` refuses (item 4). This is the Apache 4.0 development code of CASSANDRA-10404
with `DSE_697` in place of `VERSION_40`: `portFor` (trunk `f7431b4328`, `MessagingService.java:1656-1678`) assumes the
current version for an unknown peer, sends a peer below 4.0 to `ssl_storage_port` and never reads the legacy flag,
which only adds the TLS-only socket (`:785-797`). A12 (`A12-handshake-exact-bytes.md:168`) and A12-v2
(`A12-v2-rewrite-unreviewed.md:191-197`) said the same. An upgraded node is below `DSE_697` whatever DSE stores for
it: 11 from either handshake (this software speaks the dialect at 11 to DSE, `DseCompat.java:41`), or the value it
gossips as `NET_VERSION` (12 or more, below 256; `toDse` passes the state unchanged, `DseGossipStates.java:495-498`).
So after the first connection (to `storage_port`), **DSE 6.9.7+ connects to every upgraded node on `ssl_storage_port`,
with any `internode_encryption` that encrypts the pair.** Inbound, DSE accepts a TLS first message at 11 on
`storage_port` with `all` and `optional: false` (required TLS handler, Q45.3 item 2; the same pipeline as trunk
`NettyFactory.java:284-294`), refuses plain connections there (item 3), and evaluates the `dc`/`rack` requirement on
its own address (item 1, as A43 Q43.04.4; harmless). DSE 6.8.65 (Q45.1 item 5, UNVERIFIED here) has no
`enable_legacy_ssl_storage_port`: it listens with TLS on `ssl_storage_port` whenever `internode_encryption` is not
`none` and in plain on `storage_port` unless it is `all`, and connects with TLS to `ssl_storage_port` only: the same
port rule as Apache 3.11 (`MessagingService.java:693`, `:707`; `OutboundTcpConnectionPool.java:138-146`). *2026-10-07:
checked on the 6.8.65 jar (A46 review, §1).*

**What this software does in `DSE_6` mode (branch `dse-to-cc5-integration`).**
* Listens: always on `storage_port`, TLS per `server_encryption_options` (required with `all` and `optional: false`);
  on `ssl_storage_port` too, TLS required, **only when `legacy_ssl_storage_port_enabled` is true**
  (`InboundSockets.java:218-246`, condition at `:223`; the TLS-only settings at
  `InboundConnectionSettings.java:144-154`; only the legacy socket when both bind addresses and ports are equal,
  `InboundSockets.java:240-241`). The mode changes nothing here.
* Dials a DSE node: at the dialect, version 11, once the node knows the peer is DSE
  (`OutboundConnection.java:1257-1271`, `DseDialectVersions.connectionVersion`); then `withLegacyPortIfNecessary`
  (`OutboundConnection.java:1274`; `OutboundConnectionSettings.java:452-459`) moves an encrypted connection below 4.0
  to `ssl_storage_port` **when `legacy_ssl_storage_port_enabled` is true**, and leaves it on `storage_port` otherwise.
  Between upgraded nodes (12 or more) the port is always `storage_port`.

So the same setting decides both directions on our side, and DSE 6.9.7+ needs the opposite pair of ports:

| DSE | DSE's `enable_legacy_ssl_storage_port` | our `legacy_ssl_storage_port_enabled` | DSE → upgraded | upgraded → DSE |
|---|---|---|---|---|
| 6.9.7+ | `false` (default) | `false` (default) | **refused** (`ssl_storage_port` not open) | works (`storage_port`, TLS) |
| 6.9.7+ | `false` (default) | `true` | works | **refused** (DSE's `ssl_storage_port` not open) |
| 6.9.7+ | `true` | `true` | works | works (TLS-only socket of DSE) |
| 6.9.7+ | `true` | `false` | **refused** | works |
| 6.8 | (no such setting) | `false` | **refused** | **fails** (`all`: nothing on `storage_port`; `dc`/`rack`: plain there) |
| 6.8 | (no such setting) | `true` | works | works |

One refused direction breaks the pair, since each request and its response travel on the sender's own outbound
connection: a DSE coordinator's writes to an upgraded replica fail, and an upgraded coordinator's requests to DSE
replicas time out waiting for responses. It applies to every pair that `shouldEncrypt` encrypts: every pair with
`all`; every pair across racks with `rack`, which is every pair in the first version's layout (three racks of one
node); none in one data center with `dc`. The labs run `internode_encryption: none`, so no lab has seen it. DSE
6.9.0–6.9.6: unknown whether they have the single-port model (Q46.2); until then they count as 6.8 for this table.
*2026-10-07: settled by A46 Q46.2: 6.9.0–6.9.6 are 6.8 for TLS; the rule by version, with and without follow-up 7, is
in the A46 review's §1.*

**Conclusion and fix.** The mismatch is real for DSE 6.9.7+ with its default `enable_legacy_ssl_storage_port: false`,
whatever we set, and for DSE 6.8 unless `legacy_ssl_storage_port_enabled: true`. Three steps, by owner:
1. **Configuration (first version, to validate in the lab; no code):** with internode TLS on (any
   `internode_encryption` but `none`), on DSE 6.8 set, in HCD 2.0's `cassandra.yaml` on every upgraded node,
   `legacy_ssl_storage_port_enabled: true` (under `server_encryption_options`) and DSE's `ssl_storage_port`; on DSE
   6.9.7+ first set `enable_legacy_ssl_storage_port: true` on every DSE node (a rolling restart, before the first
   upgrade), then the same on the upgraded nodes. After the last node the HCD 2.0 setting can go back to `false` in a
   rolling restart (upgraded nodes connect to each other on `storage_port`), not before: a rollback brings back a DSE
   node. *2026-10-07: superseded by stage 12b (decision 3u): with that build no legacy port setting changes on either
   side; the configuration is in the dated note of the A46 review's §1.*
2. **Preflight warning (stage 12b):** rule below (follow-up 1).
3. **Code (before any release that claims internode TLS; stage 14 unless the owner moves it earlier):** in `DSE_6`
   mode with internode encryption on, also bind the TLS-only socket on `ssl_storage_port` when
   `legacy_ssl_storage_port_enabled` is false (`InboundSockets.addBindings`, `InboundSockets.java:218-246`, with the
   settings of `InboundConnectionSettings.java:144-154`), keeping the outbound choice as it is
   (`OutboundConnectionSettings.java:452-459`). Then DSE 6.9.7+ needs no DSE-side change (`false` on both sides: DSE
   reaches us on `ssl_storage_port`, we reach DSE on `storage_port`) and DSE 6.8 keeps `true`. No extra bind when
   `ssl_storage_port` equals `storage_port`. The javadoc of `withLegacyPortIfNecessary`
   (`OutboundConnectionSettings.java:446-451`) assumes our setting mirrors DSE's ("mirroring the DSE setting",
   `:447-448`), which is row 1 of the table; design WP2 §6 (`plan/wp2-handshake-design.md:118-120`) assumes DSE
   dials our `storage_port` ("accept TLS per `server_encryption_options` as today") and that the legacy port is
   needed only if DSE enables `enable_legacy_ssl_storage_port`: fix both with the code.
   Tests: unit tests of the bindings per mode and setting; the lab (HCD 1.2 does not stand in for DSE's `portFor`).

**Lab check (Q44, replaces the A43 one).** One data center, 6.9.26, `internode_encryption: all`, one node upgraded, in
three configurations: (a) both settings `false`, (b) DSE's `false` and ours `true`, (c) both `true` after a rolling
restart of the DSE nodes. Between configurations, roll the upgraded node back to DSE (runbook §4) or stop it, change
the settings, restart the DSE nodes when (c) needs it, and start it again. Expected: (a) and (b) fail in one direction
each (DSE's log shows connection errors towards the upgraded node's `ssl_storage_port` in (a); the upgraded node's
towards DSE's `ssl_storage_port` in (b)). With one direction refused no gossip exchange completes: if the upgraded
node is a seed (the labs list every node), it starts after its shadow round with no message and each side then shows
the other `DN`; if it is not a seed, its startup aborts with "Unable to gossip with any peers" after about 60 s. (c)
works (M1 and the canary green). Capture `ss -tn` on both sides (which ports are connected), `nodetool status` from a
DSE node and from the upgraded node, and both logs. On the 6.8.65 lab, a development run: `all` with ours `true`
should work, with `false` fail. *2026-10-07: superseded by stage 12b (decision 3u): with that build all three
configurations, and both 6.8.65 runs, are expected to work, plus a run with `rack` (stages.md, stage 11 update of
2026-10-07; the dated note of the A46 review's §1).*

### §2. The persistent hint window (A43 follow-up 2)

**Confirmed (A45 Q45.6; lineage).** DSE's `shouldHint` makes, in order: hinted handoff enabled; the data center not
disabled; downtime beyond `max_hint_window_in_ms`; then, with `hint_window_persistent_enabled` (default true, DSE's
`Config.java:89`; in 6.8.65 too, Q45.1 row 10) and the window not already expired, the age of the oldest hint stored
for the host, **also for a live peer**; past the window, no hint and the past-window metric. This software's lineage
does the same (Apache 4.1's CASSANDRA-14309, `StorageProxy.java:2934-2960`). DSE has no limit on the hints stored per
host (Q45.6 item 4; this software's `max_hints_size_per_host`, `Config.java:463`, came with Apache 4.1 and is off by
default). A43 Q43.10.4 was wrong. Since DSE never delivers its hints to an upgraded node while the schema versions
differ (A39 §2a), its oldest hint for the node usually dates from the node's own upgrade (the writes it missed while
down), so the three hours usually start then.

**What runbook §3b and §4 must say (next revision).**
* §3b "Expected load", after the sentence on held hints: "A DSE node stops writing hints for an upgraded node about
  three hours after the oldest hint it holds for it (`max_hint_window_in_ms`, 10800000 by default, counted from the
  oldest stored hint because `hint_window_persistent_enabled` is true by default in DSE 6.9.26), even while the node
  is up. It holds those hints, never delivers them while the node runs HCD 2.0, and usually wrote the first while the
  node was down for its upgrade, so count about three hours from that node's stop. After that, a write through a DSE
  coordinator that times out on that node reaches it only through read repair or the repair after the flag drop (F3);
  reads at `QUORUM` are not affected; reads at `ONE` or `LOCAL_ONE` served by that node can miss it. DSE has no limit
  on the hints it stores per node, so what it holds for an upgraded node is about three hours of the hints it writes
  for it." Once Q46.1 confirms 6.8.65, write "in DSE 6.8 and 6.9" in place of "in DSE 6.9.26". Do not advise changing
  the window on DSE (a DSE rolling restart; not validated). *2026-10-07: 6.8.65 confirmed (A46 Q46.1, A46 review §2):
  "in DSE 6.8 and 6.9".*
* §4 "Time limit", after the hint-window sentence: "On a DSE node the window counts from the oldest hint it holds for
  the node rolled back, and for a node that ran HCD 2.0 that hint usually dates from its upgrade: if the node ran HCD
  2.0 for more than about three hours, the DSE nodes stopped hinting it long before this rollback, and the writes they
  coordinate during its downtime wait for a repair as well. The 3 h margin holds for the upgraded nodes' hints only."
  The bound of A42 follow-up 2 keeps its wording otherwise.
*Note (2026-10-07, A47): both passages hold only for DSE 6.8.65+ and 6.9.23+; the runbook now gives the earlier
releases their own text (A47 review §1, follow-up 1).*

### §3. The other first-version items

* **EC2 names (A43 follow-up 3; Q45.11 confirmed).** `us-east-1a` → `us-east`/`1a`, `us-east-2b` → `us-east-2`/`2b`,
  `eu-west-1c` → `eu-west`/`1c`, `ap-southeast-2a` → `ap-southeast-2`/`2a`: Apache 3.11's rule, and this software's
  legacy branch gives the same four (`Ec2Snitch.java:85-95`); its default `standard` gives `us-east-1`/`us-east-1a`,
  and `Ec2Snitch.validate` (`:121-169`) fails on any rack of the form digit-letter unless the naming is legacy.
  **Preflight rule (stage 12b), exact:** in `checkSnitch` (`NodeInspector.java:639`), when the snitch DSE runs with
  (`dseSnitch()`, `:618-624`: `endpoint_snitch`, or `delegated_snitch` of `dse.yaml` behind `DseDelegateSnitch`) has
  the simple class name `Ec2Snitch` or `Ec2MultiRegionSnitch` (package prefix ignored), add a WARNING (code
  `EC2_NAMING`) **whatever the names look like**: "DSE derives the data center and rack of `<snitch>` with the legacy
  EC2 names only (here `dc=<dc>`, `rack=<rack>` from `nodes/local`); HCD 2.0 defaults to `ec2_naming_scheme=standard`
  and refuses to start on a ring with legacy names", with the fix "set `ec2_naming_scheme=legacy` in the
  `cassandra-rackdc.properties` of HCD 2.0 on every node, and carry `dc_suffix`" plus its value when DSE's
  `cassandra-rackdc.properties` sets one; listed in "Settings to carry"; `runbook_steps` naming §1 item 0. The
  aggregate repeats it once per cluster. Unit test: both snitches, directly and delegated, with and without
  `dc_suffix`. Runbook §1 item 0: the instruction applies to every `Ec2Snitch`/`Ec2MultiRegionSnitch` cluster.
* **Seeds (A43 follow-up 4; Q45.9 confirmed).** `sufficientForStartupSafetyCheck` passes when the answer holds no
  state for the starting node, a dead one, or one with its `HOST_ID`, exactly Apache 3.11 (`Gossiper.java:1744-1750`);
  the round also ends, with no state, once every seed answered with an empty ack (`:1776-1787`), and an answer from a
  non-seed logs the WARN quoted above. This software answers a shadow-round SYN (no digests) with no digests and every
  state it holds, none left out (`GossipDigestSynVerbHandler.java:104-106`, `:125-130`;
  `GossipDigestAck.shadowRoundAnswer`, `GossipDigestAck.java:66-70`), so the DSE node's own state comes with its
  `HOST_ID` (condition 3), or no state for it at all (condition 1): a DSE node restarted while all its seeds run HCD
  2.0 leaves its shadow round on the first answer of any upgraded seed that is not itself in a shadow round, which
  fits A42's node 2. Only seeds that do not answer at all (down, unreachable) stop a non-seed DSE node, with "Unable
  to gossip with any peers" after about 60 s. Runbook §3b "Seeds": follow-up 4 stands with that precision; the lab
  test of a non-seed stays open (A42 follow-up 8); no code.
* **Private address (A43 follow-up 9; Q45.4, Q45.5).** DSE dials the address `Nodes.Peers.getPreferredIP` gives
  (`MessagingService.java:1153`), the stored `preferred_ip`, which only the reconnection helper writes: with
  `prefer_local=true` (`GossipingPropertyFileSnitch`) or `Ec2MultiRegionSnitch`, for a peer of its own data center.
  Apache 3.11 alike: the pool takes `SystemKeyspace.getPreferredIP` (`OutboundTcpConnectionPool.java:58`), written only
  by `reset` (`:108`), called only by `ReconnectableSnitchHelper.reconnect` (`ReconnectableSnitchHelper.java:60-68`,
  same data center); `StorageService` does not handle `INTERNAL_IP`. A14 Q14.07 was wrong. So DSE reaches an upgraded
  node's private address only where it reached the DSE node's before (same setting, same addresses, carried from DSE):
  **follow-up 9 closes with no runbook requirement.** `preferred_ip` is a column of `system.peers` and a field of
  DSE's `nodes/peers` (A04, A17, A23, A28 right; A43 Q43.06.5.4 wrong; Apache 3.11 `SystemKeyspace.java:224`).
* **`LOCAL_SERIAL` commit (Q45.7 confirmed).** The commit goes to every natural and pending replica of every data
  center, waits for the statement's commit level, and hints dead replicas: Apache 3.11's `commitPaxos`. In one data
  center nothing changes (all replicas are local; a hint for a dead upgraded replica is held like any other, §2).
  Stage 14: in-JVM test of a DSE-dialect `LOCAL_SERIAL` LWT committing to upgraded replicas of a remote data center.
* **Schema pulls (Q45.8).** The three callers of A43 are confirmed and DSE notifies a state only when its gossip
  version rises (Apache 3.11 `Gossiper.applyNewStates`, `Gossiper.java:1356-1384`, compares versions, not values). But
  item 3's explanation, that an upgraded node's `SCHEMA` version rises every gossip round, is about this software and
  is wrong: an upgraded node announces its schema at start and after a schema change only
  (`MigrationCoordinator.java:263`, `:581-586`; `DefaultSchemaUpdateHandler.java:279`), it freezes its schema in the
  mixed phase, and `toDse` keeps each state's version. The rate (A34, A35, runbook §3b) stays unexplained, and so does
  the difference between 6.9 and 6.8, whose scheduler is the same (Q45.1 item 6). New fact (item 4): DSE re-announces
  its own schema with a new gossip version after each answer with no schema; harmless to upgraded nodes, which do not
  exchange schemas with DSE. Runbook §3b's cause ("schedules a new pull at every gossip event") is ours and
  unsupported: keep the counts, drop the cause (follow-up 6). Next: the reason each pull is logged with (Q46.3), then
  counted in a lab log (Q44). *2026-10-07: the line found (A46 Q46.3); item 2 is wrong for DSE (A38 Q38.03), and the
  rate is probably our own full-state gossip answers, fixed in stage 8 `8b35773dbc` (A46 review §3, contradiction
  19).*
* **Counter verb (Q45.10 confirmed).** `COUNTER_MUTATION` is 24 on the wire (the enum position, written as the id):
  A03, A13, Apache 3.11 and this software (`Verb.java:154`) right; A43 Q43.02.3 wrong. No change.
* **Read repair (Q45.12).** DSE sends a repair only to the contacted replicas whose answers differ, and, when those
  repairs are not acknowledged in time, the merged unacknowledged updates to the natural replicas it did not contact:
  the Apache 4.0 development code (trunk `f7431b4328`, `BlockingPartitionRepair.java:146-238`,
  `maybeSendAdditionalWrites`). The delay is a sampled latency of the table; in the lineage it comes from the table
  option `speculative_write_threshold` (trunk `f7431b4328`, `BlockingReadRepair.java:76`, `TableParams.java:54`;
  `additional_write_policy` in Apache 4.0); DSE's option: UNVERIFIED. *2026-10-07: `additional_write_policy`, A45-v2;
  checked on the 6.8.65 jar, A46 review §4.* Towards an upgraded replica it is the same `READ_REPAIR` verb (id 2) M2/M3
  exercised. Stage 14: an in-JVM case with a slow replica; nothing for the first version.

### Verdicts

| Item | Verdict | Notes |
|---|---|---|
| Q45.0 A43-v2 | **CONFIRMED; TWO ROWS INEXACT** | The count `9` and the nine lines are byte for byte what the two commands print on the committed capture (`captures/q43/host-kernel-20261005-1605.txt`, both `grep` lines re-run here and the output diffed against the file); A43 line 33 withdrawn; 33 rows rewritten in words (row 3 as dictated), row 10 withdrawn; final check clean (two hits are the English "new"). Row 22 (A43 line 198) leaves out that a peer whose data center is not known yet counts as local; row 32 (A43 line 644, the window without the persistent option) describes line 642's call to the earliest hint instead. No new fact. *2026-10-07: rows 22 and 32 completed by A45-v2 rows 19 and 20.* |
| Q45.1 items 0–3 | **SOURCE FOUND; ITEM 2 NOT PASTED** | Tag `6.8.65`, commit `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5` (2026-07-17), `VERSION.txt` `6.8.65`, separate worktree as asked. Item 0: A43's 6.8.65 statements were inferred, not read. The branch list is summarised. Item 0 attributes "not present" to A43's header; it is in Q43.04.6 and Q43.08.7. *2026-10-07: list pasted and item 0 corrected (A45-v2).* |
| Q45.1 item 4 | **PLAUSIBLE, UNVERIFIED** | Twelve rows `same`. No 6.8.65 source here. Seven rows cite the very lines A43 cites for 6.9.26 (rows 4, 9, 10: `Config.java:87`, `:89`, `:274`, `:281`; row 5: `MessageTargets.java:87`; row 6: `BatchlogManager.java:85`, `StorageProxy.java:1054`; row 7: `StorageProxy.java:400-421`; row 11: `ViewUtils.java:62`), and so does item 6 (`PullRequestScheduler.java:43`); the others differ (`Ec2Snitch.java:80-96` against `84-96`, `cassandra.yaml:1073` against `1093`): identical line numbers are possible only if the files are identical above those lines, not checkable. The rows that matter (10: the persistent window in 6.8.65) get a pasted check in Q46.1. *2026-10-07: row 10 pasted (A46 Q46.1) and checked on the 6.8.65 jar.* |
| Q45.1 item 5 | **CONSISTENT WITH APACHE 3.11, UNVERIFIED** | No `enable_legacy_ssl_storage_port`; TLS on `ssl_storage_port` unless `none`, plain on `storage_port` unless `all`; TLS always to `ssl_storage_port`: the same port rule as Apache 3.11's `MessagingService.java:693`, `:707` and `OutboundTcpConnectionPool.java:138-146` (DSE 6.8's messaging is Netty code of the 4.0 development line, so this is a rule match, not the same code). Closes Q43.04.6. §1. *2026-10-07: checked on the 6.8.65 jar (A46 review §1).* |
| Q45.1 item 6 | PLAUSIBLE | `PullRequestScheduler`, limit 3, the same three events with the 60 s delay; line numbers 8 below 6.9.26's (`StorageService.java:2882,3804,3809`). Closes Q43.08.7. |
| Q45.2 port towards an upgraded node | **CONFIRMED (lineage and A12/A12-v2), HIGH IMPACT** | Rows (a)–(e), item 2 "no", item 4 "no fallback": CASSANDRA-10404's `portFor` with `DSE_697` for `VERSION_40` (trunk `f7431b4328`, `MessagingService.java:1656-1678`). Item 3: inbound handshake, outbound handshake, gossiped `NET_VERSION` (Apache 3.11 alike, `StorageService.java:2259-2260`): A02 Q02.08 and A43 Q43.04.0 (d) both right. Expressions with `DSE_697` (rule 2). §1. |
| Q45.3 inbound | **CONSISTENT (lineage); A43 Q43.04.4 CONFIRMED** | Own address (DSE-specific, harmless); TLS at 11 accepted on `storage_port` with `all`; plain refused. Item 3's log text removed by the final commit (point 3 of the verdict). Two code fragments in items 1–2. *2026-10-07: code rewritten and log text restored (A45-v2).* |
| Q45.4 private address | **CONSISTENT WITH APACHE 3.11; A14 Q14.07 WRONG** | `getPreferredIP` returns the stored `preferred_ip` or the broadcast address; only the reconnect helper stores it (same data center, `prefer_local` or `Ec2MultiRegionSnitch`). Rows (a)–(e) follow. Item 3 answers "A14 Q14.07 was wrong", then "neither was complete": A43 was right on the mechanism. An equality test in row (c). §3. |
| Q45.5 `preferred_ip` | **CONFIRMED; ITEM 3 MUDDLED** | `preferred_ip` yes in both, `internal_ip` in neither: A04 Q04.11 right, A43 Q43.06.5.4 wrong (closes contradiction 4). Item 3 says `system.peers` comes "via `LegacySystemKeyspaceToNodes`" and `nodes/peers` "via `PeersSystemView`": per A25 (`A25-system-local-real-or-virtual.md:26`, `:59`) `PeersSystemView` is the virtual table `peer_nodes` and `LegacySystemKeyspaceToNodes` the migration from the legacy tables; the fact stands. Item 2: `PeerInfo` rows instead of the two asked (verdict point 4). *2026-10-07: item 3 withdrawn, item 2 answered as asked (A45-v2).* |
| Q45.6 hints for a live node | **CONFIRMED (lineage), HIGH IMPACT; A43 Q43.10.4 WRONG** | Checks in order, the persistent check made for a live peer, default true, no per-host limit (`max_hints_file_size_in_mb` is per file). This software's `StorageProxy.java:2934-2960`. The formula and the assignments of items 1–2 are code (rule 2). §2. |
| Q45.7 Paxos commit | **CONFIRMED (lineage, Apache 3.11)** | Every data center, the statement's commit level, hints for the dead. A43 lines 399 and 413 wrong. A call chain in item 1. §3. |
| Q45.8.1 callers | **PLAUSIBLE; PASTE EDITED; CODE BY OUR QUESTION** | Three gossip callers plus the scheduler's retry with backoff (3 retries). The paste leaves out test files' lines while its own caption says it leaves out declarations, which it keeps. *2026-10-07: paste replaced by file, line and name, test files included (A45-v2).* |
| Q45.8.2 same value | **CONSISTENT (lineage)** | Notified when the version rises, whatever the value (Apache 3.11 `Gossiper.java:1368-1384`). *2026-10-07: wrong for DSE, which notifies every state a message carries (A38 Q38.03, the stage 8 lab; A46 review §3, contradiction 19).* |
| Q45.8.3 the frequent caller | **UNSUPPORTED (wrong about this software)** | Row 1, because "the gossip version counter of an upgraded node's `SCHEMA` state increments in each gossip round": this software announces `SCHEMA` at start and after a schema change only (`MigrationCoordinator.java:263`, `:584`; `DefaultSchemaUpdateHandler.java:279`); a statement about our code is not DSE evidence (Q45's rule 6). The rate stays unexplained. §3. *2026-10-07: withdrawn (A45-v2).* |
| Q45.8.4 answer with no schema | PLAUSIBLE | Merge (nothing), re-announce of DSE's own schema version, no new pull, two DEBUG lines (texts in the verdict). |
| Q45.9 shadow round | **CONFIRMED (Apache 3.11)** | Three conditions, the all-seeds-in-shadow-round exit, the WARN (text removed by the final commit). Consequence: §3. Two code fragments in item 2. *2026-10-07: code rewritten and WARN text restored (A45-v2).* |
| Q45.10 counter verb | **CONFIRMED; A43 Q43.02.3 WRONG** | 24, position and wire id. Item 2 quotes the call that writes it (rule 2). 18 is `DEFINITIONS_UPDATE`'s position, per the answer. |
| Q45.11 EC2 names | **CONFIRMED (lineage and this software's legacy branch)** | The four zones as Apache 3.11; A43's wording wrong. §3. |
| Q45.12 read repair | **CONSISTENT (Apache 4.0 development code); SETTING UNVERIFIED** | Additional writes to uncontacted replicas when repairs are not acknowledged in time; repairs only to replicas that differ (as the A43 review said). An array access in item 2. §3. *2026-10-07: `additional_write_policy` (A45-v2; A46 review §4).* |

### Contradictions resolved and new

| # | Statements | Resolution |
|---|---|---|
| A43-3 | A14 Q14.07 against A43 Q43.06.5.2 (private address) | closed: A14 wrong (A45 Q45.4, Apache 3.11) |
| A43-4 | A04, A17, A23, A28 against A43 Q43.06.5.4 (`preferred_ip`) | closed: A43 wrong (A45 Q45.5) |
| A43-7 | A35 and the labs (a pull every 1–2 s per peer) against A43 (three events) | open: the events confirmed, A45's cause wrong (row Q45.8.3); Q46.3, then Q44 *2026-10-07: probably explained by stage 8's fix; Q44 confirms (A46 review §3).* |
| A43-8 | A03, A13 (24) against A43 (18) | closed: 24 (A45 Q45.10) |
| A43-10 | A02 (gossip) against A43 (handshake) for the stored version | closed: both, three writers (A45 Q45.2 item 3) |
| A43-12 | A43 Q43.10.1/5 against Q43.10.4 | closed: Q43.10.4 wrong (A45 Q45.6) |
| A43-13 | A43's 6.8.65 "checked" against "source absent" | closed: not read in A43 (A45 Q45.1 item 0); read in Q45.1, UNVERIFIED here |
| A43-14 | A43 Q43.00 paste against the capture | closed: A43-v2 matches the capture |
| 15 (new) | A45 Q45.8.3 (an upgraded node's `SCHEMA` version rises every round) against this software | A45 wrong; not DSE evidence |
| 16 (new) | A45 Q45.5.3 (which class serves `system.peers` and `nodes/peers`) against A25 | muddled in A45; the column fact stands *2026-10-07: closed, withdrawn (A45-v2).* |
| 17 (new) | A43-v2 rows 22 and 32 against A43 lines 198 and 644 | inexact rewrite (row Q45.0); A43 itself stands *2026-10-07: closed (A45-v2 rows 19 and 20).* |
| 18 (new) | Runbook §3b ("a new pull at every gossip event"; 6.9 far more than 6.8) against A43/A45 (three events; 6.8.65's scheduler the same) | our sentence unsupported (follow-up 6) *2026-10-07: the cause was our gossip answers, fixed in stage 8; the counts predate the fix (A46 review, follow-up 3).* |

### Errata

The answers:
* A43-v2 rows 22 and 32 (row Q45.0).
* Q45.1 item 0: the "not present" sentence is in Q43.04.6 and Q43.08.7, not in A43's header; item 2: paste the
  branch list.
* Q45.4 item 3: "A14 Q14.07 was wrong" is the answer; the next sentence's "neither was complete" contradicts it.
* Q45.5 item 3: the attribution of the two classes (row Q45.5).
* Q45.8 item 1: the caption (test files left out, declarations kept); item 3: the claim about this software.
* The code fragments of the verdict's point 1, and Q45.8 item 1's paste (Q46.0).

*2026-10-07: every item above fixed by A45-v2, row 19's citation aside (A46 review, §4).*

Our documents (2026-10-07):
* Q45's final check (from `collect/README.md` §6) flags `{`, so it made the collector delete three log texts the
  questions asked for and `collect/README.md` §1 allows. The next questionnaire tells to write each placeholder of a
  log text as `<x>` (as the runbook quotes logs) and keeps the check; `collect/README.md` §6 gets the same sentence at
  its next revision. Q45.8 item 1 asked for a paste whose lines are DSE code: no questionnaire asks for raw `grep`
  lines of DSE sources again; `grep -c`, `grep -l` or `grep -n -o` with a name only (Q46.0 replaces that paste).
* Runbook §3b "Expected load", the cause of the pull rate (contradiction 18; follow-up 6). *Done 2026-10-07 (runbook
  revision; A46 follow-up 3's interim wording).*
* `plan/wp2-handshake-design.md` §6 and the javadoc of `withLegacyPortIfNecessary`: the inbound direction (§1).
  *Done 2026-10-07 (stage 12b `cbca6167c7`).*
* A43 review: dated notes added to the rows and follow-ups this section closes or changes (2026-10-07).

### Follow-ups, by severity

First version (stage 12's next runbook revision, stage 12b, the next lab round):
1. **HIGH (runbook, preflight, lab; one data center)** — §1. Runbook header and §0: internode TLS stays "not
   validated", now with the reason (DSE 6.9.7+ dials an upgraded node's `ssl_storage_port`; one setting of ours cannot
   serve both directions while DSE keeps `enable_legacy_ssl_storage_port: false`) and the configuration to use once
   validated (§1, conclusion step 1). Stage 12b warning, code `INTERNODE_TLS`: when DSE's `cassandra.yaml` has
   `server_encryption_options.internode_encryption` other than `none`, always warn "internode TLS: not validated in
   this version"; the fix by DSE version (`nodes/local`): 6.8 (and 6.9 before 6.9.7, pending Q46.2) "set
   `legacy_ssl_storage_port_enabled: true` (under `server_encryption_options`) and `ssl_storage_port: <DSE's value>`
   in the `cassandra.yaml` of HCD 2.0"; 6.9.7+ with `enable_legacy_ssl_storage_port` false or absent "first set
   `enable_legacy_ssl_storage_port: true` on every DSE node (rolling restart), then the 6.8 settings on HCD 2.0";
   6.9.7+ with it true "the 6.8 settings on HCD 2.0"; listed in "Settings to carry"; the aggregate warns when DSE
   nodes differ in `enable_legacy_ssl_storage_port`, `ssl_storage_port` or `internode_encryption`. With the code
   change of follow-up 7 the 6.9.7+ text becomes "keep `legacy_ssl_storage_port_enabled: false`; no change on DSE".
   Lab: §1's check, Q44. *2026-10-07: Q46.2 settled: "6.8" means 6.8 and 6.9.0–6.9.6, other 6.8 releases than 6.8.65
   pending Q47 (A46 review §1, follow-up 1).* *2026-10-07, A47: no 6.8 release names the setting; every 6.8 release
   is in the "6.8" group (A47 review §2).* *Done (2026-10-07, stage 12b `410a7d888e`, with the code of follow-up 7,
   decision 3u): one configuration for every DSE version, so `INTERNODE_TLS` has one fix: carry the keys DSE sets in
   `server_encryption_options` under the names HCD 2.0 accepts, leave out the keys it does not have (DSE's
   `keystore_type` and `truststore_type` become one `store_type`), the keys DSE's file sets to no value that it would
   refuse, and `enable_legacy_ssl_storage_port`, give the stores absolute paths, carry `ssl_storage_port`, keep
   `legacy_ssl_storage_port_enabled` false, change nothing on DSE; the aggregate warns when DSE nodes differ in
   `internode_encryption` or, with encryption, in `ssl_storage_port` (`enable_legacy_ssl_storage_port` no longer
   matters); runbook header, §0 and §3b step 3 give the configuration, TLS still "not validated in the lab" until
   Q44.*
2. **MEDIUM (runbook)** — §2: the two passages, §3b "Expected load" and §4 "Time limit", as worded there.
   *2026-10-07: with "in DSE 6.8 and 6.9" (A46 review, follow-up 2).* *Done (2026-10-07): both passages in the
   runbook, with "true by default in DSE 6.8 and 6.9; read in 6.8.65 and 6.9.26, not checked in other patch
   releases".* *2026-10-07, A47: restated by DSE release, both passages applying to 6.8.65+ and 6.9.23+ only (A47
   review, follow-up 1).*
3. **MEDIUM (stage 12b)** — §3, EC2: the `EC2_NAMING` rule as worded there, and runbook §1 item 0 for every
   `Ec2Snitch`/`Ec2MultiRegionSnitch` cluster. Replaces the pending stage 12b item. *Done (2026-10-07, stage 12b
   `54a35e2a53`): the rule as worded, except that only the simple names and the classes of
   `org.apache.cassandra.locator` match (a class of that name in another package, DSE's or a third party's, is not
   taken for these snitches: nothing says how it names data centers); `dc_suffix` given as DSE's file has it (quoted
   when it begins or ends with spaces); also a `DSE_6` startup WARN for an EC2 snitch on the standard names; runbook
   §1 item 0, appendices A.2, A.11 and B.*
   *2026-10-07: the narrow match accepted by the owner (decision 3v); closed.*
4. **LOW (runbook)** — §3, seeds: A43 follow-up 4 with the precision that only seeds that do not answer at all leave
   a non-seed DSE node without gossip. *Done (2026-10-07): runbook §3b "Seeds".*
5. **Closed** — A43 follow-up 9 (private address): no requirement (§3).
6. **LOW (runbook)** — §3b "Expected load": keep the observed counts of pulls, drop the cause ("at every gossip
   event"; contradiction 18) until Q46.3 and Q44 find it. *2026-10-07: superseded by the A46 review's follow-up 3.*
   *Done (2026-10-07): the cause dropped; the counts given as seen before a fix of this software, A46 follow-up 3's
   interim wording.*

Stage 14 (and before any release that claims internode TLS), and the collector:
7. **HIGH (code)** — §1 conclusion step 3: in `DSE_6` mode with internode encryption on, bind the TLS-only socket on
   `ssl_storage_port` whatever `legacy_ssl_storage_port_enabled`; fix the javadoc and design WP2 §6; unit tests; the
   lab with the configurations of §1 again; then follow-up 1's 6.9.7+ text. The owner may move it before stage 14.
   *Done (2026-10-07, stage 12b `cbca6167c7`, moved into the first version by decision 3u): the listener change, and
   also the outbound port chosen by DSE release (`ssl_storage_port` below 6.9.7, `storage_port` from 6.9.7), so that
   DSE 6.8 and 6.9.0–6.9.6 need no setting either; javadoc and WP2 §6 fixed; unit tests and an in-JVM test of the
   inbound socket. Left: the lab (Q44, expectations restated in stages.md, stage 11) and, at stage 14, TLS with `dc`
   and `rack` (follow-up 9).*
8. **MEDIUM (in-JVM)** — a DSE-dialect `LOCAL_SERIAL` LWT committing to upgraded replicas of a remote data center,
   with a dead replica (hint held); a DSE-dialect read with a slow replica, so that the additional repair write goes
   to an uncontacted upgraded replica (Q45.12); `EACH_QUORUM` and views as before (A43 follow-up 6).
9. **MEDIUM (lab, scale)** — the schema pulls per hour in the two-DC lab counted per reason (Q46.3), per DSE node and
   per upgraded node; the hints DSE holds per upgraded node bounded by about three hours of its hints for it (§2), the
   worst case a whole data center upgraded first; TLS with `dc` across data centers and `rack` (follow-up 7's code).
   *2026-10-07: the pulls counted with the three steps of the A46 review's §3.*
10. **LOW (collector)** — the rules of the verdict's points 1–3, in the next questionnaire's preamble: no expression,
    call with arguments, assignment or comparison, even short; paste every output asked, unedited; log texts with
    `<x>` placeholders.

### Q46: proposed questions (simple form, for a later round)

*2026-10-07: asked as Q46 (`collect/round2/Q46-a45-follow-ups.md`), answered in A45-v2 and A46, reviewed in the next
section.*

Source questions, file and line for each answer, no code; paste output by copying it.

0. **A45-v2** (no new facts): replace Q45.8 item 1's pasted lines by the output of this line, run from the repository
   root as in Q45.8 (it prints file, line and name only); rewrite in words the code fragments listed in point 1 of the
   A45 review's verdict, as a table like Q45.0's.
   ```
   grep -rn -o -E 'scheduleSchemaPull|schedulePullRequest|submitPullRequest' bdp/ --include='*.java'
   ```
1. **6.8.65, pasted.** Paste the output of these two lines (the 6.8.65 tree of Q45.1; write `(empty)` for a line
   that prints nothing):
   ```
   grep -n -o -E 'hint_window_persistent_enabled|max_hint_window_in_ms|internode_compression' $HOME/dev/bdp-6.8.65/dse-db/src/java/org/apache/cassandra/config/Config.java
   grep -rl enable_legacy_ssl_storage_port $HOME/dev/bdp-6.8.65/dse-db/src/java/
   ```
2. **Which 6.9 releases have the single TLS port.** Paste the output of this line (one line per tag: the tag and
   the number of DSE source files that name the setting):
   ```
   for t in $(git -C $HOME/dev/bdp tag -l '6.9.*' | grep -v rc); do echo "$t $(git -C $HOME/dev/bdp grep -l enable_legacy_ssl_storage_port $t -- dse-db/src/java | wc -l)"; done
   ```
3. **Schema pull reason.** Does DSE log the reason passed to `MigrationManager.scheduleSchemaPull`
   (`MigrationManager.java:69`)? yes/no; if yes the level, the logger's class, and the text with `<x>` for each
   placeholder, file:line.

To Q44 (the next lab round): §1's TLS check (three configurations on 6.9.26) and the pulls counted per reason once
Q46.3 gives the log line. To the first-version runbook (stage 12): follow-ups 1, 2, 3 (§1 item 0), 4 and 6 (and A43
follow-up 5, unchanged). To stage 12b: 1 and 3. To stage 14: 7 to 9. To the collector's instructions: 10.

## A46 (and A45-v2) — A45 follow-ups: TLS by DSE release, the 6.8.65 hint window, the pull reason (2026-10-07)

**Verdict: Q46 is answered in full and settles what it was asked for.** A45-v2 removes every code fragment the A45
review listed, pastes the two outputs as printed and makes the withdrawals; A46 pastes the 6.8.65 settings and the
per-tag counts, and finds the log line with the reason of each schema pull. Answer commits: `c45036f315` ("A45-v2:
Q46.0", 09:49:22 CEST, 38 minutes after the questionnaire, `002def2e90`), `5cd800a1b7`, `09683df114` and `baaa42890a`
("A46: Q46.1" to "Q46.3", 09:49:53–09:51:15, in the order asked), `633faee0b6` ("A46: final", an empty commit: the
Completeness row was already in Q46.1's commit, before Q46.2 and Q46.3 were answered). Rules: **met.** The final check
of the questionnaire, run here on both files (the `sed` step that turns `<x>` into `X`, then the pattern): A46 no hit;
A45-v2 two lines, 442 (`prefer_local=false` twice, a `cassandra-rackdc.properties` setting, allowed) and 448 (the
English "new"); `TODO-Q46` count `0`. Three slips of form, none of them code: Q46.3 opens with a sentence before its
table (rule 5) and says "before `scheduleSchemaPull` returns early" where it means "unless it returns early"; Q46.1 row
2 adds a parenthesis on how the field is written. **New check source:** the DSE 6.8.65 binary distribution the 6.8.65
labs run (the lab's `ansible/artifacts/dse-6.8.65-4a7b9eb-bin.tar.gz`, built from the collector's commit `4a7b9eb`): its
`dse-db-all` jar read with `javap` (fields, constructor and static initialisers, line-number tables, string constants),
and its shipped `cassandra.yaml` and `logback.xml`. The 6.8.65 rows below are checked on it, not UNVERIFIED as in the
A45 review; the line-number tables agree with the collector's source lines wherever a line was cited (`Config.java:87`,
`:89`; `MessagingService.java:1166-1169`, code at 1169; `TableParams.java:23-24`). DSE 6.9.x stays readable only through
the collector. This software: `dse-to-cc5-integration` at `c0a51a67db` (unchanged since the A45 review); stage 12b's
branch `dse-to-cc5-s12b-preflight` ends at `2bc6d3e0e1` (2026-10-04), so A45 follow-up 7's listener change has **not
landed**.

### §1. Internode TLS: the configuration rule by DSE version (Q46.1, Q46.2)

**Facts.** DSE 6.8.65 has no `enable_legacy_ssl_storage_port` (Q46.1, `(empty)`; the 6.8.65 jar holds the string in no
class) and dials TLS on `ssl_storage_port` whatever the peer's version (`MessagingService.portFor`, line table
`:1163-1169`: the encrypted case reads `getSSLStoragePort`, nothing else); it listens with TLS on `ssl_storage_port`
unless `internode_encryption` is `none` and plain on `storage_port` unless it is `all` (`MessagingService.listen`). That
confirms Q45.1 item 5 and the A45 review's §1 rows for 6.8 (now checked, no longer UNVERIFIED). Q46.2: each 6.9 tag from
`6.9.0` to `6.9.6` (the early previews included) names neither the setting nor `DSE_697` in any `dse-db/src/java` file
and names `ssl_storage_port` in 3; from `6.9.7` to `6.9.26` (`6.9.11-core` included) 1 file names the setting, 2 name
`DSE_697`, 5 name `ssl_storage_port`. The setting and the version constant that the single-port rule compares with
arrive together in 6.9.7, so 6.9.0–6.9.6 have the 6.8 port model. The A45 review's caveat "DSE 6.9.0–6.9.6 … count as
6.8 for this table" is **settled: they are 6.8 for TLS**, by the per-tag counts; their port code itself was not read (no
lab or binary of 6.9.0–6.9.6 here), so the rule is HIGH, not certain.

**The rule (first version; internode TLS stays "not validated" until Q44's check).** With any `internode_encryption` but
`none`, read DSE's version from `nodes/local` (`dse_version`):

| DSE | Today (`c0a51a67db`, A45 follow-up 7 not landed) | With A45 follow-up 7 as specified there (HCD 2.0 also listens on `ssl_storage_port` in `DSE_6` mode with TLS on; outbound unchanged) |
|---|---|---|
| 6.8 (6.8.65 read; other 6.8 releases: Q47), 6.9.0–6.9.6 | on every upgraded node, in HCD 2.0's `cassandra.yaml`: `legacy_ssl_storage_port_enabled: true` (under `server_encryption_options`) and `ssl_storage_port: <DSE's value>`; nothing on DSE | the same: our outbound connections must still reach DSE's `ssl_storage_port` (`OutboundConnectionSettings.java:452-459`) |
| 6.9.7+, DSE's `enable_legacy_ssl_storage_port: false` (default) | first `enable_legacy_ssl_storage_port: true` on every DSE node (rolling restart, before the first upgrade), then the 6.8 settings on HCD 2.0 | keep `legacy_ssl_storage_port_enabled: false`; nothing on DSE (DSE reaches us on our new `ssl_storage_port` socket; we reach DSE with TLS on its `storage_port`, A45 Q45.3 item 2, read for `all` with `optional: false`) |
| 6.9.7+, DSE's `enable_legacy_ssl_storage_port: true` | the 6.8 settings on HCD 2.0 | either: the 6.8 settings, or `false` as in the row above |

After the last node, `legacy_ssl_storage_port_enabled` can go back to `false` in a rolling restart, not before (a
rollback brings back a DSE node), as in the A45 review's §1. Preflight (`INTERNODE_TLS`, A45 follow-up 1): its "6.8"
branch now covers 6.8 and 6.9.0–6.9.6 by `dse_version`, the other 6.8 releases pending Q47's second number (*2026-10-07,
A47: none of them names the setting, A47 review §2*). Q44's lab check (three configurations on 6.9.26, a development run
on 6.8.65) is unchanged; it validates the "today" column, and the code change needs the same three configurations again.
The right-hand column assumes the listener change alone, as A45 follow-up 7 specifies it: a change that also chose the
outbound port by DSE release (`ssl_storage_port` below 6.9.7, `storage_port` from 6.9.7) would make `false` work for the
6.8 group too. Restate this table from the change that lands.

*Note (2026-10-07, stage 12b `cbca6167c7`, umbrella `05d24b6052`, decision 3u): the change that landed is the one of
the last sentence: the listener change of A45 follow-up 7 and the outbound port by DSE release (the version from the
gossiped `NET_VERSION`, else the release stored for the peer; unknown, for a DSE node of which this node has neither a
gossiped `NET_VERSION` nor a stored DSE release: the legacy setting, as before). Restated table, with any
`internode_encryption` but `none`:*

| DSE | HCD 2.0 (every upgraded node) | On DSE | DSE → upgraded | upgraded → DSE |
|---|---|---|---|---|
| 6.8, 6.9.0–6.9.6 | carry the keys of `server_encryption_options` HCD 2.0 accepts and `ssl_storage_port`; `legacy_ssl_storage_port_enabled: false` (`true` works too) | nothing | our `ssl_storage_port` (the new TLS-only socket) | DSE's `ssl_storage_port` |
| 6.9.7+, `enable_legacy_ssl_storage_port: false` (default) | the same | nothing | our `ssl_storage_port` | DSE's `storage_port` (TLS: A45 Q45.3 item 2, read for `all` with `optional: false`; `dc` and `rack` not read) |
| 6.9.7+, `enable_legacy_ssl_storage_port: true` | the same | nothing (it may stay `true`) | our `ssl_storage_port` | DSE's `storage_port` |

*No "after the last node" step: the setting stays `false` throughout, and after the flag drop the extra socket is not
bound. Q44's three configurations on 6.9.26 and the two on 6.8.65 are now all expected to work, plus a run with
`internode_encryption: rack` (stages.md, stage 11, update of 2026-10-07); internode TLS stays "not validated" until
then.*

### §2. The hint window in DSE 6.8 (Q46.1)

**Confirmed, and checked here.** 6.8.65 has `hint_window_persistent_enabled`, default true, and `max_hint_window_in_ms`,
three hours (A46 Q46.1, `Config.java:89`, `:87`). The 6.8.65 jar agrees: the constructor of `Config` stores 10800000
into `max_hint_window_in_ms` (line 87) and true into `hint_window_persistent_enabled` (line 89), and
`StorageProxy.shouldHint` reads `DatabaseDescriptor.hintWindowPersistentEnabled` and then
`HintsService.getEarliestHintForHost`, so the window is used, not only declared; the shipped `cassandra.yaml` has
`max_hint_window_in_ms: 10800000 # 3 hours` and the persistent setting commented out as `#
hint_window_persistent_enabled: true` (default kept). The runbook §3b sentence drafted in the A45 review's §2 now reads
"because `hint_window_persistent_enabled` is true by default in DSE 6.8 and 6.9". Read in 6.8.65 and 6.9.26 only: the
earlier 6.8 patch releases, and 6.9.0–6.9.25, are not checked (Q47). A release without the setting presumably behaves as
Apache 3.11 (window counted from the downtime only, as A45-v2 row 20 describes for the setting `false`), so it never
stops hinting a live upgraded node: its hints for it grow through the whole mixed phase with no per-host limit (A45
Q45.6 item 4).
*Note (2026-10-07, A47): the setting is named in DSE 6.8.65–6.8.66 and 6.9.23–6.9.26 only; the earlier releases are
taken to behave as this paragraph presumed (inferred from the setting's absence, their hint code not read: A47 review
§1, follow-up 3), with the qualification of the A47 review's §1 (DSE writes a hint for a live node only while it sees
it down or when a write to it times out). Runbook §3b and §4 now say it by release.*

### §3. The reason of each schema pull: the Q44 lab step (Q46.3)

**The log line.** DSE writes `Schema <x> pull from <x> has been requested due to <x>` at DEBUG through the
`MigrationManager` logger, at the start of `maybeScheduleSchemaPull` (6.9.26: `MigrationManager.java:83`, A46). The
6.8.65 jar has the same text, logged with `debug` first thing in `maybeScheduleSchemaPull` (line table: `:82`), through
a logger created for `MigrationManager`, and the three reasons its `StorageService` passes are `gossip schema version
change to <x>` (`onChange`, `SCHEMA`), `endpoint joined` (`onJoin`) and `endpoint alive` (`onAlive`): A45 Q45.8 item 1's
three callers (6.9.26's reason texts are UNVERIFIED; A45's old paste, withdrawn for being code, showed the same). The
line counts **requests**, not pulls sent: `scheduleSchemaPull` first drops, silently, a request for DSE's own address or
for a peer with no schema version (6.8.65 line table `:71-73`; A46 Q46.3 for 6.9.26), and the line comes before the
logged checks that drop a request (6.8.65, all DEBUG through the same logger: `Not pulling schema from <x>, because
local schama version is not known yet` (sic), `… because schema versions match (<x>)`, `… because either the node is
dead, it is not a part of the token ring, or DSE version at that node is not compatible`), then `Immediately submitting
migration task for <x> due to <x>, …` or `Scheduling schema pull request from <x> after
cassandra.migration_delay_in_ms=<x>.`; the scheduler logs `Pulling schema from endpoint <x>` at DEBUG through the
`PullRequestScheduler` logger when it sends one, `Cancelling pull request to <x> for local schema version <x>.` at DEBUG
when it drops one at send time, and `Can't send schema pull request: node <x> is down.` at WARN (6.8.65 jar; 6.9.26
UNVERIFIED).

**Enabled by default.** DSE's shipped `logback.xml` sets `org.apache.cassandra` to DEBUG and sends every level to
`debug.log` (6.8.65 tarball, `resources/cassandra/conf/logback.xml:167`, appender `ASYNCDEBUGLOG`, no level filter and
`discardingThreshold` 0 at `:72`, so no DEBUG event is dropped; 6.9.26 `:170`, A46). The lab's DSE role only rewrites a
literal root level, which on 6.8.65 (`${logback.root.level:-INFO}`) it does not even match, and the root level does not
apply to that logger anyway. So **counting per reason needs no code and no `nodetool setlogginglevel`**, only a check.
Q44 step, on each DSE node, for one hour of the mixed phase (a soak after the first upgrade):
1. Check the levels; `DEBUG` expected:
   ```
   nodetool getlogginglevels | grep -E 'org\.apache\.cassandra( |\.schema\.MigrationManager|\.schema\.PullRequestScheduler)'
   ```
   Otherwise `nodetool setlogginglevel org.apache.cassandra.schema.MigrationManager DEBUG` and the same for
   `org.apache.cassandra.schema.PullRequestScheduler` (in memory until the next restart).
2. At the end of the hour, count per hour the requests per peer and reason, then the immediate, dropped, scheduled, sent
   and failed pulls, from `debug.log` and its rotated `debug.log.<n>.zip` (20 MB each, up to 20; read with `python3`,
   since the lab images may lack `unzip`):
   ```
   L=/var/log/cassandra; T=$(mktemp)
   python3 -c 'import sys,zipfile; [sys.stdout.write(zipfile.ZipFile(f).read(n).decode("utf-8","replace")) for f in sys.argv[1:] for n in zipfile.ZipFile(f).namelist()]' $(ls $L/debug.log.*.zip 2>/dev/null) > $T && cat $L/debug.log >> $T
   grep 'has been requested due to' $T | sed -E 's/^[A-Z]+ +\[[^]]*\] ([0-9-]+ [0-9]{2}):.* pull from (\S+) has been requested due to (gossip schema version change|endpoint joined|endpoint alive).*/\1h \2 \3/' | sort | uniq -c
   for t in 'Immediately submitting migration task for' 'Not pulling schema from' 'Scheduling schema pull request from' 'Pulling schema from endpoint' 'Cancelling pull request to' "Can't send schema pull request"; do echo "== $t"; grep -F "$t" $T | sed -E 's/^[A-Z]+ +\[[^]]*\] ([0-9-]+ [0-9]{2}):.*/\1h/' | sort | uniq -c; done
   rm -f $T
   ```
   (The first `sed` was tried on the 2026-10-02 capture below.)
3. On the upgraded node, `nodetool compatstatus` at the start and the end of the hour (`schema pull (answered with no
   schema)`): the pulls it received.

**The rate is probably already explained (contradiction A43-7).** Stage 8's `8b35773dbc` (2026-10-02) states, from the
6.8.65 lab with a TRACE of the gossiper, that each gossip round carried the upgraded node's whole state
(CASSANDRA-19983), that DSE fires its state listeners for every state a message carries (A38 Q38.03, 6.9.26
`Gossiper.java:1520`; checked on the 6.8.65 jar: `Gossiper.applyNewStates` adds every received state and notifies each,
with no version filter, line table `:1516-1521`; Apache 3.11 filters, `Gossiper.java:1367-1371`), and that each
DSE node therefore "requested a schema pull and rewrote the peer row 30 to 48 times a minute"; a capture of that lab
(2026-10-02 12:00, kept on the lab host, not committed) shows the line above with the reason `gossip schema version
change to <x>` at each `state jump to NORMAL`, while the upgraded node's `SCHEMA` state stays at gossip version 17. The
counts fit: A34 and A35 (2026-09-28, before the fix; A35 on build `2d6a26e3f4`) saw 7103 and 9894 pulls answered empty
in about four hours each; A41 and A42 (`c0a51a67db`, with the fix) read 3
(`captures/q41-6926/m1-logs-node3-q41-m5.txt:35`, node 3 last started at 09:36 UTC), 6 at M5
(`captures/q42-6926/3-m5/05-compatstatus-n3.txt:17`, node 3 on HCD 2.0 since 05:11 UTC) and 7 and 4 at M4; the captures
do not record when they were read, so these bound a window of minutes to hours, not a rate. So A45 Q45.8 item 2 ("only
states with a higher gossip version notify") is wrong for DSE, and the A45 review was wrong to call it consistent with
the lineage: Apache 3.11 filters, DSE does not. Q44's step 2 confirms it (few requests, nearly all `endpoint joined` or
`endpoint alive`, none in a steady hour) or refutes it. The 6.9/6.8 difference before the fix (A34: 7103 in four hours
against 151 in six on 6.8.65) stays unexplained and matters only if the step finds a steady rate.

### §4. A45-v2 (Q46.0), checked against A45 and A43

* **Pastes.** Q45.8 item 1: 27 lines, every one file, line and name only (11 under `src`, 16 under `test`); the three
  `StorageService.java` callers at 2890, 3812, 3817 and the `MigrationManager.java:69` declaration as in A45. Q45.1 item
  2: 377 branch lines, `remotes/origin/6.8.65-rel` among them. Both as the commands print them (not re-run here).
  Withdrawals present: the Q45.8 caption, Q45.4 item 3's "neither was complete", Q45.5 item 3, Q45.8 item 3; Q45.1 item
  0 corrected.
* **Rows 0–18** state the fact of the A45 line they replace, in words, with A45's file and line, except: row 7 cites
  `MessagingService.java:1152` where A45 line 144 (and the A45 review's §3) has `:1153`; row 17 adds
  `OSSMessageSerializer.java:141`, which A45 line 290 did not give; row 14 drops A45 line 202's last sentence (A43
  Q43.10.1 and Q43.10.5 were right), which holds no code and stands; rows 11–12 rewrite only the two cells with code
  (check 4's conditions stay in A45 line 193). None changes a fact. Row 0 is checked on the 6.8.65 jar (`portFor`).
* **Rows 19–20.** Row 19 now has the case A43 line 198 gives (a peer whose data center is not known yet counts as local,
  so `dc` does not compress), but cites `OutboundMessagingConnection.java:254-265`, the caller, not `isLocalDC` at
  `:274-277` as A43 does. Row 20 states A43 line 644 (without the persistent option the window counts from the downtime,
  zero for a live node, so it never expires), with `StorageProxy.java:1812-1814` as in row 11. Contradiction A45-17
  closed.
* **Log texts.** The four texts are those of `7749cc452c`, with `<x>`, now at `InboundHandshakeHandler.java:87-88`,
  `PullRequestScheduler.java:251` and `:253`, `Gossiper.java:2076-2078`: inside the ranges A45 gave (`:86-92`,
  `:248-254`, `:2076-2078`). The 6.8.65 jar has all four strings, the two schema-response texts at DEBUG.
* **Q45.5 item 2.** `NodeInfo.setInternalIP` does not exist (the 6.8.65 jar's `NodeInfo` has no internal-IP or
  preferred-IP method); `PeerInfo.setPreferredIp` stores the address; `Nodes.Peers.getPreferredIP` exists. The 6.8.65
  jar also has `Nodes.Peers.updatePreferredIP`, the counterpart of Apache 3.11's `SystemKeyspace.updatePreferredIP` (not
  asked).
* **Q45.12 item 1.** The table option `additional_write_policy` (`TableParams.java:23-24`). Checked on the 6.8.65 jar:
  `TableParams` defines it at lines 23-24, `ColumnFamilyStore.updateSpeculativeThreshold` turns it into
  `sampleWriteLatencyNanos`, and `BlockingReadRepair` passes that to `maybeSendAdditionalWrites`: the Apache 4.0
  development code's `speculative_write_threshold` under Apache 4.0's name. Closes "DSE's option: UNVERIFIED".

### Verdicts

| Item | Verdict | Notes |
|---|---|---|
| Q46.0 A45-v2 | **CONFIRMED; THREE CITATIONS DIFFER** | `TODO-Q46` count 0; final check clean (two allowed hits); pastes file:line:name only and as printed; the withdrawals and the Q45.1 item 0 correction present; rows 0–20 match the facts of A45 and A43 (§4). Row 7's line (`:1152` against A45's `:1153`), row 17's new citation and row 19's caller-only citation: UNVERIFIED, no fact changed. |
| Q46.0 log texts | **CONFIRMED** | Same texts as `7749cc452c`, `<x>` placeholders, file:line inside A45's ranges; present in the 6.8.65 jar. |
| Q46.0 Q45.5 item 2, Q45.12 item 1 | **CONFIRMED (6.8.65 jar)** | `NodeInfo` has no internal-IP or preferred-IP method; `additional_write_policy` drives read repair's extra writes. |
| Q46.1 6.8.65 settings | **CONFIRMED (6.8.65 jar and `cassandra.yaml`)** | `max_hint_window_in_ms` 10800000 at `:87`, `hint_window_persistent_enabled` true at `:89`, `internode_compression` at `:274`; `enable_legacy_ssl_storage_port` absent. Consistent with A45 Q45.1 row 10 and the A45 review's §1 (6.8 rows). §1, §2. |
| Q46.2 6.9 tags | **PLAUSIBLE (pasted), SETTLES THE CAVEAT** | Setting and `DSE_697` both from 6.9.7; 0 in 6.9.0–6.9.6, whose `ssl_storage_port` count (3) rules out a wrong path. 6.9.0–6.9.6 are 6.8 for TLS. §1. |
| Q46.3 pull reason | **CONFIRMED (6.8.65 jar)** | DEBUG, `MigrationManager` logger, the text with `<x>`, logged for each request after two silent checks (own address, no schema version) and before the logged ones; DEBUG on for `org.apache.cassandra` in DSE's `logback.xml`. The other four `logback.xml` (DSEFS, demo) do not apply to the database. Q44 step: §3. |

### Contradictions resolved and new

| # | Statements | Resolution |
|---|---|---|
| A43-7 | A35 and the labs (thousands of pulls an hour) against A43 (three events) | probably explained: the full-state answers of CASSANDRA-19983, fixed in stage 8 `8b35773dbc`; counts 7103 and 9894 in about four hours before, 3, 6 (and 7, 4 at M4) after, not a rate (§3); Q44 step 2 confirms |
| A45-16 | A45 Q45.5.3 against A25 | closed: withdrawn (A45-v2) |
| A45-17 | A43-v2 rows 22 and 32 against A43 lines 198 and 644 | closed: A45-v2 rows 19 and 20 |
| A45-18 | Runbook §3b ("a new pull at every gossip event"; 6.9 far more than 6.8) against A43/A45 | updated: the cause was our gossip answers, now fixed; the runbook's counts are from builds before the fix (follow-up 3) |
| 19 (new) | A45 Q45.8 item 2 (only states with a higher gossip version notify) against A38 Q38.03 (every state in the message) and the stage 8 lab | A45 wrong for DSE; the A45 review's "consistent (lineage)" too (§3) |
| 20 (new) | A45-v2 row 7 (`MessagingService.java:1152`) against A45 Q45.4 item 1 (`:1153`) | open, LOW: one of the two lines is off by one; no fact depends on it |

### Errata

The answers:
* A46's Completeness row set in the Q46.1 commit, before Q46.2 and Q46.3 (the end step was skipped); Q46.3's lead
  sentence and its "before … returns early"; its last row keeps the template text "one line per file", the answer being
  a separate table; Q46.1 row 2's parenthesis. Form only.
* A45-v2 rows 7, 17 and 19: the citations of §4.

Our documents (2026-10-07):
* The A45 review: Q45.8.2 called consistent with the lineage, where DSE is not (contradiction 19); the A43 and A45
  reviews looked for the cause of the pull rate in DSE alone, when stage 8's commit message already gave it. Dated notes
  added in the A45 section.
* Runbook §3b "Expected load": the counts and "DSE 6.9 asks far more often than 6.8" come from builds before stage 8's
  fix (follow-up 3).
* `RUNBOOK.md` and the preflight drafts: wherever the TLS rule says "6.8", it means 6.8 and 6.9.0–6.9.6 (§1; 6.8.65
  read, the other 6.8 releases by Q47). *2026-10-07, A47: every 6.8 release (A47 review §2).*

### Follow-ups, by severity

First version (stage 12's next runbook revision, stage 12b, Q44):
1. **HIGH (runbook, preflight)** — §1's table, "today" column, as the configuration for internode TLS once Q44 validates
   it; A45 follow-up 1's `INTERNODE_TLS` fix text with "6.8 and 6.9.0–6.9.6" for "6.8 (and 6.9 before 6.9.7, pending
   Q46.2)". When the listener change lands, the 6.9.7+ rows take the right-hand column, or the table is restated from
   the change if it does more (§1). *Done (2026-10-07, stage 12b, decision 3u): the change does more, the table is
   restated in §1's dated note (one configuration for every version), and the runbook and `INTERNODE_TLS` use it.*
2. **MEDIUM (runbook)** — §2: A45 §2's §3b sentence with "in DSE 6.8 and 6.9"; until Q47 answers, followed by "(read in
   DSE 6.8.65 and 6.9.26; not checked in earlier patch releases)". *Done (2026-10-07), with "other" for "earlier",
   since the later 6.9 releases are not checked either.* *Superseded (2026-10-07, A47): the runbook gives the hint
   behaviour by DSE release (A47 review, follow-up 1).*
3. **MEDIUM (runbook)** — §3b "Expected load": replace "DSE 6.9 asks far more often than 6.8 (thousands per hour …)" by
   the counts with stage 8's fix (A41: 3, A42: 6, as those rounds read them), keeping the sentence on cost and scale,
   once Q44 step 2 confirms; until then, say the thousands were seen before a fix of this software. Replaces A45
   follow-up 6's "until Q46.3 and Q44 find it". *2026-10-07: the interim wording is in the runbook (about two thousand
   per hour, with builds before the fix); the later counts wait for Q44.*
4. **MEDIUM (Q44)** — §3's three-step count of pull requests per reason, with §1's TLS check (unchanged).
   *2026-10-07: asked in Q44 sections 4 and 5 (script `tools/count-schema-pulls.sh`); the TLS check is Q44 section 7,
   which waits for a lab update (`plan/stages.md`, stage 11). 2026-10-07, later: section 7 written with lab
   `d8c6531` (`all` in the three configurations, `rack` with a rollback, `dc` in one data center).*

Stage 14 and the collector:
5. **LOW (scale)** — A45 follow-up 9's pulls per hour in the two-DC lab: the same three steps, per DSE node and per
   upgraded node.
6. **LOW (our questionnaires)** — the end step of a questionnaire tells to set Completeness only then, and says so in
   the commit line of each question.

### Q47: proposed question (simple form, one paste; not blocking Q44)

The first version needs one more fact: which DSE releases have the persistent hint window (the runbook's "DSE 6.8 and
6.9") and whether any 6.8 release has the TLS setting. Paste the output of this line, run as in Q46.2 (one line per tag:
the tag and three numbers of DSE source files, those that name `hint_window_persistent_enabled`, those that name
`enable_legacy_ssl_storage_port`, those that name `ssl_storage_port`; if the third number is `0`, stop and report):
```
for t in $(git -C $HOME/dev/bdp tag -l --sort=v:refname '6.8.*' '6.9.*' | grep -v rc); do echo "$t $(git -C $HOME/dev/bdp grep -l hint_window_persistent_enabled $t -- dse-db/src/java | wc -l) $(git -C $HOME/dev/bdp grep -l enable_legacy_ssl_storage_port $t -- dse-db/src/java | wc -l) $(git -C $HOME/dev/bdp grep -l ssl_storage_port $t -- dse-db/src/java | wc -l)"; done
```
Then two lines: "first 6.8 tag whose first number is above 0: `<tag>`" and "first 6.8 tag whose second number is above
0: `<tag>`" (each "none" if there is none).

Otherwise the source collection for the first version is complete: what remains is the lab (Q44: the TLS check, the pull
count, and the items stages.md lists for it). To the first-version runbook (stage 12): follow-ups 1, 2 and 3. To stage
12b: 1. To Q44: 4 (and 3's confirmation). To stage 14: 5. To our questionnaires: 6.

## A47 — the DSE releases with the persistent hint window and the legacy TLS setting (2026-10-07)

**Verdict: Q47 is answered in full; the file is exactly what the block writes.** Answer commit: `9085cef972` ("A47:
final", 10:55:10 CEST, 27 minutes after the questionnaire, `95bedc93f4`), one file, as the commit step says. Form:
rebuilt here from the questionnaire's block, fed the pasted tag lines, the file is byte for byte the same (header
rows, the Q47.1 heading and column text, the output, the three summary lines computed by `awk`); nothing else was
written. The checks of the block, run here on the file: `73` 6.8 tags, `30` 6.9 tags, and `2` for the anchor pattern;
the summary's third line says no tag had `0` in its last column, so every tag was scanned. 6.8.65 shows `2` files in
the first column where A46 cited one line (`Config.java:89`): A46's command read `Config.java` alone, the scan counts
every file, and the anchor pattern allowed `[1-9][0-9]*`. The 6.8.65 binary agrees: in its `dse-db-all` jar the
string `hint_window_persistent_enabled` is held by `Config` and `DatabaseDescriptor` only (two classes), and no class
holds `enable_legacy_ssl_storage_port`.

### §1. The persistent hint window, by release, and what it changes

**Facts.** The setting is named in DSE 6.8.65 and 6.8.66, and in 6.9.23 to 6.9.26 (2 files each); in no other tag:
6.8.0 to 6.8.64 (operator and hotfix tags included) and 6.9.0 to 6.9.22 (early previews and `6.9.11-core` included).
Consistent with A46 (6.8.65: the setting at `Config.java:89`, `enable_legacy_ssl_storage_port` absent) and with the
A46 review's binary facts (§2: default true, read by `StorageProxy.shouldHint`). Only 6.8.65 (source and binary) and
6.9.26 (A45 Q45.6) have the logic read; 6.8.66 and 6.9.23–6.9.25 have the name, and the other releases lack it. That
a release without the name has no persistent window at all is HIGH, not certain: the scan counts the setting, not the
code (follow-up 3).

**Why DSE holds hints for upgraded nodes, and when it writes them.** Two separate rules of DSE's source, both reviewed:
* it never *sends* them while the node runs HCD 2.0: DSE dispatches the hints of a peer only when the peer gossips its
  own schema version (A33 Q33.03.3, `HintsDispatchTrigger`, CONFIRMED with the lab in this file's A33 table; A43
  Q43.10.3, every data center alike), and an upgraded node never shares DSE's schema version: it freezes its schema
  at its switch and does not exchange schemas with DSE (§2a of the A39 review, stage 9). Neither the pre-4.0 dialect
  nor timed-out deliveries are the cause: because of the schema-version gate, DSE never attempts the dispatch. DSE's
  sending side is otherwise known only from its source (it waits for an acknowledgement per hint: A33 Q33.03.2, A35
  Q35.03); a HINT sent by DSE to HCD 2.0 stays untested (A39 review §2a, stage 7 `@Ignore`);
* it *writes* a hint for an upgraded node while it sees the node down (its switch, any later restart or conviction),
  and, while the node is up, only for a write DSE coordinates that times out on it (A43 Q43.10.4, DSE's
  `StorageProxy.java:1791-1842`: `shouldHint` has no schema-version check; the item's conclusion was wrong only on the
  window, A45 Q45.6 item 5). Writes that succeed leave no hint. The 6.8.65 lab saw about 60 KB per DSE node per switch
  (stage 11 part A, the downtime's writes under the canary).

**The consequence.** `shouldHint`'s checks (A45 Q45.6 item 1; A45-v2 rows 11–13): check 3 compares the downtime with
`max_hint_window_in_ms`; check 4, only where `hint_window_persistent_enabled` exists and is true, compares the oldest
hint stored for the host. For a live upgraded node the downtime is `0` (A45-v2 row 20), so:
* 6.8.65+ and 6.9.23+: check 4 stops new hints about three hours after the oldest held hint, as runbook §3b said;
* 6.8.0–6.8.64 and 6.9.0–6.9.22: there is no check 4 (inferred, see the facts above); check 3 never fires for a live
  node, so DSE keeps writing a hint for every write that times out on an upgraded node for the whole mixed phase and
  holds them all (no limit per host, A45 Q45.6 item 4; files deleted only for hosts that left, A43 Q43.10.2). This is
  the Apache Cassandra 3.11 and 4.0 rule (the window from the downtime only); Apache added the persistent window in 4.1
  (CASSANDRA-14309, under 4.1-alpha1 in this tree's `CHANGES.txt`). The A46 review's §2 presumed this; it is now the
  case for those releases, as far as the setting's absence shows.

So "with those releases DSE hints every upgraded node for the whole mixed phase" holds in time, not in volume: the hints
directory of a DSE node grows with the writes it coordinates that time out on upgraded nodes, not with its whole write
rate. Small on a healthy cluster, unbounded if an upgraded node is overloaded, pauses or is slow to reach. The other
side: with no cut-off those writes are not lost, they are delivered at the holder's switch (decision 3l) within the
`gc_grace_seconds` bound of runbook §1 item 6; reads at `ONE` served by the upgraded node can miss them until then. On a
rollback, the DSE nodes then send the node all they held for it once it runs DSE again (the dispatch rule above; not
checked in the labs): after a long mixed phase, a large delivery. And runbook §4's caveat (the window counted from a
hint of the node's upgrade) applies to the persistent releases only: with the earlier ones the 3 h margin holds for the
DSE nodes' hints too.

### §2. The legacy TLS setting

No 6.8 tag names `enable_legacy_ssl_storage_port` (summary line two: `none`); from 6.9.7 on, 1 file names it and 5
name `ssl_storage_port`, in 6.9.0–6.9.6 0 and 3: the same counts as A46 Q46.2. So the "6.8" group of the
TLS rule (A46 review §1, restated table) is every 6.8 release and 6.9.0–6.9.6, by the settings their sources name; the
port code was read in 6.8.65 only. Nothing changes in the build (stage 12b chooses the port by release) or in the
runbook's configuration; §0's parenthesis now says "the other 6.8 releases" too.

### Verdicts

| Item | Verdict | Notes |
|---|---|---|
| Q47.1 form | **MET** | Rebuilt from the block: identical; checks `73`, `30`, `2`; every tag scanned. |
| Q47.1 hint window | **PLAUSIBLE (pasted), CONSISTENT WITH A46 AND THE 6.8.65 JAR** | 6.8.65–6.8.66, 6.9.23–6.9.26; absent before. 6.8.65's `2` matches the two classes of the jar that hold the name, `Config` and `DatabaseDescriptor`. §1. |
| Q47.1 legacy TLS setting | **PLAUSIBLE (pasted), CONSISTENT WITH A46 Q46.2** | 6.9.7+ only; no 6.8 release. §2. |

### Contradictions resolved and new

| # | Statements | Resolution |
|---|---|---|
| 21 (new) | Runbook §3b and §4 ("true by default in DSE 6.8 and 6.9") against A47 (only 6.8.65+ and 6.9.23+) | closed: the runbook gives the behaviour by release (follow-up 1) |
| 22 (new) | Stage notes and earlier wording "DSE holds hints for upgraded nodes" read as "DSE hints every write to them" | clarified (§1): DSE holds them because it never sends them (schema version); it writes them only while it sees the node down or on timeouts |
| A43-7 | A35 and the labs (thousands of pulls an hour) against A43 (three events) | unchanged: probably explained (A46 §3); Q44 step 2 confirms |
| 20 | A45-v2 row 7 against A45 Q45.4 item 1 | unchanged: open, LOW |

### Errata

Our documents (2026-10-07): runbook §3b and §4, the A45 review's §2 wording and the A46 review's follow-up 2 said "in
DSE 6.8 and 6.9" for the persistent window; stage 14's scale bullet bounded the held hints by three hours for every
release. Corrected or noted: the runbook; dated notes at the end of A45 §2, in A45 follow-ups 1 and 2, in A46 §1, §2,
its errata and follow-up 2; stages.md stages 12, 12b and 14.

### Follow-ups, by severity

First version (runbook, stage 12; owner decisions):
1. **MEDIUM (runbook)** — §3b "Expected load" and §4 "Time limit" by DSE release: the current text for 6.8.65+ and
   6.9.23+; for 6.8.0–6.8.64 and 6.9.0–6.9.22, hints for the whole mixed phase, the disk to watch on DSE nodes (`du`,
   `df`; DSE 6.9.26's nodetool has no `listpendinghints`), and the delivery after a rollback; "The procedure in brief"
   and the header follow. *Done (2026-10-07): runbook §3b "Expected load" and step 7, §4 "Time limit" and the end of
   the restore, "The procedure in brief", the header; also `hint_window_persistent_enabled: false` on DSE treated as
   a release without the window.*
2. **Owner decisions** — (a) a preflight warning (for example `HINT_WINDOW`) for the releases without the persistent
   window, telling the operator to watch the hints directories; not in the code, so not in the runbook; (b) whether
   to require, or only recommend, DSE 6.8.65+ or 6.9.23+ before the upgrade (a DSE patch upgrade, a rolling restart
   on DSE), given that 6.9 is preferred (decision 3k) and the labs ran 6.8.65 and 6.9.26 only. *Decided
   (2026-10-07, decision 3w): (b) the latest DSE 6.8 or 6.9 patch release is required, in the docs only (as of now
   6.8.66 or 6.9.26), so the earlier releases are out of scope; (a) dropped as unnecessary, no preflight check of the
   release either. The runbook's hint text now covers the persistent window only.*

Collector and lab:
3. **LOW (collector, next round)** — confirm §1's premise (no window without the setting) in the code: one paste
   counting, per tag, the files that name `getEarliestHintForHost` (expected: the same releases as the setting).
   *Dropped (2026-10-07, decision 3w): unnecessary, the releases without the setting are out of scope.*
4. **LOW (Q44 or later)** — a mixed phase on a release without the window is not validated in any lab (both labs run
   persistent releases); if follow-up 2(b) keeps those releases, a run on one of them with a slowed upgraded node
   shows the growth and the delivery after a rollback. *Dropped (2026-10-07, decision 3w): those releases are out of
   scope.*

To the first-version runbook (stage 12): follow-up 1 (done). To the owner, then stage 12b if decided: 2. To the
collector's next round: 3. To Q44 or a later lab round (stage 11): 4. *2026-10-07: 2 decided, 3 and 4 dropped (decision
3w).*

## A44 — lab round on DSE 6.9.26 with the stage 12b build: NodeSync, schema pulls, the flag drop, internode TLS (received 2026-10-07/08, reviewed 2026-10-08)

**Verdict: Q44 is answered in full (sections 0 to 7) and settles what it was asked for, with one new finding that
changes the runbook: a rollback with internode TLS on DSE 6.9 leaves the rolled-back node cut off from the other DSE
nodes until they are restarted (§6).** Build `05d24b6052` (the stage 12b merge into `dse-to-cc5-integration`, JDK
17.0.19, sha256 `c21d9df5…`, `0-build/01-commit.txt`, `05-sha256.txt`); lab `0644cca` for sections 0 to 5, `8009c3b`
for section 7 (after a failed first e2e with `d8c6531`, a lab bug, below). Answer commits: `4871c2fe5c` ("A44: section
0-build", 17:23 CEST on 2026-10-07) to `c4a5f16ebc` ("A44: section 6", 21:01 CEST), then `86ee445029`, `d8513e7e6b`
and `354f9b4e27` (c1, c2, c3, 09:40–09:50 CEST on 2026-10-08), `d76cdd8de9` ("A44: rack rollback evidence
(guidance)", 11:39 CEST), `33ad5cc610` (rack), `fdfe43167e` (dc) and `9c11a91677` ("A44: final (section 7)", 12:11
CEST). Reviewed against the committed captures (`collect/answers/captures/q44-6926/`). Rules: **met, with three
deviations, each covered by the owner's guidance in chat** (below): the swap turned off and on in section 0, the
`MEMORY LOW: stop` of sub-runs c1 to c3 (swap only) run through, and step 14's poll ending with `DN`, followed by the
guidance's G1 to G4 instead of a stop. The final check (`AGENTS.md`) finds no code in the collector's sentences. Three
statements of the answer are contradicted by its captures (Errata): the origin of the skip lines of step 3.6, the
window and the coordinators of the rollback's failed requests, and node 3 "seeing" the DSE nodes in the summary.

**The owner's guidance during the run (in chat, not in files; recorded here).**
* *Section 0 step 5, two tarballs.* `ant artifacts` on `05d24b6052` builds `dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz` and
  `db-all-5.0.7.0-SNAPSHOT-bin.tar.gz` (`0-build/04-tarball.txt`); Q44 expected one file. Guidance: use `dse-db-*`.
  The sha256 recorded is that file's (`c21d9df5…`, the same for the copy in `artifacts/`). Our questionnaire's error
  (Errata).
* *Host memory.* The rule was relaxed on 2026-10-07 (16384 MB available before the VMs, 2048 MB while they run;
  `cad86f0002`), then the swap check was dropped on 2026-10-08 (owner decision; `d32b2ca8ad`, Q44 "Host memory":
  "Swap is not checked"). Section 0 ran under the earlier rule ("swap used must be below 512 … Do not turn swap off and
  on"): the operator ran `swapoff -a && swapon -a` before the check (step 0.1), against that rule, with no VM running;
  harmless for the results, and the rule no longer exists. Sub-runs c1 to c3 printed `MEMORY LOW: stop` on swap alone
  (1757 to 3589 MB used; available memory 7415 to 8440 MB with the VMs, far above 2048) and went on, the swap rule
  waived in chat; rack and dc ran with the new rule.
* *Section 7, lab `8009c3b`.* With `d8c6531` the first e2e of step 2 failed on all three DSE nodes
  (`03-e2e-failed-d8c6531.txt`: the role's assertion that DSE's rendered `enable_legacy_ssl_storage_port` matches the
  unset variable): DSE 6.9.26 ships the key, set to `false`, in its own `cassandra.yaml`. Lab bug; `8009c3b` keeps the
  shipped value when the variable is unset, and Q44 was updated (`3805b0f12f`: `false` expected wherever `unset` was).
  c1 was run again from step 0.
* *Step 14, the rack rollback (G1 to G4).* The poll of step 14 ran its 120 iterations (08:11:51–08:46:30 UTC) with nodes
  1 and 2 showing node 3 `DN` throughout, a stop-and-report case. The owner's guidance: G1, evidence only (connections
  between nodes 1/2 and node 3, node 3's listening ports, `nodetool gossipinfo` of node 3 from nodes 1 and 2, the last
  40 log lines naming node 3), committed as `d76cdd8de9`; G2, restart DSE on node 1 ("Stopping a node") and poll until
  node 1 shows node 3 `UN`; G3, the same on node 2; G4, step 14's third block. The canary's failures are accepted as
  the documented result of this finding (owner).

### §1. Sections 0 to 3: the build, the fresh cluster, NodeSync and the full repair

* **Section 0.** Commit `05d24b6052` (2026-10-07T12:12:45+02:00, the stage 12b merge), `BUILD SUCCESSFUL` in 2 min 40
  s, one `tools/bin/dsepreflight` in the tarball. As expected, except the two tarballs (guidance above).
* **Section 1.** Fresh 6.9.26 cluster, `internode_compression all`, NodeSync service off at about 17:11 UTC
  (`m1-prepare`), counts verified. As expected.
* **Section 2 (report and continue, on purpose against runbook §1 item 6).** DSE accepts `nodesync = {'enabled':
  'false'}` on all 25 tables of its replicated keyspaces (`system_auth`, `system_distributed`, `system_traces`,
  `system_backups`, `dse_system`, `dse_leases`, `dse_insights`, `dse_perf`, `dse_security`, `solr_admin`) and keeps it
  across a rolling restart (`SAME` through nodes 1 and 3, `2-nodesync/08-diff-n*.txt`). `gc_grace_seconds = 864000`
  is accepted and kept on `dse_insights.insights_config` and `.tokens` (0 before) and `dse_perf.node_slow_log` (60
  before), and refused on `system_traces.events` and `.sessions` (`Unauthorized: Operation not allowed on distributed
  system keyspace system_traces`; they keep 0, `03-alter-dse.txt`, statements `<stdin>:30` and `:31`). The nine user
  tables take the flag off; the view `wide_by_v` has no `nodesync` map (`null`), as Q6.1 says of views in 6.8.66.
* **Section 3.** Preflight `READY` on each node and in the aggregate, warnings `AUTH_CONFIG_CHANGE` and `PROXY_GRANT`
  only, one schema version `b8e0da61`. The full repair (from 17:23:41 UTC) logged no skip line, and
  `parent_repair_history` lists, after that time, three `lab` rows with the nine tables and `wide_by_v`, and every
  keyspace of DSE whose tables had the flag turned off. The 18 skip lines in `skip-lines.txt` (17:07–17:08 UTC) come
  from the lab's own repairs of the authentication keyspaces at the e2e deployment of section 1 (role `dse_security`,
  `repair -full` per keyspace), when every table still had the flag on; the answer attributes them to section 2's
  rolling restart, which runs no repair (Errata).

**What this settles (runbook §1 item 6).** The user-table procedure works on 6.9.26 as written: flag off, full repair,
`parent_repair_history` at `ALL` shows every table and the view. For DSE's own tables, turning the flag off is accepted,
kept, and makes the full repair cover them; with Q6.4 (DSE writes the repair history at `ONE`) the runbook's read at
`ALL` is the right check. Whether the runbook should now tell operators to turn the flag off on DSE's own tables too
(instead of "leave them unchanged until F3"), and what to do with `system_traces` (its `gc_grace_seconds` cannot be
raised; its rows are traces), is an owner decision (follow-up 4).

### §2. Section 4: one hour of schema pulls (the A46 review's three steps)

Node 3 upgraded at 17:25:55 UTC; soak from 17:29:52 to 18:30:20 (60 min 28 s), node 3 in `DSE_6` throughout.
* **In the soak hour, no schema pull at all:** both DSE nodes log no request and no pull under any of the six headings
  (`4-node3/09-pulls-soak-n*.txt`), and node 3's `schema pull (answered with no schema)` stays at 6 from start to end
  (`06-`, `07-compatstatus-*.txt`). The 6 came between node 3's upgrade (17:25:55) and the start of the soak.
* **The whole logs** (`08-pulls-n*.txt`) have every request in the 17h hour, from both peers of each node: node 1, 3 + 3
  + 62 from node 2 and 4 + 4 + 62 from node 3 (`endpoint alive`, `endpoint joined`, `gossip schema version change`);
  node 2, 3 + 3 + 55 and 4 + 4 + 60. The script counts per hour, so these mix section 1's deployment (the
  repairs at 17:07), section 2's schema changes and rolling restart, and section 3's repairs (17:23) with node 3's
  upgrade (17:25:55); they cannot be attributed to the mixed phase. Section 5 (node 2 after its restart, 18h): 2/2/2
  from node 1 and 1/1/1 from node 3, at node 2's own start and node 1's upgrade.

**What this settles.** Contradiction A43-7 is closed: with stage 8's gossip fix there is no steady rate; pulls come
with starts, restarts and upgrades (the A46 review's §3 explanation, the full-state gossip answers of CASSANDRA-19983,
confirmed by its prediction "none in a steady hour"). The other half of the prediction ("nearly all `endpoint joined`
or `endpoint alive`") is neither confirmed nor refuted: the hourly counts include section 2's DDL. Runbook §3b
"Expected load" can replace the counts from builds before the fix (A46 follow-up 3): follow-up 2, done.

### §3. Section 5: a DSE restart seen from upgraded nodes, the flag drop, F3

* **Node 2 restarted** ("Stopping a node", every other seed of node 2 on HCD 2.0) at 18:35:26 UTC: node 2 shows itself
  `UN` at 18:36:24, nodes 1 and 3 show it `UN` at 18:36:45, 79 s after the restart command (which includes the 15 s
  wait and the drain) and 21 s after node 2 itself; no `Unable to gossip with any peers`; canary without failure. The
  runbook's "up to a few minutes (less than about four; not measured)" for this case (§3b step 6, from A42 §4) now has
  a measurement: about 20 s after the node reports itself `UN`. One run.
* **Flag drop** with lab `0644cca` (client port closed and 15 s before each drain): `failed=0`, three nodes in `NONE`,
  every canary gate GREEN, `resource-role-permissions-index.txt` without FAIL. **Zero refused requests**
  (`16-refused-count.txt`: 0 `coordinator_refused` events) and **zero failed requests** since the canary started
  (86865 writes and reads); the 7 `coordinator_unavailable` are `coordinator_down` events (3 for node 2: restart,
  upgrade, flag drop; 2 each for nodes 1 and 3). So with the client traffic taken off before each drain, no client
  request reached a closing port in this run (A42 had one `Server is shutting down` at the drain).
* **F3 with `system_distributed`**: `exit=0` on the three nodes, no error line (`13-repair-sd-n*.txt`).

**What this settles.** The runbook's "Stopping a node" and §5 F2/F3 as written ran on 6.9.26 with no refused and no
failed request: the header's "Not validated" items "the flag drop with client traffic taken off before each drain" and
"F3 as section 5 writes it (with `system_distributed`) on 6.9.26" move to "Validated" (one run each).

### §4. Section 6: the source questions (NodeSync and repair)

All answered in the form asked, with DSE file and line, except one `UNANSWERED` with where the collector looked. Not
checkable here (DSE 6.9.x and 6.8.66 only through the collector); consistent with the lab where the lab can show it.
* **Q6.1.** New tables get `'enabled': 'true'` in 6.8.65, 6.8.66 and 6.9.26 (`NodeSyncParams.defaultForNewTables`,
  unless the system property `dse.nodesync.disable_on_new_tables` is set); views do not (6.8.66: the view statement does
  not apply the table defaults). Consistent with section 2 (tables `true`, view `null`) and A42. Runbook §1 item 6
  applies to 6.8 clusters as written; nothing for views.
* **Q6.2.** A user validation repairs what it finds (through read repair), runs on a table whatever its flag, but not
  while the NodeSync service is stopped (`NodeSyncNotRunningException`); results in
  `system_distributed.nodesync_user_validations`. So it could stand in for the repair of DSE's tables only before item
  3 turns the service off; with section 2's result (the flag off and the full repair) it is not needed (follow-up 4).
* **Q6.3.** Per range, `system_distributed.nodesync_status` (`last_successful_validation`); no operator command found
  (`UNANSWERED`, the two tool directories listed); `deadline_target_sec`, default `max(gc_grace_seconds, 4 days)`. A
  CQL query on `nodesync_status` would serve the runbook (follow-up 6).
* **Q6.4.** `parent_repair_history` and `repair_history` are written at `ONE` (`processSilentBlocking`). The runbook
  reads them at `ALL`: right.

### §5. Section 7: internode TLS, sub-runs c1, c2, c3, rack and dc

Expected (A46 review, the dated note of §1; stages.md stage 11, update of 2026-10-07): with the stage 12b build every
configuration works in both directions; DSE dials node 3's `ssl_storage_port`, node 3 dials DSE 6.9.26's
`storage_port`; the INFO line exactly when ours is `false`. Each sub-run upgraded **one** node (node 3) of a fresh
three-node cluster; none ran a second upgrade or the flag drop with TLS.

| Sub-run | Settings (DSE's / ours) | Node 3 listens | DSE listens | Connections (node 3's Report line) | INFO | All `UN` | Canary | Node 3 connection errors | Verdict |
|---|---|---|---|---|---|---|---|---|---|
| c1 `all` | `false` (shipped) / `false` | 7000, 7001 | 7000 | from .11, .12 on 7001; to .11, .12 on 7000 | present | yes | 0 / 0 / 0 | 0 | **CONFIRMED** (the runbook's configuration) |
| c2 `all` | `false` (shipped, left as is) / `true` | 7000, 7001 | 7000 | the same | absent | yes | 0 / 0 / 0 | 0 | **CONFIRMED** |
| c3 `all` | `true` / `true` | 7000, 7001 | 7000, 7001 | the same: node 3 still dials DSE's 7000 | absent | yes | 0 / 0 / 0 | 6 lines = 2 refused connects to .11:7000 (07:44:47) and .12:7000 (07:46:42), the DSE restarts of c3 | **CONFIRMED** |
| rack | `false` / `false` | 7000, 7001 | 7000 | as c1 (every pair crosses racks) | present `(rack)` | yes | 0 / 0 / 0 | 0 | **CONFIRMED** |
| rack, after the rollback | node 3 back on DSE | 7000 | 7000 | none between .11/.12 and .13 (G1) | n/a | **no**, until G2 and G3 | 32948 / 32948 / 0 | n/a | **FINDING** (§6) |
| dc | `false` / `false` | 7000, 7001 | 7000 | none on 7001; to .11, .12 on 7000 (plain: one data center) | present `(dc)` | yes | 0 / 0 / 0 | 0 | **CONFIRMED** |

Facts these add to the A45/A46 reading: DSE 6.9.26 accepts TLS on `storage_port` with `rack` too (read for `all`
only before); DSE starts and works with `enable_legacy_ssl_storage_port: true` written on running nodes (c3: DSE nodes
rewritten and restarted one at a time; in c2 the DSE nodes kept the shipped `false` and only node 3 restarted,
`18-apply-c2.txt`); our outbound port by release holds with ours `true` (c3: node 3 dials DSE 6.9.26's 7000 although
DSE now also listens on 7001). The preflight's `INTERNODE_TLS` text is as expected (step 7.4).
Node 3 logs the upstream WARN `Setting require_client_auth is incompatible with 'rack' and 'dc' internode_encryption
values …` 4 times at its start in both rack and dc (`require_client_auth: true` carried from DSE): HCD 2.0's own
security warning (a peer can claim the same rack or data center and skip the client certificate check); the runbook
does not mention it (follow-up 5). DSE logs every connection attempt at INFO (`Creating SSL handler for <x>`).
On DSE 6.8.65 our lab ran `all` with both settings of ours, green (stage 11, update of 2026-10-07); `rack` and `dc`
were not run on 6.8.

### §6. The rollback with internode TLS (step 14 and G1 to G4)

**Timeline** (UTC, 2026-10-08; `7-tls/`, `lab-rack/`):

| When | Event | Evidence |
|---|---|---|
| 08:04:54 / 08:05:24–08:07:40 | node 3 upgraded under the canary, gates GREEN | `39-t0-rack.txt`, `lab-rack/canary-events.jsonl` |
| 08:09:58 | rollback starts (`rollback-node.yml`: client port off, hints delivered, drain, stop, restore of `system` and `system_schema`, DSE's configuration back, DSE started) | `48-rollback-start.txt`, `49-rollback-n3.txt` (`failed=0`) |
| 08:10:57 | DSE's new gossip generation on node 3 (1791447057) | `49d-gossip-n*-about-n3.txt` |
| 08:11:35 | node 3 accepts clients again; from the first request on, every request it coordinates fails: `Unavailable … Cannot achieve consistency level QUORUM … 'required_replicas': 2, 'alive_replicas': 1` | `canary-events.jsonl` (996 write and 997 read failures logged to 08:14:27, all node 3, all this error; the log then stops at its 2000-event cap, 63908 events dropped) |
| 08:11:51–08:46:30 | poll: nodes 1 and 2 show node 3 `DN` in all 120 lines; node 3 shows itself `UN` | `49b-un-poll.txt` |
| 09:12–09:14 | nodes 1 and 2 dial `192.168.57.13:7001` (INFO `Creating SSL handler for 192.168.57.13:7001`, every line of node 1's last 200, 171 of node 2's) | `49-fail-n1-log.txt`, `49-fail-n2-log.txt` |
| ≈09:39 (G1) | no TCP connection between node 1 or 2 and node 3, in either direction; node 3 listens on 7000 only; nodes 1 and 2 hold node 3 with `generation 1791447057`, `heartbeat:0`, `STATUS:8:hibernate,true`, `NET_VERSION:3:1536`, `RELEASE_VERSION 4.0.0.6926`, no `TOKENS`; their logs repeat `Creating SSL handler for 192.168.57.13:7001` (INFO, 0.1 to 1.9 s apart) and nothing else about node 3. *2026-10-09 (A50): "in either direction" doubtful: in A50 the rolled-back node kept one connection to each DSE node's 7000; G1 most likely listed only connections to node 3's ports (inferred).* | `49c-conn-n12.txt`, `49d-*`, `49e-*` |
| 09:40:04 → 09:41:21 (G2) | DSE restarted on node 1; node 1 shows node 3 `UN` 77 s later; node 2 still `DN` (8 s observed before G3) | `49f-`, `49g-*.txt` |
| 09:41:29 → 09:42:33 (G3) | DSE restarted on node 2; all three show node 3 `UN` 64 s later | `49h-`, `49i-*.txt` |
| 09:43:57 (G4) | canary: 32948 write and 32948 read failures, 0 wrong reads: **32502 each coordinated by node 3** (it coordinated 1999 writes without failure over the whole run: 805 while it ran HCD 2.0, the rest before the upgrade and after G2/G3), **446 each by node 2**, 0 by node 1; TLS check: every node `UN`, DSE listening on 7000; no WARN or ERROR of nodes 1 and 2 names node 3 after 08:09:58; m1-logs `handshake_errors=0` | `53-canary-rollback.txt`, `50-`, `51-`, `lab-rack/logs-rollback/` |

**Established (by the captures).**
1. In the mixed phase the DSE nodes dialed node 3 on its `ssl_storage_port` (7001) (rack and c1 Report lines), so they
   held for it a messaging version below `DSE_697`, as A45 Q45.2 row (b) says (11; 12 is below `DSE_697` too). Our code
   gives them two: the handshake at the dialect, 11 (`DseCompat.DSE_DIALECT`), and the gossiped `NET_VERSION` 12
   (`DseCompat.NET_VERSION_PUBLISHED = MessagingService.VERSION_40`, `VersionedValue.networkVersion`), both below 256.
2. After the rollback, node 3 runs DSE 6.9.26 with `enable_legacy_ssl_storage_port: false` (the shipped value) and
   listens on 7000 only. Nodes 1 and 2 showed node 3 `DN` from the first poll at 08:11:51 (`49b`) until their restarts
   (node 1 at 09:41:04, node 2 at 09:41:21, the last `DN` lines, `49g`), and were seen dialing 7001 at 09:12–09:14
   (`49-fail-*`) and around 09:39 (`49e-*`); no capture holds their logs of 08:10–09:12. At 09:39 `49c-conn-n12.txt`
   lists no connection of node 1 or node 2 with node 3; the G1 command, run by hand, is not in the captures, so that it
   matched connections in either direction is assumed (the lab's own check after G3, from node 3,
   `lab-rack/rollback/tls-dse-node-3.lab.txt`, lists both directions). *2026-10-09 (A50): doubtful: in A50 the
   rolled-back node kept one connection to each DSE node's 7000 the whole time (A50 §2 fact 4).*
3. Nodes 1 and 2 had received some of node 3's new state (its DSE generation, `NET_VERSION` 1536, its DSE release and
   ports) but at heartbeat 0 with `STATUS hibernate,true` and no `TOKENS`, and nothing newer by 09:39.
4. 1536 is `DSE_697`'s own handshake version (`6 << 8`, A01), not a version below it: gossip carried the right
   version to nodes 1 and 2, and they still dialed 7001.
5. Node 3 counted only itself alive among the replicas (`alive_replicas: 1` with replication factor 3), so it did not
   see nodes 1 and 2 up either: the summary row of the answer ("every node `UN` … yes (after G2+G3)") is right, but
   nothing shows that node 3 saw nodes 1 and 2 `UN` before G2.
6. A restart of a DSE node ends it for that node only: node 1 at G2, node 2 at G3, each in 64 to 77 s.
7. Without TLS the rollbacks did not show it (A42 §4, M5 on 6.9.26; our 6.8.65 lab's M5): this needs an encrypted pair.

**Inferred (the most likely mechanism; to confirm, Q48 below).** Read against the lineage of DSE's messaging and
gossip (Apache trunk `f7431b4328`, the Apache 4.0 development code A45 §1 names) and A45 Q45.2; DSE's own code for these
steps has not been read. *2026-10-20 (A59 Q59.4, Q59.5 row 1): the first bullet below is confirmed in DSE 6.9.26's
code, with two exceptions: `markDead` convicts nothing itself, it notifies the `onDead` listeners, and
`StorageService.onDead` calls `MessagingService.convict`, which drops the pool; and the version stays 12, not "11 from
an earlier handshake", as `onRestart` overwrites an earlier handshake's value.* The steps:
* *The stored version is written from the old state, and the new one is ignored.* When a node learns a peer's new
  generation, `Gossiper.handleMajorStateChange` stores the new state, then calls `onRestart` with the **previous**
  state, and `StorageService.onRestart` stores the `NET_VERSION` of that state (`StorageService.java:3047-3058`): for
  node 3 that is HCD 2.0's 12. Then, the new `STATUS` being `hibernate`, a dead state (`Gossiper.DEAD_STATES`), it marks
  the node down (`markDead`, which convicts it: `onDead`, its connection pool dropped) instead of up; then `onJoin`
  passes each new state to `StorageService.onChange`, which ignores every state but `STATUS` of an endpoint in a dead
  state (`StorageService.java:2103-2107`): `updateNetVersion` never sees 1536. So the version stored for node 3 stays
  12 (or 11 from an earlier handshake), below `DSE_697`, whatever node 3 gossips (fact 3).
* *The port follows.* The next message to node 3 creates a pool, whose TLS port comes from the stored version
  (`portFor`, A45 Q45.2 row (b)): 7001, refused; DSE does not fall back to `storage_port` and retries on the same port
  after a backoff (A45 Q45.2 item 4, DSE's own source, which matches the lineage). An existing connection changes its
  port only when the stored version falls below the version it was opened with
  (`OutboundMessagingConnection.maybeUpdateConnectionId`), never back up, and a pool is created again only after a
  conviction or removal of the peer or at the node's own restart (versions and pools are in memory). So even a later
  `DSE_697` written by node 3's inbound handshake, one of the three writers of A45 Q45.2 item 3, would not move it back
  to 7000. *2026-10-09 (A50): DSE also resets a pool after 11 failed echo attempts (WARN `Resetting connection pool to
  <x>, too many failed echo attempts: 11`); after such resets on both sides, node 2 dialed node 3's 7000 0.39 s after
  node 3's new inbound connection, so a handshake can move the port back up once a pool is made again (A50 §2, inferred
  from the timing).*
* *Nothing breaks the loop.* A gossip exchange needs a message each way, and each side answers over its own outbound
  connection (A45 §1): nodes 1 and 2 cannot reach 7001, so node 3's later states (heartbeat, `NORMAL`, `TOKENS`) never
  reach them, `hibernate` stays, node 3 stays down for them, and node 3 hears from nobody (fact 5). The A45 review's §1
  had foreseen this shape for a refused direction ("no gossip exchange completes … each side then shows the other
  `DN`"). *2026-10-08 (A48): A48 suggests that a node that reaches the rolled-back node breaks the loop: with node 1 on
  HCD 2.0 at the rollback, the DSE node 2 saw node 3 `UN` at the first check and dialed it on 7000 afterwards, without a
  restart (one run; the mechanism inferred, A48 §3).* *2026-10-09 (A50): seen in the logs: node 3 applied no gossip
  state of the DSE nodes for about 9.5 minutes (that it received no heartbeat from them is inferred from its failure
  detector's WARN), and after node 1's restart node 2 got node 3's `NORMAL` state, most likely from node 1, and showed
  node 3 `UN` about two minutes later, without a restart (A50 §2 facts 3 and 5).*
* *Why a restart ends it.* After its restart a DSE node has no stored version for node 3, assumes its own (`DSE_697`,
  A45 Q45.2 row (a), established), dials 7000, where DSE 6.9.26 accepts TLS (A45 Q45.3 item 2 and this round's rack
  run), and the exchange completes.
* *Why the rollback without TLS was fine.* Without encryption `portFor` returns `storage_port` whatever the version
  (A45 Q45.2 row (e)).

**Open: two facts the chain does not explain.** (1) Node 3, a freshly started DSE with no version stored for nodes 1
and 2, should dial them on `storage_port`, where DSE 6.9.26 accepts TLS, so its outbound connections to them should
exist; at 09:39 there were none (fact 2, if the G1 command matched both directions). Either node 3 stopped dialing peers
it saw down, or it dialed another port, or its connections were closed; the captures do not say. (2) Nodes 1 and 2
received node 3's first state (fact 3), so at least one transfer from node 3 succeeded, while "nothing breaks the loop"
says no exchange completes. One sequence consistent with the lineage, a doubt only: node 3 connects to node 1 on 7000;
node 1's inbound handshake stores 1536 (A45 Q45.2 item 3); a pool node 1 creates then uses 7000 and one exchange
completes, carrying node 3's first state; its arrival runs `onRestart` with HCD 2.0's previous state (stored version
back to 12) and `markDead` (`hibernate`), which drops the pool; the next pool uses 7001, and from then on the loop
holds. Q48.5 and Q48.6 ask for the DSE side. *2026-10-09 (A50): both answered as far as the captures go (A50 §2 facts 2
and 4): (1) for A50, the rolled-back node's own connections to the DSE nodes' 7000 stayed up; for A44 most likely a
capture gap (its G1 command, not captured, probably listed only connections to node 3's ports; inferred); (2) the
observable steps of the sequence above happened in that order: one 7000 dial by each DSE node 1 s after node 3's inbound
handshake, node 3's first state applied 2 s later, then 7001 from 3 ms (node 2) and 8 ms (node 1) after it; the versions
behind them remain inferred.*

**`hibernate`: where it can come from, and whether it matters.** Not from HCD 2.0 or the lab: the state carries DSE's
generation of 08:10:57, DSE's release and `DSE_GOSSIP_STATE` (`dse_version 6.9.26`); the rollback restores
`system` from the pre-upgrade snapshot and starts DSE normally (no replace address, no `join_ring` option in
`rollback-node.yml`). In the Apache lineage a node announces `hibernate,true` only when it starts with
`join_ring=false` or replaces another node, and then with its `TOKENS` (`StorageService.java:721-722`, `:831-832` at
`f7431b4328`); a state with `hibernate`, no `TOKENS` and heartbeat 0 looks like a DSE node's state at the very start of
its gossip, before it announces `NORMAL`, which suggests that DSE 6.9.26 announces `hibernate` at every start until it
has joined (inferred, not read; Q48.3). How nodes 1 and 2 received that first state is open (above). *2026-10-09 (A50):
the first state reached the DSE nodes inside node 3's gossip-settle window, and a restarted DSE node was seen the same
way, down at its new generation and `NORMAL` once its gossip settled (A50 §2; still not read in DSE's code); how they
received it is answered (above).* It matters as a link of the chain, not as its cause: as a dead state it keeps node 3
down on nodes 1 and 2 and, in the lineage, keeps the `NET_VERSION` 1536 from being stored; the cause is the port (7001
refused), chosen from the version stored from HCD 2.0's state. With DSE's `enable_legacy_ssl_storage_port: true` the
rolled-back node listens on 7001, the exchange completes and the later states replace it (expected, not run; which
version that reconnection settles at, after the stored 12, is Q48.7, and a lab rollback with the setting, follow-up 8,
decides it). *2026-10-08 (A48 §1, §4): run; every node saw the rolled-back node `UN` 22 s after the rollback's end, with
no failed request; afterwards the DSE nodes and the rolled-back node connected to each other mostly on
`ssl_storage_port`, which fits a reconnection at the stored version (Q48.3.1 rows 1 and 2).*

**Consequences.** On DSE 6.9.7+ (6.9.26, the required release) with internode TLS for a pair (`all`; `rack` across
racks; `dc` across data centers), a rolled-back node is seen `DN` by every DSE node that dialed it while it ran HCD
2.0, until each of them restarts; it serves no request at `QUORUM` that needs another replica, and nothing in the DSE
nodes' WARN or ERROR lines says why. Restarting the DSE nodes one at a time ends it; meanwhile the requests coordinated
by a DSE node that still sees the rolled-back node `DN` fail for the ranges where it and the restarted node are both
replicas (the 446 failures of node 2 fit node 1's restart at G2, when node 2 saw two of the three replicas down;
inferred, the events of that time were dropped). Upgraded nodes are expected to reach the rolled-back node: they dial
DSE 6.9.26 on `storage_port` by release (not run: no other node was upgraded at the rollback; *2026-10-08: confirmed
by A48 section 2, where the DSE node 2 also saw the rolled-back node `UN` without a restart; A48 suggests that "every
DSE node that dialed it … until each of them restarts" holds only when no other node reaches the rolled-back node,
A48 §3*). DSE 6.8 always listens with TLS on `ssl_storage_port` (A46 §1, 6.8.65 jar), so a rolled-back 6.8 node is
reachable (expected, not run). *2026-10-09 (A50): with the same condition the symptom came again; after one DSE node's
restart the other recovered without a restart about two minutes later, so "until each of them restarts" is "until one of
them restarts"; the failures while it restarted fell in the 52 s when the other DSE node held both down (A50 §2 facts 5
and 6).* Options put to the owner: (a) a code workaround in HCD 2.0 (for example a distinctive gossiped version that
makes DSE reconnect at the rollback); (b) DSE's `enable_legacy_ssl_storage_port: true` on every DSE node before the
first upgrade (a rolling restart: c3 ran with it); (c) after a rollback without (b), restart the other DSE nodes one at
a time. *Decided (2026-10-08, decision 3ab): (b) and (c) in the runbook, (a) rejected. The runbook's (c) also takes the
client traffic off the rolled-back node (its client port kept closed from its start, or `nodetool disablebinary`) until
every node sees it `UN`, an addition proposed to the owner with the options.*

### Verdicts

| Item | Verdict | Notes |
|---|---|---|
| Section 0 | **AS EXPECTED, ONE DEVIATION** | Build `05d24b6052`, sha256 `c21d9df5…`; two tarballs (guidance: `dse-db-*`); swap off and on before step 1 (rule since dropped). |
| Section 1 | **AS EXPECTED** | NodeSync off ≈17:11 UTC. |
| Section 2 | **RESULT (report and continue)** | 25/25 `nodesync` ALTERs on DSE's tables accepted and kept; `gc_grace_seconds` refused on `system_traces` only; view flag `null`. §1. |
| Section 3 | **AS EXPECTED** | READY ×3 and aggregate; repair covered every `lab` table, the view and DSE's keyspaces; skip lines from section 1 (Errata). §1. |
| Section 4 | **AS EXPECTED; SETTLES A43-7** | No pull in the soak hour; 6 answered empty, all at node 3's start; whole-log hour counts mixed with section 2's DDL. §2. |
| Section 5 steps 2–5 | **AS EXPECTED** | Restarted DSE node `UN` everywhere 79 s after the command, 21 s after itself. §3. |
| Section 5 steps 6–10 | **AS EXPECTED** | Flag drop: 0 refused, 0 failed; F3 with `system_distributed` exit 0. §3. |
| Section 6 Q6.1–Q6.4 | **PLAUSIBLE (DSE source not here), CONSISTENT WITH THE LAB** | One `UNANSWERED` (Q6.3 item 2) with where it looked. §4. |
| Section 7 c1, c2, c3 | **CONFIRMED** | As the A46 restated table; c3's 6 lines are the two DSE restarts. §5. |
| Section 7 rack (steps 10–13) | **CONFIRMED** | DSE accepts TLS on `storage_port` with `rack`; WARN `require_client_auth` ×4. §5. |
| Section 7 rack, step 14 | **FINDING** | Nodes 1, 2 see node 3 `DN` from 08:11:51 until their restarts (09:40–09:42), which alone end it; 32948 failed requests (32502 via node 3, 446 via node 2). §6, decision 3ab. *2026-10-08: not seen in A48 with another node upgraded at the rollback; condition inferred, A48 §3.* *2026-10-09: seen again in A50 with the same condition: a condition, not chance (A50 §2).* |
| Section 7 dc | **CONFIRMED** | Plain on 7000 both ways, TLS-only socket open, INFO `(dc)`. §5. |

### Contradictions resolved and new

| # | Statements | Resolution |
|---|---|---|
| A43-7 | A35 and the labs (thousands of pulls an hour) against A43 (three events) | closed: none in a steady hour with stage 8's fix (§2) |
| 23 (new) | Q44 step 14 ("nodes 1 and 2 … may first dial its `ssl_storage_port` … failed connections right after its start") and the A46 review (a rollback expected to work) against the lab (`DN` for good) | the port is not chosen again for an existing connection, and the `hibernate` state blocks the exchange (§6, inferred; Q48); partly open (§6 "Open"; Q48.5, Q48.6); *update (2026-10-08):* Q48 asks only the proposed questions 7 and 4 (as its 3.1 and 3.2); 1, 2, 3, 5 and 6 explain the mechanism without changing the runbook and are not asked, so this stays partly open; *A48 (2026-10-08):* see the A48 table, row 23; *A50 (2026-10-09):* see the A50 table, row 23 |
| 24 (new) | A44 G4 ("failures … during the ~35-minute window") against the captures | the window is node 3's whole time on DSE before G2/G3, 08:11:35 to about 09:42 (≈90 min); 446 of the failures are node 2's (Errata) |
| 20 | A45-v2 row 7 against A45 Q45.4 item 1 | unchanged: open, LOW |

### Errata

The answer:
* Step 3.6: the skip lines come from the e2e deployment's repairs of the authentication keyspaces (section 1,
  17:07–17:08 UTC), not from section 2's rolling restart. No conclusion changes: the section 3 repair has none.
* Step 14 / G4: the failures span node 3's time on DSE until G2 and G3 (about 90 minutes), not "the ~35-minute window"
  of the poll; 32502 coordinated by node 3, 446 by node 2. The rack evidence of G1 is at ≈09:39, 88 minutes after DSE's
  start, which the answer does not say.
* Step 14's warnings: the step asked for the lines after the rollback's start; there are none on either node (the two
  of node 1, at 08:02, are before it). Not asked, recorded: with the NodeSync service off (`m1-prepare`), node 1 logged
  at 08:02:47 and 08:02:57 two WARN that node 3 "had a problem cancelling the incremental validation" of `lab.types_all`
  and `lab.scratch` (follow-up 7). *2026-10-08 (A48 §4): that the service was already off at 08:02 is not shown (the
  `m1-prepare` capture has no times); the forced shutdown of node 1's service fits Q48.3.2 better.*
* Summary table, "rack after rollback": "every node `UN` … yes (after G2+G3)" is right; G1 to G3 also show that node 3
  saw neither DSE node up before (`alive_replicas: 1`).

Our documents (2026-10-08):
* Q44 section 0 step 5 expected one tarball; the build writes two (guidance: `dse-db-*`).
* Q44 step 14 and the A46 review's dated note of §1 expected the rollback with TLS to work, the DSE nodes' first dials
  to 7001 being transient; stages.md (stage 11, update of 2026-10-07) did too. Corrected by §6 and decision 3ab.
* Q44's step 14 text says the restored DSE has the setting "unset": it has DSE's shipped `false` (the update of
  2026-10-08 covers the other steps). Same port model.

### Follow-ups, by severity

Runbook (done with this review, decision 3ab):
1. **HIGH (runbook)** — §6: (b) as a strongly recommended step of §1 for internode TLS on DSE 6.9; (c) in §4 with
   the rolled-back node's client port closed until every node sees it `UN`; the symptom in §6; the header,
   "The procedure in brief", §0, §3b step 3 and appendix A.11 to match. *Done (2026-10-08).*
2. **MEDIUM (runbook)** — the header's validated rows: internode TLS in one data center (6.9.26: `all` in three
   configurations, `rack`, `dc`, one node upgraded; 6.8.65: `all`, our lab), with the rollback caveat; the flag drop
   with client traffic off and F3 with `system_distributed` on 6.9.26 (§3); §3b step 6's measurement; §3b "Expected
   load" with §2's counts; the "follow-up Q44" notes of "Stopping a node", §1 item 6 and §5 F2 replaced by the facts
   of §1, §3 and §4 (the rule for DSE's own tables unchanged, follow-up 4). *Done (2026-10-08).*

Code (next code round, stage 12b's preflight):
3. **MEDIUM (preflight)** — `INTERNODE_TLS` (`NodeInspector`, `dse-to-cc5-integration`): its message says internode
   TLS "is not validated in the lab in this version" and its remedy "change nothing on DSE (its
   enable_legacy_ssl_storage_port, false, may stay)". New text: validated in one data center (runbook section 0); on
   DSE 6.9.7+, set `enable_legacy_ssl_storage_port: true` on every DSE node with a rolling restart before the first
   upgrade, so that a node rolled back to DSE is reachable (runbook section 1, decision 3ab); HCD 2.0's settings
   unchanged. The test strings of `DsePreflightTest` follow. *2026-10-08 (decision 3ad): the setting is now required;
   the same code round adds the check of it (a blocking finding or a stronger warning naming decision 3ad, the owner
   decides which).* *Done (2026-10-08, decision 3am, "A blocking finding"): both texts replaced, and `INTERNODE_TLS`
   blocks on DSE 6.9.7+ with internode encryption when DSE's `enable_legacy_ssl_storage_port` is not set to a value DSE
   reads as true (`false`, empty, absent, or anything else) (stage 12b, `dse-to-cc5-s12b-preflight`); the runbook's
   check by hand stays as a cross-check.*

Owner decisions and later rounds:
4. **Owner decision (runbook §1 item 6)** — §1: DSE accepts and keeps the flag off on its own tables, and the full
   repair then covers them: should the runbook turn it off on DSE's tables too (with the deadline from the repair),
   instead of "leave them unchanged until F3"? `system_traces` keeps `gc_grace_seconds` 0 either way.
5. **LOW (runbook)** — §5: the `require_client_auth` WARN with `rack` and `dc` in §3b step 4's expected lines, with what
   it means (upstream; `all` avoids it). *Done (2026-10-08).*
6. **LOW (runbook)** — Q6.3: a CQL query on `system_distributed.nodesync_status` to see how far NodeSync was behind
   before the service is turned off (§1 item 3).
7. **LOW (collector, Q48)** — the NodeSync WARN with the service off (Errata): whether DSE's incremental NodeSync
   maintenance runs while the service is stopped. *Answered (A48 Q48.3.2): no, nor for a table whose flag is off; the
   two WARNs more likely came from the forced shutdown of the service in `m1-prepare` (A48 §4). Closed.*
8. **LOW (lab, stage 14)** — a rollback with TLS and DSE's legacy port `true` (decision 3ab (b)), and a rollback with
   TLS while another node stays upgraded (the upgraded node's view of the rolled-back node); TLS with two or more
   upgraded nodes and the flag drop. *2026-10-08: the two rollbacks and TLS with two upgraded nodes ran in A48 (§1,
   §2); TLS through the flag drop and with more than two upgraded nodes remain.*

### Q48: proposed questions (simple form, for a later round)

Rules as in Q46 (read, do not infer; file and line; no DSE code; log texts with `<x>`). For DSE 6.9.26:
1. **The port of an existing connection.** One table: when the version stored for a peer changes after a connection to
   it was opened, does DSE move that connection to the other port (a) when the version goes down, (b) when it goes up?
   Where is the port chosen for a connection (file:line), and when is a peer's connection pool created again (list the
   callers that close and drop it)?
2. **The gossiped version.** (a) When DSE learns a peer's new generation (the peer restarted), which `NET_VERSION`
   does it store for the peer: the one of the peer's previous state, of the new state, or both in turn (file:line of
   each write)? (b) Does DSE store the version from a peer's `NET_VERSION` while that peer's `STATUS` is `hibernate`
   or another dead state (yes/no, file:line of the check)? (c) Which `MessagingVersion` does the gossiped value `1536`
   give, and does `portFor` compare that value with `DSE_697` (yes/no, file:line)?
3. **`hibernate` at a start.** Every place DSE's own node puts `hibernate` in its `STATUS`, with the condition, and
   whether a normal restart of a node that has joined before (no replace address, `join_ring` not set) announces it
   before `NORMAL` (yes/no, file:line).
4. **The NodeSync WARN.** The text of "Node <x> had a problem cancelling the incremental validation of range <x> of
   <x>", its file:line, and whether that code runs while the NodeSync service is not running (yes/no, file:line).
5. **Connections to a peer seen down.** Does DSE keep an outbound connection open, or keep reconnecting, to a peer
   (a seed) it sees down, and does it send that peer gossip `SYN` messages (yes/no each, file:line)? Does it close
   its connections to a peer it convicts?
6. **Which path carries a peer's state.** Which gossip messages carry endpoint states, and over whose outbound
   connection each travels (sender's or receiver's), so that a node can learn a peer's state while its own outbound
   connection to that peer is refused (file:line of each send)?
7. **The version of a reconnection.** When DSE reconnects to a peer whose stored version is 12 and the peer, a DSE
   6.9.26 node, answers on `ssl_storage_port`, which version does the connection settle at, and what does DSE store
   for the peer afterwards (file:line)?

## A48 — two rollbacks with internode TLS on DSE 6.9.26 (received and reviewed 2026-10-08)

**Verdict: Q48 is answered in full (sections 1 to 3). Section 1 validates option (b) of decision 3ab: with DSE's
`enable_legacy_ssl_storage_port: true` on every DSE node and HCD 2.0's `legacy_ssl_storage_port_enabled: false`, every
node saw the rolled-back node `UN` at the first check, with no failed request. Section 2 contradicts what Q48 expected
from A44: without (b), and with node 1 still on HCD 2.0, the DSE node 2 saw the rolled-back node 3 `UN` at the first
check, 30 s after the end of the lab's rollback, without a restart.** Of the candidates compared with A44's rack
rollback, one differs with a plausible bearing on gossip: an upgraded node at the rollback; the mechanism behind the
difference is inferred and partly open (§3). Build `05d24b6052` (sha256 `c21d9df5…`, step 1.1), lab `8009c3b` (steps
1.1 and 2.1), the same as A44 section 7. Answer commits: `5c4567428f` ("A48: section 1", 17:07 CEST), `a1ed536437`
("A48: section 2", 17:52), `5fc9fa57d6` ("A48: section 3", 17:52) and `1f99503daf` ("A48: final", 17:53). Reviewed
against the committed captures (`collect/answers/captures/q48-6926/`). Rules: **not met in two respects**, neither
changing a result: (1) Q48 asks, for every step, its UTC time and "as expected" or what differed; the answer gives one
date per section ("Steps run: 2026-10-08 (UTC)") and the times of the commands that write one, so some times below
are read from the captures or estimated ("about 15:34:50"); (2) a DSE call expression in a collector's sentence
(Q48.3.1 row 4, the call that stores the version, with its arguments), where the rule allows no DSE code (row 1's
version notations are borderline). The two deviations handled as (report and continue) are written up as asked: step
2.7's last line with `node2-sees=UN` (then T2 skipped, as step 9 says), and step 2.11's `m1-logs` failing on
`handshake_errors=1` on the DSE node 3 alone, with its `logs-…` file pasted. Section 3's log texts use `<x>`. Four
statements of the answer differ from its captures (Errata).

### §1. Section 1: a rollback with DSE's legacy TLS port on (option (b))

* **Steps 1–4.** Fresh `rack` cluster; DSE's setting `true` written on the three DSE nodes, each `restarted (settings
  changed); sees every node UN`; check c0: every DSE node listening on `[7000, 7001]`, three `UN`. At c0 (14:57:27 UTC)
  the DSE nodes are connected with each other on `storage_port` only (`lab/c0/tls-dse-node-1.lab.txt`: no peer port
  7001). As expected.
* **Steps 5–6.** Node 3 upgraded with HCD 2.0's `false` (the carried line as expected, DSE's `true` not carried); c1:
  node 3 `connected from 192.168.57.11 192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000`, INFO line
  present; `compatstatus` both DSE peers at `11 (pre-4.0 dialect)`; canary mark after a RED made only of node 3's
  upgrade (`coordinator_unavailable=1`, no failure). As expected: **first run of the runbook's TLS configuration with
  DSE's setting `true` and ours `false`**.
* **Step 7, the rollback.** 15:02:45 → 15:04:30 UTC (`failed=0`); node 3 listens on 7000 and 7001; the first poll line,
  15:04:52, is `node1-sees=UN node2-sees=UN node3-sees=UN`, 22 s after the playbook's end (it ends once the node shows
  itself `UN` and the schema agrees). As expected.
* **Step 8.** Nodes 1 and 2 connected to node 3's 7001 (three connections each, `10-n3-inbound.txt`), as the review
  expected. The check at 15:05:18 (`lab/rollback/tls-dse-node-*.lab.txt`) adds what the answer does not say: node 3,
  freshly started on DSE, dials nodes 1 and 2 on 7000 (one connection each) **and on 7001** (two each). Every node `UN`
  in every view; verify passes; canary since the mark: 3529 writes and as many reads, **zero failures**, one
  `coordinator_unavailable` (node 3's rollback). Node 3 coordinated 662 writes in that window, none failed: on HCD 2.0
  from the mark (15:02:10) to 15:02:52, then on DSE from 15:04:23 (`lab/canary-events.jsonl`, `coordinator_up`),
  before the first poll. `m1-logs` `failed=0`, `handshake_errors=0` on the three nodes. As expected.

**What this settles.** Option (b) works as the runbook says, in one run: a rolled-back node is reachable at once, no
restart, no failed request. The ports tell more: with (b) the DSE nodes talked to each other on `storage_port` before
the upgrade, and after the rollback they and the rolled-back node connect to each other mostly on `ssl_storage_port`
(node 3 also has one connection to 7000 on each of nodes 1 and 2, likely opened before a handshake lowered the
version), the port DSE 6.9.26 uses for a peer whose stored messaging version is below `DSE_697` (A45 Q45.2 row (b)).
So, when those connections opened, the DSE nodes held a version below `DSE_697` for node 3, and node 3 one for nodes 1
and 2 (inferred from the ports; the ports show the version only at the moment each connection opened, and the versions
themselves are not visible on DSE). Q48.3.1 says what that can mean (§4).

### §2. Section 2: a rollback without (b), while node 1 stays upgraded

* **Steps 1–5.** Fresh `rack` cluster, DSE's shipped `false`, every DSE node listening on 7000 only; node 3 upgraded
  (≈15:25:45 UTC, node 1's log: `Node /192.168.57.13 has restarted, now UP` at 15:25:47), then node 1 (its HCD 2.0
  generation 1791473381, 15:29:41): **the first run of internode TLS with two upgraded nodes**. c1: both upgraded nodes
  `connected from 192.168.57.12 on 7001` and to the other two on 7000, node 2 dialing node 3 on 7001 only
  (`lab/c1/tls-dse-node-2.lab.txt`, two connections); both upgraded nodes hold node 2 at `11 (pre-4.0 dialect)`; W0
  with no failure (its RED is the two upgrades). As expected.
* **Step 6, the rollback and T1.** 15:32:03 → 15:33:54 (`failed=0`); T1 at 15:34:00 (`not running`); node 3 listens
  on 7000 only (the case of runbook §4 applies). As expected.
* **Step 7, the question.** First and only poll line, 15:34:24: `node1-sees=UN node2-sees=UN node3-sees=UN`. Node 1
  sees node 3 `UN` without a restart, as expected; **node 2 too: the (report and continue) case**, T2 skipped as step 9
  says.
* **Step 8.** As the code expects for node 1: node 3 at `11 (pre-4.0 dialect)` and `NET_VERSION 1536, DSE 6.9.26`
  (`handshake reply with the DSE messaging version 1536`), connections both ways, the INFO `Identified
  /192.168.57.13:7000 as a DSE 6 node` at 15:33:08. Node 1's log (`14d-n1-log-n3.txt`) gives the timeline of §3. Node
  2's `gossipinfo` (`14e-`, about 15:34:50) holds node 3 with its DSE generation 1791473589 (15:33:09), `heartbeat:194`,
  `STATUS:73:NORMAL,…`, `NET_VERSION:3:1536` and its `TOKENS`. W1: zero failures; node 3 was a coordinator again from
  15:33:51 to 15:33:57 (`lab/canary-events.jsonl`: `coordinator_up`, then `coordinator_down` for T1) and failed nothing.
* **Steps 9–10.** T2 skipped; W2 GREEN; three `UN` in every view; T3 at 15:36:02 (`running`).
* **Step 11.** Check after T3 (15:41:53): node 1 as expected; nodes 2 and 3 on DSE, listening on 7000. Their
  connections (`lab/after-t3/tls-dse-node-2.lab.txt`, `-3`): node 2 dials node 3 on **7000** (three connections) and
  node 3 dials node 2 on 7000 (three); nothing between them on 7001. Verify passes; W3 zero failures; `m1-logs`
  `handshake_errors=1` on node 3 only, `InboundHandshakeHandler.java:124 - Unexpected error while negotiating internode
  protocol handshake` (report and continue). Its time is not in the capture; one candidate is node 1's first dial at
  15:33:08, which node 3 answered with DSE's version 1536 before node 1 dialed again at 11 (inferred; section 1, where
  no HCD 2.0 node dialed the restored node, has `handshake_errors=0`). Canary-stop totals: 19762 writes and reads, zero
  failures. *2026-10-08 (decision 3al): this ERROR is expected on a node rolled back to DSE, once per upgraded node at
  its DSE start (seen again, one per upgraded peer, in the two-DC run on DSE 6.8.65); runbook §4 lists it.*

**What this settles.** Runbook §4's T1 and T3 ran (by hand, T1 right after the lab's rollback ended, DSE having taken
clients for 9 s, without T0: the lab's playbook cannot use T0) and the upgraded node reached the rolled-back node
without a restart (runbook §4 T2's "Upgraded nodes need no restart", until now expected). It also adds two facts on DSE:
node 3, a freshly started DSE, first dialed node 1 on 7000 (15:33:09) and then on 7001 (15:33:31–32), presumably once
node 1's gossip state, with `NET_VERSION` 12, had reached it, so DSE chooses the port of a new connection from a version
it learns while running (inferred); and node 2 changed the port it dials node 3 on, from 7001 in the mixed phase to
7000, **without a restart** (node 2's process is the same, pid 9349 in c1 and after T3, and its generation 1791472452 in
`14e-` predates node 3's upgrade).

### §3. Why A44 and A48 differ

**The two runs side by side** (A44 section 7 rack, step 14; A48 section 2):

| Candidate | A44 | A48 section 2 | Bearing |
|---|---|---|---|
| Lab, build | `8009c3b`, `05d24b6052` | the same | same |
| DSE nodes' TLS settings | `rack`, DSE's `false`, `require_client_auth` and `require_endpoint_verification` `true`, 7000/7001, PKCS12 | identical (the settings block of `lab-rack/rollback/` and `lab/after-t3/tls-dse-node-*`) | same |
| Seeds | every node (`gen-inventory.sh` at `8009c3b`: `dse_seed: true` for each node; HCD 2.0's seeds are the DSE seeds) | the same | same |
| DSE nodes restarted between node 3's upgrade and the rollback | none recorded (the last restarts are `m1-prepare`'s, before verify at 08:04:06) | none (node 2's generation 1791472452, 15:14:12, before node 3's upgrade) | same |
| The DSE nodes' connections to node 3 in the mixed phase (c1, raw `ss` lines) | node 1: two to 7001; node 2: one to 7001 **and one to 7000** (`lab-rack/c1/tls-dse-node-2.lab.txt`, 08:08:45) | node 2: two to 7001, none to 7000 | differs in detail; a version below `DSE_697` stored in both (7001 used); no bearing expected, since node 3's stop closes every connection and a new one takes its port from the stored version (inferred); if anything, A44's 7000 connection runs against the explanation below |
| Time node 3 ran HCD 2.0 (as a canary coordinator) | 08:07:40–08:10:04, about 2.5 min | 15:26:08–15:32:10, about 6 min | differs; no mechanism known that depends on it |
| Rollback timing | 08:09:58 start, DSE generation 08:10:57 (59 s) | 15:32:03 start, generation 15:33:09 (66 s) | same within seconds |
| First state of node 3 seen by the others | `STATUS hibernate,true`, `heartbeat:0`, no `TOKENS` on nodes 1 and 2, still at 09:39 | node 1 marked node 3 down on its new generation (`is now DOWN` at 15:33:09.948, no `has restarted, now UP`): consistent with the same first state (inferred); node 2's first view not captured | likely the same |
| Client traffic on node 3 | port open from 08:11:35, every request failed | T1 at 15:34:00; open 15:33:51–57, no failure | differs; no bearing on gossip expected (inferred) |
| Canary load | the lab canary | the same | same |
| **Nodes on HCD 2.0 at the rollback** | **none** (node 3 was the only upgraded node) | **node 1** (upgraded, so restarted, at 15:29:41, before the rollback) | **differs, plausible bearing** |

**Node 1's view** (`14d-n1-log-n3.txt`, UTC): 15:32:34 node 3 down (HCD 2.0's drain); 15:33:08 node 1 dials node 3 on
7000 and identifies it as DSE 6 from the handshake reply, then connects at 11; 15:33:09 node 3 connects to node 1's
7000; 15:33:09.948 node 3 marked down (its new generation); 15:33:31–32 node 3 connects to node 1's 7001; 15:33:32.850
`state jump to NORMAL`; 15:33:33.963 node 3 `is now UP` (after an echo sent again). Node 1 chooses DSE 6.9.26's
`storage_port` by release, so it reached node 3 whatever version it held.

**Established (by the captures).**
1. Of the candidates compared (table), one differs with a plausible bearing on gossip: at the rollback, node 1 ran HCD
   2.0 in A48, and every other node ran DSE in A44. Others differ without a known bearing (the client port, T1 in A48
   only; the time on HCD 2.0; the mixed-phase connection detail).
2. Node 1 reached node 3 at 15:33:08, a second before node 3's gossip generation, and had node 3's `NORMAL` state 24 s
   later.
3. Node 2 saw node 3 `UN` at most 75 s after node 3's gossip generation, without a restart; at about 15:34:50 it held
   node 3's `NORMAL` state with `heartbeat:194` and its `TOKENS`, where A44's DSE nodes still held `hibernate` at
   `heartbeat:0` after 88 minutes.
4. Node 2 moved the port it dials node 3 on from 7001 to 7000 without a restart (§2: same pid 9349 in c1 and after T3,
   generation 1791472452): A44 §6's inferred chain expected the version stored for node 3, and so the port, to stay as
   they were until a restart.
5. A freshly started DSE node changed the port of its new connections to a peer while running: node 3 dialed node 1 on
   7000, then on 7001 (§2). That the cause is node 1's `NET_VERSION` 12 learned from gossip is inferred.

**Inferred (the most likely explanation).** A44 §6 holds that the loop has no way out because each gossip exchange needs
a message each way, and the DSE nodes cannot reach node 3: node 3's later states never reach them. In A48 node 1 can
reach node 3 (fact 2) and gossips with node 2, so node 3's later state can reach node 2, relayed by node 1; or directly
from node 3, over connections node 3 opens to node 2's 7000 once its gossip moves on through node 1. That second path
assumes an answer to A44's open fact (1): in A44 node 3 had no connection to nodes 1 and 2 at 09:39, for a reason not
known; the guess is that node 3 opens connections to a DSE peer only once its gossip has moved on through a reachable
node. With node 3's later state, node 2 can store `DSE_697` for node 3 in two ways that Q48.3.1 names: the gossiped
`NET_VERSION` 1536 (rows 2 and 4; DSE notifies every state a message carries, A38 Q38.03, contradiction 19, so a full
state with `STATUS NORMAL` carries the version again), or node 3's inbound handshake on node 2's 7000 (row 2). Node 2's
next connections to node 3 then use `storage_port`. So the A44 symptom most likely depends on a condition: that no node
reaches the rolled-back node and gossips with the DSE nodes, which holds after the rollback of the only upgraded node,
before any DSE node restarts. A44's G2 does not test this: after node 1's restart node 2 was watched for only 8 s before
G3. *2026-10-20 (A59 Q59.4): the clause "so a full state with `STATUS NORMAL` carries the version again" holds in one
case only. DSE sends the whole state at a generation change ((c)), so node 2 got node 3's `NET_VERSION` 1536 with the
first state of node 3's new generation it received: if that state was `NORMAL` (or any other state that is not a dead
one, node 3 being a ring member), `onChange` stored `DSE_697`; if it was `hibernate`, `onChange` skipped it ((a)), and
within that generation an unchanged `NET_VERSION` is not sent again ((c)), so only node 3's inbound handshake on node
2's 7000 (row 2) could have moved node 2. A48 did not capture which state node 2 got first ("Open" below); A50's
equivalent points to the handshake (inferred from the timing).*

**Open.**
* Which path and which writer moved node 2 (relay or direct; gossip or handshake): node 2's log of 15:33–15:35 is not
  in the captures (Q48 asked for its `gossipinfo` only), nor whether node 2 ever held node 3's `hibernate` state.
  *2026-10-09 (A50): in A50's equivalent, after node 1's restart, the state came by node 1's relay and the port moved
  after node 3's new inbound connection (handshake, inferred from the timing); A48's own path stays uncaptured.*
* A44's two open facts (§6 "Open") stay open: why node 3 had no connection to nodes 1 and 2 at 09:39, and how they got
  its first state. The explanation above is complete only if the first has an answer consistent with it.
  *2026-10-09 (A50): (2) answered, and (1) answered for A50, consistently with it; for A44, (1) is most likely a capture
  gap (inferred; A50 §2 facts 2 and 4).*
* Chance is not excluded: each case ran once. One lab check settles it (follow-up 6 below). *2026-10-09 (A50): chance
  excluded: A44's case gave A44's result again (A50 §2).*

**For the runbook.** (b) is validated and stays strongly recommended. Without (b), T0 to T3 stay: the A44 failure is
real, and the case where it is expected (the rollback of the only upgraded node, often the first node) is the most
likely rollback; T2 already restarts only the DSE nodes that show the node `DN`, which fits both runs. Changes made with
this review (§5): the runbook says "can" where it said the DSE nodes "see it `DN` until restarted", describes the two
runs' conditions in §6, and T2 waits two minutes after the node shows itself `UN` before it looks (pending the owner),
so that it does not restart a DSE node that would have recovered. *2026-10-08: (b) required, decision 3ad; the wait
kept, decision 3ae.*

### §4. Section 3: the source questions

Not checkable here (DSE source through the collector only); judged for plausibility and against the labs.

* **Q48.3.1, the version DSE keeps for a rolled-back node.** Row 1: a reconnection to a peer stored at 11 or 12 uses
  that version, and the DSE 6.9.26 peer settles on it (`OutboundMessagingConnection.java:449,467`,
  `InboundHandshakeHandler.java:234,245,255`, `ProtocolVersion.java:142`). Row 2: the handshake stores the negotiated
  version (`OutboundMessagingConnection.java:544`, `InboundHandshakeHandler.java:304`), and a gossiped `NET_VERSION`
  1536 is stored as `DSE_697` (`StorageService.updateNetVersion`, `StorageService.java:2899,2939,3846`): the three
  writers of A45 Q45.2 item 3. Row 3: to a peer stored at OSS 11 or 12 DSE refuses the verb groups `AUTH`, `NODESYNC`,
  `BACKUP`, and at 11 `REPAIR`, with `Group <x> does not support messaging version <x>.` or, for repair, `Some nodes
  involved in repair are on an incompatible major version. Repair is not supported in mixed major version clusters.`
  (`MessagingVersion.java:54,153`, `VerbGroup.java:229`, `RepairVerbs.java:53,151`). Row 4: yes, through the gossiped
  `NET_VERSION`, without a restart. **PLAUSIBLE, CONSISTENT WITH THE LABS**: section 1's ports fit rows 1 and 2 (a
  reconnection on 7001 at a version below `DSE_697`, stored on both sides), and section 2's port change fits row 4 or
  row 2. Row 3's `REPAIR` at 11 sits uneasily with A38 Q38.01, which found every repair verb mapped to an OSS verb (its
  scope, the read, write, repair and core verbs, says nothing of `AUTH`, `NODESYNC` and `BACKUP`): two checks at
  different places (the group's versions here, the OSS verb mapping there) can both hold; not settled (contradiction
  26, LOW).
  *What it settles about A44:* row 4 removes the premise that DSE cannot raise a running peer's version; A44's chain
  now rests on the dead-state skip (the `hibernate` state keeping `onChange` from storing the version, read in the
  lineage, not in DSE) and on node 3's later states never arriving, the part A48 broke (§3). *What it means with (b):*
  after a rollback the DSE nodes and the rolled-back node talk at 11 or 12 until something raises the version (row 4;
  not observed). That is new: before the upgrade the same two DSE nodes talked at `DSE_697`, and at 11 or 12 DSE's own
  groups (`AUTH`, `NODESYNC`, `BACKUP`, and `REPAIR` at 11) are refused between them, as they are between DSE nodes and
  upgraded nodes. While other nodes run HCD 2.0 the runbook already avoids those (no repair, NodeSync off); after the
  last rollback, the runbook's repair on DSE could be refused at 11, and NodeSync turned back on after an abandoned
  upgrade could be refused. The runbook now says what to do if they are, restarting every DSE node, the rolled-back
  ones included (§5); whether to restart them in every case is an owner decision; a lab check settles it (follow-up 5).
  *2026-10-09 (A50): in the one run, one DSE node and the rolled-back node stayed mostly on `ssl_storage_port`; DSE
  refused NodeSync between them, logged as `Cannot write message READS.NODESYNC… to legacy node` (no `Group <x> does not
  support messaging version <x>` line), and the repairs they coordinated failed with `Did not get replies from all
  endpoints.` (no `incompatible major version` line); `CREATE ROLE` and `GRANT` were not refused; the restarts ended
  both (A50 §1).*
* **Q48.3.2, the NodeSync WARN.** The text matches A44's lines word for word (`Validator.java:678`); cancellation when
  a coordinator cancels a running validation (forced shutdown of the service, topology or schema changes, a failed or
  cancelled validation), sent as `NODESYNC.CANCEL_SEGMENT` to the replicas; **no** while the service is not running,
  **no** for a table whose flag is off (`NodeSyncService.java:238`, `ValidationExecutor.java:381`,
  `ValidationScheduler.java:665,695,739`, `NodeSyncHelpers.java:221`). **PLAUSIBLE.** Against A44: its two WARNs
  (08:02:47 and 08:02:57) came before the verify at 08:04:06, so during or just before `m1-prepare`, which restarts
  each node and turns the service off; the capture has no times, so "with the NodeSync service off" (A44 Errata) is
  not shown, and a cancellation at the forced shutdown of node 1's service fits the answer better. *Settles:* with the
  service off (runbook §1 item 3) and the flag off on every table (decision 3ac), the WARN is not expected in the mixed
  phase; the runbook needs no text (A44 follow-up 7 closed).

### §5. Runbook changes (done with this review)

* Header: A48 in "Validated" (option (b) with HCD 2.0's `false` through a rollback; two upgraded nodes with `rack`; the
  rollback with another node still upgraded, T1 and T3 by hand), and A44's rollback marked as that of the only upgraded
  node; "Not validated" now lists more than two upgraded nodes, a rollback with `all`, (b) with more than one upgraded
  node, step T0, and the repair on DSE or NodeSync after the last rollback with (b), instead of the combinations A48
  ran.
* "The procedure in brief", §0 and §1 ("Internode TLS on DSE 6.9"): "can stay unreachable" and "can see it `DN`" instead
  of a certainty; A48's results for (b) (22 s, no failure) instead of "expected; not run". Times are given from "the end
  of the lab's rollback", defined where first used (it ends once the node shows itself `UN` and the schema agrees).
* §4 "With internode TLS on DSE 6.9": the conditions of A44 and A48; T2 waits two minutes after the node shows itself
  `UN` (pending the owner's decision), then restarts only the DSE nodes that show the node `DN`; upgraded nodes showed
  it `UN` (A48); which T steps ran where; after the last rollback with (b), if the repair on DSE fails with `Some nodes
  involved in repair are on an incompatible major version` or a DSE node logs `Group <x> does not support messaging
  version <x>`, restart every DSE node, the rolled-back ones included, one at a time, and repeat what failed (from
  Q48.3.1 row 3; not run; doing it in every case pending the owner).
* §6, the troubleshooting entry: the rolled-back node the only upgraded node in A44; a "When it was seen" paragraph
  (once in A44; not in A48 with an upgraded node present; expect it after the rollback of the only upgraded node, check
  after any rollback); in "Cause", A48's difference as inferred; the remedy restarts, after T2's wait, only the DSE
  nodes that still show the node `DN`.

### Verdicts

| Item | Verdict | Notes |
|---|---|---|
| Section 1 steps 1–4 | **AS EXPECTED** | (b) applied with three restarts; DSE on `[7000, 7001]`; DSE–DSE on 7000. |
| Section 1 steps 5–6 | **AS EXPECTED** | First run of DSE's `true` with ours `false`; mixed phase green. |
| Section 1 steps 7–8 | **VALIDATES (b)** | Every node `UN` at the first poll, 22 s after the lab's rollback; zero failed requests; mostly 7001 both ways after it (§1). |
| Section 2 steps 1–5 | **AS EXPECTED** | First TLS run with two upgraded nodes; W0 zero failures. |
| Section 2 steps 6–7 | **RESULT (report and continue)** | Node 1 `UN` without restart, as expected; node 2 `UN` too, against Q48's expectation; T2 skipped. §2, §3. |
| Section 2 steps 8–11 | **AS EXPECTED, ONE (report and continue)** | Node 1's view as the code expects; node 2 on 7000 after T3; `handshake_errors=1` on node 3; zero failures in W1–W3. *2026-10-08: that ERROR is expected (decision 3al).* |
| Q48.3.1 | **PLAUSIBLE (DSE source not here), CONSISTENT WITH THE LABS** | Row 3's `REPAIR` at 11 against A38 Q38.01: contradiction 26. §4. *2026-10-09 (A50): a NodeSync refusal was logged as `Cannot write message READS.NODESYNC…`; whether it is row 3's path is open (contradiction 27).* |
| Q48.3.2 | **PLAUSIBLE** | Settles A44 follow-up 7: no WARN expected with the service and the flags off. §4. |

### Contradictions resolved and new

| # | Statements | Resolution |
|---|---|---|
| 23 | Q44 step 14 and the A46 review (a rollback expected to work) against the lab (`DN` for good) | *update (2026-10-08, A48):* with (b) the rollback works (§1); without (b), with an upgraded node present, it also worked (§2); A44's chain most likely holds where no node reaches the rolled-back node (inferred, §3); its open facts stay open |
| 25 (new) | Q48 section 2 (node 2 `DN` until T2, as in A44) against A48 (node 2 `UN` at the first check, then on 7000) | Q48 wrong: most likely an upgraded node breaks the loop (inferred, §3); which path moved node 2 is open; *A50 (2026-10-09):* partly closed, see the A50 table |
| 26 (new) | A38 Q38.01 (every repair verb mapped to an OSS verb) against Q48.3.1 row 3 (`REPAIR` refused to a peer at 11) | open, LOW: possibly two checks at different places; matters only for the repair after the last rollback with (b) (follow-up 5); *A50 (2026-10-09):* see the A50 table |

### Errata

The answer:
* Step 2.1: "available 22765 MB"; `2-nob/host-free.txt` says 20064 (still above 16384).
* Step 2.2: "available 7954 MB"; `2-nob/vms/host-free.txt` says 6625 (still above 2048). And the e2e line reads
  `Internode encryption: rack; enable_legacy_ssl_storage_port: unset`; the answer adds `(shipped default: false)` inside
  the quoted line. True of DSE 6.9.26, not in the capture.
* Canary table, row "Total": 19762 writes and reads are the canary-stop totals (`24-canary-stop.txt`), 507 more than the
  sum of the four windows (19255), the requests after the W3 report; the row presents them as the sum.
Not errors, not said: the ports after section 1's rollback (node 3 dials nodes 1 and 2 on 7001 too) and node 2's
connections on 7000 after T3 (§1, §2).

Our documents (2026-10-08):
* Q48 section 2 expected node 2 to show node 3 `DN` until T2 (from A44); it did not (§3).
* A44 §6 "Consequences" said the rolled-back node is seen `DN` by every DSE node that dialed it while it ran HCD 2.0;
  A48 suggests that this holds only when no other node reaches it (dated note there).

### Follow-ups, by severity

Runbook (done with this review):
1. **MEDIUM (runbook)** — §5 above: the header, "The procedure in brief", §0, §1, §4 and §6. *Done (2026-10-08).*

Owner decisions:
2. **Owner decision** — whether (b) becomes **required** with internode TLS on DSE 6.9 instead of strongly recommended.
   For: it worked at once and keeps a rollback free of DSE restarts and failed requests, and without it the case of A44
   (the first node rolled back) is the likely one. Against: a rolling restart of the DSE nodes before the upgrade, and
   the setting changes DSE's port use (section 1's ports) in a way not yet known to matter (follow-up 5). *Decided
   (2026-10-08, decision 3ad): required ("okay"); the runbook revised; the preflight check goes to the next code
   round.* *Done (2026-10-08, decision 3am): the preflight blocks a missing setting on DSE 6.9.7+ with internode TLS.*
3. **Owner decision** — T2's two-minute wait after the node shows itself `UN` (§5), this review's choice from one run;
   keep it, or change it. The runbook marks it pending. *Decided (2026-10-08, decision 3ae): kept ("it's fine, but
   why?"); the reason written next to the wait in runbook §4; measured again in the next lab round (Q50 section 2).*
   *2026-10-09 (A50): measured again: in A44's case neither DSE node recovered by itself (+7 min 52 s); the wait kept; a
   wait after the first restart proposed (A50 follow-up 2).* *Superseded (2026-10-09, decision 3an): no fixed wait;
   T2 is a health-gated rolling restart of the other DSE nodes.*
4. **Owner decision** — after the last rollback with (b), restart every DSE node, the rolled-back ones included, before
   the repair on DSE (and before NodeSync is turned back on after an abandoned upgrade) in every case, or only when the
   refusals of §4 appear (the runbook's text now). Follow-up 5 informs it. *Decided (2026-10-08, decision 3af): only
   when the refusals appear ("okay"); the next lab round (Q50 section 1) checks whether they do.* *2026-10-09 (A50):
   they appeared, with other signs than the runbook named; the signs corrected in the runbook; the question put to the
   owner again (A50 follow-up 3).* *Superseded (2026-10-09, decision 3ao): the restarts in every case.*

Collector and lab:
5. **MEDIUM (collector)** — after a rollback with (b) of the only upgraded node: the runbook's repair on DSE
   (`nodetool repair -full -pr`, then the same for `system_distributed`, on each node in turn), its exit codes, and
   every DSE node's log lines with `does not support messaging version` or `incompatible major version`; then NodeSync
   turned back on for one table, and a `CREATE ROLE` and a `GRANT` through each DSE node, with the same log lines.
   Settles whether (b) needs DSE restarts before that repair, NodeSync or an access-control change (Q48.3.1 row 3,
   contradiction 26). *Asked in Q50 section 1 (2026-10-08).* *Answered (A50, 2026-10-09): yes, in that run: NodeSync and
   the repair failed between one DSE node and the rolled-back node, the restarts ended it (A50 §1). Closed.*
6. **MEDIUM (collector)** — A44's rack rollback again (node 3 the only upgraded node, no (b)), with runbook §4's T1 and
   T3 (so that node 3 coordinates nothing while it is cut off), each DSE node's log lines naming node 3 from the
   rollback's start, node 2's `gossipinfo` during its poll, and the time node 3 first shows itself `UN` (T2's anchor).
   If both DSE nodes still show node 3 `DN` 5 minutes after the rollback, restart DSE on node 1 only and poll node 2 for
   5 minutes without restarting it; while node 1 restarts, requests node 2 coordinates for ranges node 1 and node 3 both
   hold are expected to fail at `QUORUM` (A44's 446). `DN` again confirms the condition (chance excluded); node 2
   recovering after node 1's restart alone confirms that one reachable node breaks the loop (§3), and T2 could then stop
   after the first restart. *Asked in Q50 section 2 (2026-10-08), with node 2 watched for 10 minutes after node 1's
   restart.* *Answered (A50, 2026-10-09): `DN` again (condition confirmed), and node 2 recovered without a restart 1 min
   58 s after node 1's restart showed every node `UN` (A50 §2). Closed.*
7. **LOW (lab)** — `rollback-node.yml` implements neither T0 nor T1 (unchanged, decision 3ac). *2026-10-09: at the
   lab's master `264ac25` it implements T0, T1 and T3 (decision 3ac's update; the A50 runs used `8009c3b`); see A50
   follow-up 5.*

## A50 — TLS rollback checks on DSE 6.9.26 (received 2026-10-08, reviewed 2026-10-09)

**Verdict: Q50 is answered in full (sections 1 and 2) and settles both questions, one of them against what the runbook
expected. Section 1: after the rollback of the only upgraded node with DSE's legacy TLS port on every DSE node (decision
3ad), DSE did refuse NodeSync between one DSE node and the rolled-back node, and the repairs those two nodes coordinated
failed, but with none of the texts the runbook names as the trigger of decision 3af's restarts. The restarts ended both.
Section 2: A44's rollback again (no legacy TLS port) gave A44's result again (case A): both DSE nodes still showed the
rolled-back node `DN` 7 min 52 s after it showed itself `UN`. After node 1 alone was restarted, node 2 recovered without
a restart, 1 min 58 s after node 1 showed every node `UN`. A44's symptom depends on a condition; chance can be ruled
out.** The DSE logs of section 2 show most of the mechanism A44 §6 inferred, step by step (§2). Build `05d24b6052`
(sha256 `c21d9df5…`, `1-b/00-sha256.txt`), lab `8009c3b`, the same as A44 section 7 and A48. Answer commits:
`dbe279f002` ("A50: section 1", 22:16 CEST on 2026-10-08), `a8bcfbdb6c` ("A50: section 2", 22:58) and `ef707874a7`
("A50: final", 22:58, an empty commit: the Completeness row was already set in section 2). Reviewed against the
committed captures (`collect/answers/captures/q50-6926/`). Rules: **met, with the deviation of A48 and two steps not run
as written**: (1) as in A48, the answer does not give every step's UTC time and "as expected"; its times are those of
the commands that write one; (2) section 1 step 9b: 9c started 118 s after 9b's start (`a/nodesync-start.txt` 20:00:27,
`a/roles-start.txt` 20:02:25), so 9b's 5-minute wait cannot have run in full before 9c (it was shortened, or 9c and step
11 overlapped it; the answer does not say); (3) section 2 step 7: the "+300 s" samples were taken at +404 s and +407 s
(20:44:42 and 20:44:45; due at 20:42:58 from `12c-rollback-end-epoch.txt`), and step 8's decision came 7 min 17 s after
the rollback's end, not 5 min (the poll shows `DN` throughout, so the case is the same). None changes a result. No
password in the committed files; no commit in the lab or of its pointer. The final check (`AGENTS.md`) finds one hit,
`{'enabled': 'false'}` in a pasted output (allowed); no DSE code in the collector's sentences. Seven statements of the
answer differ from its captures (Errata).

### §1. Section 1: the checks after a rollback with DSE's legacy TLS port

* **Steps 1–4.** Fresh `rack` cluster; the NodeSync flag off on the nine `lab` tables and the 25 tables of DSE's
  keyspaces; DSE's `enable_legacy_ssl_storage_port: true` on the three DSE nodes, each `restarted (settings changed);
  sees every node UN`; check c0: every DSE node on `[7000, 7001]`, three `UN`, and every connection between DSE nodes on
  `storage_port` (`lab/c0/tls-dse-node-1.lab.txt`: node 1 dials nodes 2 and 3 on 7000, three connections each). As
  expected.
* **Step 5, the baseline.** The runbook's full repair from 19:51:48 UTC: six `exit=0`, no refusal line; each `-full -pr`
  run repaired ten keyspaces (`system_auth`, `dse_system`, `dse_leases`, `solr_admin`, `dse_insights`, `system_backups`,
  `lab`, `dse_perf`, `system_traces`, `dse_security`) and each `system_distributed` run its own. As expected.
* **Steps 6–7.** Node 3 upgraded with HCD 2.0's `false` (carried line as expected); c1 as expected (node 3 `connected
  from 192.168.57.11 192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000`); both DSE peers at `11
  (pre-4.0 dialect)`; canary mark `q50b-rollback` at 19:56:36 after a RED made only of node 3's upgrade (3936 writes and
  reads, no failure). As expected.
* **Step 8, the rollback.** 19:57:06 → 19:58:49 (`failed=0`); node 3 listens on 7000 and 7001; first poll line,
  19:58:56, `node1-sees=UN node2-sees=UN node3-sees=UN`, 7 s after the end of the lab's rollback (A48: 22 s). As
  expected.
* **Step 9, the connections** (`lab/before-checks/`, 19:59:16), per pair and direction:

  | From → to | Connections (`ss`, established) |
  |---|---|
  | node 1 → node 3 | three, all to 7001 |
  | node 3 → node 1 | one to 7000, two to 7001 |
  | node 2 → node 3 | two to 7000, one to 7001 |
  | node 3 → node 2 | three, all to 7000 |
  | node 1 ↔ node 2 | all on 7000 (three each way) |

  So after the rollback, one pair, nodes 1 and 3, still connected mostly on `ssl_storage_port`, the port DSE 6.9.26 uses
  for a peer it holds at a messaging version below `DSE_697` (A45 Q45.2 row (b)); the other pair, nodes 2 and 3, had
  already moved mostly to `storage_port`. A48 had seen 7001 on both pairs (A48 §1). Why the two pairs differ within a
  minute of the rollback is not known (the versions themselves are not visible on DSE; a lead in §2 "Open").
* **Step 9a, the repair (from 19:59:28).** Node 2's two runs: `exit=0`, all ten keyspaces and `system_distributed`. Node
  1's `-full -pr`: the first six keyspaces repaired, then `lab` started at 19:59:32.477 and failed at 19:59:42.494 with
  `Did not get replies from all endpoints.` (`exit=2`; `nodetool` stops at the failed keyspace, so `lab` and the three
  keyspaces after it were not repaired from node 1); node 1's `system_distributed` run then passed. Node 3's `-full
  -pr`: `system_auth` repaired, then `dse_system` started at 19:59:55.259 and failed at 20:00:05.275 with the same text
  (`exit=2`; `dse_system` and the eight keyspaces after it not repaired from node 3); its `system_distributed` run
  passed. Refusal lines: none. The m1-logs report (`lab/logs-rollback/`) counts the ERROR `RepairRunnable.java:341 -
  Repair failed:` twice on node 1 (this failure and step 11's) and once on node 3.
* **Step 9b, NodeSync on for `lab.scratch` (from 20:00:27).** The service ran on the three nodes; the read
  (`a/nodesync-status-rows.txt`) has 25 rows: 23 with a `last_successful_validation` at 20:00:38 (`missing_nodes:
  null`), and **two with a `last_unsuccessful_validation` at 20:00:33, `outcome: 2, missing_nodes: {'192.168.57.13'}`**
  (the two segments from the ring's first token to `-8597780336460043817`; their last success dates from 19:38:46,
  before the upgrade). The m1-logs report for node 1 (window from 19:57:06): **`nodesync_legacy_errors=85`,
  `legacy_node_write_errors_by_verb=READS.NODESYNC:85`**, that is, 85 lines `Cannot write message READS.NODESYNC… to
  legacy node` (the lab's pattern; the report keeps neither the peers nor the times). Nodes 2 and 3: none. The lines are
  below WARN: `a/nodesync-warn.txt`, which keeps the WARN and ERROR lines naming NodeSync from 9b's start, is empty for
  node 1, and the report's ERROR summary has only the repair lines. Their times are not captured; run b (below) recorded
  no unsuccessful segment and node 1 then connected to node 3 on 7000 only, so they most likely all belong to run a
  (inferred). The answer's 9b row reports "rows populated with `last_successful_validation`" and leaves out the two
  failed segments (Errata).
* **Step 9c, roles.** `CREATE ROLE` and `GRANT` through each node without error; each node lists the three `SELECT`
  grants. No refusal. As expected.
* **Step 10.** `verdict a`: `FOUND: repair-exit-code`.
* **Step 11, the remedy.** Restarts of node 1 (20:02:45), node 2 (20:04:01) and node 3 (20:05:11), each `exit=0` and
  seen with three `UN` by itself 64, 64 and 63 s after the command. Then the checks again: NodeSync validated all 25
  segments at 20:12:05, none unsuccessful; roles as in 9c; repairs: five runs `exit=0`, and node 1's `-full -pr` failed
  at once on its first keyspace, at 20:06:23.730, with `Endpoint not alive: /192.168.57.13` (`exit=2`; no keyspace but
  `system_distributed` repaired from node 1 in run b; this command was not run again). `verdict b`: `FOUND:
  repair-exit-code`.
* **Step 12.** Check after (20:13:21): every connection between every pair on 7000, none on 7001 (`lab/after-checks/`).
  Verify passes. Canary since the mark: 17478 writes and as many reads, 0 failures, 0 wrong reads; RED for
  `coordinator_unavailable` 4 (node 3's rollback and restart, nodes 1 and 2's restarts) and for the DSE schema change of
  9b's `ALTER` (both expected). m1-logs `failed=0`, `handshake_errors=0` on the three nodes (none expected: no node ran
  HCD 2.0 at node 3's DSE start, decision 3al). Canary-stop: 21868 writes and reads, 0 failures.

**Why the repairs exited with code 2.** The candidates the task named, against the captures:
* *Not the command:* the same two commands passed on every node in the baseline (step 5), on node 2 in run a, and on
  nodes 2 and 3 in run b; in run a nodes 1 and 3 failed on one keyspace each after repairing others.
* *Not a NodeSync or flag interaction:* every replicated table had the flag off (step 3), the NodeSync service was off
  during 9a (turned on only at 9b's start, after the repairs), and a table skipped for its flag gives a skip line and no
  failure; the baseline ran with the same flags.
* *Not DSE refusing repair by version:* neither the text DSE's source gives for repair (`Some nodes involved in repair
  are on an incompatible major version`, A48 Q48.3.1 row 3) nor `does not support messaging version` appears in any
  repair output or in any node's `system.log` or `debug.log` (the three `repair-refusals.txt`), and a refusal by version
  would fail every repair between that pair, not one keyspace out of seven on node 1 and one out of two on node 3
  (assuming replication factor 3 on DSE's keyspaces, not captured).
* *Not `ntl`'s limit:* `exit=2`, not 124; each run took seconds.
* *What it is:* in the Apache lineage (this tree's `ActiveRepairService.prepareForRepair`, read here; DSE's code not
  read), `Did not get replies from all endpoints.` is the repair coordinator's prepare phase timing out: it sends the
  prepare message to every neighbour its failure detector holds alive (a neighbour held down gives `Endpoint not alive:
  <x>` at once instead) and fails the repair when one has not answered within the RPC timeout (10 s by default; this
  tree uses a separate prepare timeout only when repair message retries are turned on). Both failures came 10.0 s after
  their keyspace's `Starting repair command` line, which fits. So a prepare message or its answer was lost between the
  coordinator and a neighbour that was up.
* *Related to the rollback:* most likely yes. The two failing coordinators are exactly the pair that still connected
  mostly on `ssl_storage_port` after the rollback (node 1's three connections to node 3 all on 7001), the pair between
  which DSE refused NodeSync minutes later (node 1's 85 lines, two segments with node 3 missing); node 2, connected to
  node 3 mostly on 7000, coordinated every repair without failure; before the upgrade (every connection on 7000) and
  after the restarts (every connection on 7000) the same commands passed. How the message was lost is **not shown**:
  section 1 kept no `system.log` or `debug.log` beyond the m1-logs report, and no `Cannot write message` line other than
  `READS.NODESYNC` was counted (the lab's note in `m1-logs.yml` says DSE closes its connection to a legacy node each
  time it refuses to write a message to it, which would drop the messages in flight on it, but no such refusal is shown
  during 9a, when NodeSync was off). One run.
* *Run b's failure is a procedure artifact, not a refusal:* Q50's `seen` line polls the restarted node's own view only;
  node 3 showed three `UN` at 20:06:14, and node 1's repair started at 20:06:23 while node 1 most likely did not yet
  hold node 3 alive (`Endpoint not alive` is the failure detector's verdict in the lineage; node 1's
  `system_distributed` repair passed 3 s later, at 20:06:26.6; in section 2 node 2 held node 1 up 14.5 s after node 1's
  own `seen` line; the canary saw node 3's client port at 20:06:45). The questionnaire's error (Errata, ours).
* *What Q50's grep missed:* `rf` looked for the two texts of runbook §4 (from Q48.3.1 row 3); DSE's NodeSync refusal
  appeared as `Cannot write message READS.NODESYNC… to legacy node`, the line the lab already counts (runbook §1 item 3
  names it for the mixed phase). With that pattern, `verdict a` would have read `FOUND: refusal-lines repair-exit-code`.
  `verdict b`'s reason is the artifact above.

**What this settles (decision 3af, A48 follow-up 5).** After the rollback of the only upgraded node with (b), in this
run, the refusals did appear, as NodeSync refused from one DSE node to the rolled-back node and as repairs failing
between them, and the runbook's remedy (every DSE node restarted one at a time) ended them: all connections on 7000,
every NodeSync segment validated, and five of the six repair runs passed; the sixth, node 1's `-full -pr`, met the
timing artifact above and was not run again (node 3's `-full -pr` of run b passed in all ten keyspaces, and node 1's
`system_distributed` run passed at 20:06:26.6, 3 s after node 1's failure). But the trigger the runbook gives for that
remedy, `Some nodes involved in repair are on an incompatible major version` or `Group <x> does not support messaging
version <x>`, never appeared: an operator following the runbook would have seen a failed repair with `Did not get
replies from all endpoints.` and no named reason to restart. Access-control changes were not refused (9c), but whether
`AUTH` messages flowed between the pair is not shown (a write at `QUORUM` through node 1 can succeed with node 2 alone,
and the pair's ports at 20:02 were not captured). Decision 3af's structure (restart on a sign of refusal) holds; its
signs need correcting, and the repair step needs three precisions: any exit code other than 0 is a failure; a failed
`nodetool repair` leaves every keyspace after the failed one unrepaired, so it is rerun whole; after a restart, P1 on
every node (every node `UN` in every view) before the repair. Done in the runbook (§3 below; the new signs pending the
owner). Since the sign appeared in the one run, whether to restart every DSE node after the last rollback with (b) in
every case is put to the owner again (follow-up 3). *2026-10-09: decided, in every case (decision 3ao); the signs now
only call for a report when they appear after those restarts.*

### §2. Section 2: A44's rollback again, without DSE's legacy TLS port

**Timeline** (UTC, 2026-10-08; `2-nob/`; the log lines from `26-system-log-n*.txt`, each node's `system.log` from the
rollback's start):

| When | Event | Evidence |
|---|---|---|
| 20:21:42, 20:23:14 | the DSE generations of nodes 1 and 2 (their last restarts, `m1-prepare`), before node 3's upgrade | `at-decision/fail-n1-gossipinfo.txt` |
| 20:36:12 | rollback starts | `11-rollback-start.txt` |
| 20:36:43 | nodes 1 and 2 mark node 3 down (HCD 2.0's drain) and start dialing its 7001 | node 1 l. 176–177, node 2 l. 1–2; node 2 also accepts a connection from the stopping node 3 at 20:36:45 (l. 3–4) |
| 20:37:13.6–14.2 | node 3, now on DSE, connects to node 1's and node 2's 7000 (TLS handshakes; the ports 33205 and 34891 are those still established at the decision) | node 1 l. 219–221, node 2 l. 46–48 |
| 20:37:15.2 | **nodes 1 and 2 each dial node 3's 7000, once** (node 3 logs both connections at 20:37:16.07–.14); no other 7000 dial to node 3 by either before node 1's restart | node 1 l. 222, node 2 l. 49, node 3 l. 335–338 |
| 20:37:16.362 | node 3: `Starting up server gossip` (generation 1791491836 = 20:37:16) | node 3 l. 340 |
| 20:37:17.384 | **nodes 1 and 2 apply node 3's new generation and mark it DOWN** (same millisecond on both; `All nodes in this cluster are on DSE version 6.9.26`) | node 1 l. 223–224, node 2 l. 50–51 |
| 20:37:17.387 → | node 2 dials node 3's **7001** again, 3 ms later (node 1 8 ms later); from then on 947 dials to 7001 on node 2 until 20:48:49, 735 on node 1 until its restart | node 2 l. 53 on, node 1 l. 226 on |
| 20:37:23 | first poll line with `node3-sees=UN` (the previous one, 20:37:05, got no answer): **T2's anchor** | `10-poll.txt` |
| 20:37:36.6–.7 | node 3: `No pending echos … Echos failed 0, Echos succeeded 0`, `Gossip settled`, then its own `state jump to NORMAL` | node 3 l. 344–372 |
| 20:37:55–20:38:01 | node 3 takes clients; all 35 writes and 34 reads it coordinates fail (`Unavailable`, `alive_replicas: 1`) | `lab/canary-events.jsonl` |
| 20:37:58, 20:38:03 | rollback ends; T1 (`not running`); node 3 listens on 7000 only | `12a-`, `13-t1.txt`, `13b-` |
| +63 s to +407 s | nodes 1 and 2 hold node 3 at generation 1791491836, `heartbeat:0`, `STATUS:8:hibernate,true`, `NET_VERSION:3:1536`, no `TOKENS` | `14-gossip-n*.txt` |
| 20:45:15 (+7 min 52 s) | **CASE A**: both still show node 3 `DN`. Connections: node 3 → node 1:7000 and node 3 → node 2:7000 (one each), nothing opened by nodes 1 or 2 to node 3; node 3 holds nodes 1 and 2 at `generation:0`, `heartbeat:0`, no `TOKENS` | `15-case.txt`, `at-decision/` |
| 20:45:47 | node 1 restarted (`rs`, exit 0) | `16-restart-n1.txt` |
| 20:46:14–20:47:06 | all 927 writes and 928 reads coordinated by node 2 fail (`Unavailable`, `alive_replicas: 1`): from node 1's drain until node 2 holds node 1 up again (20:47:06.534) | `lab/canary-events.jsonl` (1936 events, under the 2000 cap: complete), node 2 l. 1135 (node 1 down at 20:46:14.656) and l. 1251 |
| 20:46:41.0 | node 1, on DSE again, dials node 3's **7000** | node 1 l. 1489 |
| 20:46:43.7 | node 1: node 3 `has restarted, now UP`, `state jump to NORMAL`, `is now UP` | node 1 l. 1500–1503 |
| 20:46:44.629 | node 3: WARN `Not marking nodes down due to local pause of 579581998482 > 5000000000` (579.6 s) | node 3 l. 795 |
| 20:46:46.017 | **node 2: node 3 `state jump to NORMAL`**, in the same gossip round as node 1's new generation (20:46:46.019); node 2 still dials node 3's 7001 only | node 2 l. 1211 |
| 20:46:46.636 | node 3: node 2 `has restarted, now UP` (node 2's state, first seen by node 3) | node 3 l. 796 |
| 20:46:52 | node 1 shows every node `UN` (65 s after the restart command) | `17-seen-n1.txt` |
| 20:48:45.117 | node 2: WARN `Resetting connection pool to /192.168.57.13, too many failed echo attempts: 11` (119 s after node 3's `NORMAL` reached it); its next dials (from 20:48:45.556) still go to 7001 | node 2 l. 1560–1570 |
| 20:48:48.734 | node 3: the same WARN for node 2 (122 s after it saw node 2) | node 3 l. 986 |
| 20:48:49.686 | node 3 opens a new connection to node 2's 7000 | node 3 l. 987, node 2 l. 1572 |
| 20:48:50.074 | **node 2 dials node 3's 7000** (its first since 20:37:15) | node 2 l. 1573 |
| 20:48:50.093–.096 | node 2: node 3 `is now UP`; node 3: node 2 `is now UP` | node 2 l. 1574, node 3 l. 990 |
| 20:48:55 | node 2 shows every node `UN`, **without a restart** (115 s into its 10-minute wait) | `18-wait-n2.txt` |
| 20:49:36 | T3 (`running`) | `21-t3-binary.txt` |

**Times against node 3 showing itself `UN` (20:37:23; the second measurement for T2's wait).** No DSE node recovered by
itself: both still showed node 3 `DN` at T2's check time (+2 min, the poll lines at 20:39:29) and at the decision (+7
min 52 s); A44: about 90 minutes, until the restarts. Node 1 showed node 3 `UN` after its own restart (+9 min 29 s by
its `seen` line). Node 2 showed it `UN` at +11 min 27 s by its log (20:48:50; +11 min 32 s by its `seen` line), 1 min 58
s after node 1 showed every node `UN` and 3 min 3 s after node 1's restart command.

**Established (by the captures; DSE's logs, ports and `gossipinfo`, not its code).**
1. *The same case gives the same symptom.* Same lab, build, DSE release and settings as A44's rack rollback, node 3 the
   only upgraded node, no DSE restart between node 3's upgrade and its rollback: nodes 1 and 2 again showed node 3 `DN`
   and held its `hibernate` state at `heartbeat:0` without `TOKENS`, and node 3 coordinated nothing successfully.
2. *How the DSE nodes got node 3's first state* (A44 open fact (2)): node 3, starting on DSE, connected to both DSE
   nodes' `storage_port`; each DSE node then dialed node 3's `storage_port` once, about 1 s later; node 3 started its
   gossip; 1.0 s later both DSE nodes applied node 3's new generation, marked it down, and from 3 ms (node 2) and 8 ms
   (node 1) later dialed its `ssl_storage_port`; the connection they had opened to 7000 was gone at the decision. The
   first state they received reached them between node 3's `Starting up server gossip` (20:37:16.4) and its own `NORMAL`
   (20:37:36.7, after `Gossip settled`), and was `hibernate` at heartbeat 0.
3. *Node 3 applied no gossip state of nodes 1 and 2 until node 1's restart*: at the decision it held them at generation
   0 and heartbeat 0 (`at-decision/fail-n3-gossipinfo.txt`), and its first gossip line about either is node 1's new
   generation at 20:46:43.660 (node 3 l. 792). Connections did reach it: the DSE nodes' one dial each to its 7000 at
   20:37:15–16 (node 3 l. 335–338).
4. *Node 3's own connections stayed up* (A44 open fact (1)): at the decision node 3 had one established connection to
   each DSE node's 7000, opened at its start; the DSE nodes had none to node 3. In A44 the G1 capture
   (`49c-conn-n12.txt`, "node 1 connections to node 3: none") most likely listed only connections to node 3's ports (its
   command is not captured).
5. *A DSE node that reaches the rolled-back node breaks the loop for the others.* After its restart node 1 dialed node 3
   on 7000 and held it up within 3 s; node 2, whose own dials to node 3 were all refused, received node 3's `NORMAL`
   state 2.3 s later, in the gossip round that brought node 1's new generation (2 ms apart), while node 2's own dials to
   node 3 were refused: so from node 1 (by elimination; the sender is not logged). It then needed about two more
   minutes: both node 2 and node 3 reset their connection pools to each other after 11 failed echo attempts, node 3
   reconnected to node 2's 7000, and 0.39 s later node 2 dialed node 3's 7000 and both marked each other up.
6. *The failures while a DSE node restarts*: the 927 and 928 failed requests coordinated by node 2 all fall in the 52 s
   when node 2 held both node 1 (restarting) and node 3 down, each `Unavailable` with one alive replica; none after node
   2 held node 1 up again, although it still held node 3 down. Runbook §4 T2's statement, inferred from A44's 446, now
   has its measurement.

**Inferred (the most likely mechanism; DSE's code not read).** *2026-10-20 (A59 Q59.4, Q59.5): the first two bullets are
confirmed in DSE 6.9.26's code: `onRestart` stores the `NET_VERSION` of the previous generation, `onChange` skips it for
an endpoint in a dead state, and within one generation an unchanged `NET_VERSION` is not sent again; the pool is dropped
by `markDead` notifying `StorageService.onDead`, which calls `MessagingService.convict`. The third bullet's echo
attempts are 11 s apart: the echo's 10 s timeout plus the 1 s gossip interval (Q59.5 row 4).*
* *A44 §6's chain, with its "doubt" sequence:* the one 7000 dial by each DSE node 1 s after node 3's inbound handshake,
  and the 7001 dials from 3 and 8 ms after the generation change, are what A44 §6 "Open" proposed: node 3's inbound
  handshake stores `DSE_697` for it (A45 Q45.2 item 3), a connection then opens on 7000, one gossip exchange completes
  and carries node 3's first state, whose arrival stores the `NET_VERSION` of HCD 2.0's previous state and marks the
  node dead (`hibernate`), which drops the connection pool; the next connection takes its port from the version stored
  now: 7001. The versions are not visible on DSE; the observable steps fit the sequence and its order.
* *The gossiped `NET_VERSION` 1536 did not move node 2's port:* not at 20:37:17 (the dead state, A44 §6), and not after
  20:46:46, when node 3's `NORMAL` reached node 2: node 2 dialed 7001 for two more minutes, including the first dials of
  its own pool reset (20:48:45.556 on). The port moved 0.39 s after node 3's new inbound connection, so the handshake
  writer is the likely trigger (A45 Q45.2 item 3, Q48.3.1 row 2). This fits A44's lineage reading (a `NET_VERSION`
  skipped while its endpoint is in a dead state is not sent again, since it does not change) and sits uneasily with
  Q48.3.1 row 4 only if DSE re-applies an unchanged value; row 4 may still hold for a change (A48's path of node 2 is
  not captured).
* *Why about two minutes after the first restart:* the 11 failed echo attempts before DSE resets a pool (119 and 122 s
  here). Node 2's echo requests to node 3 and its replies to node 3's echo requests both went through node 2's outbound
  pool to 7001 and failed, so both sides' echoes failed until node 3's reset made a new connection whose handshake
  raised node 2's version.
* *No heartbeat reached node 3 from any peer:* node 3's WARN at 20:46:44.6 counts a 579.6 s "pause", from about
  20:37:05, a few seconds after DSE's start; in this tree's `FailureDetector.interpret` that timer advances only once a
  peer has a heartbeat sample, so the "pause" is the time without any; node 1's own WARN right after its restart (14.3
  s, node 1 l. 1506) reads the same way. That DSE behaves so is inferred; with it, A44 §6's "node 3 hears from nobody"
  holds.
* *`hibernate` at a DSE start* (A44 §6, inferred, Q48.3 not asked): node 3's state at heartbeat 0 reached the DSE nodes
  inside its gossip-settle window, and node 1's own restart was seen the same way by node 3 (down at its new generation
  at 20:46:43.7, `NORMAL` at 20:47:04.1, one second after node 1's `Gossip settled`). Consistent with DSE announcing a
  dead state from its gossip start until gossip settles (about 20 s); still not read in DSE's code.

**Open.** Whether the 11 echo attempts always take about two minutes (one run); why, with (b), one pair moved to 7000
within a minute of the rollback and the other did not (§1); a lead, one run: in section 1's c1 node 2 already held a
connection to the upgraded node 3's 7000 (`1-b/lab/c1/tls-dse-node-3.lab.txt`, from 192.168.57.12:35725) and node 1 did
not, and node 2 is the one that moved.

**What this settles (A48 follow-up 6, A44 condition or chance).** A44's symptom is a condition, not chance: two runs
with the same condition (the rollback of the only upgraded node, no other node reaching it, no DSE restart since the
upgrade) gave it twice, the one run with an upgraded node reaching the rolled-back node (A48) did not, and the logs show
the loop and how a reaching node breaks it. For the runbook, where (b) is required and this is the recovery path only:
T2's two-minute wait (decision 3ae) found no self-recovery to wait for in this case (neither did A44); it costs two
minutes and still serves A48's case, so it stays. What changes is the next step: after the first DSE node's restart, the
other DSE nodes recovered without a restart about two minutes later; restarting them too at once (as T2 says now, and as
A44's G3 did, 8 s after node 1 showed every node `UN` at G2) costs a restart each for nothing. T2 now waits three
minutes after the restarted DSE node shows every node `UN` before it restarts any other DSE node that still shows the
node `DN` (pending the owner, follow-up 2). The requests a DSE node coordinates while another restarts fail only while
it holds both nodes down (fact 6), so the wait adds no failure. *2026-10-09: not adopted (decision 3an): no fixed wait,
neither the two minutes before the first restart nor the three after it; T2 restarts every other DSE node, one at a
time, each once the previous one passes a health gate (every node `UN` in every view, 10-minute stop-and-report
timeout).*

### §3. Runbook changes (done with this review)

* Header: Version and Status (A50); "Validated" gains A50 (the checks after the last rollback with (b) and the remedy;
  A44's case again, with recovery after one restart); "Not validated" lists the repair on DSE and NodeSync after the
  last rollback with (b) only beyond one run, and the cause of the repair failures; the Status row lists the three
  points pending the owner.
* §0, §1 "Internode TLS on DSE 6.9" ("Why"), "The procedure in brief" items 1 and 3: the other DSE nodes see the
  rolled-back node `DN` "until one of them is restarted" (A44 and A50), instead of "until each of them is restarted".
* §4 "Time limit": the repair on DSE after the last rollback must exit 0 on every command, and a failed command is rerun
  whole on its node (`nodetool repair` stops at the failed keyspace).
* §4 "With internode TLS on DSE 6.9": A50 with A44; T2 restarts the first DSE node that shows the node `DN`, waits three
  minutes after it shows every node `UN`, then restarts only those that still do (pending the owner), with the reason;
  the failures during a restart measured (A50); which T steps ran where.
* §4, the paragraph after the last rollback with (b): what A50 saw (the ports of the pair, NodeSync refused as `Cannot
  write message READS.NODESYNC … to legacy node`, repairs failing with `Did not get replies from all endpoints.`, the
  texts from DSE's source never seen, the restarts ending it); the signs now include any failed repair and the `Cannot
  write message <verb> … to legacy node` line; P1 on every node before the repeat; the failed repair rerun whole;
  decision 3af kept, with its question back to the owner (pending).
* §6 entry: seen in A44 and A50; the symptom's `ss` sentence corrected (the rolled-back node's own connection to each
  DSE node's `storage_port` stays up; the DSE nodes have none to it); the cause with what A50's logs show; the remedy
  with T2's wait after the first restart.

*2026-10-09 (decisions 3an and 3ao):* the three "pending" marks above are gone. T2's waits (decision 3ae's two minutes
and the proposed three) are replaced by the restart gate and its 10-minute stop-and-report timeout; the restart of every
DSE node after the last rollback is done in every case, before any repair or other operation (decision 3af's
conditional restarts replaced), and with or without DSE's legacy TLS port; the repair-step precisions of this section
stay.

### Verdicts

| Item | Verdict | Notes |
|---|---|---|
| Section 1 steps 1–5 | **AS EXPECTED** | (b) on every DSE node, DSE–DSE on 7000 only; baseline repair six `exit=0`. |
| Section 1 steps 6–8 | **AS EXPECTED** | Every node `UN` at the first poll, 7 s after the lab's rollback (A48: 22 s). |
| Section 1 step 9 | **RESULT (observe): REFUSALS** | Nodes 1 and 3 still mostly on 7001; node 1 refused NodeSync to node 3 (85 `Cannot write message READS.NODESYNC… to legacy node`, two segments with node 3 missing); repairs coordinated by nodes 1 and 3 failed with `Did not get replies from all endpoints.`; roles fine. §1. |
| Section 1 steps 10–11 | **REMEDY WORKS** | After the restarts: every pair on 7000, NodeSync 25/25, five of six repair runs pass; the sixth, node 1's `-full -pr`, failed with `Endpoint not alive` (a procedure artifact of Q50) and was not repeated. §1. |
| Section 1 step 12 | **AS EXPECTED** | 0 failed requests since the mark; RED for the restarts and 9b's schema change only. |
| Section 2 steps 1–6 | **AS EXPECTED** | W0 0 failures; T1 at 20:38:03; node 3 on 7000 only. |
| Section 2 steps 7–8 | **CASE A (A44's result again)** | `hibernate`, `heartbeat:0`, no `TOKENS` in all samples (the last ones 104–107 s late); both `DN` at +7 min 52 s. §2. |
| Section 2 step 9 | **NODE 2 RECOVERED WITHOUT A RESTART** | Node 1 restarted at 20:45:47; node 2 `UN` at 20:48:50–55, 1 min 58 s after node 1 showed every node `UN`, through node 1's relay and an echo-driven reconnection. §2. |
| Section 2 steps 10–11 | **AS EXPECTED** | W1 35/34 failures (node 3, before T1); W2 927/928 (node 2, during node 1's restart); W3 0; `handshake_errors=0`. |
| Mechanism (A44 §6, A48 §3) | **MOSTLY CONFIRMED BY THE LOGS** | The first state's path, the loop, node 3's silence, the relay; the versions themselves still inferred. §2. |

### Contradictions resolved and new

| # | Statements | Resolution |
|---|---|---|
| 23 | Q44 step 14 and the A46 review (a rollback expected to work) against the lab (`DN` for good) | *update (2026-10-09, A50):* the symptom again with the same condition; A44's fact (2) answered; fact (1) answered for A50, for A44 most likely a capture gap (inferred; §2 facts 2 and 4); closed, the versions behind the ports inferred |
| 25 | Q48 section 2 (node 2 `DN` until T2) against A48 (node 2 `UN` at once) | partly closed (A50): in A50's equivalent, a node that reached the rolled-back node relayed its state (most likely), and the DSE node reconnected about two minutes later (§2 fact 5); A48's faster recovery (at the first check, 30 s after the rollback's end) and its path are not explained |
| 26 | A38 Q38.01 against Q48.3.1 row 3 (`REPAIR` refused at 11) | *update (A50):* with a pair most likely held at a version below `DSE_697` (inferred from its ports at 19:59:16), DSE's repair failed without that refusal text: the version was 12, or row 3 does not hold for repair, or the pair had moved by the time of the repair; still open, LOW |
| 27 (new) | Q48.3.1 row 3 and runbook §4 (a NodeSync refusal logs `Group <x> does not support messaging version <x>`) against A50 (`Cannot write message READS.NODESYNC… to legacy node`, no `Group` line) | open, LOW: the runbook now names both lines; which DSE path logs which is not known here |

### Errata

The answer:
* Step 1.2: "available 6055 MB"; `1-b/vms/host-free.txt` says 7529 (still above 2048).
* Step 1.5: "`base/repair-start.txt`: `2026-10-08 19:49:15`"; the file says 19:51:48. And "Full repair on `lab`": each
  `-full -pr` run covered ten keyspaces, `lab` one of them.
* Step 1.7: totals "writes=8152, reads=8152"; `1-b/07c-canary.txt` says 3936 each.
* Checks table, row 9a: start "20:00:00"; `a/repair-start.txt` says 19:59:28.
* Checks table, row 9b: "rows populated with `last_successful_validation`"; two of the 25 rows carry a
  `last_unsuccessful_validation` at 20:00:33 with `missing_nodes: {'192.168.57.13'}`, and node 1's 85 NodeSync refusals
  belong to this check, not only to the m1-logs line at the end.
* Canary table, row W0: "GREEN"; `2-nob/07c-canary-w0.txt` says `RESULT: RED: coordinator dse-node-3.lab was unavailable
  1 time(s)` (node 3's upgrade; no failure).

Not errors, not said: the deviations of section 1 step 9b and section 2 steps 7–8 (Rules above); node 1's and node 3's
repairs stopped at the failed keyspace, leaving the rest unrepaired from those nodes.

Our documents (2026-10-09):
* Q50 step 9 and runbook §4 took DSE's refusal texts from Q48.3.1 row 3; DSE logged its NodeSync refusal as `Cannot
  write message READS.NODESYNC… to legacy node`, which `rf` did not look for, so `verdict a` missed a refusal.
* Q50's `seen` polls only the restarted node's own view, and step 11 started the checks right after it: run b's repair
  from node 1 met `Endpoint not alive` for node 3, a timing artifact (the runbook now requires P1 on every node first).
* Q50 section 1 kept no `system.log` or `debug.log`, so the repair failures cannot be traced to a message.
* Runbook §6's symptom said `ss -tn` shows "no connection with the rolled-back node" on the other DSE nodes; the
  rolled-back node's own connection to each of them stays up (corrected).

### Follow-ups, by severity

Runbook (done with this review):
1. **MEDIUM (runbook)** — §3 above: the header, "The procedure in brief", §0, §1, §4 (the repair step, T2, the signs and
   steps after the last rollback with (b)) and §6. *Done (2026-10-09).*

Owner decisions (proposed, decided 2026-10-09):
2. **Owner decision (T2)** — after the first DSE node's restart, wait three minutes after it shows every node `UN`
   before restarting any other DSE node that still shows the rolled-back node `DN` (the runbook marks it pending). For:
   in A50 the other DSE node recovered by itself 1 min 58 s after the restarted node showed every node `UN` (3 min 3 s
   after its restart command; one run), and each avoided restart saves a node's downtime; the wait adds no failed
   request (§2 fact 6). Against: one run; if the other DSE nodes do not recover, the rollback takes three minutes
   longer, once. *Decided (2026-10-09, decision 3an): not as proposed. The owner: "this is fine for the lab, but 3
   minutes it's not a magic number. how does it translate into the runbook?"; with follow-up 3's answer, T2 is a
   health-gated rolling restart of the other DSE nodes, one at a time (the restarted node shows every node `UN` and
   every node shows it `UN`, polled every 10 s), with a 10-minute stop-and-report timeout per gate and no fixed wait;
   decision 3ae's two-minute wait is superseded. Done in the runbook.*
3. **Owner decision (decision 3af)** — after the last rollback with (b), restart every DSE node, the rolled-back ones
   included, (a) only on a sign of refusal, with the corrected signs now in the runbook (a failed repair, `Cannot write
   message <verb> … to legacy node`, the two texts from DSE's source; the two new signs applied ahead of the owner's
   answer and marked pending); (b) in every case; or (c) when any DSE node has an established connection to another DSE
   node's `ssl_storage_port` (`ss -tn`), checked before the repair. Facts: the signs appeared in the one run (A50);
   before the upgrade, with (b), DSE nodes connect to each other on 7000 only (A48, A50 c0); after the restarts, on 7000
   only. Our recommendation: (c), which keeps the restarts conditional but detects the state before anything fails; (b)
   is the simplest. The runbook keeps (a) until the owner answers. *Decided (2026-10-09, decision 3ao): "b: always",
   superseding decision 3af. After the last rollback with internode TLS on DSE 6.9, with or without DSE's legacy TLS
   port (without it, after T0 to T3), every DSE node, the rolled-back nodes included, is restarted behind decision
   3an's gate before any repair, NodeSync or other operation; a DSE node T2 restarted in that rollback counts. Done in
   the runbook. Open with the owner: whether the restart also applies to a last rollback on DSE 6.9 without internode
   TLS (decision 3ao; not validated, the runbook asks for a report there).*

Collector, lab and our questionnaires:
4. **LOW (collector, optional)** — the mechanism of the repair failures (§1): the same section 1 again with `system.log`
   and `debug.log` of every DSE node captured for the repair window. Needed only if the owner wants the cause; the
   runbook's remedy does not depend on it.
5. **LOW (lab)** — `m1-logs.yml` could print the times and the peer of the `Cannot write message … to legacy node` lines
   (it counts them by verb only); `rollback-node.yml` still implements neither T0 nor T1 (decision 3ac).
   *2026-10-09: at the lab's master `264ac25`, `rollback-node.yml` implements T0, T1 and T3 (decision 3ac's update; T2
   stays with the operator, now the rolling restart of decision 3an, while the playbook's header comment still describes
   it as the restarts of the DSE nodes that show the node `DN`: to be updated); the lab has no step yet for the restart
   of every DSE node after the last rollback (decision 3ao). Listed, not implemented.*
6. **LOW (our questionnaires)** — a check after a DSE restart polls every node's view, not the restarted node's only;
   refusal searches include `Cannot write message <verb> … to legacy node`; a section that ends with a repair keeps the
   DSE logs of its window.

## A49 — two data centers on DSE 6.9.26, end to end (received and reviewed 2026-10-09)

**Verdict: Q49 is answered in full (sections 0 to 5) and the captures confirm every result the answer reports. Stage
14's upgrade path without TLS works end to end on two data centers of DSE 6.9.26: preflight aggregate `READY` by data
center and rack, `dc2` then `dc1` one node at a time with the seed last, the forwarding check 25/25 twice (writes
coordinated by DSE into a data center an upgraded node forwards into: the stage 14 fix), a `dc2` rollback with T0, T1
and T3 while `dc1` ran DSE, the flag drop with F3 per data center and F4. In 72 minutes the canary made 56353 writes and
as many reads and 13989 conditional updates at `LOCAL_SERIAL`, with no failure and no wrong read; its only RED reason is
the planned unavailability of each node switched. No OOM kill on the 2048 MB VMs. The read-only captures show no
mismatch between the versions: tokens, host ids, data centers and racks agree in every view, before and in the mixed
phase. `dse_version` `6.8.1` for the upgraded nodes is the value this build gossips on purpose. No `SEVERITY` anywhere.
The run repeats our 6.8.65 development run (same build line, same results). Stage 14's gate is not met yet: TLS between
data centers, the rollback's `LOCAL_SERIAL` path, M2 and M3 across data centers, the canary at `QUORUM` and
`EACH_QUORUM`, the captures for the golden bytes, the rest of the in-JVM tests and the owner's review of the runbook are
open (§7).** Build `48749214c4` (sha256 `e04ab52a…`, `0-build/05-sha256.txt`; the head of `dse-to-cc5-integration` at
Q49's start; its code is that of our 6.8.65 run's `bb5e2c6c93` plus stage 12b's blocking `INTERNODE_TLS`, `3056e75f9b`,
a preflight change that does not act without internode TLS), lab `264ac25`, DSE 6.9.26 `0c77b67`. Answer commits, all
2026-10-09 (CEST): `72839192c7` ("A49: section 0-build", 11:43), `92fda588d2` ("1-fresh", 12:15), `7dd75c0772` ("2-dc2",
12:42), `bf4ad533de` ("3-rollback", 12:57), `0d16bffcd5` ("4-dc1", 13:12), `3460c43cea` ("5-drop", 13:29) and
`0e9032703f` ("A49: final", 13:30, the Completeness row only). The `ci` helper names each commit after the section's
directory, so the subjects read "section 0-build" where Q49 says "section 0": as written. Reviewed against the committed
captures (`collect/answers/captures/q49-6926/`). Rules: **met, with the deviation of A48 and A50**: the answer gives a
date per section (none for sections 3 to 5) and the times the commands write, not each step's UTC time and "as
expected". No password in the committed files (the hits for `password` are task names, `PasswordAuthenticator`,
Vagrant's `Graphics Password: Not defined` and cqlsh's credentials notice). Nothing outside the answer and its captures
is committed; the lab's pointer stays at `8009c3b`. The final check (`AGENTS.md`) finds braces only in pasted outputs
(replication maps, `SUMMARY` lines, table rows); no DSE code in the collector's sentences. Two statements of the answer
differ from its captures (Errata).

### §1. Sections 0 and 1: the build, the cluster, the preflight

* **Section 0.** Commit `48749214c4…` with `s14: 1`; JDK `17.0.19`; `BUILD SUCCESSFUL`, `Total time: 2 minutes 38
  seconds` (the `artifacts` target after `realclean`; the javadoc step's `100 errors`, `100 warnings` are the tree's
  usual javadoc noise, as in Q44's build, and do not fail it); both tarballs listed, `dsepreflight` in the lab's copy,
  host `MEMORY OK` (19535 MB available). As expected.
* **Step 1.1.** `SUCCESS — DSE 6.9.26 deployed.`, every recap `failed=0`, `unreachable=0`, inventory written for
  `topology two-dc` (`01-e2e.txt` l. 343). As expected.
* **Step 1.2.** `node 1 sees UN: 6`, `node 4 sees UN: 6` (both `status` files identical): `dc1` .11 and .12 in `rack1`,
  .13 in `rack2`; `dc2` .14 and .15 in `rack1`, .16 in `rack2`; eight tokens each, `Owns` 100% (replication factor 3 in
  data centers of three). Six `kernel OOM kills 0`. Host 6487 MiB available with the VMs up (and 4987 to 6406 MiB of the
  host's swap in use throughout the run, `*/host-free.txt`); each VM 1963 MB, 427 to 514 MB available with DSE running
  (`02-vm-free.txt`). As expected: DSE 6.9.26 runs on these VMs.
* **Step 1.3.** `system_auth`, `system_distributed`, `system_traces`, `dse_security`, `dse_leases` and `dse_perf` on
  `NetworkTopologyStrategy` with `dc1: 3, dc2: 3`; the eight others `LocalStrategy` or `EverywhereStrategy`. As
  expected (decision 3ai's precondition, set by the lab's roles at the cluster's creation). `lab` is not listed: the
  data set creates it at step 4 (`NetworkTopologyStrategy`, three replicas in each data center, from the lab's
  `dataset.cql.j2`).
* **Step 1.4.** Three recaps `failed=0`; NodeSync `not running` on all six; 24 counts, each table's three equal
  (`types_all` 300, `wide` and `wide_by_v` 5000, `ttl_tomb` 147, the four others 100), through `.11` and `.14` at
  `LOCAL_QUORUM` and at `ALL`. As expected.
* **Step 1.5.** Six lines, nodes 1 to 3 `dc1`, 4 to 6 `dc2`, each run 2.5 to 3.9 s. As expected.
* **Step 1.6.** Six `exit=0; READY (0 blocking, …)` lines with the right data centers and racks; `aggregate.txt`:
  `Reports read: 6, in 2 data centers`, both data centers listed with their nodes and racks, `Result: READY`, `exit=0`;
  `TOPOLOGY_MISMATCH` 0; no OOM kill after the tool. Warnings: `AUTH_CONFIG_CHANGE` and `PROXY_GRANT` on all six,
  `SSTABLE_WITHOUT_TOC` on nodes 2 (`system_auth.roles`, `system_distributed.nodesync_status`) and 3
  (`system_auth.roles`), all expected; no `INTERNODE_TLS` (encryption `none`). Notes: `VIEWS_HANDLED`, `AUTH_REPLICA`,
  `SSTABLES_ONLY`, `LIVE_COMMAND_UNKNOWN`. As expected: the aggregate by data center of stage 14's commit 7 on real
  reports.
* **Step 1.7.** `(5 rows) (1 rows)` on all six; nodes files `728 2381` bytes on all six; `6 endpoints, 0 SEVERITY`. As
  expected; the content in §3.

### §2. Section 2: the canary, `dc2` upgraded, the forwarding check

* **Steps 2.1–2.2.** `MEMORY OK` (6554 MB); canary start `failed=0`, six coordinators on `4.0.0.6926` with their data
  centers, `consistency LOCAL_QUORUM`, `data centers dc1, dc2`, `serial consistency LOCAL_SERIAL`, `RESULT: GREEN`; the
  plan `already on HCD 2.0: []; … data center order dc2, dc1`. As expected.
* **Step 2.3.** `Upgraded 3 node(s): ['dse-node-5.lab', 'dse-node-6.lab', 'dse-node-4.lab']`, four `RESULT: GREEN`
  (preflight gate and one per node). Gate to gate 4 min 7 s to 4 min 47 s per node (10:17:46, 10:21:53, 10:26:40,
  10:31:17 UTC); the canary saw each coordinator away 2 min 16 s to 2 min 32 s (`canary-events.jsonl`). As expected.
* **Step 2.4, the forwarding check.** `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`: through each of the six
  coordinators 100 writes at `EACH_QUORUM`, 100 at `ALL` and 20 counter increments at `ALL`, `errors: {}`, no write
  slower than 1 s; the rows of each read back at `ALL` through the other data center; clean-up done. With `dc2` all on
  HCD 2.0, every write of a DSE coordinator into `dc2` went through an upgraded forwarder and needed the
  acknowledgements of its targets under DSE's own ids: the case of audit item 1, which timed out before the fix. **The
  fix works on DSE 6.9.26.** The canary over the check: 267 writes, no failure.
* **Step 2.5.** `compatstatus` on node 4: `DSE_6`, `6 (3 speaking the pre-4.0 dialect)`, the three `dc1` nodes at `11
  (pre-4.0 dialect)`, itself and its `dc2` peers at `110`, `SAI version pinned : ca, derived from DSE 6.9`, `DSE access
  controls ignored : 0 (found by a LOCAL_QUORUM read)` (the stage 9 check read `system_auth` in its own data center:
  decision 3ai's reading), `schema pull (answered with no schema) 10`. Node 1's `status`: six `UN` in two data centers.
  Canary since the start: 16688 writes and reads, 4072 conditional updates, no failure, no wrong read; RED only for
  `dse-node-4/5/6` unavailable once each (their switches), with the expected `WARNING: mark q49-rollback saved over a
  red report`. Six `OOM kills 0`. As expected.
* **Step 2.6.** All read-only captures taken, every count as expected; no `PLACEMENT MISMATCH` (§3).

### §3. The read-only captures

**`system.peers` and `system.local`, before the upgrade** (`1-fresh/07-peers-n1..6.txt`). Every node lists the five
others; for each of the 30 (observer, peer) pairs, every column the peer's own `system.local` also has (`data_center`,
`rack`, `host_id`, `tokens`, `release_version` `4.0.0.6926`, `dse_version` `6.9.26`, `schema_version` `2d69734f…`,
`server_id`, `rpc_address`, `native_transport_address`, the ports, `graph`, `workload`, `workloads`) is identical to the
peer's own value (checked with a script: 0 differences). `preferred_ip` is `null` everywhere (no `prefer_local`
reconnection: the lab gives each node one address). `native_transport_port_ssl` is `9042`, as `native_transport_port`
(no separate TLS client port). DSE's `system.peers` has 20 columns, its `system.local` 29.

**In the mixed phase** (`2-dc2/06-peers-n4-cc5.txt`, `06-peers-n1-dse.txt`; `dc2` on HCD 2.0, `dc1` on DSE):
* *HCD 2.0 (node 4) about everyone.* `system.peers_v2` (12 columns) and `system.peers` (9 columns) list the five others
  with the `data_center`, `rack`, `host_id` and `tokens` of section 1 (all 20 values equal); the DSE nodes with
  `release_version` `4.0.0.6926` and schema `2d69734f…`, nodes 5 and 6 with `5.0.7.0-SNAPSHOT` and `d326fb3b…` (HCD
  2.0's schema in `DSE_6`: no schema exchange with DSE, by design); `native_address` and `native_port` 9042 for all,
  `preferred_ip` `null`, `preferred_port` `-1` (this tree's `NodesPersistence` writes -1 when there is no preferred
  address, for HCD and DSE peers alike: not a compatibility effect). Node 4's own `system.local` keeps DSE's `host_id`,
  tokens, data center and rack (equal to section 1), `release_version` `5.0.7.0-SNAPSHOT`, `native_protocol_version`
  `5`, `cql_version` `3.4.7`, a new `gossip_generation` (1791541789, 10:29:49 UTC, its HCD 2.0 start).
* *DSE (node 1) about the upgraded nodes.* Its rows of nodes 4 to 6 keep their `data_center`, `rack`, `host_id` and
  `tokens`, and take from gossip `release_version` `5.0.7.0-SNAPSHOT`, `schema_version` `d326fb3b…`, `dse_version`
  **`6.8.1`**, `graph` `False`, `workload` `Cassandra`; `rpc_address` and `native_transport_address` stay the node's
  address. `6.8.1` is what this build gossips to DSE nodes on purpose
  (`cassandra.internode_compatibility_mode.dse_version`, default `6.8.1`, so that DSE sends it the range reads of index
  queries ungrouped; runbook §3b step 6b says DSE's `system.peers` shows it): confirmed on DSE 6.9.26 with two data
  centers. Not a surprise, but a driver that reads `dse_version` sees 6.8.1 for an upgraded node (runbook appendix C).
  `server_id`, `jmx_port`, `storage_port_ssl` and `native_transport_port_ssl` keep the values of the node's DSE days:
  node 4's state as node 1 holds it (`06-gossipinfo-n1-about-n4.txt`) has none of them (no `server_id` in its
  `DSE_GOSSIP_STATE`, no `STORAGE_PORT_SSL`, `JMX_PORT` or `NATIVE_TRANSPORT_PORT_SSL`), so DSE keeps what it stored
  (inferred: DSE's code not read). Harmless here (same values); a driver that used `storage_port_ssl` or `jmx_port`
  of a peer would read DSE-era values.
* So audit item 12's "DSE fills its own `system.peers` rows of upgraded nodes from gossip (A43 Q43.09.4, plausible, not
  checked)" is **confirmed** for the gossiped columns, and the data center and rack of every node agree on both sides,
  which is what the drivers' data-center-aware load balancing reads.

**The nodes files: the two-DC fixture of the next code round.** Where: `collect/answers/captures/q49-6926/`,
`1-fresh/07-nodes-local-n1..6.msgpack` and `1-fresh/07-nodes-peers-n1..6.msgpack` (every node on DSE, 728 and 2381 bytes
each; the directory listings `07-nodes-ls-n*.txt`), and `2-dc2/06-nodes-{local,peers}-n{1,4}.msgpack` (mixed phase: node
1 on DSE, 728 and 2396 bytes; node 4 after its switch, 728 and 2391 bytes). Plain MessagePack, one map (`local`) or one
array of maps (`peers`), decoded here with a stock MessagePack reader: `nodes/local` has the 29 columns of
`system.local` (addresses as 4-byte values, host id and schema version as two 64-bit integers, tokens as 8-byte values);
every entry of `nodes/peers` has the 20 columns of `system.peers`. Checked against the cqlsh rows: in all eight pairs of
files, every node's own data center, rack, host id, tokens, `release_version` and `dse_version`, and every peer's data
center, rack, host id and tokens, are those of `system.local` and `system.peers` (0 differences). Node 4's files after
the switch are DSE's: `nodes/local` byte-identical to section 1 (rewritten at 10:28, DSE's drain), `nodes/peers` written
by DSE at 10:25 with nodes 5 and 6 already at `5.0.7.0-SNAPSHOT`, `6.8.1` and `d326fb3b…` (node 6's switch); beside them
HCD 2.0's `.imported-by-cc5-<host id>` marker and, in `metadata/`, `dse-peers-seen` and `dse-upgrade-in-progress`. So
the stage 3 import ran on a DSE `nodes/peers` that already held upgraded peers, and node 4 started with the right data
centers and racks (compatstatus, status). For the code round: copy the six section 1 pairs (and node 4's mixed pair: DSE
peers of both releases) into `test/data/dse-compat`, documented in a section of its `README.md` as the other fixtures
(DSE 6.9.26, A49, two data centers of three nodes, racks of two and one), and test the import of a node of each data
center (audit §4, the item "the data center and rack imported from DSE's nodes files with two data centers").

**`gossipinfo`** (`1-fresh/07-gossipinfo-n4-dse.txt`; `2-dc2/06-gossipinfo-*.txt`). Six endpoints and no `SEVERITY` in
all four files: before any upgrade (node 4 on DSE), node 4 as DSE just before its switch (nodes 5 and 6 upgraded), node
4 on HCD 2.0, node 1 on DSE. **Audit item 13 confirmed: DSE gossips no `SEVERITY`.** `DSE_GOSSIP_STATE`: on DSE nodes,
`dse_version` `6.9.26` with `server_id`, `health` and the SAI index status; on upgraded nodes, as DSE sees them,
`{"cluster_name":"dse-lab","dse_version":"6.8.1","graph":false,"workload":"Cassandra","workloads":"Cassandra",
"active":"true","partitioner_name":…}`. `NET_VERSION`: DSE nodes gossip `1536` (DSE's relative version 6 in the top
byte), seen so by DSE and by HCD 2.0; upgraded nodes gossip `12` (`DseCompat.NET_VERSION_PUBLISHED`, `VERSION_40`), seen
so by DSE (node 1, and node 4 before its switch about nodes 5 and 6) and by HCD 2.0, while `compatstatus` gives their
messaging version among themselves as `110`. Node 1's block about node 4 (`06-gossipinfo-n1-about-n4.txt`): `STATUS`
`NORMAL`, `SCHEMA` `d326fb3b…`, `DC dc2`, `RACK rack1`, `RELEASE_VERSION 5.0.7.0-SNAPSHOT`, `INTERNAL_IP`,
`NATIVE_TRANSPORT_ADDRESS`, `DSE_GOSSIP_STATE` (above), `NET_VERSION 12`, `HOST_ID`, `NATIVE_TRANSPORT_READY`,
`NATIVE_TRANSPORT_PORT 9042`, `STORAGE_PORT 7000`, `TOKENS`: the DSE-ordinal states stage 8 translates, nothing of HCD
2.0's own (`STATUS_WITH_PORT`, `SSTABLE_VERSIONS`, `INDEX_STATUS` are not sent to DSE). Two things an operator reading
`gossipinfo` on an upgraded node meets: DSE's own states appear under the names their ordinals have in HCD 2.0
(`X_11_PADDING` for `DSE_GOSSIP_STATE`, `X2` to `X7` for DSE's client, storage and JMX ports and its schema
compatibility version; the runbook names `X_11_PADDING` only for the flag drop, §5); node 4 shows the DSE nodes without
`INTERNAL_IP` and `RPC_ADDRESS` but with the `INTERNAL_ADDRESS_AND_PORT` and `NATIVE_ADDRESS_AND_PORT` stage 8 builds
from them; and it shows its upgraded peers 5 and 6 without `STATUS`, `INTERNAL_IP` and `RPC_ADDRESS` (only
`STATUS_WITH_PORT` and the address-and-port states: the upstream filter of pre-4.0 states,
`EndpointState.filterMajorVersion3LegacyApplicationStates`) but with `X2` and `X4` (the ports they gossip for DSE
peers), while it shows its own legacy states. Both cosmetic, both expected.

**`getendpoints` and `ring`.** The six lines list `192.168.57.11` to `.16` for keys 0, 3 and 7 of `lab.wide`, through
node 1 (DSE) and node 4 (HCD 2.0), each raw output in the same order through both (`distinct replica lists: 1`): every
key on every node, as replication factor 3 in data centers of three nodes forces. `ring pairs: 48 48, differences: 0`,
and the 48 tokens of the ring are the 48 of the six `system.local` rows, each with its owner (checked). HCD 2.0 prints
`Owns` `?` (the upstream note: non-system keyspaces differ in replication), DSE 100.00%. So both versions agree on the
token ring and the nodes, in both data centers; the rack rule (a rack of two and a rack of one, with replication factor
2) never ran, as Q49 said: the placement check on keyspaces of replication factor 1 and 2 stays for the next round.

**Surprises: none.** Nothing differs between the versions where Q49 asked to look. The points that need a sentence
somewhere (runbook proposal, audit §8): DSE keeps DSE-era values of the columns an upgraded node no longer gossips;
`gossipinfo` on an upgraded node shows DSE's states under HCD 2.0's ordinal names.

### §4. Section 3: the rollback of `dse-node-5`

* **Steps 3.1–3.2.** 10:48:06 → 10:50:21 UTC, `failed=0`; `T0 start_native_transport was true, set to false`, `T1
  statusbinary not running`, `internode_encryption none: the case of runbook section 4 does not apply`, one `LISTEN`
  line on `192.168.57.15:7000`, `every node sees every node UN` with the six nodes (T3 polled twice before). Before the
  restore the lab drained node 5's hints (`HCD 2.0 hints files left=0`) and restored 30 table directories from
  `pre-cc5-20261009T101828Z`. The Paxos steps 5 and 6 were skipped (not in Q49). The canary saw node 5 away 2 min 2 s
  (10:48:13 → 10:50:15). One lab blemish: `[WARNING]: … 'lab_rollback_hold_file' is undefined` in the name of a skipped
  task (`rollback-node.yml:470`): cosmetic (follow-up 8). As expected. Node 5 is a non-seed DSE node starting while its
  data center's seed (node 4) ran HCD 2.0 and `dc1`'s seed (node 1) ran DSE: it rejoined (part of the seeds item, §7).
* **Step 3.3.** Verify `failed=0`. Canary since `q49-rollback`: 11243 writes and reads, 2811 conditional updates, no
  failure, no wrong read; RED only for node 5 once, with the expected mark warning. `m1-logs`: `failed=1` on node 5
  only, `unreachable=0` everywhere, the only failed task `Assert no DSE node logged a handshake error`; node 5's report
  `handshake_errors=2` with one ERROR message, `InboundHandshakeHandler.java:124 - Unexpected error while negotiating
  internode protocol handshake` (2), both at 10:49:17 (.408 and .438), after the rollback's start, and the only two in
  node 5's whole log (`03b-handshake-errors.txt`); no ERROR on the five other nodes. Nodes 4 and 6 each identified
  node 5 as DSE once (10:49:17.382 and .407). **As expected under decision 3al**: two lines, two upgraded peers. Which
  peer each line belongs to is not shown: the three lines `grep -A3` keeps after each ERROR are its stack trace
  (`IndexOutOfBoundsException: readerIndex(13) + length(16)`, resp. `length(14)`, `exceeds writerIndex(19)`), not a
  peer; Q49 said they name it (Errata, ours). Two distinct messages arrived (different lengths), and two upgraded peers
  dialed: one per peer is the likely reading, not shown. Same count as our 6.8.65 run (`handshake_errors=2` on the
  rolled-back node, none elsewhere).
* **Steps 3.4–3.5.** `Upgraded 1 node(s): ['dse-node-5.lab']`, `RESULT: GREEN` (the gate file rewritten, 10:56:27); node
  5 held no DSE hints file at the re-upgrade (it ran DSE about four minutes, 10:49 to 10:53, every peer up); six `OOM
  kills 0`. As expected.

### §5. Sections 4 and 5: `dc1`, the flag drop, the end

* **Steps 4.1–4.2.** `MEMORY OK` (6116 MB); `Upgraded 1 node(s): ['dse-node-2.lab']`, `RESULT: GREEN`. As expected.
* **Step 4.3, the forwarding check again.** Coordinators 1 and 3 on DSE, 2 on HCD 2.0 (`dc1` partly upgraded), `dc2` all
  upgraded: `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`. As expected: DSE coordinators into an upgraded data
  center, and upgraded coordinators into a mixed one, all acknowledged. Whether a DSE node forwarded any write to node 2
  (DSE's own forwarder towards an upgraded target, a lab item of code round 1) is likely, not shown: the check does not
  record the forwarder.
* **Step 4.4.** `Upgraded 2 node(s): ['dse-node-3.lab', 'dse-node-1.lab']`, two `RESULT: GREEN` (11:06:20, 11:10:52).
  As expected.
* **Step 4.5.** Canary since `q49-reupgrade`: 15390 writes and reads, 3847 conditional updates, no failure, no wrong
  read; RED for nodes 1, 2, 3 and 5 once each (node 5: its re-upgrade). Six `OOM kills 0`. As expected.
* **Step 5.1.** `drop-compat.yml` `failed=0`; restarts in `NONE`, one at a time, nodes 1 to 6 (11:12:56 to 11:25:02;
  46 to 51 s away each), the SAI pin removed from each; eight `RESULT: GREEN` (data-center preflight, six nodes, final);
  then F3, `dc1` then `dc2`: on each node `10 repair command(s) (one per keyspace)` in 3.9 to 5.8 s and
  `system_distributed` in 2.5 to 4.3 s, each with `Repair completed successfully` (the last at 11:27:22); F4: the
  index had 0 rows, the 12 (resource, role) pairs of `role_permissions` are in it through all six nodes, `RESULT: 6
  passed`. As expected. At node 1's first start in `NONE` (11:13:41–42) the canary saw three HCD 2.0 schema versions
  within a second (`b1e331b2…` on node 2, `81af3925…` on node 4, `19d194a3…` on node 5), then one, `b1e331b2…`, on all
  six at the end: the additions to the replicated system keyspaces that `DSE_6` defers to the first start in `NONE`
  (`StorageService.setUpSystemKeyspace`), spreading. Expected; our 6.8.65 run saw one change at the same point.
* **Step 5.2.** Verify `failed=0`, schema `b1e331b2…` on all six. Canary-stop `failed=0`; since the start: **56353
  writes and reads, 13989 conditional updates (14089 serial reads), no failure, no wrong read**; `dc1` 28524 and 7079,
  `dc2` 27829 and 6910 (balanced: our 6.8.65 run's uneven conditional updates, 8900 against 4270, are gone with the
  canary fix); RED reasons only `coordinator … was unavailable`: twice for nodes 1, 2, 3, 4 and 6 (upgrade, flag drop),
  four times for node 5 (upgrade, rollback, re-upgrade, flag drop), 14 in all, the sum of the windows (3 + 1 + 4 + 6).
  Six `OOM kills 0`. As expected.

### §6. What the run measured beyond its checks

* **Hints DSE held for upgraded nodes** (the audit's item 10 and test 7; `hints-before-*.yml`,
  `hints-conversion-*.txt`). Each DSE node held one file per upgraded node from that node's switch until its own
  upgrade, converted and delivered at its first HCD 2.0 start, none dropped: node 6 one file (for 5, 232 hints, 22309
  bytes), node 4 two (457 hints), node 2 three (620), node 3 four (832), node 1 five (1032); 187 to 235 hints and 18 to
  22 KB per file, the writes of the canary and the forwarding check while the node was away. With one data center at a
  time this is the worst case of decision 3aj, and it is small at this load (the runbook quotes about 60 KB per DSE node
  for each switch under the 6.8.65 lab's canary; the loads differ). `dc1`'s files for node 5's first switch (10:19) were
  gone by their upgrades, while their files for nodes 4 and 6 stayed: consistent with DSE delivering what it held for
  node 5 once node 5 ran DSE again at the rollback (runbook §4: "Expect DSE to deliver the hints it held for the node"),
  inferred, the hints directories were not listed in between. The sizes of the hints directories and the time per node
  of the audit's test 7 are not captured as such; the time per node is in §2 (4 to 5 minutes, gate to gate, under the
  lab's automation).
* **Schema pulls** (audit item 14; from the `compatstatus` in each gate's log report). Each upgraded node's count,
  stable from the gate after its start to the end of the mixed phase: node 5 15 (five DSE peers at its start), node 6 12
  (four), node 4 10 (three), node 5 after the re-upgrade 9 (three), node 2 6 (two), node 3 3 (one), node 1 none: **about
  three per DSE node of either data center at each upgraded node's start (node 4, `dc2`'s seed: 10 with three), none
  afterwards**. That fits A44 (6 with two DSE peers) and our 6.8.65 run (node 4: 10); no data-center filter, as audit
  item 14 says. Counts per DSE node and reason (the audit's test 11) are not taken.
* **Time.** The mixed phase took 53 minutes for six nodes and a rollback (10:17:46 to 11:10:52), the flag drop about 13
  minutes (11:12:43 to 11:26:13), F3 one minute: small numbers, as decision 3ak expects.

**Our 6.8.65 development run** (2026-10-08, build `bb5e2c6c93`, lab `two-dc`, then `264ac25`; scratch captures
`r14/`, `r14b/`, summarised in `HISTORY.md`): the same steps without the read-only captures. The same results where
both looked: forwarding check 25/25 at both points, `handshake_errors=2` on the rolled-back node and none elsewhere,
the same hints files per node (5, 3, 4, 2, 0, 1), `schema pull (answered with no schema) 10` on node 4, 53088 writes
and reads and 13170 conditional updates with no failure and no wrong read; and a second, shorter run (`r14b`, 10659
writes, no failure) with the lab's refusal of a plan that starts `dc1` while `dc2` is partly upgraded.

### §7. The stage 14 gate

The gate (decision 3ak, `plan/stages.md` stage 14, "Gate" and its update of 2026-10-08), item by item, with A49 and our
6.8.65 run:

| Gate item | Status | Evidence, or what is left |
|---|---|---|
| The whole upgrade, one data center at a time, seeds last | **met** | A49 sections 2 and 4; 6.8.65 run |
| The flag drop with its repair (F3 per data center), F4 | **met** | A49 section 5; 6.8.65 run |
| Zero failed canary requests, no wrong read, only the node switched unavailable | **met at `LOCAL_QUORUM`/`LOCAL_SERIAL`** | 56353 and 13989 (A49), 53088 and 13170 (6.8.65); the canary at `QUORUM` and `EACH_QUORUM` is open |
| A rollback | **met without the `LOCAL_SERIAL` path** | T0, T1, T3 as a rehearsal (no TLS); `dsepreflight --paxos-rollback` and the reads of §4 steps 5–6 on two data centers: open |
| M1 across data centers (handshake, gossip) | **met without TLS** | §2–§3: dialect 11 both ways, gossip and `system.peers` consistent, `internode_compression: dc`; with TLS, and the packet capture of the cross-DC handshake: open |
| M2 per data center and across | **partly** | the forwarding check (writes at `EACH_QUORUM` and `ALL` through all six coordinators, reads at `ALL` through the other data center), counts at `LOCAL_QUORUM` per data center and at `ALL`; reads and paging at `QUORUM` and `EACH_QUORUM`: open |
| M3 per data center and across | **partly** | conditional updates at `LOCAL_SERIAL` (canary), counters at `ALL`, hints converted and delivered; `SERIAL` across data centers, logged batches, views (DSE's old-entry deletions in the other data center): open |
| `internode_compression: dc` across data centers | **ran, without TLS** | traffic across data centers in both directions with no failure; the framing itself is not captured |
| Internode TLS `dc`, then `rack`, with DSE's legacy port; once without it (T0–T3) | **open** | the next two-DC round |
| Captures of the cross-DC handshake and of DSE's `FWD_TO`/`FWD_FRM` (golden bytes) | **open** | the next two-DC round |
| In-JVM two-DC tests green (without audit items 8 and 9) | **partly** | code round 1 green; open: the stage 9 check with `system_auth` on `SimpleStrategy` and `NetworkTopologyStrategy`, placement across data centers and racks, the import of two-DC nodes files (A49's fixture, §3); `prefer_local` reconnection, moved to the lab by code round 1 (not possible in-JVM: no gossip, one address per node) without an owner decision: it needs one (follow-up 3) |
| The multi-DC runbook sections reviewed by the owner | **open** | proposal: audit §8 |

**Judgement: the gate is not met.** What A49 and the 6.8.65 run establish is decision 3ak's core, "the story works end
to end at small scale with two data centers", for clusters without internode TLS: twice, on DSE 6.9.26 and 6.8.65, with
the stage 14 fix shown working where it matters. What is left is TLS between data centers, the rollback's `LOCAL_SERIAL`
path, M2 and M3 across data centers, the canary at `QUORUM` and `EACH_QUORUM`, the captures, three in-JVM items (and the
in-JVM `prefer_local` item, for an owner decision, follow-up 3) and the owner's review.

**The items Q49 left out ("Not in Q49"), and the runbook's one-data-center limitation.** Our recommendation, for the
owner (follow-up 1 below):

*Blocking* (the runbook should not claim several data centers before they run):
* **B1. The rollback's `LOCAL_SERIAL` path** (§4 steps 5 and 6 on two data centers: `--serial-consistency` per
  keyspace, `LOCAL_SERIAL` reads through a node of the rolled-back node's data center). Every rollback runs these steps;
  their data-center rules have run in unit tests only (`PaxosRollbackTest`); a read at the wrong level can replay an
  old proposal over a newer committed value, silently. Cheap: one more rollback in the next round, with LWTs written at
  `LOCAL_SERIAL` and `SERIAL`.
* **B2. Internode TLS between data centers** (`dc`, then `rack`; DSE's legacy port on; a rollback; through the flag
  drop): blocking for clusters with internode TLS only. Audit item 9 is high risk, the runbook's TLS rules are
  required steps (DSE's legacy port, decisions 3ab, 3ad, 3ao), and with `dc` the DSE nodes that encrypt towards a
  rolled-back node are those of the other data centers: never run. Without B2, the revision can lift the limitation only
  for clusters without internode TLS, keeping several data centers with internode TLS out of scope. (Which DSE nodes
  T2 restarts across data centers with `dc` is a question for the owner, follow-up 4; decision 3ao's restart of every
  DSE node after the last rollback stays.)

*Not blocking* (listed as "not validated" in the revision, each where it applies):
* M2 and M3 across data centers in the lab at `QUORUM`, `EACH_QUORUM` (reads, paging) and `SERIAL`, logged batches and
  views across data centers: the in-JVM tests of code round 1 cover the paths with HCD 1.2 for DSE; A49 covered writes
  at `EACH_QUORUM` and `ALL` through every coordinator and `LOCAL_SERIAL`; DSE's own old-entry view deletions across
  data centers stay unverified;
* the canary at `QUORUM` and `EACH_QUORUM` (A49's forwarding check wrote at `EACH_QUORUM` and `ALL` through every
  coordinator);
* placement on keyspaces of replication factor 1 and 2 with racks of two and one (the ring is identical through both
  versions, §3; "a rack with more than one node" stays not validated, as today);
* seeds: A49's rollback started a non-seed DSE node whose data center's seed ran HCD 2.0 (it rejoined through `dc1`'s
  DSE seed); a DSE node started while every seed of the cluster runs HCD 2.0 stays not validated, as today (with seeds
  last in each data center and one data center at a time, it can happen only after the last data center's seed, with
  no DSE node left but a rolled-back one);
* the held hints per node at scale (A49: 18 to 22 KB per switch per DSE node at the lab's load, §6) and the time per
  node at scale (decision 3ak: cloud VMs later);
* the schema-pull counts per DSE node and reason (A49: about three per DSE node at each upgraded node's start, §6);
* `prefer_local` reconnection, `Ec2MultiRegionSnitch` across regions, a data center outage during the mixed phase,
  several data centers on DSE 6.8 (decision 3k), the golden bytes of `FWD_TO`/`FWD_FRM` (a test artefact, not a runbook
  step).

### §8. The multi-DC runbook revision (proposed; applied 2026-10-10 as `RUNBOOK.md` 1.1)

*Applied 2026-10-10 as `RUNBOOK.md` 1.1, in variant (b) after A51 (decisions 3ap and 3au; audit §8 says how).*

Written out in `plan/stage14-multidc-audit.md` §8, ready to apply in one step once the owner decides. In brief: the
header's Scope becomes one or more data centers on DSE 6.9 (several on DSE 6.8 not validated), with the topology run and
the TLS clause of follow-up 1; Validated gains A49 and the 6.8.65 run; §0's first bullet loses "one data center" and
gains the rules below; §1 gains the forwarding fix in the build requirement, a precondition for several data centers
(decision 3ai: `system_auth`, `system_distributed`, `system_traces` and DSE's replicated keyspaces on
`NetworkTopologyStrategy` with replicas in every data center, by `ALTER KEYSPACE` before item 0, with the NodeSync flags
of their tables off first and a repair of each altered keyspace on every node right after) and the aggregate by data
center with no `TOPOLOGY_MISMATCH`; §3 gains the order across data centers (decision 3aj: one data center at a time, one
node at a time, seeds last in each, never a node of another data center while one is partly upgraded; our proposals, for
the owner: a data center with a rolled-back node finished first, and no step while a data center is down), the gates on
every node of every data center with counts at `ALL` and at `LOCAL_QUORUM` through each data center, and the expected
load from A49 (hints and schema pulls); §4 keeps the multi-DC Paxos marks until B1 runs; §5 runs F1 and F2 over every
data center (the schema version changes at the first start in `NONE`: several versions for a few seconds, then one) and
F3 data center by data center; appendix C makes the data-center-aware load balancing, `LOCAL_QUORUM` and `LOCAL_SERIAL`
the rule. The "not validated" list is §7's, item by item.

### Verdicts

| Item | Verdict | Notes |
|---|---|---|
| Section 0 | **AS EXPECTED** | `48749214c4`, sha256 `e04ab52a…`, JDK 17.0.19. |
| Section 1 steps 1–2 | **AS EXPECTED** | Six `UN` in two data centers, racks of two and one; no OOM kill on 2048 MB VMs. |
| Section 1 steps 3–6 | **AS EXPECTED** | Six keyspaces on `NetworkTopologyStrategy` 3+3; counts equal through three paths; aggregate `READY` by data center, no `TOPOLOGY_MISMATCH`. |
| Section 1 step 7 | **AS EXPECTED, NO MISMATCH** | 30 peer views equal to the peers' own rows; nodes files equal to the rows; no `SEVERITY`. §3. |
| Section 2 steps 1–3 | **AS EXPECTED** | Four GREEN gates; 4 to 5 min per node. |
| Section 2 step 4 (forwarding) | **AS EXPECTED: THE FIX WORKS** | 25/25 with `dc2` all upgraded. |
| Section 2 step 5 | **AS EXPECTED** | 16688 writes and reads, 0 failures; RED for the three switches only. |
| Section 2 step 6 | **AS EXPECTED, NO MISMATCH** | `dse_version` 6.8.1 by design; DSE-era values kept in non-gossiped columns; ring and replicas identical. §3. |
| Section 3 (rollback) | **AS EXPECTED (decision 3al)** | T0, T1, T3; 2 handshake ERRORs for 2 upgraded peers (per-peer attribution not shown); 0 failures. §4. |
| Section 4 | **AS EXPECTED** | Forwarding 25/25 with `dc1` mixed; 15390 writes and reads, 0 failures. |
| Section 5 | **AS EXPECTED** | Eight GREEN gates, F3 per data center, F4 6/6; final canary 56353/13989, 0 failures, 0 wrong reads. |
| Stage 14 gate | **NOT MET** | Blockers B1 and B2 and the open gate items of §7. |

### Contradictions resolved and new

None new. Two lab checks of the audit closed: item 13, DSE gossips no `SEVERITY` (DSE 6.9.26, two data centers); item
12, DSE fills its `system.peers` rows of upgraded nodes from gossip, and every node's data center and rack agree in
both products' tables (A43 Q43.09.4, "plausible, not checked", now seen).

### Errata

The answer:
* Step 2.1: "Preflight result: `RESULT: GREEN`": the line is the canary start's own report (`01-canary-start.txt`);
  the canary's preflight gate (`canary-preflight.txt`) comes with step 2.3.
* Step 3.3, "corresponding to upgraded nodes `dse-node-4` and `dse-node-6` initially dialing with 4.0 handshake": the
  captures do not attribute the ERRORs to peers (the lines after each are its stack trace), and node 4's `Identified …
  (DSE-flagged first handshake message)` records node 5's own handshake to node 4, not a dial by node 4. The count, two
  for two upgraded peers, is what decision 3al checks.

Not errors, not said: the canary's three transient HCD 2.0 schema versions at the first start in `NONE` (§5); the lab's
template warning in `02-rollback.txt` (§4).

Our documents (2026-10-09):
* Q49 section 3 step 3 said "in `03b-handshake-errors.txt` (the last line), where the lines after an ERROR name the
  peer"; `grep -A3` keeps the exception's stack trace, so the check "no two ERRORs name the same peer" could not be made
  (a capture with the DEBUG log or the connection lines around each ERROR would be needed).
* Q49's "Not in Q49" listed the schema-pull counts and the held hints per node; the standard captures give both per
  node (§6): partly answered, not as the audit's tests 7 and 11 ask.

### Follow-ups, by severity

Owner decisions (proposed):
1. **Owner decision (the one-data-center limitation)** — lift it (a) now, for clusters without internode TLS, with the
   rollback's `LOCAL_SERIAL` path marked not validated (B1 accepted as a gap), or (b) after the next two-DC round has
   run B1 and B2, applying audit §8 in one step. Our recommendation: (b); the next round can carry both at little cost,
   and the runbook stays "not for production" either way (decision 3q).
2. **Owner decision (the next two-DC round)** — its scope: B1 and B2 (blocking), then, as the gate asks, M2 and M3
   across data centers, the canary at `QUORUM` and `EACH_QUORUM`, placement on keyspaces of replication factor 1 and 2,
   the captures of the cross-DC handshake and of `FWD_TO`/`FWD_FRM`, and the seeds test. Our recommendation: all of it,
   in two sections per TLS setting as Q49 did, on the same VMs (no OOM kill in A49).
3. **Owner decision (in-JVM `prefer_local`)** — stage 14's in-JVM test list has the `prefer_local` reconnection; code
   round 1 found it not possible in-JVM (no gossip, one address per node, no real connections to HCD 1.2) and moved it
   to the lab, but the gate excludes only audit items 8 and 9 (decision 3ah). Lab only (as for 8 and 9), or kept in the
   in-JVM gate? Our recommendation: lab only, listed "not validated" until a lab with two addresses per node runs it.
4. **Question for the owner (TLS restarts with `dc`)** — with `internode_encryption: dc`, only the DSE nodes of the
   other data centers encrypt towards a rolled-back node; whether T2 should restart only those is open until B2 runs.
   Decision 3ao's restart of every DSE node after the last rollback is not narrowed by it (audit §8.3).

Code (next code round, stage 14):
5. **MEDIUM (code)** — the in-JVM test of the import of two-DC nodes files, from A49's fixture (§3; into
   `test/data/dse-compat`, documented in its `README.md`), with the other two open in-JVM items (the stage 9 check on
   `SimpleStrategy` and `NetworkTopologyStrategy`, placement across data centers and racks).

Runbook:
6. **MEDIUM (runbook)** — audit §8, after follow-up 1. Not applied. *Done 2026-10-10: `RUNBOOK.md` 1.1 (decision
   3au).*
7. **LOW (runbook)** — in the revision: an upgraded node's `gossipinfo` names DSE's states `X_11_PADDING` and `X2` to
   `X7` during the mixed phase too; DSE's `system.peers` keeps DSE-era `server_id`, `jmx_port`, `storage_port_ssl` and
   `native_transport_port_ssl` for upgraded nodes; the schema version changes at the first start in `NONE` (several
   versions for a few seconds, then one).

Lab and our questionnaires:
8. **LOW (lab)** — `rollback-node.yml:470` uses `lab_rollback_hold_file` in a task name, which warns when the variable
   is undefined; the rest of A50's lab follow-up 5 stands.
9. **LOW (our questionnaires)** — a per-peer check of the rollback's handshake ERRORs needs each ERROR with the
   connection lines around it (or the DEBUG log), not `grep -A3`; the hints directories listed on every DSE node at each
   gate if the held hints are to be measured as the audit's test 7 says.

## A51 — two data centers with internode TLS and the rollback's Paxos steps, DSE 6.9.26 (received and reviewed 2026-10-09)

**Verdict: Q51 is answered for the `dc` cluster (sections 0 to 5); section 6 (`all`) was not run, as Q51 allows ("If you
have less than 3 hours, stop here"). The captures confirm every result the answer reports, with four slips in the
answer's own sentences (Errata). Both of stage 14's blockers are met for `internode_encryption: dc` on DSE 6.9.26, with
the limits below. B1: the first rollback of `dse-node-5` ran runbook §4 steps 5 and 6 as written on the designed open
rounds (`READS_LISTED`, 62 partitions), every `SERIAL` and `LOCAL_SERIAL` read through `dse-node-4`, a DSE node of
`dc2`, without a retry, and 47 of 47 checks passed after it: the value a quorum accepted kept, the proposal of the node
alone gone, the snapshot's proposal not back. The designed cases ran once. The second rollback ran steps 5 and 6 on the
live workload's 90 open rounds (the canaries'), and the later checks (47/47 twice more) re-read the values. B2 (`dc`):
TLS between the data centers, plain inside each, through `dc2`'s upgrade with DSE's legacy port on, a rollback with it
and a rollback without it (T0 to T3, T2 included); `dc2` was then finished with the legacy port still off, not the
required setting (§4). The forwarding check passed 25/25 twice. The three canaries made 79737, 42482 and 42412 writes
and as many reads, with 19836, 10572 and 10552 conditional updates, at `LOCAL_QUORUM`/`LOCAL_SERIAL`, `QUORUM`/`SERIAL`
and `EACH_QUORUM`/`SERIAL`. No request failed and no read was wrong; no OOM kill. T2 with `dc`: at its check, about 30 s
after DSE's start, every node showed the rolled-back node `DN`, the DSE node of its own data center and the upgraded
`dse-node-6` included, which does not match decision 3at's expectation. Whether the theory is wrong or the check fell
inside DSE's gossip-settle window is open (§3). One restart (`dse-node-1`) was made; the other three DSE nodes showed
the node `UN` at their turn and were not restarted. Whether that restart was needed is not settled. Stage 14's gate:
decision 3ap's condition (B1 and B2 run and reviewed) is met for `dc`. Lifting the one-data-center limitation waits for
the owner's answer on the not-validated list (`all` across data centers on DSE 6.9, `rack`, the second data center's
upgrade and the flag drop with internode TLS, finishing a data center with the legacy port on, §5). The gate as a whole
stays not met.** Build `48749214c4` (Q49's, no code change since; sha256 `e04ab52a…`, `0-build/sha256.txt`), lab
`0deb724`, DSE 6.9.26 `0c77b67`. Answer commits, all 2026-10-09 (CEST): `93564da2a3` ("A51: section 0-build", 20:56),
`d2e716d92a` ("dc-1-fresh", 21:32), `e8e757ad5d` ("dc-2-dc2", 21:57), `ec5db0ec48` ("dc-3-rollback", 22:23),
`bcd290249b` ("dc-4-t2", 23:00), `2518d922db` ("dc-5-finish", 23:16) and `d49d82b4c4` ("A51: final", 23:17, the
Completeness row only). Reviewed against the committed captures (`collect/answers/captures/q51-6926/`). Rules: **met,
with the deviation of A48 to A50**: the answer gives the times the commands write, not each step's UTC time and "as
expected". No password in the committed files (the hits are task names, the TLS check's `no password` headers,
`keystore_password` as a key name in the preflight's remedy and Vagrant's `Graphics Password: Not defined`). Nothing
outside the answer and its captures is committed; the lab's pointer stays at `8009c3b`. The final check (`AGENTS.md`)
finds no code in the collector's sentences.

### §1. Sections 0 to 2: the build, the cluster with TLS, `dc2` partly upgraded

* **Section 0.** `no code change since 48749214c4f`, the tarball's sha256 `e04ab52a…` and `1` (`dsepreflight` in it).
  As expected.
* **Section 1.** `SUCCESS — DSE 6.9.26 deployed.`, every recap `failed=0`; six `UN` seen from node 1 and node 4.
  Node 1's `server_encryption_options` has `internode_encryption: dc`, `enable_legacy_ssl_storage_port: true`, client
  authentication and endpoint verification, the two `.p12` stores, and node 1 listens on 7000 and 7001. Both Paxos
  keyspaces are on `NetworkTopologyStrategy` 3+3 (`RESULT: 2 passed`); the 24 counts are equal; six repair lines, six
  `READY`, aggregate `Reports read: 6, in 2 data centers`, `Result: READY`. `INTERNODE_TLS` on all six is a warning,
  with the settings to carry (decision 3am: the legacy port is set). Other warnings: `AUTH_CONFIG_CHANGE`,
  `PROXY_GRANT`. The TLS check's six DSE lines show `internode_encryption dc`, the legacy port `true`, both ports
  listening and six `UN`. As expected.
* **Section 2.** Three canaries `GREEN` at the start with the expected consistencies (`LOCAL_SERIAL` in `lab.canary`,
  `SERIAL` in `paxos_serial.canary`). The snapshot's proposal is on node 5 only (`proposal` newer than `commit_at`,
  v1536, 61 bytes, `paxos-before.txt`); it went into `pre-cc5-20261009T194015Z`. `Upgraded 2 node(s):
  ['dse-node-5.lab', 'dse-node-6.lab']`, three `GREEN` gates. The TLS check passed (`failed=0`: the playbook asserts
  the encryption each pair needs). Each upgraded node lists `connected from 192.168.57.11 192.168.57.12
  192.168.57.13 on 7001` (the `dc1` DSE nodes over TLS on HCD 2.0's `ssl_storage_port`) and reaches every peer on 7000;
  `dse-node-4` reaches both on 7000 (plain inside `dc2`). Some `dc1` DSE nodes also hold a connection to an upgraded
  node's 7000 (node 2 to .16, node 3 to .15), as some pairs did in A48 and A50 (facts, not judged). As expected.
* **Section 2, the forwarding and its capture.** `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`. The capture
  inside `dc2` counts **`192.168.57.14 -> 192.168.57.15:7000  813 packet(s) with FWD_FRM`** and `… -> .16:7000 814`:
  DSE's own forwarder (`dse-node-4`) sends forwarded writes to upgraded nodes of its data center, on DSE 6.9.26. A49
  could not show this (A49 §5); our 6.8.65 run showed 886 and 889. The upgraded nodes forward to `dse-node-4` too (685
  and 866 packets from .15 and .16). The pcap files are kept by the collector (sizes and sha256 in the answer). The
  canaries since the start: 15118, 8193 and 8237 writes and reads, no failure; RED only for nodes 5 and 6, once each.
  Six `OOM kills 0`.

### §2. Section 3: the rollback with steps 5 and 6 (B1) and with DSE's legacy port (B2)

* **The open rounds** (`paxos-open-c.txt`, `paxos-open-qm.txt`). 2000 committed on partition 30 through `dse-node-6`
  while `dse-node-4` was down, read back at `LOCAL_SERIAL`; `RESULT: 8 passed`. In `system.paxos`, `paxos_local` id 10
  has the open proposal on nodes 5 and 4: two of `dc2`'s three replicas, a `LOCAL_SERIAL` quorum. `paxos_serial` id 10
  has it on nodes 5, 4, 1 and 2: four of six, a `SERIAL` quorum (in both ids 10, v12 on HCD 2.0, v1536 on DSE). Both
  ids 20 have it on node 5 alone (v12). The canaries: RED only for node 4 (stopped by the step). As expected.
* **The rollback** (20:06:03 → 20:08:41 UTC, `failed=0`). Step 5: `exit=0`, `READS_LISTED (62 partitions …; 29 at
  SERIAL, 33 at LOCAL_SERIAL; 0 …)`. The report reads both data directories and the snapshot, and lists `paxos_local.px`
  10, 20, 30 at `LOCAL_SERIAL` (`replication factor in data center dc2 3`), `paxos_serial.px` 10, 20 at `SERIAL` (`total
  replication factor 6`), and the canaries' own open rounds (30 in `lab.canary`, 27 in `paxos_serial.canary`). Step 6:
  `via dse-node-4.lab (192.168.57.14): 29 reads, 29 results, 0 error line(s)` and the same with 33, with no retry (no
  retry line in the play's output; the lab's run count prints `runs: \1`, a template slip, follow-up 7). Then T0
  `start_native_transport was true, set to false`, T1 `statusbinary not running`, `listening on ssl_storage_port 7001:
  the case of runbook section 4 does not apply`, `LISTEN` on .15:7000 and .15:7001; T3 `every node sees every node UN`.
  Node 1's view needed two polls (its first poll did not yet show every node `UN`), the five others one. The canaries
  saw node 5 away 2 min 22 s (20:06:11 → 20:08:33). As expected.
* **The values after it** (`05-paxos-check.txt`): `RESULT: 47 passed, 0 failure(s)`. In `paxos_local`, through nodes 4,
  5 and 6 at `LOCAL_SERIAL`: `(555, 'X')` for id 10, `(666, 'Y')` for id 20, `(2000, 'new')` for id 30. In
  `paxos_serial`, through all six at `SERIAL`: `(555, 'X')` and `(666, 'Y')`. Each value is followed by one
  conditional update per coordinator and a read at `ALL`. **B1's data-center rules ran on two data centers for the
  first time on DSE 6.9.26.** The `LOCAL_SERIAL` reads ran through a DSE node of the rolled-back node's data center,
  the `SERIAL` ones too. A value accepted by a quorum of that data center alone (`paxos_local` id 10, nodes 4 and 5)
  was completed and kept. Proposals of the node alone and of its snapshot did not come back.
* **After it.** Verify `failed=0`. Canaries since the rollback mark: 8885, 4747 and 4742 writes and reads, no failure;
  RED only for node 5. `m1-logs`: `failed=1` on node 5 only, `handshake_errors=1`, one ERROR `InboundHandshakeHandler…
  Unexpected error while negotiating internode protocol handshake`, no ERROR elsewhere, no `Cannot write message …
  to legacy node` on any node (`legacy_node_write_errors_by_verb=` empty). As expected (decision 3al, one upgraded
  peer). The TLS check after the rollback: node 5 runs DSE again with both ports. The `dc1` DSE nodes reach it on 7001
  (nodes 1 and 2 also on 7000) and it reaches nodes 2 and 3 on 7001: the kept `ssl_storage_port` connections of A50 §1.
  This rollback is not the last one (node 6 stays upgraded), so decision 3ao's restart does not apply; no refusal was
  logged.
* **The handshake capture: the ERROR attributed by elimination.** In the window from the rollback's start, `.16`
  (`dse-node-6`, HCD 2.0) shows two `0x6e0c6e11` lines (the 4.0 handshake), both from `.16`; Q51 asked for this to be
  written at the top of section 3. Only the second belongs to the rolled-back DSE node. *20:06:37.777*: node 5 still
  runs HCD 2.0. Its own dial to node 4 at 20:06:39.491 uses `0x00000b13`, HCD 2.0's word towards a DSE peer (DSE's is
  `0x0600ff00`, as node 5 sends from 20:07:41.251). The report of step 5, run on the stopped node, is stamped 20:06:46.
  So this is a connection between two HCD 2.0 nodes during the drain, before the stop. *20:07:41.327*: node 5 runs DSE
  (its first dial on DSE, TLS to .11, was at 20:07:41.149); `.16` dials with the 4.0 handshake, then 16 ms later at
  version 11 (`0x00000b11`), and node 6 logs `Identified /192.168.57.15:7000 as a DSE 6 node (handshake reply with the
  DSE messaging version 1536)` at 20:07:41,340 (`logs-rollback/logs-dse-node-6.lab.txt`). **The one ERROR on node 5 is
  node 6's 4.0 dial, by elimination**: it is the only 4.0 dial that reached node 5 while it ran DSE. The ERROR's own
  time is not captured (`logs-rollback/logs-dse-node-5.lab.txt` has its count only), so A49 follow-up 9's check (each
  ERROR with the connection lines around it) is not yet made; as on our 6.8.65 run, decision 3al's "one per upgraded
  peer" fits on DSE 6.9.26. The other lines are as Q51 expected. The `dc1` nodes show only `TLS handshake` (cross-DC,
  both ports). `.14` (`dse-node-4`, plain) shows `0x00000b00` at 20:06:37 (node 5 on HCD 2.0) and at 20:07:41.352 (node
  5 on DSE), then `0x00000c00` three times from 20:07:43; these DSE-to-DSE words are not interpreted here (report and
  continue, as Q51 said).

### §3. Section 4: T2 with `dc`, without DSE's legacy port (decision 3at)

* **Setup.** DSE's legacy port off on nodes 1 to 5, each restarted (five `enable_legacy_ssl_storage_port: false`
  lines; canary RED for each of those restarts only); `Upgraded 1 node(s): ['dse-node-5.lab']`, `GREEN`. As expected.
* **The rollback** (20:46:47 → 20:51:45 UTC, `failed=0`). Step 5: `READS_LISTED (90 partitions …; 50 at SERIAL, 40 at
  LOCAL_SERIAL …)`. Step 6: `via dse-node-4.lab`: 50 and 40 reads, every result, no error. This time every open round
  listed is one of the canaries' (`paxos_serial.canary` at `SERIAL`, `lab.canary` at `LOCAL_SERIAL`): section 3's check
  had committed the `px` partitions, and Q51 made no new open rounds. So the second rollback adds the live workload's
  rounds; the designed cases ran once. T0 and T1 as before, then **`internode_encryption dc, listening on storage_port
  7000 only: the case of runbook section 4 applies`**, one `LISTEN`, on .15:7000.
* **T2, in full.**

  | | Product | View of node 5 at the check | At its turn | Restarted |
  |---|---|---|---|---|
  | `dse-node-1` (`dc1`) | DSE | `DN` | `DN` | yes, 20:49:36 UTC; its gate passed at the first poll of each view |
  | `dse-node-2` (`dc1`) | DSE | `DN` | `UN` | no |
  | `dse-node-3` (`dc1`) | DSE | `DN` | `UN` | no |
  | `dse-node-4` (`dc2`, node 5's data center) | DSE | `DN` | `UN` | no |
  | `dse-node-6` (`dc2`) | HCD 2.0 | `DN` | not checked (T2 restarts DSE nodes only) | no; `UN` at T3's first poll |

  T3: every node sees every node `UN`, one poll each. Paxos check after it: `47 passed` (the values each one higher than
  the previous check left). Verify `failed=0`. Canaries since the mark (10071 writes and reads at `LOCAL_QUORUM`): RED
  only for node 5 (20:46:54 → 20:51:33) and node 1 (20:49:03 → 20:50:34), no failure. The TLS check shows node 5 on
  DSE listening on 7000 only and reached by every node on 7000. Six `OOM kills 0`.
* **Established.** (1) At the check, which runs once node 5 shows itself `UN` (the lab's wait passed at its first poll,
  right after T1), every other node showed node 5 `DN`. That includes the DSE node of its own data center, which talks
  to it in plain on `storage_port`, and the upgraded node. The view at that moment does not match decision 3at's
  expectation (with `dc`, only the DSE nodes of the other data centers). (2) One restart was made, of `dse-node-1`: it
  was first on the list because the list keeps the inventory's order (`groups['dse']` in `rollback-node.yml` at
  `0deb724`), not by a choice. After it, the three other DSE nodes showed node 5 `UN` at their turn and the upgraded
  node showed it `UN` at T3, none of them restarted. The lab restarted one node where T2 as decision 3an worded it
  would have restarted four. (3) No request failed during that restart. Each data center lost at most one of its three
  replicas in any node's view (node 1 in `dc1`, node 5 in `dc2`), so `LOCAL_QUORUM` and `EACH_QUORUM` still had two of
  three in each, and `QUORUM` kept 4 of 6. A50 §2 fact 6's failures came from one data center, where two of three
  replicas were down.
* **When the check ran** (inferred, no per-task time in the play's output). The step 5 report directories are stamped
  20:06:46 (section 3) and 20:47:31 (section 4). In section 3 node 5's first internode dial on DSE (the capture,
  20:07:41) came 55 s after that stamp; the same gap puts section 4's at about 20:48:26. Node 1 left the canary at
  20:49:03, after the check and the re-check, when "Stopping a node" took its client traffic off. So the check came
  about 30 s after DSE's first internode dial (here "DSE's start").
* **Not established: whether the restart was needed, and why the others showed `UN`.** Section 4 took no log capture
  (Q51 ran `m1-logs` after the first rollback only, our gap), so each node's events cannot be read. Two readings fit
  the captures:
  * *They would have shown `UN` anyway: the check fell inside DSE's start.* A50 §2 inferred that a starting DSE node
    announces a dead (`hibernate`) state from its gossip start until gossip settles, about 20 s, and that its `NORMAL`
    state follows; a check about 30 s after DSE's start can see every peer, of any data center and product, still
    holding it `DN`. That explains node 4's and node 6's `DN`, which have no port problem towards node 5 under `dc`. The
    precedent that fits is A48 §2: there, too, another node stayed upgraded at the rollback (here `dse-node-6`), and
    the other DSE node showed the rolled-back node `UN` within about 75 s of its gossip generation, without a restart
    (runbook §4 T2 cites it). In section 3 too, with the legacy port on, node 1's view was not yet all `UN` at T3's
    first poll. A44 and A50, where no node recovered by itself for 8 to 90 minutes, were the rollback of the only
    upgraded node (A50 §2: "a condition, not chance"), so they do not speak against this reading here.
  * *The restart freed them* (the mechanism of A50 §2 fact 5: after its restart node 1 reached node 5, and gossip
    carried node 5's `NORMAL` state to the others). This fits the `dc1` DSE nodes, which reach node 5 over TLS, but not
    node 4 and node 6 unless node 5's own state reached no one. Node 2 showed `UN` within about 70 s of node 1's restart
    command, at its turn right after node 1's gate (inferred from the canary's up event at 20:50:34); in A50 node 2
    needed 3 min 3 s after the first restart, waiting on 11 failed echo attempts.

  Our 6.8.65 run's check saw every node `UN` at the same step of the playbook, but it does not compare like for like:
  it used an earlier revision of the lab, the case of runbook §4 did not apply there (DSE 6.8 listens on
  `ssl_storage_port`), and its T1 needed two `nodetool` retries where A51 needed one, so its check came later in DSE's
  start. So the facts do not tell whether node 1's restart was needed, nor whether a restart of `dse-node-4` would have
  done the same. The DSE logs of the window would, with node 5's gossip-settle time. Q51's End leaves the `dc` cluster
  up (section 6 did not run), so unless it was destroyed since, its `system.log` files from 20:46 to 20:52 UTC can
  still be collected (follow-up 5).
* **What it means for the runbook (decision 3at: "restart the fewer number of nodes possible").** The rule 3at already
  has, restart only the DSE nodes that show the node `DN` and read each one's view again just before its turn, is what
  restarted one node of four here. It needs no change. What changes is its expectation. Under `dc` the list at the
  check can hold every node, of any data center, and the re-check at each turn, not the data center, keeps the restarts
  to the fewest. Proposed wording for T2 with several data centers (abridged here; the full text is
  audit §8.6, updated with this review): *at the check, write down every node's view of this node by data center,
  upgraded nodes included. Then for each DSE node that showed it `DN`, in turn, one of another data center first when
  there is one (our proposal; A51's order came from the inventory, and nothing shows that a node of this node's own data
  center would not do as well, nor that the first restart was needed), read its view again just before its turn and
  restart it, behind the restart gate, only if it still shows `DN`. Never restart an upgraded node in T2. An upgraded
  node that showed it `DN` must show it `UN` by T3, within the 10 minutes; otherwise stop and report (A51: `dse-node-6`
  recovered without a restart).* With one data center the runbook's T2 stays as it is until the owner answers whether
  3at's narrowing applies there too (open question 3 below). A51 is the first run where the re-check skipped restarts.

### §4. Section 5: `dc2` finished; section 6 not run

* `Upgraded 2 node(s): ['dse-node-5.lab', 'dse-node-4.lab']`, two `GREEN` gates; forwarding `RESULT: 25 passed`; the TLS
  check: three DSE lines (legacy port `false`, listening on 7000) and three `cc5` lines, each `connected from
  192.168.57.11 192.168.57.12 192.168.57.13 on 7001`. Paxos check `47 passed` with every `dc2` coordinator on HCD 2.0.
  Final canaries: **79737 writes and reads and 19836 conditional updates (`LOCAL_QUORUM`/`LOCAL_SERIAL`), 42482 and
  10572 (`QUORUM`/`SERIAL`), 42412 and 10552 (`EACH_QUORUM`/`SERIAL`); 0 failures, 0 wrong reads**. RED reasons only
  `coordinator … was unavailable`, 14 in each canary, the sum of the planned windows. Node 5: 6 (upgrade, rollback,
  legacy-port restart, re-upgrade, second rollback, re-upgrade). Node 4: 3 (stopped for the open rounds, legacy-port
  restart, upgrade). Node 1: 2 (legacy-port restart, T2). Nodes 2, 3, 6: 1 each. The one `coordinator_refused` event
  (`Server is shutting down` from node 5 on HCD 2.0 at 20:46:54, its drain) is counted as unavailability, by the
  canary's design (lab `0644cca`, `HISTORY.md` 2026-10-06). Six `OOM kills 0`. As expected.
* Section 5 ran with DSE's legacy port still off on every DSE node: the `dc1` nodes throughout, `dse-node-5` and
  `dse-node-4` until their upgrades. Q51 did not turn it back on after section 4 (our erratum). The runbook requires the
  port on DSE 6.9.7+ with internode TLS (decision 3ad), so section 5 shows `dc2` finished in a configuration the runbook
  does not allow, not the required one. With the port on, `dc2`'s first part ran in section 2 and nothing suggests a
  difference, but the last node of a data center upgraded with the port on did not run (in the not-validated list, §5).
* **Section 6 (`all`) not run.** The Completeness row says less than 3 hours were left after section 5 (the last commit
  23:16 CEST). That is Q51's own rule ("If you have less than 3 hours, stop here"), so this is no deviation. `all`
  across data centers ran only on our DSE 6.8.65 development run (62 partitions, 47/47, no handshake ERROR, canaries
  without failure, `HISTORY.md` 2026-10-09). DSE 6.8 has no legacy port and always listens on `ssl_storage_port`, so
  that run does not cover what `all` adds on DSE 6.9: TLS inside the rolled-back node's own data center, the legacy
  port's connections there, and T2 when the port is off. Left for `all` on DSE 6.9.26 across data centers: Q51 section 6
  as written (sections 1, 2, 3 and 5 with `T=all`); T2 with `all` without the legacy port was not planned by Q51 either.

### §5. The stage 14 gate

The gate (stage 14, "Gate" and its update of 2026-10-08), with A51 added to A49 §7's table:

| Gate item | Status | Evidence, or what is left |
|---|---|---|
| The whole upgrade, one data center at a time, seeds last | **met** | A49; A51 `dc2` with TLS `dc` (the second data center's upgrade with TLS not run) |
| The flag drop with its repair (F3 per data center), F4 | **met without TLS** | A49; with internode TLS: not run |
| Zero failed canary requests, no wrong read, only the node switched unavailable | **met** | A51 at `LOCAL_QUORUM`/`LOCAL_SERIAL`, `QUORUM`/`SERIAL`, `EACH_QUORUM`/`SERIAL` (§4); A49 at `LOCAL_QUORUM` |
| A rollback (with the `LOCAL_SERIAL` path) | **met (B1)** | A51: the designed open rounds through steps 5 and 6 once (first rollback, then 47/47, §2); the second rollback on the canaries' 90 rounds; the later checks re-read the values (§3); 6.8.65 run four rollbacks |
| M1 across data centers (handshake, gossip) | **met without TLS and with `dc`** | A49; A51 TLS evidence per pair and the rolled-back node's handshakes (§2); `all` across data centers on DSE 6.9: not run |
| M2 per data center and across | **partly** | the forwarding check (twice in A51), the canaries' single-row writes and reads at `QUORUM` and `EACH_QUORUM`; DSE's forwarder towards upgraded nodes shown (§1); paging and range reads at those levels: open |
| M3 per data center and across | **partly** | conditional updates at `SERIAL` and `LOCAL_SERIAL` across data centers (canaries, the Paxos keyspaces), counters at `ALL`, hints converted; logged batches and views across data centers (DSE's old-entry deletions): open |
| `internode_compression: dc` across data centers | **ran, with and without TLS** | framing not captured |
| Internode TLS `dc`, then `rack`, with DSE's legacy port; once without it (T0–T3) | **`dc` met; `rack` open** | `dc`: §1 to §3 (B2), T2 on several data centers once (§3), `dc2` finished with the legacy port off (§4); `rack` across data centers: not run; the last node of a data center with the legacy port on, the second data center's upgrade and the flag drop: not run |
| Captures of the cross-DC handshake and of DSE's `FWD_TO`/`FWD_FRM` (golden bytes) | **partly** | the handshakes and the `FWD_FRM` counts inside `dc2` (plain); the bytes of `FWD_TO` need a run without TLS (decision 3as) |
| In-JVM two-DC tests green (without audit items 8 and 9, `prefer_local` lab only, 3aq) | **partly** | unchanged since A49: the stage 9 check on `SimpleStrategy` and `NetworkTopologyStrategy`, placement across data centers and racks, the import of A49's two-DC nodes files |
| The multi-DC runbook sections reviewed by the owner | **open** | audit §8 (updated with this review), not applied; *applied 2026-10-10 as `RUNBOOK.md` 1.1 (decision 3au), the owner's review of it open* |

**Judgement.** Decision 3ap waited for "TLS checks": B1 and B2, run and reviewed. **B1 is met. B2 is met for `dc`**, as
far as Q51 took it: `dc2`'s upgrade with DSE's legacy port on, a rollback with it, one without it with T2, and `dc2`
finished with the port off (not the required setting, §4). Of B1, the designed open rounds ran once (§2). Q51 ran no
`all` on DSE 6.9.26 and, as decision 3as said, no `rack` and no second data center or flag drop under TLS. So the
runbook's one-data-center limitation can be lifted, in variant (b) of audit §8, for clusters without internode TLS and
with `internode_encryption: dc`, if the owner accepts the not-validated list below (open question 1). Otherwise the
revision waits for a round with `all`, `rack`, the second data center and the flag drop under TLS. Stage 14's gate as a
whole stays **not met**: M2 and M3 beyond the canaries, `rack`, the golden bytes, three in-JVM items and the owner's
review of the runbook.

**The "not validated" list of the revision under (b)** (audit §8.8, updated): internode TLS `all` across data centers on
DSE 6.9 (one data center: validated; two: our DSE 6.8.65 run only); `rack` across data centers; the second data center's
upgrade (a data center partly upgraded while the other is fully upgraded) and the flag drop with internode TLS (A49 ran
both without TLS); the last node of a data center upgraded with DSE's legacy port on, under TLS (A51 finished `dc2` with
it off); the restart of every DSE node after the last rollback (decision 3ao) with several data centers (no last
rollback ran there); T2 with several data centers beyond one run, the cause of its recovery not settled, nor whether its
check falls inside DSE's start (§3); reads and paging at `QUORUM` and `EACH_QUORUM` beyond single rows, logged batches
and materialized views across data centers (DSE's old-entry deletions); the rack rule and placement on keyspaces of
replication factor 1 and 2; a DSE node started while every seed of the cluster runs HCD 2.0; the hints held per DSE node
and the time per node at scale; the schema-pull counts per DSE node and reason; `prefer_local` reconnection (decision
3aq); `Ec2MultiRegionSnitch` across regions; a data center outage during the mixed phase; several data centers on DSE
6.8. Out of it, now validated: the rollback's Paxos steps on several data centers (B1) and a DSE node forwarding a write
to an upgraded node of its data center (§1).

**The owner's three open questions** (recorded as questions in `plan/stages.md`, stage 14's update of 2026-10-09 and
decision 3at; not decided there). *Answered 2026-10-10, "yes" to each: decisions 3au, 3av and 3aw; follow-ups 4 and 5
below, decisions 3ax and 3ay.* The coordinator recommended "yes" on all three (the recommendation is recorded in
the stage 14 status note of this review); the owner has not answered yet (we recommend "yes" too, follow-ups 1 to 3):
1. may the multi-DC revision (3ap) be applied with `rack` and the flag drop under internode TLS listed "not validated"
   (and now `all` across data centers on DSE 6.9 too)?
2. should the runbook's restart gate (3an) also wait for the restarted DSE node's client port (DSE startup complete)?
   The lab's gate waits for it, and did in A51's T2 restart. In our 6.8.65 run, before the lab's gate had it, a
   `QUORUM` write timed out through a DSE coordinator whose forwarder showed `UN` while its start went on;
3. does 3at's narrowing (restart only the DSE nodes that show the node `DN`, each checked again at its turn) apply to
   T2 in one data center too? A51 is the first run where the re-check at each turn skipped restarts (three of four).

### Verdicts

| Item | Verdict | Notes |
|---|---|---|
| Section 0 | **AS EXPECTED** | No code change since `48749214c4f`; the tarball is Q49's. |
| Section 1 | **AS EXPECTED** | TLS `dc` with DSE's legacy port; `READY` on six nodes in two data centers; `INTERNODE_TLS` a warning on six. |
| Section 2 | **AS EXPECTED, NEW FACT** | Two upgraded; TLS per pair asserted; forwarding 25/25; DSE's forwarder to upgraded nodes captured (813 and 814 `FWD_FRM` packets). |
| Section 3 (B1, B2 with the legacy port) | **AS EXPECTED; ERROR ATTRIBUTED BY ELIMINATION** | `READS_LISTED` 62, the designed rounds, all reads through `dse-node-4`; 47/47; one handshake ERROR, the only 4.0 dial on DSE being node 6's (§2). |
| Section 4 (T2 with `dc`) | **AS EXPECTED BY THE RULE; NOT AS 3AT EXPECTED AT THE CHECK** | All five nodes `DN` at the check, about 30 s after DSE's start, node 4 and node 6 included; one restart (node 1), the others `UN` at their turn; steps 5 and 6 on 90 canary rounds; 47/47 (re-read); no failure. Whether the restart was needed, or the check fell inside DSE's start, is open (§3). |
| Section 5 | **AS EXPECTED** | `dc2` finished (with the legacy port off on every DSE node, our erratum); 25/25; 47/47; final canaries 79737/42482/42412, 0 failures. |
| Section 6 (`all`) | **NOT RUN, AS ALLOWED** | Less than 3 hours left (Q51's rule). |
| B1 (the rollback's Paxos steps on two data centers) | **MET** | The designed cases once (§2); the live workload's rounds in both rollbacks (§2, §3). |
| B2 (internode TLS between data centers) | **MET FOR `dc`** | `dc2`'s last node with the legacy port on, `all` on DSE 6.9, `rack`, the second data center and the flag drop under TLS: not run. |
| Stage 14 gate | **NOT MET; 3ap'S CONDITION MET FOR `dc`** | Lifting the one-DC limitation: open question 1. |

### Contradictions resolved and new

* **New: decision 3at's expectation.** "With `dc` … the DSE nodes of its own data center … are not affected" (3at, Q51
  section 4, audit §8.6) did not match T2's check: the DSE node of the same data center and the upgraded node showed
  the node `DN` too. Whether the theory is wrong or the check, about 30 s after DSE's start, fell inside DSE's
  gossip-settle window is open (§3, follow-up 5). The rule (the observation, each node re-checked at its turn) held and
  kept the restarts to one. Resolved for the runbook text (§3, audit §8.6 updated).
* Partly resolved: decision 3al's ERROR on DSE 6.9.26, attributed by elimination to node 6's 4.0 dial at the DSE start
  (§2); A49 follow-up 9's per-ERROR check waits for the ERROR line with its time (follow-up 5).
* Resolved: DSE's forwarder towards an upgraded node of its data center, unverified since A49 §5, captured.

### Errata

The answer:
* Section 3 step 4: "id 30 `(2000, 'new')` (incrementing with canary)": the canary does not write `paxos_local.px`.
  The values rise through the check's own conditional updates (2000 → 2003, `05-paxos-check.txt`).
* Section 3, note on the two `0x6e0c6e11` lines: "one at the start of the rollback hold": this rollback had no hold
  (the in-order path; the hold-file task was skipped). The first line came while node 5 still ran HCD 2.0 (§2). The
  note says it is written at the top of section 3, as Q51 asks, but it is at the end.
* Section 3 step 3: T3's polls are labelled "T2 polls (report and continue)"; T2 was skipped there (the case of runbook
  §4 did not apply), and the polls are T3's, which Q51 called "the T2 facts".
* Section 4 step 5: the canary lines are given with `…` in place of their totals (in the captures: 10071 writes and
  reads at `LOCAL_QUORUM`, `canary-after-rb2-205604.txt`).

Our documents (2026-10-09):
* Q51 section 3 step 5 counted the `0x6e0c6e11` lines from the rollback's start, a window in which node 5 still runs
  HCD 2.0 for about 40 s. A dial between two HCD 2.0 nodes there is normal: the rule should count from DSE's start.
* Q51 section 4 took no log capture, so T2's recovery cannot be explained (§3); and it left DSE's legacy port off for
  section 5 (§4).
* Q51 section 4's and decision 3at's "expected by the theory" (the `dc2` DSE node `UN`) did not match the check (above).
  The wording in `plan/stages.md` stays as the record of what was expected; the stage 14 status note of this review says
  what happened.

### Follow-ups, by severity

Owner decisions (open; 1 to 3 are the questions recorded in `plan/stages.md`; the coordinator recommended "yes"
(recorded in the stage 14 status note of this review) and the owner has not answered; 4 is new with this review):
*Answered 2026-10-10: "yes" to 1 to 5 (decisions 3au to 3ay in `plan/stages.md`).*
1. **Owner decision (the multi-DC revision)** — apply audit §8 in variant (b) now, with the not-validated list of §5
   (`all` across data centers on DSE 6.9, `rack`, the second data center's upgrade and the flag drop under internode
   TLS among it), or wait for a round that runs them. Our recommendation: apply now; the runbook stays "not for
   production" (decision 3q).
2. **Owner decision (the restart gate)** — add "its client port open (DSE startup complete)" to decision 3an's gate.
   Our recommendation: yes (the lab's gate has it; our 6.8.65 run's one failed request came from its absence).
3. **Owner decision (T2 in one data center)** — apply 3at's narrowing (each node re-checked at its turn, restarted only
   if it still shows the node `DN`) in one data center too. Our recommendation: yes; A51 shows the re-check skipping
   restarts.
4. **Owner decision (T2's order with several data centers)** — the first DSE node restarted is one of another data
   center when there is one (audit §8.6, our proposal). A51's order came from the inventory, and nothing shows that a
   node of the rolled-back node's own data center would not do as well, nor that the first restart was needed: the
   proposal only repeats what ran. Alternative: no order (the list as it comes).

Lab and our questionnaires:
5. **MEDIUM (facts, cheap, if the `dc` cluster is still up)** — a short Q52: each node's `system.log` (DSE and HCD
   2.0) from 20:46:47 to 20:52 UTC on 2026-10-09, plus `nodetool gossipinfo` on every node now. In them: node 5's DSE
   start, its `Gossip settled` and its own `NORMAL` (the gossip-settle time), each node's `is now UP` for node 5, and
   node 5's handshake ERROR of the first rollback with its time and the lines around it (from 20:06:03). They show
   whether nodes 2, 3, 4 and 6 recovered through node 1's restart or by themselves, why node 4 and node 6 showed node 5
   `DN`, and complete A49 follow-up 9. The collector keeps A51's three pcap files until then.
6. **MEDIUM (next TLS round)** — Q51 section 6 (`all` on DSE 6.9.26 across data centers), with the legacy port put back
   after any T2 test; then `rack` across data centers, the second data center's upgrade and the flag drop under
   internode TLS, and T2 with `all` without the legacy port. Together with the deferred items of decision 3as (M2 and M3
   across data centers, the golden bytes of `FWD_TO` without TLS, placement on replication factors 1 and 2, the seeds
   test, the held hints).
7. **LOW (lab)** — `rollback-node.yml`'s T2: print the UTC time of the check and of each re-check, and run `m1-logs`
   after every rollback, so that a `DN` at the check can be told from DSE's first seconds; step 6's report prints
   `runs: \1` instead of the number of runs (its `regex_replace`, `rollback-node.yml:608-609` at `0deb724`);
   questionnaires like Q51 count the 4.0-handshake lines from DSE's start, not from the rollback's start.

Runbook:
8. **MEDIUM (runbook)** — audit §8, updated with this review (8.6 T2, 8.8 the list), after follow-up 1. Not applied.
   *Done 2026-10-10: `RUNBOOK.md` 1.1, with the answers to follow-ups 1 to 4 (decisions 3au to 3ax).*

## A52 — the logs of Q51's two rollback windows, DSE 6.9.26 (received and reviewed 2026-10-10)

**Verdict: Q52 is answered in full (sections 0 and 1, read only, the cluster as Q51 left it). The logs settle most of
what the A51 review (§3) left open. (1) Nodes 2, 3, 4 and 6 recovered by themselves: they marked the rolled-back node
`UP` from 20:48:55.1 to 20:48:56.9 UTC, 1.6 to 3.3 s after it announced `NORMAL` (20:48:53.5), before any restart. Their
`DN` at T2's check was DSE's start: from its gossip start (20:48:27.1) the peers held it down on its dead state until
its `NORMAL` reached them (node 6's `state jump to NORMAL` at 20:48:55.08, its `UP` at 20:48:55.09). The check ran
before 20:48:55.1, so at most 1.6 s after the `NORMAL`; whether before or just after it is not known. (2) `dse-node-1`
was still stuck at its turn: its connections to node 5 stayed on node 5's `ssl_storage_port` (7001), where DSE 6.9 does
not listen without the legacy port, and it marked node 5 `UP` only after its own restart (20:49:57.0). Whether it would
have recovered later without the restart is not shown: node 5 counted failed echo replies from it every 11 s (the sixth
at 20:49:32.3), and in A50 the eleventh failed echo and a connection reset freed a DSE node without a restart. (3) Why
node 1 and not nodes 2 and 3, inferred from the logs' timing. Node 1 was the first node node 5 dialed (20:48:26.2,
before its gossip start; node 1 is the first of its seeds). That connection moved node 1's gossip connection to node 5
to `storage_port` (20:48:28.2). Then node 5's dead state reached node 1 (20:48:29.0): it convicted node 5, closed its
connections and created a new pool on `ssl_storage_port` (20:48:30.0). At its gossip settle (20:48:52.4) node 5 opened
its message connections to the nodes it held alive, nodes 2, 3, 4 and 6, but not to node 1, which it held down; so node
1 got no later connection from node 5 and stayed on 7001. Node 2 convicted node 5 first (20:48:28.1), created its new
pool on 7001 (20:48:30.1), then received node 5's connection (20:48:30.9) and moved to `storage_port` (20:48:31.7).
Node 3 convicted it at 20:48:28.8 and created its new pool directly on `storage_port` (20:48:31.5), after node 5's
connection (20:48:30.9). (4) In the first rollback, with DSE's legacy port on, nodes 1 and 3 went through exactly node
1's race (moved to `storage_port`, convicted, back to 7001) and node 2 created its pool on 7001 too. It did no harm,
because DSE listened on 7001 then. That is a direct demonstration of decision 3ad. (5) The rolled-back node's own log
marked every peer `UP` by 20:48:31.8 except node 1 (no `is now UP` until 20:50:19.2, after node 1's restart). In A50's
logs the rolled-back node likewise marked neither DSE peer `UP` before the first restart. So its own `nodetool status`
most likely showed the stuck nodes `DN` (inferred from its log; its `nodetool status` was not captured in A50 or A51).
(6) The handshake ERROR of each rollback came from node 6, the only upgraded peer, 0.3 to 0.4 s after DSE started its
messaging service and before its gossip (20:07:41.3 and 20:48:26.2, `Peer /192.168.57.16 … wants to use a protocol
version (110)`): one, from the only upgraded peer, as decision 3al expects.** DSE's code was not read for the causes in
(3) and (4) (follow-up 3). Answer commit `eaabdc343bb` ("A52: logs of Q51's rollback windows", 2026-10-10 14:37 CEST).
Rules: met (each step reported "as expected" with the data; no password in the committed files; no code in the
collector's sentences). The captures: twelve log files from 20:00 to 20:55 UTC, `errors.txt` empty, `0-nodes.txt`,
`window.txt`, six `ls` and six `gossipinfo` files; the `gossipinfo` files were taken after Q51 section 5 (node 5 back
on HCD 2.0) and are not used here.

### §1. The second rollback (Q51 section 4), node by node

Node 5 (`.15`), DSE 6.9.26, after the HCD 2.0 drain (shutdown announced at 20:47:22.8, client port closed at
20:46:55.0):

| UTC (2026-10-09) | Node 5 (`system.log`, `debug.log`) |
|---|---|
| 20:48:06.8 | DSE starts |
| 20:48:25.9 | `Starting Messaging Service on /192.168.57.15:7000 …, encryption: enabled` (7000 only: the legacy port off) |
| 20:48:26.2 | first outbound dial: `Creating SSL handler for 192.168.57.11:7000` (node 1) |
| 20:48:26.2 | node 6's 4.0 dial: `wants to use a protocol version (110)`, then the handshake ERROR |
| 20:48:27.1 | `Starting up server gossip`; until it joins, it announces a dead state (`hibernate` in A44's `gossipinfo`; the state's name is not in these logs) |
| 20:48:28.2 to 20:48:31.8 | marks `UP` node 6 (28.2), node 4 (30.9), node 3 (31.6), node 2 (31.8); for node 1 only the gossip line `has restarted, now UP` (28.3), no `is now UP` |
| 20:48:38.4 to 20:49:32.3 | `Failed to receive echo reply from /192.168.57.11`, every 11 s (six times) |
| 20:48:52.3 | `Pending echos did not reach 0 after 1 tries, forcing. 1 outstanding echos`, `Gossip settled` |
| 20:48:52.4 | `Sending messages to` nodes 6, 2, 4 and 3 (message connections opened), not node 1 |
| 20:48:53.5 | `Node /192.168.57.15 state jump to NORMAL` |
| 20:49:57.2 | node 1 `DOWN` (its T2 restart: shutdown 20:49:36.0, start 20:49:41.0) |
| 20:50:19.2 | node 1 `is now UP` |

The other nodes' view of node 5:

| Node | Dead state received, marked `DOWN` | Outbound connections to node 5 | Marked `UP` |
|---|---|---|---|
| node 1 (`dc1`, DSE, TLS, seed) | 20:48:29.0 | its gossip connection moved to 7000 at 20:48:28.2 after node 5's connection (20:48:26.3), aborted at 20:48:30.8; new pool on 7001 at 20:48:30.0, then 82 failed attempts on 7001 (20:48:30.0 to 20:49:34.6) until its restart | 20:49:57.0, after its own restart (new pool on 7000) |
| node 2 (`dc1`, DSE, TLS) | 20:48:28.1 | new pool on 7001 at 20:48:30.1; node 5's connection 20:48:30.9; moved to 7000 at 20:48:31.7 | 20:48:55.2 |
| node 3 (`dc1`, DSE, TLS) | 20:48:28.8 | an attempt on the old 7001 pool (20:48:29.4); node 5's connection 20:48:30.9; new pool on 7000 at 20:48:31.5 | 20:48:56.9 |
| node 4 (`dc2`, DSE, plain) | 20:48:29.0 | 7000 (plain: `storage_port` always) | 20:48:56.0 |
| node 6 (`dc2`, HCD 2.0) | 20:48:28.1 | 7000 (HCD 2.0 dials DSE 6.9.26 on `storage_port`) | 20:48:55.1 |

T2's check (A51 §3) showed node 5 `DN` on all five. It ran after T1 and, since it saw nodes 2, 3, 4 and 6 `DN`, before
20:48:55.1. A51 §3 estimated it at about 30 s after DSE's first internode dial, which it put at about 20:48:26; that
first dial was at 20:48:26.2, and the check came at least about 1 s earlier than that estimate.

### §2. The first rollback (Q51 section 3, the legacy port on), for comparison

Node 5 started its messaging service on 7001 and 7000 (20:07:40.9), got node 6's 4.0 dial (ERROR 20:07:41.3), started
gossip (20:07:42.3), settled (20:08:02.5) and announced `NORMAL` (20:08:03.6). Node 1: node 5's connection moved its
gossip connection to 7000 (20:07:41.9), then it convicted node 5 (20:07:43.0) and created a new pool on 7001
(20:07:43.0). Node 3: the same at 20:07:43.9, 20:07:44.0 and 20:07:44.0. Node 2 convicted it (20:07:43.2) and created
its pool on 7001 (20:07:43.2). Here DSE listened on 7001, so those connections worked. At its gossip settle node 5
opened message connections to nodes 1, 2 and 3 (20:08:02.7), and node 1's and node 2's message connections moved to
7000 (20:08:02.8 to 20:08:03.4); node 3's stayed on 7001 until 20:29:55, at its drain for section 4's setup. Every node
marked node 5 `UP` from 20:08:05.0 to 20:08:05.6, 1.5 to 2 s after its `NORMAL`. Node 4 kept 7000 throughout. Every
`changing connectionId … with a different port` line in these logs comes with a connection attempt; a working
connection on 7001 was never moved (inferred: the port is chosen again only when a connection is made).

### §3. What it means

* **One mechanism fits A44, A50 and A51 (inferred).** A DSE node that convicts the restarted node on its dead state
  creates a new outbound pool on `ssl_storage_port`; a connection from the restarted node, received after that, moves it
  to `storage_port` (node 2 in section 4), or the new pool is created directly on `storage_port` once that connection
  has arrived (node 3). With the legacy port off, a DSE node whose pool stays on `ssl_storage_port` is stuck until a
  restart or, as in A50, an echo reset. In A51 that was the one DSE node that node 5 connected to before that node
  convicted it; node 5, holding it down, then opened no message connection to it. In A44 and A50 (the only upgraded node
  rolled back, one data center) it was both DSE nodes, with no healthy node to pass the state on. The runbook's "Cause"
  in section 6 holds; A52 adds the new pool and the connection that can undo it.
* **Decision 3ad is confirmed by a direct comparison**: one race in both rollbacks (nodes 1 and 3 in the first, node
  1 in the second), harmless with the legacy port on and stuck without it.
* **T2's check should not come before the rolled-back node's own `NORMAL`.** Until then every node shows it `DN`,
  whatever the port, so a check there gives no information. The event is in the node's own `system.log` (`Node /<its
  address> state jump to NORMAL`, from this start). After it, the healthy nodes showed it `UN` within 3.3 s in both
  rollbacks; a check made right at the line still sees them `DN`.
* **The rolled-back node's own view most likely tells the stuck nodes apart (inferred from its log, two runs: A50 and
  A51).** After its `NORMAL` it had marked `UP` every node except the stuck ones: in A51 node 1, whose echo replies
  failed; in A50 both DSE nodes, from which nothing reached it (`No pending echos; proceeding. Echos failed 0, Echos
  succeeded 0`, no gossip from them for nine minutes). Its `nodetool status` was not captured in either run.
* **Order (3ax).** With such a list the order among its nodes changes nothing in A51 (one node). The stuck node was the
  first one the rolled-back node dialed, the first of its seeds; that it was of the other data center, as 3ax wants
  first, is a coincidence of the lab's seed list. No change proposed.
* **The ERROR (3al).** One, from the only upgraded peer, 0.3 to 0.4 s after DSE starts its messaging service, before its
  gossip: that peer's 4.0 dial. Each ERROR's time is now captured: the per-ERROR half of A49 follow-up 9 closes on DSE
  6.9.26; its hints listing at each gate stays open.

### Contradictions resolved and new

* Resolved: A51 §3's open question. The others' `DN` at the check was DSE's start; node 1 was stuck on 7001 (§1, §3).
* New: A51 §3 inferred that node 2 showed node 5 `UN` "within about 70 s of node 1's restart command (inferred from the
  canary's up event at 20:50:34)". Node 2 marked node 5 `UP` at 20:48:55.2, before that restart.
* New: A50 §2 and `RUNBOOK.md` §6 say the dead state lasts until the gossip settles. It lasts until its `NORMAL`
  (1.0 to 1.2 s after the settle line), and the peers mark it `UP` 1.5 to 3.3 s after that.

### Errata (the answer)

* Section 1 step 4: the second `DOWN` (20:48:28 to 20:48:29) is not "DSE stopped after `--paxos-rollback`". DSE
  started once (20:48:06.8; the Paxos rollback step runs offline before it). The `DOWN` is the peers receiving its dead
  state after its gossip start. The `UP` at 20:48:55 to 20:48:57 is its `NORMAL` (20:48:53.5), not "DSE restarted".
* Section 1 step 4: the first `DOWN` (20:47:22) is HCD 2.0's drain announcing its shutdown, not "client port closed"
  (that was at 20:46:55.0).
* Section 1 step 4: node 1's `UP` at 20:49:56 to 20:49:57 came after its restart (stop 20:49:36.0, start 20:49:41.0),
  not "as it was being restarted".

### Follow-ups, by severity

1. **Owner decision (T2's check and list)**, runbook §4 T2 and section 6, "Remedy". It amends the candidate list of 3at
   and 3aw; the order of 3ax stays among the candidates; the re-check at each turn and the restart gate stay.
   * (a) The check runs 10 s after this node's `system.log` shows `Node /<its address> state jump to NORMAL` from this
     start, not as soon as it shows itself `UN`. If no such line comes within 10 minutes of DSE's start, stop and report
     to the upgrade owner.
   * (b) The candidates are the DSE nodes that this node's own `nodetool status` shows `DN` at the check and that show
     this node `DN` themselves. A DSE node that shows this node `DN` while this node shows it `UN` is written down and
     re-checked at the end of T2. If it still shows this node `DN` then, it is taken as a candidate (re-checked,
     restarted behind the gate). An upgraded node keeps 3ax's rule: it must show `UN` by T3, within 10 minutes.
   Our recommendation: yes to both. (a) replaces a check that can fall inside DSE's start with an event and a margin;
   (b) follows what A50's and A51's logs show (inferred, two runs). T2 with this rule has not run.
2. **MEDIUM (runbook)** — section 4's "What the labs saw" and section 6's "Cause" and "With several data centers" are
   updated with §1 to §3 (A51's open question settled, the dead state until `NORMAL`, the ERROR's time), with follow-up
   1. `plan/stages.md` (stage 14's status) is updated with the owner's answer.
3. **LOW (facts, the collector, source only)** — a short Q53 on DSE 6.9.26's source, no lab: which port a new outbound
   pool uses for a peer (why `ssl_storage_port` after a conviction); what makes `changing connectionId … with a
   different port for secure communication` happen (the peer's connection?), and whether a working connection is ever
   moved (§2); why node 5 opened no message connection to node 1 at its settle; and whether the echo to a peer is
   retried and the pool reset after 11 failures, as in A50. It would turn §3's "inferred" into fact. Not needed for
   follow-up 1.
4. **LOW (lab)** — after follow-up 1, `rollback-node.yml`'s T2 waits for the `NORMAL` line and takes its list from the
   rolled-back node's view, capturing that view; A51 follow-up 7 (times, `m1-logs` after every rollback) stays.

## A53 — DSE 6.9.26: which port a node dials after a peer restarts (received and reviewed 2026-10-12)

**Verdict: Q53 is answered in full (5 of 5, no UNANSWERED, source only). Three answers are contradicted by the lab's
logs and one goes beyond what was read (Errata). What it establishes, from DSE's source as the collector read it: (1)
with internode encryption required towards a peer (`dc`: another data center; `rack`: another rack or data center;
`all`: every peer), DSE dials the peer's `ssl_storage_port` when the messaging version it has stored for that address is
below `DSE_697` (the value `12`, `OSS_40`, is below; `dse(6)`, `DSE_697` itself, is not), and `storage_port` otherwise,
also when it has none (`MessagingService.java:1220-1225`). (2) The stored version is written by every completed
handshake, inbound or outbound, and cleared only when the peer is removed from the cluster *(2026-10-16: the list leaves
out the gossip writer, A58 follow-up 13)* *(2026-10-20, A59 Q59.4: corrected; DSE 6.9.26's code also writes it from
gossip, `StorageService.updateNetVersion`, called by `onChange` (and `onJoin` through it) for a ring member that is not
in a dead state, and by `onRestart` at a generation change, which stores the `NET_VERSION` of the peer's previous
generation whatever the new state is; "cleared only when the peer is removed" holds, `Gossiper.removeEndpoint` being
the only caller of `resetVersion`)*. (3) The port is chosen again at every connection attempt, never on a working
connection (`changing connectionId …`, `OutboundMessagingConnection.java:456`). (4) `Sending messages to <x>` at a start
goes only to the ring members gossip holds live; a peer whose echo reply failed is not live. (5) The node that sends
echoes to a peer resets its own pool to that peer after more than `echo_attempts_before_reset` (default 10) failed echo
replies (`Gossiper.java:1284-1289`; the WARN prints `11`), and again after each further run of failures.** Answer
commits `ea3ac8220e7` ("A53: Q53.1", 2026-10-12 10:21 CEST, holding all five answers) to `6b335e1cd6d` ("A53: final");
the commits for Q53.2 to the end are empty, within 57 s, against Q53's "commit and push after every question" (harmless,
noted). Rules: met otherwise (file and line for every answer; no DSE code in the collector's sentences; log texts with
`<x>`); the final check of Q53 (the pattern search) finds nothing.

### §1. What it explains, with A50's and A52's logs

* **Why the stuck node dialed 7001, and what moves it.** By (1) to (3), a DSE node moves its connections to a
  rolled-back node from `ssl_storage_port` to `storage_port` only when a new handshake stores `dse(6)` for it and its
  next connection attempt follows: in practice, when the rolled-back node opens a new connection to it. A52 §1 fits:
  node 2 moved at its next attempt after node 5's connection (20:48:31.7), node 3 created its new pool directly on
  `storage_port` after it (20:48:31.5), and node 1, to which node 5 opened no new connection, stayed on 7001.
  *2026-10-20 (A59 Q59.4, Q59.5): gossip does not store the rolled-back node's new `NET_VERSION` in this case: DSE
  ignores the `NET_VERSION` a rolled-back node gossips while its state is the dead one (`hibernate`), and does not
  receive it again within that generation ((a), (c)); so a new handshake is what moves a stuck node, as stated. Gossip
  stored the old one instead: at node 5's generation change `onRestart` stored node 5's previous version, HCD 2.0's 12
  (Q59.5 (i); inferred from the code and the timestamps, that state not being in the captures; "Still open" below).
  "Node 1 ... stayed on 7001" is not what the logs show: node 5's DSE handshake reached node 1 at 20:48:26.897
  (`debug-node1.txt:9796`) and node 1 moved to 7000 at 20:48:28.168 (`because peer version is dse(6)`, `:9799`), as
  this bullet's mechanism has it; node 1 went back to 7001 only in the pool it created after the generation change,
  because of `onRestart`'s 12.*
* **The rolled-back node's echo reset most likely frees a stuck node (inferred from (5) and the logs' timing).** The
  rolled-back node sends echoes to a peer it has heard of through gossip (A53 Q53.5: "the node that has received gossip
  about the peer"); each echo to a stuck peer fails, its reply having to come back over the stuck connection. After 11
  failures the rolled-back node destroys its own pool to that peer and dials it again. A50's logs, after the first
  restart: node 3 (the rolled-back node) first heard of node 2 at 20:46:46.6 (`has restarted, now UP`, most likely
  through node 1, inferred), logged the reset 122 s later (20:48:48.7, about 11 times 11 s), dialed node 2 on
  `storage_port` (20:48:49.7), node 2 connected back (20:48:50.08) and node 3 marked it `UP` (20:48:50.09). Node 2's own
  reset towards node 3 (20:48:45.1) did not free it by itself, as (2) predicts (after it, node 2 dialed node 3's 7001
  ten more times, 20:48:45.4 to 20:48:49.2, until node 3's connection at 20:48:49.7): the stuck side's reset makes a new
  pool with the same stored version. So the reset to look for is the rolled-back node's. In A52 node 5 first had node
  1's state at 20:48:28.3 and had six failed echo replies to it by 20:49:32.3, 11 s apart; the eleventh would have come
  at about 20:50:27, about 94 s after node 5's `NORMAL` line. Node 1's restart command came 51 s before that, and node 1
  marked node 5 `UP` at 20:49:57.0, about 30 s earlier than the reset path would have (inferred: the reset did not run).
  *2026-10-20 (A59 Q59.5 row 4, Q59.4): the 11 s are the echo's timeout, `request_timeout_in_ms` (10000 ms by
  default), plus about the 1 s gossip interval: the next attempt comes when the peer's state next arrives by gossip
  (`markAlive`, called from `applyStateLocally`). The stuck side's reset closes its pool and leaves the versions map
  as it is (no writer or remover there), as read above.*
* **It needs the rolled-back node to hear of the stuck node (inferred).** In A50, before the first restart, no node
  could pass the stuck nodes' state to the rolled-back node (both other nodes stuck, no upgraded node left): its gossip
  settle printed `Echos failed 0, Echos succeeded 0`, and it logged no reset in the nine minutes before the first
  restart, where eleven failures take about two minutes; the nodes stayed `DN` (A44: about 90 minutes, no echo logged;
  the same reading, inferred). On a cluster where at least one other node reaches both, the rolled-back node hears of
  every stuck node and its reset comes about eleven echo intervals after that (about two minutes at the 11 s seen in the
  lab).
* **It needs the rolled-back node to store `dse(6)` for the stuck node.** After the reset it dials the port of its own
  stored version. In A52's first rollback (the legacy port on) node 5, freshly started on DSE, dialed node 3 on 7001
  `because peer version is 12` (20:08:02.678): a handshake after node 5's start had stored `12` for node 3, most likely
  node 3's own connection on 7001 at the old version, which DSE accepts there only with the legacy port on (inferred).
  With the legacy port off that connection cannot be made, so the rolled-back node keeps the `dse(6)` of its own first
  handshake (A52: node 5 dialed node 1 on 7000 at its start), and its reset dials `storage_port` (inferred; A50's reset
  did). *2026-10-20 (A59 Q59.5 (ii)): read in DSE 6.9.26's code, against the logs: the `12` node 5 held for node 3
  came from node 3's inbound handshake at 12 on node 5's `ssl_storage_port` (20:07:44.105), which replaced the
  `dse(6)` stored by node 3's earlier handshake on 7000 (20:07:43.999); node 3 dialed at 12 because, when node 5's new
  generation reached it with a dead state (20:07:44.007), `onRestart` stored node 5's previous version, 12 (inferred:
  the `Setting version` trace lines are not in the logs). The rest of the bullet stands: with the legacy port off,
  that connection cannot be made.*
* **Still open.** Why node 1's connection, moved to `storage_port` at 20:48:28.2 by node 5's handshake (`because peer
  version is dse(6)`), was on `ssl_storage_port` in its new pool at 20:48:30.0: by (2) the stored version should have
  stayed `dse(6)`. Something stored a version below `DSE_697`, or the pool's creation reads another input. The pool was
  closed at 20:48:29.03, right after `Clearing interval times … due to generation change` and the `due to dead state`
  line, although A53 says marking a node down does not touch the pool (Errata).
  *Answered 2026-10-20 by A59 Q59.5 (i) and Q59.4 (a), (b): at node 5's generation change on node 1 (20:48:29.0)
  `onRestart` stored the `NET_VERSION` of node 5's previous generation, HCD 2.0's 12 (inferred: that state is not in
  the captures), and `onJoin` stored nothing for the new state, a dead one; the pool was closed by `markDead`, which
  notifies `StorageService.onDead`, which calls `MessagingService.convict` (Errata below). Nothing is left open here.*

### Errata (the answer)

* Q53.4 row 1 says "It does not touch the outbound pool; the pool is kept" and "Neither path calls
  `destroyConnectionPool`". The logs contradict the conclusion: at the generation change with a dead state, node 1
  closed its connections to node 5 (20:48:29.03) and logged `Creating messaging pool to /192.168.57.15` a second later;
  nodes 1 to 3 did the same in the first rollback (A52 §2). What the two named methods call is not contradicted; another
  path, most likely a listener of the generation change, closes the pool. *2026-10-20 (A59 Q59.5 row 1): the other
  path is `markDead`, which notifies every `onDead` listener; `StorageService.onDead` calls `MessagingService.convict`,
  which removes the pool and closes it. So Q53.4's "neither path calls `destroyConnectionPool`" is right as stated;
  its statement that only `destroyConnectionPool` removes a pool misses `MessagingService.convict`, and its "the pool
  is kept" is wrong.*
* Q53.4 row 2: "the existing pool remains in `channelManagers` and keeps retrying" is contradicted by the same
  `Creating messaging pool` line (20:48:30.027). *2026-10-20: the same cause, `StorageService.onDead` through
  `markDead` (A59 Q59.5 row 1).*
* Q53.5 row 1: the time between two echo attempts is given as the gossip interval (1 s); the logs show 11 s between two
  failed echo replies to the same peer (A52: six from 20:48:38.4 to 20:49:32.3; A50: 122 s from node 3's first news of
  node 2 to its reset, about 11 times 11 s). The interval is not answered by the source read. *2026-10-20 (A59
  Q59.5 row 4): answered: the echo's timeout, `request_timeout_in_ms` (10000 ms by default), plus the 1 s gossip
  interval; Q53.5 gave the second part only.*
* Q53.5 end paragraph and row 4: "after 10 consecutive failed echo replies", "another 10 failures": the WARN prints
  `11` (more than the threshold of 10).
* Q53.3 last row (beyond what was read): the explanation of `12` mixes the nodes ("the rolled-back node connected while
  the restarting node (node 5) had not yet completed the DSE handshake"; node 5 is the rolled-back node). Read with (2):
  the `12` held by nodes 1 to 3 is most likely the version stored while node 5 ran HCD 2.0, never cleared; the `12` node
  5 held for node 3 in the first rollback was stored after its start (§1). Both inferred. *2026-10-20 (A59 Q59.4,
  Q59.5): wrong in its conclusion. Nodes 1 and 3 did store 12 for node 5 at its second HCD 2.0 start (20:41:47; they
  logged `because peer version is 12` at 20:42:00.076 and 20:42:00.773, `debug-node1.txt:8672-8673`,
  `debug-node3.txt:8596-8597`; node 2 then held `dse(6)`, `debug-node2.txt:8703`), but the 11 of node 5's later
  handshakes replaced it before the second rollback (dials at 11 from 20:47:23, `debug-node1.txt:9485`,
  `debug-node3.txt:9340`): the 12 did not stay. At the end of node 5's second HCD 2.0 time nodes 1, 2 and 3 held the 11,
  and dialed node 5 at protocol version 11 until 20:48:26.865, 20:48:27.670 and 20:48:28.570 (`debug-node1.txt:9792`,
  `debug-node2.txt:9685`, `debug-node3.txt:9689`; failed dials, connection refused on 7001: node 5 was starting DSE). In
  the second rollback node 1 then stored `dse(6)` from node 5's DSE handshake (20:48:26.897); nodes 2 and 3 got no
  handshake from node 5 between its DSE start and their generation change (20:48:28.132 and 20:48:28.750,
  `debug-node2.txt:9688`, `debug-node3.txt:9692`; their last inbound channel from node 5 at 20:47:24, in its second HCD
  2.0 time) and kept the 11. At the generation change `onRestart` replaced either value with the `NET_VERSION` node 5
  had gossiped while it ran HCD 2.0, 12 (Q59.4 (b)): nodes 2 and 3 logged `because peer version is 12` at 20:48:28.675
  and 20:48:29.374 (`debug-node2.txt:9714`, `debug-node3.txt:9719`), direct evidence that 12 was stored after the
  generation change (the writer, `onRestart`, from the code). In the first rollback node 3 went the way node 1 went in
  the second: 11 (dials at 11 until 20:07:37.552, `debug-node3.txt:1473`), then `dse(6)` (20:07:43.901), then 12 at the
  generation change (20:07:44.007). The `12` node 5 held for node 3 was stored after its start, by node 3's inbound
  handshake at 12 (Q59.5 (ii)). The corrected reading and the second one now rest on DSE 6.9.26's code; the moments of
  the writes stay inferred (the `Setting version` trace lines are not in the logs).*
* ~~The header's Collector row says `collector` (the template's field is the collector's name).~~ *Withdrawn
  2026-10-14: the template's field is `<initials or role>`, and `collector` is a role.*

### Follow-ups, by severity

1. **Owner decision (MEDIUM, runbook)** — T2's restart becomes the fallback. It replaces, in `RUNBOOK.md` 1.2 §4 T2, "a
   node still `DN` at its turn is restarted … for one rule without a timing judgement". Of the DSE nodes the rolled-back
   node shows `DN` after its `NORMAL` line: one it sends echoes to (its `debug.log` has `Failed to receive echo reply
   from /<that node>`, a DEBUG line) is a restart candidate only if the rolled-back node still shows it `DN` after the
   rolled-back node's WARN `Resetting connection pool to /<that node>, too many failed echo attempts: <x>`, or if
   neither comes within 10 minutes of the `NORMAL` line (a safety bound); one it sends no echo to is a candidate at
   once; without a `debug.log`, every one waits for the reset within that bound. The resets run in parallel for every
   stuck node, so the wait does not add up per node. The candidates then follow 3ax's order, each re-checked on its own
   view at its turn (3aw) and restarted behind the gate (3bb). It reads the rolled-back node's logs and view, plus each
   candidate's view at its turn: no timed step (3az), no reading of every view (3ba). Our recommendation: yes. Not run
   in a lab as such (follow-up 4). *Answered 2026-10-12, "Yes" (decision 3bc).*
2. **MEDIUM (runbook)** — the texts that call Q53 pending are updated with §1: `RUNBOOK.md` §4 T2's "What the labs saw",
   section 6 ("With several data centers"), the header's not-validated row, and stage 14's update in `plan/stages.md`.
3. **LOW (facts, the collector, source only)** — which listener closes the pool towards a peer at its generation change
   with a dead state (A52, 20:48:29.0); what stored a version below `DSE_697` for node 5 on node 1 between 20:48:28.2
   and 20:48:30.0, and for node 3 on node 5 after node 5's start in the first rollback (20:08:02.678); what sets the
   11 s between two echo attempts. *(2026-10-19: asked in Q59.5, the second question split in two: (i) node 5 on node
   1, (ii) node 3 on node 5.)* *(2026-10-20: answered by A59 Q59.5; closed once "A59: review fixes" is checked, A59
   review below.)* *Closed 2026-10-20: the review fixes checked (A59 review below) and this review corrected with
   Q59.4 and Q59.5 (verdict item 2, §1, "Still open", the Errata).*
4. **LOW (lab)** — a rollback round where T2 waits for the rolled-back node's reset instead of restarting (Q51's `dc`
   setup, the legacy port off), with each node's `system.log` and `debug.log`.

## A54 — Q54 so far: eight stops in sections 0 to 1 (received 2026-10-12 and 2026-10-13, reviewed 2026-10-13)

**Verdict (interim: A54 is not finished; section 1b, section 1's third run and sections 2 to 4 are pending): every stop
so far is explained or attributed, none by runbook 1.2, whose T2 has still not run past its first step. Section 0
stopped four times on the lab host (the VMs off after a host shutdown, memory twice, the two lab networks inactive);
section 1's first and second rollbacks stopped on two lab bugs (fixed in lab `43f35f0` and `080b439`); section 1a
stopped on a stale view between two HCD 2.0 nodes after the host ran out of memory, a gap in the code addressed by
decision 3be (unit tests only; follow-up 1), and its canaries showed that stall's failures, accepted by the owner. Four
of these causes are not proven: why the VMs were off and that the dropped `ECHO_RSP` was node 4's answer (A54's
reading), the `\r\n` cause (the lab's reading, reproduced on stand-in output), and the canary failures on `dse-node-1`
and `dse-node-3` (put down to the stall from the times only).** Answer commits `0a0a0069e6f` ("A54: section 0-start",
2026-10-12) to `ae0f1184244` ("A54: section 1-rollback", 2026-10-13), with the second run's `t2.txt` in `c5070373122`.
Rules: met (each stop reported with its captures, no recovery without the owner, no DSE code).

### §1. The stops

1. **Section 0 (four stops on the host).** (a) 2026-10-12 11:54 UTC: every lab VM was off. The host was shut down on
   2026-10-10 at 15:49 and booted on 2026-10-12 at 09:12 (host local time, UTC+2; `last -x`), and the seven domains have
   autostart disabled; that this is why they were off is A54's reading (no domain log, which needs `sudo`). (b) 13:17:
   memory too low to start the VMs (2679 MB available; a 17.5 GB Java process with `-ea -XX:+UseThreadPriorities`, a
   test JVM, was the largest). (c) 14:10 and 15:50: the network `vagrant-libvirt` inactive, then memory low again. (d)
   15:54: the network `test-env0` inactive. Both lab networks have autostart off. After the owner had both started and
   memory allowed, section 0 passed.
2. **Section 1, first rollback.** It stopped before T0, at the lab's step 6 check (`'item' is undefined`): ansible-core
   2.19 renders `delegate_to` even on a skipped task, and the check delegates to the items of a loop that is undefined
   when the Paxos steps do not run. The rollback had only taken client traffic off, drained, stopped and disabled HCD
   2.0 on `dse-node-5`. Fixed in lab `43f35f0` (with the same pattern in the role `dse_security` and a default for the
   tools box); Q54's section 1a started HCD 2.0 again, and the owner allowed section 1's rollback to run once more.
3. **Section 1a, step 3.** `dse-node-6` (HCD 2.0) kept `dse-node-4` (HCD 2.0) `DN` while its gossip was current (same
   generation, heartbeat advancing, phi 0.42). Its logs: at 05:40:28 to 05:40:45 several nodes convicted others at once;
   node 6 reconnected to node 4 at 05:41:02 and 05:41:07; at 05:41:18 `ECHO_RSP messages were dropped ... 1 cross node
   ... 14530 ms`, and nodes `.11` and `.13` came back UP in the same second; no later line naming node 4, and no `is now
   UP` for it. The host was out of memory in that window (`1a-prep/diag/host-0540.txt`): a Docker container started on
   the host at 05:39:03, a workload other than the lab; `systemd-oomd` killed the browser's scope at 05:41:17; the
   kernel's out-of-memory killer ran at 05:41:18 to 05:41:19 and killed seven processes, none of the lab VMs. The stall
   coincides with it; that it caused the stall is not proven. The source explains the stale view (HCD 2.0 at the build
   Q54 runs): the pending echo request is not sent again with the same state, and stage 8's retry covered only DSE
   nodes, so one lost answer between two HCD 2.0 nodes keeps the view until a restart. That the dropped `ECHO_RSP` was
   node 4's answer is A54's reading, not proven. Recovery on the owner's instruction: `dse-node-6` drained and restarted
   at 09:49:24; the first check, 33 s later, found every node showing `6 UN`.
4. **Section 1a, step 4.** The canaries since section 0's mark were RED beyond the expected `dse-node-5` and
   `dse-node-6`: write, read and CAS failures through `dse-node-6` (its stale view while `dse-node-5` was down) and
   `dse-node-1` or `dse-node-3` unavailable once (the two nodes convicted in the stall, inferred from the times);
   `wrong_reads=0` and `cas_wrong=0` everywhere. Accepted by the owner (report and continue).
5. **Section 1, second rollback.** T0 and T1 as expected; T2 stopped at its first step: the playbook read `normal=none`
   although `dse-node-5`'s `system.log` has its `NORMAL` line 53 s after DSE's start and the wait returned before its
   600 s bound. Cause (the lab's reading, reproduced on stand-in output; A54 left it UNANSWERED):
   `ansible.builtin.script` runs over `ssh -tt`, so its output ends each line with `\r\n`, and the playbook's
   `^normal=(…)$` never matched (the log report after it failed the same way). Fixed in lab `080b439`; T2 restarted
   nothing, T3 did not run, every node showed `6 UN`. Q54's section 1b checks the `\r\n` on the node, ends that rollback
   by hand and upgrades `dse-node-5` again; section 1's rollback then runs a third time.

### Contradictions resolved and new

None with the runbook. New: decision 3be, in `DSE_6` mode an unanswered or failed echo request is sent again to any peer
(stage 14 branch, merged into the umbrella; unit tests; not yet run in a lab). `RUNBOOK.md` section 3b step 6c says what
to collect and how to clear an upgraded node shown `DN` by another (a restart as in "Stopping a node", only while every
other node is `UN`), with a troubleshooting row and 3be among the items not validated. Q54 has a rule for a stale view
between two HCD 2.0 nodes (one drain and restart of the viewer, report and continue), since its build predates the fix;
section 1b and the third run of section 1 (lab `080b439`).

### Errata (the answer)

1. The header's Completeness row stayed at "0 of 5 sections run (section 0 stopped at step 1: all lab VMs are shut off)"
   through `7b1cf9c2acf`, after sections 0 and 1a had run; the collector corrected it in `5e4c0c3b0d9` (section 1a's
   recovery) and extended it with section 1's second run.
2. ~~The Collector row reads `collector` (the same erratum as A53).~~ *Withdrawn 2026-10-14 (see A53's).*
3. The heading "### 1. to 4." with "Not run (stopped in section 0, step 1)" is left over from the first stop and
   contradicts the sections that follow; section 1a comes after "### 2. to 4." instead of before section 1.

### Follow-ups, by severity

1. **MEDIUM (code, then lab)** — reproduce the lost echo answer on purpose instead of waiting for a stall: an in-JVM
   test with two HCD 2.0 nodes in `DSE_6` mode that drops one `ECHO_RSP` (a message filter) and checks that the peer is
   marked up again with `answered the echo request sent again`; in the lab, a node paused past the echo timeout (`kill
   -STOP`, or `tc netem` loss on one link) on a build with 3be, checking the same line and that no view stays stale.
   Proposed for stage 14's gate (owner decision pending). *The lab round is part of stage 14's gate (decision 3bf,
   2026-10-13).*
2. **LOW (lab host)** — host hygiene: `AGENTS.md` ("The lab host") asks for "no other heavy workload on the host
   (browsers with many tabs, IDEs, builds, other VMs)"; A54 found a test JVM of 17.5 GB, a Docker container started
   during the session and browser scopes killed for memory. Later questionnaires also check for running containers in
   their memory step, and the lab's setup should start the two lab networks (or give them autostart), which caused two
   of section 0's stops.

## A54 — Q54 finished: section 1b, section 1's third run, sections 2 to 4 (received and reviewed 2026-10-13)

**Verdict: Q54 is done, and T2 as runbook 1.2 writes it (decision 3bc) ran end to end once, with the outcome A53
predicted. After the third rollback of `dse-node-5` to DSE with DSE's legacy port off, its own view listed `dse-node-1`
and `dse-node-3` `DN`; DSE's echo reset on `dse-node-5` freed both about 1 minute 50 seconds after their first failed
echo, T2 restarted nothing, and every node showed every node `UN` at T3's first poll. With the legacy port on (section
3) T2 was skipped, as designed. No canary failure was added after section 1a (checked: see §1). Two facts are still
open: the second handshake ERROR line that decision 3al expects (the window logs, never committed, are needed; §2) and,
from the earlier part, why the VMs were off. T2's "UN without a reset line" for `dse-node-3` was a race in the lab's
script, not a product behaviour (§2).** Answer commits `ae02696347a` ("A54: section 1b-prep") to `e171cd621aa` ("A54:
final"), lab `080b439`. Rules: met (every step's lines pasted, the two differences reported and continued as the steps
say, no DSE code).

### §1. What the sections show

1. **Section 1b.** The script of T2's first wait, run by Ansible as the rollback ran it, printed the `NORMAL` line it
   found with `\r\n` at the end of each line (`1b-prep/02-normal-script.txt`: the `stdout` field reads
   `normal=2026-10-13T10:54:07.545Z\r\n…`, while `stdout_lines` holds the clean lines): the cause of the second stop,
   the lab's reading until then, is now seen on the node. T3 by hand (6 UN at the first check, the client port on,
   `start_native_transport: true`) and the upgrade of `dse-node-5` (`failed=0`, `RESULT: GREEN`) passed; canaries RED
   only for `dse-node-5`.
2. **Section 1, third run.** T0 and T1 as expected; the `NORMAL` line 53 s after DSE's start (16:01:15.592), the check
   10 s later. List: `dse-node-1` and `dse-node-3` (both DSE), whose echo replies first failed at 16:01:01.057 and .059.
   `dse-node-5` logged `Resetting connection pool to /192.168.57.11, too many failed echo attempts: 11` at 16:02:47.855
   and the same for `.13` at 16:02:51.855, 107 s and 111 s after the first failed echo (stage 14's update of 2026-10-12
   on A53: the echo reset "most likely frees such a node about two minutes after it hears of it"; now seen once). Both
   nodes were `UN` in `dse-node-5`'s view at 16:02:54.325; no restart, no candidate; P1 at the first poll for all six
   nodes. The TLS check shows the DSE nodes connected to `dse-node-5` on `storage_port` 7000 and the HCD 2.0 nodes on
   7000 as well, every node seeing 6 `UN`. Canaries since section 1b: RED only for `dse-node-5`, no failure.
3. **Section 2.** DSE's legacy port on (nodes 1, 2, 3 and 5 restarted, every node `UN` after each), `dse-node-5`
   upgraded again; canaries RED only for the restarted coordinators, no failure.
4. **Section 3.** With `ssl_storage_port` 7001 listening, T2 was skipped (`T2 skipped: the case of runbook section 4
   does not apply`), T3's P1 passed (`dse-node-1` at the second poll). The handshake ERROR count on `dse-node-5` was 2,
   as decision 3al expects for two upgraded peers. The DSE nodes then reached `dse-node-5` on 7001.
5. **Section 4.** `dse-node-5` upgraded again; the canaries stopped. Their totals since section 0 hold the same
   `write_failures`, `read_failures` and `cas_failures` as the section 1a step 4 reports, number for number on all
   three canaries (local-quorum 8458, 8459, 2633; quorum 4439, 4438, 1827; each-quorum 4434, 4432, 1820), and
   `coordinator_unavailable` went from 3 to 13: the `cr` lines of sections 1b to 3 add 9 (`dse-node-5` six times:
   section 1b steps 4 and 5, section 1 step 3, section 2 twice, section 3; `dse-node-1`, `-2` and `-3` once each in
   section 2's restarts), and section 4's upgrade window adds `dse-node-5` once
   (`4-finish/lab/q54-dc/canary-after-dse-node-5.lab.txt`: `coordinator_unavailable=1`, `RESULT: GREEN`; section 4
   has no `cr` line). So sections 1b to 4 added no failure. `wrong_reads=0` and `cas_wrong=0` in
   every report of Q54.
6. **End state.** `dse-node-1..3` DSE 6.9.26 with `enable_legacy_ssl_storage_port: true`, `dse-node-4..6` HCD 2.0, each
   node `6 UN`, canaries stopped, no OOM kill; nothing destroyed.

### §2. Findings

1. **T2 recorded `dse-node-3` as "UN without a reset line" (lab bug, a race; fixed in the lab).** The wait read
   `system.log` at about 16:02:51.6 (it printed `.11`'s reset line at 16:02:51.621), then ran `nodetool status`, which
   returned at 16:02:54.325 with both nodes `UN`; `.13`'s reset line was logged at 16:02:51.855, while the status ran,
   so the script classified `.13` on a view without having read its line. Both outcomes free the node, so no decision
   changed; the record was wrong. Fixed in the lab's `t2_logs.py` (lab `c1ae17a`): `system.log` is read again after each
   status, and a node whose reset line appears in that read waits for the next status.
2. **One handshake ERROR line on `dse-node-5` in the third run, two expected (decision 3al; open).** The line at
   16:00:49,053 (`InboundHandshakeHandler`, `IndexOutOfBoundsException`) is most likely one upgraded peer's 4.0 dial
   (decision 3al's reading); which peer, and why the other one logged no such line in that window, needs the window
   logs. They were never committed:
   the repository's root `.gitignore` has `logs/`, so every `…/logs/` directory that Q54's `ci` copied was left out
   without a message (our questionnaire's fault; Q54's "twelve log files (copied when this run was committed)" was
   wrong). The collector commits them as they are ("A54: window logs"); the attribution follows. Fewer lines than
   upgraded peers fail no check (decision 3al counts them only to explain them), so this blocks nothing.
3. **Section 4 is as expected (an erratum of the answer, below).**

### Errata (the answer)

1. Section 4, "Differs from the expected result": it does not. Q54's section 4 step 3 (as revised on 2026-10-13
   before the run) allows `write_failures`, `read_failures` and `cas_failures` up to section 1a step 4's report plus
   the later `cr` lines, and lists as allowed every coordinator that was unavailable (`dse-node-2` among the nodes
   restarted on purpose in section 2). The totals equal that bound.
2. Section 1b, step 2: the `\r\n` of the pasted line was written as a real line break, so the line shows split in
   three; the capture `1b-prep/02-normal-script.txt` has it as printed.
3. Still from the first part: the heading "### 1. to 4." with "Not run (stopped in section 0, step 1)", left over
   from the first stop, contradicts the sections that follow it.

### Follow-ups, by severity

1. **MEDIUM (lab, stage 14's gate; decision 3bf)** — the lab round on a build with 3be (the A54 section above,
   follow-up 1): `collect/round2/Q55-echo-loss-3be-6926.md`, with lab `2b9c773` (`echo-loss.yml`,
   `cc5-build-update.yml`).
2. **LOW (the collector, then us)** — the window logs committed, then decision 3al's second line attributed (§2, finding
   2); if an upgraded peer can skip the 4.0 dial, the runbook's "per upgraded node" (section 3b step 5, section 4 "What
   to expect in the logs at DSE's start", and the troubleshooting row) becomes "at most one per upgraded node".
3. **LOW (questionnaires)** — every later `ci` adds the capture directory with `git add -f`, so that `logs/` is kept.

## A55 — The late echo answer on purpose, before and after decision 3be (received and reviewed 2026-10-14)

**Verdict: decision 3bf's lab round passed, and with it that item of stage 14's gate. On the build Q54 ran, the late
echo answer left `dse-node-6` showing `dse-node-4` `DN` for the whole 5 minutes the playbook watched (301.5 s after the
delay was removed), with no echo request sent again, as A54 section 1a saw for four hours; runbook section 3b step 6c's
restart cleared it. On the build with 3be, the same round twice (`dse-node-6` viewing `dse-node-4`, `dse-node-4` viewing
`dse-node-5`) ended with `answered the echo request sent again (attempt 8); marking it up` and `is now UP`, without a
restart: the viewer's log shows the peer marked up 18.0 s and 18.1 s after the delay was removed, and the playbook's
view showed it `UN` at 22.2 s and 22.5 s (both viewer clock minus peer clock). No wrong read and no wrong CAS result.
Both new lab playbooks ran as designed on their first run. A54's open handshake line is now attributed (§2): decision
3al's count becomes "at most one per upgraded node".** Answer commits `1fea43099e9` ("A54: window logs") to
`027870e3840` ("A55: final"), lab `2b9c773`. Rules: met, except two lines that called for a stop and report or were
miscounted (errata 1 and 2). Neither changes the outcome.

### §1. What the sections show

1. **Section 1.** The 3be build is `fa15ef2ba82`. Its only changes since Q49's build are `DseEchoRetries.java`,
   `Gossiper.java` and `DseEchoRetryTest.java`, and its tarball checksum is `7e42a50fb80a…`. The build ran with the VMs
   up (decision 3bg). After it, every node showed six nodes `UN`, there were no OOM kills, and 8957 MB were available.
   `netem` was loaded on `dse-node-4..6`.
2. **Section 2 (the build Q54 ran).** The playbook ran as designed. It stopped `dse-node-4` for 30 s, then delayed its
   connections to `dse-node-6` by 20 s and held the delay for 60 s. `dse-node-6` logged one `ECHO_RSP messages were
   dropped … 1 cross node` report, with a mean latency of 20924 ms, which is the delayed answer. It then logged no
   `sending it again` line and no `is now UP`. That build sends an echo request again only to a DSE peer, and
   `dse-node-4` runs HCD 2.0. This is A54 section 1a's stale view, made on purpose, and it confirms A54's reading of
   1a.
3. **Section 3 (runbook 6c).** Two `gossipinfo` reads showed the runbook's condition: `STATUS NORMAL` and a rising
   heartbeat while the node was shown `DN`. A drain logged `DRAINED`, then the restart ran. `dse-node-6` showed six
   nodes `UN` at the first check. The canaries' one read failure is erratum 1.
4. **Section 4.** `cc5-build-update.yml` replaced the build on `dse-node-4`, `-5` and `-6` in turn. It kept each node's
   configuration and saved a copy of it. Each node then showed every node `UN`, and every node showed it `UN`. The mode
   stayed `DSE_6` and `verify.yml` passed. The canaries had no failures; only the three restarted coordinators were
   unavailable, once each.

   Each stop was a run of "Stopping a node": the playbook stops a node through the lab's `drain_stop`, which runs
   `nodetool disablebinary`, waits 15 s, then drains. At `dse-node-5`'s stop, `each-quorum` had one read refused with
   `Server is shutting down` (08:43:25, the same second as its `coordinator_down`). That is the refusal at
   `disablebinary` the runbook describes. The canary counts it under `coordinator_unavailable`, not as a failure; the
   statement was not run, so a driver can retry it.
5. **Section 5 (the build with 3be).** The viewer sent the echo request again every 10 s, the request timeout.
   - **The retry times.** In the first round, attempt 1 went at 08:59:04.8 on the viewer's clock (attempt 2's line, at
     08:59:14.774, says it was sent 10004 ms before). So attempt k went at about 08:59:04.8 + 10 (k − 1) s.
   - **The logging.** Retries are logged at DEBUG for attempts 2 and 3, then for every tenth attempt (10, 20, …), so
     attempts 4 to 7 left no line.
   - **The seven drops.** Each of the round's seven `ECHO_RSP … dropped` reports, from 08:59:26 to 09:00:26, counts one
     cross-node answer, so each is one of the answers to attempts 1 to 7. Each arrived about 20 s late and was dropped
     as expired. The summary's count of seven is right.
   - **The answer that marked the peer up.** The answer to attempt 8 did it, at 09:00:22.4 in the viewer's log.
     Attempt 8 was the first retry certainly sent after the delay was removed (09:00:04.4 on the peer's clock); it
     went about 10 s after the removal. Attempt 7 went only about 0.4 s after the removal by the logged clocks, whose
     offset is unknown.

   The answers sent after the removal (attempt 8's) most likely waited behind the segments still in the queue on the
   peer's connection: the change to 0 ms applies only to new packets, the queued ones still leave at their time, and TCP
   delivers in order (inferred). The second round ended the same way, with the answer at 09:11:31.2. In that round
   attempt 7 went at about 09:11:14.5, 1.4 s after the removal by the logged clocks. Its answer was most likely dropped
   anyway, behind the queued segments (inferred).

   Both outcomes are well within the 60 s bound. The retry interval is one request timeout, 10 s. So an answer delayed
   past its expiry now costs the peer about the delay's tail plus at most one request timeout of `DN` after the delays
   stop, not a restart.
6. **The canaries.** The canaries' failures came at the rounds' pauses and delays, and once at section 3's restart.
   They always went through a node of the round or the restarted node, except one: `each-quorum`'s 08:17:08 read
   through `dse-node-5` during the pause of `dse-node-4`, which is allowed for any coordinator. The final totals equal
   the sum of the `cr` lines of sections 2 to 5: `each-quorum` `read_failures` 8 is 3 + 1 + 2 + 2 (see erratum 2).
   `wrong_reads=0` and `cas_wrong=0` in every report of Q55.

### §2. A54's handshake line, attributed (A54 finished, finding 2)

The window logs of A54 section 1's third run are in
`1-rollback/lab/q54-dc-rb1/rollback-dse-node-5.lab/20261013T155935Z/logs`. In time order, they show the following at
`dse-node-5`'s DSE start. Each time is from the clock of the node that logged it, and the clocks of different nodes are
not aligned.

- **16:00:48,677 (`dse-node-5`):** the connection attempt to `dse-node-4`.
- **16:00:49,045 (`dse-node-5`):** it started DSE's handshake with `dse-node-4`.
- **16:00:49,049 (`dse-node-5`):** `Peer /192.168.57.16:37640 wants to use a protocol version (110) …`. `dse-node-6`
  had dialed `dse-node-5` before `dse-node-5` dialed it; `dse-node-5` dialed `dse-node-6` only at 16:00:50,928.
- **16:00:49,051 (`dse-node-6`):** `Identified /192.168.57.15:7000 as a DSE 6 node (handshake reply with the DSE
  messaging version 1536)`; it then reconnected at version 11.
- **16:00:49,053 (`dse-node-5`):** the ERROR line (`IndexOutOfBoundsException` in `ThirdHandshakeMessage.maybeDecode`).
- **16:00:49,066 (`dse-node-4`):** `Identified /192.168.57.15:7000 as a DSE 6 node (DSE-flagged first handshake
  message)`.
- **16:00:49,142 (`dse-node-4`):** its own connection to `dse-node-5` opened directly at version 11. It never made a
  4.0 dial, so it caused no line.

So the one line came from `dse-node-6`'s dial. An upgraded peer that the restarted DSE node dials first learns DSE's
version from that handshake and causes no line on the DSE node. This capture shows only that a peer can cause none. The
upper bound of one per peer comes from the earlier rounds: the DSE 6.8.65 lab, A48, A49 and A51 never showed more than
one per upgraded peer.

The runbook therefore now says "at most one per upgraded node" in section 3b step 5, in section 4 "What to expect in
the logs at DSE's start", and in the troubleshooting row. This closes A54's follow-up 2.

### Errata (the answer)

1. **Section 3 step 3: a stop called for and not made.** The answer says `read_failures=1` on `each-quorum` was
   "allowed per Q55". It was not: that step allows only `coordinator dse-node-6.lab was unavailable` in `RESULT: RED:`,
   so the line called for a stop and report. That would also have saved the host's kernel log, which Q55's stop rule
   asks for when a request fails, so that log is missing.

   The failure is a `ReadTimeout` at 08:34:02, coordinated by `dse-node-4`, with 3 of the 4 responses `EACH_QUORUM`
   needed. The canary saw `dse-node-6`'s client port close at 08:33:37 (`coordinator_down`). After the 15 s wait, that
   puts the drain at about 08:33:52 to 08:34:00. With the server's read timeout (5 s by default), the read went out at
   about 08:33:57, during the drain (inferred).
   - Its cause was not traced: no log window of section 3 was collected.
   - It is most likely the kind of timeout any replica that stops mid-request can cause (inferred), and it says
     nothing about decision 3be.
   - Continuing changed nothing: section 4 checked every view again.

   Q55's expectation did not foresee this case (errata of the questionnaire, item 2).
2. **Section 6: the bound added up wrong.** For `each-quorum` the answer sums `read_failures` as 3 + 2 + 2 = 7 and calls
   the total of 8 "at or within the bound". The bound is the sum over sections 2 to 5, so it includes section 3's 1:
   3 + 1 + 2 + 2 = 8. The total equals it. The other counters are right, since sections 3 and 4 added nothing to them.
3. **Section 2 step 2: wrong text.** The text says "only nodes 4 and 6 showed failures". In
   `2-old/02-coordinators.txt`, `each-quorum`'s `dse-node-5` line has `read_failures=1`: the 08:17:08 read, which is
   allowed. The sentence just before it in the answer says this correctly.

### Errata (the questionnaire)

1. Section 4 step 2 read `/opt/cc5/conf/cassandra.yaml` without `sudo`, which printed `Permission denied`. The collector
   ran it with `sudo`, said so, and the capture holds that output.
2. Section 3 step 3 allowed no request failure at the restart of `dse-node-6`. A drain can most likely let a request
   already sent to that replica time out through another coordinator (erratum 1).

### Follow-ups, by severity

1. **LOW (questionnaires)** — later questionnaires:
   - read the HCD 2.0 configuration with `sudo`;
   - at a planned restart, allow request failures through any coordinator, counted (as sections 2 and 5 did), with
     `wrong_reads=0` and `cas_wrong=0` still required.

   An `EACH_QUORUM` coordinator in another data center waits for the drained replica too.
   *Applied 2026-10-14 in Q57 ("The canaries at an upgrade or a restart"; Q57 reads no HCD 2.0 file by hand: the
   playbooks read its log and configuration as root).*
2. **LOW (lab)** — `echo-loss.yml`'s header comment and summary say the drop count runs "to 5 s after the end of the
   delay". The queueing discipline is deleted 25 s after the removal (the delay plus 5 s), and the code counts to 5 s
   after that, so the count ends 30 s after the removal. Correct the wording at the next lab change.
   *Done 2026-10-14: lab `7cd879f`.*
3. **LOW (runbook)** — "Stopping a node", *Why, and what clients see*, now records A55's read refused at `disablebinary`
   and its timed-out read. It also says that a timed-out request, unlike a refused one, may have run (done in the same
   change).
4. **LOW (lab)** — the lab submodule pointer moves to `2b9c773`, since no questionnaire still pins an older lab commit
   (done in the same change).
5. **LOW (lab, the owner)** — `dse-node-4..6` keep Q49's build in `/opt/cc5-5.0.7.0-SNAPSHOT.old-<UTC>` and its saved
   configuration, store passwords included, under `/var/lib/cassandra/build-update/<UTC>/`. The next questionnaire on
   that cluster removes them, unless the owner wants them kept.
6. **LOW (code, optional)** — an in-JVM test that drops `ECHO_RSP` between two nodes in `DSE_6` mode would guard the
   gossiper path that `DseEchoRetryTest` covers only in isolation. The lab round now covers it once.

## A56 — M2 and M3 across data centers (received and reviewed 2026-10-14)

**Verdict: M2 and M3 across data centers pass, and with them that item of stage 14's gate (beyond the canaries: reads
beyond single rows and paging at `QUORUM` and `EACH_QUORUM`, logged batches, views). `m2-checks.yml` with
`m2_levels=multi-dc` passed all 1285 checks through the six coordinators (dc1 DSE 6.9.26, dc2 HCD 2.0), at `ONE`,
`QUORUM`, `ALL`, `LOCAL_QUORUM` and `EACH_QUORUM`, paging at `QUORUM` and `EACH_QUORUM` included; `m1-views-check.yml`
passed its 12 checks; `m3-checks.yml` passed 68 checks, the LWT totals, counters and batches among them, and failed one:
4 SERIAL reads through HCD 2.0 coordinators answered with a `WriteTimeout` of write type `CAS`, the known limitation of
decision 3t (runbook section 0), which the lab's script does not yet count as known (§1). The three canaries stayed
`RESULT: GREEN` with every failure counter at 0 through all of Q56; no wrong read, no wrong CAS result, no OOM kill, an
empty host kernel log (the answer's "2 lines" are two `-- No entries --`).** Answer commits `e91684d051d` ("A56: section
1-start") to `cfc15b3fcba` ("A56: final"), lab `62e3b41`. Rules: met (the one difference reported and continued as
section 3 says, `kl` run, no playbook run twice).

### §1. M3's one failure: decision 3t's known limitation

The check `LWT: no error other than an unknown outcome or a SERIAL read timeout under contention` counted 4 errors: 2
through `dse-node-5` and 2 through `dse-node-6` (none through `dse-node-4`). Each error sample is a `WriteTimeout` with
`write_type: CAS` and `consistency: SERIAL`, received 1 to 3 of 4 responses. The script counts such a timeout of the
conditional `UPDATE` as an unknown outcome, so the errors come from its `SELECT …` at `SERIAL`, where it accepts only a
`ReadTimeout`: on `dse-node-6` all five exceptions are sampled and all five are `WriteTimeout`/`CAS`, so both of its
errors are of that kind (inferred for `dse-node-5`, five of its six exceptions sampled). HCD 2.0's legacy Paxos read
rethrows the unknown result of its own (empty) proposal when fewer than a quorum accepted it
(`CasWriteUnknownResultException`, Apache Cassandra since 4.0, CASSANDRA-15350; a timeout from contention instead is
turned into a `ReadTimeout` with 0 responses), which a client on native protocol V4 receives as a `WriteTimeout` of
write type `CAS`; the DSE coordinators answered their contended SERIAL reads with a `ReadTimeout` (5 of them, 0
responses). That is decision 3t, in runbook section 0 ("Serial reads under contention fail with a write timeout, not a
read timeout"), at the end of section 3, in appendix C and in the troubleshooting row. It is its second occurrence in
the collector's labs: A41's first M3 run had one in the 60 serial reads coordinated by its upgraded node (none in its
re-run nor in A42's run; A41's review explained it, without a follow-up for the lab's script, and Q56 still expected
`errors 0`); here 4 in the 180 serial reads coordinated by HCD 2.0 nodes (60 attempts through each of three). Every
coordinator then read the same total at `SERIAL` and at `ALL` (277), within applied 274 and unknown 11: no lost update.

### Errata (the answer)

1. The header's Date row says 2026-10-12; Q56 ran on 2026-10-14.
2. Section 3, the sentence after `kl`: the 4 errors were on `dse-node-5` and `dse-node-6`, not on "nodes 4–6"
   (`dse-node-4` had 4 unknown outcomes and no error), and they came from the SERIAL reads, not from the conditional
   updates (§1).

### Follow-ups, by severity

1. **LOW (lab)** — `m3_checks.py`: count a `WriteTimeout` of write type `CAS` (or `CASWriteUnknown`) on a SERIAL read
   through an HCD 2.0 coordinator as `KNOWN` (decision 3t), not as an error, and say from which statement each sample
   comes; with the next lab change.
   *Done 2026-10-14: lab `7cd879f`, used by Q57.*
2. **LOW (runbook, done in the same change)** — the header's "Validated" and "Not validated" rows, section 0 and
   appendix C credit A56 (M2 and M3 across data centers with one product in each data center), and section 0's decision
   3t gives the new frequency; with the other changes of 2026-10-14 after decision 3bh, not yet reviewed by the owner.
   *Done 2026-10-14: approved by the owner (decision 3bk).*
3. **Stage 14's gate** — left: the owner's review of those runbook changes, and the later round on new clusters (M2 and
   M3 in a data center with both products, `rack` and `all` across data centers, the second data center's upgrade and
   the flag drop under internode TLS, the golden bytes of DSE's `FWD_TO` before TLS is applied).
   *2026-10-14: the review is done (decision 3bk); the round on new clusters is Q57,
   `collect/round2/Q57-fresh-clusters-tls-6926.md`.*

## A57 — New clusters: internode TLS `rack` across data centers to the flag drop (received and reviewed 2026-10-15)

**Verdict: the items of stage 14's gate that Q57's sections 2 to 7 covered pass, on DSE 6.9.26 with
`internode_encryption: rack` across two data centers (DSE's `enable_legacy_ssl_storage_port: true`, HCD 2.0's
`legacy_ssl_storage_port_enabled: false`, `internode_compression: dc`): `dc2` upgraded under TLS, then `dc1`'s two nodes
that are not seeds (the second data center's upgrade under TLS, with `dse-node-1` the only DSE node left), M2, M3 and
the views with `dc1` running both products (`m2-checks.yml` at the multi-dc levels 1281 checks passed; `m3-checks.yml`
69 passed and one `KNOWN`, decision 3t: 7 SERIAL reads through HCD 2.0 answered with a write timeout of write type
`CAS`; `m1-views-check.yml` 12 passed), the last node, the seed `dse-node-1`, upgraded with DSE's legacy TLS port still
on, and the flag drop under TLS (8 canary gates `GREEN`, the repairs of F3 on every node, every node listening on
`storage_port` only afterwards, its outbound connections encrypted except within a rack of one data center and to
itself, §1). The forwarding check passed 25 of 25 after each upgrade phase (sections 1, 3, 4, 6). The three canaries had
`wrong_reads=0`, `cas_wrong=0` and every failure counter at 0 in every section; their only `RED` reasons were the
coordinators switched on purpose (since section 3, each node twice). No OOM kill; no request failed, so no `kl` was
needed. The plain connections each node listed to its own address after the flag drop are its connection to itself, not
a product finding (§1). In the mixed phase the upgraded nodes' own connections were encrypted except within their rack,
by their logs; the DSE nodes' connections to the upgraded nodes' `storage_port` from another rack are encrypted by
inference only (§2). Section 8 (`all`) was skipped for time, so internode TLS `all` across data centers stays not
validated (follow-up 8).** Answer commits `8bdc634c201` ("A57: section rack-2-fresh") to `4eda34ebac2` ("A57: final"),
lab `7cd879f`, Q55's build (HCD 2.0 at `fa15ef2ba82`), without the fix of 2026-10-15 (the pre-4.0 params read within
their declared length): that fix changes only a forwarded write whose failures leave the consistency level unreachable,
and no request failed. Sections 0 and 1 (`a6417472d7e`, `aa041787201`, `8289f027f16`) were reviewed on 2026-10-15 with
the golden bytes of DSE's `FWD_TO` they gave (`plan/stages.md`, stage 14, the update "2026-10-15, A57 section 1";
`plan/stage14-multidc-audit.md`, section 3); the garbled count lines of section 1 step 6 are corrected here (erratum 2).
Rules: met, except the step times (not recorded) and the lines of errata 2 to 5. None changes the outcome.
*2026-10-15: verified by the upgraded nodes' logs (addendum).*

### §1. The node's own address in the plain lists after the flag drop

Section 7 step 3 expected each node's `plain to:` list to hold the node of the same rack and data center only
(`192.168.57.12` for node 1, `192.168.57.11` for node 2, `192.168.57.15` for node 4, `192.168.57.14` for node 5, none
for nodes 3 and 6). Each list also held the node's own address: node 1 `.11 .12`, node 2 `.11 .12`, node 3 `.13`, node 4
`.14 .15`, node 5 `.14 .15`, node 6 `.16`. The collector reported it and continued, as the step says.

In `rack-7-drop/lab/q57-rack-tls-none/`, each node's log has one or two outbound connections to its own address. The
first, of `SMALL_MESSAGES` (`/192.168.57.11:7000(/192.168.57.11:48166)->/192.168.57.11:7000-SMALL_MESSAGES-… encryption
= unencrypted` on node 1), opened 25.5 to 28.4 s after the node's start line on every node; a `LARGE_MESSAGES` one
followed on node 1 (107.5 s) and node 4 (75.1 s). Stock Cassandra 5.0 sends a message addressed to the node itself over
a real outbound connection (`MessagingService.send` logs `Message-to-self … going over MessagingService` at TRACE), and
with `rack`, `EncryptionOptions.shouldEncrypt` is false for the node's own address, which is in its own rack and data
center. The connection targets the node's own IP, so it never leaves the host. It is not new with the flag drop: the
outbound lists of sections 3, 4 and 6 show it on every upgraded node too, the `SMALL_MESSAGES` one 19.4 to 21.5 s after
each start, and the `LARGE_MESSAGES` one on node 4 at 60.8 s, on node 1 at 43.5 s, and on nodes 2, 3, 5 and 6 at 452 to
1941 s, all at about 12:45:28, during section 5; Q57 had no expectation there. Lab `internode-tls-check.yml`'s
`ss`-based "connected to" list leaves the node itself out ("not to itself"), but its log-based outbound list does not
(follow-up 1). With `all` the connection would be encrypted. Every other entry matches Q57: only the rack peers of
`dc1`'s `rack1` and of `dc2`'s `rack1` talk in plain; every outbound connection across racks and data centers is
encrypted (encrypted counts 27, 27, 25, 15, 15, 15).

### §2. The DSE nodes' connections to the upgraded nodes' `storage_port` in the mixed phase

The TLS evidence of sections 3 and 4 shows each upgraded node connected from the DSE nodes outside its rack on
`ssl_storage_port` (7001), as runbook section 0 says, but the DSE nodes also held connections to the upgraded nodes'
`storage_port` (7000) across racks and data centers: in section 3, `.11` to `.15:7000` and `.16:7000`, `.12` to
`.14:7000` and `.16:7000`, `.13` to `.14`, `.15` and `.16` on 7000; in section 4, `.11` to `.13`, `.15` and `.16`, all
on that port. Under `rack` HCD 2.0's `storage_port` also takes plain connections (the DSE node of the same rack talks in
plain there), and A57 has no evidence of how these were encrypted: the captures hold no inbound connection line with its
`encryption =` field (none in any `tls-*.txt`). That they are encrypted is inferred: DSE 6.9.26 dials, on `storage_port`
and with TLS where `internode_encryption` encrypts the pair, a peer whose messaging version it has not stored (A45
Q45.2, this file's A45 §1), as its first connection to an upgraded node is. The upgraded nodes' own outbound connections
are shown encrypted by their logs (the outbound lists of sections 3, 4 and 6: plain only to the node of the rack and to
itself). Until the logs are read (follow-up 2), the runbook credits the cross-rack connections from DSE to upgraded
nodes in the mixed phase as encrypted by inference.
*2026-10-15: verified by the upgraded nodes' logs (addendum).*

### §3. The host

- **Containers.** At section 3 step 1 the first `mem` printed `CONTAINERS RUNNING: stop`: two Docker containers that
  something else on the host had started, `testcontainers/ryuk` and an HCD 1.2.7 container (the collector's report; the
  capture holds only the second run). The collector stopped them and ran the same `mem` line once more (`MEMORY OK`,
  `containers: 0`), which Q57's host-memory rule allows. In A54 the host also ran other workloads: a test JVM of about
  17 GiB (total-vm 18051512 kB), and a Docker container started two minutes before the kernel's OOM kills
  (`q54-6926/1a-prep/diag/host-0540.txt`).
- **Swap.** That second run (`rack-3-dc2/host-free.txt`) shows 4375 MB available with swap nearly full, 8186 of 8191 MB
  used. `MEMORY OK` by the rule (2048 MB with the VMs up). Sections 4 to 7 had 4385 to 4879 MB available, with 7163 to
  7988 MB of swap used.
- **Section 2 across a night.** Its `00-start.txt` says 2026-10-14 19:19:27; its verify ran at 2026-10-15 11:54 UTC and
  it was committed at 12:00 UTC. The collector reported a rerun of `e2e.sh` after a mirror timeout; the capture holds
  the last run only.

### Errata (the answer)

Corrected in the answer file, each place marked *(Corrected at review, 2026-10-15: …)*:

1. The header's Date row says 2026-10-14; Q57 ran on 2026-10-14 and 2026-10-15.
2. Section 1 step 6: node 5's and node 6's count lines were garbled (`192.168.57.12 → 535:7000 114`, `→ :7000`). They
   are replaced by the lines of `none-1-fwd/06-counts-n5.txt` and `-n6.txt`, with the last line from
   `06-dump-fwd-to-nN.txt` and `06-connections-nN.txt`; they also show each upgraded node's own `FWD_TO` as a
   coordinator, to a `dc1` forwarder (node 5: 133, 124 and 131 packets to `.11`, `.12` and `.13`; node 6: 120, 141 and
   126). Node 4's block is expanded the same way from `06-counts-n4.txt` (follow-up 6).
3. Section 2's start said "2026-10-14 (from 00-start.txt)"; the file says 2026-10-14 19:19:27 (§3).
4. Section 2 step 4: the six repair lines read `['...', '...']`; they now give the durations of
   `rack-2-fresh/04-repair.txt` (2.9 to 5.4 s, `system_distributed` 3.0 to 4.8 s). The `INTERNODE_TLS` lines Q57 asks
   for in the answer were missing; added.
5. Section 3 step 1 said "as expected" although the first `mem` printed `CONTAINERS RUNNING: stop` (§3). The rerun the
   rule allows was right; the answer must say so. Added.
6. Section 7 step 3: a sentence on the node's own address, pointing to §1.

Not corrected, noted at each section: Q57 asks for each step's UTC time; sections 2 to 7 give only the section's start
(sections 0 and 1 give step 1's time only). The times were not recorded and are not reconstructed.

### Errata (the questionnaire)

1. Section 7 step 3's expected `plain to:` lists missed the node's connection to itself, which `rack` leaves plain (§1).
   Later questionnaires: expect the node's own address in that list, or none once the lab leaves it out (follow-up 1).
   *Applied in Q58 section 7 step 3, with lab `174b2c9`.*

### Follow-ups, by severity

1. **LOW (lab)** — `internode-tls-check.yml`: leave the node's own address out of the log-based outbound list, as the
   `ss` list does, or count it apart; with the next lab change.
   *Done 2026-10-15: lab `174b2c9` counts the node's connections to its own address apart (`; to itself (not counted):
   <n> encrypted, <n> unencrypted`); Q58 section 7 expects it.*
2. **LOW (lab, on the cluster A57 left running)** — grep the HCD 2.0 nodes' `system.log*`, the rotated ones included,
   for the inbound connection lines from DSE addresses during sections 3 to 6 and their `encryption` field, to settle
   §2. It depends on the running cluster and on logs that rotate: do it before the lab is next destroyed, and the next
   collector prompt copies the HCD 2.0 nodes' `system.log*`, the rotated ones included, into the captures first. Until
   then the runbook's credit for the cross-rack connections from DSE nodes to upgraded nodes in the mixed phase stays
   "inferred".
   *Done 2026-10-15: A57's post-review copied each upgraded node's `system.log` (none had rotated) and its connection
   lines (`post-review/conn-n1.txt` to `-n6.txt`); the 35 inbound connections from DSE nodes are encrypted across racks
   and data centers, on `storage_port` too (addendum below). The runbook now says so.*
3. **LOW (lab host, the owner)** — other workloads ran on the lab host during a round twice: in A57 two Docker
   containers, one of Testcontainers, which the `mem` check caught as designed; in A54 a test JVM of about 17 GiB
   (total-vm 18051512 kB) and a Docker container (§3). Keep test runs that start JVMs or containers off the host while a
   round runs.
4. **LOW (code)** — the preflight's `INTERNODE_TLS` text (`NodeInspector`) still says that internode TLS between DSE and
   HCD 2.0 "is validated in one data center only"; A51 validated `dc` and A57 `rack` across two data centers. Point it
   to the runbook's header instead of listing the runs, with the next code round. Meanwhile runbook section 1 says that
   the header supersedes it (done in the same change).
   *Done 2026-10-16: stage 14's code follow-ups (fork PR #56, `9e33c91411c`; integration `310c0ae041c`): the text now
   says that internode TLS between DSE and HCD 2.0 "is validated on DSE 6.9.26 with all, rack and dc, in one data center
   and between two, and on DSE 6.8.65 with all in one data center only", naming no lab run, and points to the runbook's
   header (its Validated and Not validated rows) and section 0 for the details; runbook section 1 names it (decision
   3bs).*
5. **Stage 14's gate (lab, no new run)** — the golden bytes of DSE's `FWD_FRM`: section 1's capture files, kept in the
   lab's `captures/` (sizes and sha256 in A57 section 1 step 6), hold the packets with `FWD_FRM` that `dse-node-4`, on
   DSE then, sent to the upgraded nodes: 789 to each of `dse-node-5` and `dse-node-6` in its own capture
   (`06-counts-n4.txt`), 788 from it in each of theirs (`06-counts-n5.txt`, `-n6.txt`). That they are DSE's forwarded
   writes is inferred until they are dumped (node 4's capture has no packet with `FWD_TO`, as DSE talks to DSE in its
   own messaging). Dump them with `pcap_handshakes.py --dump FWD_FRM`; keep the files until then.
   *Done 2026-10-15: A57's post-review dumped them (`post-review/03-dump-fwd-frm-n4.txt` to `-n6.txt`); the golden-bytes
   test `DseForwardFromCaptureTest` and two forwarding tests are on stage 14's branch (fork PR #54), tests only
   (addendum below).*
6. **LOW (answer, done in the same change)** — node 4's block of section 1 step 6 expanded like those of nodes 5 and 6
   (erratum 2).
7. **LOW (runbook, done in the same change)** — the header's "Scope", "Validated" and "Not validated" rows, "The
   procedure in brief", section 0, section 1 (DSE's legacy TLS port, and the paragraph on the preflight's text), section
   3b step 3 and appendix C credit A57 (internode TLS `rack` across two data centers through the second data center's
   upgrade, the last node with DSE's legacy TLS port on and the flag drop, the DSE nodes' cross-rack connections to the
   upgraded nodes' `storage_port` encrypted by inference, §2; M2 and M3 with a data center running both products; writes
   at `EACH_QUORUM` and `ALL` through every node and the clients at `QUORUM` and `EACH_QUORUM`); section 0 adds that a
   node's connection to itself stays plain under `rack`, and decision 3t's frequency; the Version and Status rows say
   so, pending the owner's review.
   *2026-10-15: the credit for the DSE nodes' cross-rack connections now rests on the upgraded nodes' logs (follow-up
   2), still pending the owner's review.*
8. **Stage 14's gate** — left: the owner's review of those runbook changes; with the next build, the lab check of a DSE
   coordinator's write failing behind an HCD 2.0 forwarder; the dump of DSE's `FWD_FRM` (follow-up 5); the capture of
   the cross-DC handshake that the gate's text names (the update of 2026-10-08), which A51 met only partly (the
   handshakes inside `dc2`, in plain) and A57 does not add to: its section 1 capture ran without internode compression
   and saw no connection open (`connections: 0` on all three nodes), and sections 2 to 7 encrypt every pair across data
   centers, so it needs a round without TLS and with `internode_compression: dc` that captures a connection across data
   centers as it opens; and internode TLS `all` across data centers on DSE 6.9, which stays open for a later round. The
   gate's own text names internode TLS `dc`, then `rack`, across data centers; the lists of what remains have carried
   "`rack` (and `all` on DSE 6.9)" since 2026-10-10, and Q57 ran `all` only if time allowed. Whether stage 14 closes
   without `all` is the owner's question.
   *2026-10-15: the dump of DSE's `FWD_FRM` is done and its golden bytes tested (follow-up 5).*
   *2026-10-15: the runbook changes approved (decision 3bm); the gate waits for `all` (decision 3bn). The rest is
   `collect/round2/Q58-handshake-failed-write-tls-all-6926.md`: the cross-DC handshake capture (section 1), the failed
   forwarded write with the new build (sections 1 and 2) and `all` across data centers (sections 3 to 7).*
9. **LOW (code)** — the preflight's aggregate compares `internode_encryption` and, with internode encryption,
   `ssl_storage_port` across the nodes (`ClusterAggregate`), not `storage_port`, which DSE needs the same on every node
   and which this software gives every address of a pre-4.0 message (addendum); compare it too, with the next code
   round.
   *Done 2026-10-16: stage 14's code follow-ups (fork PR #56, `464fa04ba51`; integration `310c0ae041c`): the aggregate's
   `MIXED_STORAGE_PORTS`, blocking (decision 3br), when the DSE nodes differ in `storage_port` (a missing key counts as
   7000); runbook appendices A.11 and B list it (decision 3bs). The addendum's reason is corrected below: DSE dials its
   own `storage_port` without TLS, but with TLS DSE 6.9.26's code dials `ssl_storage_port` towards a peer below DSE
   6.9.7 (A45 Q45.2, A53 Q53.2) and DSE 6.8.65's towards every peer it encrypts to (A45 Q45.1 item 5), so the rule rests
   on this software's port completion.*

### Addendum (2026-10-15): A57's post-review

Answer section "Post-review", commit `c58987a32b5` ("A57: section post-review"), captures in
`captures/q57-6926/post-review/`, run on the cluster A57 left (all six nodes on HCD 2.0 in `NONE`).

**The DSE nodes' inbound connections (follow-up 2).** Each node's `system.log` holds the run since its HCD 2.0 start,
with no rotated file (`01-files.txt`). In `conn-n1.txt` to `-n6.txt`, every inbound `messaging connection established`
line whose sender still ran DSE at that time (the line's time before the sender's HCD 2.0 start line of the TLS evidence
of sections 3 to 6) is a `LEGACY_MESSAGES` connection at messaging version 11: 35 in all, the 35 `LEGACY_MESSAGES` lines
of the six files. 30 are across racks or data centers, all encrypted (TLSv1.3): 10 on `storage_port` (the connection id
`->/<ip>:7000-`) and 20 on `ssl_storage_port` (`->/<ip>:7000(/<ip>:7001)-`), from `.11` to `.13`, `.14`, `.15` and
`.16`, `.12` to `.14`, `.15` and `.16`, `.13` to `.12`, `.14`, `.15` and `.16`, `.14` to `.16` and `.16` to `.15`. The
other 5 are within a rack, plain: `.11` to `.12` (3) and `.14` to `.15` (2). So §2's inference is verified: DSE 6.9.26
encrypts its connections to an upgraded node across racks on `storage_port` as well as on `ssl_storage_port`. The
runbook's header, section 0 and the stage 14 audit now cite the logs. The same 35 lines show DSE's rule for
`internode_compression: dc` (Q43.03): the 21 across data centers have LZ4 framing, the 14 within a data center none
(`UNPROTECTED`), within a rack (`.11` to `.12`, `.14` to `.15`) and across racks (`.11` to `.13`, `.13` to `.12`, `.14`
to `.16`, `.16` to `.15`) alike; the runbook's "Not validated" row and section 0 now say so. The bytes of that framing,
like those of the cross-DC handshake, are still not captured, so the gate's item of the cross-DC handshake capture stays
as it is.

**DSE's `FWD_FRM` (follow-up 5).** `03-dump-fwd-frm-n4.txt` holds 32 packets, `-n5.txt` and `-n6.txt` 16 each: 32
messages, each seen at both ends, each a whole mutation in one packet, in two layouts. The DSE forwarder `.14` to `.15`
and `.16` (16): its own address in the header, then `FWD_FRM` (4 bytes, the coordinator's IPv4 address without a port)
and `CAL_BAC` (1 byte, `00`); 133 or 134 bytes. The upgraded forwarders `.15` and `.16` to `.14` (16): the coordinator's
address in the header and `FWD_FRM` only, with no `CAL_BAC`, 119 or 120 bytes: their build predates the fix of
2026-10-15, so DSE's padded `FWD_TO` had swallowed the `CAL_BAC` they would pass on, the bug of section 1 seen on the
wire. Stage 14's branch tests them (fork PR #54, tests only, no product change; merged into `dse-to-cc5-s14-multidc` and
`dse-to-cc5-integration`, where on JDK 17 `DseForwardFromCaptureTest` 7/7, `MutationVerbHandlerForwardingTest` 9/9 and
`DseForwardToCaptureTest` 14/14 pass): this software reads both layouts, writes the DSE forwarder's messages byte for
byte but for the creation time, and its forwarded copy of a DSE coordinator's message carries DSE's exact params; a
target answers the coordinator in `FWD_FRM`, under DSE's id, not the forwarder. One difference stays: in a forwarded
copy this software writes the coordinator in the header address, DSE its own. This software's receiver ignores that
field; what DSE does with it is not tested, but DSE received about 1580 such copies in A57 section 1 (772 from `.15` and
808 from `.16` in their captures) with no canary write failure. The 4-byte `FWD_FRM` value carries no port. That is the
general rule in `DSE_6`: every pre-4.0 address without a port, `FWD_FRM` and the sender in the header alike
(`InetAddressAndPort.Serializer.deserialize` and `extract`, sizes 4 and 16, then `getByAddress`), gets this node's own
`storage_port`, the default port `DatabaseDescriptor` sets from it. It is safe because DSE dials every peer on its own
`storage_port`: without encryption `portFor` returns `storage_port` whatever the peer's version (A45 Q45.2, row (e)),
with it `storage_port` or `ssl_storage_port`, both its own (A45 §1 of this file); A12 says the same
(`A12-v3-rewrite-unreviewed.md` Q12.06, unreviewed). So a working DSE cluster has one `storage_port`. *Correction
(2026-10-16, decision 3bs): that holds without TLS, and for DSE 6.9.26 with TLS towards a peer at 6.9.7 or later or of
unknown version (A45 Q45.2 rows (a) and (d)); towards a peer below DSE 6.9.7, the upgraded nodes included, DSE 6.9.26's
code dials `ssl_storage_port` (A45 Q45.2 rows (b) and (c), A53 Q53.2), and DSE 6.8.65's towards every peer it encrypts
to (A45 Q45.1 item 5, checked on the 6.8.65 jar in A46's review). So a DSE cluster whose nodes are below 6.9.7, with
internode TLS, could run with several `storage_port` values on its encrypted pairs (with `dc` or `rack` the plain pairs
still use `storage_port`); the rule rests on this software's port completion, and the runbook's section 3b step 3 no
longer gives DSE's dialling as its reason.* The preflight lists `storage_port` among the settings to carry
(`NodeInspector`), but its aggregate compares only `internode_encryption` and `ssl_storage_port` across the nodes
(`ClusterAggregate`; follow-up 9). The runbook now says to keep `storage_port` as DSE's, the same on every node, with or
without TLS (section 3b step 3, with a cross-reference in section 0's internode TLS item; pending the owner's review).
*(2026-10-16: approved, decision 3bm; its reason corrected by 3bs.)*

**Errata (the answer, post-review).** Step 2 gives step 1's time (15:50:39, the time of `00-start.txt`) and step 3 an
approximate one ("~15:51"): the step times were not recorded separately. The `first line` times of `02-counts.txt` are
those of the first connection line of each node's extract, 9 to 12 s after its HCD 2.0 start line (node 1: 12:57:47
against 12:57:37), not of `system.log`. The lines the answer prints match the files; nothing is corrected in the answer.

## A58 — The cross-DC handshake, a failed forwarded write, internode TLS `all` across data centers (received and reviewed 2026-10-16)

**Verdict: A58 meets Q58's gate, and with it stage 14's lab gate is complete (decision 3bn's TLS `all` included).** On
DSE 6.9.26, two data centers of three nodes, the first lab round on a build that meets the runbook's build requirement
(HCD 2.0 at `d603c5fca24`, the fix of 2026-10-15 its only code change since Q55's build):

* **A DSE coordinator's write failing behind HCD 2.0 forwarders** (section 2, second run): with `dc2` on HCD 2.0 and
  `dse-node-6` refusing mutations above 1024 KiB, 12 writes of 1536 KiB at `ALL` through the DSE coordinators of `dc1`
  all answered `WriteFailure` (`failures` 1, the failing endpoint `/192.168.57.16`), fastest 31.4 ms, median 48.4 ms,
  slowest 77.6 ms against the 2000 ms write timeout (per coordinator 65.6, 77.6 and 65.0 ms); `check: RESULT: 7 passed`,
  12 refused-mutation lines in the replica's log, no row left. All 12 went through HCD 2.0 forwarders that read DSE's
  padded `FWD_TO`, so all depended on the fix of 2026-10-15: a refusing node answers only when it has read `CAL_BAC`
  after the padded list (`InboundSink.fail` sends nothing without `callBackOnFailure()`). In 8 the refusing replica was
  a target, the values reaching `dse-node-6` from the HCD 2.0 forwarders `.14` (5) and `.15` (3), so the forwarder also
  passed `CAL_BAC` on; in the other 4 (`.12` and `.13`, 2 each) `dse-node-6` was the forwarder and refused before
  forwarding (`MutationVerbHandler` checks the size before `forwardToLocalNodes`). The comparison
  with every node on DSE (section 1) gave the same: 12 `WriteFailure`, slowest 134.9 ms in the second run and 184.4 ms
  in the first.
* **The handshakes of a node's upgrade, captured across data centers** (section 1 step 8, both runs): HCD 2.0's pre-4.0
  first message at version 11 with the compression bit set across data centers (`0x00000b05` to `0x00000b07`, `.15` to
  `dc1`) and clear within `dc2` (`0x00000b11` to `0x00000b13`; the second run saw `b11` and `b12` only, §2); no `TLS`
  line and no 4.0 handshake (`0x6e0c6e…`) from `.15`. DSE opened every connection to `.15` with its own first message,
  `0x0600ff04` across data centers (bit set) and `0x0600ff00` within `dc2` (bit clear); no plain pre-4.0 DSE word, which
  Q58 expected by mistake (§1, questionnaire erratum 1). The upgraded node's log agrees: inbound across data centers at
  version 11 with LZ4 framing, within `dc2` with none (`UNPROTECTED`), all plain (no TLS in that cluster).
* **Internode TLS `all` across data centers** (sections 3 to 7, DSE's `enable_legacy_ssl_storage_port: true`, HCD 2.0's
  `legacy_ssl_storage_port_enabled: false`, `internode_compression: dc`): the full repair and the preflight (six
  `READY`, `Reports read: 6, in 2 data centers`, `nodes with INTERNODE_TLS: 6`; one `SSTABLE_WITHOUT_TOC` on
  `dse-node-2`, §3); `dc2` upgraded (`Upgraded 3 node(s)`), then `dc1`'s two nodes that are not seeds (the second data
  center's upgrade, `connected from 192.168.57.11` alone on the five upgraded nodes), then the seed `dse-node-1` with
  DSE's legacy TLS port still on (the last node), then the flag drop with F3 (eight canary gates `GREEN`); after it
  every node listening on `[7000]` only, 0 unencrypted outbound connections and the node's connection to itself
  encrypted (with `all`, unlike `rack` in A57). Every connection line of every node's log is encrypted: 0 unencrypted of
  923, `LEGACY_MESSAGES` 0, 4, 2, 6, 10 and 8 on nodes 1 to 6, the 30 inbound connections from DSE senders, 9 of them on
  `storage_port` (`->/<ip>:7000-`) and 21 on `ssl_storage_port` (`->/<ip>:7000(/<ip>:7001)-`), all TLSv1.3 (§4). The
  forwarding check passed 25 of 25 after each upgrade phase: sections 4, 5 and 6 (and section 2, without TLS).

The three canaries had `wrong_reads=0`, `cas_wrong=0` and every failure counter at 0 in every section of both runs;
their only `RED` reasons were the coordinators switched on purpose (in sections 4 to 7, each node twice). No OOM kill;
no request failed, so no kernel log was needed. Answer commits `9b854f2eb9f` ("A58: section 0-build") to `cae05e88275`
("A58: final"), and `05e615e0c97` ("A58: section post-review"); lab `174b2c9`. Rules: met (no `.pcap`, log archive or
password committed; the lab pointer unchanged; the first run moved by plain renames), except the step times that erratum
6 lists and the claims errata 3 and 5 correct or mark. None changes the outcome.

### §1. DSE's first message: the flagged one, on every connection

Q58 expected, from the DSE nodes of `dc1` to the upgraded `.15`, a plain pre-4.0 word (`0x00000b04` or `0x00000c04`)
with the compression bit set, "to be seen". None came: in both runs every DSE connection to `.15` opened with DSE's own
first message, `0x0600ff04` across data centers, `0x0600ff00` within `dc2`. That is A34's fact (Q34.07): **DSE 6.9.26
completes its flagged handshake on the same socket**, where DSE 6.8.65 closes it and reconnects at 11. A first contact
therefore never needs a plain word; DSE would send one only on a later connection, once it has stored the upgraded
node's version, and none opened during the captures. In each run the 10 DSE sockets opened after HCD 2.0's startup line
match HCD 2.0's `LEGACY_MESSAGES … messaging connection established, version = 11` lines one for one by source port
(second run: `.13:39219` carries `0x0600ff04` at 10:11:07.397 and is established at 10:11:07,404), and HCD 2.0 logged
`Identified /192.168.57.1x:7000 as a DSE 6 node (DSE-flagged first handshake message)`, which comes only from
`confirmPre40` after the third message on the flagged socket. What stays unobserved: whether DSE 6.9.26 ever sends a
plain word across data centers, and with which bit. The code's comments still describe 6.8's reconnect as the DSE
behaviour (follow-up 1).

**The 8 early sockets (settled by the post-review).** In each run four DSE sockets to `.15` opened before the main wave
(first run 08:05:01 to 08:05:05 UTC from `.11`, `.13`, `.16`, `.14`; second run 10:09:53 to 10:09:57 from `.16`, `.11`,
`.12`, `.13`) with no matching line in HCD 2.0's log. The post-review dumped them from the kept captures of `dse-node-5`
(sha256 equal to A58's tables): each completed its TCP handshake, DSE's 8-byte first message got a 4-byte answer within
0.15 to 1.5 ms, DSE then sent its 35-byte third message and gossip, `.15` sent nothing more, and `.15` sent the first
FIN on all four within 0.4 ms (first run 08:05:07.047, second run 10:09:58.513 UTC), no RST. The answer is `00000600`
and the third message `0000060004c0a839xx02000e` followed by `BASE_TIMESTAMP`: the exact shape of DSE's own handshake in
`test/data/dse-compat/handshake/dse-6.9.26.txt` (A31: `msg2 00000600`, `msg3 0000060004c0a8390b02000e…`). HCD 2.0
answers a pre-4.0 first message with the dialect, `0000000b` (`HandshakeProtocol.Accept.respondPre40` with
`DSE_DIALECT`, 11). So `.15` was still DSE: these are DSE-to-DSE connections in the upgrade's steps before the switch,
and the four simultaneous FINs are DSE's drain and stop. No HCD 2.0 socket is involved: every socket HCD 2.0 accepted
matched an established line, and DSE 6.9.26 never needed the reconnect path (`isAbandonedByDse`) in A58.

### §2. Section 1's second run: one connection fewer within `dc2`

Node 5's lines within `dc2` went from 11 to 9: no `0x00000b13` and one `0x0600ff00` fewer from `.14` (the first run's
early socket, §1). Not a difference: Q58 allows `0x00000b11`, `0x00000b12` or `0x00000b13`, and the large-message
connection opens only when a large message needs it (first run at 08:07:22; in the second the capture stopped before one
was needed, while `.15` to `.11` `0x00000b07` opened at 10:12:37). The answer's item read "one connection fewer within
`dc2`; the first run had one" (erratum 2).

### §3. The preflight's `SSTABLE_WITHOUT_TOC` on `dse-node-2`

`system_distributed.nodesync_status: 1 (bb-1-bti-Data.db)`, about two and a half minutes after the repairs began
(11:04:55; the report's `generated_at` is 11:07:18.748Z): most likely a flush caught before its `TOC.txt` was written.
Q58 listed it as possible, and the finding says that both products write the missing TOC when they open the sstable.
Benign; no action. *Note (2026-10-21, L04):* the finding's text was wrong for DSE 6.8.65 (DSE 6.9.26, which A58 ran, was
not checked): DSE 6.8.65, restarted, opened such an sstable and wrote no `TOC.txt`
(`collect/local/L04-m1-rerun-6865.md`, section 9, finding 1); only HCD 2.0 writes the missing one there. L04 found the
cause of its own `SSTABLE_WITHOUT_TOC` in DSE's zero-copy streaming during the repair of runbook section 1 item 6
(`ZeroCopySSTableWriter … Writing partial component DATA to …`), which writes an sstable with only its data, partition
index, row index and statistics files and, for a compressed table, its compression info; that is a more likely cause
here than a flush caught mid-write, which the scan cannot see (it reads only the sstables of committed transactions),
the report having been written during the repairs; the same warning on two DSE 6.9.26 nodes of A49's preflight (step
1.6, nodes 2 and 3), and on node 2 for `system_auth.roles` and `system_distributed.nodesync_status` in A51's
(`captures/q51-6926/dc-1-fresh/lab/q51-dc-preflight/preflight-dse-node-2.lab.txt`), may have the same cause (not
checked). Not confirmed: DSE's logs were not kept for it, and whether DSE 6.9's zero-copy streaming leaves sstables
without `TOC.txt` is a question for the collector. The text and its remedy are fixed (stage 15 (a)'s next code round,
`ab92bd28d35`).

### §4. The DSE nodes' connections to the upgraded nodes under `all`

Section 4's TLS evidence shows the DSE nodes reaching the upgraded nodes on `ssl_storage_port` (7001) and also on
`storage_port`: `.11` to `.16:7000`, `.12` to `.14:7000` and `.16:7000`, `.13` to `.15:7000` and `.16:7000`, and in
section 5 also `.11` to `.12:7000` (6 distinct pairs). Section 7 step 5's logs settle A57 §2 for `all`: the 30
`LEGACY_MESSAGES` lines (the inbound connections from DSE senders) are all encrypted, 9 on `storage_port` and 21 on
`ssl_storage_port`. The other version-11 lines are HCD 2.0 nodes talking at 11 to a peer whose DSE release they still
held, for example node 1's inbound `/192.168.57.12:7000(…)->/192.168.57.11:7000-URGENT_MESSAGES-… version = 11` at
11:54:09, after its own upgrade: so node 1 has version-11 lines and `LEGACY_MESSAGES 0` (erratum 1).

### §5. The first run, the network and the host restart

The first run of sections 1 and 2 (`none-1-hs-run1`, `none-2-fail-run1`) passed section 1 and stopped at section 2 step
2: the upgrade of `dse-node-6` failed in "Install the JDK and cqlsh prerequisites" (`Curl error (28)` to
`mirrors.almalinux.org`), at the time of an `AWSVPNClient` segfault in the host's kernel log (08:18:24 UTC): the owner
was changing VPNs on the lab host. The collector stopped as Q58 says; nothing was restarted. The lab's upgrade had
already drained, stopped and disabled DSE when it installed the JDK, and its rescue does not start DSE again, so the
failure left the node down with nothing to start (follow-up 4). The runbook had the same order (JDK checked and the
tarball unpacked in section 3b step 3, after the drain); decision 3bo moves them before the drain and adds the way back
to DSE; its revision after review (decision 3bp, approved by the owner) moves them before section 3a ("Staging, before
3a"). Before the return was tried, the lab host was restarted and every VM went down without a drain; on the owner's
decision the first run was kept as a record and sections 1 and 2 ran again on a new cluster (the "Lab host restarted"
part of the answer, commit `8a296854c71`).

### §6. The host

Q58's host rule (no browser with many tabs): the answer records a browser, a chat client and the collector's sessions,
under the owner's relaxation of 2026-10-07, and the VPN changes of §5. No `mem` check failed and no OOM kill occurred;
the only effect was the network failure.

### Errata (the answer)

Corrected in the answer file, each place marked *(Corrected at review, 2026-10-16: …)*:

1. Section 7 step 5: "the kinds seen at version 11 (the pre-4.0 dialect with DSE, `LEGACY_MESSAGES`)": only the
   inbound lines from DSE senders are `LEGACY_MESSAGES`; the other version-11 lines are HCD 2.0 nodes talking at 11 to a
   peer whose DSE release they still held (§4).
2. Section 1 (second run) step 8, difference 2: the garbled "one connection fewer within `dc2`; the first run had one"
   explained, and marked as not a difference (§2).
3. Section 2 (second run) step 4: "the DSE coordinators hint them and keep those hints" is Q58's expectation, not
   observed (no hint count was captured); the forwarders' part added: all 12 through HCD 2.0 forwarders that read DSE's
   padded `FWD_TO`, in 8 the refusing replica a target (the verdict).
4. Section 4 step 4: the DSE nodes reach the upgraded nodes on `storage_port` too (5 pairs there, and in section 5
   also `.11` to `.12:7000`: 6 distinct pairs), all encrypted by section 7's logs (§4).
5. A claim without a file, marked as printed only: section 2 (second run) step 1's mirror check (no file in
   `none-2-fail/`). The memory lines of section 1 step 6 in both runs have their file, `vms/host-free-6.txt` (available
   8460 MB in the first run, 8118 MB in the second); the answer now names it.

Not corrected, noted here:

6. Some step times are missing (second run: section 1 step 1's e2e start, section 3 step 1's e2e start, section 2 step
   2's `cr`, file `canary-102925.txt`; section 1 step 6 omits the time of capture, 10:07:33, that the first run gave);
   step 2 shares step 1's second in sections 4 to 7 and in the first run's section 2, plausible as `mem` takes under a
   second.
7. The committed copies of the first run keep the lab paths of the time (`none-1-hs-run1/lab/q58-none/`, and
   `08-pcap-files.txt` naming `../captures/q58-none-hs/`), consistent with a rename made after the commit, as the "Lab
   host restarted" part says. Every `Files:` path exists.

### Errata (the questionnaire)

1. "What it is for" and section 1 step 8 expected DSE's plain pre-4.0 word across data centers "to be seen". It
   conflicts with A34 (Q34.07): DSE 6.9.26 completes its flagged handshake on the same socket, so a first contact uses
   `0x0600ff…` only (§1). *Marked in Q58 at both places.*

### Follow-ups, by severity

1. **LOW (code)** — `InboundConnectionInitiator`: the javadoc of `initiatePre40` says that DSE gives up the socket of
   its flagged first message and reconnects at 11, and a comment of the pre-4.0 decoding says that in practice it sees
   only plain requests at 10 or 11; and the javadoc of `DsePeers.fromPre40Initiate` says "Not reached with DSE 6.8.65
   … kept for a DSE version that would send it", while DSE 6.9.26 reaches it on every first contact (A58's
   `Identified … (DSE-flagged first handshake message)` lines). All describe DSE 6.8.65 only. Say "DSE 6.8.65; DSE
   6.9.26 completes the handshake on the same socket (A34, A58)", with the next code round.
   *Done 2026-10-16: stage 14's code follow-ups (fork PR #56, `5bc6377a852`; integration `310c0ae041c`): the javadoc
   of `initiatePre40`, `isAbandonedByDse` and `channelInactive`, the comment before `DsePeers.fromPre40Initiate` in
   `confirmPre40` (the one on plain requests at 10 or 11), the class comment and `fromPre40Initiate` javadoc of
   `DsePeers`, and the comments of `DseDialectVersions`, `DseEchoRetries` and `DseHandshakeTest` now say that DSE 6.9.26
   completes its flagged first message, and a plain one at 12, on the same socket (A34, A35, A58), while DSE 6.8.65
   reconnects at 11; comments only. Left open: follow-up 9 below (the debug lines' text).*
2. **LOW (code)** — the preflight's `INTERNODE_TLS` text still says "validated in one data center only" (A57 follow-up
   4; A58 section 3 printed it again). Point it to the runbook's header, with the next code round.
   *Done 2026-10-16: with A57 follow-up 4 (fork PR #56, `9e33c91411c`).*
3. **LOW (code)** — the preflight's aggregate compares `storage_port` across the nodes too (A57 follow-up 9), with the
   next code round.
   *Done 2026-10-16: with A57 follow-up 9 (fork PR #56, `464fa04ba51`): `MIXED_STORAGE_PORTS`, blocking (decision
   3br).*
4. **LOW (lab)** — `upgrade-node.yml`: install the JDK and the other packages, and copy and unpack the tarball, before
   the drain (as the runbook now says), and give the playbook's rescue the runbook's way back to DSE in its revised text
   (decision 3bp), its four sub-steps: no check when HCD 2.0 is not on the node; otherwise, before anything is copied
   onto the node, the checks that HCD 2.0 has not started since the drain, tied to the drain's UTC time, then the
   preflight check from a scratch copy of the HCD 2.0 tarball (JDK 17 copied as its tarball or unpacked tree if missing,
   never another node's `<hcd>`), with only its three findings counted and a failed inspection told apart (a wrong
   commit log or metadata directory included); DSE stopped before any check if it still runs; an empty marker removed;
   the drop-in removed, `rolled-back.conf` in place and `hcd` disabled, checked without starting HCD 2.0; DSE's drop-in
   checked gone; the scratch copy removed, the tarball file kept; DSE's JDK and `JAVA_HOME` checked (and restored); DSE
   enabled and started, `UN` awaited; the step 1 snapshot cleared; and `hcd.service` enabled only when HCD 2.0 starts
   (step 4). Also a check of the package mirror from every VM in the upgrade's preflight; with the next lab change.
5. **LOW (lab)** — copy every upgraded node's `debug.log` with its `system.log` before a cluster is destroyed (A58's
   early sockets could have been settled from HCD 2.0's debug lines; the post-review needed the captures instead).
6. **LOW (lab host, the owner)** — no VPN or other network change on the lab host while a round runs (§5).
7. **Runbook (done in the same change; decision 3bo for the changes as first proposed, 3bp for their text as revised
   after review)** — section 3's "Staging, before 3a", section 3b's "A failure after the drain, before HCD 2.0
   starts", steps 3 and 4 (the unit of HCD 2.0 enabled in step 4), the diagrams; A58's credits in the header's "Build
   required", "Scope", "Validated" and "Not validated" rows, "The procedure in brief", section 0, section 1 (the build
   requirement, DSE's legacy TLS port, the paragraph on the preflight's text) and appendix C; the Version and Status
   rows.
8. **Stage 14's gate** — complete: the cross-DC handshake captured (the bit set across data centers only, both
   products), a DSE coordinator's write failing at once behind HCD 2.0 forwarders with the new build, and internode TLS
   `all` across data centers through the second data center's upgrade, the last node with DSE's legacy TLS port on and
   the flag drop (decision 3bn). What remains of stage 14: its code follow-ups 1 to 3 (2 and 3 are A57's 4 and 9), its
   lab follow-ups 4 and 5 (`upgrade-node.yml`'s order and rescue with a mirror check, `debug.log` copied), and scale,
   deferred (decision 3ak); stage 15 is next.
   *2026-10-16: the code follow-ups 1 to 3 are done (fork PR #56); what remains of stage 14: follow-ups 4, 5 and 9 to
   13, the owner's confirmation of the runbook text written beyond decision 3bs's corrections and the owner's choice on
   the build requirement's wording (decision 3bs), and scale; stage 14b (the runbook split, decision 3bq) is next, then
   stage 15.*
   *2026-10-19: the owner confirmed that text (decision 3bt) and asked for the build requirement to be raised (3bu);
   follow-ups 9, 11 and 12 and the javadoc part of 10 are done (stage 14's second code round, fork PR #57). What remains
   of stage 14: follow-ups 4, 5, 10's DSE-source part and 13 (asked in Q59), 14 to 19 below, the runbook follow-up R6
   below (proposed), and scale; the runbook follow-ups R1 to R5 were approved by the owner the same day (decision 3bw)
   and are done in `RUNBOOK.md`; stage 14b is next, then stage 15.*
   *2026-10-19, later: the owner confirmed the text of R4 written beyond its words (decision 3bx) and had A.11's check
   by hand tried instead of R6 (decision 3by): L02 ran it, R6 is closed. What remains of stage 14: the lab follow-ups 4
   and 5, 10's DSE-source part and 13 (Q59), 14 to 19, the line in section 1 item 0 (decision 3bs), and scale; stage 14b
   is next, then stage 15.*
   *2026-10-20: what remains of stage 14 is unchanged. The owner answered stage 15 (a)'s questions (decisions 3cc to
   3ch; R7 and R8 below, approved and done); follow-ups 14, 15 and 19 go into stage 15 (a)'s next code round, once the
   performance tests running on this work's development machine have ended; next: that code round, then the M1 re-run on
   DSE 6.8.65 with the synced build, then stage 14b, then stage 15's TDE work.*
   *2026-10-20, later: A59 answers 10's DSE-source part and 13 (closed once "A59: review fixes" is checked) and its
   addendum closes 17 (A59 review below); stage 14b's lanes run in parallel with the code round (decision 3cl), and
   stage 15's TDE work is parked (3ck).*
   *2026-10-20, later still: follow-ups 14, 15, 17 and 19 are done (stage 15 (a)'s code round, fork PRs #61 to #63);
   what remains of stage 14: follow-ups 4, 5, 16 and 18, and 10's DSE-source part and 13 until A59's review fixes are
   checked; the line in section 1 item 0 (decision 3bs), and scale; next: the M1 re-run on DSE 6.8.65 with the synced
   build, with stage 14b's lanes in parallel.*
9. **LOW (code, log text)** — the two debug lines of `InboundConnectionInitiator` for a socket DSE gave up (the
   handshake timeout and `channelInactive`) still say "expected from a DSE 6 node, which gives up … and reconnects at 11
   on a new one" (asserted by `DseHandshakeTest`); that describes DSE 6.8.65 only, as DSE 6.9.26 completes the handshake
   on the same socket (follow-up 1). Name DSE 6.8.65 in them, with the test, in a later code round. Found by stage 14's
   code follow-ups (2026-10-16), which left log texts out of their scope.
   *Done 2026-10-19 (stage 14's second code round, fork PR #57, `6f64f34cb5e`; integration `ae9f3927593`): both lines
   now say "expected from a DSE 6.8.65 node, which gives up … and reconnects at 11 on a new one", with
   `DseHandshakeTest`.*
10. **Collector question (a later questionnaire)** — does DSE honour `-Dcassandra.storage_port` (a JVM option that
    overrides `storage_port` of `cassandra.yaml`)? Not verified. The preflight reads `cassandra.yaml` only, so
    `MIXED_STORAGE_PORTS`'s remedy (A57 follow-up 9, decision 3br) and runbook appendix A.11 tell the operator to check
    DSE's JVM options for it; the answer tells whether that check is needed, and whether the tool should read DSE's JVM
    options too. In the same questionnaire: does DSE's YAML loader read a quoted `07000` as octal, 3584, and `0x1B62` as
    7010, as `MIXED_STORAGE_PORTS` assumes? Until it is answered, the javadoc of `ClusterAggregate.portNumber` ("a typed
    YAML loader, such as DSE's and HCD 2.0's") should say "HCD 2.0's; DSE's assumed", with the next code round.
    *The javadoc part done 2026-10-19 (fork PR #57, `6f64f34cb5e`): `ClusterAggregate.portNumber` now says "a typed YAML
    loader, HCD 2.0's (DSE's assumed, not verified)". The runtime part answered the same day by local runs on DSE 6.9.26
    and DSE 6.8.65, `collect/local/L01-dse-storage-port.md` (decision 3bv): both honour `-Dcassandra.storage_port` over
    the file, their `Node configuration:` line printing the file's value, and read `07000` as 3584 and `0x1B62` as 7010,
    quoted or not; so the check of DSE's JVM options is needed (R3 below). The DSE-source part (the code behind it) is
    asked in Q59.2 and Q59.3. The javadoc, verified now, changes again: follow-up 14. Whether the tool should read DSE's
    JVM options: follow-up 18.* *(2026-10-20: the DSE-source part answered by A59 Q59.2 and Q59.3; closed once "A59:
    review fixes" is checked, A59 review below.)* *Closed 2026-10-20: the review fixes checked (A59 review below);
    whether the tool should read DSE's JVM options stays follow-up 18.*
11. **LOW (code, remedy text)** — the remedy of the aggregate's `INTERNODE_TLS` says "HCD 2.0 uses its own
    ssl_storage_port for every DSE node, and DSE does the same" (`ClusterAggregate`); the first half is wrong for DSE
    6.9.7 and later: HCD 2.0 dials a DSE 6.9.7+ node on `storage_port` (`OutboundConnectionSettings`, runbook section
    0). The second half holds towards the upgraded nodes but reads as if it covered every peer: DSE 6.9.26 dials an
    upgraded node's `ssl_storage_port` once it has stored a version below `DSE_697` for it: 12 (`OSS_40`) from the
    `NET_VERSION` the node gossips, or 11 from a handshake (A45 Q45.2 row (b) and item 3, A19 Q19.04, A53 Q53.3 for 12
    below `DSE_697`), and its `storage_port` before that, with no version stored or with the node's `DSE_697` entry from
    its DSE life, which `markDead` keeps (rows (a) and (d), A53 Q53.2); DSE 6.8.65 dials `ssl_storage_port` towards
    every peer it encrypts to (A45 Q45.1). Say "HCD 2.0 uses its own ssl_storage_port for every DSE node below 6.9.7,
    and for one of unknown version when legacy_ssl_storage_port_enabled is on, and DSE its own towards the upgraded
    nodes: DSE 6.8 always, DSE 6.9.7+ once it has their version", in a later code round. Who writes DSE's versions map
    is follow-up 13. Found at the review of the docs of stage 14's code follow-ups (2026-10-16).
    *Done 2026-10-19 (fork PR #57, `6f64f34cb5e`; integration `ae9f3927593`): the remedy now reads "…for the
    connections they encrypt, HCD 2.0 dials its own ssl_storage_port on every DSE node below 6.9.7, and on one of
    unknown version when legacy_ssl_storage_port_enabled is on; DSE dials its own on the upgraded nodes (inferred from
    DSE's code, read for 6.8.65 and 6.9.26 only): DSE 6.8 and 6.9 before 6.9.7 always, DSE 6.9.7+ once it has stored a
    messaging version below DSE 6.9.7's for them (12 from gossip, 11 from a handshake)"; the comment of
    `InboundSockets.addBindings` and the javadoc of `DseTlsPorts` were corrected likewise. Left as they are: follow-ups
    15 to 17.*
12. **LOW (test)** — `DseHandshakeTest.knownDsePeerIsFirstSentThePre40MessageNeverTheProbe` failed once (`expected:<1L>
    but was:<0L>`) on JDK 17, in an intermediate run of the code follow-ups on a comments-only commit, and passed in
    every other run of the branch and of the integration merge: intermittent, not explained. Run the class repeatedly to
    find whether it is timing-dependent, with the next code round.
    *Done 2026-10-19 (fork PR #57, `6f64f34cb5e`): a race of the test, not a product bug. The test read the
    connection counter before the event loop completed the connection (a 200 ms delay injected before the count
    reproduced the failure every time). A second race, found while reproducing it, failed
    `onlyOneConnectionTypeProbesADseNode` 3 times in 30 runs of the class with a `TimeoutException` from
    `OutboundConnection.close`: the fake DSE node closed an established socket, so the connection reconnected into a
    socket that no longer accepted. Both fixed; no failure since (30 runs of the class after the fix and 20 after each
    round of review fixes, more than 100 in all).*
13. **LOW (answers, then runbook text) — A53 leaves out the gossip writer of DSE's versions map.** A53 Q53.2 lists two
    writers, the inbound and the outbound handshake; A45 Q45.2 item 3, A19 Q19.04 (e) and Q19.06 item 2, and A48 Q48.3.1
    rows 2 and 4 also name `StorageService.updateNetVersion`, on a peer's gossiped `NET_VERSION` (A45:
    `StorageService.java:2933-2944`; A19: 2934-2945; A48: 2899, 2939, 3846). This file already reads the labs with all
    of them: the A44 review's "Inferred" paragraph (from the Apache lineage, DSE's code not read) has `onRestart` store
    the `NET_VERSION` of a peer's previous state at a generation change, and `onChange` ignore every state but the
    status states of an endpoint in a dead state such as `hibernate`, so a rolled-back node's 1536 is skipped; the A50
    review's bullet on the gossiped `NET_VERSION` 1536 adds that it did not move node 2's port after node 3's `NORMAL`
    either (an unchanged value is not sent again), the port most likely moving with node 3's new inbound connection
    (inferred from the timing; A50 step 2.7 holds the gossip samples, the review's timeline the 7001 dials). By that
    reading (inferred) A53's "Still open" and the first case of its follow-up 3's second question (node 5 on node 1)
    have a likely answer: at node 5's generation change on node 1 (20:48:29.0), `onRestart` stored node 5's previous
    version, HCD 2.0's 12, so the new pool took 7001; the rest of A53 follow-up 3 stays open (which listener closes the
    pool, though the same A44 paragraph infers `markDead` convicting and `onDead` dropping it, against A53 Q53.4; node 3
    on node 5, a handshake on 7001 at 12; the 11 s echo interval). Texts that rest on A53's two writers: runbook section
    4's T2 explanation ("that version changes only with a new handshake, at the peer's next connection to it", and its
    next clause on the port the reset dials); this file's A53 review: verdict item 2, §1's first, second and fourth
    bullets, "Still open" and the Errata's last Q53.3 row ("never cleared"); and, depending on (c) below, the A48 review
    §3's "so a full state with `STATUS NORMAL` carries the version again". Ask the collector, with A53 follow-up 3, what
    DSE 6.9.26's source has not answered: (a) does DSE's `onChange` skip `NET_VERSION` for an endpoint in a dead state
    (yes/no, file:line; the A44 review's proposed question 2(b), not asked in Q48); (b) does `onRestart` store the
    previous state's `NET_VERSION` (yes/no, file:line; proposed question 2(a), not asked either); (c) within one
    generation, does DSE's gossip leave out an unchanged `NET_VERSION` once the receiver's digest advertises a version
    at or above it for that generation, and does it send the whole state at a generation change, as the Apache lineage
    does (file:line)? A38 Q38.03's delta (`getStateForVersionBiggerThan`, `Gossiper.java:1115`) already says the first,
    without the generation (asked to confirm it), which supports the A50 review's reading (nodes 1 and 2 held
    `NET_VERSION:3:1536` under `STATUS:8:hibernate`). The A48 review §3 clause holds only if DSE sends the whole state
    at a generation change and node 2 first received node 3's new generation at its `NORMAL`, which A48 did not capture
    (the A48 review §3's "Open"); otherwise it falls. HCD 2.0's full state within a generation (CASSANDRA-19983, fixed
    towards DSE peers by stage 8) is not at issue: the endpoints in question run DSE. Then correct A53's review, the A48
    review §3 clause if (c) and that condition say so, and, with the owner's approval, the runbook's T2 explanation
    (T2's steps go by what the operator sees, so they are not expected to change). Runbook section 0's "from a handshake
    or from gossip" agrees with the answers above and A02 Q02.08. Found at the review of the docs of stage 14's code
    follow-ups (2026-10-16). *(2026-10-19: asked in Q59.4, with A53 follow-up 3 in Q59.5.)* *(2026-10-20: answered by
    A59 Q59.4: (a) yes for `hibernate`, (b) yes, (c) yes, the whole state sent at a generation change; the runbook's T2
    explanation corrected (R-c, decision 3ci); the corrections to this file it asks for are pending, A59 review below.)*
    *Closed 2026-10-20: the review fixes checked (A59 review below), and the corrections made as dated notes: the A53
    review's verdict item 2, §1's first, second and fourth bullets, "Still open", and the Errata's Q53.3, Q53.4 and
    Q53.5 rows; the A48 review §3's clause, which holds only if node 2's first state of node 3's new generation was
    not a dead one (for example `NORMAL`; not captured).*
14. **LOW (code, javadoc)** — the javadoc of `ClusterAggregate.portNumber` says "a typed YAML loader, HCD 2.0's (DSE's
    assumed, not verified)" (follow-up 10). L01 verified DSE's reading on DSE 6.9.26 and DSE 6.8.65 (`07000` and
    `'07000'` are 3584, `0x1B62` and `'0x1B62'` 7010, `"7020"` 7020). Say "HCD 2.0's and DSE's (6.9.26 and 6.8.65,
    L01)", in a later code round. Found at the docs review of 2026-10-19.
    *2026-10-20: in stage 15 (a)'s next code round.*
    *Done 2026-10-20 (stage 15 (a)'s code round, fork PR #61, `0cb78ffa490`, then fork PR #62, `1a43e4e7cc6`, with A59;
    integration `ced86e1222a`): the javadoc now says "a typed YAML loader, HCD 2.0's and DSE's (SnakeYAML's integer
    construct, 2.0 in DSE and 2.4 here, the same code, which DSE applies to a quoted value too: L01, A59 Q59.3)", with
    `0x1B62`, and names two known differences, values DSE reads as integers and the tool does not: a leading underscore
    (`_7000`) and a base-60 group above 59 (`1:6940`), which can only make `MIXED_STORAGE_PORTS` block a cluster
    needlessly.*
15. **LOW (code, log text)** — the INFO line of `InboundSockets.addBindings`, "DSE 6 nodes connect to this node on
    ssl_storage_port whenever internode_encryption (<x>) encrypts the connection", overstates DSE 6.9.7 and later,
    which dial an upgraded node's `ssl_storage_port` only once they have stored a version below `DSE_697` for it
    (follow-up 11). Left as it is by stage 14's second code round on purpose: change it together with
    `DseTlsPortsTest` and `Dse6InternodeTlsPortTest`, which assert it, the runbook's quotes of it and the lab's checks
    of it, in a later round. Found by stage 14's second code round (2026-10-19).
    *2026-10-20: in stage 15 (a)'s next code round.*
    *Done 2026-10-20 (stage 15 (a)'s code round, fork PR #61, `0cb78ffa490`; integration `ced86e1222a`): the line now
    ends "because DSE 6 nodes connect to this node on ssl_storage_port for the connections internode_encryption (<x>)
    encrypts: DSE 6.8 and 6.9 before 6.9.7 always, DSE 6.9.7+ once it has stored a messaging version below DSE 6.9.7's
    for this node", with `DseTlsPortsTest` and `Dse6InternodeTlsPortTest` (whose pattern now covers the whole line); the
    lab (its README and `internode-tls-check.yml`, at the pinned revision) matches only the line's unchanged start; the
    runbook's two quotes of it: R9 below (proposed). Follow-up 17: done in fork PR #63 (below).*
16. **LOW (code and texts, the owner's call)** — "dials each one (or "each DSE node") on the port its release listens
    on" (the node report's `INTERNODE_TLS` in `NodeInspector`, the comments of `conf/*.yaml`, `RUNBOOK.md` around lines
    318 and 439, `plan/stages.md`, `plan/wp2-handshake-design.md`, `plan/stage14-multidc-audit.md`) holds only when the
    peer's release is known (from gossip or the imported peers); with an unknown release HCD 2.0 dials as follow-up 11's
    remedy says. Whether and how to qualify it is the owner's call; left as it is by stage 14's second code round. Found
    by stage 14's second code round (2026-10-19).
17. **LOW (code, remedy text)** — the remedy's "(inferred from DSE's code, read for 6.8.65 and 6.9.26 only)" (follow-up
    11) also covers DSE 6.9.0 to 6.9.6, whose port code was not read: A46 Q46.2 only searched their sources. Say so in
    the remedy, or have the collector read their port code, in a later round. Found by stage 14's second code round
    (2026-10-19). *Closed 2026-10-20 by A59's addendum (A59 review below): they dial `ssl_storage_port` on every
    encrypted connection, as DSE 6.8.65 does; the remedy's words change in stage 15 (a)'s code round.*
    *Done 2026-10-20 (stage 15 (a)'s code round, fork PR #63, `2c3cbc0734b`; integration `ced86e1222a`): A59's addendum
    read DSE 6.9.0 to 6.9.6's port code (as DSE 6.8.65, they dial `ssl_storage_port` on every encrypted connection;
    6.9.7 is the first release with the choice by version); the remedy now says "(read in DSE's code for 6.8.65, 6.9.0
    to 6.9.6, the port choice of 6.9.7, and 6.9.26; the other releases inferred from them)", with
    `ClusterAggregateTest`, and the javadoc of `DseTlsPorts` says what was read.*
18. **LOW (code, the owner's call)** — whether the preflight should read DSE's JVM options too. L01: DSE 6.9.26 and DSE
    6.8.65 honour `-Dcassandra.storage_port` over `storage_port` of `cassandra.yaml`, and their `Node configuration:`
    line prints the file's value, so a tool that reads `cassandra.yaml` only can miss a node's port; the INFO line
    `Starting Messaging Service on <x>:<port>` of `system.log` gives the port in use, and the process command line shows
    a `-Dcassandra.storage_port` (not captured in L01). Today `MIXED_STORAGE_PORTS`'s remedy and appendix A.11 ask the
    operator to check the JVM options. Found at the docs review of 2026-10-19.
    *2026-10-19, later: still open, unchanged. L02 ran A.11's check by hand, `/proc/<pid>/cmdline` included, which
    showed the option on both releases; the owner's call on the tool is still to come.*
19. **LOW (code, remedy text)** — the remedy of `MIXED_STORAGE_PORTS` (`ClusterAggregate`, in the required build)
    says "check DSE's JVM options for a -Dcassandra.storage_port too", which reads as a precaution; the runbook now
    makes that check a requirement (R3, decision 3bw): DSE honours the option over `cassandra.yaml`. Say "required:
    DSE honours it over cassandra.yaml", with `DsePreflightTest` and `ClusterAggregateTest`, in a later code round.
    Found at the review of the runbook text of 2026-10-19.
    *2026-10-20: in stage 15 (a)'s next code round.*
    *Done 2026-10-20 (stage 15 (a)'s code round, fork PR #61, `0cb78ffa490`; integration `ced86e1222a`): the remedy now
    reads "make the cassandra.yaml of every DSE node set the storage_port DSE runs with, the same on every node, and
    check DSE's JVM options for a -Dcassandra.storage_port, which must be absent or give that same port (required: DSE
    honours it over cassandra.yaml, and this tool reads cassandra.yaml only; check it by hand: runbook appendix A.11),
    and run the tool again on those nodes; then carry that storage_port into HCD 2.0 unchanged: …" (the rest unchanged),
    with `ClusterAggregateTest`; the runbook's appendix A.11 and B paraphrase it and already say the check is required,
    so they need no change. Then R-e (fork PR #63, `bd9d2bb1ead`) added `-Dcassandra.ssl_storage_port` to it (A59
    Q59.2), "and, with internode encryption, for a -Dcassandra.ssl_storage_port, which must be absent or give the
    ssl_storage_port of the node's cassandra.yaml, the port HCD 2.0 carries (required: DSE honours both over
    cassandra.yaml, and this tool reads cassandra.yaml only; check them by hand: runbook appendix A.11)", for R-e's docs
    part to quote.*

**Runbook follow-ups of the docs review of 2026-10-19 (R1 to R5).** *Approved by the owner on 2026-10-19 ("yes,
approved all of them", decision 3bw) and done in `RUNBOOK.md` the same day; the line numbers below are those before the
change.*

* **R1.** Appendix A.11, `MIXED_STORAGE_PORTS` (`RUNBOOK.md` line 2220 on 2026-10-19): "(HCD 2.0's; DSE's is not
  verified)" becomes "(HCD 2.0's and DSE's (6.9.26 and 6.8.65, L01))".
  *As done: "(HCD 2.0's and DSE's: verified on DSE 6.9.26 and DSE 6.8.65 by L01, runs on a development machine,
  `collect/local/L01-dse-storage-port.md`)", with `0x1B62`, 7010, added to the example.*
* **R2.** A.11's check by hand (line 2232): "DSE's reading is not verified" changes the same way. *Done by R5: the
  check by hand of the `cassandra.yaml` values, which held that note, is gone, since the required build compares
  `storage_port`; A.11's note on the tool's reading (R1) says it is verified.*
* **R3.** A.11's remedy (line 2222): "check DSE's JVM options for a `-Dcassandra.storage_port` too" is now a
  requirement, not a precaution: DSE honours the option over the file, and its `Node configuration:` line prints the
  file's value (L01); appendix B's row says the same.
  *As done: "check DSE's JVM options for a `-Dcassandra.storage_port`, which must be absent or give that same port
  (required, not a precaution: …)", in A.11's remedy and appendix B's row, with the reason above.*
* **R4.** A.11's check by hand (lines 2230 to 2235): add the port DSE actually listens on, read from the INFO line
  `Starting Messaging Service on <address>:<port>` of DSE's `system.log`, which catches any override, not only
  `-Dcassandra.storage_port`. *As done (after the review of the runbook text): the line of DSE's last start, from the
  rotated archives in order, `system.log.1.zip` first, when `system.log` no longer has it; one line without internode
  TLS (L01) and on DSE 6.9.26 with TLS and its legacy TLS port off (A52,
  `answers/captures/q52-6926/system-node5.txt:2639`); two with the legacy TLS port on, `ssl_storage_port`'s then
  `storage_port`'s (`system-node5.txt:366,368`); the line whose port is not `ssl_storage_port` is compared, whatever the
  number and order of the lines, and if internode TLS is on and every line of the last start gives `ssl_storage_port`,
  (1) is the only check. Written beyond R4's words, for the owner to confirm: DSE 6.8 with `internode_encryption: all`
  listens on `ssl_storage_port` only (A45 item 5), so there the JVM options check (1) is the only one; with `dc` or
  `rack` the lines DSE 6.8 writes are not verified.* *Confirmed by the owner on 2026-10-19 ("yes confirmed", decision
  3bx): the rotated archives, the line whose port is not `ssl_storage_port`, and the JVM options alone on DSE 6.8 under
  `all`. The same day L02 (`collect/local/L02-a11-check-by-hand.md`) saw DSE 6.8.65 under `all` listen on
  `ssl_storage_port` only, with or without `-Dcassandra.storage_port`, and under `dc` and `rack` write two lines,
  `ssl_storage_port`'s then `storage_port`'s; A.11 now says so (decision 3by).*
* **R5.** The build requirement of decision 3bu: the header's "Build required" row and section 1's "Build
  requirement" name the whole work as of `dse-to-cc5-integration` at the merge of stage 14's second code round
  (2026-10-19), with A.11's check by hand kept for the JVM options; the line in section 1 item 0 that decision 3bs left
  open; and the header's "Not validated" row, expanded as the owner asked ("please expand"). *As done: the build
  requirement is the whole work as of 2026-10-19, after stage 14's second code round, in the header, section 1 and the
  credits that name it (A58's build met it as of 2026-10-15), the "later than the required build" qualifiers gone, and
  A.11's check by hand kept for the JVM options and the port DSE listens on only; "Not validated" lists "the preflight
  aggregate's blocking `MIXED_STORAGE_PORTS` (unit tests only; no lab run has seen it block)"; the Version and Status
  rows also record decisions 3bt and 3bu. The line in section 1 item 0 stays open (decision 3bs).*
* **R6 (proposed; closed 2026-10-19, not made: decision 3by).** The header's "Not validated" row: add A.11's check by
  hand of the JVM options and of the port DSE listens on, now required, which has run in no lab: L01 did not capture the
  process command line, and read the `Starting Messaging Service on` line without internode TLS only; the search of the
  rotated archives has not run either; nor is it known which lines DSE 6.8 with `dc` or `rack` writes, and in which
  order (asked in Q59.2). Found at the review of the runbook text of 2026-10-19.
  *Closed: the owner answered "try it" (decision 3by), so the check ran on a development machine instead, L02
  (`collect/local/L02-a11-check-by-hand.md`, DSE 6.9.26 and DSE 6.8.65, one node, started as the user who runs DSE):
  check (1), run as that user rather than as root, read `/proc/<pid>/cmdline` and printed the option when given, check
  (2) read the `Starting Messaging Service on` lines with and without internode TLS, the archives were read newest first
  on DSE 6.9.26 (`system.log.1.zip` the latest start), and DSE 6.8.65 with `dc` or `rack` wrote `ssl_storage_port`'s
  line then `storage_port`'s (the runtime part of Q59.2's question; its code part stays asked, and is answered by
  A59 Q59.2 on 2026-10-20). A.11 credits L02; no "Not validated" entry. Not covered: a root or systemd installation, a
  cluster of several nodes, a start that writes two lines with a `-Dcassandra.storage_port`, DSE 6.9.0 to 6.9.6.*

**Runbook follow-ups of the review of stage 15 (a) (R7, R8).** *Proposed on 2026-10-19; approved by the owner on
2026-10-20 ("Yes", decisions 3cd and 3ce) and done in `RUNBOOK.md` the same day.*

* **R7 (proposed 2026-10-19; approved 2026-10-20, decision 3cd).** The build requirement after stage 15 (a): the
  header's "Build required" row and section 1's "Build requirement" name the whole work as of 2026-10-19 after stage 15
  (a), whose last code changes are the sync with `origin/main-5.0` (merged up to CNDB-18499), the default memtable of
  `conf/cassandra.yaml` pinned to `TrieMemtableStage2`, and the two refusals of R8; the credits that name the required
  build say that the lab rounds so far ran an earlier one, and that the M1 re-run on DSE 6.8.65 is the first lab run
  with the synced build (stage 15 (a)). Section 3b's carry-over needs no change for the memtable: the operator starts
  from HCD 2.0's shipped `conf/cassandra.yaml`, whose default memtable HCD 2.0's docker images and tarball already pin
  to `TrieMemtableStage2`, and carries no memtable setting from DSE. No SHA or PR number goes into the runbook. Found at
  the review of stage 15 (a).
  *As done: the header's "Build required" row and section 1's "Build requirement" name the whole work as of 2026-10-19,
  after its sync with the `main-5.0` code line, its last code changes dating from 2026-10-19: the sync (the header row
  names its cut-off, CNDB-18499), the memtable pin and the two refusals; section 1's list of what a build that meets it
  has gains the sync; the credits of the "Build required" row and section 1 say that no lab round has run the synced
  build and that the M1 re-run on DSE 6.8.65 is to be the first, and the "Validated" row's A58 credit names the sync
  among what A58 lacked; section 3b has no memtable step; no SHA or PR number; the Version and Status rows record
  decision 3cd.*
* **R8 (proposed 2026-10-19; approved 2026-10-20, decision 3ce).** Appendix A.1 (configuration of the mode, refused at
  startup), next to the `sstable.selected_format` refusal: add the two texts of stage 15 (a), each with its remedy, as
  the node and the tools print them: "internode_compatibility_mode DSE_6 requires the default compression selector, but
  cassandra.sstable.compression.selector.class=<class>: that class chooses the compressor of new tables, flushes and
  compactions, which DSE 6 is not known to read; remove -Dcassandra.sstable.compression.selector.class from the JVM
  options (conf/jvm-server.options or JVM_EXTRA_OPTS for the node, conf/jvm-clients.options or JVM_OPTS for a tool),
  then restart the node or run the tool again" and "internode_compatibility_mode DSE_6 requires flush_compression fast
  or table, found <adaptive|none>: flushes would write sstables compressed with <AdaptiveCompressor|NoopCompressor>,
  which DSE 6 is not known to read; set flush_compression: fast in conf/cassandra.yaml, then restart the node or run the
  tool again"; and in section 3b, next to the keys the operator edits, that `flush_compression` must stay unset, `fast`
  or `table`. Found at the review of stage 15 (a).
  *As done: both texts in appendix A.1 after the `sstable.selected_format` refusal, as `DatabaseDescriptor` prints them
  (`<class>`, `<value>` and `<compressor>` the values it fills in), the first with "remove the property where the text
  says", the second with "set `flush_compression: fast`, or remove the line (section 3b step 3)" and the compressor
  named for each value; section 3b step 3, after the keys the operator edits: leave `flush_compression` unset (commented
  out in the shipped file, which means `fast`), or set it to `fast` or `table`, as `DSE_6` refuses `adaptive` and
  `none`; the Version and Status rows record decision 3ce.*

**The questions put to the owner after stage 15 (a)** (stages.md, stage 15 (a), and the review of its code: whether the
two refusals of the compressor guard stay; R7 and R8 above; whether `conf/cassandra_latest.yaml` is pinned too; the four
in-JVM upgrade tests, run where an upstream 4.1 dtest jar exists or accepted unrun; the proposed rule for merges into
`dse-to-cc5-integration`). *Closed 2026-10-20: the owner answered "Yes" to each: the two refusals stay (decision 3cc);
R7 and R8 are approved and done (3cd, 3ce); `conf/cassandra_latest.yaml` is pinned to `trie_stage2` too, in the next
code round (3cf); an upstream Cassandra 4.1 dtest jar is built locally for `MixedModeIndexV40Test`,
`IndexUnknownIgnoreTest`, `MixedModeMessageForwardTest` and `Pre40MessageFilterTest`, in the next code round (3cg;
*withdrawn 2026-10-20 by decision 3co: upstream Cassandra 4.0 and 4.1 are out of scope, `plan/stages.md`*);
every merge into `dse-to-cc5-integration` runs all the DSE unit test classes and all the DSE in-JVM test classes, and is
pushed only when they are green, or when every failure is explained and recorded (3ch; the proposal's second part, the
rollback test's follow-up settled before the next code merge, is not in the rule, and that follow-up is in the next code
round). Still open: the wording of the comment above the pin in `conf/cassandra.yaml`, for which the review suggested a
neutral one (the seventh question, not answered). Appendix A's preamble ("The refusals of stages 1, 2 and 9") and A.1's
heading ("(stage 1)") do not name stage 15 (a), whose two refusals R8 put in A.1: left for stage 14b's split. Found at
the review of these docs, beyond R7 as approved and so not made: whether the runbook's "Not validated" row should also
list the synced build, which no lab has run before the M1 re-run on DSE 6.8.65 (a question for the owner). The owner
asked the same day to wait for the performance tests running on this work's development machine to end before any build,
test or local DSE node runs.*

*2026-10-20, later: the two open questions answered by the owner: the comment above the pin is worded "pinned to
TrieMemtableStage2, as HCD 2.0's packages are" ("okay", decision 3cm; done in stage 15 (a)'s code round, `c49cf47945b`,
with the same comment in `conf/cassandra_latest.yaml`), and the runbook's "Not validated" row does not list the synced
build ("no need to add it", decision 3cn).*

**Stage 15 (a)'s code round (2026-10-20, fork PRs #61, #62 and #63).** *Closed by it, with A58 follow-up 17 (#63) and
the code part of the runbook change R-e approved by the owner the same day (#63, `bd9d2bb1ead`: the preflight asks to
check DSE's JVM options for `-Dcassandra.ssl_storage_port` too, A59 Q59.2):* decision 3cf (`conf/cassandra_latest.yaml`
pinned to `trie_stage2`, `98dbf2f0ef5`); decision 3cg (upstream Cassandra 4.0.21 and 4.1.12 dtest jars built locally;
the four in-JVM upgrade tests green on JDK 11, see stage 15 (a); *withdrawn 2026-10-20 by decision 3co: upstream
Cassandra 4.0 and 4.1 are out of scope, `plan/stages.md`*); A58 follow-ups 14, 15 and 19 above (`0cb78ffa490`);
and the `Dse6RollbackArtefactsTest` follow-up of stage 15 (a): the test's failures came from the in-JVM stop, which
cleared the lookup of `SSTableReader.GlobalTidy` while the tidies of a compaction started by the stop's own flush were
still running (`c079d5560b1`), and the question it raised, what DSE 6 does with a transaction log this software leaves,
was run locally as L03 (`collect/local/L03-dse-transaction-logs.md`): DSE ignored the log as this software named it,
refused to start on a type it does not know and on a remove record that leaves out a stats file written after the other
files, and completed the log as this software now writes it in `DSE_6` (`86abd26f366`). The round had 14 review rounds
(8 on #61, 2 on #62, 4 on #63): the stats file, a blocker of the second, was confirmed by L03 before it was fixed, and
DSE 6.8 on JDK 8 was run after the fifth, and again after the sixth to record each start's JVM line (the second run's
output replaced the first's; L03 records the second). The change of `86abd26f366` goes beyond the follow-up's two
outcomes as planned (the rollback's delete list, or a proof that only the in-JVM stop leaves a log); it was made under
the brief of the code round ("fix the test, or the product code if a drain really can leave an unfinished compaction
transaction that DSE 6 cannot handle"), for the owner to confirm (stage 15 (a), "Left of (a)").

**Runbook follow-ups of stage 15 (a)'s code round (R9, R10).** *Proposed on 2026-10-20, for the owner; not made.*
*Approved by the owner on 2026-10-21 ("aproved", decision 3cq) and made the same day in `RUNBOOK.md` (version 2.1)
and `RUNBOOK-REFERENCE.md`; `plan/runbook-sources.md` says where each sub-item landed. The change of `86abd26f366`
behind R10 is not confirmed by that approval (stage 15 (a), "Left of (a)").*

* **R9.** The INFO line of the extra TLS listener, quoted in section 3b step 4 (the paragraph "With internode TLS …
  expect at start the INFO") and in appendix A.9 (its INFO bullet): the quote ends "because DSE 6 nodes connect to this
  node on ssl_storage_port for the connections internode_encryption (<mode>) encrypts: DSE 6.8 and 6.9 before 6.9.7
  always, DSE 6.9.7+ once it has stored a messaging version below DSE 6.9.7's for this node", in place of "because DSE 6
  nodes connect to this node on ssl_storage_port whenever internode_encryption (<mode>) encrypts the connection"; each
  quote adds "(a build from before 2026-10-20 ends the line `…whenever internode_encryption (<mode>) encrypts the
  connection`)", as the build requirement still accepts such a build (A59 Q59.2 confirms the new text: with no version
  stored, DSE 6.9.7+ dials `storage_port`). Section 1's mention quotes only the line's start and stays as it is;
  appendix A.11's and appendix B's paraphrases of `MIXED_STORAGE_PORTS`'s remedy already say that the check of DSE's JVM
  options is required, and stay as they are. The Version and Status rows record it. Found by stage 15 (a)'s code round
  (A58 follow-up 15). *Note (2026-10-21, after stage 14b's split and L04):* in `RUNBOOK.md` 2.0 both quotes (section 3b
  step 4 and appendix A.9) stop at `… on …`, so they are right for either build and R9 no longer applies there; it
  applies only to `RUNBOOK-REFERENCE.md` (its section 3b step 4 and appendix A.9), the text of version 1.2. L04 (section
  8) found the INFO line of its build (the required build plus stage 15 (a)'s code round of 2026-10-20, which brought
  the new ending) word for word as R9 proposes; the ending of a 2026-10-19 build, which the header's "Build required"
  row still accepts and which R9's caveat is about, was not checked (no such build ran), so that caveat stays.
  *Done 2026-10-21 (decision 3cq): the reference quotes the new ending in section 3b step 4 and appendix A.9; the
  caveat is dropped, the build requirement having moved to the work as of 2026-10-21 (R11 (12)).*
* **R10.** Transaction logs at the rollback (L03): (1) the header's "Build required" row and section 1's "Build
  requirement" name the whole work as of 2026-10-20, after stage 15 (a)'s code round, whose change for the rollback is
  that HCD 2.0 in `DSE_6`, the node and the offline tools, writes transaction logs that DSE completes at its start
  (named `bb_txn_<type>_<id>.log`, their remove records with the update time DSE checks); no lab round has run it; with
  that build requirement, R9's note on the older ending of the INFO line can go; (2) section 4, where it lists what DSE
  keeps (the `bb` sstables, DSE's own hints, `nodes/local` and `nodes/peers`): also "the transaction logs
  `bb_txn_<type>_<id>.log` that a drain or a crash left in the table directories, which DSE completes at its start
  (L03)"; and, before DSE starts, `find <DSE's data directories> -name 'bti-*_txn_*.log' -not -path '<the quarantine
  directory>/*'` must print nothing (the exclusion matters when the quarantine is inside a data directory): such a log
  comes from a build before 2026-10-20, which DSE ignores, loading the sstables the transaction made obsolete next to
  its new ones; if one is printed, stop and report before starting DSE (or, if the owner prefers a remedy by hand,
  complete it as DSE would: when its last line starts with `COMMIT:`, delete the files of each sstable a `REMOVE:` line
  names, then the log; otherwise the files of each sstable an `ADD:` line names, then the log); (3) section 6, a new
  entry for DSE's start after a rollback: "`Unexpected files detected for sstable [<name>]: last update time [...]
  should have been [...]`, then `Cannot remove temporary or obsoleted files for <ks>.<table> due to a problem with
  transaction log files`": the stats file of an sstable a log of HCD 2.0 made obsolete was written again after the log
  (L03 saw DSE refuse such a log; a level or `repairedAt` change racing with the drain can do it, the reason
  CASSANDRA-18119 left the stats file out of HCD 2.0's records outside `DSE_6`); report it, and complete the log by hand
  as in (2) only with the owner's go-ahead; the same lines can appear at HCD 2.0's own start after the flag drop, for a
  log written in `DSE_6`: then F2's "If the start fails" applies (restore `cassandra.yaml` and the JVM options, recreate
  the marker and start with `DSE_6`), and the start in `DSE_6` accepts and completes the log; then drop the flag on that
  node again (the flag drop is a rolling restart, during which nodes with and without the flag coexist); (4) section 3b:
  the offline sstable tools on an upgraded node run with HCD 2.0's `cassandra.yaml` of the `DSE_6` mode, as their logs
  are then named for DSE too; (5) appendix A.9 or the flag drop: after the flag drop HCD 2.0 can log, once per remove
  record left from the `DSE_6` period whose sstable's stats file is newer than its other files, the WARN `Found a legacy
  log record … with updateTime based on the stats file, ignoring to allow startup to continue`: expected; (6) DSE 6.8 on
  a JDK 8 build older than the fix of JDK-8177809 (its file times in whole seconds) would refuse the records HCD 2.0
  writes (inferred from DSE's compiled code read locally, a departure from decision 3bz recorded in L03, for the
  collector to confirm from DSE's source; L03 ran DSE 6.8.65 on 1.8.0_504, which completed them): section 0 or 1 could
  require a recent JDK 8 build, or JDK 11, for DSE 6.8 at a rollback; (7) the Version and Status rows record it. Found
  by stage 15 (a)'s code round (L03 and the reviews of the round). *Note (2026-10-21, L04, section 8):* the checks
  that could run held: in `DSE_6` the required build with the round's code named its transaction logs
  `bb_txn_flush_<id>.log` and `bb_txn_compaction_<id>.log` (no `bti-` prefix); at each of L04's three rollbacks the data
  directories held no transaction log, the `find` of (2) printed nothing, and DSE's starts logged nothing about a log;
  the lines of (3) did not appear; (4)'s tool, `sstabledump`, writes no log; (5) and (6) were not run (no flag drop; DSE
  on JDK 11). But the major compaction L04 started one second before each drain had finished before the drain began,
  so no drain met a compaction in flight: the case R10 guards against, a log left by a drain or a crash, is still not
  exercised.
  *Done 2026-10-21 (decision 3cq), in both files unless said: (1) superseded by R11 (12), the build requirement the work
  as of 2026-10-21 (`header`, `s1-build`); (2) `s4-restore`, the completion by hand only with the upgrade owner's
  go-ahead, the case of a drain that leaves a log marked not validated (reference); (3) a new anchor `s6-txn`, with a
  row in section 6's table; (4) a paragraph "Offline sstable tools" in section 3b (a new anchor, `s3b-tools`); (5) F2
  (`s5-f2`); (6) section 1's "Required DSE release" (`s1-release`): DSE 6.8 on JDK 11 or on a JDK 8 build with the fix
  of JDK-8177809, inferred from DSE's code, not validated; (7) `RUNBOOK.md`'s status block and the reference's Header
  history, without ids (decision 3cv).* *2026-10-21, after A60 (review below): (6) is not decidable from DSE's source
  (the JDK decides it); removed from the runbook by decision 3cz (no JDK for DSE in the runbook). The change of
  `86abd26f366` behind R10 is confirmed (decision 3cy).*

**Runbook follow-ups of L04, the M1 re-run on DSE 6.8.65 (R11).** *Proposed on 2026-10-21, for the owner; not made.*
*Approved by the owner on 2026-10-21 ("aproved", decision 3cq), all thirteen sub-items, and made the same day in
`RUNBOOK.md` (version 2.1) and `RUNBOOK-REFERENCE.md` (below, "Done").*
L04 (`collect/local/L04-m1-rerun-6865.md`, section 7) followed `RUNBOOK.md` 2.0 by hand on three DSE 6.8.65 nodes of
one host, with the required build plus stage 15 (a)'s code round of 2026-10-20: a local run (decision 3bz), not a lab
round. Each sub-item names the `RUNBOOK.md` label it changes.

* **R11.** (1) [Section 1, order of work, step 2b](../RUNBOOK.md#s1-order-2b): say whether the rolling restart is
  required when steps 0 and 1 changed nothing (L04 had none to apply and did not restart; the brief's item 1 says
  "restart every DSE node once"). (2) [Section 1 item 0](../RUNBOOK.md#s1-item0), "Write down that schema version (the
  reports' `schema_version`, …)": the value is only in the JSON reports (`node.schema_version`), not in the text output
  nor in the aggregate's; say "the JSON reports' `node.schema_version`", or have the aggregate print it (a code change).
  (3) [Section 1 item 0](../RUNBOOK.md#s1-item0) and [section 3a P0](../RUNBOOK.md#s3a-p0): the full repair of step 8
  (item 6) comes after item 0's preflight, and DSE 6.8.65's zero-copy streaming in it writes sstables without `TOC.txt`
  (nor `Filter.db`, `Digest.crc32`), so the first node's P0 can warn `SSTABLE_WITHOUT_TOC`; item 0's "find out why
  before upgrading that node" and the reference's "(an interrupted copy or restore)" (its section 1 item 0) do not name
  that cause: name it, with DSE's `ZeroCopySSTableWriter … Writing partial component DATA to …` line in `system.log` for
  the sstable, with which the warning can be accepted. The preflight's remedy says so from stage 15 (a)'s next code
  round (`ab92bd28d35`); that of builds of earlier work says "an incomplete copy, a damaged disk". (4) [Section 3b step
  3](../RUNBOOK.md#s3b-step3), "edit these keys in place (do not add a second copy)": HCD 2.0's shipped
  `conf/cassandra.yaml` has no `paxos_variant` line (a comment names it) and has the data, commit log, hints, saved
  caches, metadata and CDC directories, `internode_compatibility_mode` and the `sstable:` block commented out: say
  "uncomment the commented ones" and "add `paxos_variant: v1`" (or leave it out: v1 is the default). (5) [Section 3b
  step 3](../RUNBOOK.md#s3b-step3): the step adds `-Dcassandra.trie_index_format_version=bb`, which the preflight's
  "Settings to carry" does not list and which the shipped `conf/cassandra.yaml` says `DSE_6` sets itself: align the
  step, the tool or the comment (the property is harmless either way). (6) [Section 3b step 5](../RUNBOOK.md#s3b-step5):
  "Expected on the DSE nodes whose seed list names the upgraded node, once per reconnection" in place of "Expected on
  DSE nodes, once per reconnection" (L04's only seed was never upgraded and no DSE node logged `Seed gossip version is
  11`; the seed case was not run). (7) [Section 3b step 4](../RUNBOOK.md#s3b-step4): add the WARNs an upgraded node
  logged at every start, with what each means: `StartupClusterConnectivityChecker.java:183 - Timed out after <n>
  milliseconds, was waiting for remaining peers to connect: {<dc>=[<the DSE peers>]}` (while two or more other nodes of
  its data center run DSE; the client port opens 10 s later; code of the base, HCD-241, not of this work), `Guardrails
  value "" for write_consistency_levels_disallowed does not contain "ANY". …`, `Found unknown system directory
  system.range_xfers …` and `… system.nodesync_checkpoints …`, `Ignoring incremental node sync metadata … as it is not
  supported`, `Origin of <n> sstables is unknown or doesn't match the local node; commitLogIntervals for them were
  ignored` (the sstables of DSE's zero-copy streaming, (3)), `Unable to determine block size for commit log directory:
  …` (a caught exception of the base, seen on an LVM volume) and `JMX is not enabled to receive remote connections. …`;
  and quote the WARN of ["Security first"](../RUNBOOK.md#security) rule 2, `Ignoring the unknown permission
  'PROXY.LOGIN' granted to role '<role>' on resource '<resource>' …`. (8) [Section 3a P0](../RUNBOOK.md#s3a-p0): in the
  mixed phase the next node's report can also warn `PENDING_HINTS` for DSE hints files held for upgraded nodes, which
  [section 3b step 0](../RUNBOOK.md#s3b-step0) leaves for HCD 2.0 to convert: list it as expected with `LIVE_SCHEMA` and
  `UPGRADED_PEERS`. (9) [Section 4, "Then restore and start DSE"](../RUNBOOK.md#s4-restore): (a) a command block for
  moving `system` and `system_schema` aside and restoring them from the snapshot that sits inside the moved directories,
  or the per-table method L04 used, as the lab's `rollback-node.yml` does (each table directory's files moved to the
  quarantine, the snapshot's files copied in, the snapshot left in place, the table directories of HCD 2.0's own tables,
  which have no snapshot, emptied); (b) name the command of "rebuild the materialized views on that node": `nodetool
  rebuild_view <keyspace> <base table> [<view>…]` on DSE 6.8.65; (c) the reference's reason for the rebuild, "DSE reads
  view rows written by HCD 2.0 as dead", did not show for rows written by `INSERT` and rewritten by HCD 2.0's
  compaction; rows a base `UPDATE` created and view rows HCD 2.0 generated were not tested: narrow the reason in
  `RUNBOOK-REFERENCE.md`, keep the rebuild. (10) [Section 4, after the restore](../RUNBOOK.md#s4-logs) ("keep
  `metadata/dse-upgrade-in-progress` while the cluster is mixed") and after the last rollback (a new paragraph after the
  restore: [`#s4-last`](../RUNBOOK.md#s4-last) is about the DSE restarts and the repair after the last rollback and says
  nothing of the marker): say what to do with the marker once no node runs HCD 2.0. L04 proposes: keep it if the node
  may be upgraded again, delete it when the upgrade is abandoned for good. To weigh: while it exists HCD 2.0 refuses to
  start on the node with `internode_compatibility_mode: NONE` (appendix A.2), a guard that keeping it preserves, and DSE
  does not read it; so "keep it until the flag drop, which an abandoned upgrade never reaches" is the other option. The
  preflight's `MIXED_PHASE_MARKER` note, from stage 15 (a)'s next code round (`ab92bd28d35`), paraphrases the runbook
  (keep it while any node runs HCD 2.0, delete it at the flag drop) and names that guard; "while any node runs HCD 2.0"
  leans towards deleting it after the last rollback, so an answer that keeps it may need a text change; that of builds
  before 2026-10-21 says "the cluster is in the mixed phase". Also to settle: [section 3b, way back
  4](../RUNBOOK.md#s3b-wayback) removes an empty marker but keeps "one left by an earlier upgrade", while an empty
  marker can also be one made by hand at an earlier upgrade (appendix A.2, after `Unable to write the DSE 6 upgrade
  marker`): say how to tell them apart. (11) [Section 0, "Internode TLS and compression"](../RUNBOOK.md#s0): "on DSE 6.8
  nothing changes" holds for the upgrade, but a DSE 6.8 cluster cannot turn `internode_encryption: all` on one node at a
  time (a node switched alone does not join the others): say that turning internode TLS on is DSE's own procedure,
  finished before item 0. (12) [Section 4, after the restore](../RUNBOOK.md#s4-logs): on a rolled-back node, once DSE
  flushes or receives sstables of its own into a table that holds sstables HCD 2.0 wrote, DSE's `nodetool
  tablehistograms` of that table can fail with `error: Index 115 out of bounds for length 115`, and DSE's insights
  reporting log `InsightsUnixSocketClient.java:696 - Error reporting:` with the same exception every 30 s, while the
  table holds an sstable of each kind; reads, writes, compaction and `nodetool tablestats` work. Stage 15 (a)'s next
  code round (`933a0cb7252`) writes DSE's cell count histogram in `DSE_6`, so sstables written by a build with it do not
  cause this; a build the header accepts may predate it, and its sstables do, until rewritten (a candidate, not tested:
  `nodetool upgradesstables -a` on DSE after the last rollback). So: either the build requirement (the header's "Build
  required" row and section 1's "Build requirement") moves to a build with that round's code, or a note in section 4
  while it predates the fix; once the requirement includes it, a note limited to sstables an older build wrote. Moving
  the requirement to a build with that round's code would supersede the date R10 (1) proposes (the work as of
  2026-10-20, which lacks the fix), and make R9's caveat on builds before 2026-10-20 moot. (13) [The header's Validated
  matrix](../RUNBOOK.md#validated), ["Build required"](../RUNBOOK.md#header) and [Not
  validated](../RUNBOOK.md#not-validated): below.

  *What L04 exercised of the header, for the owner to decide what changes (the header says "labs" and "No lab round has
  run such a build yet"; L04 is a local run on one host, three nodes in three racks, which decision 3bz allows for what
  does not need DSE's code, and is not a lab round):* (a) "Build required": the first run with the required build, on
  DSE 6.8.65 in one data center, without internode TLS and with `all`; the sentence on lab rounds stays true as written.
  (b) The matrix row "6.8.65, one data center": under "No internode TLS" the first node, a second node, their rollbacks
  with the Paxos steps and the repair on DSE (no full upgrade or flag drop); under `all`, beyond "mixed phase, one node
  upgraded", a rollback with the Paxos steps and the repair on DSE after it. (c) "Not validated" entries L04 exercised,
  on DSE 6.8.65 in one data center: "DSE 6.8 with the required build" (the mixed phase and rollbacks, not the flag
  drop); "Internode TLS on DSE 6.8 beyond the mixed phase with `all` in one data center (one node upgraded, no
  rollback)" (a rollback with `all` ran, every node `UN` in every node's view at once); "On DSE 6.8: the NodeSync
  procedure of item 6" (the flags turned off with the generator's statements and checked, the service off for good; not
  the restore of the saved maps, nor NodeSync turned back on); "The repair on DSE and NodeSync after the last rollback,
  with or without internode TLS" (the repair, without TLS and with `all`, every command exit 0; NodeSync not turned back
  on); "The generator of section 1 item 6 (its statements ran typed out)" (run as written: 39 `ALTER`s, its check
  printed `0`, no table left with NodeSync on); "the `-Dcassandra.ssl_storage_port` part of appendix A.11's check by
  hand (1)" (the pattern run with TLS, printing nothing: no such option was set, so the case of an option present was
  not exercised). Also run on DSE 6.8.65: the conversion and delivery of DSE's hints for an upgraded node. Options:
  leave the header as it is and credit L04 in the reference's history; or narrow the "Not validated" entries above and
  add "(local run)" to the matrix cells L04 adds to. Either way the runbook changes need the owner's approval.

  *Done 2026-10-21 (decision 3cq; `plan/runbook-sources.md` lists the anchors):* (1) step 2b: no restart when steps 0
  and 1 changed no file (and the brief's phase 1); (2) item 0: each JSON report's `node.schema_version`; (3) item 0 and
  P0: `SSTABLE_WITHOUT_TOC` after a repair, DSE's zero-copy streaming and its log line; (4) step 3: set the keys where
  the shipped file has them, uncomment the commented ones, `paxos_variant: v1` added or left out; (5) step 3 keeps
  `-Dcassandra.trie_index_format_version=bb`, saying that `DSE_6` sets the value itself and that the line keeps it after
  the flag drop; (6) step 5: the DSE nodes whose seed list names the upgraded node; (7) step 4: the WARNs expected at
  every start, and the proxy-grant WARN in "Security first" rule 2 (and appendix A.3 of the reference); (8) P0:
  `PENDING_HINTS`; (9) section 4: the restore table by table with a command block (the method of `rollback-node.yml`),
  marked not validated as written, `nodetool rebuild_view`, and the reference's reason narrowed; (10) section 4 and item
  6: the marker kept while the node may be upgraded again, deleted when the upgrade is abandoned for good (L04's
  proposal), and way back 4: an empty marker removed only if the node never ran HCD 2.0 before; (11) section 0:
  internode TLS turned on with DSE's own procedure, before item 0; (12) the build requirement moved to the work as of
  2026-10-21 (fork PR #64 merged), no `tablehistograms` caveat; (13) settled by decision 3cu: the header credits no run
  and its Validated matrix and Not validated list keep their content; with decision 3cv neither file carries ids.*
  *2026-10-21, decision 3dc: (12) and R10 (1) superseded: the build requirement names no date, the HCD 2.0 release
  that contains the whole work (version 2.2 of both files); a build made earlier on 2026-10-21 is no longer an open
  point.*

**Decision 3bv's proposals** (stages.md, 3bv: DSE 6.8.65's runtime questions answered on the development machine; the
collector's lab for what one machine cannot run; stage 15's collection (b) and lab (f)). *Closed 2026-10-19 by decision
3bz (owner: "run locally everything that does not require inspecting DSE code; if something is easier to answer from
code, ask the collector (source only); choose the fast path"): runtime questions on both releases are answered locally,
source questions go to the collector, the collector's lab keeps only several hosts, the ansible upgrade and packet
captures (what the owner's team's machines cannot do), and stage 15's (b) and (f) run locally.*

## A59 — DSE source: ports, the YAML loader, DSE's versions map (received and reviewed 2026-10-20)

**Verdict: A59 answers Q59.1 to Q59.5 from DSE's source and holds up; eleven fixes are asked of the collector before it
closes the ledger items it answers.** Source only (decision 3bz): DSE 6.9.26 at commit `0c77b67`, DSE 6.8.65 by its tag
in the collector's full clone (the rule 7 deviation, approved). Nothing in it contradicts the local runs on DSE 6.9.26
and DSE 6.8.65 (L01, L02). What it settles, once the fixes are in: A53 follow-up 3 (Q59.5: the listener that closes the
pool is `StorageService.onDead`, through `markDead`, which corrects A53 Q53.4; what stores 12 for a peer; the 11 s
between echo attempts, `request_timeout_in_ms` plus the 1 s gossip interval), A58 follow-up 13 (Q59.4: the gossip writer
of DSE's versions map, `onRestart` storing the previous generation's `NET_VERSION`, `onChange` skipping it for an
endpoint in a dead state, the whole state sent at a generation change) and A58 follow-up 10's DSE-source part (Q59.2,
Q59.3). The A44 review's "Inferred" paragraph and the A50 review §2, inferred from the Apache lineage, are confirmed in
DSE 6.9.26's code, except that `markDead` itself convicts nothing: it notifies `onDead`, and `StorageService.onDead`
calls `MessagingService.convict` (Q59.5 row 1). The addendum (DSE 6.9.0 to 6.9.6) closes A58 follow-up 17: those
releases dial `ssl_storage_port` on every encrypted connection, as DSE 6.8.65 does, have neither
`enable_legacy_ssl_storage_port` nor `DSE_697`, and under `all` listen on `ssl_storage_port` only; DSE 6.9.7 is the
first with the version-based dial port. Answer commits `a4a4cbbcd2d` ("A59: Q59.1") to `37e66067ac3` ("A59: final"), and
`e5ae9cd6673` ("A59: addendum 6.9.0-6.9.6"); lab `174b2c9`, unchanged.

**Findings sent to the collector** (one commit, "A59: review fixes"). *Pending: the collector's commit, `3eac3279afc`,
arrived while this entry was written and is not checked yet.* *Checked 2026-10-20: "A59: review fixes" (`3eac3279afc`)
and "A59: review fixes 2" (`cbc4b009ba0`) make all eleven fixes, and the lab lines they cite match the captures
(`debug-node3.txt:1478-1490, 1515-1521`, `debug-node5.txt:1773, 1829`, `debug-node1.txt:9796, 9799`). (1) Q59.5 (ii)
rewritten from node 3's and node 5's lines: node 3 did not keep 12 from the CC5 time; `onRestart` stored it again at
20:07:44.007, and node 5's inbound channel from node 3 at 43.999 had stored `dse(6)` before the handshake at 12 replaced
it. (2) Node 5's inbound handshake on node 1 at 20:48:26.897 (`:9796`), node 1's own connection moving at 28.168
(`:9799`). (3) A note under the header: every 6.9.26 citation read in `0c77b67`, the `git status` and the
`git diff --stat 0c77b67 fc0a495` outputs (limited to the paths cited), the byte-identical files checked with `cmp`
against `0c77b67`, the SnakeYAML jar a build output not in `0c77b67`. (4) `maybeUpdateConnectionId` tests the
connection's own encryption options, set from the pool only for an encrypted connection (row 3, file:line). (5) The
`bdp/` paths of every file searched. (6) Every citation of Q59.4 and Q59.5 starts with `bdp/`, `bdp@6.8.65:` or the full
captures path. (7) DSE 6.9.26's dead-state test `StorageService.java:2850-2860` (ring test 2862), DSE 6.8.65's 2842-2852
(2854), everywhere. (8) JMX searched in all of `bdp/`: no getter; the ports readable through the failure detector's
states (`nodetool gossipinfo`). (9) `Config.PROPERTY_PREFIX` joined to `storage_port`. (10) The next echo comes from
`markAlive` in `applyStateLocally`, on the peer's state received by gossip, not from the local timer. (11) One
Confidence line for Q59.1 to Q59.5, the addendum keeping its own. Three nits, not sent back (they change no fact): the
new Confidence line rates the 6.8.65 inbound handler HIGH ("every cited body read") where the old Q59.4 line had MEDIUM
("read in a diff against 6.9.26"), without saying that the body was then read in full; Q59.5 (ii) names
`Clearing interval times` twice in one parenthesis; Q59.5 row 4's file:line cell holds three citations in one code span.
A53 follow-up 3 and A58 follow-ups 10 and 13 are closed (what is left of 10 is follow-up 18).*

1. Q59.5 (ii): "node 3 kept 12 for node 5 from the CC5 time" contradicts the answer's own mechanism: node 3 moved
   `GOSSIP` to `:7000` at 20:07:43.943 (`debug-node3.txt:1480`), so it held a version at or above `DSE_697`; 12 was
   stored again by `onRestart` at the generation change (44.007, `:1488-1491`), before the new pool on `:7001` (44.043,
   `:1515`). Rewrite it with those lines, and account for node 5's inbound channel from node 3 at 43.999
   (`debug-node5.txt:1829`).
2. Q59.5 (i): "node 5's own handshake at 20:48:28.168 had left `dse(6)`": the cited `debug-node1.txt:9799` is node 1's
   own outbound connection switching to `:7000`; node 5's inbound handshake on node 1 was established at 20:48:26.897
   (`:9796`). Fix the attribution and the citation.
3. The commit read for Q59.4 (c) ("byte-identical in the two tags") and Q59.4's Confidence line ("read in a diff
   against 6.9.26"): state it (`0c77b67` or the full clone's tag, `fc0a495`), with the `git status` and `git diff
   --stat 0c77b67 fc0a495` outputs; say that the jar disassembled for the YAML loader is a build output, not part of
   `0c77b67`.
4. Q59.2 row 3 against row 4: which encryption options `maybeUpdateConnectionId` tests (the connection's own?), with
   file:line.
5. Q59.2 row 6: the `bdp/` path of every file searched; the `bdp/` prefix on `dse-db/conf/jvm-server.options:87`.
6. Citations in Q59.4 and Q59.5: every one starts with `bdp/` or `bdp@6.8.65:` (no paths relative to a preamble), Q59.5
   row 4 included.
7. Line ranges: DSE 6.9.26's dead-state test is `StorageService.java:2848-2860` in Q59.4 (a) but 2848-2862 in Q59.5 (i)
   and the closing line; DSE 6.8.65's is 2842-2854 in Q59.4 row 2 but 2840-2852 in Q59.4 (a). The right ones
   everywhere.
8. Q59.2 row 7 (JMX): search all of `bdp/`, `dse-core`'s MBeans included, or write UNANSWERED with the files searched.
9. Q59.2 row 1: why the literal `cassandra.storage_port` is not in the source (how the `PropertyConfiguration`
   category forms the name), with file:line.
10. Q59.5 row 4 (echo): the path that calls `markAlive` again, `Gossiper.java:1486-1490` or 1725-1728, and whether it
    is the peer's state received by gossip or the local timer.
11. One Confidence line at the end of Q59.1 to Q59.5, as Q59 asks, not five (the addendum keeps its own).

**Corrections to this file, pending** (A58 follow-up 13 asks for them; made in the docs round that folds in "A59: review
fixes", once it is checked): the A53 review's verdict item 2, §1's first, second and fourth bullets, "Still open" and
the Errata's last Q53.3 row ("never cleared"), against Q59.4's gossip writer; the A48 review §3's "so a full state with
`STATUS NORMAL` carries the version again", which Q59.4 (c) decides (the whole state is sent at a generation change);
and errata to A53 Q53.4 (`markDead` notifies `onDead`, and `StorageService.onDead` closes the pool through
`MessagingService.convict`, which Q53.4's "only `destroyConnectionPool`" misses) and Q53.5 (the 11 s are the 10 s echo
timeout plus the 1 s gossip interval), as Q59.5 states them. *Done 2026-10-20, as dated notes next to the old text.*

**Runbook changes R-a to R-e.** *Approved by the owner on 2026-10-20 ("approved all the runbook changes", decision
3ci); line numbers are those at "A59: final".*

* **R-a.** Section 6, "After a rollback with internode TLS…", *Cause* (`RUNBOOK.md` lines 1875-1877): "unless a
  connection from the rolled-back node has arrived first (then on `storage_port`)" is contradicted, as in both A52
  rollbacks a connection from the rolled-back node came first and the pools still went to 7001; DSE opens its
  connections to the node again on `ssl_storage_port` because at the node's generation change it stores the version the
  node gossiped before, HCD 2.0's 12, over the one an earlier connection gave, and ignores the node's new version while
  its state is the dead one (Q59.4, Q59.5). *Done 2026-10-20. As done: the paragraph's lead-in keeps "inferred"
  ("inferred from their timing and DSE's source, A53 and A59"), as the previous generation's 12 is not in the captures
  (A59's Confidence line: MEDIUM for Q59.5 (i) and (ii)) and the gossip settle that follows is not in A59; the clause on
  the version carries its own citation, "DSE 6.9.26's code, A59 Q59.4, Q59.5".*
* **R-b.** The same paragraph (line 1868): "Why the port changes is inferred from the code DSE derives from (…A44 §6
  and A50 §2)" becomes "read in DSE 6.9.26's code (A59 Q59.4, Q59.5)". *Done 2026-10-20. As done: "(below; A59
  Q59.4, Q59.5)", the mechanism coming later in the paragraph.*
* **R-c.** Section 4, T2's explanation (lines 1627-1628): "that version changes only with a new handshake, at the
  peer's next connection to it" is wrong as stated, gossip writing it too; it holds once the peer has passed its dead
  state, DSE having ignored the version gossiped in that state and not receiving it again within that generation
  (Q59.4). T2's steps do not change. *Done 2026-10-20. As done: "at the peer's next connection to it" kept, limited to
  T2's case, where nothing listens on the peer's `ssl_storage_port` (DSE's own outbound handshake, Q59.4's third
  writer, also stores a version).*
* **R-d.** Section 4, T2's echo reset (lines 1594-1595): each attempt takes `request_timeout_in_ms` plus 1 s, so the
  reset comes about 2 minutes after the first failure only with the default 10000; with a much larger timeout it
  can come after T2's 10-minute bound, and the cost is one restart more. *Done 2026-10-20. As done: the rolled-back
  node's timeout, plus the gossip interval (1 s by default), and "only with the defaults (10000 ms, and
  `echo_attempts_before_reset` 10)".*
* **R-e.** Appendix A.11, check (1): DSE also honours `-Dcassandra.ssl_storage_port` over the yaml; the grep becomes
  `cassandra\.(ssl_)?storage_port=`, each value absent or equal to the yaml's, with matching words in the preflight's
  remedy texts. *Code part done 2026-10-20 (stage 15 (a)'s code round, fork PR #63, `bd9d2bb1ead`; integration
  `ced86e1222a`); docs part pending (`RUNBOOK.md` untouched by that round): appendix A.11's check (1), and the runbook's
  quotes of the new remedy texts.* *Docs part done 2026-10-20 (`RUNBOOK.md`, before stage 14b's split). As done: check
  (1) greps `cassandra\.(ssl_)?storage_port=`, each `storage_port` value equal to the file's (7000 if it sets none) and,
  with internode encryption, each `ssl_storage_port` value equal to the file's (7001 if it sets none), the same on every
  DSE node, as the remedies ask it only with internode encryption; L02's run noted as made with the `storage_port`
  pattern only, and the `ssl_storage_port` part listed in "Not validated" (DSE's use of the option read in DSE 6.9.26's
  and DSE 6.8.65's code, Q59.2); check (2) compares the line whose port is not the file's `ssl_storage_port`, and a line
  with neither of the file's ports shows an option overriding one; the quotes of the node and aggregate `INTERNODE_TLS`
  and `MIXED_STORAGE_PORTS` remedies, in section 1 and appendices A.11 and B, marked as texts of a build newer than the
  build requirement (unit tests only), the required build's texts said beside them, A58 follow-up 17's text of what was
  read in DSE's code included; the build requirement, R9 and R10 unchanged.*

## A60 — DSE source: histogram size and sum, transaction log, `TOC.txt` (received and reviewed 2026-10-21)

**Verdict: A60 answers Q60.1 to Q60.4 from DSE's source (DSE 6.9.26 at `0c77b67`, DSE 6.8.65 by its tag) and holds up
against our evidence; one figure of its notes is wrong (120 entries), and four sub-points are UNANSWERED from the
source, as A60's closing paragraph says (its Completeness row counts two).** Source only (decision 3bz). Checked against
the fixtures (the six DSE-written sstables of `test/data/dse-compat` that stage 15 (a)'s next code round compared: 114
buckets, 115 entries each), L03, L04, the code of fork PR #64 (`933a0cb7252`, `ab92bd28d35`) and `86abd26f366`
(`DseTransactionLogs` and `LogRecord` on `dse-to-cc5-integration`). Answer commit `f3bc98ec90b` ("A60: source
histograms, txn log, TOC"); lab `174b2c9`, unchanged.

* **Q60.1 (114 buckets).** Confirmed: `defaultCellPerPartitionCountHistogram` asks for 114 buckets, 115 counters on
  disk, in all 94 release tags 6.8.0 to 6.9.26 (and the 618 remote branches named for 6.8 or 6.9); CASSANDRA-15164's
  118 is in none. This agrees with the fixtures and with `MetadataCollector.DSE_6_CELL_COUNT_BUCKETS` of
  `933a0cb7252`, so decision 3ct's constant needs no per-release table. Erratum (A60's note): "the lab's files with 119
  or 120 entries": the sstables HCD 2.0 wrote in `DSE_6` before `933a0cb7252` had 118 buckets, **119 entries** (L04
  section 5); no sstable of ours had 120 (the "119 or 120" came from the hedge of Q60.2's question, not from a file).
* **Q60.2 (the sum of the table metrics).** Confirmed and extended: `combineHistograms` (the code before
  CASSANDRA-16259, the same in all 94 tags) throws `Index 115 out of bounds for length 115` when a 115-entry array
  follows a longer one, as L04 saw on DSE 6.8.65; in the other order it does not throw but **silently gives wrong sums**
  (the first sstable's counts are kept, those of the sstables between it and the first longer array are lost); the set
  is unordered. Three readers: `nodetool tablehistograms` (the first bad table ends the command), the insights reporter
  (one metric lost per cycle, the WARN `Error reporting:` every cycle, as L04 saw) and the histogram snapshot tables
  (the table's row not written). Reads, compaction and loading are not affected (per-sstable uses only). DSE 6.9.26
  behaves the same. For this work: sstables a build with `933a0cb7252` writes in `DSE_6` have 115 entries, so neither
  the crash nor the wrong sums arise; sstables an earlier build wrote in `DSE_6` keep 119 entries until a compaction
  rewrites them, outside the build requirement since decision 3cq. The exact text of the JVM's message is UNANSWERED
  from the source (it is the JVM's, not DSE's); L04's log has it.
* **Q60.3 (the transaction log).** Confirmed: a remove record's update time is the latest `File.lastModified` (the
  `java.io.File` API) over every file whose name has the sstable's prefix, the stats file, `TOC.txt` and temporary
  (`.tmp`) files included, compared exactly, in milliseconds, at DSE's start; a mismatch with an on-disk time above zero
  refuses the start, as L03 saw (unless only the log's last record is bad and the file counts of the others match: then
  DSE accepts the log with a warning). This agrees with `86abd26f366` (the stats file included in `DSE_6`) and confirms
  the departure that `LogRecord`'s javadoc records (temporary files left out by this software, taken in by DSE, so a
  temporary stats file left by a crash makes DSE refuse the log: L03's "Not covered", still not run). The JDK 8
  precision point is **UNANSWERED** from the source: DSE's code does not decide it, the JDK does; the only version rule
  in the source is the start scripts' floor for DSE 6.8.65, Java 8 update 151 or Java 11.0.2. For DSE 6.9.26,
  `cassandra-env.sh` accepts only Java 11 (its `jvm-dependent.sh` keeps the old Java 8 text; which runs first is
  UNANSWERED). The point is moot: decision 3cz removes any JDK for DSE from the runbook (the owner: DSE users already
  run DSE on a supported JDK), and with it R10 (6)'s JDK line. Operation names: DSE accepts 22; the 21 of
  `DseTransactionLogs.DSE_OPERATION_TYPES` are all among them, and the 22nd, `downgradesstables`, has no type in this
  software, which therefore never writes it: no change. What table loading does after an unknown name is UNANSWERED from
  the source; L03 saw DSE 6.9.26 and 6.8.65 refuse to start with `Invalid fileName for operation type: <type>`, which
  this software avoids by writing `compaction` in place of a name DSE does not accept.
* **Q60.4 (`TOC.txt`).** Confirmed and extended: zero-copy streaming never writes `TOC.txt` (whole or partial sstables;
  partial ones also lack `Filter.db` and `Digest.crc32`), as L04 saw on DSE 6.8.65; DSE's start does not create a
  missing one (the server lists components by name, and `TOC.txt` is not a required component); of the reads, only
  `SSTable.componentsFor`, used by `Verifier` (`nodetool verify`), the offline sstable tools and the backup service,
  writes it (see also follow-up 3); DSE 6.8.65 and 6.9.26 do not differ. This answers the local run on DSE 6.9.26 that
  stage 15 (a) left (whether its zero-copy streaming leaves sstables without `TOC.txt`, and whether it writes the
  missing one when it opens an sstable): no run is needed for the runbook. The runbook (section 1 item 0, and its
  reference) and `PREFLIGHT.md` now say that DSE 6.8 and 6.9 alike leave the file out and do not add it at their start:
  for the owner's approval, as a correction of R11 (3). *Approved 2026-10-21 (3db).*

**Follow-ups.**
1. Code, queued for the next code round (stage 15 (a)): `NodeInspector.WITHOUT_TOC`'s "DSE 6.8.65 does not, and DSE 6.9
   was not checked" becomes "neither DSE 6.8 nor 6.9 writes it at its start"; `withoutTocRemedy` (its text and javadoc)
   names DSE's `Writing entire component DATA` line too (a whole sstable streamed with zero-copy has no `TOC.txt`
   either) and drops "on DSE 6.8.65"; the javadoc of `MetadataCollector.DSE_6_CELL_COUNT_BUCKETS` ("inferred from that
   failure … DSE's code was not read") cites the source confirmation; with the tests that assert the texts. *Option for
   the owner, not decided:* the remedy could add that DSE's `nodetool verify` of the table writes the missing `TOC.txt`
   (Q60.4 B.2), as a way to clear the warning; not run on our side. *Done 2026-10-21 (stage 15 (a), the A60 code round,
   fork PRs #65 to #67, `e80d67ff11f`, `ed8f1fc6a4d` and `f4be43cff32`; decision 3db):* the three texts as asked, the
   remedy also asking for the line for every such sstable of the table, as section 1 item 0 does; `nodetool verify` left
   out of the remedy (the owner left it to this work: the remedy diagnoses and accepts, HCD 2.0 writes the file at its
   first open, and the runbook has no such step); the histogram javadoc says which sums are lost in the order that does
   not throw (only those of the sstables between the first one and the first longer histogram, Q60.2 A.2 step 3);
   `WITHOUT_TOC`'s javadoc names L04's restart of DSE 6.8.65 beside Q60.4 B.3 and C, and leaves B.4 (the short `TOC.txt`
   of an extra component's registration) as not covered (PR #67).
2. Open, from A60 itself: the exact text of the JVM's index error (Q60.2; L04's log has it); what table loading does
   after an unknown operation name in a log file name (Q60.3 (e); L03 saw the start refused); which of DSE 6.9.26's two
   Java-version scripts runs first (Q60.3 (d) 5); whether a given JDK 8 build gives whole seconds (Q60.3 (d) 3; moot
   since decision 3cz).
3. Open, for the record (Q60.4 B.4, not traced by the collector): DSE's registration of extra components, for example
   at an SAI index build, appends to `TOC.txt` only the new components, so on an sstable without `TOC.txt` it creates a
   `TOC.txt` that lists only those; whether this path is reachable for a received sstable, and what HCD 2.0 makes of
   such a short `TOC.txt` at its first start, is not known.
4. No errata are sent to the collector for the "120 entries" note: it is a note on our numbers, corrected here.
5. Open, a source point found at the review of the A60 code round (not sent to the collector now): the log level of
   DSE's `Writing entire component <x> to <x> with length <x>` line (`ZeroCopySSTableWriter.java:299`, cited by Q60.4
   A.2 without its level). The runbook's section 1 item 0, `PREFLIGHT.md` and the preflight's remedy look for it in
   `debug.log` too because the level is not known; if it is INFO, `debug.log` can leave the three. To add to the next
   source questionnaire. *Closed 2026-10-22 by A61 (the owner put the question to the collector directly on
   2026-10-21): INFO, so the line is in `system.log`; `debug.log` left the remedy in the A61 code round (fork PR
   #68) and the three documents in the docs round of decision 3dd (the A61 entry below).*

*Update (2026-10-21, decision 3db):* the owner approved, verbatim "approved", the two runbook corrections made after A60
and the docs review rounds: section 1 item 0's `TOC.txt` passage (DSE 6.8 and 6.9 alike, the whole-sstable line beside
the partial one, `system.log` or `debug.log`), correcting R11 (3); section 4's restore block and its undo, with the
corrected removal paths, rewriting R11 (9). The owner left the two questions of the code round to this work ("let's ask
Bob if you need it"); Q60.4 answers the one on `nodetool verify` from DSE's code, so no question goes to the collector.

## A61 — DSE source: zero-copy log levels, DSE's shipped logback.xml (received 2026-10-21, reviewed 2026-10-22)

**Verdict: A61 answers Q61.1 to Q61.3 from DSE's source and holds up; no fix is asked of the collector.** Source only
(decision 3bz). The owner gave the collector the three questions directly on 2026-10-21 ("let's ask bobo"), after A60
review follow-up 5; there is no questionnaire file, and A61 copies the questions into its sections. Read in the
collector's full clone by tag (DSE 6.9.26 at `fc0a495`, DSE 6.8.65 at `4a7b9eb`), not in the `0c77b67` working tree
the A59 and A60 reviews accepted: A61 says why (that tree's `logback.xml` differs from the tag's in the console block
only) and that nothing it states depends on the choice. Answer commit `74de9539d93` ("A61: DSE ZeroCopySSTableWriter log
levels and default logback configuration"); lab `174b2c9`, unchanged.

* **Q61.1 (the level).** Both `ZeroCopySSTableWriter` lines, `Writing entire component <x> to <x> with length <x>`
  (line 299) and `Writing partial component <x> to <x> with length <x>` (line 309), are `info` calls on the class logger
  (`org.apache.cassandra.streaming.ZeroCopySSTableWriter`), in every one of the 94 release tags 6.8.0 to 6.8.66 and
  6.9.0 to 6.9.26 (at lines 299 and 309 from 6.8.9 on). No level guard: read in DSE 6.8.65 (a search of the file) and
  DSE 6.9.26 (the method bodies); for the other 92 tags A61 infers it from the plain `info` calls its search found, and
  says so. This agrees with A60 Q60.4 A.2's citation of line 299 and with L04, which saw the partial line, at line 309,
  in DSE 6.8.65's `system.log`.
* **Q61.2 (the shipped configuration).** The packages install `resources/cassandra/conf/logback.xml` as
  `/etc/dse/cassandra/logback.xml`: `SYSTEMLOG` writes `system.log` behind a threshold filter at INFO; `DEBUGLOG` writes
  `debug.log` with no filter, behind the asynchronous `ASYNCDEBUGLOG` that drops nothing; the root level is INFO;
  `org.apache.cassandra` is set to DEBUG; no logger entry for the streaming or sstable packages or the class, in any of
  the 94 tags. So `system.log` holds INFO and above, `debug.log` DEBUG and above for the `org.apache.cassandra` loggers.
  Confidence MEDIUM for "the file a running node uses" (an operator can edit it), HIGH for the shipped text.
* **Q61.3 (where the lines go).** Both lines go to `system.log` and to `debug.log` (and to the console) with the
  shipped configuration; neither is DEBUG only.

**What it settles.** A60 review follow-up 5 (closed above): the runbook's section 1 item 0, its reference and
`PREFLIGHT.md` no longer send the operator to `debug.log` for the whole-sstable line, and no longer say that its level
was not checked; the preflight's remedy already looks in `system.log` or its archives only (the A61 code round, fork PR
#68, below). Decision 3dd records both, with the runbook corrections of the same docs round for the owner's approval.

**Nits, not sent back (they change no fact).** (1) Q61.1 item 5 reports the guard search for DSE 6.8.65 only; the
answer for DSE 6.9.26 rests on the method bodies it quotes, and its Notes give the reasoning for the other tags: the
code round's javadoc keeps that distinction (`6f43eb04bc2`). (2) The file's own comment calls `debug.log` "all levels";
A61's Q61.2 item 6 states the effective rule (DEBUG and above for the `org.apache.cassandra` loggers), which the javadoc
follows (`1df2c5703ed`). (3) The questionnaire elided the end of line (b) with dots; A61 gives it (`with length <x>`),
the same shape as line (a).

**Note for the owner (no action proposed).** On a node whose `logback.xml` an operator edited to raise
`org.apache.cassandra.streaming` (or the class) to WARN, neither line is logged, and the remedy's "otherwise" branch
(an incomplete copy or restore, a damaged disk) is what the operator is left with; nothing in the shipped file does
that, and A61 did not look at the JVM options files that could set `logback.root.level` (which does not affect these
loggers, set to DEBUG through `org.apache.cassandra`).

**The A61 code round** (stage 15 (a), fork PR #68, branch `dse-to-cc5-s15-a61fixes` from `dse-to-cc5-s14-multidc`;
commits `258870fd6eb`, `d44b5ea5843`, `1df2c5703ed`, `6f43eb04bc2`; merged into `dse-to-cc5-s14-multidc` as
`1763ce48b8d` and into `dse-to-cc5-integration` as `35d3571d472`, plus the integration commit `d7e0d3b8434`): the
details are in `plan/stages.md`, stage 15 (a).

**Follow-ups.**
1. Code: done (the A61 code round).
2. Docs: done in the docs round of decision 3dd (`RUNBOOK.md` and its reference section 1 item 0, `PREFLIGHT.md`'s
   `SSTABLE_WITHOUT_TOC` row, `plan/runbook-sources.md`), the runbook text for the owner's approval.
3. No question for the collector.
