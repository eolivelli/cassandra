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
7. **LOW** — stage 12b `SSTABLES_ONLY` text (§2f); stage 8 javadoc errata; runbook note on health 0 in DSE tools
   (§2c).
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
| Q41.02.4 full repair | **DOUBTFUL** | Ran before the preflight (all three reports already count 6 completed repair tasks at 06:48:45), not "node 3 at ~06:50". No output captured. The quoted skip of `dse_system.encrypted_keys` under the `system_distributed` repair cannot be right (another keyspace). Whether the user tables were repaired at all is open, §1. |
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
| Q41.07.3 rollback with the hold | **CONTRADICTORY** | The restore (30 directories from `pre-cc5-20261005T065538Z`) and the printed command are consistent with `paxos-dse-node-3.lab.json`. But the hold timeout was left at 3600 s; the crash (~10:30) cannot explain a timeout at ≈08:09; and "timeout recovery applied (drop-in removed, DSE started)" plus "re-run of `rollback-node.yml` … completed DSE start" cannot both be true: once the drop-in is gone the playbook refuses before changing anything (`rollback-node.yml:72-80`), and a re-run before that moves the restored files into the same quarantine directory over HCD 2.0's (`rollback-node.yml:404-410`; Q41 said not to re-run). The `tee` file would settle it. |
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
   node 1 (a replica that did not get the Paxos commit of an HCD-coordinated LWT would matter).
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

## A42 — M4 and M5 on DSE 6.9.26 (preliminary: sections 0 to 3 received 2026-10-05, review not done)

**Preliminary, not the review of A42.** Sections 1 and 2 were read for runbook §1 item 6 (update of A41 §1 above);
section 3 stopped on a deviation (canary RED after a drain and restart of node 3 before its upgrade), sections 4 and
5 are not answered. The full review comes when the answer is complete.

### A42 errata so far (preliminary)

Found while checking the answer against its captures; to be carried into the A42 review. The runbook relies on none
of these statements.

* Section 0 step 3: `columnfamily_names` `{''}` does not mean "NodeSync-only repaired tables" or an "internal NodeSync
  repair path": DSE writes `{''}` when every table of the keyspace was skipped, so no table was repaired.
* Section 0 step 4: `proposal_version` / `most_recent_commit_version` 1536 is not a "CC5 format": it is on the two
  DSE nodes (DSE 6.9's version); node 3, on HCD 2.0, stores 12, and null `proposal_version` where no proposal was
  made (`0-a41/05-paxos-rows.txt`); "HCD 2.0 reads version differently" is not what the rows show.
* Section 1 step 4: `06-schema-before.txt` has 66 table rows, not 70 (70 is `13-schema-final.txt`, after the four
  rack keyspaces).
* Section 1 step 8 and section 2 step 5: `dse_perf.node_slow_log` (`gc_grace_seconds` 60) was not repaired; every
  repair skipped it (`2-preflight/skip-lines.txt`, `Skipping … [dse_perf.node_slow_log]` on every node).
* Section 1 step 8 and section 2 step 5: "all other replicated-keyspace tables have `gc_grace_seconds` ≥ 864000" is
  wrong: `dse_insights.insights_config`, `dse_insights.tokens` (EverywhereStrategy) and `system_traces.events`,
  `system_traces.sessions` (replication factor 3) are at 0 (`1-fresh/13-schema-final.txt`).
