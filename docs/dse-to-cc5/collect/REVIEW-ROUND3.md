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

**Verdict: M3 reached on DSE 6.9.26; M5 reached with caveats; M2 not reached** (the cross-product writer/reader
pairs and static-column checks of sections 1/1b never ran through HCD 2.0). Build `51d504d9c7` (Paxos fix and
`--paxos-rollback` in), lab `c4d7311`. Reviewed against the commit's preflight JSONs and the 6.9.26 `system.paxos`
sstable (from node 1: its `Statistics.db` names host id `1e7863b1…`); the other captures the answer cites (`captures/m2-6926/m2-checks.txt`, `upgrade-dse-node-3.lab.log`,
`canary-preflight.txt`, `captures/m3-6926/`, `captures/m5-6926/`, the aggregate preflight output) are **not in the
commit**, so the RESULT lines below are the collector's quotes only.

| Item | Verdict | Notes |
|---|---|---|
| Q39.01 build, cluster, `m1-prepare`, `verify` | CONFIRMED, ONE CLAIM WRONG | sha256 recorded, 3 nodes UN on 6.9.26. **The explanation of the counter failure (`100 6`) is wrong**: `m3-hints.yml` never writes `lab.counters`, and `m3-checks.yml` increments partitions of its own (ids ≥ 1.6e9) and deletes them. Every counter at exactly twice the data set's 3 increments points at a second load of the data set (likely `dataset.yml` re-run when `lab.canary` was added to it on 2026-10-02; counter increments are not idempotent), **but** on the node of the Q39.08 capture `in_progress_ballot` equals `most_recent_commit_at` on all 100 `lab.lwt` rows of the 2026-09-28 load, which a second load's LWT prepares would have moved (unless the node held another `system.paxos` at the time, e.g. node 3 restored by a rollback). Not proven either way: a lost or doubled counter update in a mixed run must be excluded (Q40.02). Lab fix below. |
| Q39.01b preflight | CONFIRMED, see §2f below | READY ×3, SAI `ca`, one schema version `e3cc4c7c`; aggregate READY quoted, output not committed. |
| Q39.02 upgrade of node 3 | CONFIRMED | Canary GREEN at the gate, recap clean; `upgrade-cluster.yml` rc 2 from the counter check only; "no DSE hints file to convert". |
| Q39.03 M2 | **NOT REACHED** | Sections 2, 2b, 3 pass (data set and SAI through both products at ALL, DSE-coordinated SAI at ONE/QUORUM 10×, paging alternating products), `to legacy node` 0 on both DSE nodes, the two SAI outputs through a DSE coordinator are right (row 42). Sections 1/1b failed on the missing scratch table `bbtest.t` (a lab default only our 6.8.65 cluster has: lab issue). **The workaround broke the procedure**: `CREATE TABLE lab.scratch_m2` through a DSE node during the mixed phase (runbook §1 item 5 forbids DDL) changed the DSE schema version (`e3cc4c7c` → `779d3038`), aborted the canary (as designed, A15), and never reached node 3 (frozen schema, logged as designed). Through node 3 sections 1/1b were not exercised at all; M2 must be re-run (Q40.01). Since node 3 was rolled back and re-upgraded after the DDL, it now holds `lab.scratch_m2` (its schema version moved `ffd43571` → `a77bfb61`), so the re-run can use it if its columns fit. |
| Q39.04 M3 | CONFIRMED | 30/30 with `lab.canary` as scratch (disjoint ids). Hints HCD 2.0 → DSE 200/200 delivered (as on 6.8.65). DSE → HCD 2.0 withheld (0/200): expected and documented, see §2a. LWT checks pass with the fix, but on fresh partitions only: **no LWT touched the 1536-tagged rows DSE left on node 3** (ids 0–99 and 9001–9003 of `lab.lwt`); the offline decoding is now verified (§3) but the live path is not (Q40.03, deadline 2026-10-08 07:35 UTC, when the ids 0–99 rows expire). |
| Q39.05 M5 | CONFIRMED WITH CAVEATS | 63 min mixed, 71 683 writes/reads before, 0 failures and 0 wrong reads at every report; rollback restored 30 table directories, DSE rejoined with the cluster's schema; re-upgrade clean; `m1-logs` clean. Caveats: the canary was reset before the re-upgrade (totals since then only); the rollback did not run `dsepreflight --paxos-rollback` (runbook §4 steps 5–6; the lab playbook does not call it yet), so the 6.9 Paxos rollback steps were rehearsed offline only (§3); no ERROR/WARN summary of node 3 beyond the four `m1-logs` counters (Q40.04). |
| Q39.06 | CONFIRMED | Canary rows deleted; node 3 stays on HCD 2.0. |
| Q39.07.1 fallback `dse_version` | ACCEPTED | DSE falls back to `Nodes.nodes()` (`metadata/nodes/peers`, `NodeInfo.dseVersion`), not to the `system.peers` table: corrects the "`system.peers`" wording of our stage 8 javadoc (`DseGossipStates.publishedDseState`), same mechanism. |
| Q39.07.2 version-gated features | CONFIRMED (matches decision 3k and runbook §3b 6b) | Only `EndpointGroupingRangeRead` (min 6.8.2) switches at 6.8.1; `CassandraAuthorizer` (6.0.0) and `CassandraAuditWriter` (5.1.0) stay on; nothing rewrites data. The log shows the toggle three times (off at the upgrade, on at the rollback 07:36:58, off at the re-upgrade). Two oddities to explain (Q40.05): on node 1 the first "disabled" came 3 min 25 s after the downgrade WARN (06:23:23 → 06:26:48), at the re-upgrade within 1 ms; node 2 logged no "enabled" at the rollback and no "disabled" at the re-upgrade. |
| Q39.07.3 readers of `active`/`health`/`server_id`/`workloads` | PARTLY ANSWERED, ONE INFERENCE UNSUPPORTED | Readers listed; "health 0 makes the node look unhealthy for load-based decisions" names no load-based reader. See §2c. |
| Q39.07.4 log lines | CONFIRMED | The one downgrade WARN per DSE node per switch the runbook expects. |
| Q39.08 DSE 6.9 Paxos state | **CONFIRMED by our decoding of the sstable** (§3) | 1536 in both version columns on all 103 rows, commits in DSE_68 layout, as `1c3056b3ae` assumes. The SELECT outputs "captured previously" are not in the commit; the sstable is node 1's (host id in `Statistics.db`) and may be a compaction, not a single flush (its replay positions cover segments of 09-28 and 10-03). The side remark "`system.batches` stores 1536" led to a new product bug (§4). `system.paxos_repair_history` absent in 6.9.26: fine. |

### §2a. DSE → HCD 2.0 hints withheld for the whole mixed phase

**Expected, inherent to the design, documented.** The two products never share a schema version: an upgraded node
digests its own `system_schema` tables and freezes its schema at its switch, and does not exchange schemas with DSE
(`MigrationCoordinator.exchangesSchemaWith`, stage 9). The lab shows it before any DDL: DSE `e3cc4c7c` (preflight) vs
node 3 `ffd43571` (from its switch at 06:22; the DDL came at 06:27). Runbook §3a P2 expects exactly two versions, and
`verify.yml` too. The collector's DDL only moved DSE's version once more. The 6.8.65 lab showed the same (m3-hints
playbook header, `plan/stages.md` stage 7 follow-up "DSE holds back its hints for upgraded nodes"). Decision 3l covers
delivery: the holder's hints are converted and delivered at the holder's own switch; runbook "Expected load" and §5 F3
say so.

Consequences, quantified: the writes a node misses while down for its switch (about RF/N of the write rate × a few
minutes, per coordinator) stay only on the other replicas and in the coordinators' DSE hints until each coordinator
is itself upgraded, at worst until the last node (the whole mixed phase). (1) QUORUM reads stay correct and
read-repair the upgraded replica (blocking read repair works across products, M2/M3); reads at ONE/LOCAL_ONE served
by it can be stale for the whole window. (2) Durability margin: for those rows one replica fewer until the holder
switches; repair is refused in `DSE_6`, so a further replica loss in the window has no remedy before the flag drop.
(3) **Docs gap, the real risk:** DSE hints carry a TTL of the tables' `gc_grace_seconds`; if the mixed phase plus the
flag-drop repair (F3) outlasts the smallest `gc_grace_seconds`, the held hints expire (dropped at conversion) and
missed tombstones can be resurrected once the other replicas purge theirs, with repair refused all along. The runbook
says nowhere that the whole mixed phase must end, F3 included, within the smallest `gc_grace_seconds` of the tables
that take deletes (the feasibility report did); nor that a full repair should complete on DSE right before the first
upgrade. **Recommendation:** accept the behaviour; runbook change (bound the mixed phase by `gc_grace_seconds`, repair
before the first node, QUORUM reads advised, stale ONE reads noted); the preflight tool can print the smallest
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

### §2c. `health` absent from the DSE state upgraded nodes gossip

Stage 8 publishes `cluster_name`, `dse_version` (6.8.1), `graph` false, `workload`/`workloads` `Cassandra`, `active`
`"true"` (a string, as DSE wrote it for node 3 in the A27-era capture) and `partitioner_name`; `server_id` and `health`
are left out on purpose (`DseGossipStates.publishedDseState`). Facts: DSE's `DseState.getNodeHealth` reads a missing
`health` as 0.0; DSE's own health ramps up from 0 after a start (A27: `dsetool status` Health 0.60 on a young node), so
a low health is a state DSE meets at every restart; the preflight `gossipinfo` (Q39.01b) shows the long-running DSE
nodes 1 and 2 gossiping **`"active":false`** and `"health":1.0`, so `active` gates no core request routing either.
Core reads choose replicas with the dynamic snitch (latencies), which does not read `health`; DSE's documented health
consumer is DSE Search's replica selection, out of scope (decision 3j); A10's "continuous reads use health scores" was
never sourced. **Recommendation (low): no stage 8 change now.** Adding `"health": 1.0` would claim a fitness the node
does not compute and only changes `dsetool status`; reconsider only if Q40.08 finds a core-path reader of
`getNodeHealth`/`isActive` (leases, Insights, load balancing). Runbook note: DSE tools show upgraded nodes with health
0.

### §2d. EndpointGroupingRangeRead toggling

Consistent with decision 3k and runbook §3b 6b: DSE disables the endpoint grouping when node 3 gossips 6.8.1 and
re-enables it when node 3 is back on 6.9.26. Open: the 3 min 25 s gap at the first switch (if node 3 was already UP
for node 1 in it, DSE could have sent `MULTI_RANGE_READ` to it; `to legacy node` stayed 0, but no SAI query ran then).

### §2e. Lab issues and fixes (lab repository, local branch `a39-scratch-table-counters`, `f499c6a`, not pushed)

* `bbtest.t` scratch default: the data set now creates `lab.scratch (id int, ck text, s int static, v text, n bigint)`,
  the default of `m2-checks.yml`, `m3-checks.yml`, `m3-hints.yml`; the scripts first read every coordinator's own
  `system_schema` and stop, writing nothing, when one lacks the table or a column (the message says to create it on
  DSE before the first upgrade).
* `100 6`: `dataset.yml` leaves the counters alone when `lab.counters` already holds rows, refuses while any node runs
  HCD 2.0 (`-e dataset_allow_mixed=true` overrides), and `verify.yml`'s counter failure explains how to tell a
  repeated load from a lost or doubled update. The strict check stays: a counter over-count is exactly what it must
  catch. On the collector's cluster, pass `-e dataset_counter_increments=6` only after Q40.02 confirms a second load.

### §2f. Preflight JSONs

Nothing blocking or unexpected: `AUTH_CONFIG_CHANGE` (internal-scheme `DseAuthenticator`/`DseRoleManager`/
`DseAuthorizer` → the Cassandra classes, expected) and `PROXY_GRANT` (DSE's automatic grant to `cassandra` on
`roles/dseadmin`, decision 3m) on all three; `LIVE_COMMAND_UNKNOWN` (`listpendinghints` absent in DSE 6.9.26's nodetool;
hints checked on disk). Node 3: `COMMITLOG` lists `CommitLog-680-1790581207790.log.replayed` and
`…1790595808953.log.replayed` (segments of 2026-09-28 07:40 and 11:43 UTC, the A34/A35 runs) and `NODE_RAN_HCD` (an
import marker or `dse-peers-seen` left): the current `rollback-node.yml` deletes both, so node 3's last rollback before
Q39 was done by an older playbook or by hand (lab issue). Harmless: DSE ignores `*.log.replayed`, and the import marker
is fingerprinted, so the later switch re-imported DSE's changed nodes files. **Product bug (low), still on stage 12b:**
the `SSTABLES_ONLY` note says `run nodetool flush system_schema system_auth`, which nodetool reads as one keyspace and
one table (runbook §1 item 0 already says one keyspace per command); fix the text and `DsePreflightTest:211,926`.

### §3. The DSE 6.9.26 `system.paxos` sstable

* `tools/bin/sstabledump -d` of `wt-int` (umbrella `51d504d9c7`) reads it (one WARN, `Ignoring incremental node sync
  metadata`: DSE's NodeSync component in `Statistics.db`): **103 rows** of table `1fab9c81-bb0f-11f1-91d0-b3b5fc586fca`
  (`lab.lwt` of that cluster, created 2026-09-28 07:35:05 UTC): ids 0–99 committed at 07:35:22–23 that day (the data
  set's `UPDATE … SET v = 2 … IF v = 1`), 9001–9003 committed 2026-10-03 11:32:03 UTC with v = 1, 2, 3. Every row:
  `proposal_version` = `most_recent_commit_version` = **1536**, no `proposal`, no `proposal_ballot`, `in_progress_ballot`
  = `most_recent_commit_at`, ballot digit 0, TTL 864000 counted from DSE's clock at the write (the ballot's second or
  the next; expiry 2026-10-08 07:35 to 10-13 11:32 UTC). `Digest.crc32` matches `Data.db`. Originating host id
  `1e7863b1…` (node 1); replay positions of 2026-09-28 07:31 and 2026-10-03 11:26 UTC, so possibly a compaction. (The answer's "rows deleted afterwards" happened after this flush.)
* Imported into a unit-test node's `system.paxos` and read through `SystemKeyspace.loadPaxosState` and
  `PaxosRows.getCommitState` at fixed times: every commit decodes with `VERSION_DSE_68` (`decodingVersion(1536)`), the
  right value per key, nothing in progress (this software derives a commit's expiry from the table's `gc_grace_seconds`,
  not from DSE's cell TTL). Mapping 1536 to `VERSION_40`
  instead fails with `Unknown column  during deserialization`, so the fixture discriminates.
* `dsepreflight --paxos-rollback` on a synthetic node (the 6.8.65 fixture node, `lab.lwt` re-pointed to the 6.9.26 table
  id, the sstable in the data directory and in a `pre-cc5-20261004T062234Z` snapshot): first run exit 1, "system looks
  already restored" (as designed for identical sstables); with `--not-restored` exit 0, `NOTHING_TO_READ`, 103 rows read
  from each copy, 0 open (DSE nulls the proposal at commit, so the capture holds no open round). The decoding of an open
  DSE 6.9 proposal by the tool is covered by the new test below with DSE's own commit bytes and an empty DSE_68 update.
* Local commits, not pushed, reviewed twice and every finding fixed: stage 7 `dse-to-cc5-s7-paxos-dse69-fixture`
  `bf215d910a` (fixture `test/data/dse-compat/paxos/dse-6.9.26/`, README section, `DseFixturesTest` 11/11,
  `DsePaxosRowsTest` 16/16), stage 12b `dse-to-cc5-s12b-paxos-dse69-fixture` `9c2a132c3b` (same fixture,
  `DseFixturesTest` 12/12, `PaxosRollbackTest` 20/20). Both fail when 1536 is mapped to another layout. Merging
  stage 7 forward conflicts trivially in the fixture README (keep the 6.9.26 section before `dse-6.8.65-m5`).
* Found on the way, upstream (CASSANDRA-19617, in apache 4.1/5.0/trunk and `main-5.0`): `SystemKeyspace.loadPaxosState`
  and `PaxosRows` compare `Ballot.uuidTimestamp()` (100-ns units since 1582) with a purge bound in Unix microseconds,
  so the `legacy`/`gc_grace` purge never fires (no production impact: the production caller passes `nowInSec` 0) and
  the `repaired` grace is a tenth of `paxos_purge_grace_period`. Worth an ASF JIRA, outside this project.

### §4. New product bug: DSE's rows in `system.batches` stop the batchlog replay (HIGH, to fix on stage 7)

DSE stores its messaging version next to each batch (A39 Q39.08: 1536 on 6.9.26, 1024 on 6.8; A03 Q03.11), with the
mutations in DSE_68 layout, as in `system.paxos`. `BatchlogManager.replayFailedBatches` deserializes each batch with
the stored version as is: verified with a throwaway unit test on `51d504d9c7`, a row tagged 1536 or 1024 holding a
DSE_68 mutation (a commit of the 6.9.26 capture) throws `RuntimeException: Unknown column  during deserialization`,
which escapes the loop's `IOException` handler: the whole replay cycle aborts (ERROR through `JVMStabilityInspector`),
the batch stays, and the next cycle fails the same way. Batches have no TTL, and the oldest (DSE's) come first, so
**every later batch of that node is never replayed**: logged-batch atomicity is lost for batches whose batchlog
endpoint is that node, in `DSE_6` and after the flag drop. The same row tagged 168 replays. Exposure: any batchlog row
a DSE node holds at its drain (a batch in flight from another coordinator, or awaiting replay) reaches HCD 2.0 through
the sstables or the replay of DSE's commit log. Fix like `3d2a40db90`: decode stored DSE versions with
`PaxosRows.decodingVersion`'s mapping, and keep one bad batch from aborting the cycle (WARN, keep it, go on); test with
a DSE_68 batch; interim runbook check: on each upgraded node, `system.log` must show no `BatchlogTasks` ERROR.

### Errata

* A39 Q39.01/Q39.02/Q39.05: the counter explanation (m3-hints) is wrong; cause open (Q40.02).
* A39 Q39.07.3: "appears as unhealthy for load-based decisions" is not supported by a named reader.
* A39 Q39.08: the SELECT outputs are missing; the sstable is node 1's; the inserts ran at 2026-10-03 11:32 UTC.
* Our docs and code: `DseGossipStates.publishedDseState` javadoc — DSE's fallback is `nodes/peers` (Q39.07.1), and
  "not run on DSE 6.9 yet" is now run (only `EndpointGroupingRangeRead` toggles); `plan/stages.md` stage 12b "Pending:
  a `system.paxos` sstable written by DSE (Q39.08)" and stage 10 "M5 again on DSE 6.9.26 … with the 6.9 Paxos
  capture" are now received (fixture on the two local branches); `test/data/dse-compat/README.md` and
  `DsePaxosRowsTest` said no DSE 6.9 row had been captured (fixed on the local branches).

### Follow-ups, by severity

1. **HIGH** — stage 7: DSE-versioned `system.batches` rows (§4): fix, test, merge forward; interim runbook check.
2. **HIGH** — runbook §1/§5: the mixed phase, F3 repair included, must end within the smallest `gc_grace_seconds` of
   the tables that take deletes; a full repair on DSE right before the first node; ONE reads can be stale (§2a).
3. **HIGH (lab, deadline 2026-10-08 07:35 UTC)** — Q40.03: LWTs through node 3 on the 1536 rows DSE left on it.
4. **MEDIUM** — M2 on 6.9.26 again (Q40.01); counter over-count excluded (Q40.02) before the stage 11 gate.
5. **MEDIUM** — DDL-on-DSE detection (§2b): runbook baseline, stage 9 WARN + `compatstatus`, preflight `--baseline`.
6. **MEDIUM** — next M5 on 6.9.26 runs `dsepreflight --paxos-rollback` during the rollback hold (lab playbook step).
7. **LOW** — stage 12b `SSTABLES_ONLY` text (§2f); stage 8 javadoc errata; runbook note on health 0 in DSE tools (§2c).
8. **LOW** — lab: push `f499c6a` (scratch table, counter guard), then move the submodule pointer; collector reloads the
   data set once before the next first upgrade (adds `lab.scratch`, counters untouched).
9. **LOW** — after the fixture commits are pushed: `plan/stages.md` stage 10 Paxos bullet and the `PaxosRows.decodingVersion`
   javadoc name only `paxos/dse-6.8.65`; add `paxos/dse-6.9.26` (1536 now shown by DSE's own bytes). Upstream JIRA for
   the purge-unit mismatch above.

### Draft Q40 (collector)

* **Q40.01 — M2 again.** With node 3 on HCD 2.0: `DESCRIBE TABLE lab.scratch_m2` through node 1 and through node 3
  (must have `id int, ck text, s int static, v text, n bigint`, PK `(id, ck)`); if both match,
  `m2-checks.yml -e m2_scratch_table=lab.scratch_m2 -e capture_tag=m2-6926b` (canary on, `canary_reset=true`). Commit
  `m2-checks.txt` and the canary report. No DDL of any kind.
* **Q40.02 — the counters.** On each node, `nodetool flush lab counters`, then `tools/bin/sstabledump -d` of HCD 2.0's
  tarball on every `lab/counters-*` sstable (DSE's on nodes 1–2, node 3's own): paste the cells of ids 0, 1, 99 (counter
  shards: id, clock, count). Also: every date `dataset.yml` ran on this cluster (shell/Ansible history, mtime of
  `/opt/cluster-tools/dataset/dataset.cql`), and `SELECT table_name, id FROM system_schema.tables WHERE
  keyspace_name = 'lab'`.
* **Q40.03 — before 2026-10-08 07:35 UTC.** Node 3's `system.paxos` holds the rows DSE wrote with 1536 (restored at the
  rollback from the snapshot of 10-04 06:22): through node 3 (HCD 2.0), `CONSISTENCY QUORUM; SERIAL CONSISTENCY SERIAL;`
  then `SELECT * FROM lab.lwt WHERE id = 0` at `CONSISTENCY SERIAL`, `UPDATE lab.lwt SET v = 3 WHERE id = 0 IF v = 2`,
  `UPDATE lab.lwt SET v = 2 WHERE id = 0 IF v = 3` (puts the data set back), and `INSERT INTO lab.lwt (id, v) VALUES
  (9001, 10) IF NOT EXISTS` then `DELETE FROM lab.lwt WHERE id = 9001 IF EXISTS`; paste the results, and
  `grep -cE 'Cannot decode system.paxos|AssertionError|Unknown column'` on node 3's `system.log` since 10-04 06:22.
* **Q40.04 — node 3's log.** Counts of ERROR and WARN by logger in node 3's `system.log` (and rotated files) since
  2026-10-04 06:22 UTC, with one sample line each; `SELECT id, version FROM system.batches` on node 3 (cqlsh to node 3,
  local table) and any `BatchlogTasks` line.
* **Q40.05 — endpoint grouping.** When did node 1 first see node 3 UP after 06:22 (`nodetool` history or log lines
  `is now UP`/`state jump to NORMAL`)? Why could node 2 log no "enabled" at 07:36 and no "disabled" at 07:42 (DSE source:
  `VersionDependentFeature` logging rules)?
* **Q40.06 — Paxos capture.** The SELECT outputs of the three nodes, if kept; whether the copied `bb-4` came straight
  from the flush or after a compaction (`ls -l` of `system/paxos-*` before and after the flush, if remembered).
* **Q40.07 — accidental DDL (source).** In DSE 6.9.26, does dropping a table restore the previous schema version
  (does `SchemaKeyspace`'s digest include tombstones)? What does a DSE node do with a peer whose version it pulled from
  and found different, after a drop?
* **Q40.08 — health and active (source).** Every caller of `DseState.getNodeHealth`/`DseEndpointState` health and of
  `EndpointStateTrackerBase.isActive` in `dse-db` and `dse-core`, with what each decides (Search, leases, Insights,
  load balancing, snitch?); what sets `active` false on a running DSE 6.9.26 node (nodes 1 and 2 in the Q39.01b
  `gossipinfo`).
* **Q40.09 — batchlog (source).** Confirm the `version` DSE 6.8/6.9 writes in `system.batches` and the layout of
  `mutations` (DSE_68 encoding of the local messaging version, also for a batch received from an OSS peer?), file and
  line; whether DSE replays a batch whose `version` differs from its own.
