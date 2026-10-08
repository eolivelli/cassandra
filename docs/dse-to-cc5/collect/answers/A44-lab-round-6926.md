# Answers to Q44 — Lab round on DSE 6.9.26 with the stage 12b build

| | |
|---|---|
| Questionnaire | `Q44-lab-round-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, see section 1) |
| Secondary version | HCD 2.0 build from `dse-to-cc5-integration` at commit `05d24b605284998b81201f936c7e99d7645ae28e` (2026-10-07) |
| Comparison baseline | n/a (lab run) |
| Collector | bob |
| Date | 2026-10-07 |
| Completeness | sections 0-build, 1-fresh, 2-nodesync, 3-preflight, 4-node3, 5-m4, 6, 7 answered (all sections) |

**Note (sections 3–5):** Sections 3 to 5 run on a schema where DSE's own replicated tables have
`nodesync = {'enabled': 'false'}` and five of them have `gc_grace_seconds = 864000`, set in section 2
— which runbook §1 item 6 tells operators not to do. This is intentional per the questionnaire.

---

## Section 0 — The HCD 2.0 build of stage 12b

Steps run: 2026-10-07 (UTC).

**Step 0.1** — `date -u` at destroy + mem check: as expected; `MEMORY OK` (available 19084 MB, swap used 0 MB after operator ran `swapoff -a && swapon -a`).

**Step 0.2** — Source tree: `merge: 1`; commit as expected.

- Commit: `05d24b605284998b81201f936c7e99d7645ae28e 2026-10-07T12:12:45+02:00 Merge dse-to-cc5-s12b-preflight into dse-to-cc5-integration (TLS ports with DSE 6 nodes, EC2_NAMING and INTERNODE_TLS warnings, product text fixes; no conflicts)`

**Step 0.3** — JDK 17: `/home/eolivelli/.sdkman/candidates/java/17.0.19-tem` → `openjdk version "17.0.19" 2026-04-21` — as expected.

**Step 0.4** — Build: `BUILD SUCCESSFUL`, `Total time: 2 minutes 40 seconds` — as expected.

**Step 0.5** — Tarball: the build produced **two** tarballs (`dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz` and `db-all-5.0.7.0-SNAPSHOT-bin.tar.gz`). Following project-owner guidance, `dse-db-*` was used. `grep -c 'tools/bin/dsepreflight$'` = 1 (as expected). Both sha256 lines match:

```
c21d9df514520c7d6cd4bf66f7e330ece4ceccc6f1aa3e459d370332278077eb  dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz
c21d9df514520c7d6cd4bf66f7e330ece4ceccc6f1aa3e459d370332278077eb  artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz
```

**Summary for section 0:**
- HCD 2.0 commit: `05d24b605284998b81201f936c7e99d7645ae28e` (2026-10-07T12:12:45+02:00)
- sha256: `c21d9df514520c7d6cd4bf66f7e330ece4ceccc6f1aa3e459d370332278077eb`

---

## Section 1 — Fresh DSE 6.9.26 cluster

Steps run: 2026-10-07 (UTC).

**Step 1.1** — `MEMORY OK` (available 25594 MB, swap 0 MB). `e2e.sh` ended with `SUCCESS — DSE 6.9.26 deployed.`; all recaps `failed=0` — as expected.

**Step 1.2** — `MEMORY OK` with VMs running (available 10990 MB, swap 74 MB). All three playbooks `failed=0`. m1-prepare reported `internode_compression all` and `NodeSync: The NodeSync service is not running` on every node — as expected. verify passed `Assert every counter holds the expected value` — as expected.

NodeSync turned off by the m1-prepare run at approximately 2026-10-07 17:11 UTC (runbook §1 item 3).

**Step 1.3** — python3: `/usr/bin/python3` on each of nodes 1, 2, 3 — as expected.

---

## Section 2 — NodeSync: every user table, and DSE's own tables, with a DSE restart

Steps run: 2026-10-07 (UTC).

**Step 2.1** — `MEMORY OK` (available 10851 MB, swap 72 MB) — as expected.

**Step 2.2** — Schema before: `(66 rows)`, `(1 rows)`, `(15 rows)` — as expected. Every table had `'enabled': 'true'` in `nodesync` (report and continue: as expected).

**Step 2.3** — User tables: nine rows each `{'enabled': 'false'}` — as expected. View `wide_by_v` nodesync: `null` — **(reported and continued)**.

**Step 2.4** — DSE's own tables: two `Unauthorized` errors for `system_traces` (lines 30–31 of the input: the `gc_grace_seconds = 864000` ALTERs for `system_traces.events` and `system_traces.sessions`). Message: `Operation not allowed on distributed system keyspace system_traces`. The nodesync ALTERs for those two tables were accepted (no error). All other 23 nodesync ALTERs and 3 gc_grace ALTERs were accepted without error.

**Step 2.5** — Same three row counts — as expected.

**Step 2.6** — Rolling restart: `failed=0` in all recaps; all three nodes `UN` — as expected.

**Step 2.7** — `SAME` from both node 1 and node 3 — DSE kept all changes across the restart.

### DSE's own tables — step 4 results

| Keyspace | Table | ALTER accepted | nodesync before | nodesync after ALTER | nodesync after restart | gc_grace before | gc_grace after ALTER | gc_grace after restart |
|---|---|---|---|---|---|---|---|---|
| system_auth | role_members | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 7776000 | 7776000 | 7776000 |
| system_auth | role_permissions | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 7776000 | 7776000 | 7776000 |
| system_auth | roles | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 7776000 | 7776000 | 7776000 |
| system_distributed | backup_task_state | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 864000 | 864000 | 864000 |
| system_distributed | backups | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 864000 | 864000 | 864000 |
| system_distributed | nodesync_status | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 864000 | 864000 | 864000 |
| system_distributed | nodesync_user_validations | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 864000 | 864000 | 864000 |
| system_distributed | parent_repair_history | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 864000 | 864000 | 864000 |
| system_distributed | repair_history | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 864000 | 864000 | 864000 |
| system_distributed | restore_task_state | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 864000 | 864000 | 864000 |
| system_distributed | view_build_status | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 864000 | 864000 | 864000 |
| system_traces | events | yes (nodesync only) | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 0 | 0 (gc_grace ALTER rejected: Unauthorized) | 0 |
| system_traces | sessions | yes (nodesync only) | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 0 | 0 (gc_grace ALTER rejected: Unauthorized) | 0 |
| system_backups | backup_configurations | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 864000 | 864000 | 864000 |
| system_backups | backup_stores | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 864000 | 864000 | 864000 |
| dse_system | encrypted_keys | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 7776000 | 7776000 | 7776000 |
| dse_leases | leases | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 1209600 | 1209600 | 1209600 |
| dse_leases | logs | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 1209600 | 1209600 | 1209600 |
| dse_insights | insights_config | yes | `{'deadline_target_sec': '1200', 'enabled': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 0 | 864000 | 864000 |
| dse_insights | tokens | yes | `{'deadline_target_sec': '1200', 'enabled': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 0 | 864000 | 864000 |
| dse_perf | node_slow_log | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 60 | 864000 | 864000 |
| dse_security | digest_tokens | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 7776000 | 7776000 | 7776000 |
| dse_security | role_options | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 7776000 | 7776000 | 7776000 |
| dse_security | spark_security | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 7776000 | 7776000 | 7776000 |
| solr_admin | solr_resources | yes | `{'enabled': 'true', 'incremental': 'true'}` | `{'enabled': 'false'}` | `{'enabled': 'false'}` | 7776000 | 7776000 | 7776000 |

**View `wide_by_v` nodesync (step 3):** `null` (no nodesync map set on the view).

**Conclusion:** DSE accepted all 25 nodesync ALTERs and kept them across the restart. The two `gc_grace_seconds` ALTERs on `system_traces` were rejected with `Unauthorized: Operation not allowed on distributed system keyspace system_traces`. The three `gc_grace_seconds` ALTERs on `dse_insights.insights_config`, `dse_insights.tokens`, and `dse_perf.node_slow_log` were accepted and kept.

---

## Section 3 — Preflight with the new build, and the full repair

Steps run: 2026-10-07 (UTC).

**Step 3.1** — `MEMORY OK` (available 10992 MB, swap 67 MB) — as expected.

**Step 3.2** — JDK 17 and tool: `/usr/lib/jvm/jre-17-openjdk` and `/tmp/hcd/tools/bin/dsepreflight` printed for each of nodes 1, 2, 3 — as expected.

**Step 3.3** — Preflight on each node:
- Node 1: `Result: READY`, `exit=0`, warnings `AUTH_CONFIG_CHANGE` and `PROXY_GRANT` — as expected.
- Node 2: `Result: READY`, `exit=0`, warnings `AUTH_CONFIG_CHANGE` and `PROXY_GRANT` — as expected.
- Node 3: `Result: READY`, `exit=0`, warnings `AUTH_CONFIG_CHANGE` and `PROXY_GRANT` — as expected.

**Step 3.4** — Aggregate: `Result: READY`, `exit=0` — as expected. Schema version from all three nodes: `b8e0da61-f6c4-3949-a3d2-8fd357a09ca6` (three identical lines).

**Step 3.5** — Full repair: repair start time `2026-10-07 17:23:41 UTC`. All six repair files (three `-pr`, three `-sd`) show `Repair command #N finished` lines for each keyspace and `exit=0` — as expected.

**Step 3.6** — Skip lines and repair history:

The `skip-lines.txt` file contains skip entries only from the section 2 rolling restart (timestamp 17:07 UTC, before the nodesync flag was turned off). The section 3 repair (17:23 UTC) produced no skip lines at all — all tables ran. No table of `lab` in any skip line — as expected.

Repair history rows after repair-start (`2026-10-07 17:23:41`): three rows for `lab`, each listing all nine tables plus `wide_by_v` in `columnfamily_names` — as expected (gate passed).

Keyspaces repaired after repair-start (from `parent_repair_history`): `system_auth`, `dse_system`, `dse_leases`, `solr_admin`, `dse_insights`, `system_backups`, `lab`, `dse_perf`, `system_traces`, `dse_security`, `system_distributed` — all DSE tables whose nodesync flag was turned off in section 2 were repaired **(report and continue)**.

No keyspace was skipped in the section 3 repair.

---

## Section 4 — Node 3 upgraded; one hour of schema pulls

Steps run: 2026-10-07 (UTC).

**Step 4.1** — `MEMORY OK` (available 10994 MB, swap 52 MB) — as expected.

**Step 4.2** — Canary: `failed=0`, `RESULT: GREEN` — as expected.

**Step 4.3** — Batches on node 3: `(0 rows)` — as expected.

**Step 4.4** — Upgrade node 3: `failed=0`, `Upgraded 1 node(s): ['dse-node-3.lab']`; both `RESULT: GREEN` lines — as expected.

**Step 4.5** — P7/P9 and log levels:
- `compatstatus` grep: `Internode compatibility mode : DSE_6`, `192.168.57.11:7000 … 11 (pre-4.0 dialect)`, `192.168.57.12:7000 … 11 (pre-4.0 dialect)`, `SAI version pinned : ca, derived from DSE 6.9 (…)` — 4 lines as expected.
- `describecluster` on node 1: shows two schema versions — `b8e0da61-f6c4-3949-a3d2-8fd357a09ca6` for nodes 11 and 12 (the pre-upgrade schema from step 3.4) and `fc258416-10da-383c-9dcf-67ff1e981a53` for node 13 (upgraded) — as expected.
- Log levels nodes 1 and 2: `org.apache.cassandra DEBUG` on each — as expected.

**Step 4.6** — Soak start: `2026-10-07 17:29:52 UTC`. `compatstatus` starts with `Internode compatibility mode : DSE_6` — as expected.

**Step 4.7** — Waited 60 minutes (17:29:52 to 18:30:20 UTC).

**Step 4.8** — Soak end: `2026-10-07 18:30:20 UTC`. `compatstatus` starts with `Internode compatibility mode : DSE_6`; `MEMORY OK` (available 11513 MB, swap 47 MB) — as expected.

**Step 4.9** — Script line count: `31` — as expected.

**Step 4.10** — Schema pull counts **(report and continue)**:

Node 1 — whole log:

| Count | Date | Hour | Peer | Reason |
|---|---|---|---|---|
| 3 | 2026-10-07 | 17h | /192.168.57.12 | endpoint alive |
| 3 | 2026-10-07 | 17h | /192.168.57.12 | endpoint joined |
| 62 | 2026-10-07 | 17h | /192.168.57.12 | gossip schema version change |
| 4 | 2026-10-07 | 17h | /192.168.57.13 | endpoint alive |
| 4 | 2026-10-07 | 17h | /192.168.57.13 | endpoint joined |
| 62 | 2026-10-07 | 17h | /192.168.57.13 | gossip schema version change |

Node 1 — other lines (whole log):

| Text | Hour | Count |
|---|---|---|
| Immediately submitting migration task for | 17h | (none) |
| Not pulling schema from | 17h | 133 |
| Scheduling schema pull request from | 17h | 5 |
| Pulling schema from endpoint | 17h | 4 |
| Cancelling pull request to | 17h | 1 |
| Can't send schema pull request | 17h | (none) |

Node 2 — whole log:

| Count | Date | Hour | Peer | Reason |
|---|---|---|---|---|
| 3 | 2026-10-07 | 17h | /192.168.57.11 | endpoint alive |
| 3 | 2026-10-07 | 17h | /192.168.57.11 | endpoint joined |
| 55 | 2026-10-07 | 17h | /192.168.57.11 | gossip schema version change |
| 4 | 2026-10-07 | 17h | /192.168.57.13 | endpoint alive |
| 4 | 2026-10-07 | 17h | /192.168.57.13 | endpoint joined |
| 60 | 2026-10-07 | 17h | /192.168.57.13 | gossip schema version change |

Node 2 — other lines (whole log):

| Text | Hour | Count |
|---|---|---|
| Immediately submitting migration task for | 17h | 3 |
| Not pulling schema from | 17h | 106 |
| Scheduling schema pull request from | 17h | 20 |
| Pulling schema from endpoint | 17h | 4 |
| Cancelling pull request to | 17h | 14 |
| Can't send schema pull request | 17h | 5 |

Soak hour (17:29:52 to 18:30:20 UTC): both nodes 1 and 2 show zero counts under every heading — no schema pulls during the soak.

Node 3 `schema pull (answered with no schema)` count: 6 at soak start (`06-compatstatus-start.txt`), 6 at soak end (`07-compatstatus-end.txt`).

**Step 4.11** — Canary: `totals: write_failures=0, read_failures=0, wrong_reads=0`; `RESULT: RED: coordinator dse-node-3.lab was unavailable 1 time(s)` — allowed RED reason, as expected.

---

## Section 5 — Nodes 1 and 2; DSE restart; flag drop; F3

Steps run: 2026-10-07 (UTC).

**Step 5.1** — `MEMORY OK` (available 11547 MB, swap 47 MB) — as expected.

**Step 5.2** — Batches on node 1: `(0 rows)`. Upgrade node 1: `failed=0`, `Upgraded 1 node(s): ['dse-node-1.lab']`; both `RESULT: GREEN` — as expected.

**Step 5.3** — Restart time: `2026-10-07 18:35:26 UTC`. `restart command exit=0` — as expected.

UN poll from `04-un-poll.txt`:
- 18:36:14 — node1-sees=DN, node3-sees=DN (first time node 2 not UN, from both upgraded nodes)
- 18:36:24 — node2-sees=UN (node 2 sees itself UN first, 58 s after restart)
- 18:36:45 — node1-sees=UN, node3-sees=UN, node2-sees=UN (all three UN, 79 s after restart; 1 min 19 s)
Last line: `node1-sees=UN node3-sees=UN node2-sees=UN` — as expected.

**Step 5.4** — All three status files show `:3` UN; `Unable to gossip` count = 0; canary totals `write_failures=0, read_failures=0, wrong_reads=0`; `RESULT: RED` with only coordinator unavailable reasons — as expected. `marked last-gate` with `WARNING: mark last-gate saved over a red report` — as expected.

**Step 5.5** — Node 2 log levels: `org.apache.cassandra DEBUG` — already at DEBUG after restart, no set needed.

Node 2 schema pulls (whole log):

| Count | Date | Hour | Peer | Reason |
|---|---|---|---|---|
| 3 | 2026-10-07 | 17h | /192.168.57.11 | endpoint alive |
| 3 | 2026-10-07 | 17h | /192.168.57.11 | endpoint joined |
| 55 | 2026-10-07 | 17h | /192.168.57.11 | gossip schema version change |
| 4 | 2026-10-07 | 17h | /192.168.57.13 | endpoint alive |
| 4 | 2026-10-07 | 17h | /192.168.57.13 | endpoint joined |
| 60 | 2026-10-07 | 17h | /192.168.57.13 | gossip schema version change |
| 2 | 2026-10-07 | 18h | /192.168.57.11 | endpoint alive |
| 2 | 2026-10-07 | 18h | /192.168.57.11 | endpoint joined |
| 2 | 2026-10-07 | 18h | /192.168.57.11 | gossip schema version change |
| 1 | 2026-10-07 | 18h | /192.168.57.13 | endpoint alive |
| 1 | 2026-10-07 | 18h | /192.168.57.13 | endpoint joined |
| 1 | 2026-10-07 | 18h | /192.168.57.13 | gossip schema version change |

Node 2 other lines (whole log):

| Text | Hour | Count |
|---|---|---|
| Immediately submitting migration task for | 17h | 3 |
| Not pulling schema from | 17h | 106 |
| Scheduling schema pull request from | 17h | 20 |
| Pulling schema from endpoint | 17h | 4 |
| Cancelling pull request to | 17h | 14 |
| Can't send schema pull request | 17h | 5 |
| Not pulling schema from | 18h | 6 |
| Scheduling schema pull request from | 18h | 3 |
| Pulling schema from endpoint | 18h | 3 |

**Step 5.6** — Batches on node 2: `(0 rows)`. Upgrade node 2: `failed=0`, `Upgraded 1 node(s): ['dse-node-2.lab']`; both `RESULT: GREEN` — as expected.

**Step 5.7** — Flag drop: `failed=0`; three `ready for the flag drop` lines; `Set internode_compatibility_mode NONE` on each node; `resource-role-permissions-index.txt` has no FAIL line (`RESULT: 3 passed, 0 failure(s)`); `RESULT: GREEN` in `canary-dc-preflight.txt`, all three `canary-after-none-*.txt` files and `canary-final.txt`; `grep -c` = 3 — as expected.

**Step 5.8** — F3: all three repair files `exit=0`, no error lines — as expected.

**Step 5.9** — Gate: verify passed; final canary `totals: write_failures=0, read_failures=0, wrong_reads=0` since the run start — gate passed; refused count = 0 **(report and continue)**; m1-logs `failed=0`.

Refused requests (step 9, from `16b-refused-events.txt`): **0 coordinator_refused events**. The 7 `coordinator_unavailable` events were all `coordinator_down` kind (node went down during upgrade/drain/flag-drop switches), not refused requests.

**Step 5.10** — Canary stopped: `failed=0` — as expected.

---

## Section 6 — Source questions (NodeSync and repair)

### Q6.1 — The flag on new tables in DSE 6.8

| Question | Answer | file:line |
|---|---|---|
| In 6.8.66, does a table created without a `nodesync` option get `'enabled': 'true'`? (yes / no / depends: on what) | yes | `6.8.66:dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:79` (method `defaultForNewTables` returns `true` when the system property `dse.nodesync.disable_on_new_tables` is false, which is its default); `6.8.66:dse-db/src/java/org/apache/cassandra/cql3/statements/schema/CreateTableStatement.java:212` (the call to `applyNewTableDefaults`) |
| The same for a materialized view in 6.8.66 | no — a view does not get `'enabled': 'true'` by default | `6.8.66:dse-db/src/java/org/apache/cassandra/cql3/statements/schema/CreateViewStatement.java` — `applyNewTableDefaults` is not called anywhere in that file |
| The same for a table in 6.8.65 (the release of our lab) | yes — same code | `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:79`; `bdp-6.8.65/dse-db/src/java/org/apache/cassandra/cql3/statements/schema/CreateTableStatement.java:212` |
| The same for a table in 6.9.26 (the lab saw yes) | yes — same code | `bdp/dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:79`; `bdp/dse-db/src/java/org/apache/cassandra/cql3/statements/schema/CreateTableStatement.java:212` |

### Q6.2 — A NodeSync user validation instead of a repair

| Question | Answer | file:line |
|---|---|---|
| What a user validation does with a difference it finds between replicas: writes the missing data to the replica that lacks it, or only records it | writes the missing data — differences are repaired by the read-repair mechanism | `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/Validator.java:74` ("it repairs any found inconsistencies which, in practice, is done automatically by the read-repair mechanism") |
| Does it run while the NodeSync service is not running? | no — it throws `NodeSyncNotRunningException` | `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncService.java:718` |
| Does it run on a table whose `nodesync` flag is `'enabled': 'false'`? | yes — it runs on any table regardless of the flag | `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/UserValidationProposer.java:50` ("it doesn't check if the table has NodeSync enabled or not; it runs on any table irrespective of that setting") |
| Where its result is recorded (keyspace, table, columns) | `system_distributed.nodesync_user_validations`; columns: `id`, `keyspace_name`, `table_name`, `node`, `status`, `incremental`, `validated_ranges`, `started_at`, `ended_at`, `segments_to_validate`, `segments_validated`, `outcomes`, `metrics` | `bdp/dse-db/src/java/org/apache/cassandra/repair/SystemDistributedKeyspace.java:248-266` (table definition); `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/UserValidationProposer.java:186` (write call) |

### Q6.3 — Whether NodeSync was keeping up

| Question | Answer | file:line |
|---|---|---|
| The table and columns where NodeSync records, per table and range, when it last validated it successfully | `system_distributed.nodesync_status`; columns `last_successful_validation` and `last_unsuccessful_validation` (keyed by `keyspace_name`, `table_name`, `range_group`, `start_token`, `end_token`) | `bdp/dse-db/src/java/org/apache/cassandra/repair/SystemDistributedKeyspace.java:220-234` |
| The command an operator runs to see, per table, how long ago every range was last validated (name the command; no output needed) | UNANSWERED — looked in `bdp/dse-db/src/java/com/datastax/bdp/db/tools/nodesync/` (lists `SubmitValidation`, `ListValidations`, `EnableNodeSync`, `DisableNodeSync`, `Toggle`, `TracingStatus`, `ShowTracing`, `EnableTracing`, `DisableTracing`, `CancelValidation`) and `bdp/dse-db/src/java/org/apache/cassandra/tools/nodetool/nodesync/` (lists `Status`, `Enable`, `Disable`, `GetRate`, `SetRate`, `RateSimulatorCmd`); no command that shows per-table or per-range last-validated time was found | |
| The setting or option that holds NodeSync's target time per table (`deadline_target_sec`?), and its default | the per-table option `deadline_target_sec`; default is `max(gc_grace_seconds, 4 days)` | `bdp/dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:82` (`MIN_DEFAULT_DEADLINE_TARGET_SEC` = 4 days) and `:103` ("null if unset, in which case it defaults to max(gc_grace, 4 days)") |

### Q6.4 — The consistency level of the repair history

| Question | Answer | file:line |
|---|---|---|
| The consistency level DSE writes `system_distributed.parent_repair_history` with | `ONE` | `bdp/dse-db/src/java/org/apache/cassandra/repair/SystemDistributedKeyspace.java:602` (all writes go through `processSilentBlocking`, which calls `QueryProcessor.process` with `ConsistencyLevel.ONE`) |
| The consistency level DSE writes `system_distributed.repair_history` with | `ONE` | `bdp/dse-db/src/java/org/apache/cassandra/repair/SystemDistributedKeyspace.java:602` (same `processSilentBlocking` path, called from `startRepairs` at line 511, `successfulRepairJob` at line 530, and `failedRepairJob` at line 544) |

---

## Section 7 — Internode TLS

**Lab commit:** step 0 printed `8009c3b` (see note below on the first attempt).

**Note on DSE nodes `enable_legacy_ssl_storage_port`:** per the update of 2026-10-08, DSE 6.9.26 ships `enable_legacy_ssl_storage_port: false` in its own `cassandra.yaml`. All Report lines from DSE nodes show `enable_legacy_ssl_storage_port false` (not `unset`) throughout section 7 — **(reported and continued)** as the update specifies.

### Sub-run c1 (`all`, the runbook's configuration)

**Note on first build attempt (lab d8c6531):** the first e2e run (step 2) failed with `failed=1` on all three DSE nodes. The assertion that failed (from `roles/dse/tasks/config.yml:61`):
```
"assertion": "(rendered.server_encryption_options.enable_legacy_ssl_storage_port | default('') | string | lower) == (dse_enable_legacy_ssl_storage_port | string | lower)"
"evaluated_to": false
"msg": "The rendered /opt/dse/resources/cassandra/conf/cassandra.yaml did not come out with the intended TLS configuration."
```
PLAY RECAP from that run:
```
dse-node-1.lab : ok=65  changed=19  unreachable=0  failed=1  skipped=12
dse-node-2.lab : ok=51  changed=19  unreachable=0  failed=1  skipped=11
dse-node-3.lab : ok=51  changed=19  unreachable=0  failed=1  skipped=11
tools-node-1.lab : ok=5  changed=2  unreachable=0  failed=0  skipped=5
```
The file is saved as `03-e2e-failed-d8c6531.txt`. Per project-owner guidance (2026-10-08), this was a lab bug: `d8c6531` expected `enable_legacy_ssl_storage_port` to be absent when `LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT` was unset, but DSE 6.9.26's own file already has the key set to `false`. Sub-run c1 was restarted from step 0 using lab commit `8009c3b`.

**Step 7.0** — Lab commit: `8009c3b` (second attempt); `unset unset unset unset` — as expected.

**Step 7.1** — `destroy.sh` ended without error; `MEMORY OK` (available 21095 MB, swap 0 MB) — as expected.

**Step 7.2** — e2e: `SUCCESS — DSE 6.9.26 deployed.` followed by `Internode encryption: all; enable_legacy_ssl_storage_port: unset`; all recaps `failed=0` — as expected.
Memory with VMs running: `MEMORY LOW: stop` (available 7415-7419 MB, swap 1757 MB) — swap rule waived by project owner. dataset, m1-prepare, verify: all `failed=0`; m1-prepare reported `internode_compression all` and `NodeSync: The NodeSync service is not running`; verify passed `Assert every counter holds the expected value` — as expected.

**Step 7.3** — `internode-tls-check.yml` (c0): `failed=0`. DSE nodes' Report lines:
- `dse-node-1.lab (dse 6.9.26): internode_encryption all, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN` — `false` in place of `unset` **(reported and continued)**
- `dse-node-2.lab (dse 6.9.26): internode_encryption all, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN` — same **(reported and continued)**
- `dse-node-3.lab (dse 6.9.26): internode_encryption all, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN` — same **(reported and continued)**

**Step 7.4** — Preflight on node 3: `Result: READY`, `exit=0`. Warnings: `AUTH_CONFIG_CHANGE`, `PROXY_GRANT`, `INTERNODE_TLS`. The `INTERNODE_TLS` text (pasted whole):

> DSE's cassandra.yaml sets internode_encryption: all (server_encryption_options): internode TLS between DSE and HCD 2.0 is not validated in the lab in this version (runbook section 0)
>     What to do: carry the keys DSE sets in server_encryption_options into the cassandra.yaml of HCD 2.0 under the names it accepts (internode_encryption: all, optional, require_client_auth, require_endpoint_verification, keystore, keystore_password, truststore, truststore_password, store_type, protocol, accepted_protocols, cipher_suites, algorithm); leave out keystore_type, truststore_type, which HCD 2.0 does not have and refuses to start on (HCD 2.0 has one store_type for both stores: set store_type: PKCS12); carry ssl_storage_port: 7001; leave legacy_ssl_storage_port_enabled false and do not carry enable_legacy_ssl_storage_port, its old name; change nothing on DSE (its enable_legacy_ssl_storage_port, false, may stay): in DSE_6 mode HCD 2.0 listens with TLS on ssl_storage_port for the DSE nodes and dials each one on the port its release listens on (runbook section 3b, step 3)

All expected keys present including `(its enable_legacy_ssl_storage_port, false, may stay)` — as expected (update note). JDK: `/usr/lib/jvm/jre-17-openjdk`; tool: `/tmp/hcd/tools/bin/dsepreflight` — as expected.

**Step 7.5** — Canary: `failed=0`, `RESULT: GREEN`. Upgrade node 3: `failed=0`, `Upgraded 1 node(s): ['dse-node-3.lab']`; both canary gates `RESULT: GREEN`. Carried line: `dse-node-3.lab: storage_port 7000, ssl_storage_port 7001, internode_encryption all, server_encryption_options keys carried: keystore, keystore_password, require_client_auth, require_endpoint_verification, store_type, truststore, truststore_password (passwords not shown), DSE's enable_legacy_ssl_storage_port false not carried, legacy_ssl_storage_port_enabled false` — as expected (`false` in place of `unset` per update note).

**Step 7.6** — c1 evidence:
- Check: `failed=0`. Node 3 Report: `dse-node-3.lab (cc5): internode_encryption all, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000` — as expected. DSE nodes (c1): `enable_legacy_ssl_storage_port false` **(reported and continued)**.
- INFO line: `DSE 6 compatibility mode: also listening for TLS-only internode connections on /192.168.57.13:7001 (ssl_storage_port) although legacy_ssl_storage_port_enabled is false, because DSE 6 nodes connect to this node on ssl_storage_port whenever internode_encryption (all) encrypts the connection` — as expected.
- `compatstatus`: `192.168.57.11:7000   11  (pre-4.0 dialect)` and `192.168.57.12:7000   11  (pre-4.0 dialect)` — as expected.
- Canary: `totals: write_failures=0, read_failures=0, wrong_reads=0`; `RESULT: RED: coordinator dse-node-3.lab was unavailable 1 time(s)` — allowed RED reason.
- Connection errors on node 3 since its start: **0** **(reported and continued)**.

### Sub-run c2 (DSE's `enable_legacy_ssl_storage_port: false` written, ours `true`)

**Step 7.7** — Memory: `MEMORY LOW: stop` (available 8440 MB, swap 3589 MB) — swap rule waived by project owner. `internode-tls-apply.yml` (`LAB_INTERNODE_ENCRYPTION=all LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=false LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED=true`): `failed=0`. Report lines:
- `dse-node-1.lab (dse): internode_encryption all, enable_legacy_ssl_storage_port false, unchanged, not restarted; sees every node UN` — nodes 1 and 2 already had `false`, not restarted.
- `dse-node-2.lab (dse): internode_encryption all, enable_legacy_ssl_storage_port false, unchanged, not restarted; sees every node UN`
- `dse-node-3.lab (cc5): legacy_ssl_storage_port_enabled true, restarted (settings changed); sees every node UN`

As expected (nodes already at `false` report `unchanged, not restarted`; node 3 restarted).

c2 evidence:
- Check: `failed=0`. Node 3: `dse-node-3.lab (cc5): internode_encryption all, legacy_ssl_storage_port_enabled true, listening on [7000, 7001], sees 3 node(s) UN, INFO line absent (not expected), connected from 192.168.57.11 192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000` — as expected. DSE nodes: `enable_legacy_ssl_storage_port false, listening on [7000]` **(reported and continued)**.
- `compatstatus`: `192.168.57.11:7000   11  (pre-4.0 dialect)` and `192.168.57.12:7000   11  (pre-4.0 dialect)` — as expected.
- Canary: `totals: write_failures=0, read_failures=0, wrong_reads=0`; `RESULT: RED: coordinator dse-node-3.lab was unavailable 2 time(s)` — allowed RED reason (two restarts).
- Connection errors on node 3 since its start: **0** **(reported and continued)**.

### Sub-run c3 (both `enable_legacy_ssl_storage_port: true`)

**Step 7.8** — Memory: `MEMORY LOW: stop` (available 8369 MB, swap 3573 MB) — swap rule waived. `internode-tls-apply.yml` (`LAB_INTERNODE_ENCRYPTION=all LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED=true`): `failed=0`. Report lines:
- `dse-node-1.lab (dse): internode_encryption all, enable_legacy_ssl_storage_port true, restarted (settings changed); sees every node UN`
- `dse-node-2.lab (dse): internode_encryption all, enable_legacy_ssl_storage_port true, restarted (settings changed); sees every node UN`
- `dse-node-3.lab (cc5): legacy_ssl_storage_port_enabled true, unchanged, not restarted; sees every node UN`

As expected.

c3 evidence:
- Check: `failed=0`. Node 3: `dse-node-3.lab (cc5): internode_encryption all, legacy_ssl_storage_port_enabled true, listening on [7000, 7001], sees 3 node(s) UN, INFO line absent (not expected), connected from 192.168.57.11 192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000` — as expected (same as c2, node 3 not restarted). DSE nodes: `enable_legacy_ssl_storage_port true, listening on [7000, 7001]` **(reported and continued)**.
- `compatstatus`: `192.168.57.11:7000   11  (pre-4.0 dialect)` and `192.168.57.12:7000   11  (pre-4.0 dialect)` — as expected.
- Canary: `totals: write_failures=0, read_failures=0, wrong_reads=0`; RED only with allowed reasons.
- Connection errors on node 3 (counted from its c2 restart): **6** **(reported and continued)**.

**Step 7.9** — verify `failed=0`, passes `Assert every counter holds the expected value`; m1-logs `failed=0`; canary-stop `failed=0`, `write_failures=0, read_failures=0, wrong_reads=0` — as expected.

### Sub-run rack (`internode_encryption: rack`, then a rollback)

**Step 7.10** — Lab: `8009c3b` ✓. `destroy.sh` ended without error. Memory: available 22540 MB (≥ 16384), swap not checked. e2e: `SUCCESS — DSE 6.9.26 deployed.` followed by `Internode encryption: rack; enable_legacy_ssl_storage_port: unset`; all recaps `failed=0` — as expected.
Memory with VMs: available 8588 MB (≥ 2048), swap not checked. dataset, m1-prepare, verify: all `failed=0`; m1-prepare reported `internode_compression all` and `NodeSync: The NodeSync service is not running`; verify passed — as expected.
TLS check (c0): `failed=0`; all three DSE nodes `internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000]` — `false` in place of `unset` **(reported and continued)**.

**Step 7.11** — Canary: `failed=0`, `RESULT: GREEN`. Upgrade node 3: `failed=0`, `Upgraded 1 node(s): ['dse-node-3.lab']`; both canary gates `RESULT: GREEN`. Carried line: `dse-node-3.lab: storage_port 7000, ssl_storage_port 7001, internode_encryption rack, server_encryption_options keys carried: keystore, keystore_password, require_client_auth, require_endpoint_verification, store_type, truststore, truststore_password (passwords not shown), DSE's enable_legacy_ssl_storage_port false not carried, legacy_ssl_storage_port_enabled false` — as expected.

**Step 7.12** — rack evidence:
- Check: `failed=0`. Node 3: `dse-node-3.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000` — as expected. DSE nodes: `enable_legacy_ssl_storage_port false` **(reported and continued)**.
- INFO line: `DSE 6 compatibility mode: also listening for TLS-only internode connections on /192.168.57.13:7001 (ssl_storage_port) although legacy_ssl_storage_port_enabled is false, because DSE 6 nodes connect to this node on ssl_storage_port whenever internode_encryption (rack) encrypts the connection` — as expected.
- `require_client_auth` WARN count: **4** **(reported and continued)**.
- `compatstatus`: `192.168.57.11:7000   11  (pre-4.0 dialect)` and `192.168.57.12:7000   11  (pre-4.0 dialect)` — as expected.
- verify: `failed=0` ✓.
- Connection errors on node 3 since its start: **0** **(reported and continued)**.

**Step 7.13** — Canary: `totals: write_failures=0, read_failures=0, wrong_reads=0`; `RESULT: RED: coordinator dse-node-3.lab was unavailable 1 time(s)` — allowed RED reason. m1-logs: `failed=0` — as expected.

**Step 7.14** — Rollback: start time `2026-10-08 08:09:58 UTC`; `rollback-node.yml` ended `failed=0`.

UN poll (`49b-un-poll.txt`): ran all 120 iterations (08:11:51–08:46:30 UTC, ~35 minutes). Last line: `08:46:30 node1-sees=DN node2-sees=DN node3-sees=UN` — not `UNUNUN`. Logs saved. See guidance paragraph below.

#### Step 14 guidance (G1-G4)

**G1** (evidence, read-only, ~09:39 UTC): nodes 1 and 2 had no active connections to node 3. Node 3 was listening only on port 7000 (not 7001). Gossip on both nodes 1 and 2 showed node 3's STATUS as `hibernate,true`. Logs for nodes 1 and 2 showed continuous `Creating SSL handler for 192.168.57.13:7001` lines (last 40 lines, all from ~09:39 UTC). The DSE nodes were retrying 7001 (the former HCD 2.0 ssl_storage_port) but the restored DSE does not listen there. Evidence committed as `A44: rack rollback evidence (guidance)`.

**G2** (restart DSE on node 1, 09:40:04 UTC): `restart exit=0`. Last 5 lines of `49g-poll-after-n1-restart.txt`:
```
09:40:47 node1-sees= node2-sees=DN
09:41:04 node1-sees=DN node2-sees=DN
09:41:21 node1-sees=UN node2-sees=DN
```
Node 1 first saw node 3 `UN` at 09:41:21 — about 1 min 17 s after the restart. node2-sees remained DN.

**G3** (restart DSE on node 2, 09:41:29 UTC): `restart exit=0`. Last 5 lines of `49i-poll-after-n2-restart.txt`:
```
09:42:15 node1-sees=UN node2-sees= node3-sees=UN
09:42:33 node1-sees=UN node2-sees=UN node3-sees=UN
```
Last line `node1-sees=UN node2-sees=UN node3-sees=UN` at 09:42:33 — about 1 min 4 s after the restart. All three UN — as expected.

**G4** (step 14 third block):
- TLS check (rollback): `failed=0`. All three nodes `dse-node-N.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN` — as expected.
- WARN/ERROR lines on nodes 1 and 2 naming node 3 after rollback start (08:09:58 UTC): node 1 had **2** WARN lines (NodeSync cancellation warnings, timestamped 08:02 UTC — before the rollback); node 2 had **0** lines **(reported and continued)**.
- verify: `failed=0` ✓.
- Canary report: `totals: write_failures=32948, read_failures=32948, wrong_reads=0`; `RESULT: RED: write_failures=32948; read_failures=32948; coordinator dse-node-1.lab was unavailable 1 time(s); coordinator dse-node-2.lab was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 2 time(s)`. The 32948 write and read failures accumulated during the ~35-minute window when nodes 1 and 2 could not reach the rolled-back node 3 and through the G2/G3 restarts. Accepted as the documented result of this finding (owner decision).
- m1-logs: `failed=0` ✓.
- canary-stop: `failed=0`; same failure totals.

### Sub-run dc (`internode_encryption: dc` in one data center)

**Step 7.15** — Lab: `8009c3b` ✓. `destroy.sh` ended without error. Memory: available 19350 MB (≥ 16384) — `MEMORY OK`. e2e: `SUCCESS — DSE 6.9.26 deployed.` followed by `Internode encryption: dc; enable_legacy_ssl_storage_port: unset`; all recaps `failed=0` — as expected.
Memory with VMs: available 7729 MB (≥ 2048) — `MEMORY OK`. dataset, m1-prepare, verify: all `failed=0`; m1-prepare reported `internode_compression all` and `NodeSync: The NodeSync service is not running`; verify passed — as expected.
TLS check (c0): `failed=0`; all three DSE nodes `internode_encryption dc, enable_legacy_ssl_storage_port false, listening on [7000]` — `false` in place of `unset` **(reported and continued)**.

**Step 7.16** — Canary: `failed=0`, `RESULT: GREEN`. Upgrade node 3: `failed=0`, `Upgraded 1 node(s): ['dse-node-3.lab']`; both canary gates `RESULT: GREEN`. Carried line: `dse-node-3.lab: storage_port 7000, ssl_storage_port 7001, internode_encryption dc, server_encryption_options keys carried: keystore, keystore_password, require_client_auth, require_endpoint_verification, store_type, truststore, truststore_password (passwords not shown), DSE's enable_legacy_ssl_storage_port false not carried, legacy_ssl_storage_port_enabled false` — as expected.

**Step 7.17** — dc evidence:
- Check: `failed=0`. Node 3: `dse-node-3.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from  on 7001 and to 192.168.57.11:7000 192.168.57.12:7000` — empty list after `connected from` (no DSE node connected on 7001, no pair is encrypted in one dc) — as expected. DSE nodes: `enable_legacy_ssl_storage_port false` **(reported and continued)**.
- INFO line: `DSE 6 compatibility mode: also listening for TLS-only internode connections on /192.168.57.13:7001 (ssl_storage_port) although legacy_ssl_storage_port_enabled is false, because DSE 6 nodes connect to this node on ssl_storage_port whenever internode_encryption (dc) encrypts the connection` — as expected.
- `require_client_auth` WARN count: **4** **(reported and continued)**.
- `compatstatus`: `192.168.57.11:7000   11  (pre-4.0 dialect)` and `192.168.57.12:7000   11  (pre-4.0 dialect)` — as expected.
- verify: `failed=0` ✓.
- Connection errors on node 3 since its start: **0** **(reported and continued)**.

**Step 7.18** — Canary: `totals: write_failures=0, read_failures=0, wrong_reads=0`; `RESULT: RED: coordinator dse-node-3.lab was unavailable 1 time(s)` — allowed RED reason. m1-logs: `failed=0`. canary-stop: `failed=0`; same totals — as expected.

---

### Summary table

| Sub-run | Node 3 listening | DSE node listening | Node 3 connections | INFO line | Every node UN | Canary totals | Node 3 conn errors |
|---|---|---|---|---|---|---|---|
| c1 | [7000, 7001] | [7000] | from 11, 12 on 7001; to 11:7000, 12:7000 | present | yes | write=0, read=0, wrong=0 | 0 |
| c2 | [7000, 7001] | [7000] | from 11, 12 on 7001; to 11:7000, 12:7000 | absent | yes | write=0, read=0, wrong=0 | 0 |
| c3 | [7000, 7001] | [7000, 7001] | from 11, 12 on 7001; to 11:7000, 12:7000 | absent | yes | write=0, read=0, wrong=0 | 6 (from c2 restart) |
| rack | [7000, 7001] | [7000] | from 11, 12 on 7001; to 11:7000, 12:7000 | present | yes | write=0, read=0, wrong=0 | 0 |
| rack after rollback | [7000] | [7000] | n/a (node 3 runs DSE) | n/a | yes (after G2+G3) | write=32948, read=32948, wrong=0 (G4; owner decision) | n/a |
| dc | [7000, 7001] | [7000] | from  (none) on 7001; to 11:7000, 12:7000 | present | yes | write=0, read=0, wrong=0 | 0 |

`require_client_auth` WARN: rack = 4, dc = 4.
