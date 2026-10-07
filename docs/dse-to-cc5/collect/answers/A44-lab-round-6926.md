# Answers to Q44 — Lab round on DSE 6.9.26 with the stage 12b build

| | |
|---|---|
| Questionnaire | `Q44-lab-round-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, see section 1) |
| Secondary version | HCD 2.0 build from `dse-to-cc5-integration` at commit `05d24b605284998b81201f936c7e99d7645ae28e` (2026-10-07) |
| Comparison baseline | n/a (lab run) |
| Collector | bob |
| Date | 2026-10-07 |
| Completeness | sections 0-build, 1-fresh, 2-nodesync, 3-preflight answered so far |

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
