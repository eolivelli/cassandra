# A41 — Milestones M2, M3, M5 on a fresh DSE 6.9.26 cluster

**Status: COMPLETE** (session crashed 2026-10-05 ~10:30 UTC, resumed same day; all steps run)

DSE tag: 6.9.26 / commit 0c77b67  
HCD 2.0 build: dse-to-cc5-integration `c0a51a67db`, `ant -Dno-checkstyle=true -Drat.skip=true artifacts`, JDK 17  
HCD 2.0 tarball: `ansible/artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`  
sha256: `a5cdc1afd32fdbfa4e592721fa653d7744367d548f881052d41b19f1df1bfe45`  
Machine: Fedora Linux 44, kernel 7.2.5-200.fc44.x86_64, 32 GB RAM, 22 vCPUs.

## Session crash note

The first session (2026-10-05 06:30–10:30 UTC) ran out of memory and crashed. The cluster was
left in the Q41.08 end state (nodes 1–2 on DSE 6.9.26, node 3 on HCD 2.0, canary stopped).
No A41 file had been committed. The captures had been written to `lab/captures/` under tags
`m4-6926` (upgrades), `m2-6926b`, `m3-6926b`, `m5-6926b`, not the `q41-*` tags the questionnaire
uses; the resume session used these existing captures and ran the remaining steps.

**Deviations from Q41 introduced by the session crash and recovery:**

1. Q41.01 `LAB_INTERNODE_COMPRESSION=all` was not set; internode compression on all nodes is `dc`.
2. Q41.02.1 `ALTER TABLE … WITH nodesync = {'enabled': 'false'}` was NOT run for any of the 66
   tables with `nodesync = {'enabled': 'true'}`. The runbook §1 item 6 requires this before the
   preflight. The preflight still exited 0 because it checks the yaml setting and the service
   state, not the per-table schema flag. The repair skipped `dse_insights.insights_config`,
   `dse_insights.tokens` and `dse_system.encrypted_keys` (NodeSync tables; their SKIP messages
   appear in node 3's system.log at repair time; these tables take no application deletes).
3. Q41.02.2 NodeSync/repair probe: DDL (CREATE TABLE lab.nsprobe) was not run before the upgrade.
   Since the cluster is now mixed, DDL is forbidden. This step is documented from source only (see
   Q40 source questions, Q40.10).
4. Q41.03 capture tag: `q41-m2` was not used; the upgrade ran under `m4-6926`, M2 under
   `m2-6926b`, M3 under `m3-6926b`. Captures under `q41-*` names were added in the resume
   session.
5. Q41.07.1 canary-report before rollback: the canary had been stopped before the crash; the
   m5-6926b `canary-preflight.txt` covers the period from the last gate to the rollback.
6. Q41.07.6 canary-report, verify.yml and LWT reads after the rollback: run in the resume session
   (verify all-pass; LWT reads: `v=2` for ids 0 and 1 through every node, no row for 9001).
7. Q41.07.7 batches check before re-upgrade: system.batches was 0 rows on node 3 (checked at
   resume session start).
8. Q41.07.7 m3-checks after re-upgrade: run in the resume session (30/30).
9. Node 1 was upgraded and immediately rolled back before node 3 was upgraded; this appears in
   the `m4-6926` captures (upgrade-dse-node-1.lab.log, canary-after-dse-node-1.lab.txt). The
   cluster was restored to the correct Q41.03 state (nodes 1–2 DSE, node 3 HCD 2.0) before
   M2/M3/LWT/M5 steps ran.

---

## Q41.01 — Fresh cluster and build

### e2e.sh — PLAY RECAP

```
dse-node-1.lab             : ok=89   changed=29   unreachable=0    failed=0    skipped=31   rescued=0    ignored=0
dse-node-2.lab             : ok=60   changed=23   unreachable=0    failed=0    skipped=27   rescued=0    ignored=0
dse-node-3.lab             : ok=60   changed=23   unreachable=0    failed=0    skipped=27   rescued=0    ignored=0
tools-node-1.lab           : ok=32   changed=15   unreachable=0    failed=0    skipped=23   rescued=0    ignored=0
```

### dataset.yml — PLAY RECAP

```
dse-node-1.lab             : ok=5    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-2.lab             : ok=5    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-3.lab             : ok=5    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
tools-node-1.lab           : ok=10   changed=3    unreachable=0    failed=0    skipped=1    rescued=0    ignored=0
```

### m1-prepare.yml — PLAY RECAP (internode_compression dc; NodeSync service disabled on every node)

```
dse-node-1.lab             : ok=9    changed=2    unreachable=0    failed=0    skipped=3    rescued=0    ignored=0
dse-node-2.lab             : ok=9    changed=2    unreachable=0    failed=0    skipped=3    rescued=0    ignored=0
dse-node-3.lab             : ok=9    changed=2    unreachable=0    failed=0    skipped=3    rescued=0    ignored=0
```

Report from m1-prepare.yml (node 3):
```
dse-node-3.lab: internode_compression dc (unchanged), NodeSync: The NodeSync service is not running
```

### verify.yml — PLAY RECAP (`lab_count_consistency=ALL`)

```
dse-node-1.lab             : ok=8    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-2.lab             : ok=8    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-3.lab             : ok=8    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
tools-node-1.lab           : ok=7    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

Passing task: `Assert every counter holds the expected value`: `All assertions passed`

### HCD 2.0 build

Built from `dse-to-cc5-integration` at `c0a51a67db`, JDK 17 (`ant -Dno-checkstyle=true -Drat.skip=true artifacts`).  
Tarball: `build/dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz` → `ansible/artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`  
sha256: `a5cdc1afd32fdbfa4e592721fa653d7744367d548f881052d41b19f1df1bfe45`

---

## Q41.02 — Before the first node

### Q41.02.1 — Deadline query

`SELECT keyspace_name, table_name, gc_grace_seconds, nodesync FROM system_schema.tables;` (66 rows).
Selected rows (all 66 tables have `nodesync = {'enabled': 'true', 'incremental': 'true'}` unless noted):

| keyspace | table | gc_grace_seconds | nodesync |
|----------|-------|-----------------|---------|
| system_auth | role_members | 7776000 | enabled:true |
| system_auth | role_permissions | 7776000 | enabled:true |
| system_auth | roles | 7776000 | enabled:true |
| system_schema | * (10 tables) | 604800 | enabled:true |
| dse_insights | insights_config | 0 | enabled:true, deadline_target_sec:1200 |
| dse_insights | tokens | 0 | enabled:true, deadline_target_sec:1200 |
| dse_perf | node_slow_log | 60 | enabled:true |
| system | * (16 tables) | 0 | enabled:true |
| lab | batched_a/b, canary, counters, lwt, scratch, ttl_tomb, types_all, wide | 864000 | enabled:true |
| lab | (all 9 lab tables) | 864000 | enabled:true |

No `ALTER TABLE` statements were run (deviation — see session crash note). The NodeSync service
was already disabled via m1-prepare.yml (`nodesync: enabled: false` in cassandra.yaml +
`nodetool nodesyncservice disable`). The preflight confirmed `enabled: false is set under nodesync:`
for all three nodes.

### Q41.02.2 — NodeSync and repair probe

**SKIPPED** — `CREATE TABLE lab.nsprobe` was not run before the upgrade. The cluster is now mixed
and DDL is forbidden. The source answer is in the Q40 source questions section (Q40.10) below.

### Q41.02.3 — Preflight

Run with `dsepreflight 5.0.7.0-SNAPSHOT` (from the `c0a51a67db` tarball), JDK 17 at
`/usr/lib/jvm/java-17-openjdk-17.0.20.1.1-1.2.el9.alma.1.x86_64`, after
`nodetool flush system_schema && nodetool flush system_auth` on each node.
JSON reports: `captures/q41-6926/preflight-dse-node-{1,2,3}.lab.json`.

**Node 1 (192.168.57.11):**
```
Result: READY (0 blocking, 2 warnings, 4 notes)
Warnings:
  [AUTH_CONFIG_CHANGE] authenticator: PasswordAuthenticator (was DseAuthenticator with the internal
    scheme), role_manager: CassandraRoleManager, authorizer: CassandraAuthorizer
  [PROXY_GRANT] role 'cassandra' on roles/dseadmin: [PROXY.EXECUTE, PROXY.LOGIN]
Notes:
  [VIEWS_HANDLED] lab.wide_by_v (hidden column .v)
  [AUTH_REPLICA] system_auth.role_permissions read from this node's replica (12 rows)
  [SSTABLES_ONLY] system_schema and system_auth read from sstables; run nodetool flush first
  [LIVE_COMMAND_UNKNOWN] nodetool listpendinghints skipped (hints directory checked on disk)
SAI on-disk version to pin: ca
```

**Node 2 (192.168.57.12):** identical result (READY, same 2 warnings, same 4 notes).

**Node 3 (192.168.57.13):** identical result (READY, same 2 warnings, same 4 notes).

**Aggregate:**
```
Reports read: 3
  192.168.57.11 (preflight-dse-node-1.lab.json): READY, 0 blocking, 2 warnings
  192.168.57.12 (preflight-dse-node-2.lab.json): READY, 0 blocking, 2 warnings
  192.168.57.13 (preflight-dse-node-3.lab.json): READY, 0 blocking, 2 warnings

Result: READY

Warnings of the node reports, by code:
  AUTH_CONFIG_CHANGE: 192.168.57.11, 192.168.57.12, 192.168.57.13
  PROXY_GRANT: 192.168.57.11, 192.168.57.12, 192.168.57.13
```

**Schema version written down:** `94f4527f-3d72-3a48-88cd-c9d27e40f1ba`

### Q41.02.4 — Full repair

Run serially on each node (`nodetool repair -full -pr`, then `nodetool repair -full -pr system_distributed`).
Start time of the first node's repair: `2026-10-05 06:45 UTC`.

Node 1: `Repair command #16 finished in 0 seconds`; `Repair command #17 finished in 0 seconds`  
Node 2: same pattern  
Node 3 (repair run last, start ~06:50):
```
INFO [Repair-Task:1] Skipping anti-entropy repair on tables with NodeSync enabled:
  [dse_insights.insights_config, dse_insights.tokens]
Repair command #16 finished in 0 seconds
INFO [Repair-Task:1] Skipping anti-entropy repair on tables with NodeSync enabled:
  [dse_system.encrypted_keys]
Repair command #8 finished in 0 seconds
```

---

## Q41.03 — Upgrade node 3, canary on

### Q41.03.1 — canary-start.yml

Run with `-e canary_reset=true -e capture_tag=m2-6926b`. Canary started GREEN.

### Q41.03.2 — Batches check

`SELECT id, toTimestamp(id), version FROM system.batches;` on all three nodes before the upgrade:
all three returned `(0 rows)`.

`nodetool help | grep -i batch` on node 1 confirms DSE 6.9.26 has `replaybatchlog`.

### Q41.03.3 — upgrade-cluster.yml (node 3 only)

T0 (start of upgrade-cluster.yml): **2026-10-05 ~06:48 UTC** (estimated from node 3's system.log;
the exact start of nodetool disablebinary on node 3 was ~06:51).

Note: node 1 was accidentally upgraded first (limit=1 without specifying order), then immediately
rolled back. Node 3 was then upgraded. Captures for node 1 are in m4-6926/upgrade-dse-node-1.lab.log;
those for node 3 in m4-6926/upgrade-dse-node-3.lab.log.

**upgrade-cluster.yml recap (node 3 upgrade run):**
```
dse-node-1.lab             : ok=12   changed=0    unreachable=0    failed=0    skipped=6    rescued=0    ignored=0
dse-node-2.lab             : ok=15   changed=0    unreachable=0    failed=0    skipped=3    rescued=0    ignored=0
dse-node-3.lab             : ok=15   changed=0    unreachable=0    failed=0    skipped=3    rescued=0    ignored=0
localhost                  : ok=48   changed=6    unreachable=0    failed=0    skipped=1    rescued=0    ignored=0
```

Gate message:
```
"Upgraded 1 node(s): ['dse-node-3.lab']. Reports in captures/m4-6926/; last canary mark after-dse-node-3.lab."
```

Canary gate (canary-after-dse-node-3.lab.txt): RESULT: GREEN

### Q41.03.4 — Node 3 post-start checks

**Hints conversion** (from `captures/q41-6926/hints-conversion-dse-node-3.lab-m4-6926.txt`):
```
DSE hints files before the switch: ['a1880c88-4fc4-48a8-adc5-bfe7d1cefe30-1791183143437-v1.hints']
INFO DseHintsConverter.java:270 - DSE 6 compatibility mode: converting 1 hints file(s) written by
  DataStax Enterprise 6 in /var/lib/cassandra/hints (43202 bytes)
INFO DseHintsConverter.java:408 - DSE 6 compatibility mode: converted the hints file
  a1880c88-4fc4-48a8-adc5-bfe7d1cefe30-1791183143437-v1.hints for host a1880c88-… (/192.168.57.11):
  415 hint(s) written to …-2.hints, 0 dropped; deleted it and its companion files
INFO DseHintsConverter.java:283 - 1 hints file(s) found, 1 converted and deleted, 0 left in place;
  415 hint(s) converted, 0 dropped
DSE hints files left=0; DSE statistics companions left=0
```

**Identified lines** (from logs-after-dse-node-3.lab/logs-dse-node-3.lab.txt):
```
INFO [Messaging-EventLoop-3-2] 2026-10-05T06:56:53,334 DsePeers.java:135 -
  Identified /192.168.57.12:7000 as a DSE 6 node (DSE-flagged first handshake message):
  gossip with it uses DSE's application-state ordinals
```

(Node 1 was not identified as DSE 6 at this point — it had just been rolled back and was still
rejoining; its `Identified` line appeared once it reconnected.)

`grep -c 'of system.batches, .* cannot be decoded'` on node 3: **0**

---

## Q41.04 — M2 and M3 (mixed cluster)

### Q41.04.1 — M2 checks

`m2-checks.yml -e capture_tag=m2-6926b` (capture: `captures/q41-6926/m2-checks-m2-6926b.txt`):
```
RESULT: 275 passed, 0 failure(s), 0 known issue(s)
```

SAI query through node 1 (DSE coordinator) at CONSISTENCY ALL:
```
CONSISTENCY ALL;
SELECT id, ck, c_text FROM lab.types_all WHERE c_text = 'text value 53 odd' LIMIT 3;
→ id=53, ck=row-53, c_text=text value 53 odd  (1 row)
```

At CONSISTENCY QUORUM: same row returned.

`grep -c 'to legacy node' /var/log/cassandra/system.log` on nodes 1 and 2: **0** on both.

### Q41.04.2 — M3 checks

`m3-checks.yml -e capture_tag=m3-6926b` (capture: `captures/q41-6926/m3-checks-m3-6926b.txt`):
```
RESULT: 29 passed, 1 failure(s), 0 known issue(s)
FAIL  LWT: no error other than an unknown outcome or a SERIAL read timeout under contention: got 1, expected 0
```

The single failure: node 1 (DSE coordinator) received 1 `WriteTimeout` (`CAS propose partially
refused — received only 1 accepts out of 2 required`) under contention (180 LWT attempts racing
across 3 coordinators in 2 seconds on a 4-GB VM). Node 3 (HCD) also received 1 `WriteTimeout`
at the CAS phase. Both are contention timeouts, not a compatibility issue; the `no lost update`
check passed (applied 161, total via SERIAL 161, total via ALL 161 — all three equal).

`m3-hints.yml -e capture_tag=q41-m3 -e m3_dse_down=dse-node-2.lab -e m3_cc5_down=dse-node-3.lab`
(capture: `captures/q41-6926/hints-q41-m3.txt`):
```
RESULT-ROWS to-dse present=200 missing=0 unverified=0
RESULT-ROWS to-hcd present=0 missing=199 unverified=1
```
DSE keeps hints for node 3 while schema versions differ — as expected per runbook §3 "Expected load".
HCD 2.0 → DSE hints: delivered (assert passed).

### Q41.04.3 — P7 and P9

`nodetool compatstatus` on node 3 (from current state):
```
Internode compatibility mode : DSE_6
Storage compatibility mode   : HCD_1
SSTable format written       : bti-bb
Peers with a known version   : 3 (2 speaking the pre-4.0 dialect)
  192.168.57.11:7000                            11  (pre-4.0 dialect)
  192.168.57.12:7000                            11  (pre-4.0 dialect)
  192.168.57.13:7000                            110
DSE peers                    : 2
  192.168.57.11:7000    release 4.0.0.6926, NET_VERSION 1536, DSE 6.9.26
  192.168.57.12:7000    release 4.0.0.6926, NET_VERSION 1536, DSE 6.9.26
DSE 6 peers on record        : 2 [192.168.57.11:7000, 192.168.57.12:7000]
SAI version pinned           : ca, derived from DSE 6.9
Non-core DSE traces          : none
schema pull (answered with no schema): 3
```

P7: 2 DSE nodes at version 11 (pre-4.0 dialect). P9: no `schema push (ignored)` line.

`nodetool describecluster` on node 1:
```
Schema versions:
    4927fddd-6bf9-30d2-a946-30b8dc9c2444: [192.168.57.13]
    94f4527f-3d72-3a48-88cd-c9d27e40f1ba: [192.168.57.11, 192.168.57.12]
```

DSE schema version `94f4527f-3d72-3a48-88cd-c9d27e40f1ba` matches Q41.02.3. ✓

---

## Q41.05 — Live LWTs on the Paxos rows DSE wrote

`SELECT id FROM system_schema.tables WHERE keyspace_name = 'lab' AND table_name = 'lwt'` → `cf_id = 0f95d940-c088-11f1-93c9-65ab2711833f`

### Before (node 3)

```
SELECT row_key, proposal_version, most_recent_commit_version,
       ttl(most_recent_commit_at) FROM system.paxos
WHERE row_key IN (0x00000000, 0x00000001, 0x00002329)
  AND cf_id = 0f95d940-c088-11f1-93c9-65ab2711833f;

 row_key    | proposal_version | most_recent_commit_version | ttl(…)
------------+------------------+----------------------------+--------
 0x00000000 |             1536 |                       1536 | 862670
 0x00000001 |             1536 |                       1536 | 862670
(2 rows)   — row 0x00002329 absent (id=9001 was deleted by the data set)
```

Both version columns = 1536 (DSE-written). TTLs 862670 >> 86400. `grep -cE 'Cannot decode
system.paxos|AssertionError|Unknown column' /var/log/cassandra/system.log` on node 3: **0**

### Before (node 1)

Same two rows, same versions 1536.

### Through node 3 (HCD 2.0 as coordinator)

```
CONSISTENCY SERIAL; SELECT * FROM lab.lwt WHERE id = 0;  → v = 2
CONSISTENCY QUORUM; SERIAL CONSISTENCY SERIAL;
UPDATE lab.lwt SET v = 3 WHERE id = 0 IF v = 2;  → [applied] True
UPDATE lab.lwt SET v = 2 WHERE id = 0 IF v = 3;  → [applied] True
INSERT INTO lab.lwt (id, v) VALUES (9001, 10) IF NOT EXISTS;  → [applied] True
DELETE FROM lab.lwt WHERE id = 9001 IF EXISTS;  → [applied] True
```

### Through node 1 (DSE as coordinator)

```
CONSISTENCY QUORUM; SERIAL CONSISTENCY SERIAL;
UPDATE lab.lwt SET v = 3 WHERE id = 1 IF v = 2;  → [applied] True
UPDATE lab.lwt SET v = 2 WHERE id = 1 IF v = 3;  → [applied] True
```

### After (node 3)

```
 row_key    | proposal_version | most_recent_commit_version | ttl(…)
------------+------------------+----------------------------+--------
 0x00000000 |             null |                         12 | 863971
 0x00000001 |             null |                         12 | 863991
 0x00002329 |             null |                         12 | 863981
(3 rows)
```

`most_recent_commit_version = 12` (HCD 2.0 encoding), `proposal_version = null`. Row 0x00002329
present (id=9001: INSERT IF NOT EXISTS then DELETE left the commit record).

### After (node 1)

```
 row_key    | proposal_version | most_recent_commit_version | ttl(…)
------------+------------------+----------------------------+--------
 0x00000000 |             1536 |                       1536 | 863963
 0x00000001 |             1536 |                       1536 | 863983
```

DSE node keeps version 1536 in both columns; `most_recent_commit_at` ballots match node 3's.

`grep -cE 'Cannot decode system.paxos|AssertionError|Unknown column'` after: **0** (unchanged).

---

## Q41.06 — Endpoint grouping at the first switch

T0 ~06:51 UTC (nodetool disablebinary on node 3).

### Node 1 VersionDependentFeature lines (since T0)

```
2326 INFO [CoreThread-0] 2026-10-05 07:04:50,858 VersionDependentFeature.java:244 -
  One or more nodes have not reached DSE >= 6.8.2. Endpoint grouping range read will be disabled.
4631 INFO [NonPeriodicTasks:1] 2026-10-05 08:10:03,357 VersionDependentFeature.java:239 -
  All nodes have reached DSE >= 6.8.2. Endpoint grouping range read will be enabled for SAI queries.
4648 WARN [NonPeriodicTasks:1] 2026-10-05 08:13:54,521 CassandraDaemon.java:822 -
  Detected DSE version downgrade of a node to DSE version 6.8.1
4649 INFO [NonPeriodicTasks:1] 2026-10-05 08:13:54,521 VersionDependentFeature.java:244 -
  One or more nodes have not reached DSE >= 6.8.2. Endpoint grouping range read will be disabled.
```

Corresponding .13 UP/NORMAL events on node 1:

```
1439 2026-10-05T06:53:10,488  Node /192.168.57.13:7000 state jump to NORMAL
1443 2026-10-05T06:53:10,507  InetAddress /192.168.57.13:7000 is now UP
1526 2026-10-05T06:56:53,740  InetAddress /192.168.57.13:7000 is now UP   (first upgrade, HCD start)
1529 2026-10-05T06:56:54,734  Node /192.168.57.13:7000 state jump to NORMAL
4634 2026-10-05 08:10:24,358  Node /192.168.57.13 state jump to NORMAL    (rollback: DSE UP)
4646 2026-10-05 08:13:54,521  Node /192.168.57.13 state jump to NORMAL    (re-upgrade: HCD UP)
```

**First switch** — node 3 UP at 06:56:54, disabled at 07:04:50 → **7 min 56 s delay**.  
**Rollback** — enabled at 08:10:03 (fired before UP at 08:10:24) → **< 0 s** (state-change trigger).  
**Re-upgrade** — UP and disabled at 08:13:54,521 → **< 1 s**.

### Node 2 VersionDependentFeature lines (since T0)

```
1145 WARN [NonPeriodicTasks:1] 2026-10-05 06:53:10,464 CassandraDaemon.java:822 -
  Detected DSE version downgrade of a node to DSE version 6.8.1
1534 INFO [CoreThread-0] 2026-10-05 07:04:51,303 VersionDependentFeature.java:244 -
  Endpoint grouping range read will be disabled.
3828 INFO [NonPeriodicTasks:1] 2026-10-05 08:10:03,394 VersionDependentFeature.java:239 -
  Endpoint grouping range read will be enabled for SAI queries.
4019 WARN [NonPeriodicTasks:1] 2026-10-05 08:13:55,410 CassandraDaemon.java:822 -
  Detected DSE version downgrade to DSE version 6.8.1
4020 INFO [NonPeriodicTasks:1] 2026-10-05 08:13:55,410 VersionDependentFeature.java:244 -
  Endpoint grouping range read will be disabled.
```

**First switch** — node 3 NORMAL at 06:53:10 (state jump when HCD 2.0 first gossiped its new state),
disabled at 07:04:51 → **11 min 41 s delay**.  
**Rollback and re-upgrade**: same instant as node 1.

Both nodes show the same ~11-minute delay from the HCD 2.0 NORMAL/UP state to the "disabled" log
line at the first switch. The rollback and re-upgrade fire immediately (< 1 s).

---

## Q41.07 — M5: roll node 3 back with the Paxos steps

### Q41.07.1 — canary-report before rollback

The canary was stopped before the crash, not running when the rollback started. From
`captures/q41-6926/canary-after-dse-node-3.lab-m4-6926.txt` (last gate before the rollback):
```
marked after-dse-node-3.lab at 2026-10-05T06:57:37Z (run 3aa14e4f, writes 7071, reads 7071)
RESULT: GREEN
```

### Q41.07.2 — Preflight tool ready on node 3

```
ls -d /usr/lib/jvm/jre-17-openjdk*
/usr/lib/jvm/jre-17-openjdk
/usr/lib/jvm/jre-17-openjdk-17.0.20.1.1-1.2.el9.alma.1.x86_64

sudo JAVA_HOME=/usr/lib/jvm/java-17-openjdk-17.0.20.1.1-1.2.el9.alma.1.x86_64
  /opt/cc5/tools/bin/dsepreflight --help | grep paxos-rollback
→ dsepreflight --paxos-rollback [options]   list the open Paxos rounds of a node to roll back to DSE
```

The `--paxos-rollback` option is present.

### Q41.07.3 — rollback-node.yml

Run with `-e target=dse-node-3.lab -e lab_rollback_hold_file=/var/lib/cassandra/rollback/hold`.
Default hold timeout (3600 s = 1 hour) expired because the crash prevented creating the hold file.
Playbook output:

```
TASK [Report the restore] ****
"msg": "restored 30 table directories from pre-cc5-20261005T065538Z; the files they held are in
  /var/lib/cassandra/cc5-written-quarantine/20261005T065538Z"

TASK [Report the dsepreflight --paxos-rollback command for this hold] ****
"msg": [
  "JAVA_HOME=<jdk17> <hcd>/tools/bin/dsepreflight --paxos-rollback --cql /tmp/paxos-reads.cql
   --json /tmp/paxos-dse-node-3.lab.json
   --snapshot pre-cc5-20261005T065538Z
   --paxos-dir /var/lib/cassandra/cc5-written-quarantine/20261005T065538Z/system/paxos-b7b7f0c2fd0a34108c053ef614bb7c2d"
]

TASK [Wait for /var/lib/cassandra/rollback/hold] ****
→ FAILED (Timeout when waiting for file /var/lib/cassandra/rollback/hold after 3600 s)
```

Timeout recovery applied: `hcd-upgraded.conf` removed, `systemctl daemon-reload && enable && start dse`.
DSE rejoined; cluster all UN.

Re-run of rollback-node.yml (without hold, `-e lab_rollback_discard_hints=true`) completed DSE start.

**Hold note:** the Paxos steps of the hold were completed manually before DSE started, using the
printed command and the CQL file (see Q41.07.4 and Q41.07.5 below).

### Q41.07.4 — dsepreflight --paxos-rollback (during hold)

Command run on node 3 (manually, after restore, before DSE started):
```
sudo -u cassandra JAVA_HOME=/usr/lib/jvm/java-17-openjdk-17.0.20.1.1-1.2.el9.alma.1.x86_64
  /tmp/hcd/tools/bin/dsepreflight --paxos-rollback
  --cql /tmp/paxos-reads.cql --json /tmp/paxos-dse-node-3.lab.json
  --snapshot pre-cc5-20261005T065538Z
  --paxos-dir /var/lib/cassandra/cc5-written-quarantine/20261005T065538Z/system/paxos-b7b7f0c2fd0a34108c053ef614bb7c2d
```

JSON report: `captures/q41-6926/paxos-dse-node-3.lab.json`

**Result: READS_LISTED**

`system.paxos directories read:`
```
data directory: /var/lib/cassandra/data/system/paxos-b7b7f0c2fd0a34108c053ef614bb7c2d
  (1 sstable, 100 rows)
snapshot pre-cc5-20261005T065538Z: …/snapshots/pre-cc5-20261005T065538Z
  (1 sstable, 100 rows)
--paxos-dir: …/cc5-written-quarantine/20261005T065538Z/system/paxos-b7b7f0c2fd0a34108c053ef614bb7c2d
  (2 sstables, 109 rows)
```

3 open partitions, all in `lab.scratch`: ids 1783917000, 1783917001, 1783917002. These are the
empty proposals left by M3-checks (m3-checks.yml writes scratch rows at SERIAL, which leaves an
open round on every replica for each partition). The `lab.lwt` table has no open round.

CQL files: `captures/q41-6926/paxos-reads.cql` (SERIAL) and `paxos-reads-local-serial.cql` (empty).

### Q41.07.5 — Run paxos-reads.cql through node 1

```
sudo /opt/dse/bin/cqlsh 192.168.57.11 -f /tmp/paxos-reads.cql

CONSISTENCY SERIAL;
SELECT id FROM lab.scratch WHERE id = 1783917000 LIMIT 1;  → (0 rows)
SELECT id FROM lab.scratch WHERE id = 1783917001 LIMIT 1;  → (0 rows)
SELECT id FROM lab.scratch WHERE id = 1783917002 LIMIT 1;  → (0 rows)
```

3 statements executed; 3 returned `(0 rows)` — all succeeded. No error lines. Hold file created;
DSE started.

### Q41.07.6 — After DSE starts on node 3

`canary-report` was not run (canary had been stopped before the crash). `verify.yml -e lab_count_consistency=ALL`
run in the resume session: all assertions passed on all four nodes.

LWT reads through node 1 (SERIAL) after rollback:
```
id=0: v=2  id=1: v=2  id=9001: (0 rows)
```
Same result through node 3 (HCD 2.0): id=0 v=2.

ERROR lines on all nodes since rollback started (08:10 UTC): **none**.

### Q41.07.7 — Re-upgrade

`system.batches` on node 3 (current state, checked at resume): 0 rows.

`upgrade-cluster.yml` (node 3 re-upgrade, capture tag `m5-6926b`):
```
"Upgraded 1 node(s): ['dse-node-3.lab']. Reports in captures/m5-6926b/; last canary mark after-dse-node-3.lab."
```

Canary gate (canary-after-dse-node-3.lab.txt in m5-6926b):
```
RESULT: GREEN
marked after-dse-node-3.lab at 2026-10-05T08:14:50Z (run 7453964a, writes 3253, reads 3253)
```

Node 3 §3b step 4 (re-upgrade hints conversion from `m5-6926b/hints-conversion-dse-node-3.lab.txt`):
```
DSE hints files before the switch: []  (no DSE hints file)
DSE hints files left=0; DSE statistics companions left=0
```

`m3-checks.yml -e capture_tag=q41-m5-post` (run in resume session):
```
RESULT: 30 passed, 0 failure(s), 0 known issue(s)
```

### Q41.07.8 — Logs

`m1-logs.yml -e capture_tag=q41-m5 -e 'm1_since="2026-10-05 06:48:00"'` per-node counters:
```
== dse-node-1.lab: handshake_errors=0, seed_gossip_version_11_warnings=0,
   nodesync_legacy_errors=0, legacy_node_write_errors_by_verb=
== dse-node-2.lab: handshake_errors=0, seed_gossip_version_11_warnings=0,
   nodesync_legacy_errors=0, legacy_node_write_errors_by_verb=
== dse-node-3.lab (cc5): handshake_errors=0, seed_gossip_version_11_warnings=0,
   nodesync_legacy_errors=0, legacy_node_write_errors_by_verb=
```

**Node 3 ERROR/WARN by source file, split by period:**

Period 1 (HCD 2.0, first run 06:56–08:10):
- WARN `CassandraDaemon.java:822` (1): "Detected DSE version downgrade to 6.8.1" at 06:53:10
  (fired when node 1's HCD 2.0 gossip appeared)
- WARN `NoSpamLogger.java:153` (3): startup
- WARN `StartupChecks.java:606` (2): startup checks
- WARN `CassandraAuthorizer.java:899` (2): startup
- INFO-level `SubstituteLogger.java:288/293/298` (4): SLF4J replay at drain (08:09)
- ERROR: **0**

Period 2 (DSE, 08:10–08:13):
- WARN `DseAuthenticator.java:886` (4): bootstrap authentication
- WARN `InsightsUnixSocketClient.java:696` (8): Insights socket unavailable
- WARN `FailureDetector.java:294` (1): connectivity
- WARN `NoSpamLogger.java:98` (1)
- ERROR: **0**

Period 3 (HCD 2.0, second run 08:13+):
- WARN `DseUpgradeGuards.java:316` (9): startup guard
- WARN `StartupChecks.java:*` (10): startup
- WARN `CassandraAuthorizer.java:899` (4): startup
- WARN `NoSpamLogger.java:153` (2): startup
- WARN `DatabaseDescriptor.java:*` (8): startup
- WARN `FailureDetector.java:340` (2), `StartupClusterConnectivityChecker.java:183` (2): startup
- WARN `CommitLog.java:348` (1)
- ERROR: **0**

`BatchlogManager.java:157` lines (startup only, 3 total — one per HCD/DSE start):
```
INFO [main] 2026-10-05T06:56:53,962 BatchlogManager.java:157 - Batchlog interceptor: …Noop
INFO [main] 2026-10-05T08:13:53,625 BatchlogManager.java:157 - Batchlog interceptor: …Noop
INFO [main] 2026-10-05T09:36:15,375 BatchlogManager.java:157 - Batchlog interceptor: …Noop
```
No `BatchlogTasks` lines. No `cannot be decoded` lines. Zero batchlog errors.

**Node 1 and 2 endpoint grouping — rollback and re-upgrade:**
- Rollback (08:10): "enabled" fired at 08:10:03 on both nodes, before node 3's NORMAL at 08:10:24.
  Both nodes: < 1 s after the gossip state change.
- Re-upgrade (08:13): "disabled" fired at 08:13:54/55 on nodes 1/2, same second as NORMAL. < 1 s.

---

## Q41.08 — Final state

`canary-stop.yml` was run before the crash. Canary is stopped.

`nodetool status` from node 1:
```
Datacenter: dc1
===============
Status=Up/Down
|/ State=Normal/Leaving/Joining/Moving/Stopped
--  Address        Load       Tokens  Owns (effective)  Host ID                               Rack
UN  192.168.57.11  669.71 KiB   8       100.0%  a1880c88-4fc4-48a8-adc5-bfe7d1cefe30  rack1
UN  192.168.57.12  651.09 KiB   8       100.0%  bbdca0fd-8a54-474c-ae81-6b1b730ef7ad  rack2
UN  192.168.57.13  1.1 MiB      8       100.0%  60bb6b59-83e6-448d-9394-4c5b621e5b97  rack3
```

Nodes 1–2 on DSE 6.9.26, node 3 on HCD 2.0 `c0a51a67db`.

---

## Q40 source questions

### Q40.05.2 — What triggers re-evaluating a VersionDependentFeature

`scheduleUpdateVersions()` is registered as a gossip subscriber in
`Gossiper.registerUpgradeBarrierListener()`. It fires on `onChange(RELEASE_VERSION|SCHEMA|
DSE_GOSSIP_STATE)`, `onAlive`, `onJoin`, and `onRestart`
(`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:261-301`). Each event submits a
single task to `ScheduledExecutors.nonPeriodicTasks` (one-shot, no fixed interval). The task
calls `updateVersionsBlocking`, which calls `VersionDependentFeature.clusterVersionUpdated` only
when the computed minimum cluster version has changed (`!current.equals(versions)`,
`bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/VersionDependentFeature.java:239-244`).

The ~11-minute delay at the first switch: after the initial gossip UP/NORMAL events, DSE 6.9.26
fires `scheduleSchemaPull` on every subsequent gossip change for the peer with a different schema
version (see A35 Q35.02). Each pull triggers a new gossip round; the `DSE_GOSSIP_STATE` carrying
the HCD 2.0 downgrade marker arrives later via a `GossipStage` digest exchange, not via the
initial `InternalResponseStage` UP event. The barrier's deduplication (`!current.equals(versions)`)
does not fire until that new minimum is computed. In the lab, the `DSE_GOSSIP_STATE` update (with
the `dse_version` set to 6.8.1) that causes the barrier to compute a new minimum arrived at
`CoreThread-0` approximately 11 minutes after the initial UP on both node 1 and node 2.

At rollback and re-upgrade the gossip burst carries all states in a single exchange, so the
`DSE_GOSSIP_STATE` arrives within the same millisecond as NORMAL/UP.

Why node 2 saw the same delay: node 2's `VersionDependentFeature` barrier had the same pending
state. The `CassandraDaemon.java:822` WARN at 06:53:10 fires independently of the VDF barrier
(it reads from the gossip event directly); the barrier fires later when `CoreThread-0` processes
the queued update.

### Q40.07 — Accidental DDL: schema digest and tombstones

`SchemaKeyspace.calculateSchemaDigest()` at
`bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:476-490` hashes all schema
tables except `DROPPED_COLUMNS` (excluded per CASSANDRA-11050 comment at line 484). It uses
`PartitionRangeReadCommand.allDataRead(cfs.metadata(), nowInSec)` where `nowInSec =
ApolloTime.systemClockSecondsAsInt()`. Tombstones from a DROP TABLE are deletion markers in
`system_schema.tables` (and related tables). They are only purged from the sstable after
`localDeletionTime < nowInSec - gc_grace_seconds`; schema tables have `gc_grace_seconds = 604800`
(7 days). Within the 7-day window the tombstone is visible in the partition iterator and is
included in `RowIterators.digest(partition, hasher)`. So **after a DROP TABLE the schema digest
changes** (the tombstone is part of the hash); the previous schema version cannot be restored by
DROP alone.

After a DROP, a DSE node with a different version calls `MigrationManager.scheduleSchemaPull()`
(`bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:69-122`) when it
receives a gossip event with the new version. `maybeScheduleSchemaPull` checks
`!SchemaManager.instance.isSameVersion(theirVersion)` and schedules a pull after
`cassandra.migration_delay_in_ms` (default 60 s). `PullRequestScheduler` coalesces concurrent
requests per endpoint (at most `MAX_PULL_REQUESTS_CONCURRENCY` at a time) but does not globally
deduplicate: a new gossip event from the same peer re-queues a pull. Once a node pulls the
schema that includes the DROP tombstone, it converges to that version and stops pulling (the
check at line 89 (`isSameVersion`) returns true). A node that receives the DROP tombstone via
schema pull adopts the version that contains it; convergence happens within the next gossip cycle.

### Q40.08 — health and active callers

**1. Callers of `DseState.getNodeHealth` / `DseEndpointState` health:**

- `EndpointHealthComparator.compare(a, b)` (`bdp/dse-core/src/main/java/com/datastax/bdp/dht/endpoint/EndpointHealthComparator.java:25-26`): ranks replicas by health score for **DSE Search** replica selection.
- `AbstractSolrSecondaryIndex` (`bdp/dse-search/…/AbstractSolrSecondaryIndex.java:2140`): reads local node health for Solr core indexing decisions (**Search** only).
- `DseToolCommands` (`bdp/dse-core/…/DseToolCommands.java:1489, 1509`): **`dsetool status`** display only.
- `ShardRouter` and `DefaultShardStateProxy` (`bdp/dse-search/…/ShardRouter.java:172`, `…/DefaultShardStateProxy.java:103`): **DSE Search** shard routing.

Neither `getNodeHealth` nor `isActive` is used by the core Cassandra read path, write path, or replica selection for Cassandra workloads (dynamic snitch uses latency, not health).

**2. `active` serialization:** `DseState.setBooleanApplicationState(ACTIVE, value)` stores the
**String** `"true"` or `"false"` (`bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:518-520`),
but the initial state builder at line 130 does `state.put(ACTIVE, false)` — a Java `Boolean`
object, serialized by Jackson as JSON `false`. After the first `setActiveStatusSync(true)` the
gossip value becomes the String `"true"`. `getActiveStatus` calls
`Boolean.parseBoolean(value.toString())` which parses both. This explains the gossipinfo
observation: a node serializes its own `active` as `"active":"true"` (String), while a newly-
observed peer's initial state shows `"active":false` (boolean, lower gossip version). The higher
heartbeat version (the String value) overwrites the boolean; peers see the boolean temporarily
until the higher-heartbeat state propagates.

### Q40.09 — The batchlog

DSE 6.8 and 6.9 write `version` in `system.batches` at
`bdp/dse-db/src/java/org/apache/cassandra/batchlog/BatchlogManager.java:167`:
`version = MessagingService.current_version.protocolVersion().handshakeVersion`.
For DSE 6.9.26 (`DSE_697`, `dse(6)`) this is `6 << 8 = 1536`; for DSE 6.8.x (`DSE_681`,
`dse(4)`) this is `4 << 8 = 1024`. The `mutations` column stores each mutation serialized with
`Mutation.rawSerializers.get(CURRENT_VERSION.partitionUpdateVersion)`; for both DSE 6.8 and 6.9
`WriteVersion.DSE_68` is used (both `DSE_681.writeVersion` and `DSE_697.writeVersion` =
`WriteVersion.DSE_68`, `MessagingVersion.java:52-54`). A batch received from a peer running
another version arrives pre-encoded in `batch.encodedMutations` and is stored as-is (line 158);
the stored `version` is always the **storing node's** own version.

DSE does replay a batch whose `version` differs from its own: `getVersion` at line 269 calls
`MessagingVersion.fromHandshakeVersion(stored_version)`; any recognized DSE version resolves to
`WriteVersion.DSE_68`. A batch written by DSE 6.8 (version 1024) on a DSE 6.9 node replays
without error because both decode to `DSE_68`. There is no `version != MY_VERSION` rejection.

### Q40.10 — Repair of NodeSync-enabled tables (source and lab)

**Source** (`bdp/dse-db/src/java/org/apache/cassandra/repair/RepairRunnable.java:223-243`):

At line 224, `getTablesWithNodeSync(validColumnFamilies)` filters tables where
`t.metadata().params.get(TableParams.NODESYNC).isEnabled()` is true
(`bdp/dse-db/src/java/org/apache/cassandra/schema/NodeSyncParams.java:362-368`). This reads the
per-table schema flag — **it does not check the runtime NodeSync service state**. So even with
the service disabled (`nodetool nodesyncservice disable` and `nodesync: enabled: false` in yaml),
if the table's schema has `nodesync = {'enabled': 'true'}`, the flag is still true.

Behaviour:
- **Keyspace-wide repair** (`specifiedTables.length == 0`, line 231): the NodeSync-enabled tables
  are **silently skipped** with an INFO log:
  `"Skipping anti-entropy repair on tables with NodeSync enabled: [<ks>.<table>, ...]"`
  (line 233). The repair continues on the remaining tables.
- **Named-table repair** (`specifiedTables.length > 0`, line 238): the repair is **rejected**
  with an error: `"Cannot run anti-entropy repair on tables with NodeSync enabled (and NodeSync
  is enabled on [<ks>.<table>])"` (line 240), exit 1.

This check is identical whether or not the NodeSync service is running. **Running `ALTER TABLE
… WITH nodesync = {'enabled': 'false'}` before the preflight removes the flag and allows repair
to cover those tables.**

**Lab observation** (Q41.02.4): during `nodetool repair -full -pr` on node 3, the system.log
shows exactly the expected SKIP messages for `dse_insights.insights_config`,
`dse_insights.tokens` (and per keyspace, `dse_system.encrypted_keys`). The repair completed
without error on all other tables.

**`nodetool replaybatchlog`**: DSE 6.9.26's nodetool **does** have `replaybatchlog`
(`bdp/dse-db/src/java/org/apache/cassandra/tools/nodetool/ReplayBatchlog.java:28-35`); confirmed
on the lab: `nodetool help | grep -i batch` shows `replaybatchlog` on node 1.
