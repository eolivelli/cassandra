# Q41 — Milestones M2, M3, M5 on a fresh DSE 6.9.26 cluster, with the runbook's new steps

**Status: READY (2026-10-05; revised the same day: m3-hints variables, canary gate before the re-upgrade, hold timeout
and recovery, expected results).** This replaces the lab parts of Q40, which needed the mixed cluster of Q39 that was
destroyed for A30-v2. Q40's source questions (Q40.05.2 and Q40.07–Q40.10) are still open: answer them in the same
answer file, section "Q40 source questions". Q41.05 must run within ten days of the data set load (the Paxos rows DSE
writes for it expire then); otherwise there is no deadline.

**Answer** in `collect/answers/A41-milestones-on-6926-fresh.md`. **Copy** every file you cite into
`collect/answers/captures/q41-6926/` and commit it with the answer: the playbooks write their captures inside the
submodule (`docs/dse-to-cc5/lab/captures/<capture_tag>/`), which you must not commit; `*.log` files are ignored by
git, so copy them as `.txt`. Playbooks that print to the console only (`rollback-node.yml`, `upgrade-cluster.yml`):
run them with `| tee <file>` and copy the file. No passwords in committed files. Facts only, no DSE code.

**Rules.** As in Q30/Q34: no commits in the submodule or of the submodule pointer, no tarballs or VM images in git.
**No DDL after the preflight of Q41.02.3, and none at all once node 3 runs HCD 2.0** (runbook §0, §1 items 5 and 6): a
statement run through a DSE node changes DSE's schema version and never reaches the HCD 2.0 node. Do not reset the
canary after Q41.03.1. Stop at the first failing step and report it with the last 300 lines of `system.log` of each
node; steps marked **(report and continue)** are the exceptions.

**Setup.** `git fetch && git checkout dse-to-cc5 && git pull`, then `git submodule update --init docs/dse-to-cc5/lab`
(lab at `dfe3bf0` or later). Work in `docs/dse-to-cc5/lab/ansible`, every playbook with `-i
inventories/vagrant/hosts.yml`, `export DSE_VERSION=6.9.26` and `export LAB_INTERNODE_COMPRESSION=all`. Read the
runbook first: `docs/dse-to-cc5/RUNBOOK.md`, §1 (items 0 and 6), §3a, §3b, §4 and §6. Q41 follows it. On the nodes,
run cqlsh and nodetool as `sudo /opt/dse/bin/cqlsh` / `sudo /opt/dse/bin/nodetool` (DSE) or `sudo /opt/cc5/bin/cqlsh`
/ `sudo /opt/cc5/bin/nodetool` (HCD 2.0).

### Q41.01 — Fresh cluster and build
1. `unset LAB_NODES CC5_NODES TOOLS_ENABLED` (A30-v2's L2 run set them), destroy the L2 VMs
   (`../test-env/scripts/destroy.sh`), then build three DSE 6.9.26 nodes and the tools box as in Q30.01
   (`../test-env/scripts/e2e.sh` with the DSE 6.9.26 tarball; `LAB_MEM`/`TOOLS_MEM` as your machine allows). Then
   `playbooks/dataset.yml` (it now also creates `lab.scratch`, the default scratch table of the checks, and loads the
   counters once), `playbooks/m1-prepare.yml` and `playbooks/verify.yml -e lab_count_consistency=ALL`. Report the
   recaps and, from `verify.yml`, the passing task "Assert every counter holds the expected value".
2. Build HCD 2.0 from `dse-to-cc5-integration` at `c0a51a67db` or later with JDK 17 (`ant realclean`, then `ant
   -Dno-checkstyle=true -Drat.skip=true artifacts`); copy the bin tarball to
   `ansible/artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`; report its `sha256sum` and the commit you built.

### Q41.02 — Before the first node (runbook §1)
1. **Deadline query** (§1 item 6), through node 1: `SELECT keyspace_name, table_name, gc_grace_seconds, nodesync FROM
   system_schema.tables;` (paste it). If any table has `nodesync = {'enabled': 'true'}`, run `ALTER TABLE <ks>.<table>
   WITH nodesync = {'enabled': 'false'}` for each now, and paste the statements.
2. **NodeSync and repair probe (Q40.10 in the lab; report and continue)**, still before the preflight: `CREATE TABLE
   lab.nsprobe (id int PRIMARY KEY, v int) WITH nodesync = {'enabled': 'true'};`, then on node 1 `nodetool repair
   -full lab` and `nodetool repair -full lab nsprobe`: paste what each prints about `nsprobe` (repaired, skipped,
   rejected, with which message). Then `DROP TABLE lab.nsprobe;`.
3. **Preflight** (§1 item 0) on each DSE node, as in Q39.01b, with the new tarball; then `--aggregate` on the three
   reports. Report each node's Result line, warnings and notes, and the aggregate result (expected READY). **Write
   down the schema version** (the reports' `schema_version`, or `nodetool describecluster` on node 1): P9 compares
   with it later. Keep the JSON files. No DDL from here on.
4. **Full repair** (§1 item 6): on each node in turn, `nodetool repair -full -pr`, then `nodetool repair -full -pr
   system_distributed`. Report the start time of the first one and the last line of each.

### Q41.03 — Upgrade node 3, canary on (runbook §3b)
1. `playbooks/canary-start.yml -e canary_reset=true -e capture_tag=q41-m2`.
2. **Batches** (§3b "Batches, before step 0"), with cqlsh connected to node 3: `SELECT id, toTimestamp(id), version
   FROM system.batches;` (paste it). Do the same on nodes 1 and 2. **(report and continue)** If any row is there, also
   paste `SELECT id, toTimestamp(id), version, mutations FROM system.batches WHERE id = <id>;` for one of them (the
   bytes confirm the layout DSE writes; only the output). Does DSE 6.9.26's nodetool have `replaybatchlog` (`nodetool
   help | grep -i batch`)?
3. `playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e
   capture_tag=q41-m2 | tee upgrade-q41-m2.txt`. Note the UTC time just before starting it (T0; if already run, take
   the start time from the `tee` file). Report the recap and the gate messages.
4. §3b step 4 on node 3's `system.log`: the hints conversion lines (or "no DSE hints file"), the `Identified /<ip> as
   a DSE 6 node` lines, and `grep -c 'of system.batches, .* cannot be decoded'` (expected 0).

### Q41.04 — M2 and M3 (mixed cluster)
1. `playbooks/m2-checks.yml -e capture_tag=q41-m2` (default scratch table `lab.scratch`). Report the RESULT line; and,
   through node 1 (a DSE coordinator) at `CONSISTENCY ALL` and `QUORUM`, an SAI query on the data set as in Q39.03,
   and `grep -c 'to legacy node' /var/log/cassandra/system.log` on nodes 1 and 2 (expected 0).
2. `playbooks/m3-checks.yml -e capture_tag=q41-m3`, then `playbooks/m3-hints.yml -e capture_tag=q41-m3 -e
   m3_dse_down=dse-node-2.lab -e m3_cc5_down=dse-node-3.lab`. Report the RESULT lines. (DSE keeps the hints it holds
   for node 3 until it is upgraded itself: "to-hcd" rows missing is expected, runbook §3 "Expected load".)
3. §3a P7 and P9 on node 3: `nodetool compatstatus` (paste it; expected `Internode compatibility mode : DSE_6`, `SAI
   version pinned : ca`, one `<ip>:7000  11  (pre-4.0 dialect)` line per DSE node, no `schema push (ignored)` line)
   and `nodetool describecluster` on node 1 (the DSE schema version must be the one written down in Q41.02.3).

### Q41.05 — Live LWTs on the Paxos rows DSE wrote (was Q40.03)
The data set's LWTs left rows in `system.paxos` written by DSE 6.9.26 (version 1536); node 3 kept them when it was
upgraded. First read the table id through node 1: `SELECT id FROM system_schema.tables WHERE keyspace_name = 'lab' AND
table_name = 'lwt';` (call it `<cf_id>`).
1. **Before**, with cqlsh connected to node 3 (192.168.57.13) and again connected to node 1:
   ```
   SELECT row_key, in_progress_ballot, proposal_ballot, proposal_version, most_recent_commit_at,
          most_recent_commit_version, writetime(most_recent_commit_at), ttl(most_recent_commit_at)
   FROM system.paxos WHERE row_key IN (0x00000000, 0x00000001, 0x00002329) AND cf_id = <cf_id>;
   ```
   (ids 0, 1 and 9001 of `lab.lwt`; 9001 may have no row). Expected: 1536 in both version columns for ids 0 and 1.
   Also count on node 3: `grep -cE 'Cannot decode system.paxos|AssertionError|Unknown column'
   /var/log/cassandra/system.log`.
2. **Through node 3** (HCD 2.0 as coordinator), one statement at a time:
   ```
   CONSISTENCY SERIAL;
   SELECT * FROM lab.lwt WHERE id = 0;
   CONSISTENCY QUORUM;
   SERIAL CONSISTENCY SERIAL;
   UPDATE lab.lwt SET v = 3 WHERE id = 0 IF v = 2;
   UPDATE lab.lwt SET v = 2 WHERE id = 0 IF v = 3;
   INSERT INTO lab.lwt (id, v) VALUES (9001, 10) IF NOT EXISTS;
   DELETE FROM lab.lwt WHERE id = 9001 IF EXISTS;
   ```
   Expected: `v = 2`, then `[applied] True` four times. If a statement fails or times out, stop, paste the error and
   node 3's `system.log` for that minute, and do not run the reverse UPDATE if the forward one did not apply.
3. **Through node 1** (DSE as coordinator, node 3 as a replica): `CONSISTENCY QUORUM; SERIAL CONSISTENCY SERIAL;
   UPDATE lab.lwt SET v = 3 WHERE id = 1 IF v = 2; UPDATE lab.lwt SET v = 2 WHERE id = 1 IF v = 3;` (expected
   `[applied] True` twice; same stop rule).
4. **After**: the SELECT of step 1 again on node 3 and node 1, and the `grep -c` again (report the difference and the
   matching lines). Expected on node 3: `most_recent_commit_version` 12, `proposal_version` null, a newer
   `most_recent_commit_at`; on node 1, 1536 in both columns with newer ballots.

### Q41.06 — Endpoint grouping at the first switch (was Q40.05, lab part)
On nodes 1 and 2: the `VersionDependentFeature` and `Detected DSE version downgrade` lines since T0, and `grep -nE
'192\.168\.57\.13.*(is now UP|state jump to NORMAL|handshake)' /var/log/cassandra/system.log` around them. How long
after node 3 was UP did "Endpoint grouping range read will be disabled" appear on each node?

### Q41.07 — M5: roll node 3 back with the Paxos steps (runbook §4)
After at least one hour with the canary on:
1. `playbooks/canary-report.yml -e capture_tag=q41-m5` (report the totals). Then **§4 step 0**, with cqlsh connected
   to node 3: `SELECT id, toTimestamp(id), version FROM system.batches;` (no row older than about two minutes
   expected).
2. **Get the tool ready before the hold.** Node 3 runs the same build: the tool is `/opt/cc5/tools/bin/dsepreflight`
   and the JDK 17 is the one HCD 2.0 runs with (`ls -d /usr/lib/jvm/jre-17-openjdk*`; the node also has a JDK 11 for
   DSE, so do not rely on `which java`). Check that `sudo JAVA_HOME=<jdk17> /opt/cc5/tools/bin/dsepreflight --help`
   prints the `--paxos-rollback` options.
3. `playbooks/rollback-node.yml -e target=dse-node-3.lab -e lab_rollback_hold_file=/var/lib/cassandra/rollback/hold -e
   lab_rollback_hold_timeout_s=7200 | tee rollback-q41-m5.txt`. It drains hints, restores `system`, then **holds**
   before DSE starts and prints the exact `dsepreflight --paxos-rollback` command (`--snapshot pre-cc5-<timestamp>`,
   `--paxos-dir <quarantine>/system/paxos-<id>`, `--cql`, `--json`). **If the hold times out** (two hours), the
   playbook stops with node 3 down and the restore done: do not run the playbook again; remove
   `/etc/systemd/system/dse.service.d/hcd-upgraded.conf`, `sudo systemctl daemon-reload`, `sudo systemctl enable dse`,
   `sudo systemctl start dse`, and report.
4. **During the hold** (§4 step 5), on node 3: run the printed command with `sudo`, replacing `<jdk17>` and `<hcd>`
   (`/opt/cc5`). Report the exit code, the report's Result line, its `system.paxos directories read:` section and any
   problem, and copy the two `.cql` files and the JSON. Expected: exit 0, `Result: READS_LISTED`, partitions of
   `lab.scratch` listed (m3-checks' serial reads and LWTs that did not apply leave open rounds), `lab.lwt` only if a
   round was left open there, and the `--paxos-dir` line with a non-zero sstable count. Which tables appear is
   report-and-continue, never a reason to stop during the hold. An exit 1 whose only problem is the one that says it
   needs no other action is expected only if the playbook printed that HCD 2.0 left no `system.paxos` sstable.
5. **Still during the hold** (§4 step 6): copy `/tmp/paxos-reads.cql` to node 1 and run it there: `sudo
   /opt/dse/bin/cqlsh 192.168.57.11 -f /tmp/paxos-reads.cql`. Report how many statements returned rows, how many `(0
   rows)` (also a success) and any error line (Unavailable, timeout, `CasWriteUnknownResult`: run those again). Then
   `sudo touch /var/lib/cassandra/rollback/hold` on node 3 to let DSE start.
6. After DSE runs on node 3: `playbooks/canary-report.yml -e capture_tag=q41-m5 -e canary_mark=last-gate` (report the
   totals; this also sets the mark the re-upgrade's gate checks from), `playbooks/verify.yml -e
   lab_count_consistency=ALL`, serial reads of `lab.lwt` ids 0, 1 and 9001 through each node (expected `v = 2` for 0
   and 1 through every node, no row for 9001), and the ERROR lines of the three nodes since the rollback started.
7. **Re-upgrade:** the batches check of Q41.03.2 on node 3, then `playbooks/upgrade-cluster.yml -e
   '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q41-m5 | tee upgrade-q41-m5.txt`,
   the §3b step 4 checks of Q41.03.4, `playbooks/m3-checks.yml -e capture_tag=q41-m5`, and
   `playbooks/canary-report.yml -e capture_tag=q41-m5` (report the totals).
8. **Logs:** `playbooks/m1-logs.yml -e capture_tag=q41-m5 -e 'm1_since="<T0 in UTC, as 2026-10-05 09:00:00>"'` (paste
   the per-node counters); on node 3, the ERROR and WARN counts by source file (`File.java:line`) in `zcat -f
   /var/log/cassandra/system.log*`, split into the periods on HCD 2.0 (T0 to the rollback, and from the re-upgrade)
   and on DSE (in between), with one sample line each, and any `BatchlogTasks` or `BatchlogManager` line. Repeat
   Q41.06 on nodes 1 and 2 for the rollback and the re-upgrade (enabled at the rollback, disabled at the re-upgrade:
   how long after node 3 was UP each time?).

### Q41.08 — Leave the lab
`playbooks/canary-stop.yml -e capture_tag=q41-m5`; leave nodes 1–2 on DSE 6.9.26 and node 3 on HCD 2.0. Final
`nodetool status` from node 1.
