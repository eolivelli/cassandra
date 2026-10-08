# Q40 — Follow-ups to A39 on DSE 6.9.26 (lab and source)

**Status (2026-10-05): lab parts Q40.01–Q40.05 SUPERSEDED by Q41** (the mixed cluster they need was destroyed for
A30-v2; Q40.02 is replaced by the fresh counter check); **Q40.06 dropped** (it asked about that cluster's capture);
the source questions Q40.05.2 and Q40.07–Q40.10 stay open and are answered in A41. The review of A39 is in
`collect/REVIEW-ROUND3.md` (section A39).

**Setup.** Keep the cluster as Q39.06 left it: nodes 1 and 2 on DSE 6.9.26, node 3 on HCD 2.0 (`51d504d9c7`). Work in
`docs/dse-to-cc5/lab/ansible`, every playbook with `-i inventories/vagrant/hosts.yml`, `export DSE_VERSION=6.9.26`
and `export LAB_INTERNODE_COMPRESSION=all`. **No DDL of any kind** while the cluster is mixed (runbook §1 item 5): a
table created through a DSE node changes DSE's schema version and never reaches the HCD 2.0 node. At the start and at
the end, paste `nodetool describecluster` from node 1 (`/opt/dse/bin/nodetool`) and from node 3
(`/opt/cc5/bin/nodetool`); expected schema versions `779d3038…` (DSE) and `a77bfb61…` (HCD 2.0).

**Outputs.** Rules of Q30/Q34 apply (no commits in the submodule or of the pointer, no tarballs or VM images in git).
The playbooks write their captures to `docs/dse-to-cc5/lab/captures/<capture_tag>/`, inside the submodule: **copy**
every file you cite from there, and every pasted output, into `collect/answers/captures/q40-6926/` and commit them
with the answer (A39 cited captures that were never copied). Answer in `collect/answers/A40-a39-follow-ups.md`. Facts
only, no DSE code.

**Order:** Q40.03, Q40.04, Q40.01, Q40.02, then Q40.05 and Q40.06 (lab), then Q40.07–Q40.10 (source).

### Q40.03 — Live LWTs on the Paxos rows DSE left on node 3 (by 2026-10-07)
The offline decoding of DSE 6.9's Paxos rows is verified; the live path is not. Node 3's `system.paxos` should still
hold the rows DSE wrote with version 1536 (restored by the rollback from the snapshot of 2026-10-04 06:22).

1. **Before**, with cqlsh connected to node 3 (192.168.57.13; `system.paxos` is local to each node), and again
   connected to node 1:
   ```
   SELECT row_key, in_progress_ballot, proposal_ballot, proposal_version, most_recent_commit_at,
          most_recent_commit_version, writetime(most_recent_commit_at), ttl(most_recent_commit_at)
   FROM system.paxos WHERE row_key IN (0x00000000, 0x00000001, 0x00002329)
   AND cf_id = 1fab9c81-bb0f-11f1-91d0-b3b5fc586fca;
   ```
   (row keys of ids 0, 1 and 9001 of `lab.lwt`; check the `cf_id` with `SELECT id FROM system_schema.tables WHERE
   keyspace_name = 'lab' AND table_name = 'lwt'` through node 1). Expected: 1536 in both version columns. **If any
   `ttl` is below 86400, or the rows are missing on node 3, report it at once** and continue with step 2 anyway.
   Also count, on node 3:
   `grep -cE 'Cannot decode system.paxos|AssertionError|Unknown column' /var/log/cassandra/system.log`.
2. **Through node 3** (HCD 2.0 as coordinator), in cqlsh:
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
   Expected: the SELECT returns `v = 2`; each of the four statements returns `[applied] True` (the second puts the
   data set back). Run them one at a time: **if a statement fails or times out, stop**, paste the error and node 3's
   `system.log` for that minute, and do not run the reverse UPDATE if the forward one did not apply.
3. **Through node 1** (a DSE coordinator, so node 3 answers as a replica), in cqlsh:
   ```
   CONSISTENCY QUORUM;
   SERIAL CONSISTENCY SERIAL;
   UPDATE lab.lwt SET v = 3 WHERE id = 1 IF v = 2;
   UPDATE lab.lwt SET v = 2 WHERE id = 1 IF v = 3;
   ```
   Expected `[applied] True` twice; same stop rule.
4. **After:** the SELECT of step 1 again on node 3 and node 1, and the `grep -c` again (report the difference and the
   matching lines with their timestamps). Expected on node 3: `most_recent_commit_version` 12 and `proposal_version`
   null (this software clears it at commit), a newer `most_recent_commit_at` and a `ttl` near 864000; on node 1, DSE's
   rows keep 1536 in both columns, with newer ballots.

### Q40.04 — Node 3's log and the batchlog
1. Node 3's `system.log` and its rotated files (`zcat -f /var/log/cassandra/system.log*`): counts of ERROR and WARN by
   source file (the log pattern has `File.java:line`, no logger name), with one sample line each, split into the
   periods when node 3 ran HCD 2.0 (2026-10-04 06:22–07:36 and from 07:41) and DSE (07:36–07:41).
2. On each node, with cqlsh connected to that node: `SELECT id, version FROM system.batches;` (a local table). On
   node 3, also any log line with `BatchlogTasks` or `BatchlogManager`. Node 3's build (`51d504d9c7`) cannot
   replay a batch DSE left there (fixed in `c47d5594b0`, not yet on the lab); this measures the exposure.
   For any row found on a DSE node, also paste `SELECT id, toTimestamp(id), version, mutations FROM system.batches
   WHERE id = <id>;` (the bytes are needed to confirm the layout; no DSE code, only the output).

### Q40.01 — M2 again, without DDL
1. Through node 1 and through node 3: `DESCRIBE TABLE lab.scratch_m2`. It needs `id int, ck text, s int static, v text,
   n bigint`, primary key `(id, ck)`, on both. **If it is missing on either node or the columns differ, skip the rest
   of Q40.01 and report the two outputs; do not create or alter anything.**
2. `playbooks/canary-start.yml -e canary_reset=true -e capture_tag=m2-6926b`, then
   `playbooks/m2-checks.yml -e m2_scratch_table=lab.scratch_m2 -e capture_tag=m2-6926b`, then
   `playbooks/canary-report.yml -e capture_tag=m2-6926b` and `playbooks/canary-stop.yml`. Copy `m2-checks.txt` (it
   includes the canary report over the checks) and the canary report into the answer's captures.

### Q40.02 — The counters (`100 6` instead of `100 3`)
1. On each node, `nodetool flush lab counters` (node 3: `/opt/cc5/bin/nodetool`). Then dump every `lab/counters-*`
   sstable of that node with HCD 2.0's `sstabledump -d`: on node 3 `/opt/cc5/tools/bin/sstabledump`; on nodes 1 and 2
   unpack the HCD 2.0 tarball in `/tmp/hcd` and run `JAVA_HOME=<jdk17> /tmp/hcd/tools/bin/sstabledump -d <Data.db>` as
   in Q39.01b (remove `/tmp/hcd` afterwards). Paste the full lines of ids 0, 1 and 99 (they show each counter's total
   and its `ts=`, the time of its last increment).
2. Every date `dataset.yml` ran on this cluster (shell or Ansible history). The mtime of
   `/opt/cluster-tools/dataset/dataset.cql` only shows the last change of the template, not every run.
3. Through node 1 (node 3's schema is frozen and differs): `SELECT table_name, id FROM system_schema.tables WHERE
   keyspace_name = 'lab';`.

### Q40.05 — Endpoint grouping timings (lab and source)
1. On node 1: `grep -nE '192\.168\.57\.13.*(is now UP|state jump to NORMAL|handshake)' /var/log/cassandra/system.log*`
   for 2026-10-04 06:22–06:27 and 07:36–07:43, with node 1's `VersionDependentFeature` lines of the same windows.
2. Source: what triggers re-evaluating a `VersionDependentFeature` (on the downgrade WARN, on a gossip event, on a
   periodic task; which interval)? On node 1 the first "disabled" came 3 min 25 s after the downgrade WARN at the
   upgrade, but within 1 ms at the re-upgrade. Why could node 2 log no "enabled" at 07:36 and no "disabled" at 07:42?

### Q40.06 — Provenance of the Paxos capture
On node 1: `SELECT * FROM system.compaction_history WHERE keyspace_name = 'system' AND columnfamily_name = 'paxos'
ALLOW FILTERING;` (do it soon: the table keeps entries for a limited time), and the three nodes' `system.paxos`
SELECT outputs of Q39.08 if you kept them. The copied `bb-4` covers two commit-log intervals (09-28 and 10-03), so it
is a compaction output: say which sstables it replaced if the history shows it.

### Q40.07 — Accidental DDL (source only; do not try it in the lab)
In DSE 6.9.26, does dropping a table restore the previous schema version (does the schema digest include
tombstones)? After a DROP, does a DSE node that pulled the schema from a peer with a different version converge, or
keep pulling?

### Q40.08 — `health` and `active` (source)
1. Every caller of `DseState.getNodeHealth` / the health of `DseEndpointState`, and of
   `EndpointStateTrackerBase.isActive`, in `dse-db` and `dse-core`, with what each decides (Search, leases, Insights,
   load balancing, snitch, replica selection?).
2. In every preflight `gossipinfo` of Q39.01b each node shows itself with `"active":"true"` (a string, a low value
   version) and its peers with `"active":false` (a boolean, a higher version). Why? Which of the two do
   `getActiveStatus` and `isActive` read, and what sets `active` to false for a running peer?

### Q40.09 — The batchlog (source)
The `version` DSE 6.8 and 6.9 write in `system.batches` and the layout of `mutations` (the WRITES encoding of which
messaging version; also for a batch received from a peer running another version?), with file and line; whether DSE
replays a batch whose `version` differs from its own.

### Q40.10 — Repair of tables with NodeSync enabled (source)
In DSE 6.8 and 6.9, does `nodetool repair` (keyspace-wide, and naming one table) skip or reject a table whose
`nodesync` option is `{'enabled': 'true'}`, also when the NodeSync service is disabled (`nodetool nodesyncservice
disable` and `nodesync: enabled: false` in `cassandra.yaml`)? File and line, and the message DSE prints. Also: does
DSE 6.8/6.9's nodetool have `replaybatchlog`?
