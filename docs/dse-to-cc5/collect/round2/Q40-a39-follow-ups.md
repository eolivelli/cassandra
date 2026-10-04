# Q40 — Follow-ups to A39 on DSE 6.9.26 (lab and source)

**Status: READY (2026-10-04). Q40.03 has a deadline: 2026-10-08 07:35 UTC**, when the Paxos rows DSE wrote for the
data set expire; please do it first. The review of A39 is in `collect/REVIEW-ROUND3.md` (section A39).

Keep the cluster as Q39.06 left it: nodes 1 and 2 on DSE 6.9.26, node 3 on HCD 2.0 (`51d504d9c7`). **No DDL of any
kind** while the cluster is mixed (runbook §1 item 5): a table created through a DSE node changes DSE's schema version
and never reaches the HCD 2.0 node. Rules of Q30/Q34 apply (no commits in the submodule or of the pointer, no tarballs
or VM images in git). Work in `docs/dse-to-cc5/lab/ansible` as in Q39. Answer in
`collect/answers/A40-a39-follow-ups.md`; commit every output you cite under `collect/answers/captures/q40-6926/`
(A39 cited several captures that were not committed). Facts only, no DSE code.

Order: Q40.03, Q40.04, Q40.01, Q40.02, then the source questions Q40.05–Q40.09 and Q40.06.

* **Q40.01 — M2 again.** With node 3 on HCD 2.0: `DESCRIBE TABLE lab.scratch_m2` through node 1 and through node 3
  (must have `id int, ck text, s int static, v text, n bigint`, PK `(id, ck)`); if both match,
  `m2-checks.yml -e m2_scratch_table=lab.scratch_m2 -e capture_tag=m2-6926b` (start the canary first: `canary-start.yml -e canary_reset=true -e capture_tag=m2-6926b`). Commit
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
