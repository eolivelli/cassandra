# Q39 — Milestones M2, M3 and M5 on DSE 6.9.26 (lab), with DSE-coordinated SAI queries

**Status: READY (2026-10-03).** The stage 8 fix that makes DSE coordinate SAI queries with the plain range read is
in the build below: upgraded nodes gossip a DSE state with `dse_version` 6.8.1 (expect on each DSE node one
`Detected DSE version downgrade of a node to DSE version 6.8.1` WARN and `Endpoint grouping range read will be
disabled`).

DSE 6.9 is the release that matters (owner decision 3k), and our own lab only has 6.8.65, so every milestone is
validated on your 6.9.26 cluster with our build and the lab playbooks. Rules of Q30/Q34 apply (no commits in the
submodule or of the pointer, no tarballs or VM images in git; report outputs only). Work in
`docs/dse-to-cc5/lab/ansible`, every playbook with `-i inventories/vagrant/hosts.yml`, `export DSE_VERSION=6.9.26`
and `export LAB_INTERNODE_COMPRESSION=all`. Answer in `collect/answers/A39-milestones-on-6926.md`, outputs under
`collect/answers/captures/m2-6926/`, `m3-6926/`, `m5-6926/`. Stop at the first failing step and report it with the
last 300 lines of `system.log` of each node.

### Q39.01 — Sources, build, cluster
1. `dse-to-cc5` at the latest commit; lab submodule at `8e4948b` or later.
2. Build HCD 2.0 from `dse-to-cc5-integration` at `1c3056b3ae` or later, which contains the Paxos fix
   (`8545e7931e` does not), with JDK 17: `ant -Dno-checkstyle=true -Drat.skip=true artifacts`; copy the tarball to `ansible/artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`; report
   `sha256sum`.
3. Cluster: three DSE 6.9.26 nodes, every node on DSE (`rollback-node.yml -e target=dse-node-3.lab` if node 3 runs
   HCD 2.0). `m1-prepare.yml` (NodeSync off, compression), `verify.yml -e lab_count_consistency=ALL`.

### Q39.01b — Preflight tool on every DSE node (before any upgrade)
On each DSE node: unpack the HCD 2.0 tarball in `/tmp/hcd` (and a JDK 17 if the node has none, `JAVA_HOME` for the tool
only), `nodetool flush system_schema && nodetool flush system_auth`, then
`JAVA_HOME=<jdk17> /tmp/hcd/tools/bin/dsepreflight --nodetool /opt/dse/bin/nodetool --json /tmp/preflight-$(hostname).json`.
Copy the three JSON reports to one directory and run `/tmp/hcd/tools/bin/dsepreflight --aggregate <dir>`. Report each
node's printed summary (Result line, warnings, notes, SAI version to pin) and the aggregate result; keep the JSON files
under `captures/m2-6926/preflight/`. Expected: READY. Remove the `/tmp` copies afterwards.

### Q39.02 — Upgrade node 3 with the cluster playbook, canary on
`canary-start.yml -e canary_reset=true -e capture_tag=m2-6926`, then
`upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=m2-6926`.
Report the recap and the gate messages.

### Q39.03 — M2
`m2-checks.yml -e capture_tag=m2-6926`; then, through a **DSE coordinator** (192.168.57.11) at `CONSISTENCY ALL` and
`QUORUM`, an SAI query on the data set (`SELECT * FROM lab.types_all WHERE <indexed text column> = '<a value>'`; use
`DESCRIBE TABLE lab.types_all` to find the SAI index). Report `m2-checks.txt`'s RESULT line, the SAI query outputs,
and `grep -c 'to legacy node' /var/log/cassandra/system.log` on both DSE nodes (expected 0).

### Q39.04 — M3
`m3-checks.yml -e capture_tag=m3-6926` and `m3-hints.yml -e capture_tag=m3-6926`. Report the RESULT lines.
**Paxos state (fixed in `1c3056b3ae`):** builds before it cannot read the Paxos state DSE wrote (lab 6.8.65:
`system.paxos` rows with version 1024), so LWT checks may time out, with `AssertionError` or `VIntOutOfRangeException`
in node 3's log. With `1c3056b3ae` or later the LWT checks are expected to pass; if they fail, report it with the log
excerpts and continue (do not stop). If you already started with an older build, say which.

### Q39.05 — M5 rollback rehearsal
After at least one hour with the canary on: `canary-report.yml`, `rollback-node.yml -e target=dse-node-3.lab`,
`verify.yml -e lab_count_consistency=ALL`, `canary-report.yml`, then upgrade node 3 again with the same
`upgrade-cluster.yml` command and `canary-report.yml` once more. Report the canary totals (writes, reads, failures,
wrong reads) at each point, and `m1-logs.yml -e m1_since="<T0 of Q39.02>"`.

### Q39.06 — Leave the lab
`canary-stop.yml`; node 3 may stay on HCD 2.0. Report the final `nodetool status` from a DSE node.

### Q39.07 — DSE 6.9 features gated by version (source questions)
Upgraded nodes now gossip `dse_version` 6.8.1 (DSE kept the version a node had as DSE in `system.peers` otherwise).
1. Where do `ClusterVersionBarrier.computeClusterVersionInfo` and `DseState.getDseVersion` take a `dse_version` from
   when the gossip state has none or a null one (is it `system.peers.dse_version`)?
2. List every `VersionDependentFeature` and `ClusterVersionListener` in DSE 6.9.26 with a minimum DSE version, and
   what each one does when the cluster minimum drops from 6.9.x to 6.8.1 (stays off, switches off, refuses
   something, rewrites data?). Is any of them unsafe to switch off while it is in use?
3. Who reads `active`, `health`, `server_id` and `workloads` from `DSE_GOSSIP_STATE`, and what does DSE do with a
   node whose state has `active: true`, `workloads: Cassandra` and no `health`?
4. During Q39.02, paste from each DSE node the lines logged by `VersionDependentFeature` and `ClusterVersionBarrier`
   after node 3's switch.

### Q39.08 — DSE 6.9 Paxos state (source questions and a capture) — please do this one early
The fix (`1c3056b3ae`) assumes that DSE 6.9 stores 1280 (6.9.0–6.9.6) or 1536 (6.9.7+) with the DSE_68 layout; this
capture confirms or refutes it. On 6.8.65 DSE writes `system.paxos` rows with `proposal_version` and
`most_recent_commit_version` = 1024.
1. Source: which value does DSE 6.9.26 store in those columns (and 6.8.x), and in which serialization are
   `proposal` / `most_recent_commit` encoded (the DSE internal format of that messaging version, as in its commit log
   and hints)? Which other system tables store a serialization version next to serialized data (`system.batches`,
   `system.paxos_repair_history`, others), and with which values?
2. Lab capture, while every node runs DSE 6.9.26 (before Q39.02, or after rolling node 3 back): through a DSE node run
   `CONSISTENCY QUORUM; INSERT INTO lab.lwt (...) VALUES (...) IF NOT EXISTS;` for three new keys (use `DESCRIBE TABLE
   lab.lwt` for the columns), then on each DSE node `nodetool flush system paxos` and
   `SELECT row_key, cf_id, proposal_ballot, proposal, proposal_version, most_recent_commit_at, most_recent_commit,
   most_recent_commit_version FROM system.paxos;`
   (paste the output), and copy the `system/paxos-*` sstable files of one node to
   `collect/answers/captures/dse-6.9.26-0c77b67/paxos/` (they are small; keep the directory name). Delete the three keys
   afterwards (`DELETE ... IF EXISTS` is fine).

