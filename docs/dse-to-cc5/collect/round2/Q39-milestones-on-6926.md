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
1. `dse-to-cc5` at `95717e0a01` or later; lab submodule at `d7ea459` or later.
2. Build HCD 2.0 from `dse-to-cc5-integration` at `0efa882080` or later (JDK 17, `ant -Dno-checkstyle=true
   -Drat.skip=true artifacts`), copy the tarball to `ansible/artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`; report
   `sha256sum`.
3. Cluster: three DSE 6.9.26 nodes, every node on DSE (`rollback-node.yml -e target=dse-node-3.lab` if node 3 runs
   HCD 2.0). `m1-prepare.yml` (NodeSync off, compression), `verify.yml -e lab_count_consistency=ALL`.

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

