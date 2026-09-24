# Q30 — Run the lab on the collector's machine with the local DSE builds

The lab is a separate repository (`https://github.com/eolivelli/dse-to-cc5-lab`, Vagrant/libvirt +
Ansible) mounted as a git submodule at `docs/dse-to-cc5/lab`. In the Cassandra checkout run
`git submodule update --init docs/dse-to-cc5/lab` once, then work inside `docs/dse-to-cc5/lab` following
the section "Runbook for the collector's machine" of its `README.md`. Never commit inside the submodule
and never commit the submodule pointer (`git status` must not show `docs/dse-to-cc5/lab` as modified
when you commit). Nothing from the DSE tree is needed beyond the tarballs you built; never commit a tarball,
`ansible/artifacts/` or VM images anywhere. Report in `A30-….md` with the `Report` messages and the
`PLAY RECAP` of each playbook, plus `system.log` excerpts when something fails.

### Q30.01 — Phase L0 with 6.9.26
`DSE_TARBALL=<path to dse-6.9.26-0c77b67-bin.tar.gz> test-env/scripts/e2e.sh`, then `dataset.yml` and
`verify.yml`. Report the recap, `nodetool status` and `nodetool describecluster` of one node.

### Q30.02 — CC5 tarball and phase L2
Build the CC5 tarball from the `dse-to-cc5` branch with JDK 17 (`ant -Dno-checkstyle=true
-Drat.skip=true artifacts`), place it as the runbook says, bring up the three CC5 nodes
(`CC5_NODES=3 test-env/scripts/up.sh` then `playbooks/cc5.yml`). Report the recap and `nodetool status`.

### Q30.03 — Storage gates against 6.9.26
Run, in this order, and report the last `msg` of each: `rollback-format-check.yml`;
`dse-write-t-sstable.yml`; `read-dse-sstable-cold-check.yml -e lab_dse_sstable_dir=$PWD/captures/dse-t-sstable-6.9.26-0c77b67 -e lab_read_ks=test_ks_6926`.

### Q30.04 — The same with the 6.8 build you have
Tear down (`test-env/scripts/destroy.sh`), repeat Q30.01 and Q30.03 with the 6.8 tarball (keyspace
`test_ks_68` for the cold check). Report the DSE version string the lab derived from the file name.

### Q30.05 — Captures (phase L1)
On the 6.9.26 cluster: `capture-start.yml -e capture_tag=l1-6926`, run `verify.yml` and a few
`cqlsh` writes and reads at `QUORUM` from the tools box, `capture-stop.yml -e capture_tag=l1-6926`.
Commit the `.pcap` files under `docs/dse-to-cc5/collect/answers/captures/l1-6926/` in the Cassandra
repository if they are below 5 MB each; otherwise report their sizes and keep them on the machine.
