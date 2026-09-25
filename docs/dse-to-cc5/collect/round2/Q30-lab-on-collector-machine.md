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

### Q30.04 — Captures (phase L1)
On the 6.9.26 cluster: `capture-start.yml -e capture_tag=l1-6926`, run `verify.yml` and a few
`cqlsh` writes and reads at `QUORUM` from the tools box, `capture-stop.yml -e capture_tag=l1-6926`.
Commit the `.pcap` files under `docs/dse-to-cc5/collect/answers/captures/l1-6926/` in the Cassandra
repository if they are below 5 MB each; otherwise report their sizes and keep them on the machine.

### Q30.05 — Optional, last: the same with a 6.8 build
Only if you have a 6.8 tarball and time remains: tear down (`test-env/scripts/destroy.sh`), repeat
Q30.01 and Q30.03 with it (keyspace `test_ks_68` for the cold check) and report the DSE version string
the lab derived from the file name. The 6.8 gates already passed on the project owner's lab, so this
only confirms the lab on a second host.

## Fix after the first attempt (A30, 2026-09-24)

Diagnosis accepted: Vagrant was talking to the per-user **session** daemon (images under
`~/.local/share/libvirt/images/`, private network not created, then "Network not found"); the network
you made by hand lives in the system daemon, hence the mismatch. Answers to the three questions:
1. The lab must use `qemu:///system`, always. The Vagrantfile now forces it (`lv.uri`,
   `qemu_use_session = false`), so `LIBVIRT_DEFAULT_URI` is not needed.
2. No `libvirt__network_name`: in system mode vagrant-libvirt creates the lab network itself.
3. Modular libvirt is fine as long as the **system** side is used; nothing to change in the daemons.

Do, in this order:
1. `git pull` in the Cassandra checkout, then `git submodule update --init docs/dse-to-cc5/lab` (never
   with `--remote`; it checks out the commit we pinned, `151ab86` or later). Check with
   `git -C docs/dse-to-cc5/lab log --oneline -1`.
2. Clean the first attempt: in `docs/dse-to-cc5/lab/test-env`: `vagrant destroy -f`; then
   `rm -f ~/.local/share/libvirt/images/dselab_*`;
   `virsh -c qemu:///system net-destroy lab-57; virsh -c qemu:///system net-undefine lab-57`.
3. Re-run `test-env/scripts/setup-host.sh` (it now creates the system `default` storage pool), then
   `test-env/scripts/check-host.sh` and paste its output in A30; every line must start with `ok`
   (`note`/`info` lines are fine).
4. Memory on your machine (about 16 GB free): follow the README runbook item 1, i.e. phase L0 with
   `LAB_MEM=4096 TOOLS_MEM=2048`, destroy, then the gates with
   `LAB_NODES=1 CC5_NODES=1 LAB_MEM=4096 TOOLS_ENABLED=false`. The heaps adapt to the VM size.
5. Continue with Q30.01 to Q30.04 (Q30.05 is optional); for each failure paste the exact error and the output of
   `check-host.sh` at that moment.
