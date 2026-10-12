# Answers to Q54 — T2 as in runbook 1.2 on two data centers with TLS `dc`: the echo reset (DSE 6.9.26)

| | |
|---|---|
| Questionnaire | `Q54-t2-echo-reset-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `48749214c4f` (Q49's build) |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-12 |
| Completeness | 0 of 5 sections run (section 0 stopped at step 1: all lab VMs are shut off); sections 1 to 4 not run |

---

### 0. The cluster, the build, the canaries

**Setup.** The first block of the setup ran as written; its last line was `d28713e`. The second block was loaded in the shell; it printed `lab d28713e`, the path of `AGENTS.md` and the path of the capture directory.

**Step 1 — the VMs and what each node runs. STOP: differs from the expected result.** Time 2026-10-12 11:54:59 UTC.

Expected: `7`, `7`, then `node 1: dse` to `node 6: cc5`. Seen:

* first count (all `dselab_` domains): `7`;
* second count (running `dselab_` domains): `0`;
* the six node lines were all empty (`node N: ` with no product), because ssh to every node failed.

`virsh -c qemu:///system list --all` (read-only, saved as `01-virsh-list-all.txt`) shows `dselab_dse-node-1` to `dselab_dse-node-6` and `dselab_tools-node-1`, every one `shut off`.

Nothing was started, stopped, rebuilt or destroyed. Steps 2 to 5 and sections 1 to 4 were not run.

**oom.** `oom 0-start` printed six lines `node N: kernel OOM kills ? (ssh failed)`: the nodes are not reachable, so the guests' counters could not be read.

**Host facts (read-only, saved in the section's capture directory).** The journal queries used `--utc`, so their times are UTC.

* Host `free -m` at 11:56 UTC: Mem total 31510, used 28047, free 571, available 3462; swap total 8191, used 6009.
* Host boot time printed by `uptime -s`: 2026-10-12 09:12:30, host local time (the `systemd-oomd` start in the UTC journal is 07:12:53, so local time is UTC plus 2 hours).
* Host kernel log since 2026-10-12 00:00 UTC, filtered for `oom`, `killed process`, `out of memory`: no `Killed process` line; two NVIDIA driver lines (`NVRM … Out of memory [NV_ERR_NO_MEMORY]`) at 10:13:23 and 10:43:52 UTC.
* `systemd-oomd` log: at 10:26:36 UTC it killed the cgroup scope of the IntelliJ IDEA application (`app-gnome-jetbrains-idea-…-22938.scope`) "due to memory pressure for /user.slice/user-1000.slice/user@1000.service/app.slice being 83.50% > 80.00% for > 20s with reclaim activity". No lab process is named.

Nothing in these logs names a lab VM. The cause of the six domains being shut off is not established: UNANSWERED. The files searched: host kernel journal, `systemd-oomd` journal, `virsh list --all`. No lab-side log could be read, because the guests are off.

**Why the VMs went off (added at the restart; the capture directory of the first run was renamed `0-start-stop1`, the evidence is `0-start-stop1/cause.txt`).**

* The host was rebooted: `last -x` shows a boot on Mon Oct 12 09:12 (host local time) after a shutdown from Sat Oct 10 15:49 to 09:12, and `uptime -s` prints 2026-10-12 09:12:30. This is the same boot as the one noted above.
* All seven `dselab_` domains are persistent with `Autostart: disable`, so a host reboot leaves them shut off.
* `virsh domstate --reason` prints `shut off (unknown)` for all seven: libvirt records no reason.
* The libvirt per-domain logs (`/var/log/libvirt/qemu/`) cannot be read by the lab user and `sudo` asks for a password, so the shutdown lines of the domains are UNANSWERED (files searched: `last -x`, `uptime -s`, `virsh domstate --reason`, `virsh dominfo`, the unreadable `/var/log/libvirt/qemu/`).
* The cause that fits what is readable is the host reboot with autostart disabled. It is not proven by a domain log. The earlier `systemd-oomd` and kernel lines name no lab process.


**State at the stop.** `dse-node-1..6` and `tools-node-1` shut off. Not touched.

Files: `captures/q54-6926/0-start/01-nodes.txt`, `01-virsh-list-all.txt`, `oom.txt`, `host-free.txt`, `host-boot.txt`, `host-kernel-oom.txt`, `host-systemd-oomd.txt`.

**Confidence.** HIGH for what was seen (`virsh` output); the cause is unknown.

---

### 1. to 4.

Not run (stopped in section 0, step 1).

---

### Second run (after the VMs were started again)

**Stop at the memory check, 2026-10-12 13:17 UTC. Nothing was started.** The cause step ran first (above). Then `mem 0-start 16384` printed `Mem:` total 31510, used 28830, free 373, available 2679, and `MEMORY LOW: stop` (saved as `0-start/host-free.txt`). The largest process on the host is one Java process with a resident size of about 17.5 GB (started with the `-ea` and `-XX:+UseThreadPriorities` flags); the next ones are Chrome and Slack renderers of 0.4 to 1.1 GB each. I did not stop or change any of them.

The seven VMs are still shut off. Sections 0 (second run) to 4 were not run.

**Second attempt, 2026-10-12 14:10 UTC and after.**

* 14:10 UTC: `mem 0-start 16384` printed `MEMORY OK` (available 18786). The start of the seven VMs failed for every domain with `network 'vagrant-libvirt' is not active`. `virsh net-list --all` showed `vagrant-libvirt` (bridge `virbr2`) inactive, autostart off, persistent. No VM was started; nothing was changed by the collector.
* 15:50 UTC: the owner ran `virsh -c qemu:///system net-start vagrant-libvirt`; the network is now `active`, autostart still `no`.
* 15:50 UTC: `mem 0-start 16384` printed `MEMORY LOW: stop` (available 14965). A second run 20 seconds later printed `MEMORY LOW: stop` again (available 14861). By resident size the host runs about 10.1 GB in Chrome processes, 4.4 GB in IntelliJ IDEA, 0.8 GB in Slack and 0.7 GB in Java. These are not lab processes and were not touched.

Stop and report: memory is under the 16384 needed to start the VMs. The seven VMs are still shut off. Sections 0 (second run) to 4 were not run.

**Third attempt, 2026-10-12 15:54 UTC.**

* `mem 0-start 16384` printed `MEMORY OK` (available 18067).
* The start of the seven VMs failed for every domain with `network 'test-env0' is not active`. `virsh domiflist` shows that each of the seven domains has two interfaces, on the networks `test-env0` and `vagrant-libvirt`. `vagrant-libvirt` is active (since the owner's `net-start`); `test-env0` is inactive, autostart off, persistent. No VM is running.
* Stop and report. The collector did not start the network. Sections 0 (second run) to 4 were not run.

**Start of the VMs (owner-approved), 2026-10-12.**

* 15:50 UTC: the owner ran `virsh net-start vagrant-libvirt`. 15:57 UTC: on the owner's instruction (the collector ran it), `virsh net-start test-env0` printed `Network test-env0 started`. Both networks are `active`, autostart `no`.
* 15:57 UTC: `mem 0-start 16384` printed `MEMORY OK` (available 17757). The seven VMs started (`Domain 'dselab_…' started` for each).
* Wait loop: 15:57:42 `nodes with 6 UN: 0`; 15:58:40 `0`; 15:59:27 `nodes with 6 UN: 6`. As expected.

**Section 0 again, from step 1 (2026-10-12, UTC).**

1. 15:59:32. `7`, `7`, `node 1: dse`, `node 2: dse`, `node 3: dse`, `node 4: cc5`, `node 5: cc5`, `node 6: cc5`. As expected.
2. 15:59:34. `mem 0-start 2048`: available 5529, `MEMORY OK`; six lines `node N: 6 UN`. As expected.
3. 15:59:48. `no code change since 48749214c4f`; `e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1  artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`; `1`. As expected.
4. 15:59:55 to 16:01:18. Three lines `enable_legacy_ssl_storage_port: false` (nodes 1 to 3). The three canaries started again: `recap: 1 host line(s), failed=0, unreachable=0` three times; `consistency LOCAL_QUORUM, table lab.canary, keys 500`; `consistency QUORUM, table paxos_serial.canary, keys 500`; `consistency EACH_QUORUM, table paxos_serial.canary, keys 500`; the three `conditional updates: 50 keys per lane, one round in 5` lines (serial consistency `LOCAL_SERIAL`, `SERIAL`, `SERIAL`); three `RESULT: GREEN`. As expected.
5. 16:01 to 16:05. After two minutes, `cr -e canary_mark=q54-rb1`:
   * local-quorum: `failed=0`; writes=2230, reads=2230, `write_failures=0, read_failures=0, wrong_reads=0`, `coordinator_unavailable=0`, cas_writes=457, serial_reads=557, `cas_failures=0, cas_wrong=0`; `RESULT: GREEN`.
   * quorum: `failed=0`; writes=1370, reads=1370, `write_failures=0, read_failures=0, wrong_reads=0`, `coordinator_unavailable=0`, cas_writes=292, serial_reads=342, `cas_failures=0, cas_wrong=0`; `RESULT: GREEN`.
   * each-quorum: `failed=0`; writes=1454, reads=1454, `write_failures=0, read_failures=0, wrong_reads=0`, `coordinator_unavailable=0`, cas_writes=313, serial_reads=363, `cas_failures=0, cas_wrong=0`; `RESULT: GREEN`.
   * `oom`: six lines `node N: kernel OOM kills 0`. As expected.

Section 0 (second run) is as expected. State: `dse-node-1..3` on DSE 6.9.26 (legacy port off), `dse-node-4..6` on HCD 2.0, canaries running.
