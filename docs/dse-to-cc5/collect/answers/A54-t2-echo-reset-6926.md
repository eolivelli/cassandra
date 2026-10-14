# Answers to Q54 — T2 as in runbook 1.2 on two data centers with TLS `dc`: the echo reset (DSE 6.9.26)

| | |
|---|---|
| Questionnaire | `Q54-t2-echo-reset-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `48749214c4f` (Q49's build) |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-13 |
| Completeness | all sections run: 0, 1a, 1b, 1 (third run complete), 2, 3, 4; section 1 stopped twice before (a lab bug each time); unanswered: why T2 counted `dse-node-3` as "UN without a reset line", why one of two expected handshake ERROR lines was logged on `dse-node-5` in section 1 |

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

---

### 1. The rollback of `dse-node-5` with T2 as in runbook 1.2 (DSE's legacy port off)

**STOP at step 2 (the rollback, run once). Differs from the expected result.** No rollback was run a second time.

1. Step 1, 16:05 UTC: `mem 1-rollback 2048` printed `MEMORY OK` (available 4694). As expected.
2. Step 2: the rollback started at 2026-10-12 16:06:42 UTC and ended at 16:07:25 UTC (43 seconds, not about 15 minutes). The recap line was `recap: 1 host line(s), FAILED or UNREACHABLE: dse-node-5.lab`; the play recap for `dse-node-5.lab` reads `ok=28 changed=4 unreachable=0 failed=1 skipped=22`. Expected `failed=0`.

What the output (`1-rollback/02-rollback.txt`) shows, in order:

* The first checks passed (`All assertions passed` several times). The hints check printed `This node does not have any pending hints` and `HCD 2.0 hints files left=0`.
* The play took client traffic off `dse-node-5`, waited 15 seconds for hints, then drained and stopped HCD 2.0 on it (`Drain and stop CC5`): the drain and the stop are `changed`, and the wait for the CQL port to close is `ok`.
* The next task that ran was named `Step 6: every other node UN in each coordinator's view (every other replica up)`. It failed with the message `Task failed: 'item' is undefined`, at `rollback-node.yml` line 633 of the lab at `d28713e`. The task sets its delegate host from a loop item, and the playbook's own text shows it also has a retry loop with an `until` condition (30 retries, delay 10). The error is a templating error of the playbook, not a cluster error: it was raised at once, without any retry.
* The play ended there. The rollback never reached `T0`, `T1`, `T2` or `T3`: `t2 02-rollback.txt` printed nothing, there is no `T2 (3bc)` line, no `t2.txt`, no log lines, and no capture directory `q54-dc-rb1` exists in the lab's captures.

**State after the stop (read-only checks, 16:07 UTC).**

* `oom 1-rollback`: six lines `node N: kernel OOM kills 0`.
* `dse-node-5`: HCD 2.0 stopped (`cc5` inactive) and DSE not started (`dse` inactive); no listener on 7000, 7001 or 9042. It was not switched to DSE. From `dse-node-1`, `nodetool status` shows `dse-node-5` (192.168.57.15) as `DN` and the other five nodes `UN`.
* The canaries are still running, with `dse-node-5` stopped.
* Nothing was restarted, rolled back or recovered. No request failure was seen (no kernel log was needed).

Sections 2 to 4 were not run. The unanswered questions of Q54 (T2's list, the echo reset, the `T2 (3bc)` line and its `t2.txt`) are UNANSWERED: they depend on a rollback that stopped before T0. The lab at `d28713e` needs a fix to the Step 6 task of `rollback-node.yml` (or a different Ansible version) before this section can run; I did not change the lab.

Files: `captures/q54-6926/1-rollback-stop1/` (the capture directory of this first run was renamed from `1-rollback` at the restart of 2026-10-13) (`01-rollback-start.txt`, `02-rollback.txt`, `02a-rollback-end.txt`, `03-status-after-stop-n1.txt`, `03-node5-state.txt`, `oom.txt`, `host-free.txt`).

**Confidence.** HIGH for what was seen. The cause is the playbook's templating error as printed; I did not test why it fails.

#### Second run (lab `43f35f0`)

The one-time exception of the owner (2026-10-13) was used: this is the only second run of `rollback-node.yml`. **It stopped, so it is a plain stop and report; no further exception.** Times are UTC.

1. Step 1, 10:51 UTC: `mem 1-rollback 2048` printed `MEMORY OK` (available 14435). As expected.
2. Step 2: started 2026-10-13 10:52:23, ended 10:54:37 (2 minutes 14 seconds; expected about 15 minutes). `recap: 1 host line(s), FAILED or UNREACHABLE: dse-node-5.lab`; the play recap reads `ok=67 changed=16 unreachable=0 failed=1 skipped=36 rescued=1 ignored=1`. Expected `failed=0`.

**What the output (`1-rollback-stop2/02-rollback.txt`) shows, in order**

* The lab step 6 that failed in the first run passed. The play drained and stopped HCD 2.0, restored DSE's files, started DSE at `2026-10-13T10:53:14Z` (the time the playbook took from the node's clock).
* `t2 02-rollback.txt` printed nine lines: the four T0/T1 lines below, then `T2: stop (no NORMAL line)`, the stop message three times and the `T2 (3bc)` line. (An earlier sentence of mine, in a note made before I ran it from the right directory, said it printed nothing; that was wrong.) The T0 and T1 messages were: `T0 start_native_transport was true, set to false`; `T1 statusbinary not running`; `internode_encryption dc, listening on storage_port 7000 only: the case of runbook section 4 applies`; `LISTEN 0      500    192.168.57.15:7000 0.0.0.0:*`. As expected.
* T2 ran (task `T2: runbook 1.2 (lab_rollback_t2_mode=echo_reset)`, included from `tasks/t2-echo-reset.yml`). Its first task, the wait for the node's own `NORMAL` line, returned `none`, and the task `T2: stop (no NORMAL line)` failed with this message, which is also the stop message of the whole rollback:
```
T2 (3az): no "Node /192.168.57.15 state jump to NORMAL" line in /var/log/cassandra/system.log within 600 s of DSE's start (2026-10-13T10:53:14Z); the runbook stops here and reports to the upgrade owner. No DSE node was restarted.
```
* The playbook added: "Now on dse-node-5.lab: dse active; statusbinary not running; start_native_transport: false. The restore is done; do not run the rollback again. Client traffic stays off here: T3 by hand once the owner agrees …".
* **The `T2 (3bc)` line, in full:**
```
T2 (3bc) on dse-node-5.lab: check not reached (NORMAL line not found within 600 s of the start); list: not reached; freed by reset: not reached; restarted: not reached; no-echo candidates: not reached; candidates after the reset wait: not reached; UN without a reset line: not reached; not restarted (UN at the re-check): not reached; upgraded in the list: not reached; T3: not reached; outcome: stopped (T2 (3az): no "Node /192.168.57.15 state jump to NORMAL" line in /var/log/cassandra/system.log within 600 s of DSE's start (2026-10-13T10:53:14Z); the runbook stops here and reports to the upgrade owner); clocks: [log] the rolled-back node's log, [node] the node's own clock, [ctl] the controller's
```
* `t2.txt` (the whole content; it was found in the lab's capture directory, `q54-dc-rb1/rollback-dse-node-5.lab/20261013T105226Z/`), first lines:
```
T2 (3bc) on dse-node-5.lab: check not reached (NORMAL line not found within 600 s of the start); …; outcome: stopped (…)
stop: T2 (3az): no "Node /192.168.57.15 state jump to NORMAL" line in /var/log/cassandra/system.log within 600 s of DSE's start (2026-10-13T10:53:14Z); the runbook stops here and reports to the upgrade owner. No DSE node was restarted. Now on dse-node-5.lab: dse active; statusbinary not running; start_native_transport: false. …
mode echo_reset; DSE started 2026-10-13T10:53:14Z; NORMAL line none; check -
```
  (the full file is in `1-rollback-stop2/lab/q54-dc-rb1/…/t2.txt` after the `ci` line of the second run).
* The log capture ran after the failure (12 `.log.gz` files in the lab's capture directory). The task `Logs: report (and decision 3al's handshake ERROR lines since DSE's start)` failed with `No first item, sequence was empty` and was ignored (`...ignoring`); it printed no `dse-node-N…: system.log <n> lines` lines.

**Facts that do not fit together (read-only checks, 14:58 to 15:03 UTC; nothing changed)**

1. `dse-node-5`'s own `system.log` has the line the T2 step wanted: `INFO  [DSE main thread] 2026-10-13 10:54:07,545  StorageService.java:3320 - Node /192.168.57.15 state jump to NORMAL` (the node's zone is UTC). That is 53 seconds after the start time the playbook took, and 30 seconds before the play ended.
2. The play ended 10:54:37, after about 83 seconds from the start; the wait for the line is allowed 600 seconds. So the wait returned `none` long before its deadline.
3. The lab's own script (`playbooks/files/t2_logs.py`, command `normal`), copied by hand to `dse-node-5` and run with the start epoch of the rollback, the node's address and a deadline 5 seconds ahead, printed `normal=none` when run as the `vagrant` user, and `normal=2026-10-13T10:54:07.545Z` with `sudo`. The directory `/var/log/cassandra` has mode `drwxr-x---`, owner `cassandra`; the `vagrant` user gets `Permission denied` on `system.log`. In the playbook, the play has `become: true`, so I expected the same result as with `sudo`; I did not find why it returned `none`. I did not read more of the lab than the lines cited here, and I did not rerun anything.
4. The cause of the early `none` is therefore **UNANSWERED**. Two readings fit the facts and neither was tested: the script ran without the rights to read the log, or its time test dropped the line. I make no claim between them.

**State after the stop (read-only checks, 14:57 to 15:03 UTC)**

* `oom 1-rollback-stop2`: six lines `node N: kernel OOM kills 0`. No request failure was reported, so no host kernel log was saved.
* `nodetool status` on each node (`1-rollback-stop2/04-views-after-stop.txt`): `node 1 (dse): 6 UN`, `node 2 (dse): 6 UN`, `node 3 (dse): 6 UN`, `node 4 (cc5): 6 UN`, `node 5 (dse): 6 UN`, `node 6 (cc5): 6 UN`; no `DN` on any line. `statusbinary` on `dse-node-5`: `not running` (client traffic is off there by the playbook's T0).
* `dse-node-5` runs DSE 6.9.26 with `start_native_transport: false`; the canaries are running; `dse-node-4` and `dse-node-6` are on HCD 2.0.
* The stale-view rule of the 2026-10-13 version of Q54 did not apply (every node shows `6 UN`).

T3 was not run and the client port of `dse-node-5` was not enabled (the playbook says T3 is done by hand once the owner agrees). Sections 2 to 4 were not run. The unanswered questions of Q54 (T2's list, the echo reset, T3) stay UNANSWERED: T2 did not get past its first wait.

Files: `captures/q54-6926/1-rollback-stop2/` (`01-rollback-start.txt`, `02-rollback.txt`, `02a-rollback-end.txt`, `04-status-after-stop-n1.txt` to `-n6.txt`, `04-views-after-stop.txt`, `oom.txt`, `host-free.txt`) and `1-rollback-stop2/lab/q54-dc-rb1/` (the lab's capture directory with `t2.txt` and the twelve log files). The capture directory of this second run is now `1-rollback-stop2` (renamed at the start of section 1b). `1-rollback-stop2/lab/q54-dc-rb1/` holds `t2.txt` and the twelve log files (copied when this run was committed); the lab's own capture directory of the run, with the same files, is in `1b-prep/lab/q54-dc-rb1-stop2/`.

**Confidence.** HIGH for what was seen. The reason T2 found no `NORMAL` line is not established.

#### Third run (lab `080b439`)

The owner's exception for a third run (after section 1b). **It completed: `outcome: done`.** Times are UTC.

1. Step 1, 15:58 UTC: `mem 1-rollback 2048` printed `MEMORY OK` (available 7524). As expected.
2. Step 2: started 2026-10-13 15:59:32, ended 16:03:56 (4 minutes 24 seconds). `recap: 1 host line(s), failed=0, unreachable=0`; the play recap for `dse-node-5.lab` reads `ok=89 changed=18 unreachable=0 failed=0 skipped=72 rescued=0 ignored=0`. As expected.

**T0 and T1 (as printed):**
```
T0 start_native_transport was true, set to false
T1 statusbinary not running
internode_encryption dc, listening on storage_port 7000 only: the case of runbook section 4 applies
LISTEN 0      500    192.168.57.15:7000 0.0.0.0:*
```

**T2's check and views (as printed):**
```
T2 check at 2026-10-13T16:01:25.599Z [node] (NORMAL line at 2026-10-13T16:01:15.592Z [log], + 10 s); DSE started at 2026-10-13T16:00:22Z [node]
dse-node-5.lab's view: DN 192.168.57.11, UN 192.168.57.12, DN 192.168.57.13, UN 192.168.57.14, UN 192.168.57.15, UN 192.168.57.16
list (DN in dse-node-5.lab's view): dse-node-1.lab, dse-node-3.lab; DSE: dse-node-1.lab, dse-node-3.lab; upgraded: none; down: none
```
The `view of dse-node-5.lab (dc node product state UTC [node])` lines are in `t2.txt` below (`dse-node-1.lab` DN 16:01:32, `dse-node-2.lab` UN 16:01:36, `dse-node-3.lab` DN 16:01:39, `dse-node-4.lab` UN 16:01:42, `dse-node-6.lab` UN 16:01:45).

**The `T2 (3bc)` line, in full:**
```
T2 (3bc) on dse-node-5.lab: check 2026-10-13T16:01:25.599Z [node] (NORMAL line 2026-10-13T16:01:15.592Z [log]); list: dse-node-1.lab, dse-node-3.lab; freed by reset: dse-node-1.lab (first failed echo 2026-10-13T16:01:01.057Z [log], reset 2026-10-13T16:02:47.855Z [log], view 2026-10-13T16:02:54.325Z UN [node]); restarted: none; no-echo candidates: none; candidates after the reset wait: none; UN without a reset line: dse-node-3.lab (first failed echo 2026-10-13T16:01:01.059Z [log], no reset line, view 2026-10-13T16:02:54.325Z UN [node]); not restarted (UN at the re-check): none; upgraded in the list: none; T3: P1 passed; polls per node until its view showed every node UN (10 s apart, in turn): dse-node-1.lab 1, dse-node-2.lab 1, dse-node-3.lab 1, dse-node-4.lab 1, dse-node-5.lab 1, dse-node-6.lab 1; outcome: done; clocks: [log] the rolled-back node's log, [node] the node's own clock, [ctl] the controller's
```

**The whole `t2.txt`** (`1-rollback/lab/q54-dc-rb1/rollback-dse-node-5.lab/20261013T155935Z/t2.txt`):
```
T2 (3bc) on dse-node-5.lab: check 2026-10-13T16:01:25.599Z [node] (NORMAL line 2026-10-13T16:01:15.592Z [log]); list: dse-node-1.lab, dse-node-3.lab; freed by reset: dse-node-1.lab (first failed echo 2026-10-13T16:01:01.057Z [log], reset 2026-10-13T16:02:47.855Z [log], view 2026-10-13T16:02:54.325Z UN [node]); restarted: none; no-echo candidates: none; candidates after the reset wait: none; UN without a reset line: dse-node-3.lab (first failed echo 2026-10-13T16:01:01.059Z [log], no reset line, view 2026-10-13T16:02:54.325Z UN [node]); not restarted (UN at the re-check): none; upgraded in the list: none; T3: P1 passed; polls per node until its view showed every node UN (10 s apart, in turn): dse-node-1.lab 1, dse-node-2.lab 1, dse-node-3.lab 1, dse-node-4.lab 1, dse-node-5.lab 1, dse-node-6.lab 1; outcome: done; clocks: [log] the rolled-back node's log, [node] the node's own clock, [ctl] the controller's
mode echo_reset; DSE started 2026-10-13T16:00:22Z; NORMAL line 2026-10-13T16:01:15.592Z; check 2026-10-13T16:01:25.599Z
wait for the NORMAL line: normal=2026-10-13T16:01:15.592Z
wait for the NORMAL line: normal_epoch=1791907275.592
wait for the NORMAL line: found_at=2026-10-13T16:01:15.636Z
view of dse-node-5.lab: DN 192.168.57.11
view of dse-node-5.lab: UN 192.168.57.12
view of dse-node-5.lab: DN 192.168.57.13
view of dse-node-5.lab: UN 192.168.57.14
view of dse-node-5.lab: UN 192.168.57.15
view of dse-node-5.lab: UN 192.168.57.16
view of dse-node-5.lab from dc1 dse-node-1.lab: dse DN 16:01:32
view of dse-node-5.lab from dc1 dse-node-2.lab: dse UN 16:01:36
view of dse-node-5.lab from dc1 dse-node-3.lab: dse DN 16:01:39
view of dse-node-5.lab from dc2 dse-node-4.lab: cc5 UN 16:01:42
view of dse-node-5.lab from dc2 dse-node-6.lab: cc5 UN 16:01:45
event 2026-10-13T16:01:47.644Z check debug.log lines since the start: 2099
event 2026-10-13T16:01:47.645Z echo 192.168.57.11 first failed echo reply at 2026-10-13T16:01:01.057Z (3 line(s) at the check)
event 2026-10-13T16:01:47.645Z echo 192.168.57.13 first failed echo reply at 2026-10-13T16:01:01.059Z (3 line(s) at the check)
event 2026-10-13T16:01:47.645Z wait 192.168.57.11 192.168.57.13 until 2026-10-13T16:11:15.592Z (the NORMAL line + 600 s)
event 2026-10-13T16:02:51.621Z reset 192.168.57.11 line at 2026-10-13T16:02:47.855Z
event 2026-10-13T16:02:54.325Z view 192.168.57.11 UN after the reset line
event 2026-10-13T16:02:54.325Z view 192.168.57.13 UN without a reset line
event 2026-10-13T16:02:54.325Z end of the reset wait
result 192.168.57.11 freed first_echo_failure=2026-10-13T16:01:01.057Z reset=2026-10-13T16:02:47.855Z view=2026-10-13T16:02:54.325Z/UN
result 192.168.57.13 un-no-reset first_echo_failure=2026-10-13T16:01:01.059Z reset=- view=2026-10-13T16:02:54.325Z/UN
end=2026-10-13T16:02:54.325Z
```

**T3 (as printed):** `P1 passed; polls per node until its view showed every node UN (10 s apart, in turn): dse-node-1.lab 1, dse-node-2.lab 1, dse-node-3.lab 1, dse-node-4.lab 1, dse-node-5.lab 1, dse-node-6.lab 1`. No `T3 (runbook 1.2, the second case …)` line.

**What T2 decided (the questionnaire asks to see it).**

1. The rolled-back node's own view at the check listed two DSE nodes as `DN`: `dse-node-1` (`.11`) and `dse-node-3` (`.13`). The two HCD 2.0 nodes and `dse-node-2` were `UN`.
2. The `debug.log` of `dse-node-5` has `Failed to receive echo reply from /192.168.57.11` and from `/192.168.57.13` first at 16:01:01.057 and 16:01:01.059 (3 lines each at the check), then about every 10 seconds.
3. `dse-node-5` logged the reset for `.11` at 16:02:47.855 (WARN `Resetting connection pool to /192.168.57.11, too many failed echo attempts: 11.  This usually indicates a network issue.`) and for `.13` at 16:02:51.855 (same text with `.13`).
4. T2's wait ended at 16:02:54.325, 1 minute 14 seconds before its 600-second bound. At that time `dse-node-5`'s view showed `.11` `UN` after its reset line (`freed by reset`) and `.13` `UN` too. T2 recorded `.13` as "UN without a reset line" (the event `view 192.168.57.13 UN without a reset line` at 16:02:54.325). `dse-node-5`'s own `system.log` has the reset WARN for `.13` at 16:02:51.855, 2.5 seconds before that event. Why T2 did not count that line is **UNANSWERED** (I did not read the lab's script for it; the two clocks involved are the log's and the node's, and the log lines are in the node's zone, UTC).
5. Candidates for a restart: none. Nodes restarted by T2: none. The restart gate was not used. P1 passed at the first poll for all six nodes.

**The log lines (as printed):**
```
logs of the rollback window (from a minute before its start, 20261013T155935Z [ctl]) in …/lab/captures/q54-dc-rb1/rollback-dse-node-5.lab/20261013T155935Z/logs/
dse-node-1.lab: system.log 400 lines, debug.log 1592 lines, dse; 3al: 0 handshake ERROR line(s) since dse-node-5.lab's DSE start
dse-node-2.lab: system.log 245 lines, debug.log 955 lines, dse; 3al: 0 handshake ERROR line(s) since dse-node-5.lab's DSE start
dse-node-3.lab: system.log 407 lines, debug.log 1610 lines, dse; 3al: 0 handshake ERROR line(s) since dse-node-5.lab's DSE start
dse-node-4.lab: system.log 77 lines, debug.log 633 lines, cc5; 3al: 0 handshake ERROR line(s) since dse-node-5.lab's DSE start
dse-node-5.lab: system.log 811 lines, debug.log 2585 lines, dse; 3al: 1 handshake ERROR line(s) since dse-node-5.lab's DSE start FLAG (3al: 2 upgraded node(s), one each expected)
dse-node-6.lab: system.log 62 lines, debug.log 613 lines, cc5; 3al: 0 handshake ERROR line(s) since dse-node-5.lab's DSE start
```
The `FLAG` is **(report and continue)**: the questionnaire expected `2` on `dse-node-5` and the count is `1`. The one line, in `dse-node-5`'s `system.log`, is `ERROR [CoreThread-0] 2026-10-13 16:00:49,053  InboundHandshakeHandler.java:124 - Unexpected error while negotiating internode protocol handshake`, followed by an `IndexOutOfBoundsException` (`readerIndex(13) + length(16) exceeds writerIndex(19)`). I did not look for a second line or for why only one was logged; that is **UNANSWERED**.

**Step 3 (after it):**

* `verify.yml`: `recap: 7 host line(s), failed=0, unreachable=0`. As expected.
* `cr -e canary_since=q54-rb1c -e canary_mark=q54-legacy`:

| canary | recap | totals | RESULT |
|---|---|---|---|
| local-quorum | failed=0, unreachable=0 | writes 10560, reads 10560, write_failures 0, read_failures 0, wrong_reads 0, coordinator_unavailable 1, cas_writes 2640, serial_reads 2639, cas_failures 0, cas_wrong 0 | RED: coordinator dse-node-5.lab unavailable 1 time(s) |
| quorum | failed=0, unreachable=0 | writes 5642, reads 5642, failures 0, wrong_reads 0, coordinator_unavailable 1, cas_writes 1409, serial_reads 1410, cas_failures 0, cas_wrong 0 | RED: coordinator dse-node-5.lab unavailable 1 time(s) |
| each-quorum | failed=0, unreachable=0 | writes 5635, reads 5635, failures 0, wrong_reads 0, coordinator_unavailable 1, cas_writes 1409, serial_reads 1409, cas_failures 0, cas_wrong 0 | RED: coordinator dse-node-5.lab unavailable 1 time(s) |

  As expected (RED only for `dse-node-5`; no node restarted by T2 or T3).
* The TLS check: `recap: 6 host line(s), failed=0, unreachable=0`, and six lines:
```
dse-node-1.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port false, listening on [7000], sees 6 node(s) UN, connected to 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.14:7001 192.168.57.15:7000 192.168.57.16:7001; captures/q54-dc-tls1/tls-dse-node-1.lab.txt
dse-node-2.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port false, listening on [7000], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.13:7000 192.168.57.14:7001 192.168.57.15:7000 192.168.57.16:7001; captures/q54-dc-tls1/tls-dse-node-2.lab.txt
dse-node-3.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port false, listening on [7000], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.14:7001 192.168.57.15:7000 192.168.57.16:7001; captures/q54-dc-tls1/tls-dse-node-3.lab.txt
dse-node-4.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q54-dc-tls1/tls-dse-node-4.lab.txt
dse-node-5.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port false, listening on [7000], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.16:7000; captures/q54-dc-tls1/tls-dse-node-5.lab.txt
dse-node-6.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q54-dc-tls1/tls-dse-node-6.lab.txt
```
* `find … -name t2.txt`: the file above (27 lines). `find … -name '*.log.gz' | wc -l`: `12`. `oom 1-rollback`: six lines `node N: kernel OOM kills 0`.

State: `dse-node-5` runs DSE 6.9.26 (legacy port off, `start_native_transport: true`, client port on); `dse-node-1..3` DSE 6.9.26; `dse-node-4` and `dse-node-6` HCD 2.0; canaries running; mark `q54-legacy` set.

**Confidence.** HIGH for the lines above (pasted). The reason `.13` was counted "UN without a reset line" and the count of one handshake ERROR line are not established.

### 1b. T3 by hand, then `dse-node-5` on HCD 2.0 again (second restart of 2026-10-13)

`D=1b-prep`. Times are UTC.

1. 15:39 UTC. Lab at `080b439`; the capture directory `1-rollback` was renamed `1-rollback-stop2`; the lab's capture directory `q54-dc-rb1` was renamed `q54-dc-rb1-stop2`. `mem 1b-prep 2048` printed `MEMORY OK` (available 7698). As expected.
2. The bug on the node. The script `playbooks/files/t2_logs.py normal` was run on `dse-node-5` with Ansible (`-b`, as root) for the second rollback's start time (2026-10-13T10:53:14Z, epoch 1791888794) and deadline 0. Output of `grep -oE 'normal=…'` from `02-normal-script.txt`: `normal=2026-10-13T10:54:07.545Z
` (the `
` is present as written). Count of lines matching `"normal=2026-10-13T10:54:07.545Z"` in the output: `1`. As expected.
3. T3's P1 check by hand: the wait printed its first and only line `15:40:28 nodes with 6 UN: 6`. As expected.
4. T3's end by hand:
   * `nodetool enablebinary` on `dse-node-5`: no output. `statusbinary` after 5 seconds: `running`.
   * `start_native_transport: true` (`sed -i` on node 5, then `grep`): `start_native_transport: true`.
   * `sleep 120; cr -e canary_since=q54-rb1b -e canary_mark=q54-rb1c-up`, three lines:

| canary | recap | RESULT |
|---|---|---|
| local-quorum | failed=0, unreachable=0 | RED: coordinator dse-node-5.lab was unavailable 1 time(s) |
| quorum | failed=0, unreachable=0 | RED: coordinator dse-node-5.lab was unavailable 1 time(s) |
| each-quorum | failed=0, unreachable=0 | RED: coordinator dse-node-5.lab was unavailable 1 time(s) |

   `write_failures=0, read_failures=0, wrong_reads=0, cas_failures=0, cas_wrong=0` on all three. As expected (RED only for `dse-node-5`).
5. `dse-node-5` upgraded again. `failed=0`. `Upgraded 1 node(s): ['dse-node-5.lab']. Reports in captures/q54-dc/; last canary mark after-dse-node-5.lab.`. `RESULT: GREEN`. Then `cr -e canary_since=q54-rb1c-up -e canary_mark=q54-rb1c`:

| canary | recap | RESULT |
|---|---|---|
| local-quorum | failed=0, unreachable=0 | RED: coordinator dse-node-5.lab was unavailable 1 time(s) |
| quorum | failed=0, unreachable=0 | RED: coordinator dse-node-5.lab was unavailable 1 time(s) |
| each-quorum | failed=0, unreachable=0 | RED: coordinator dse-node-5.lab was unavailable 1 time(s) |

   `wrong_reads=0, cas_wrong=0` everywhere. `oom 1b-prep`: six lines `node N: kernel OOM kills 0`. As expected.

State: `dse-node-1..3` DSE 6.9.26 (legacy port off), `dse-node-4..6` HCD 2.0, all six `6 UN`, canaries running. Mark `q54-rb1c` set.

### 2. DSE's legacy port on, then `dse-node-5` upgraded again

Times are UTC.

1. Step 1: `mem 2-legacy 2048` printed `MEMORY OK` (available 13592).
2. Step 2 (`LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true ansible-playbook … internode-tls-apply.yml`): `recap: 6 host line(s), failed=0, unreachable=0`. Four lines (nodes 1, 2, 3, 5): `enable_legacy_ssl_storage_port true, restarted (settings changed); sees every node UN`. Four lines `enable_legacy_ssl_storage_port: true` from the `grep`. Canaries `cr -e canary_since=q54-legacy -e canary_mark=q54-reupgrade`, all three: `write_failures=0, read_failures=0, wrong_reads=0, cas_failures=0, cas_wrong=0`, RED only for coordinators `dse-node-1.lab`, `dse-node-2.lab`, `dse-node-3.lab` and `dse-node-5.lab` each unavailable 1 time. As expected.
3. Step 3 (`upgrade-cluster.yml`, then canaries): `recap: 7 host line(s), failed=0, unreachable=0`. `Upgraded 1 node(s): ['dse-node-5.lab'].`. `RESULT: GREEN` from `canary-after-dse-node-5.lab.txt`. Then `cr -e canary_since=q54-reupgrade -e canary_mark=q54-rb2`: all three canaries `write_failures=0, read_failures=0, wrong_reads=0, cas_failures=0, cas_wrong=0`, RED only for `dse-node-5.lab` unavailable 1 time. `oom 2-legacy`: six lines `node N: kernel OOM kills 0`. As expected.

### 3. The rollback of `dse-node-5` with DSE's legacy port on (T2 must not apply)

Times are UTC.

1. Step 1: `mem 3-rollback 2048` printed `MEMORY OK` (available 12603).
2. Step 2: started 2026-10-13 16:32:40, ended 16:35:13 (2 minutes 33 seconds). `recap: 1 host line(s), failed=0, unreachable=0`. The `t2` lines, as printed:
```
T0 start_native_transport was true, set to false
T1 statusbinary not running
listening on ssl_storage_port 7001: the case of runbook section 4 does not apply
LISTEN 0      500    192.168.57.15:7001 0.0.0.0:*
LISTEN 0      500    192.168.57.15:7000 0.0.0.0:*
T2 skipped: the case of runbook section 4 does not apply (T1 line above); T3 follows.
P1 passed; polls per node until its view showed every node UN (10 s apart, in turn): dse-node-1.lab 2, dse-node-2.lab 1, dse-node-3.lab 1, dse-node-4.lab 1, dse-node-5.lab 1, dse-node-6.lab 1
```
The summary line:
```
T2 on dse-node-5.lab: skipped (the case of runbook section 4 does not apply, T1); T3: P1 passed; polls per node until its view showed every node UN (10 s apart, in turn): dse-node-1.lab 2, dse-node-2.lab 1, dse-node-3.lab 1, dse-node-4.lab 1, dse-node-5.lab 1, dse-node-6.lab 1; outcome: done
```
The log lines:
```
logs of the rollback window (from a minute before its start, 20261013T163243Z [ctl]) in …/lab/captures/q54-dc-rb2/rollback-dse-node-5.lab/20261013T163243Z/logs/
dse-node-1.lab: system.log 223 lines, debug.log 714 lines, dse; 3al: 0 handshake ERROR line(s) since dse-node-5.lab's DSE start
dse-node-2.lab: system.log 229 lines, debug.log 882 lines, dse; 3al: 0 handshake ERROR line(s) since dse-node-5.lab's DSE start
dse-node-3.lab: system.log 63 lines, debug.log 447 lines, dse; 3al: 0 handshake ERROR line(s) since dse-node-5.lab's DSE start
dse-node-4.lab: system.log 60 lines, debug.log 586 lines, cc5; 3al: 0 handshake ERROR line(s) since dse-node-5.lab's DSE start
dse-node-5.lab: system.log 757 lines, debug.log 2490 lines, dse; 3al: 2 handshake ERROR line(s) since dse-node-5.lab's DSE start
dse-node-6.lab: system.log 62 lines, debug.log 593 lines, cc5; 3al: 0 handshake ERROR line(s) since dse-node-5.lab's DSE start
```
No T2 restart. As expected (`dse-node-5`: `2`, the others `0`; no `FLAG`).
3. Step 3: `verify.yml` `recap: 7 host line(s), failed=0, unreachable=0`. `cr -e canary_since=q54-rb2 -e canary_mark=q54-finish`: all three canaries `write_failures=0, read_failures=0, wrong_reads=0, cas_failures=0, cas_wrong=0` (local-quorum writes 8168, reads 8168; quorum 4333; each-quorum 4353), RED only for `dse-node-5.lab` unavailable 1 time. TLS check `recap: 6 host line(s), failed=0, unreachable=0`, six lines:
```
dse-node-1.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.14:7001 192.168.57.15:7001 192.168.57.16:7001; captures/q54-dc-tls2/tls-dse-node-1.lab.txt
dse-node-2.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.14:7001 192.168.57.15:7001 192.168.57.16:7001; captures/q54-dc-tls2/tls-dse-node-2.lab.txt
dse-node-3.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.14:7000 192.168.57.14:7001 192.168.57.15:7001 192.168.57.16:7001; captures/q54-dc-tls2/tls-dse-node-3.lab.txt
dse-node-4.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q54-dc-tls2/tls-dse-node-4.lab.txt
dse-node-5.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.11:7001 192.168.57.12:7001 192.168.57.13:7001 192.168.57.14:7000 192.168.57.16:7000; captures/q54-dc-tls2/tls-dse-node-5.lab.txt
dse-node-6.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q54-dc-tls2/tls-dse-node-6.lab.txt
```
The first `find` (a `t2.txt`) printed nothing; the second printed `12`. `oom 3-rollback`: six lines `node N: kernel OOM kills 0`. As expected.

### 4. `dse-node-5` upgraded again; the canaries stopped

Times are UTC.

1. Step 1: `mem 4-finish 2048` printed `MEMORY OK` (available 12459).
2. Step 2: `recap: 7 host line(s), failed=0, unreachable=0`. `Upgraded 1 node(s): ['dse-node-5.lab']. Reports in captures/q54-dc/; last canary mark after-dse-node-5.lab.`. `RESULT: GREEN`. As expected.
3. Step 3: the three canaries stopped, each `recap: 1 host line(s), failed=0, unreachable=0`. Final lines as printed:

| canary | totals | RESULT |
|---|---|---|
| local-quorum | writes 1211251, reads 1211250, write_failures 8458, read_failures 8459, wrong_reads 0, coordinator_unavailable 13, cas_writes 301602, serial_reads 302295, cas_failures 2633, cas_wrong 0 | RED: write_failures 8458; read_failures 8459; cas_failures 2633; coordinators `dse-node-1.lab` 1 time, `dse-node-2.lab` 1, `dse-node-3.lab` 2, `dse-node-5.lab` 8, `dse-node-6.lab` 1 |
| quorum | writes 641066, reads 641067, write_failures 4439, read_failures 4438, wrong_reads 0, coordinator_unavailable 13, cas_writes 159312, serial_reads 159548, cas_failures 1827, cas_wrong 0 | RED: write_failures 4439; read_failures 4438; cas_failures 1827; coordinators `dse-node-1.lab` 1, `dse-node-2.lab` 1, `dse-node-3.lab` 2, `dse-node-5.lab` 8, `dse-node-6.lab` 1 |
| each-quorum | writes 640677, reads 640679, write_failures 4434, read_failures 4432, wrong_reads 0, coordinator_unavailable 13, cas_writes 159229, serial_reads 159457, cas_failures 1820, cas_wrong 0 | RED: write_failures 4434; read_failures 4432; cas_failures 1820; coordinators `dse-node-1.lab` 2, `dse-node-2.lab` 1, `dse-node-3.lab` 1, `dse-node-5.lab` 8, `dse-node-6.lab` 1 |

   `oom 4-finish`: six lines `node N: kernel OOM kills 0`.

**Differs from the expected result, and why I report it rather than call it expected.** The questionnaire expects `write_failures=0, read_failures=0` and `cas_failures=0` in these totals, with RED only for `coordinator … was unavailable` reasons. The totals hold non-zero failures: 8458 / 8459 / 2633 for local-quorum, and the other two canaries the same numbers as their reports at the end of section 1a step 4 (4439 / 4438 / 1827 and 4434 / 4432 / 1820). Every one of these numbers is identical to what the canary reports printed at 09:55 to 09:56 UTC on 2026-10-13 in section 1a step 4, so no failure was added by section 1b, section 1's third run, section 2, section 3 or section 4 (their `cr` lines printed `write_failures=0, read_failures=0, cas_failures=0` for their own windows). These failures are the ones of the stale view of `dse-node-6` (`dse-node-4` shown `DN`) and of the host's memory stall of 05:41 that the owner accepted as **(report and continue)** on 2026-10-13 at section 1a step 4. The coordinator counts (`dse-node-3` 2 on two canaries, `dse-node-1` 2 on each-quorum, `dse-node-5` 8) are higher than in section 1a step 4; I infer that the stops and restarts of sections 1 to 4 account for them (`dse-node-5` was stopped or restarted in each of them), and I did not check this against the event files. `wrong_reads=0` and `cas_wrong=0` on all three. I did not break the failures down by time again; the match of the numbers is the evidence.

**End state (read-only checks after the canaries were stopped; files `4-finish/04-end-views.txt`, `04-end-legacy-lines.txt`):** `node 1 (dse): 6 UN`, `node 2 (dse): 6 UN`, `node 3 (dse): 6 UN`, `node 4 (cc5): 6 UN`, `node 5 (cc5): 6 UN`, `node 6 (cc5): 6 UN`. Three lines `enable_legacy_ssl_storage_port: true` on `dse-node-1..3`. `dse-node-5`: `dse` inactive, `cc5` active, `statusbinary` `running`, and the DSE yaml's `start_native_transport: true`. The canaries are stopped. The cluster is as the questionnaire asks: `dse-node-1..3` on DSE 6.9.26 with `enable_legacy_ssl_storage_port: true`, `dse-node-4..6` on HCD 2.0, the canaries stopped.

**Confidence.** HIGH for the lines above.


---

### 1a. `dse-node-5` back on HCD 2.0 before section 1 runs again (restart of 2026-10-13)

**Restart.** 2026-10-13 06:30 UTC. The one-line block of the status printed `43f35f0` as its last line. The second block and the restart block printed `lab 43f35f0`; the branch was not ahead of the remote; the newest section line was `A54: section 1-rollback`, so the session went on with section 1a. (The helper file of the session was changed from `d28713e` to `43f35f0` for the `lab` check.)

**STOP at step 3 (the wait for `6 UN`). Differs from the expected result.**

1. 06:30:59 UTC. Lab at `43f35f0`; the capture directory `1-rollback` was renamed `1-rollback-stop1`; `mem 1a-prep 2048` printed `MEMORY OK` (available 14655). As expected.
2. 06:31 UTC. `cc5 inactive disabled`, `dse inactive`. As expected.
3. HCD 2.0 started on `dse-node-5` at about 06:31 UTC (`systemctl enable --now cc5` once; it printed the `Created symlink` line). The wait for `6 UN` printed, every 40 to 50 seconds from 06:31:36: `nodes with 6 UN: 2`, then `5` from 06:32:29 on, and it stayed at `5` until the last check at 06:58:43 (about 27 minutes after the start; the questionnaire allows about 20 minutes). Expected: `nodes with 6 UN: 6`. The wait lines are in `1a-prep/03-wait.txt`.

What was seen at 06:59 UTC (read-only checks, files `1a-prep/03-*`):

* `dse-node-1` to `dse-node-5` each show `6 UN`. `dse-node-6` shows `5 UN` and lists `192.168.57.14` (`dse-node-4`) as `DN`.
* `dse-node-5`: `cc5` active, `statusbinary` prints `running`.
* `dse-node-4`: `cc5` active, `statusbinary` prints `running`, and its own view is `6 UN`.
* `dse-node-6`'s gossip about `dse-node-4` is current: generation and `NORMAL` status are the same as on `dse-node-4`, and the heartbeat is 55818 on node 6 against 55815 on node 4. The failure detector on node 6 prints phi 0.42 for `192.168.57.14`. So node 6 receives node 4's gossip but keeps it marked down.
* `dse-node-6` has four established TCP connections with `dse-node-4` (two outbound to its port 7000, two inbound to its port 7000) and listens on 7000 and 7001. Ping works both ways.
* `dse-node-6`'s journal has, for the last 60 minutes, no line about `192.168.57.14` with `is now UP`, `is now DOWN`, `Convicting`, `echo`, `Resetting` or `Failed` (`03-node6-journal-node4.txt` is empty); its only `is now UP` line seen earlier is for `192.168.57.15` at 06:31:30.
* `oom 1a-prep`: six lines `node N: kernel OOM kills 0`. No request was reported failed, so no host kernel log was saved.

Nothing was restarted or changed after the stop. Steps 4 of section 1a and sections 1 to 4 were not run. Section 1's second rollback was not run, so the one-time exception is still unused. The unanswered questions of Q54 stay UNANSWERED.

**State at the stop.** `dse-node-1..3` DSE 6.9.26 (legacy port off), `dse-node-4..6` HCD 2.0 (`dse-node-5` again running HCD 2.0), canaries running. `dse-node-6` shows `dse-node-4` as `DN`; all other views are complete.

**Confidence.** HIGH for what was seen. The cause of node 6's view of node 4 is not established.

#### Diagnostics after the stop (read-only; owner's request of 2026-10-13)

Collected 2026-10-13 about 09:25 to 09:37 UTC. Nothing on the cluster was changed, restarted or waited for. Step 4 of section 1a was not run. The compressed logs `node4-logs.tgz` (881431 bytes) and `node6-logs.tgz` (1164283 bytes) stay in `~/q54-diag` on the host and are not committed; all files committed are under `1a-prep/diag/`.

What each command printed:

1. `nodetool status` on `dse-node-6` (`diag/status-n6.txt`): five `UN` lines (`.11`, `.12`, `.13`, `.15`, `.16`) and one `DN` line, `192.168.57.14` (`dc2`, `rack1`). Same as at the stop.
2. `nodetool gossipinfo` on `dse-node-4` (`diag/gossipinfo-n4.txt`): 124 lines. On `dse-node-6` (`diag/gossipinfo-n6.txt`): 126 lines.
3. Log lines of `dse-node-4` naming `192.168.57.16` or the window 05:39 to 05:45 UTC of 2026-10-13, from `system.log`, `debug.log` and their zipped files of 2026-10-12 (`diag/node4-log-lines.txt`): 120 lines in 4 files. Nothing in the window 05:39 to 05:45 UTC of 2026-10-13 is about `192.168.57.16` being down or up. The only 2026-10-13 lines naming `.16` are two inbound-connection lines at 05:41:02 and 05:41:07. The file also holds nine `DseEchoRetries` lines of 2026-10-12 for the DSE nodes `.11`, `.12` and `.13` (for `.11`: "DSE node /192.168.57.11:7000 answered the echo request sent again (attempt 2); marking it up", 15:58:50,690).
4. Log lines of `dse-node-6` naming `192.168.57.14`, or about `ECHO`, `echo`, `DSE 6 compatibility`, `DseEchoRetries` (`diag/node6-log-lines.txt`): 129 lines in 4 files. Zero `DseEchoRetries` lines.
5. `oom` (`1a-prep/oom.txt`): six lines `node N: kernel OOM kills 0`. No request failed, so no host kernel log was saved. All files are under 50 MB.

**Lines of `dse-node-6` that name `192.168.57.14` with `is now DOWN`, `is now UP` or `has restarted`** (all times UTC; each also appears once in `system.log` and once in `debug.log` files):

First such line (2026-10-12, from `system.log.2026-10-12.0.zip`):
```
INFO  [GossipStage:1] 2026-10-12T15:58:28,923 Gossiper.java:1781 - Node /192.168.57.14:7000 has restarted, now UP
INFO  [GossipStage:1] 2026-10-12T15:58:28,962 Gossiper.java:1723 - InetAddress /192.168.57.14:7000 is now UP
```
Last such line (2026-10-13, from `system.log`; it is the only state change of `.14` after 2026-10-12 15:58):
```
INFO  [GossipStage:1] 2026-10-13T05:40:45,541 Gossiper.java:1739 - InetAddress /192.168.57.14:7000 is now DOWN
```
So after 05:40:45,541 there is no `is now UP` line for `192.168.57.14` in any of the four files. `debug.log` shows what came with it:
```
DEBUG [GossipStage:1] 2026-10-13T05:40:45,541 Gossiper.java:693 - Convicting /192.168.57.14:7000 with status NORMAL - alive true
INFO  [GossipStage:1] 2026-10-13T05:40:45,542 MessagingService.java:628 - Interrupted outbound connections to /192.168.57.14:7000
```

**Lines of `dse-node-6` about `echo`, `ECHO` or `DSE 6 compatibility` that name `192.168.57.14`: none.** The only `ECHO` line in the files (it names no node) is in `system.log` and `debug.log`:
```
INFO  [ScheduledTasks:1] 2026-10-13T05:41:18,189 MessagingMetrics.java:253 - ECHO_RSP messages were dropped in last 5000 ms: 0 internal and 1 cross node. Mean internal dropped latency: 0 ms and Mean cross-node dropped latency: 14530 ms
```
All `DSE 6 compatibility` lines of `dse-node-6` are startup lines of 2026-10-12 between 15:57:58 and 15:58:21 (listening on `7001`, SAI version pin, DSE non-core traces, hidden columns of the view `lab.wide_by_v`, and the DSE dialect for `.11`, `.12`, `.13`). None names `192.168.57.14`, and none is from 2026-10-13.

**Reading (an interpretation of these lines, not proved).** `dse-node-6` convicted `192.168.57.14` at 05:40:45,541, and the logs show no `is now UP` after it. The 05:41:18 line shows one `ECHO_RSP` message dropped on `dse-node-6` with a cross-node mean latency of 14530 ms in that 5-second window. This fits a lost or late echo response that left `.14` marked down although its gossip is current. The logs do not name which node's echo it was. The owner decides whether this becomes a finding.

State unchanged: `dse-node-6` still shows `dse-node-4` as `DN`. Waiting for the owner's next step.

#### Recovery (owner, 2026-10-13): node 6 restarted

The owner approved one step: drain and restart HCD 2.0 on `dse-node-6`, no other node touched. Times are UTC.

**Host logs of the stall (AGENTS.md, "The lab host"), window 05:39 to 05:43 UTC.** Saved with both `journalctl` lines (kernel log, then `systemd-oomd`) with `--utc` into `1a-prep/diag/host-0540.txt` (2457 lines, 411 kB). No `insufficient permissions` and no `not seeing messages` line, so `sudo` was not needed. The times in the file are the requested ones (first line 05:39:03, last 05:41:19). What the file holds:

1. 05:41:17: `systemd-oomd` killed the Chrome scope, "due to memory pressure for … app.slice being 81.43% > 80.00% for > 20s with reclaim activity".
2. 05:41:18 to 05:41:19: the kernel's out-of-memory killer ran several times (`global_oom`, `CONSTRAINT_NONE`; triggered by `CPU 0/KVM`, `CPU 1/KVM`, `wdavdaemon` and `DefaultExecutor`/`GC Thread#12` tasks). It killed seven processes: six `chrome` processes (resident anonymous memory between 8.5 MB and 92.5 MB each) and one `java` process, pid 1604236, in a Docker container scope (resident anonymous memory 11341136 kB, about 10.8 GiB; the container's process table lists a `ryuk` process, which is how Testcontainers starts).
3. No `qemu-system-x86` process was killed. 48 lines of the file mention `qemu`, all of them rows of the kernel's process table at the time of the kill.
4. Before the stall the file also holds Docker bridge lines (`docker0`, `veth…`) of 05:39:03, i.e. a container was started on the host at that time. That is a workload other than the lab; `AGENTS.md` asks for none during a lab session. The host's memory at 09:57 UTC was: `Mem:` total 31510, used 23223, available 8286; swap used 7969 of 8191 MB.

This matches the time of `dse-node-6`'s `ECHO_RSP` drop (05:41:18,189) and its conviction of `192.168.57.14` (05:40:45). It does not by itself show why the late reply was dropped; it shows that the host was out of memory and its swap full in that second. The VMs themselves were not killed (`oom` printed 0 on all six nodes).

**Restart.**

1. `nodetool drain` on `dse-node-6` (HCD 2.0): no output, exit status 0.
2. `systemctl restart cc5` on `dse-node-6`: no output, exit status 0. Time of the restart (`05-node6-restart.txt`): `09:49:24`.
3. Step 3 of section 1a again, both lines as written. The earlier wait file was renamed `03-wait-stop1.txt` (and `03-statusbinary-stop1.txt` if it existed) so that the first stop stays in the capture. No `Created symlink` line (HCD 2.0 on `dse-node-5` was already enabled). The wait printed one line: `09:49:57 nodes with 6 UN: 6` (the first check, 33 seconds after the restart). The client-port wait printed `running`. As expected.
4. Step 4 of section 1a as written (`sleep 120; cr -e canary_since=q54-rb1 -e canary_mark=q54-rb1b; oom 1a-prep`), run at about 09:52 to 09:57 UTC. Output, one line per canary:

| canary | recap | totals | RESULT |
|---|---|---|---|
| local-quorum | failed=0, unreachable=0 | writes 871657, reads 871656, write_failures 8458, read_failures 8459, wrong_reads 0, coordinator_unavailable 3, cas_writes 216803, serial_reads 217397, cas_failures 2633, cas_wrong 0 | RED: coordinators `dse-node-3.lab`, `dse-node-5.lab`, `dse-node-6.lab` each unavailable 1 time |
| quorum | failed=0, unreachable=0 | writes 461063, reads 461064, write_failures 4439, read_failures 4438, wrong_reads 0, coordinator_unavailable 3, cas_writes 114363, serial_reads 114549, cas_failures 1827, cas_wrong 0 | RED: coordinators `dse-node-3.lab`, `dse-node-5.lab`, `dse-node-6.lab` each unavailable 1 time |
| each-quorum | failed=0, unreachable=0 | writes 460856, reads 460858, write_failures 4434, read_failures 4432, wrong_reads 0, coordinator_unavailable 3, cas_writes 114325, serial_reads 114503, cas_failures 1820, cas_wrong 0 | RED: coordinators `dse-node-1.lab`, `dse-node-5.lab`, `dse-node-6.lab` each unavailable 1 time |

   The canary window runs from the mark `q54-rb1` (2026-10-12 16:03 to 16:04 UTC) to 09:54 to 09:56 UTC on 2026-10-13, so it holds the stopped rollback of section 1, the time `dse-node-4` was `DN` on `dse-node-6`, and the stall of 05:41. In the local-quorum report the `write_failures` (8458), most `read_failures` (8458 of 8459) and all `cas_failures` except those on other coordinators are on coordinator `dse-node-6.lab`, in the pairs `dse-node-4.lab`/`dse-node-6.lab` and `dse-node-6.lab` with itself (4229 each); `dse-node-3.lab` shows `read_failures=1` (pair `dse-node-2.lab` to `dse-node-3.lab`) and `coordinator_unavailable=1`. `wrong_reads=0` and `cas_wrong=0` on all three.
5. `oom 1a-prep`: six lines `node N: kernel OOM kills 0`.

**Step 4 differed from the expected result.** Allowed were `RESULT: RED:` with only `coordinator dse-node-5.lab` (the questionnaire) and `coordinator dse-node-6.lab` (the owner, for this recovery) unavailable. The local-quorum and quorum canaries also name `dse-node-3.lab`, and the each-quorum canary names `dse-node-1.lab`, each unavailable 1 time. Neither was allowed. The window is long and holds the stall of 05:41, but the report does not give the time of these failures (the canary's event file shows 2000 events and 17859 dropped), so I cannot say that they belong to the stall. They are reported, not explained. `1a-prep/canary-*.txt` and the lab's `q54-dc` captures hold the reports.

**Accepted by the owner (report and continue)**, 2026-10-13:

* The failures on `dse-node-6` come from its stale view of `dse-node-4` (`DN`) while `dse-node-5` was down.
* `dse-node-1` and `dse-node-3` (`.11` and `.13`) are the two nodes convicted across the cluster at 05:40:28 to 05:40:29, during the host's out-of-memory stall (`diag/host-0540.txt`). This is inferred from the times, not shown by a log line of the canary.
* `wrong_reads=0` and `cas_wrong=0` everywhere. The mark `q54-rb1b` was set.

Section 1 (second rollback) was **not** started, so the one-time rollback exception is still unused. Nothing else was changed after the restart. The cluster is: `dse-node-1..3` DSE 6.9.26 (legacy port off), `dse-node-4..6` HCD 2.0, all six nodes `6 UN`, canaries running.

**Confidence.** HIGH for the lines above. The cause of the lost echo is not established; the host's out-of-memory events of 05:41:17 to 05:41:19 are a fact that coincides with it, not a proven cause.

---

### End state of the cluster (2026-10-13, after section 4)

* `dse-node-1`, `dse-node-2`, `dse-node-3`: DSE 6.9.26, `enable_legacy_ssl_storage_port: true` (three lines checked), each `6 UN`.
* `dse-node-4`, `dse-node-5`, `dse-node-6`: HCD 2.0 (`dse-node-5` upgraded again in section 4: `cc5` active, `dse` inactive, `statusbinary` `running`), each `6 UN`.
* The three canaries are stopped; their final totals are in section 4. `wrong_reads=0` and `cas_wrong=0` in all of them.
* The lab is at `080b439`. Nothing was destroyed or rebuilt.

Sections run: 0, 1a, 1b, 1 (third run), 2, 3, 4. Stops on the way (each reported in its section): section 0 four times on the lab host; section 1's first and second rollbacks on two lab bugs; section 1a on a stale view of `dse-node-4` on `dse-node-6`. Still UNANSWERED: why the VMs were off after the host's restart (no domain log, which needs `sudo`); why T2 counted `dse-node-3` as "UN without a reset line" although the log has its reset line 2.5 seconds earlier; why one handshake ERROR line, not two, was logged on `dse-node-5` in section 1's third run; the time of the canary failures on `dse-node-1` and `dse-node-3` in section 1a step 4 (put down to the stall from the times only).
