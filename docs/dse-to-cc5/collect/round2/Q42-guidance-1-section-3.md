# Q42 guidance 1 — resume section 3 after the failed first upgrade of node 3 (2026-10-05)

**Status: READY.** Answer to the stop you reported in A42 section 3 step 3 (commit `cf510aafbb`). Thank you for stopping
and reporting: that was the right thing to do.

**Decision (owner's coordinator): option (a).** Keep the cluster and the canary. Do **not** rebuild. The one write
failure (expected to come from your recovery: DSE on node 3 stopped and started by hand) and the one unavailable
coordinator (most likely the playbook's own drain) are accepted, once G3 confirms when the write failure happened,
and the gate is moved past them with `canary_mark=last-gate`. This is allowed: Q42 forbids `canary_reset`, not
`canary_mark`. Every later canary report still shows the totals since the start of section 3, so the failure stays
visible.

**Why the first upgrade failed:** the SSH/sudo connection to node 3 timed out (12 s) in the "Stop DSE" task, right
after the drain. The cause is not established (host or node 3 short of memory or CPU is one possibility); G1
collects what is needed. Before you continue, give Ansible a longer timeout.

Use the same bash terminal setup as Q42 ("Setup" block), and **after the Setup block, in every terminal (terminal B of
step 8 too), run `export ANSIBLE_TIMEOUT=60`**. Then run these steps in order, each block whole. **If anything differs
from the expected result, stop and report, as you did.**

### G1 — Host, node 3 and cluster state
```
export ANSIBLE_TIMEOUT=60
free -m | tee $C/3-m5/04c-host-free.txt
on 3 'free -m; uptime; sudo journalctl -k --since "2026-10-05 16:09" --until "2026-10-05 16:15" | grep -iE "oom|hung|blocked" || true' > $C/3-m5/04c-node3-mem.txt
for n in 1 2 3; do echo "== node $n"; on $n 'systemctl is-active dse cc5'; done 2>&1 | tee $C/3-m5/04c-services.txt
for n in 1 2 3; do echo "== node $n"; nt $n dse status; done 2>&1 | tee $C/3-m5/04c-status.txt
for n in 1 2; do echo "== node $n"; on $n 'sudo ls -la /var/lib/cassandra/hints'; done > $C/3-m5/04c-hints-n12.txt
```
Expected:
- in `04c-host-free.txt`, the `available` column of the `Mem:` line is at least 2048 (if it is lower, stop the other
  workloads on the host first, or report);
- `04c-node3-mem.txt` is saved (report what it shows; it is not a reason to stop);
- on every node `dse` active and `cc5` inactive; every node `UN` in all three `status` outputs;
- in `04c-hints-n12.txt`, no `*.hints` file whose name starts with node 3's host id (the `Host ID` of 192.168.57.13 in
  `04c-status.txt`); if there is one, report its size and continue.

### G2 — Batches on node 3 again
```
echo "SELECT id, toTimestamp(id), version FROM system.batches;" | cq 3 dse | tee $C/3-m5/04c-batches.txt
```
Expected: `(0 rows)`, or only rows less than two minutes old (as Q42 step 2).

### G3 — When the write failure happened, then move the canary gate past it
```
ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q42-m5 2>&1 | tee $C/3-m5/04c-canary-before-mark.txt
grep '"write_failure"' ../captures/q42-m5/canary-events.jsonl | tee $C/3-m5/04c-write-failure-event.txt
ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q42-m5 -e canary_mark=last-gate 2>&1 | tee $C/3-m5/04c-canary-mark.txt
```
Expected:
- the first command fetches the canary's event log (it saves no mark); `04c-write-failure-event.txt` then has exactly
  one line, timed (UTC) after the moment you ran `sudo systemctl stop dse` on node 3 by hand (take that time from your
  shell history and write it in the answer). **If it has more than one line, or the time is earlier, stop and report**
  (do not run the third command).
- `04c-canary-mark.txt`: `failed=0` in the recap; the RESULT line is `RED: write_failures=1; coordinator dse-node-3.lab
  was unavailable N time(s)` and nothing else (no `read_failures`, no `wrong_reads`, no `not running`, no schema
  change); the lines `WARNING: mark last-gate saved over a red report` and `marked last-gate at …` are present.
Copy the totals line into the answer.

### G4 — Upgrade node 3 again, with the longer timeout
First save the lab captures of the failed attempts (the second command overwrites them), then upgrade:
```
mkdir -p $C/3-m5/lab-failed-attempts && cp -r ../captures/q42-m5/. $C/3-m5/lab-failed-attempts/
date -u '+%F %T' | tee $C/3-m5/03b-t0.txt; ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q42-m5 2>&1 | tee $C/3-m5/04d-upgrade-node3.txt
```
Expected, as in Q42 step 3: `Upgraded 1 node(s): ['dse-node-3.lab']`, `failed=0` and `unreachable=0` in the recap,
and `RESULT: GREEN` in `../captures/q42-m5/canary-preflight.txt` and `../captures/q42-m5/canary-after-dse-node-3.lab.txt`
(the playbook output itself only shows "All assertions passed" for a passing gate). `03b-t0.txt` records this second attempt; section 4 step 5 keeps `03-t0.txt` as
written. If it fails again, stop and report; do not recover by hand this time.

### G5 — Finish step 3, then continue Q42 section 3
Run the second line of Q42 section 3 step 3 now (it records the time node 3 is up and copies the lab captures), with
new file names:
```
date -u '+%F %T' | tee $C/3-m5/04e-node3-up.txt; mkdir -p $C/3-m5/lab-first-upgrade && cp -r ../captures/q42-m5/. $C/3-m5/lab-first-upgrade/
```
Then continue with Q42 section 3 step 4 and every following step as written. In step 6, the 60 minutes count from the
time in `04e-node3-up.txt` (not `04b`).

**How to read the canary from now on.** Plain canary reports count from the start of section 3, so they will always
show the one write failure of your recovery (the gates of the playbooks count from the mark and are not affected).
Wherever Q42 expects "no failed request" or "zero failed requests" (section 3 steps 7, 12, 13 and section 4 steps 2
and 5), read it as: **`write_failures=1` (the accepted one, unchanged), `read_failures=0`, `wrong_reads=0`**. Any
other failure, or a second write failure, is a deviation: stop and report. Unavailable coordinators during a planned
switch are expected, as Q42 says. Section 4 step 5 is the stage 11 gate: it is recorded as met with this one
documented exception (decision of this guidance).

### In the answer
In A42 section 3 step 3, add: the first attempt and its timeout, your recovery steps (already there), this guidance
(`Q42-guidance-1-section-3.md`), and the results of G1–G5 with their files. Then commit, as after every section.
