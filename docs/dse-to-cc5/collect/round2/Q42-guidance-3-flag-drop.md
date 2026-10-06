# Q42 guidance 3 — finish the flag drop after the read failure on node 3, and save the logs of 06:40–06:55 (2026-10-06)

**Status: READY.** Answer to the stop you reported in A42 section 4 step 4 (commit `26831880f4`). Stopping was right.

**What happened.** `drop-compat.yml` restarted the three nodes with `internode_compatibility_mode: NONE`. Node 3
came back in `NONE`, `verify.yml` passed and the ring was whole; then node 3's canary gate failed on one read failure
(`Server is shutting down`, 10:02:03 UTC): a client request reached node 3 while it was being drained. The playbook
drains without first closing the client port (`nodetool disablebinary` and a short wait, as the per-node upgrade
does), so a request in flight can get that error. This is a gap in our procedure, not a product bug; we are fixing it
in the lab and in the runbook. **The run stopped there: the full repair of every node and the index rebuild did not
run yet** (A42 says they ran on nodes 1 and 2; the playbook output shows the run stopped before them; correct it).

**Decision (owner, 2026-10-06):** the read failure is accepted as a documented exception with this known cause. The
canary gate is moved past it with `canary_mark=last-gate`, and `drop-compat.yml` is run again: it skips the nodes
already running `NONE` and runs the full repair, the index rebuild and its final canary gate.

**Also:** of the two failures of the hold (both through node 1), the 06:47:03 read said only 1 replica was alive, and
the 06:46:46 write timed out on the client after 20 s: node 1 briefly saw node 2 as down too, which is not explained
yet. G1 saves the logs of that window, read-only. They
do not change what you do next.

Use the same bash setup as Q42 (Setup block, then `export ANSIBLE_TIMEOUT=60`). **If anything differs from the
expected result, stop and report.**

### G1 — State, and the logs of 06:40–06:55 UTC (read only)
```
for n in 1 2 3; do echo "== node $n"; on $n 'systemctl is-active dse cc5'; nt $n cc5 compatstatus; done 2>&1 | tee $C/4-m4/10b-state.txt
{ nt 1 cc5 status; nt 1 cc5 describecluster; } 2>&1 | tee -a $C/4-m4/10b-state.txt
for n in 1 2; do echo "== node $n"; on $n 'sudo bash -c "zcat -f /var/log/cassandra/system.log*"' | grep -E '^(INFO|WARN|ERROR) .*2026-10-06 06:(4[0-9]|5[0-5])' | grep -E 'is now (DOWN|UP)|GCInspector|WARN|ERROR' | sort -s -k3,4; done > $C/4-m4/10c-logs-0640-0655.txt 2>&1
for n in 1 2; do on $n 'sudo journalctl -k --since "2026-10-06 06:40" --until "2026-10-06 06:56" --no-pager' > $C/4-m4/10c-node$n-kernel.txt 2>&1; done
journalctl -k --since "2026-10-06 06:40 UTC" --until "2026-10-06 06:56 UTC" --no-pager > $C/4-m4/10c-host-kernel.txt 2>&1
```
Expected: on every node `dse` inactive and `cc5` active, and `compatstatus` says `NONE`; every node `UN`; one schema
version. The four `10c-*` files are saved (whatever they hold; paste in the answer the lines of
`10c-logs-0640-0655.txt` and anything in the kernel files). The grep matches DSE's timestamp format (`2026-10-06
06:4x:..`), not HCD 2.0's (`…T…`): it finds the lines of 06:40–06:55, when nodes 1 and 2 still ran DSE, in the same
log directory, rotated files included.

### G2 — Move the canary gate past the read failure
```
ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q42-m4 -e canary_mark=last-gate 2>&1 | tee $C/4-m4/10d-canary-mark.txt
```
Expected: `failed=0`; the totals show `write_failures=2`, `read_failures=2`, `wrong_reads=0` (the accepted write
failure of section 3 step 3, the two of the hold, and this read failure); the RESULT line is `RED: write_failures=2;
read_failures=2;` followed only by `coordinator dse-node-N.lab was unavailable N time(s)` parts (no `wrong_reads`, no
`not running`, no `status is … old`, no DSE schema change; a note about the HCD schema change is expected); the lines
`WARNING: mark last-gate saved over a red report` and `marked last-gate at …` are present. Anything else: stop and
report.

### G3 — Run the flag drop again
The lab captures of the first run are already committed in `$C/4-m4/lab/`. Run the flag drop again, then save its
lab captures:
```
ansible-playbook $I playbooks/drop-compat.yml -e capture_tag=q42-m4 2>&1 | tee $C/4-m4/10e-drop-compat-again.txt
mkdir -p $C/4-m4/lab-drop-compat-2 && cp -r ../captures/q42-m4/. $C/4-m4/lab-drop-compat-2/
for n in 1 2 3; do nt $n cc5 compatstatus; done > $C/4-m4/11-compatstatus.txt
```
Expected: `failed=0` in the recap of `10e-drop-compat-again.txt`; three `ready for the flag drop (already on NONE)`
lines from the refusal play's report, and no `Set internode_compatibility_mode NONE` task; in
`lab-drop-compat-2/`: three `(NONE): ready` lines in `refusals.txt`, `RESULT: GREEN` in `canary-dc-preflight.txt` and
in `canary-final.txt`, a `repair-dse-node-N.lab.txt` per node with `rc 0`, and `resource-role-permissions-index.txt`
with no FAIL line; `NONE` three times in `11-compatstatus.txt`. Then do the placement check through nodes 1, 2 and 3
(`cc5`), step `dc`, as Q42 section 4 step 4 says.

### G4 — Continue
Continue with Q42 section 4 **step 5** (the gate) as written. Its canary expectation ("zero failed requests and zero
wrong reads in the canary since 3.1") now reads: **`write_failures=2`, `read_failures=2`, `wrong_reads=0`**, the
documented exceptions of guidance 1, the hold (section 3) and this guidance; any other failure is a deviation. Then
the commit of section `4-m4`, then section 5.

### In the answer
In A42 section 4 step 4, add: the first run and where it stopped (correct the note about the repairs), this guidance
(`Q42-guidance-3-flag-drop.md`), and the results of G1–G3 with their files. In section 3 step 12, correct the note on
the two failures of the hold: they are accepted, but node 3 being down does not explain them (with node 3 down, nodes
1 and 2 still make a QUORUM); refer to G1's files.
