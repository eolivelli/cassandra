# Q50 — Lab round on DSE 6.9.26: two checks after a rollback with internode TLS

**Status: READY (2026-10-08).** Q50 is a checklist: run the steps in order, exactly as written, copying each command
block whole. **If anything differs from the expected result, stop and report; do not recover or improvise.** Steps
or results marked **(report and continue)** or **observe** are the only exceptions: write down what you saw and go on.
In the answer, for every step: its number, the UTC time (`date -u`) and "as expected" or what differed.

**What it is for.** Two checks the A48 review asked for (`collect/REVIEW-ROUND3.md`, A48, follow-ups 5 and 6), both on
fresh DSE 6.9.26 clusters with `internode_encryption: rack` (three racks of one node: every pair encrypted), node 3
the only upgraded node, then rolled back:
* **section 1**, with DSE's `enable_legacy_ssl_storage_port: true` on every DSE node, now required by the runbook
  (decision 3ad): after the rollback, the runbook's repair on DSE, NodeSync turned on for one table, and a `CREATE
  ROLE` and a `GRANT` through each DSE node. The question: does DSE refuse any of them? (Decision 3af restarts the DSE
  nodes only if it does.)
* **section 2**, without that setting (DSE's shipped `false`), A44's case again, with runbook §4's T1 and full logging.
  The questions: do the DSE nodes 1 and 2 recover by themselves (and when: a second measurement for T2's two-minute
  wait, decision 3ae), and, if not, does restarting node 1 alone also bring node 2 back?

**Build and lab.** The HCD 2.0 tarball of Q44 and Q48 (build `05d24b6052`, the same sha256 check as Q48): no rebuild.
The branch `dse-to-cc5-integration` has gained stage 14's first code round since (a forwarding fix that matters only
with several data centers), so this one-data-center round reuses the old tarball. Lab `8009c3b` (the submodule
pointer: the normal `git submodule update` gives it). As in Q48, the lab's `rollback-node.yml` does not implement T0
or T1 and skips runbook §4 step 5; section 2 runs T1 by hand right after it.

**Answer** in `collect/answers/A50-tls-rollback-checks-6926.md`, header from `collect/ANSWER-TEMPLATE.md`
(questionnaire `Q50-tls-rollback-checks-6926.md`; DSE version `6.9.26` with its tag and DSE commit; secondary version:
HCD 2.0 with the commit `05d24b6052`; comparison baseline n/a (lab run); Completeness: the sections answered), then one
section per section of Q50. Every command writes its output straight into the capture directory; a summary in the
answer never replaces the file. No passwords in committed files. Facts only, no DSE code. No commits in the lab
submodule or of its pointer. Command lines in the blocks may be longer than the text: copy them whole.

### Host memory (`AGENTS.md`, "The lab host")
Run no other heavy workload on the host. Each section starts with `mem <dir> <minimum>` (defined in the setup): it saves
`free -m`, prints it, and prints `MEMORY OK` or `MEMORY LOW: stop`. The minimum is `16384` before the VMs are created
and `2048` while they run. Swap is not checked. On `MEMORY LOW: stop`: close other workloads and run the same `mem`
line again; if it still says `MEMORY LOW: stop`, stop and report. On any failed request (the ones a step allows
included), stall or failed playbook, also save the host's kernel log and the log of `systemd-oomd` for the window, as
`AGENTS.md` says.

### Setup
Once, from the repository root:
```
git fetch && git checkout dse-to-cc5 && git pull && git submodule update --init docs/dse-to-cc5/lab && git -C docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```
Expected last line: `8009c3b`. Otherwise stop and report.

In every terminal you use, from the repository root, type `bash` and Enter first, then paste the block:
```
cd docs/dse-to-cc5/lab/ansible
export DSE_VERSION=6.9.26 LAB_INTERNODE_COMPRESSION=all ANSIBLE_TIMEOUT=60
unset LAB_INTERNODE_ENCRYPTION LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED LAB_PREFIX
I="-i inventories/vagrant/hosts.yml"; R=$(cd ../../../.. && pwd); C=$R/docs/dse-to-cc5/collect/answers/captures/q50-6926; K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519
on() { local node=$1; shift; ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "$@"; }
nt() { local node=$1 prod=$2; shift 2; timeout 120 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "sudo /opt/$prod/bin/nodetool $*"; }
ntl() { local node=$1; shift; timeout 1800 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "sudo /opt/dse/bin/nodetool $*"; }
cq() { timeout 120 ssh -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$1 "sudo /opt/$2/bin/cqlsh 192.168.57.1$1 2>&1"; }
pb() { for f in $C/$1*.txt; do [ -e "$f" ] || continue; if ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $f"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $f"; else echo "finished: $f"; fi; done; }
mem() { mkdir -p $C/$1; free -m > $C/$1/host-free.txt; cat $C/$1/host-free.txt; awk -v min=$2 '/^Mem:/ {a=$7} END {print ((a >= min) ? "MEMORY OK" : "MEMORY LOW: stop")}' $C/$1/host-free.txt; }
ev() { mkdir -p $C/$1; for n in 1 2 3; do p=$(on $n 'systemctl is-active --quiet cc5 && echo cc5 || echo dse'); on $n 'sudo tail -300 /var/log/cassandra/system.log' > $C/$1/fail-n$n-log.txt; on $n 'sudo ss -tn state established "( sport = :7000 or sport = :7001 or dport = :7000 or dport = :7001 )"' > $C/$1/fail-n$n-conn.txt; nt $n $p gossipinfo > $C/$1/fail-n$n-gossipinfo.txt 2>&1; done; ls $C/$1/fail-*; }
since() { awk -v s="$(cat "$1")" '{ if (match($0, /[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][ T][0-9][0-9]:[0-9][0-9]:[0-9][0-9]/)) { t = substr($0, RSTART, RLENGTH); sub("T", " ", t); p = (t >= s) } } p'; }
rf() { for n in 1 2 3; do echo "== node $n"; l=$(on $n 'sudo cat /var/log/cassandra/system.log /var/log/cassandra/debug.log 2>/dev/null; true') || echo "ssh failed (node $n)"; printf '%s\n' "$l" | since "$1" | grep -E 'does not support messaging version|incompatible major version' | awk '!seen[$0]++'; done; }
rs() { date -u '+%F %T' | tee $C/$2; on $1 'sudo /opt/dse/bin/nodetool disablebinary && sleep 15 && sudo /opt/dse/bin/nodetool drain && sudo systemctl restart dse'; echo "restart command exit=$?" | tee -a $C/$2; }
seen() { local end=$(( $(date +%s) + $2 )); while :; do s=$(nt $1 dse status 2>/dev/null); n=$(echo "$s" | grep -c '^UN'); c=$(echo "$s" | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node$1-UN-count=$n node$1-sees-n3=$c"; [ "$n" = 3 ] && break; [ $(date +%s) -ge $end ] && { echo "LIMIT REACHED"; break; }; sleep 10; done 2>&1 | tee $C/$3; }
bgpoll() { echo $BASHPID > $C/${1%.txt}-pid.txt; local end=$(( $(date +%s) + $2 )); while [ $(date +%s) -lt $end ] && [ ! -e $C/${1%.txt}-stop.txt ]; do a=$(nt 1 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); b=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); if on 3 'systemctl is-active --quiet dse'; then c=$(nt 3 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); else c=off; fi; echo "$(date -u +%T) node1-sees=$a node2-sees=$b node3-sees=$c" >> $C/$1; sleep 10; done; }
chk_repair() { local d=$C/1-b/$1; mkdir -p $d; date -u '+%F %T' | tee $d/repair-start.txt; for n in 1 2 3; do ntl $n repair -full -pr > $d/repair-pr-n$n.txt 2>&1; echo "exit=$?" >> $d/repair-pr-n$n.txt; ntl $n repair -full -pr system_distributed > $d/repair-sd-n$n.txt 2>&1; echo "exit=$?" >> $d/repair-sd-n$n.txt; done; grep -H '^exit=' $d/repair-*.txt; rf $d/repair-start.txt | tee $d/repair-refusals.txt; echo done > $d/repair-done.txt; }
chk_nodesync() { local d=$C/1-b/$1; mkdir -p $d; date -u '+%F %T' | tee $d/nodesync-start.txt; echo "ALTER TABLE lab.scratch WITH nodesync = {'enabled': 'true'};" | cq 1 dse > $d/nodesync-alter-on.txt; for n in 1 2 3; do nt $n dse nodesyncservice enable; nt $n dse nodesyncservice status; done > $d/nodesync-enable.txt 2>&1; cat $d/nodesync-enable.txt; sleep 300; echo "SELECT start_token, end_token, last_successful_validation, last_unsuccessful_validation FROM system_distributed.nodesync_status WHERE keyspace_name = 'lab' AND table_name = 'scratch' ALLOW FILTERING;" | cq 1 dse > $d/nodesync-status-rows.txt; tail -2 $d/nodesync-status-rows.txt; for n in 1 2 3; do echo "== node $n"; l=$(on $n 'sudo cat /var/log/cassandra/system.log') || echo "ssh failed (node $n)"; printf '%s\n' "$l" | since $d/nodesync-start.txt | grep -E '^(WARN|ERROR)' | grep -i nodesync | tail -20; done > $d/nodesync-warn.txt; rf $d/nodesync-start.txt | tee $d/nodesync-refusals.txt; for n in 1 2 3; do nt $n dse nodesyncservice disable; nt $n dse nodesyncservice status; done > $d/nodesync-disable.txt 2>&1; cat $d/nodesync-disable.txt; echo "ALTER TABLE lab.scratch WITH nodesync = {'enabled': 'false'};" | cq 1 dse > $d/nodesync-alter-off.txt; cat $d/nodesync-alter-on.txt $d/nodesync-alter-off.txt; echo done > $d/nodesync-done.txt; }
chk_roles() { local d=$C/1-b/$1; mkdir -p $d; date -u '+%F %T' | tee $d/roles-start.txt; for n in 1 2 3; do printf '%s\n' "CREATE ROLE IF NOT EXISTS q50$1_n$n WITH LOGIN = false;" "GRANT SELECT ON KEYSPACE lab TO q50$1_n$n;" | cq $n dse > $d/roles-n$n.txt; done; for n in 1 2 3; do printf '%s\n' "LIST ALL PERMISSIONS OF q50$1_n1;" "LIST ALL PERMISSIONS OF q50$1_n2;" "LIST ALL PERMISSIONS OF q50$1_n3;" | cq $n dse > $d/roles-list-n$n.txt; done; cat $d/roles-n*.txt; grep -c 'SELECT' $d/roles-list-n*.txt; rf $d/roles-start.txt | tee $d/roles-refusals.txt; echo done > $d/roles-done.txt; }
verdict() { local d=$C/1-b/$1 r=""; grep -hv -e '^== node' -e '^ssh failed' $d/*-refusals.txt 2>/dev/null | grep -q . && r="$r refusal-lines"; grep -hq '^ssh failed' $d/*-refusals.txt $d/nodesync-warn.txt 2>/dev/null && r="$r ssh-failed"; grep -h '^exit=' $d/repair-*.txt 2>/dev/null | grep -qv '^exit=0$' && r="$r repair-exit-code"; grep -qE 'does not support messaging version|incompatible major version' $d/repair-pr-n*.txt $d/repair-sd-n*.txt 2>/dev/null && r="$r repair-output"; grep -qiE 'error|unauthorized|invalid' $d/roles-n*.txt $d/nodesync-alter-*.txt 2>/dev/null && r="$r statement-error"; if [ -n "$r" ]; then echo "FOUND:$r"; else echo "NONE"; fi | tee $d/verdict.txt; }
mkdir -p $C; touch $C/../../A50-tls-rollback-checks-6926.md; ls -d $R/AGENTS.md $C
```
Expected: the last line prints the path of `AGENTS.md` and of the capture directory. What the helpers do:
* `on N '<command>'` runs a command on node N (192.168.57.1N); `nt N dse <args>` or `nt N cc5 <args>` runs DSE's or
  HCD 2.0's nodetool on node N (given up after 120 s; `ntl` gives up after 30 minutes, for repairs); `cq N dse` runs the
  CQL it reads from stdin through node N with DSE's cqlsh (errors included in its output).
* `pb <dir>/<file prefix>` prints, for each output file of a playbook run with that prefix, `finished: <file>`,
  `failed: <file>` (stop and report) or `interrupted: <file>` (no recap: the session stopped during the run).
* `ev <dir>` saves the evidence of a node not seen `UN` (each node's last 300 log lines, its internode connections and
  its `gossipinfo`).
* `rf <file>` prints, for each node, the lines of its current `system.log` and `debug.log` (not the rotated ones)
  since the UTC time in `<file>` that contain `does not support messaging version` or `incompatible major version`
  (DSE's refusals, A48 Q48.3.1 row 3; the texts of runbook §4); with none, it prints only `== node 1`, `== node 2`,
  `== node 3`; `ssh failed (node N)` means it could not read that node (step 10 says what to do then).
* `rs N <file>` restarts DSE on node N as runbook "Stopping a node" says (`disablebinary`, 15 s, `drain`, `systemctl
  restart dse`) and writes `restart command exit=<code>`; `seen N <seconds> <file>` asks node N every 10 s how many
  nodes it shows `UN` and how it shows node 3, until it shows three `UN` or the time is up (`LIMIT REACHED`);
  `bgpoll <file> <seconds>` writes, every 10 s, how nodes 1, 2 and 3 show node 3 (`off` while DSE is not running on
  node 3), until the time is up or a file named like `<file>` with `-stop` at the end of its name exists; it keeps its
  process number in a file ending in `-pid.txt`.
* `chk_repair`, `chk_nodesync`, `chk_roles` and `verdict` are the checks of section 1 (step 9 says what they do);
  each check writes a `…-done.txt` file as its last action.
Each command line below sets the lab's TLS variables it needs itself: never `export` them.

**Stop and report**, in this round, means: run `ev <dir>` if the step says so, save the host's kernel log if a request
failed, write the answer up to that step, run the commit lines of the section, then stop. Never destroy, restart or
roll back anything because of a stop.

### If your session stops (restart block)
Open a new terminal, type `bash`, go to the repository root, paste the second block of the setup (not the first), then:
```
git -C ../.. pull; [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 8009c3b ] && echo "lab 8009c3b" || echo "LAB NOT AT 8009c3b: stop"; git -C ../.. status --short collect/answers; git -C ../.. log -3 --format='%cI %s' -- collect/answers/A50-tls-rollback-checks-6926.md collect/answers/captures/q50-6926
```
A line `LAB NOT AT 8009c3b: stop`: stop and report. The newest `A50: section N` line is the last section committed: go
on with the next section, from its line "If the session stops in this section". Files listed by `status` belong to the
interrupted section: leave them, the steps you repeat rewrite them. The VMs and the canary keep running while your
session is stopped: do not destroy or restart anything because of the stop. In the answer, write the time the session
stopped and the step.

---

### 1. Checks after a rollback with DSE's legacy TLS port on (A48 follow-up 5)
Directory `1-b`, capture tag `q50-b`. A fresh `rack` cluster; the NodeSync flag off on every replicated table (runbook
§1 item 6); DSE's `enable_legacy_ssl_storage_port: true` on every DSE node with a rolling restart (runbook §1,
required); the runbook's full repair; node 3 upgraded, then rolled back; then the three checks. About 2 hours.

**What is expected (A48 review, §4).** After a rollback with this setting, the DSE nodes and node 3 connected to each
other mostly on `ssl_storage_port` (A48), the port DSE uses for a peer it holds at a messaging version below DSE
6.9.7's. At such a version (11 or 12) DSE refuses its `AUTH`, `NODESYNC` and `BACKUP` messages and, at 11, repair
(A48 Q48.3.1 row 3, the collector's reading of DSE's source); but DSE can also raise a running peer's version from its
gossip without a restart (row 4). Which of the two holds by the time of the checks is not known: **observe**. So every
result of step 9 is **(report and continue)**; only the canary rules and the steps' own stop lines stop the section.

**The canary in this section.** Up to the mark of step 7: no failed request (otherwise stop and report). From that mark
to the end: failed requests are **(report and continue)** (paste the `per coordinator` lines: they are part of the
result); any wrong read: stop and report. A RED result only for `coordinator dse-node-N.lab was unavailable N time(s)`
(the upgrade, the rollback, a restart), for `the DSE schema version changed: …` (step 9b's two `ALTER` statements: the
canary is started so that it goes on running after them), or for failures this section allows, is expected, and so is
the line `WARNING: mark … saved over a red report` after it. A RED with `the canary is not running`: stop and report.

*If the session stops in this section,* go on from the first case below that holds, in this order. If a `pb` line
below prints `failed: …`, run the log-save line of the step that wrote that file if it has one (`ev 1-b` for the
rollback), then stop and report.
* `pb 1-b/16-canary-stop` prints `finished: …`: write the answer and run the commit lines.
* `pb 1-b/16-canary-stop` prints `interrupted: …`: run step 12's canary-stop line again, then write the answer and
  run the commit lines.
* `$C/1-b/b/verdict.txt` exists, or `$C/1-b/a/verdict.txt` says `NONE`: go on from step 12.
* `$C/1-b/r` exists (step 11 started): for each node N of 1, 2, 3 in turn: if `$C/1-b/r/restart-nN.txt` exists with
  `restart command exit=0`, run only `seen N 300 1-b/r/seen-nN-rerun-$(date -u +%H%M%S).txt` (expected as in step 11);
  if it exists without that line, stop and report; if it does not exist, go on with step 11 from that node. Then the
  checks of step 11 with the tag `b`: skip each one whose `$C/1-b/b/<check>-done.txt` exists (`repair`, `nodesync`,
  `roles`), run the others in order, then `verdict b`.
* `$C/1-b/a/verdict.txt` says `FOUND…` with a refusal reason (`refusal-lines`, `repair-exit-code`, `repair-output`,
  or a `statement-error` that is not a connection error of cqlsh): go on with step 11; with only `ssh-failed` or a
  connection error: do as step 10 says.
* `$C/1-b/a` exists (step 9 started): run the checks of step 9 again, skipping each one whose
  `$C/1-b/a/<check>-done.txt` exists (`repair`, `nodesync`, `roles`); then step 10. (Every check can run twice: the
  repair, the NodeSync on and off, and the role statements, which use `IF NOT EXISTS`.)
* `pb 1-b/09-rollback` prints `finished: …`: run step 8's `ss` line and its **rerun poll**, then go on from step 9
  (if `09a-rollback-end.txt` does not exist, write in the answer that the rollback's end time was not recorded).
* `$C/1-b/08-rollback-start.txt` exists: stop and report. Never run the rollback again.
* `pb 1-b/06-upgrade` prints a `finished: …` line: go on from step 6's `grep` lines, then step 7.
* `pb 1-b/06-upgrade` prints only `interrupted: …` lines: run step 6's **rerun line**, then go on as step 6 says.
* `$C/1-b/05-canary-start.txt` exists: go on from step 6's second line (never run the canary line again).
* `$C/1-b/base/repair-start.txt` exists: run step 5 again (a repair can run twice), unless
  `$C/1-b/base/repair-done.txt` exists; then step 6.
* `pb 1-b/04-apply` prints a `finished: …` line: go on from step 4's check line, then step 5.
* `pb 1-b/04-apply` prints only `interrupted: …` lines: run step 4's **rerun line**, then step 4's check line.
* `$C/1-b/03-alter-lab.txt` exists: run step 3 again (the statements can run twice), then step 4.
* `pb 1-b/01-e2e` prints `finished: …`: go on from step 2's second block.
* Otherwise: from step 1.

1. The lab, the Q48 cluster destroyed, memory, the HCD 2.0 tarball of Q44 and Q48. Expected: `lab 8009c3b`;
   `destroy.sh` ends without an error; `MEMORY OK` with 16384; the sha256 line starts with
   `c21d9df514520c7d6cd4bf66f7e330ece4ceccc6f1aa3e459d370332278077eb`. No such file, or another sum: stop and report.
   ```
   [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 8009c3b ] && echo "lab 8009c3b" || echo "LAB NOT AT 8009c3b: stop"
   unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -2; mem 1-b 16384
   sha256sum artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | tee $C/1-b/00-sha256.txt
   ```
2. A fresh DSE 6.9.26 cluster with `internode_encryption: rack` (`<path>`: the directory of your DSE 6.9.26 tarball, as
   in Q48). First block. Expected: the e2e file contains `SUCCESS — DSE 6.9.26 deployed.` and right after it `Internode
   encryption: rack; enable_legacy_ssl_storage_port: unset`; every recap has `failed=0`.
   ```
   LAB_INTERNODE_ENCRYPTION=rack DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz LAB_MEM=4096 TOOLS_MEM=2048 ../test-env/scripts/e2e.sh 2>&1 | tee $C/1-b/01-e2e.txt
   ```
   Second block. Expected: `MEMORY OK` with 2048; `failed=0` in the three recaps; m1-prepare reports `NodeSync: The
   NodeSync service is not running` on every node; verify passes `Assert every counter holds the expected value`.
   ```
   mem 1-b/vms 2048
   ansible-playbook $I playbooks/dataset.yml 2>&1 | tee $C/1-b/02-dataset.txt
   ansible-playbook $I playbooks/m1-prepare.yml 2>&1 | tee $C/1-b/02-m1-prepare.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/1-b/02-verify.txt
   ```
3. The NodeSync flag off on the nine `lab` tables and the 25 tables of DSE's replicated keyspaces (runbook §1 item 6;
   the same statements as Q44 section 2 steps 3 and 4, without its `gc_grace_seconds` lines), so that the repairs below
   cover them. The runbook turns the flags off after the restarts of step 4 (item 3 of its order of work, after step
   2b); here they come first, which changes nothing (A44: the flag stays off across a DSE restart).
   Expected: the first file shows a `Warnings :` paragraph about `lab.wide` and its view, then nine rows, each
   `{'enabled': 'false'}`, and `(9 rows)`; the second command prints nothing (no error).
   ```
   { for t in batched_a batched_b canary counters lwt scratch ttl_tomb types_all wide; do echo "ALTER TABLE lab.$t WITH nodesync = {'enabled': 'false'};"; done; echo "SELECT table_name, nodesync FROM system_schema.tables WHERE keyspace_name = 'lab';"; } | cq 1 dse > $C/1-b/03-alter-lab.txt; cat $C/1-b/03-alter-lab.txt
   for t in system_auth.role_members system_auth.role_permissions system_auth.roles system_distributed.backup_task_state system_distributed.backups system_distributed.nodesync_status system_distributed.nodesync_user_validations system_distributed.parent_repair_history system_distributed.repair_history system_distributed.restore_task_state system_distributed.view_build_status system_traces.events system_traces.sessions system_backups.backup_configurations system_backups.backup_stores dse_system.encrypted_keys dse_leases.leases dse_leases.logs dse_insights.insights_config dse_insights.tokens dse_perf.node_slow_log dse_security.digest_tokens dse_security.role_options dse_security.spark_security solr_admin.solr_resources; do echo "ALTER TABLE $t WITH nodesync = {'enabled': 'false'};"; done | cq 1 dse > $C/1-b/03b-alter-dse.txt; cat $C/1-b/03b-alter-dse.txt
   ```
4. DSE's `enable_legacy_ssl_storage_port: true` on the three DSE nodes, one at a time (runbook §1, step 2b of its order
   of work), then the runbook's check (both ports listening, every node `UN`). Expected: `failed=0` in both; in the
   apply, for each node, `dse-node-N.lab (dse): internode_encryption rack, enable_legacy_ssl_storage_port true,
   restarted (settings changed); sees every node UN`; in the check, three `Report` lines `dse-node-N.lab (dse 6.9.26):
   internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN;
   captures/q50-b/c0/tls-dse-node-N.lab.txt`.
   ```
   LAB_INTERNODE_ENCRYPTION=rack LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true ansible-playbook $I playbooks/internode-tls-apply.yml 2>&1 | tee $C/1-b/04-apply.txt
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q50-b/c0 2>&1 | tee $C/1-b/04b-check-c0.txt
   ```
   **Rerun line** (only after a stop, as the restart rules say). Expected: `failed=0`; the nodes already done report
   `unchanged, not restarted`, a node left half done `restarted (pending from an interrupted run)` or `restarted
   (settings changed)`:
   ```
   LAB_INTERNODE_ENCRYPTION=rack LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true ansible-playbook $I playbooks/internode-tls-apply.yml 2>&1 | tee $C/1-b/04-apply-rerun-$(date -u +%H%M%S).txt
   ```
   If the apply fails, save the logs, then stop and report:
   ```
   for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/1-b/04-fail-n$n-log.txt; done
   ```
5. The baseline: the runbook's full repair right before the first node (§1 item 6), every node in turn, all DSE.
   Expected: a time; six lines ending `exit=0`; then `== node 1`, `== node 2`, `== node 3` and nothing else (no
   refusal). In each `repair-*.txt` (look at one): `Repair command #… finished` lines and no error. Another `exit=`:
   stop and report.
   ```
   chk_repair base
   ```
6. The canary (a new run on this cluster, told not to stop at a DSE schema change: step 9b makes two), then node 3
   upgraded (HCD 2.0's `legacy_ssl_storage_port_enabled: false`).
   Expected: canary `failed=0` and `RESULT: GREEN`; upgrade `failed=0` and `Upgraded 1 node(s): ['dse-node-3.lab']`;
   the first `grep` prints two `RESULT: GREEN` lines; the second prints `dse-node-3.lab: storage_port 7000,
   ssl_storage_port 7001, internode_encryption rack, server_encryption_options keys carried: keystore,
   keystore_password, require_client_auth, require_endpoint_verification, store_type, truststore, truststore_password
   (passwords not shown), DSE's enable_legacy_ssl_storage_port true not carried, legacy_ssl_storage_port_enabled
   false`.
   ```
   ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true -e canary_abort_on_dse_schema_change=false -e capture_tag=q50-b 2>&1 | tee $C/1-b/05-canary-start.txt
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q50-b 2>&1 | tee $C/1-b/06-upgrade.txt
   grep -h '^RESULT' ../captures/q50-b/canary-preflight.txt ../captures/q50-b/canary-after-dse-node-3.lab.txt
   grep -h -o 'dse-node-3.lab: storage_port [^"]*' ../captures/q50-b/upgrade-dse-node-3.lab.log
   ```
   **Rerun line** (only after a stop). Expected: `failed=0`, and `Upgraded 0 node(s): []` if node 3 was already upgraded
   (otherwise as above); then the two `grep` lines, as above:
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q50-b 2>&1 | tee $C/1-b/06-upgrade-rerun-$(date -u +%H%M%S).txt
   ```
   A failed upgrade: save the logs, then stop and report:
   ```
   for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/1-b/06-fail-n$n-log.txt; done
   ```
7. The mixed phase, then the canary mark before the rollback. Expected:
   * check: `failed=0`; node 3 `dse-node-3.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false,
     listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from 192.168.57.11
     192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000; captures/q50-b/c1/tls-dse-node-3.lab.txt`;
     nodes 1 and 2 as in step 4, with `c1`. More connections listed than these: **(report and continue)**;
   * the `grep` prints the two lines `  192.168.57.11:7000 … 11  (pre-4.0 dialect)` and the same for `192.168.57.12`;
   * canary: totals `write_failures=0, read_failures=0, wrong_reads=0`; RESULT GREEN, or RED only with `coordinator
     dse-node-3.lab was unavailable N time(s)`; then a line `marked q50b-rollback at …`.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q50-b/c1 2>&1 | tee $C/1-b/07-check-c1.txt
   nt 3 cc5 compatstatus > $C/1-b/07b-compatstatus.txt; grep -E '^  192\.168\.57\.1[12]:7000 +11  \(pre-4\.0 dialect\)$' $C/1-b/07b-compatstatus.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q50-b -e canary_mark=q50b-rollback 2>&1 | tee $C/1-b/07c-canary.txt
   ```
8. **The rollback** of node 3 (once): after it, no node runs HCD 2.0 (the runbook's "last rollback"). Expected:
   `failed=0`. If it fails or refuses: save the logs with `ev 1-b`, then stop and report; never run it again, never
   start DSE or HCD 2.0 by hand.
   ```
   date -u '+%F %T' | tee $C/1-b/08-rollback-start.txt; ansible-playbook $I playbooks/rollback-node.yml -e target=dse-node-3.lab 2>&1 | tee $C/1-b/09-rollback.txt; date -u '+%F %T' | tee $C/1-b/09a-rollback-end.txt
   ```
   Second block, right after: node 3's listening ports, then how nodes 1, 2 and 3 see node 3, every 10 s or so, for at
   most 10 minutes. Expected: a `LISTEN` line on port 7000 and one on 7001; the poll ends with `node1-sees=UN
   node2-sees=UN node3-sees=UN` (A48: at the first line, 22 s after the rollback's end). That line coming more than 5
   minutes after the time in `09a-rollback-end.txt`: **(report and continue)**. `LIMIT REACHED`: run `ev 1-b`, then
   stop and report.
   ```
   on 3 'sudo ss -tln "( sport = :7000 or sport = :7001 )"' | tee $C/1-b/09b-n3-listen.txt
   end=$(( $(date +%s) + 600 )); while :; do a=$(nt 1 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); b=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); c=$(nt 3 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node1-sees=$a node2-sees=$b node3-sees=$c"; [ "$a$b$c" = UNUNUN ] && break; [ $(date +%s) -ge $end ] && { echo "LIMIT REACHED"; break; }; sleep 10; done 2>&1 | tee $C/1-b/10-un-poll.txt
   ```
   **Rerun poll** (only after a stop; expected as the poll above; it keeps `10-un-poll.txt`):
   ```
   end=$(( $(date +%s) + 600 )); while :; do a=$(nt 1 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); b=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); c=$(nt 3 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node1-sees=$a node2-sees=$b node3-sees=$c"; [ "$a$b$c" = UNUNUN ] && break; [ $(date +%s) -ge $end ] && { echo "LIMIT REACHED"; break; }; sleep 10; done 2>&1 | tee $C/1-b/10b-un-poll.txt
   ```
9. **The three checks**, right after the poll, in this order, one block each (runbook §4: the repair on DSE after the
   last rollback; then what an abandoned upgrade or the next access-control change would do). First the connections
   (which port each pair uses now). Every result here is **observe (report and continue)**.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q50-b/before-checks 2>&1 | tee $C/1-b/11-check-before.txt
   ```
   Expected: `failed=0` and three `Report` lines as in step 4 with `before-checks`. `failed=` other than 0: run `ev
   1-b`, then stop and report.

   **9a. The repair on DSE** (`nodetool repair -full -pr`, then `nodetool repair -full -pr system_distributed`, on each
   node in turn). Prints a time, six `exit=` lines and the refusal lines. Expected: either six `exit=0` and no refusal
   (as step 5), or a failed repair with `Some nodes involved in repair are on an incompatible major version` (row 3, at
   version 11): **observe**. An `exit=124` line (the 30-minute limit of `ntl`: the repair may still run on the node):
   stop and report.
   ```
   chk_repair a
   ```
   **9b. NodeSync on for `lab.scratch`, then off again.** It turns the flag on (through node 1) and the NodeSync service
   on, on every node (the runbook's reverse of §1 item 3, without the yaml change), waits 5 minutes, reads what NodeSync
   recorded for the table, saves the NodeSync WARN and ERROR lines and the refusal lines, then turns the service off on
   every node and the flag off. About 6 minutes. Expected: three `The NodeSync service is running` lines, then (after
   the wait) the last lines of the `nodesync_status` read (`(N rows)`), the refusal lines, three `The NodeSync service
   is not running` lines, and no error from the two `ALTER` statements. Rows with a `last_successful_validation` time
   mean NodeSync validated between the nodes; `Group NODESYNC does not support messaging version <x>` lines mean DSE
   refused it: **observe** both (an error from that read, or `(0 rows)`, too; the read is not a refusal, so `verdict`
   ignores it). If `nodetool nodesyncservice enable` prints an error, or the status stays `not running` (`m1-prepare`
   wrote `enabled: false` into DSE's `cassandra.yaml`, and whether the command overrides it at run time was not
   checked): **observe**, and say so in the answer; NodeSync then sent nothing, so 9b shows nothing about refusals.
   ```
   chk_nodesync a
   ```
   **9c. A `CREATE ROLE` and a `GRANT` through each DSE node** (roles `q50a_n1`, `q50a_n2`, `q50a_n3`, without login;
   `SELECT` on the keyspace `lab`; `IF NOT EXISTS`, so it can run twice), then `LIST ALL PERMISSIONS` of the three
   through each node. Expected: no output from the statements (no error); three lines `…roles-list-nN.txt:3` (each node
   lists the `SELECT` of the three roles); the refusal lines. `Group AUTH does not support messaging version <x>`, an
   error, or a count other than 3: **observe**.
   ```
   chk_roles a
   ```
10. The verdict of step 9. It prints `FOUND:` followed by what it found (`refusal-lines`: a refusal line was logged;
    `repair-exit-code`: a repair exited with a code other than 0; `repair-output`: a refusal text in a repair's output;
    `statement-error`: a role or `ALTER` statement returned an error; `ssh-failed`: a node's log could not be read),
    or `NONE`. Two reasons are not refusals: `ssh-failed`, and a `statement-error` that is a connection error of cqlsh
    (`Connection error`, `NoHostAvailable`). If the only reasons are of these kinds: delete that check's done file
    (`rm $C/1-b/a/<check>-done.txt`, with `repair`, `nodesync` or `roles`), run the check again, then `verdict a` again;
    the same again: stop and report. The same holds for `verdict b` in step 11 (with `$C/1-b/b/`).
    ```
    verdict a
    ```
    `NONE`: skip step 11, go on with step 12 (the setting needed no restart after the last rollback, in this run).
    `FOUND: …`: do step 11 (the runbook's remedy).
11. **Only after `FOUND`: the runbook's remedy** (runbook §4, decision 3af): restart every DSE node, node 3 included,
    one at a time, then repeat the three checks. For each node, first its `rs` line (**once**; expected `restart
    command exit=0`), then its `seen` line (expected: the last line `nodeN-UN-count=3 nodeN-sees-n3=UN`, within 5
    minutes; the lab took 64 to 77 s in A44). `restart command exit=` other than 0, or `LIMIT REACHED`: run `ev
    1-b/r`, then stop and report. Requests failed during the restarts are **(report and continue)**.
    ```
    mkdir -p $C/1-b/r; rs 1 1-b/r/restart-n1.txt
    seen 1 300 1-b/r/seen-n1.txt
    ```
    ```
    rs 2 1-b/r/restart-n2.txt
    seen 2 300 1-b/r/seen-n2.txt
    ```
    ```
    rs 3 1-b/r/restart-n3.txt
    seen 3 300 1-b/r/seen-n3.txt
    ```
    Then the three checks again with the tag `b` (roles `q50b_n1` to `q50b_n3`), one block each, and `verdict b`.
    Expected as in step 9, and `NONE` (the runbook expects the restarts to end the refusals; not run). `FOUND` again:
    **(report and continue)**: it is the result.
    ```
    chk_repair b
    ```
    ```
    chk_nodesync b
    ```
    ```
    chk_roles b
    ```
    ```
    verdict b
    ```
12. The end of the section. Expected:
    * check: `failed=0`, three `Report` lines `dse-node-N.lab (dse 6.9.26): internode_encryption rack,
      enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN;
      captures/q50-b/after-checks/tls-dse-node-N.lab.txt`;
    * verify passes;
    * canary (since the mark of step 7): totals with `wrong_reads=0`; failures as the canary rules above say;
    * m1-logs: `failed=0`, or a failure whose only cause is `handshake_errors` above 0 on a DSE node: **(report and
      continue)**, with that node's `logs-…` file from `../captures/q50-b/logs-rollback/` pasted in the answer; any
      other failure: stop and report;
    * canary-stop: `failed=0`.
    ```
    ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q50-b/after-checks 2>&1 | tee $C/1-b/12-check-after.txt
    ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/1-b/13-verify.txt
    ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q50-b -e canary_since=q50b-rollback 2>&1 | tee $C/1-b/14-canary-rollback.txt
    ansible-playbook $I playbooks/m1-logs.yml -e capture_tag=q50-b/logs-rollback -e "m1_since=\"$(cat $C/1-b/08-rollback-start.txt)\"" 2>&1 | tee $C/1-b/15-m1-logs.txt
    ansible-playbook $I playbooks/canary-stop.yml -e capture_tag=q50-b 2>&1 | tee $C/1-b/16-canary-stop.txt
    ```

In the answer: the rollback's start and end times and the first poll line with three `UN`; a table with one row per
check (9a, 9b, 9c, and the `b` checks if step 11 ran) and the columns: the result (the `exit=` lines; the NodeSync
status lines and the `(N rows)` line, and whether the rows have a `last_successful_validation`; the role statements'
output and the counts), the refusal lines (pasted whole, with their node), and the time; the verdict(s); the ports of
`11-check-before.txt` and `12-check-after.txt` (which peer connects to which port of which node, from the `Report`
lines and the files they name); the canary's `totals` and `per coordinator` lines of step 12. Then the commit lines
(expected: the push succeeds; if it is rejected, run `git -C ../.. pull --rebase && git -C ../.. push` once; if that
fails too, stop and report):
```
mkdir -p $C/1-b/lab && cp -r ../captures/q50-b/. $C/1-b/lab/
find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
git -C ../.. add collect/answers/A50-tls-rollback-checks-6926.md collect/answers/captures/q50-6926 && git -C ../.. commit -m "A50: section 1" && git -C ../.. push
```

### 2. A44's rollback again: no legacy TLS port, node 3 the only upgraded node (A48 follow-up 6)
Directory `2-nob`, capture tag `q50-nob`. A fresh `rack` cluster with DSE's shipped `enable_legacy_ssl_storage_port:
false`; node 3 upgraded, then rolled back, with runbook §4's T1 right after the lab's rollback; a poll in the
background from before the rollback to the end; `gossipinfo` of node 3 from nodes 1 and 2 at fixed times; then,
depending on what nodes 1 and 2 show 5 minutes after the rollback, nothing, a restart of node 1 alone first, or a wait
for the one node that still shows node 3 `DN`. About 2 hours.

**What is expected.** A44 (the same case): nodes 1 and 2 showed node 3 `DN` until each was restarted (about 90 minutes),
and node 3 showed itself `UN`. A48 (with another node still upgraded) saw no such thing: the DSE node saw node 3 `UN` 30
s after the end of the lab's rollback. The A48 review expects A44's result here (no node reaches node 3), but each case
ran once: **observe**. The outcome decides two things: if nodes 1 and 2 recover by themselves, when (a second
measurement for T2's two-minute wait); if not, whether node 2 recovers once node 1 alone is restarted (then the
runbook's T2 could stop after the first restart).

**The canary in this section** counts failed requests in four windows, each from a mark: (W0) up to the rollback; (W1)
from the rollback to the decision of step 8; (W2) from that decision to T3 (the restarts, if any); (W3) after T3.
* W0, W3: no failed request. A failed request: stop and report.
* W1: failures coordinated by `dse-node-3.lab` are **(report and continue)** (the requests it took between its DSE
  start and T1; A44: every one failed); failures coordinated by `dse-node-1.lab` or `dse-node-2.lab` are **(report and
  continue)** too (expected none: they still see two replicas of three).
* W2: failures coordinated by `dse-node-1.lab` or `dse-node-2.lab` are **(report and continue)** (while one DSE node
  restarts, the other one, if it still shows node 3 `DN`, sees only itself among the replicas: its requests fail at
  `QUORUM`; A44 had 446). Failures coordinated by `dse-node-3.lab` (its client port is closed by T1): stop and report.
* Any wrong read: stop and report. A RED result only for `coordinator dse-node-N.lab was unavailable N time(s)`, or for
  the failures allowed above, is expected, and so is the line `WARNING: mark … saved over a red report` after it.
The number of failures per coordinator in each window is part of the result.

*If the session stops in this section,* go on from the first case below that holds, in this order. If a `pb` line
below prints `failed: …`, run the log-save line of the step that wrote that file if it has one (`ev 2-nob` for the
rollback), then stop and report. If `$C/2-nob/11-rollback-start.txt` exists and `$C/2-nob/21-t3-binary.txt` does not
(a stop between the rollback and T3), first run this line: it prints `poll running` if the background poll still
runs, and otherwise starts it again (it adds to the same file; the gap shows in its times):
```
kill -0 $(cat $C/2-nob/10-poll-pid.txt 2>/dev/null) 2>/dev/null && echo "poll running" || { bgpoll 2-nob/10-poll.txt 3600 > /dev/null 2>&1 & }
```
A `seen` line run again after a stop writes to a new file: add `-rerun` and the time before `.txt` in its file name
(for example `seen 1 300 2-nob/17-seen-n1-rerun-$(date -u +%H%M%S).txt`), so that the earlier files keep their times;
the newest file of a `seen` line decides what follows it (step 9's "last line").
* `pb 2-nob/27-canary-stop` prints `finished: …`: write the answer and run the commit lines.
* `pb 2-nob/27-canary-stop` prints `interrupted: …`: run step 11's canary-stop line again, then write the answer and
  run the commit lines.
* `$C/2-nob/21-t3-binary.txt` exists: go on from step 11.
* `$C/2-nob/20b-t3-status.txt` exists: if it holds three lines `== node N: 3`, go on from step 10's second block;
  otherwise run step 10's `for` line again (not its canary line) and go on as step 10 says.
* `pb 2-nob/20-canary-w2` prints `finished: …`: run step 10's `for` line, then go on as step 10 says.
* `pb 2-nob/20-canary-w2` prints `interrupted: …`: run step 10's first block again (its mark was perhaps not saved).
* `pb 2-nob/15b-canary-w1` prints `finished: …`: go on with step 9 for the case in the `CASE` line of `15-case.txt`.
  Never run an `rs` line again when its file exists: if it has `restart command exit=0`, run only the `seen` line after
  it again (its time limit starts again; write that in the answer), then go on; if it has no such line, stop and report.
  A wait (`18-wait-…`) whose newest file ends without `UN-count=3` or `LIMIT REACHED`: run that `seen` line again
  (with `-rerun` and the time); its 10 minutes start again: write in the answer when the first one started.
* `$C/2-nob/15-case.txt` has a `CASE` line: run step 8's canary line (again, if `pb 2-nob/15b-canary-w1` printed
  `interrupted: …`), then step 9.
* `$C/2-nob/15-case.txt` exists without a `CASE` line: run step 8's `a=…` line again, then go on as step 8 says.
* `$C/2-nob/13-t1.txt` exists: run step 7 again (it adds three samples to the `gossipinfo` files; times already past
  run at once, and the counts at its end are then above 3), then step 8.
* `pb 2-nob/12-rollback` prints `finished: …`: if `12c-rollback-end-epoch.txt` does not exist, stop and report
  (steps 7 and 8 need it); otherwise run step 6's third line (the `if` line), then step 7.
* `$C/2-nob/11-rollback-start.txt` exists: stop and report. Never run the rollback again.
* `pb 2-nob/07c-canary-w0` prints `finished: …`: go on from step 6.
* `pb 2-nob/07c-canary-w0` prints `interrupted: …`: run step 5's canary line again, then step 6.
* `pb 2-nob/06-upgrade-n3` prints a `finished: …` line: go on from step 4's `grep` lines, then step 5.
* `pb 2-nob/06-upgrade-n3` prints only `interrupted: …` lines: run step 4's **rerun line**, then go on as step 4 says.
* `$C/2-nob/05-canary-start.txt` exists: go on from step 4's second line (never run its canary line again).
* `pb 2-nob/01-e2e` prints `finished: …`: go on from step 3.
* Otherwise: from step 1.

1. The lab, the cluster of section 1 destroyed (two clusters do not fit in the host's memory), memory. Expected: `lab
   8009c3b`; `destroy.sh` ends without an error; `MEMORY OK` with 16384.
   ```
   [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 8009c3b ] && echo "lab 8009c3b" || echo "LAB NOT AT 8009c3b: stop"
   unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -2; mem 2-nob 16384
   ```
2. A fresh `rack` cluster, as section 1 step 2's first block. Expected as there.
   ```
   LAB_INTERNODE_ENCRYPTION=rack DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz LAB_MEM=4096 TOOLS_MEM=2048 ../test-env/scripts/e2e.sh 2>&1 | tee $C/2-nob/01-e2e.txt
   ```
3. Expected as section 1 step 2's second block, then `failed=0` and three `Report` lines `dse-node-N.lab (dse 6.9.26):
   internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN;
   captures/q50-nob/c0/tls-dse-node-N.lab.txt`.
   ```
   mem 2-nob/vms 2048
   ansible-playbook $I playbooks/dataset.yml 2>&1 | tee $C/2-nob/02-dataset.txt
   ansible-playbook $I playbooks/m1-prepare.yml 2>&1 | tee $C/2-nob/02-m1-prepare.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/2-nob/02-verify.txt
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q50-nob/c0 2>&1 | tee $C/2-nob/03-check-c0.txt
   ```
4. The canary (a new run), then node 3 upgraded. Expected as section 1 step 6, with `q50-nob`, and `DSE's
   enable_legacy_ssl_storage_port false not carried` in the carried line.
   ```
   ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true -e capture_tag=q50-nob 2>&1 | tee $C/2-nob/05-canary-start.txt
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q50-nob 2>&1 | tee $C/2-nob/06-upgrade-n3.txt
   grep -h '^RESULT' ../captures/q50-nob/canary-preflight.txt ../captures/q50-nob/canary-after-dse-node-3.lab.txt
   grep -h -o 'dse-node-3.lab: storage_port [^"]*' ../captures/q50-nob/upgrade-dse-node-3.lab.log
   ```
   **Rerun line** (only after a stop; expected as section 1 step 6's rerun line):
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q50-nob 2>&1 | tee $C/2-nob/06-upgrade-n3-rerun-$(date -u +%H%M%S).txt
   ```
   A failed upgrade: save the logs, then stop and report:
   ```
   for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/2-nob/06-fail-n$n-log.txt; done
   ```
5. The mixed phase, then the canary mark before the rollback (end of W0). Expected:
   * check: `failed=0`; node 3 as in section 1 step 7, with `q50-nob/c1`; nodes 1 and 2 as in step 3, with `c1`. More
     connections listed: **(report and continue)** (A44 had one more, node 2 to node 3's 7000);
   * the `grep` prints the two `11  (pre-4.0 dialect)` lines of section 1 step 7;
   * canary (W0): totals `write_failures=0, read_failures=0, wrong_reads=0`; RESULT GREEN or RED only with `coordinator
     dse-node-3.lab was unavailable N time(s)`; a line `marked q50n-w1 at …`.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q50-nob/c1 2>&1 | tee $C/2-nob/07-check-c1.txt
   nt 3 cc5 compatstatus > $C/2-nob/07b-compatstatus.txt; grep -E '^  192\.168\.57\.1[12]:7000 +11  \(pre-4\.0 dialect\)$' $C/2-nob/07b-compatstatus.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q50-nob -e canary_mark=q50n-w1 2>&1 | tee $C/2-nob/07c-canary-w0.txt
   ```
6. **The background poll, the rollback** of node 3 (once), **then T1** at once: one block of three lines, pasted
   together. The first line starts the poll in the background (it prints a job number such as `[1] 12345`, and later
   `Done` when its hour is up; it writes only to `10-poll.txt`); the third line runs T1 only if the rollback finished.
   Expected: `failed=0` in the recap; a time; `not running`; a time; then one `LISTEN` line, on port 7000, and none on
   7001 (the case of runbook §4 applies). `ROLLBACK NOT FINISHED: stop`, or a failed or refused rollback: run `ev
   2-nob`, then stop and report; never run the rollback again, never start DSE or HCD 2.0 by hand. A `LISTEN` line on
   7001: stop and report.
   ```
   bgpoll 2-nob/10-poll.txt 3600 > /dev/null 2>&1 &
   date -u '+%F %T' | tee $C/2-nob/11-rollback-start.txt; ansible-playbook $I playbooks/rollback-node.yml -e target=dse-node-3.lab 2>&1 | tee $C/2-nob/12-rollback.txt; date -u '+%F %T' | tee $C/2-nob/12a-rollback-end.txt; date +%s > $C/2-nob/12c-rollback-end-epoch.txt
   if [ "$(pb 2-nob/12-rollback)" = "finished: $C/2-nob/12-rollback.txt" ]; then nt 3 dse disablebinary; nt 3 dse statusbinary | tee $C/2-nob/13-t1.txt; date -u '+%F %T' | tee -a $C/2-nob/13-t1.txt; on 3 'sudo ss -tln "( sport = :7000 or sport = :7001 )"' | tee $C/2-nob/13b-n3-listen.txt; else echo "ROLLBACK NOT FINISHED: stop"; fi
   ```
7. **Node 3 as nodes 1 and 2 hold it**, 1, 2 and 5 minutes after the rollback's end (the block waits for each time by
   itself; about 5 minutes in all). After each sample it prints the newest line of the background poll. **Observe**:
   expected either A44's state (`STATUS:<n>:hibernate,true`, `heartbeat:0`, no `TOKENS`) or a `NORMAL` state with
   `TOKENS`, as A48's node 2 held it. The poll lines show `node3-sees=off` until DSE runs on node 3.
   ```
   for t in 60 120 300; do w=$(( $(cat $C/2-nob/12c-rollback-end-epoch.txt) + t )); while [ $(date +%s) -lt $w ]; do sleep 5; done; for n in 1 2; do { echo "== $(date -u +%T) node $n about node 3, rollback end +${t}s"; nt $n dse gossipinfo 2>&1 | awk '/^\/192\.168\.57\.13$/ {p=1; print; next} /^\// {p=0} p'; } >> $C/2-nob/14-gossip-n$n.txt; done; tail -1 $C/2-nob/10-poll.txt; done; grep -c '^== ' $C/2-nob/14-gossip-n1.txt $C/2-nob/14-gossip-n2.txt
   ```
   Expected at the end: `…14-gossip-n1.txt:3` and `…14-gossip-n2.txt:3`.
8. **The decision**, 5 minutes after the rollback's end (so at least 5 minutes after node 3 showed itself `UN`: the
   lab's rollback ends only once it does). First block: the evidence of this moment (as A44's G1), then how nodes 1 and
   2 show node 3 now, with the case. Expected: one of `CASE A` (both still show node 3 `DN`), `CASE B` (both show it
   `UN`), `CASE C node 1` or `CASE C node 2` (only that node still shows it `DN`). `UNKNOWN` (a nodetool did not
   answer): wait 30 s and run the `a=…` line again; `UNKNOWN` again: stop and report.
   ```
   ev 2-nob/at-decision
   a=$(nt 1 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); b=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); case "$a$b" in UNUN) v="CASE B";; DNDN) v="CASE A";; DNUN) v="CASE C node 1";; UNDN) v="CASE C node 2";; *) v="UNKNOWN";; esac; echo "$(date -u +%T) node1-sees=$a node2-sees=$b $v" | tee -a $C/2-nob/15-case.txt
   ```
   Then, once the case is known (not `UNKNOWN`), the canary of W1 (end of W1, rules above; a line `marked q50n-w2 at
   …`):
   ```
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q50-nob -e canary_since=q50n-w1 -e canary_mark=q50n-w2 2>&1 | tee $C/2-nob/15b-canary-w1.txt
   ```
9. **What the case asks for** (runbook §4 T2, with one change for case A: node 1 alone first). Each `rs` line runs
   **once** (expected `restart command exit=0`; otherwise run `ev 2-nob`, then stop and report). A `seen … 300` line
   follows a restart: expected its last line `nodeN-UN-count=3 nodeN-sees-n3=UN` (A44: 64 to 77 s); `LIMIT REACHED`:
   run `ev 2-nob`, then stop and report. A `seen … 600` line is a wait without a restart, up to 10 minutes: both its
   endings are results (**observe**).
   * **CASE B** (nodes 1 and 2 recovered by themselves): nothing to run; go on with step 10. The second measurement of
     T2's wait is in `10-poll.txt`: the first line with `node3-sees=UN`, and the first with `node1-sees=UN`, then
     `node2-sees=UN`.
   * **CASE A** (both `DN`): restart node 1 only, wait until it shows the three nodes `UN`:
     ```
     rs 1 2-nob/16-restart-n1.txt
     seen 1 300 2-nob/17-seen-n1.txt
     ```
     Then node 2, **without a restart**, for up to 10 minutes:
     ```
     seen 2 600 2-nob/18-wait-n2.txt
     ```
     Its last line `node2-UN-count=3 node2-sees-n3=UN`: node 2 recovered after node 1's restart alone; go on with step
     10. `LIMIT REACHED`: restart node 2 too, then step 10:
     ```
     rs 2 2-nob/19-restart-n2.txt
     seen 2 300 2-nob/19b-seen-n2.txt
     ```
   * **CASE C node 2** (node 1 recovered by itself, node 2 not): node 2, without a restart, for up to 10 minutes, then,
     only if its last line is `LIMIT REACHED`, its restart:
     ```
     seen 2 600 2-nob/18-wait-n2.txt
     ```
     ```
     rs 2 2-nob/19-restart-n2.txt
     seen 2 300 2-nob/19b-seen-n2.txt
     ```
   * **CASE C node 1** (node 2 recovered by itself, node 1 not): the same with node 1:
     ```
     seen 1 600 2-nob/18-wait-n1.txt
     ```
     ```
     rs 1 2-nob/19-restart-n1.txt
     seen 1 300 2-nob/19b-seen-n1.txt
     ```
10. The canary of W2, then **T3**. First block. Expected: the canary rules above for W2, and a line `marked q50n-w3 at
    …`; then three lines `== node N: 3` (the `UN` lines each node shows). A count other than 3: wait one minute and run
    the `for` line again; still not 3: run `ev 2-nob`, then stop and report.
    ```
    ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q50-nob -e canary_since=q50n-w2 -e canary_mark=q50n-w3 2>&1 | tee $C/2-nob/20-canary-w2.txt
    for n in 1 2 3; do echo "== node $n: $(nt $n dse status 2>/dev/null | grep -c '^UN')"; done | tee $C/2-nob/20b-t3-status.txt
    ```
    Second block, only then: the client port of node 3 back. Expected: `running`, then a time.
    ```
    nt 3 dse enablebinary; nt 3 dse statusbinary | tee $C/2-nob/21-t3-binary.txt; date -u '+%F %T' | tee -a $C/2-nob/21-t3-binary.txt
    ```
11. After T3 (the block starts with a 5-minute wait, and stops the background poll). Expected:
    * the first line prints `poll stopped` (the background poll ends within about 30 s);
    * check: `failed=0`; three `Report` lines `dse-node-N.lab (dse 6.9.26): internode_encryption rack,
      enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN;
      captures/q50-nob/after-t3/tls-dse-node-N.lab.txt`;
    * verify passes;
    * canary (W3, since the mark of step 10): totals `write_failures=0, read_failures=0, wrong_reads=0`;
    * m1-logs: as section 1 step 12 (with `q50-nob/logs-rollback`);
    * the `wc -l` line prints three line counts above 0 (each node's `system.log` from the rollback's start on);
    * canary-stop: `failed=0`; write its totals down.
    ```
    sleep 300; touch $C/2-nob/10-poll-stop.txt && echo "poll stopped"; ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q50-nob/after-t3 2>&1 | tee $C/2-nob/22-check-after-t3.txt
    ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/2-nob/23-verify.txt
    ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q50-nob -e canary_since=q50n-w3 2>&1 | tee $C/2-nob/24-canary-w3.txt
    ansible-playbook $I playbooks/m1-logs.yml -e capture_tag=q50-nob/logs-rollback -e "m1_since=\"$(cat $C/2-nob/11-rollback-start.txt)\"" 2>&1 | tee $C/2-nob/25-m1-logs.txt
    for n in 1 2 3; do on $n 'sudo cat /var/log/cassandra/system.log' | since $C/2-nob/11-rollback-start.txt > $C/2-nob/26-system-log-n$n.txt; done; wc -l $C/2-nob/26-system-log-n*.txt
    ansible-playbook $I playbooks/canary-stop.yml -e capture_tag=q50-nob 2>&1 | tee $C/2-nob/27-canary-stop.txt
    ```

In the answer: the case of step 8; from `10-poll.txt`, the first line with `node3-sees=UN` and, for nodes 1 and 2, the
first line where each shows node 3 `UN` (by itself, or after which restart), against the rollback's end
(`12a-rollback-end.txt`) and T1 (`13-t1.txt`); the times of each restart and of the last line of each `seen` file;
for case A, whether node 2 recovered without its own restart, and when; the three samples of `14-gossip-n1.txt` and
`14-gossip-n2.txt` (the `generation`, `heartbeat`, `STATUS` and `NET_VERSION` lines, and whether `TOKENS` is present);
the connections in `at-decision/fail-n*-conn.txt` (between which nodes, on which port); a table of the canary per window
(W0 to W3) and per coordinator (`write_failures`, `read_failures`, from the `per coordinator` lines of `07c-`, `15b-`,
`20-` and `24-canary-…`); the `Report` lines of steps 5 and 11. Then the commit lines (push fallback as in section 1):
```
mkdir -p $C/2-nob/lab && cp -r ../captures/q50-nob/. $C/2-nob/lab/
find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
git -C ../.. add collect/answers/A50-tls-rollback-checks-6926.md collect/answers/captures/q50-6926 && git -C ../.. commit -m "A50: section 2" && git -C ../.. push
```
Leave the cluster as it is.

### End
Set the Completeness row of the answer's header, then search the answer file for `{`, `}`, `;` at line ends,
`public `, `private `, `return `, `import `, `new ` (`AGENTS.md`); a hit in a pasted command output or log line is fine;
a hit in your own sentences means code: rewrite it. Then:
```
git -C ../.. add collect/answers/A50-tls-rollback-checks-6926.md && git -C ../.. commit -m "A50: final" && git -C ../.. push
```
