# Q48 — Lab round on DSE 6.9.26: two rollbacks with internode TLS

**Status: READY (2026-10-08).** Q48 is a checklist: run the steps in order, exactly as written, copying each command
block whole. **If anything differs from the expected result, stop and report; do not recover or improvise.** Steps
marked **(report and continue)** are the only exceptions. In the answer, for every step: its number, the UTC time
(`date -u`) and "as expected" or what differed.

**What it is for.** A44 found that after a rollback with internode TLS on DSE 6.9.26 the other DSE nodes saw the
rolled-back node `DN` until each was restarted (`collect/REVIEW-ROUND3.md`, A44 §6). The runbook now has two answers
(decision 3ab): (b) DSE's `enable_legacy_ssl_storage_port: true` on every DSE node before the first upgrade (runbook
§1, "Internode TLS on DSE 6.9"), and, without (b), the steps T0 to T3 of runbook §4 ("With internode TLS on DSE 6.9").
Neither was run. Q48 runs both, on fresh DSE 6.9.26 clusters with `internode_encryption: rack` (three racks of one
node: every pair encrypted):
* **section 1**, with (b): node 3 upgraded, then rolled back. Expected: every node sees node 3 `UN` within a short
  time, no failed request;
* **section 2**, without (b), with node 1 still upgraded: node 3 upgraded, then node 1, then node 3 rolled back with
  T1 to T3 by hand (only node 2 is a DSE node to restart). The question: does the upgraded node 1 see node 3 `UN`
  without a restart?
* **section 3**, two source questions whose answers can change the runbook.

**The lab and the runbook.** The lab's `rollback-node.yml` does not implement T0 or T1: it starts DSE with the restored
`cassandra.yaml` unchanged and waits until DSE accepts CQL connections, so T0 (`start_native_transport: false`)
cannot be used with it. Section 2 runs T1 (`nodetool disablebinary`) by hand right after the playbook returns, later
than the runbook says: requests through node 3 before T1 can fail (the canary rules of section 2 say which). As in
Q44, the rollback skips runbook §4 step 5 (`dsepreflight --paxos-rollback`).

**Answer** in `collect/answers/A48-tls-rollbacks-6926.md`, header from `collect/ANSWER-TEMPLATE.md` (questionnaire
`Q48-tls-rollbacks-6926.md`; DSE version `6.9.26` with its tag and DSE commit; secondary version: HCD 2.0 with the commit
`05d24b6052` of Q44 section 0; comparison baseline n/a (lab run); Completeness: the sections answered), then one
section per section of Q48. Every command writes its output straight into the capture directory; a summary in the
answer never replaces the file. No passwords in committed files. Facts only, no DSE code. No commits in the lab
submodule or of its pointer. Command lines in the blocks may be longer than the text: copy them whole.

### Host memory (`AGENTS.md`, "The lab host")
Run no other heavy workload on the host. Each section starts with `mem <dir> <minimum>` (defined in the setup): it saves
`free -m`, prints it, and prints `MEMORY OK` or `MEMORY LOW: stop`. The minimum is `16384` before the VMs are created
and `2048` while they run. On `MEMORY LOW: stop`: close other workloads and run the same `mem` line again; if it still
says `MEMORY LOW: stop`, stop and report. On any failed request (the ones section 2 allows included: for its window),
stall or failed playbook, also save the host's kernel log and the log of `systemd-oomd` for the window, as `AGENTS.md`
says.

### Setup
Once, from the repository root. The submodule pointer of the branch is now `8009c3b`, the lab commit Q44 section 7
ran with: the normal `git submodule update` gives it (no checkout by hand, unlike Q44 section 7).
```
git fetch && git checkout dse-to-cc5 && git pull && git submodule update --init docs/dse-to-cc5/lab && git -C docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```
Expected last line: `8009c3b`. Otherwise stop and report.

In every terminal you use, from the repository root, type `bash` and Enter first, then paste the block:
```
cd docs/dse-to-cc5/lab/ansible
export DSE_VERSION=6.9.26 LAB_INTERNODE_COMPRESSION=all ANSIBLE_TIMEOUT=60
unset LAB_INTERNODE_ENCRYPTION LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED LAB_PREFIX
I="-i inventories/vagrant/hosts.yml"; R=$(cd ../../../.. && pwd); C=$R/docs/dse-to-cc5/collect/answers/captures/q48-6926; K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519
on() { local node=$1; shift; ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "$@"; }
nt() { local node=$1 prod=$2; shift 2; timeout 120 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "sudo /opt/$prod/bin/nodetool $*"; }
pb() { for f in $C/$1*.txt; do [ -e "$f" ] || continue; if ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $f"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $f"; else echo "finished: $f"; fi; done; }
mem() { mkdir -p $C/$1; free -m > $C/$1/host-free.txt; cat $C/$1/host-free.txt; awk -v min=$2 '/^Mem:/ {a=$7} END {print ((a >= min) ? "MEMORY OK" : "MEMORY LOW: stop")}' $C/$1/host-free.txt; }
ev() { for n in 1 2 3; do p=$(on $n 'systemctl is-active --quiet cc5 && echo cc5 || echo dse'); on $n 'sudo tail -300 /var/log/cassandra/system.log' > $C/$1/fail-n$n-log.txt; on $n 'sudo ss -tn state established "( sport = :7000 or sport = :7001 or dport = :7000 or dport = :7001 )"' > $C/$1/fail-n$n-conn.txt; nt $n $p gossipinfo > $C/$1/fail-n$n-gossipinfo.txt 2>&1; done; ls $C/$1/fail-*; }
mkdir -p $C; touch $C/../../A48-tls-rollbacks-6926.md; ls -d $R/AGENTS.md $C
```
Expected: the last line prints the path of `AGENTS.md` and of the capture directory. `on N '<command>'` runs a command
on node N (192.168.57.1N); `nt N dse <args>` or `nt N cc5 <args>` runs DSE's or HCD 2.0's nodetool on node N (given up
after 120 s). `pb <dir>/<file prefix>` prints, for each output file of a playbook run with that prefix, `finished:
<file>` (the run reached its recap with no failed or unreachable host), `failed: <file>` (a failed or unreachable host:
stop and report) or `interrupted: <file>` (no recap: the session stopped during the run). `ev <dir>` saves the evidence
of a node not seen `UN` (each node's last 300 log lines, its internode connections and its `gossipinfo`). Each command
line below sets the lab's TLS variables it needs itself: never `export` them.

**Stop and report**, in this round, means: run `ev <dir>` if the step says so, save the host's kernel log if a request
failed, write the answer up to that step, run the commit lines of the section, then stop. Never destroy, restart or
roll back anything because of a stop.

### If your session stops (restart block)
Open a new terminal, type `bash`, go to the repository root, paste the second block of the setup (not the first), then:
```
git -C ../.. pull; [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 8009c3b ] && echo "lab 8009c3b" || echo "LAB NOT AT 8009c3b: stop"; git -C ../.. status --short collect/answers; git -C ../.. log -3 --format='%cI %s' -- collect/answers/A48-tls-rollbacks-6926.md collect/answers/captures/q48-6926
```
A line `LAB NOT AT 8009c3b: stop`: stop and report. The newest `A48: section N` line is the last section
committed: go on with the next section, from its line "If the session stops in this section". Files listed by `status`
belong to the interrupted section: leave them, the steps you repeat rewrite them. The VMs and the canary keep running
while your session is stopped: do not destroy or restart anything because of the stop.

---

### 1. A rollback with DSE's legacy TLS port on (runbook §1 "Internode TLS on DSE 6.9", option (b))
Directory `1-b`, capture tag `q48-b`. A fresh `rack` cluster; DSE's `enable_legacy_ssl_storage_port: true` written
on every DSE node with a rolling restart, as runbook §1 does it (step 2b of its order of work), before the first
upgrade; HCD 2.0's `legacy_ssl_storage_port_enabled: false` (the runbook's combination, never run so far); node 3
upgraded, then rolled back. About 90 minutes.
*If the session stops in this section,* go on from the first case below that holds, in this order. If a `pb` line
below prints `failed: …`, run the log-save line of the step that wrote that file if it has one (`ev 1-b` for the
rollback), then stop and report.
* `pb 1-b/14-canary-stop` prints `finished: …`: write the answer and run the commit lines.
* `pb 1-b/14-canary-stop` prints `interrupted: …`: run step 8's canary-stop line again, then write the answer and run
  the commit lines.
* `pb 1-b/08-rollback` prints `finished: …`: run step 7's `ss` line and its **rerun poll**, then step 8 (if
  `08a-rollback-end.txt` does not exist, write in the answer that the rollback's end time was not recorded).
* `$C/1-b/07-rollback-start.txt` exists: stop and report. Never run the rollback again.
* `pb 1-b/06-upgrade` prints a `finished: …` line: go on from step 5's `grep` lines, then step 6.
* `pb 1-b/06-upgrade` prints only `interrupted: …` lines: run step 5's **rerun line**, then go on as step 5 says.
* `$C/1-b/05-canary-start.txt` exists: go on from step 5's second line (never run its canary line again).
* `pb 1-b/03-apply` prints a `finished: …` line: go on from step 4.
* `pb 1-b/03-apply` prints only `interrupted: …` lines: run step 3's **rerun line**, then step 4.
* `pb 1-b/01-e2e` prints `finished: …`: go on from step 2's second block.
* Otherwise: from step 1.

1. The lab, the Q44 cluster destroyed, memory, the HCD 2.0 tarball of Q44 section 0. Expected: `lab 8009c3b`;
   `destroy.sh` ends without an error; `MEMORY OK` with 16384; the sha256 line starts with
   `c21d9df514520c7d6cd4bf66f7e330ece4ceccc6f1aa3e459d370332278077eb` (the build `05d24b6052` of Q44; the branch
   `dse-to-cc5-integration` has not changed since). No such file, or another sum: stop and report.
   ```
   [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 8009c3b ] && echo "lab 8009c3b" || echo "LAB NOT AT 8009c3b: stop"
   unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -2; mem 1-b 16384
   sha256sum artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | tee $C/1-b/00-sha256.txt
   ```
2. A fresh DSE 6.9.26 cluster with `internode_encryption: rack` (`<path>`: the directory of your DSE 6.9.26 tarball, as
   in Q44). First block. Expected: the e2e file contains `SUCCESS — DSE 6.9.26 deployed.` and right after it `Internode
   encryption: rack; enable_legacy_ssl_storage_port: unset` (the variable; DSE keeps its shipped `false`); every recap
   has `failed=0`.
   ```
   LAB_INTERNODE_ENCRYPTION=rack DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz LAB_MEM=4096 TOOLS_MEM=2048 ../test-env/scripts/e2e.sh 2>&1 | tee $C/1-b/01-e2e.txt
   ```
   Second block. Expected: `MEMORY OK` with 2048; `failed=0` in the three recaps; m1-prepare reports NodeSync not
   running on every node; verify passes `Assert every counter holds the expected value`.
   ```
   mem 1-b/vms 2048
   ansible-playbook $I playbooks/dataset.yml 2>&1 | tee $C/1-b/02-dataset.txt
   ansible-playbook $I playbooks/m1-prepare.yml 2>&1 | tee $C/1-b/02-m1-prepare.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/1-b/02-verify.txt
   ```
3. **(b)**: DSE's `enable_legacy_ssl_storage_port: true` on the three DSE nodes, one at a time (client port off, drain,
   restart, wait until every node is `UN`). Expected: `failed=0`, and for each of the three nodes the `Report` line
   `dse-node-N.lab (dse): internode_encryption rack, enable_legacy_ssl_storage_port true, restarted (settings changed);
   sees every node UN`.
   ```
   LAB_INTERNODE_ENCRYPTION=rack LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true ansible-playbook $I playbooks/internode-tls-apply.yml 2>&1 | tee $C/1-b/03-apply.txt
   ```
   **Rerun line** (only after a stop, as the restart rules say). Expected: `failed=0`; the nodes already done report
   `unchanged, not restarted`, a node left half done `restarted (pending from an interrupted run)` or `restarted
   (settings changed)`:
   ```
   LAB_INTERNODE_ENCRYPTION=rack LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true ansible-playbook $I playbooks/internode-tls-apply.yml 2>&1 | tee $C/1-b/03-apply-rerun-$(date -u +%H%M%S).txt
   ```
   If the apply fails, save the logs, then stop and report:
   ```
   for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/1-b/03-fail-n$n-log.txt; done
   ```
4. The runbook's check after those restarts (both ports listening, every node `UN`). Expected: `failed=0`, and three
   `Report` lines `dse-node-N.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true,
   listening on [7000, 7001], sees 3 node(s) UN; captures/q48-b/c0/tls-dse-node-N.lab.txt`.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q48-b/c0 2>&1 | tee $C/1-b/04-check-c0.txt
   ```
5. The canary (a new run on this cluster), then node 3 upgraded (HCD 2.0's `legacy_ssl_storage_port_enabled: false`,
   the lab's default). Expected: canary `failed=0` and `RESULT: GREEN`; upgrade `failed=0` and `Upgraded 1 node(s):
   ['dse-node-3.lab']`; the first `grep` prints two `RESULT: GREEN` lines; the second prints `dse-node-3.lab:
   storage_port 7000, ssl_storage_port 7001, internode_encryption rack, server_encryption_options keys carried:
   keystore, keystore_password, require_client_auth, require_endpoint_verification, store_type, truststore,
   truststore_password (passwords not shown), DSE's enable_legacy_ssl_storage_port true not carried,
   legacy_ssl_storage_port_enabled false`.
   ```
   ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true -e capture_tag=q48-b 2>&1 | tee $C/1-b/05-canary-start.txt
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q48-b 2>&1 | tee $C/1-b/06-upgrade.txt
   grep -h '^RESULT' ../captures/q48-b/canary-preflight.txt ../captures/q48-b/canary-after-dse-node-3.lab.txt
   grep -h -o 'dse-node-3.lab: storage_port [^"]*' ../captures/q48-b/upgrade-dse-node-3.lab.log
   ```
   **Rerun line** (only after a stop, as the restart rules say). Expected: `failed=0`, and `Upgraded 0 node(s): []` if
   node 3 was already upgraded (otherwise as above); then the two `grep` lines, as above:
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q48-b 2>&1 | tee $C/1-b/06-upgrade-rerun-$(date -u +%H%M%S).txt
   ```
   A failed upgrade: save the logs, then stop and report:
   ```
   for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/1-b/06-fail-n$n-log.txt; done
   ```
6. The mixed phase with (b), then the canary mark before the rollback. Expected:
   * check: `failed=0`; node 3 `dse-node-3.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false,
     listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from 192.168.57.11
     192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000; captures/q48-b/c1/tls-dse-node-3.lab.txt`;
     nodes 1 and 2 as in step 4, with `c1`. More connections listed than these: **(report and continue)**;
   * the `grep` prints the two lines `  192.168.57.11:7000 … 11  (pre-4.0 dialect)` and the same for `192.168.57.12`;
   * canary: totals `write_failures=0, read_failures=0, wrong_reads=0`; RESULT GREEN, or RED only with `coordinator
     dse-node-3.lab was unavailable N time(s)` (its upgrade); then a line `marked q48b-rollback at …`, after a RED
     result together with the line `WARNING: mark q48b-rollback saved over a red report …`.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q48-b/c1 2>&1 | tee $C/1-b/06b-check-c1.txt
   nt 3 cc5 compatstatus > $C/1-b/06c-compatstatus.txt; grep -E '^  192\.168\.57\.1[12]:7000 +11  \(pre-4\.0 dialect\)$' $C/1-b/06c-compatstatus.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q48-b -e canary_mark=q48b-rollback 2>&1 | tee $C/1-b/06d-canary.txt
   ```
7. **The rollback** of node 3 (once). Expected: `failed=0` (the playbook delivers node 3's hints, drains and stops HCD
   2.0, restores DSE's files and configuration, starts DSE and waits until node 3 sees itself `UN`). If it fails or
   refuses: save the logs with `ev 1-b`, then stop and report; never run it again, never start DSE or HCD 2.0 by hand.
   ```
   date -u '+%F %T' | tee $C/1-b/07-rollback-start.txt; ansible-playbook $I playbooks/rollback-node.yml -e target=dse-node-3.lab 2>&1 | tee $C/1-b/08-rollback.txt; date -u '+%F %T' | tee $C/1-b/08a-rollback-end.txt
   ```
   Second block, right after: node 3's listening ports, then how nodes 1, 2 and 3 see node 3, every 10 s or so, for at
   most 10 minutes. Expected: the `ss` output has a `LISTEN` line on port 7000 and one on 7001 (with (b), runbook §4's
   T steps do not apply); the poll ends with `node1-sees=UN node2-sees=UN node3-sees=UN` (expected within seconds to a
   few minutes; how long is a result). That line coming more than 5 minutes after the time in `08a-rollback-end.txt`
   is a deviation from the runbook (its §4 treats a DSE node that still shows the rolled-back node `DN` 5 minutes
   after DSE started as a fault when the legacy port is on): **(report and continue)**. If the poll ends with `LIMIT
   REACHED`: run `ev 1-b`, then stop and report.
   ```
   on 3 'sudo ss -tln "( sport = :7000 or sport = :7001 )"' | tee $C/1-b/08b-n3-listen.txt
   end=$(( $(date +%s) + 600 )); while :; do a=$(nt 1 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); b=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); c=$(nt 3 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node1-sees=$a node2-sees=$b node3-sees=$c"; [ "$a$b$c" = UNUNUN ] && break; [ $(date +%s) -ge $end ] && { echo "LIMIT REACHED"; break; }; sleep 10; done 2>&1 | tee $C/1-b/09-un-poll.txt
   ```
   **Rerun poll** (only after a stop, as the restart rules say; expected as the poll above; it keeps `09-un-poll.txt`):
   ```
   end=$(( $(date +%s) + 600 )); while :; do a=$(nt 1 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); b=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); c=$(nt 3 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node1-sees=$a node2-sees=$b node3-sees=$c"; [ "$a$b$c" = UNUNUN ] && break; [ $(date +%s) -ge $end ] && { echo "LIMIT REACHED"; break; }; sleep 10; done 2>&1 | tee $C/1-b/09b-un-poll.txt
   ```
8. After the rollback. Expected:
   * the first line lists the connections to node 3's ports 7000 and 7001: **(report and continue)** (the review
     expects nodes 1 and 2 on 7001, the port they used while node 3 ran HCD 2.0; it is part of the result);
   * check: `failed=0`, three `Report` lines `dse-node-N.lab (dse 6.9.26): internode_encryption rack,
     enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN;
     captures/q48-b/rollback/tls-dse-node-N.lab.txt`;
   * verify passes;
   * canary (counted since the mark of step 6): totals `write_failures=0, read_failures=0, wrong_reads=0`; RESULT GREEN,
     or RED only with `coordinator dse-node-3.lab was unavailable N time(s)`. Failed requests are **(report and
     continue)**: paste the `per coordinator` lines in the answer (they are the result: (b) is expected to avoid them);
     a wrong read: stop and report;
   * m1-logs: `failed=0`, or a failure whose only cause is `handshake_errors` above 0 on a DSE node: **(report and
     continue)**, with that node's `logs-…` file from `../captures/q48-b/logs-rollback/` pasted in the answer; any
     other failure: stop and report;
   * canary-stop: `failed=0`.
   ```
   on 3 'sudo ss -tn state established "( sport = :7000 or sport = :7001 )"' | tee $C/1-b/10-n3-inbound.txt
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q48-b/rollback 2>&1 | tee $C/1-b/11-check-rollback.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/1-b/12-verify.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q48-b -e canary_since=q48b-rollback 2>&1 | tee $C/1-b/13-canary-rollback.txt
   ansible-playbook $I playbooks/m1-logs.yml -e capture_tag=q48-b/logs-rollback -e "m1_since=\"$(cat $C/1-b/07-rollback-start.txt)\"" 2>&1 | tee $C/1-b/13b-m1-logs.txt
   ansible-playbook $I playbooks/canary-stop.yml -e capture_tag=q48-b 2>&1 | tee $C/1-b/14-canary-stop.txt
   ```

In the answer: the `Report` lines of steps 4, 6 and 8; the rollback's start and end times (`07-rollback-start.txt`,
`08a-rollback-end.txt`); the first poll line where each node shows node 3 `UN`; the connections of `10-n3-inbound.txt`
(which peer, which port of node 3); the canary's `totals` and `per coordinator` lines of step 8. Then the commit lines
(expected: the push succeeds; if it is rejected, run `git -C ../.. pull --rebase && git -C ../.. push` once; if that
fails too, stop and report):
```
mkdir -p $C/1-b/lab && cp -r ../captures/q48-b/. $C/1-b/lab/
find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
git -C ../.. add collect/answers/A48-tls-rollbacks-6926.md collect/answers/captures/q48-6926 && git -C ../.. commit -m "A48: section 1" && git -C ../.. push
```

### 2. A rollback without (b), while node 1 stays upgraded (runbook §4, T1 to T3 by hand)
Directory `2-nob`, capture tag `q48-nob`. A fresh `rack` cluster with DSE's shipped `enable_legacy_ssl_storage_port:
false`; node 3 upgraded, then node 1; then node 3 rolled back, and runbook §4 "With internode TLS on DSE 6.9" by
hand: T1 on node 3, T2 (restart DSE on node 2, the only other DSE node), T3. About 2 hours.

**What is expected, from the code of `dse-to-cc5-integration` (not run).** Node 2 (DSE) dialed node 3 on its
`ssl_storage_port` while node 3 ran HCD 2.0, so after the rollback it sees node 3 `DN` until T2 restarts it, as in A44.
Node 1 (HCD 2.0) dials node 3 on `storage_port` as long as it takes it for an HCD 2.0 node (a version of 4.0 or later:
no pre-4.0 port choice); once it speaks the pre-4.0 dialect with it, it chooses the port by node 3's DSE version: from
node 3's new gossip state (`NET_VERSION` 1536, DSE 6.9.26) that is `storage_port`, and with no DSE version known (node
3's old HCD 2.0 state) it is `storage_port` too, since `legacy_ssl_storage_port_enabled` is `false`. DSE 6.9.26 accepts
TLS on `storage_port`, so node 1 and node 3 reach each other: **node 1 is expected to show node 3 `UN` within about a
minute, without a restart**, and node 3, seeing itself and node 1 alive (two of three replicas), to serve `QUORUM`
requests.

**The canary in this section** counts failed requests in four windows, each counted from a mark: (W0) up to the
rollback; (W1) from the rollback to T2; (W2) T2, the restart of node 2; (W3) after T3. Expected and stop:
* W0, W3: no failed request. A failed request: stop and report.
* W1: failures coordinated by `dse-node-3.lab` are **(report and continue)** (requests it took between its DSE start
  and T1's `disablebinary`; expected few or none, as it sees node 1 alive); so are failures coordinated by
  `dse-node-2.lab` (expected none; possible if node 2 learns from node 1 that node 3 is up while it cannot reach it:
  step 8 saves node 2's `gossipinfo`); failures coordinated by node 1: stop and report.
* W2: failures coordinated by `dse-node-1.lab` at `QUORUM` are **(report and continue)** (the runbook allows them
  while a DSE node restarts; expected none, as node 1 sees node 3 alive); failures by node 2 or node 3: stop and report.
* Any wrong read: stop and report. A RED result only for `coordinator dse-node-N.lab was unavailable N time(s)`
  (upgrades, the rollback, `disablebinary`, the restart), or for the failures allowed above, is expected, and so is
  the line `WARNING: mark … saved over a red report` after it.
The number of failures per coordinator in each window is part of the result.

*If the session stops in this section,* go on from the first case below that holds, in this order. If a `pb` line
below prints `failed: …`, run the log-save line of the step that wrote that file if it has one (`ev 2-nob` for the
rollback), then stop and report.
* `pb 2-nob/24-canary-stop` prints `finished: …`: write the answer and run the commit lines.
* `pb 2-nob/24-canary-stop` prints `interrupted: …`: run step 11's canary-stop line again, then write the answer and
  run the commit lines.
* `$C/2-nob/19-t3-binary.txt` exists: go on from step 11.
* `$C/2-nob/18b-t3-status.txt` exists: if it holds three lines `== node N: 3`, go on from step 10's second block;
  otherwise run step 10's `for` line again (not its canary line) and go on as step 10 says.
* `$C/2-nob/16-t2-restart.txt` exists: never run step 9's first block again. If the file has the line `restart command
  exit=0`, run step 9's **rerun poll**, then go on from step 10; otherwise stop and report.
* `$C/2-nob/14-compatstatus-n1.txt` exists: go on from step 8's second line, then step 9.
* `pb 2-nob/11-rollback` prints `finished: …`: if `$C/2-nob/12b-n3-listen.txt` does not exist, run step 6's second line
  (the `if` line) first; then run step 7's **rerun poll** and go on from step 8 (if `11b-rollback-end.txt` does not
  exist, write in the answer that the rollback's end time was not recorded; if `12-t1.txt` existed before that rerun,
  write that the T1 time it now holds is the rerun's).
* `$C/2-nob/10-rollback-start.txt` exists: stop and report. Never run the rollback again.
* `pb 2-nob/08-upgrade-n1` prints a `finished: …` line: go on from step 4's `grep` line, then step 5.
* `pb 2-nob/08-upgrade-n1` prints only `interrupted: …` lines: run step 4's **rerun line**, then go on as step 4 says.
* `pb 2-nob/06-upgrade-n3` prints a `finished: …` line: go on from step 3's `grep` lines, then step 4.
* `pb 2-nob/06-upgrade-n3` prints only `interrupted: …` lines: run step 3's **rerun line**, then go on as step 3 says.
* `$C/2-nob/05-canary-start.txt` exists: go on from step 3's second line (never run its canary line again).
* `pb 2-nob/01-e2e` prints `finished: …`: go on from step 2's second block.
* Otherwise: from step 1.

1. The lab, the cluster of section 1 destroyed (two clusters do not fit in the host's memory), memory. Expected: `lab
   8009c3b`; `destroy.sh` ends without an error; `MEMORY OK` with 16384.
   ```
   [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 8009c3b ] && echo "lab 8009c3b" || echo "LAB NOT AT 8009c3b: stop"
   unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -2; mem 2-nob 16384
   ```
2. A fresh `rack` cluster, as section 1 step 2. First block; expected as there.
   ```
   LAB_INTERNODE_ENCRYPTION=rack DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz LAB_MEM=4096 TOOLS_MEM=2048 ../test-env/scripts/e2e.sh 2>&1 | tee $C/2-nob/01-e2e.txt
   ```
   Second block. Expected as section 1 step 2's second block, then `failed=0` and three `Report` lines
   `dse-node-N.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000],
   sees 3 node(s) UN; captures/q48-nob/c0/tls-dse-node-N.lab.txt`.
   ```
   mem 2-nob/vms 2048
   ansible-playbook $I playbooks/dataset.yml 2>&1 | tee $C/2-nob/02-dataset.txt
   ansible-playbook $I playbooks/m1-prepare.yml 2>&1 | tee $C/2-nob/02-m1-prepare.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/2-nob/02-verify.txt
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q48-nob/c0 2>&1 | tee $C/2-nob/03-check-c0.txt
   ```
3. The canary (a new run), then node 3 upgraded. Expected as section 1 step 5, with `q48-nob`, and `DSE's
   enable_legacy_ssl_storage_port false not carried` in the carried line.
   ```
   ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true -e capture_tag=q48-nob 2>&1 | tee $C/2-nob/05-canary-start.txt
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q48-nob 2>&1 | tee $C/2-nob/06-upgrade-n3.txt
   grep -h '^RESULT' ../captures/q48-nob/canary-preflight.txt ../captures/q48-nob/canary-after-dse-node-3.lab.txt
   grep -h -o 'dse-node-3.lab: storage_port [^"]*' ../captures/q48-nob/upgrade-dse-node-3.lab.log
   ```
   **Rerun line** (only after a stop; expected as section 1 step 5's rerun line):
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q48-nob 2>&1 | tee $C/2-nob/06-upgrade-n3-rerun-$(date -u +%H%M%S).txt
   ```
   A failed upgrade: save the logs (`for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' >
   $C/2-nob/06-fail-n$n-log.txt; done`), then stop and report.
4. Node 1 upgraded (the first run anywhere of internode TLS with two upgraded nodes). Expected: `failed=0` and `Upgraded
   1 node(s): ['dse-node-1.lab']`; the `grep` prints two `RESULT: GREEN` lines.
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-1.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q48-nob 2>&1 | tee $C/2-nob/08-upgrade-n1.txt
   grep -h '^RESULT' ../captures/q48-nob/canary-preflight.txt ../captures/q48-nob/canary-after-dse-node-1.lab.txt
   ```
   **Rerun line** (only after a stop; it accepts `Upgraded 0 node(s): []`; then the `grep` line):
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-1.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q48-nob 2>&1 | tee $C/2-nob/08-upgrade-n1-rerun-$(date -u +%H%M%S).txt
   ```
   A failed upgrade: save the logs (`for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' >
   $C/2-nob/08-fail-n$n-log.txt; done`), then stop and report.
5. Two upgraded nodes with TLS, then the canary mark before the rollback (end of W0). Expected:
   * check: `failed=0`; node 1 `dse-node-1.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false,
     listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from 192.168.57.12 on 7001
     and to 192.168.57.12:7000 192.168.57.13:7000; …`; node 3 the same with `connected from 192.168.57.12 on 7001 and to
     192.168.57.11:7000 192.168.57.12:7000; …`; node 2 as in step 2. Other connections listed: **(report and
     continue)**;
   * the `grep -c` prints two lines, one per file, each ending in `:1` (node 2 at `11  (pre-4.0 dialect)` on nodes 1
     and 3);
   * canary (W0, since the start): totals `write_failures=0, read_failures=0, wrong_reads=0`; RESULT GREEN or RED only
     with `coordinator … was unavailable` parts; a line `marked q48n-w1 at …`.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q48-nob/c1 2>&1 | tee $C/2-nob/09-check-c1.txt
   for n in 1 3; do nt $n cc5 compatstatus > $C/2-nob/09b-compatstatus-n$n.txt; done; grep -c -E '^  192\.168\.57\.12:7000 +11  \(pre-4\.0 dialect\)$' $C/2-nob/09b-compatstatus-n*.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q48-nob -e canary_mark=q48n-w1 2>&1 | tee $C/2-nob/09c-canary-w0.txt
   ```
6. **The rollback** of node 3 (once), then **T1** at once: one block of two lines, pasted together; the second line
   runs T1 only if the rollback finished. Expected: `failed=0` in the recap; a time; `not running`; a time; then one
   `LISTEN` line, on port 7000, and none on 7001 (the case of runbook §4 applies). `ROLLBACK NOT FINISHED: stop`, or
   a failed or refused rollback: run `ev 2-nob`, then stop and report; never run the rollback again, never start DSE or
   HCD 2.0 by hand. A `LISTEN` line on 7001: stop and report.
   ```
   date -u '+%F %T' | tee $C/2-nob/10-rollback-start.txt; ansible-playbook $I playbooks/rollback-node.yml -e target=dse-node-3.lab 2>&1 | tee $C/2-nob/11-rollback.txt; date -u '+%F %T' | tee $C/2-nob/11b-rollback-end.txt
   if [ "$(pb 2-nob/11-rollback)" = "finished: $C/2-nob/11-rollback.txt" ]; then nt 3 dse disablebinary; nt 3 dse statusbinary | tee $C/2-nob/12-t1.txt; date -u '+%F %T' | tee -a $C/2-nob/12-t1.txt; on 3 'sudo ss -tln "( sport = :7000 or sport = :7001 )"' | tee $C/2-nob/12b-n3-listen.txt; else echo "ROLLBACK NOT FINISHED: stop"; fi
   ```
7. **The question:** how nodes 1 (HCD 2.0), 2 (DSE) and 3 see node 3, every 10 s or so, until node 1 and node 3 show it
   `UN`, for at most 10 minutes. Expected: the last line `node1-sees=UN node2-sees=DN node3-sees=UN`. `node2-sees=UN` in
   the last line: **(report and continue)** (then skip step 9's restart; the runbook restarts only a DSE node that shows
   the rolled-back node `DN`). `LIMIT REACHED` (node 1 or node 3 does not show node 3 `UN` within 10 minutes): run `ev
   2-nob`, then stop and report (the runbook then asks for the upgrade owner; never restart node 1).
   ```
   end=$(( $(date +%s) + 600 )); while :; do a=$(nt 1 cc5 status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); b=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); c=$(nt 3 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node1-sees=$a node2-sees=$b node3-sees=$c"; [ "$a$c" = UNUN ] && break; [ $(date +%s) -ge $end ] && { echo "LIMIT REACHED"; break; }; sleep 10; done 2>&1 | tee $C/2-nob/13-un-poll.txt
   ```
   **Rerun poll** (only after a stop; expected as above; it keeps `13-un-poll.txt`):
   ```
   end=$(( $(date +%s) + 600 )); while :; do a=$(nt 1 cc5 status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); b=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); c=$(nt 3 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node1-sees=$a node2-sees=$b node3-sees=$c"; [ "$a$c" = UNUN ] && break; [ $(date +%s) -ge $end ] && { echo "LIMIT REACHED"; break; }; sleep 10; done 2>&1 | tee $C/2-nob/13b-un-poll.txt
   ```
8. Node 1's view of node 3, then the canary of W1. Everything here is **(report and continue)** except the canary
   rules above. The code expects: in `compatstatus`, a line `  192.168.57.13:7000 … 11  (pre-4.0 dialect)` and a `DSE
   peers` line for `192.168.57.13:7000` with `NET_VERSION 1536, DSE 6.9.26`; connections between node 1 and node 3 in
   both directions; in node 1's log, an INFO `Identified /192.168.57.13:7000 as a DSE 6 node (…)` after the rollback's
   start.
   ```
   nt 1 cc5 compatstatus > $C/2-nob/14-compatstatus-n1.txt; grep -F '192.168.57.13' $C/2-nob/14-compatstatus-n1.txt
   on 1 'sudo ss -tn state established "( sport = :7000 or sport = :7001 or dport = :7000 or dport = :7001 )"' | grep -F '192.168.57.13' | tee $C/2-nob/14b-n1-conn-n3.txt
   nt 1 cc5 gossipinfo > $C/2-nob/14c-n1-gossipinfo.txt; nt 2 dse gossipinfo > $C/2-nob/14e-n2-gossipinfo.txt; on 1 "sudo grep -F '192.168.57.13' /var/log/cassandra/system.log | grep -v ' DEBUG ' | tail -60" > $C/2-nob/14d-n1-log-n3.txt; grep -c . $C/2-nob/14d-n1-log-n3.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q48-nob -e canary_since=q48n-w1 -e canary_mark=q48n-w2 2>&1 | tee $C/2-nob/15-canary-w1.txt
   ```
9. **T2**: restart DSE on node 2 as "Stopping a node" says (skip this step if step 7 ended with `node2-sees=UN`).
    First block, **once**. Expected: `restart command exit=0`.
    ```
    date -u '+%F %T' | tee $C/2-nob/16-t2-restart.txt; on 2 'sudo /opt/dse/bin/nodetool disablebinary && sleep 15 && sudo /opt/dse/bin/nodetool drain && sudo systemctl restart dse'; echo "restart command exit=$?" | tee -a $C/2-nob/16-t2-restart.txt
    ```
    Second block, right after: node 2's view, every 10 s or so, until it shows the three nodes `UN`, for at most 5
    minutes (the runbook's limit; the lab took 64 to 77 s in A44). Expected: the last line has `node2-UN-count=3` and
    `node2-sees-n3=UN`. `LIMIT REACHED`: run `ev 2-nob`, then stop and report.
    ```
    end=$(( $(date +%s) + 300 )); while :; do s=$(nt 2 dse status 2>/dev/null); n=$(echo "$s" | grep -c '^UN'); c=$(echo "$s" | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node2-UN-count=$n node2-sees-n3=$c"; [ "$n" = 3 ] && break; [ $(date +%s) -ge $end ] && { echo "LIMIT REACHED"; break; }; sleep 10; done 2>&1 | tee $C/2-nob/17-t2-poll.txt
    ```
    **Rerun poll** (only after a stop, when `16-t2-restart.txt` exists; expected as above):
    ```
    end=$(( $(date +%s) + 300 )); while :; do s=$(nt 2 dse status 2>/dev/null); n=$(echo "$s" | grep -c '^UN'); c=$(echo "$s" | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node2-UN-count=$n node2-sees-n3=$c"; [ "$n" = 3 ] && break; [ $(date +%s) -ge $end ] && { echo "LIMIT REACHED"; break; }; sleep 10; done 2>&1 | tee $C/2-nob/17b-t2-poll.txt
    ```
10. The canary of W2, then **T3**. First block. Expected: the canary rules above for W2, and a line `marked q48n-w3 at
    …`; then three lines `== node N: 3` (the `UN` lines each node shows). A count other than 3: wait one minute and run
    the `for` line again (an upgraded node sees a restarted DSE node `UN` about 20 s after it does); still not 3: run
    `ev 2-nob`, then stop and report.
    ```
    ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q48-nob -e canary_since=q48n-w2 -e canary_mark=q48n-w3 2>&1 | tee $C/2-nob/18-canary-w2.txt
    for n in 1 2 3; do p=dse; [ $n = 1 ] && p=cc5; echo "== node $n: $(nt $n $p status 2>/dev/null | grep -c '^UN')"; done | tee $C/2-nob/18b-t3-status.txt
    ```
    Second block, only then: the client port of node 3 back. Expected: `running`, then a time.
    ```
    nt 3 dse enablebinary; nt 3 dse statusbinary | tee $C/2-nob/19-t3-binary.txt; date -u '+%F %T' | tee -a $C/2-nob/19-t3-binary.txt
    ```
11. After T3 (the block starts with a 5-minute wait). Expected:
    * check: `failed=0`; node 1 `… connected from 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.12:7000
      192.168.57.13:7000; …`; nodes 2 and 3 `… enable_legacy_ssl_storage_port false, listening on [7000], sees 3
      node(s) UN; …`. Other connections listed: **(report and continue)**;
    * verify passes;
    * canary (W3, since the mark of step 10): totals `write_failures=0, read_failures=0, wrong_reads=0`;
    * m1-logs: as section 1 step 8 (with `q48-nob/logs-rollback`);
    * canary-stop: `failed=0`; its totals (since the canary started) are about the sum of the windows (a few seconds
      come after the W3 report): write them down.
    ```
    sleep 300; ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q48-nob/after-t3 2>&1 | tee $C/2-nob/20-check-after-t3.txt
    ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/2-nob/21-verify.txt
    ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q48-nob -e canary_since=q48n-w3 2>&1 | tee $C/2-nob/22-canary-w3.txt
    ansible-playbook $I playbooks/m1-logs.yml -e capture_tag=q48-nob/logs-rollback -e "m1_since=\"$(cat $C/2-nob/10-rollback-start.txt)\"" 2>&1 | tee $C/2-nob/23-m1-logs.txt
    ansible-playbook $I playbooks/canary-stop.yml -e capture_tag=q48-nob 2>&1 | tee $C/2-nob/24-canary-stop.txt
    ```

In the answer: the answer to the question (does node 1 show node 3 `UN` without a restart; the first poll line where
it does, against the rollback's end in `11b-rollback-end.txt`); the times of the rollback's end, T1 (`12-t1.txt`), T2's
restart and the poll lines where node 2 shows the three nodes `UN`, and T3; the output of step 8's lines; a table of the
canary per window (W0 to W3) and per coordinator (`write_failures`, `read_failures`, from the `per coordinator` lines of
`09c-`, `15-`, `18-` and `22-canary-…`); the `Report` lines of steps 5 and 11. Then the commit lines (push fallback as
in section 1):
```
mkdir -p $C/2-nob/lab && cp -r ../captures/q48-nob/. $C/2-nob/lab/
find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
git -C ../.. add collect/answers/A48-tls-rollbacks-6926.md collect/answers/captures/q48-6926 && git -C ../.. commit -m "A48: section 2" && git -C ../.. push
```
Leave the cluster as it is.

### 3. Source questions (no lab work)
Directory: none (answer only); the memory rule does not apply.
*If the session stops in this section:* write again the question that was interrupted; never rewrite one already in
the committed answer.

These are the proposed questions 7 (here 3.1) and 4 (here 3.2) of the A44 review (`collect/REVIEW-ROUND3.md`, end of
"A44"); its questions 1, 2, 3, 5 and 6 explain the mechanism without changing the runbook and are not asked.
Rules (as in Q44 section 6): read, do not infer, and give the DSE file and line for every answer (`UNANSWERED` and where
you looked otherwise); **no DSE code**, not even short; log texts with `<x>` for each placeholder; answer in exactly the
form asked; only files of the DSE tree are evidence about DSE; DSE citations start with `bdp/` (6.9.26).

1. **The version DSE keeps for a rolled-back node.** *Why it matters:* with (b), the runbook's recommended path, the
   DSE nodes reach a rolled-back node on its `ssl_storage_port`, at the version they stored while it ran HCD 2.0 (11 or
   12, both below `DSE_697`). If DSE keeps treating that DSE node as one below 6.9.7 until it restarts, and refuses
   some messages to such a peer, the runbook must restart the other DSE nodes after a rollback even with (b); if not,
   it needs nothing more. One table, for 6.9.26:

   | Question | Answer | file:line |
   |---|---|---|
   | A DSE node has stored version 11 or 12 for a peer and reconnects to it; the peer, a DSE 6.9.26 node, answers on `ssl_storage_port`: which messaging version does the new connection use? | | |
   | Which version does DSE store for that peer afterwards, and which event writes it (handshake, gossiped `NET_VERSION`)? | | |
   | Does DSE refuse to send a message to a peer whose stored version is below `DSE_697`? If yes: the log text (with `<x>`) and the verbs or features concerned (a list) | | |
   | Without restarting itself, can DSE move a running peer's stored version from 11 or 12 up to `DSE_697`? (yes: by what / no) | | |

2. **The NodeSync WARN of A44** (`Node <x> had a problem cancelling the incremental validation of range <x> of <x>`,
   logged with the NodeSync service off). *Why it matters:* decision 3ac turns the NodeSync flag off on every table
   before the upgrade. If DSE still sends these cancellations to an upgraded node for tables whose flag is off, or
   with the service stopped, the runbook lists the WARN as expected during the mixed phase; if only for tables with
   the flag on, it no longer appears and the runbook needs no text. One table, for 6.9.26:

   | Question | Answer | file:line |
   |---|---|---|
   | The exact text of the WARN | | |
   | What makes DSE cancel an incremental validation on a peer (the event, in words) | | |
   | Does that code run while the NodeSync service is not running? (yes/no) | | |
   | Does it run for a table whose `nodesync` flag is `'enabled': 'false'`? (yes/no) | | |

Commit (answer only; push fallback as in section 1):
```
git -C ../.. add collect/answers/A48-tls-rollbacks-6926.md && git -C ../.. commit -m "A48: section 3" && git -C ../.. push
```

### End
Set the Completeness row of the answer's header, then search the answer file for `{`, `}`, `;` at line ends,
`public `, `private `, `return `, `import `, `new ` (`AGENTS.md`); a hit in a pasted command output or log line is fine;
a hit in your own sentences means code: rewrite it. Then:
```
git -C ../.. add collect/answers/A48-tls-rollbacks-6926.md && git -C ../.. commit -m "A48: final" && git -C ../.. push
```
