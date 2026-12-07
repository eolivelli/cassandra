# Q54 — T2 as in runbook 1.2 on two data centers with TLS `dc`: the echo reset (DSE 6.9.26)

**Status: READY (2026-10-12; lab updated twice on 2026-10-13).** **Second restart of 2026-10-13:** section 1's
second rollback stopped in T2 on a lab bug (lab `43f35f0` read the script's `normal=` line as missing: Ansible's
`script` output ends each line with `\r\n`; fixed in lab `080b439`), after DSE was started on `dse-node-5` with its
client port off; T2 restarted nothing and T3 did not run. The owner allows section 1's rollback to run a third time,
after section 1b below. From the repository root, run this line (expected last line: `080b439`; it is not `git
submodule update`):
```
git -c submodule.recurse=false pull && git -C docs/dse-to-cc5/lab fetch -q origin && git -C docs/dse-to-cc5/lab checkout -q 080b4394ba6d2a3888716c6aca9e72387ec8735b && git -C docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```
then a new terminal, `bash`, the setup's second block and the restart block (expected `lab 080b439`); then section 1b
below, section 1 from step 1 (its third run), and on as written. Do not run the setup's first block again.

**First restart of 2026-10-13:** section 1's first rollback stopped at the lab's step 6 (`'item' is undefined`, a lab
bug under ansible-core 2.19, fixed in lab `43f35f0`); sections 0 and 1 ran with lab `d28713e`, section 1a and section
1's second run with lab `43f35f0`.

**Recovery of 2026-10-13 (A54 section 1a):** section 1a stopped at step 3 (`dse-node-6` kept `dse-node-4` `DN` after
a stall, A54 "Diagnostics after the stop"); on the owner's instruction `dse-node-6` was drained and restarted, then
section 1a went on from step 3 (step 4: RED allowed also for `dse-node-6`).

**Original status (2026-10-12): run it after A53 (committed), on the cluster Q51 left up (Q52 found it running).**

Q54 is a checklist: run the steps in order, copying each command block whole. **If anything differs from the expected
result, stop and report; do not recover or improvise.** The only exceptions are the results marked **(report and
continue)**: write down what you saw and go on. It does not destroy the cluster. About 3 hours 10 minutes (section 1b
included).

**What it is for.** Runbook 1.2 changed the rollback's T2 (decisions 3az, 3ba, 3bc): its list comes from the rolled-back
node's own view once it has logged its `NORMAL` line, and a stuck DSE node is restarted only if the rolled-back node's
echo reset does not free it (the WARN `Resetting connection pool to /<node>, too many failed echo attempts: <n>`). It
has not run. The lab's `rollback-node.yml` at `080b439` runs it (`lab_rollback_t2_mode=echo_reset`, the default) and
prints one summary line `T2 (3bc) on …`. Section 1 runs it once on `dse-node-5` with DSE's legacy port off (the case of
runbook section 4); section 2 turns the legacy port back on, the setting section 1 of the runbook requires, and section
3 rolls `dse-node-5` back once more, where T2 must not apply. Every rollback now leaves each node's `system.log` and
`debug.log` of its window in its capture directory.

**The cluster as Q51 left it.** `dse-node-1..3` (`dc1`, 192.168.57.11 to .13) on DSE 6.9.26 with DSE's legacy port off;
`dse-node-4..6` (`dc2`, .14 to .16) on HCD 2.0; `internode_encryption: dc`; the canaries stopped. Seeds `dse-node-1` and
`dse-node-4`.

**Build and lab.** No new build: Q49's tarball (section 0 checks it). Lab commit `080b439` (the lab's master). The
submodule pointer of the branch stays where it is: the setup checks `080b439` out by hand. **Never run `git submodule
update` after the setup's first block.** Every `pull` below runs with `-c submodule.recurse=false`. `git status` shows
`docs/dse-to-cc5/lab` as modified: never add or commit it.

**Answer** in `collect/answers/A54-t2-echo-reset-6926.md`, header from `collect/ANSWER-TEMPLATE.md` (questionnaire
`Q54-t2-echo-reset-6926.md`; DSE version `6.9.26` with its tag and DSE commit; secondary version: HCD 2.0 at
`48749214c4f`, Q49's build; comparison baseline n/a (lab run); Completeness: the sections answered), then one section
per section of Q54. For every step: its number, the UTC time (`date -u`) and "as expected" or what differed. Every
command writes its output into the capture directory; a summary in the answer never replaces the file. No passwords in
committed files. Facts only, no DSE code. Command lines may be longer than the text: copy them whole.

### Host memory (`AGENTS.md`, "The lab host")
Run no other heavy workload on the host. `mem <dir> 2048` saves `free -m`, prints it and prints `MEMORY OK` or
`MEMORY LOW: stop`. On `MEMORY LOW: stop`: close other workloads, run the same `mem` line once more; still low: stop and
report.

### Setup
Once, from the repository root. Expected last line: `080b439`. Otherwise stop and report.
```
git fetch && git checkout dse-to-cc5 && git -c submodule.recurse=false pull && git submodule update --init docs/dse-to-cc5/lab && git -C docs/dse-to-cc5/lab fetch -q origin && git -C docs/dse-to-cc5/lab checkout -q 080b4394ba6d2a3888716c6aca9e72387ec8735b && git -C docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```

In every terminal you use, from the repository root, type `bash` and Enter first, then paste this block:
```
T=dc; cd docs/dse-to-cc5/lab/ansible
export DSE_VERSION=6.9.26 LAB_TOPOLOGY=two-dc LAB_MEM=2048 TOOLS_MEM=1024 LAB_OFFHEAP_RESERVE_MB=1280 LAB_INTERNODE_COMPRESSION=dc LAB_CANARY_CONSISTENCY=LOCAL_QUORUM LAB_CANARY_LWT_KEYS=50 ANSIBLE_TIMEOUT=60 LAB_INTERNODE_ENCRYPTION=$T LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=false
unset LAB_NODES LAB_CPUS LAB_BOX LAB_SUBNET LAB_PREFIX LAB_LIBVIRT_URI LAB_CANARY_TABLE CC5_NODES CC5_TARBALL CC5_VERSION REF_ENABLED TOOLS_ENABLED TOOLS_NODES TOOLS_CPUS LAB_CANARY_LOCAL_DC LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED
I="-i inventories/vagrant/hosts.yml"; R=$(cd ../../../.. && pwd); C=$R/docs/dse-to-cc5/collect/answers/captures/q54-6926; K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519; G=q54-dc
on() { local node=$1; shift; ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "$@"; }
nt() { local node=$1 prod=$2; shift 2; timeout 120 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "sudo /opt/$prod/bin/nodetool $*"; }
pr() { grep -E '^[A-Za-z0-9.-]+ +: ok=' "$1" | awk '{h++} /(failed|unreachable)=[1-9]/ {b = b " " $1} END {print "recap: " h " host line(s), " (b ? "FAILED or UNREACHABLE:" b : "failed=0, unreachable=0")}'; }
pb() { for f in $C/$1*.txt; do [ -e "$f" ] || continue; if ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $f"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $f"; else echo "finished: $f"; fi; done; }
mem() { mkdir -p $C/$1; free -m > $C/$1/host-free.txt; cat $C/$1/host-free.txt; awk -v min=$2 '/^Mem:/ {a=$7} END {print ((a >= min) ? "MEMORY OK" : "MEMORY LOW: stop")}' $C/$1/host-free.txt; }
oom() { mkdir -p $C/$1; for n in 1 2 3 4 5 6; do c=$(on $n 'grep "^oom_kill " /proc/vmstat | cut -d" " -f2'); echo "node $n: kernel OOM kills ${c:-? (ssh failed)}"; [ "${c:-0}" = 0 ] || on $n 'sudo dmesg -T | grep -i "killed process"'; done | tee $C/$1/oom.txt; }
lab() { [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 080b439 ] && echo "lab 080b439" || echo "LAB NOT AT 080b439: stop"; }
t2() { grep -oE '"(T0 |T1 |internode_encryption [a-z]+, listening|listening on|LISTEN|T2 |T2'"'"'|T2:|T3[ :(]|P1 passed|event [0-9T:.Z-]+ |T[23] re-check at|dse-node-[0-9]\.lab('"'"'s view| restarted at|: )|view of |list \(DN|freed by reset|UN without|no-echo|candidates|logs of the rollback window)([^"\\]|\\.)*"' "$1"; }
cr() { for i in "" quorum each-quorum; do m=$(mktemp); f=$C/$D/canary${i:+-$i}-$(date -u +%H%M%S).txt; ansible-playbook $I playbooks/canary-report.yml -e capture_tag=$G ${i:+-e canary_instance=$i} "$@" > $f 2>&1; r=$(find ../captures/$G -maxdepth 1 -name "canary${i:+-$i}-report-2*.txt" -newer $m | sort | tail -1); rm -f $m; echo "${i:-local-quorum}: $(pr $f | cut -d' ' -f2-) ${r:+$(grep -hE '^ *(totals|RESULT)' $r | paste -sd' ' -)}${r:-NO NEW REPORT}"; done; }
ci() { local d=$1 t m="A54: section $1"; shift; [ $d = final ] && m="A54: final"; for t in "$@"; do [ -d ../captures/$t ] || { echo "no captures for $t (skipped)"; continue; }; mkdir -p $C/$d/lab/$t && cp -r ../captures/$t/. $C/$d/lab/$t/ || { echo "CAPTURES NOT COPIED: $t: stop"; return 1; }; done; find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \; ; [ "$(du -sm $C | cut -f1)" -lt 300 ] && [ -z "$(find $C -size +50M)" ] || { echo "TOO LARGE: stop, do not commit"; du -sm $C; find $C -size +50M; return 1; }; git -C ../.. add collect/answers/A54-t2-echo-reset-6926.md collect/answers/captures/q54-6926 && git -C ../.. commit -q -m "$m" && { git -C ../.. push -q || { git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash && git -C ../.. push -q; }; } && echo "PUSHED: $m"; lab; }
mkdir -p $C; touch $C/../../A54-t2-echo-reset-6926.md; lab; ls -d $R/AGENTS.md $C
```
Expected: `lab 080b439`, then the paths of `AGENTS.md` and of the capture directory. Helpers: `pr <file>` prints `recap:
<n> host line(s), failed=0, unreachable=0` (below, "`failed=0`" means this line) or `… FAILED or UNREACHABLE: <hosts>`;
`pb <prefix>` prints `finished:`, `failed:` or `interrupted:` for each output file of a step whose name starts with that
prefix; `mem` checks the host's free memory; `nt <node> <dse|cc5> <args>` runs `nodetool` on a node; `on <node>
<command>` runs a command on a node; **`oom` expected every time: exactly six lines `node N: kernel OOM kills 0`;
anything else: stop and report**. `t2 <file>` prints a rollback's T0 to T3 lines (the T2 summary line `T2 (3bc) on …` or
`T2 on …`, its `event …` and `re-check at …` lines, the T3 lines and the log lines with decision 3al's handshake ERROR
counts included). `cr <options>` reports the three canaries as in Q51 (expected unless a step says otherwise: in each
line `write_failures=0, read_failures=0, wrong_reads=0` and `cas_failures=0, cas_wrong=0`; `RESULT: GREEN`, or `RESULT:
RED:` with only `coordinator dse-node-N.lab was unavailable N time(s)` for the nodes the step names; `NO NEW REPORT`,
`FAILED` or anything else: stop and report). `ci <section> [<capture tags>]` commits as `A54: section <section>`; if the
captures take 300 MB or more, or a file is over 50 MB, it prints `TOO LARGE: stop, do not commit` and commits nothing
(then stop and report with the lines it printed). **Expected: `PUSHED: A54: section <section>`, then `lab 080b439`**
(outside stop and report, a `no captures for … (skipped)` line: stop and report). Write the section's part of the answer
before running it. Each section sets `D=<its directory>` in its first block; after a restart, set it again.

**Stop and report** means: run `oom $D`; save the host's kernel log if a request failed (`AGENTS.md`); write the answer
up to that step; run the section's `ci` line (it skips a capture tag that does not exist yet, printing `no captures for
<tag> (skipped)`; after `TOO LARGE`, do not run it again); then stop. Never destroy, restart or roll back anything
because of a stop.

**A stale view between two HCD 2.0 nodes (owner, 2026-10-13; A54 section 1a).** HCD 2.0 sends an echo request again only
to a DSE node: after a stall, one late echo reply between two HCD 2.0 nodes leaves one of them showing the other `DN`
for good, until one of them restarts. Before a stop, instead of it, at these steps only: section 0 step 2; section 1a
step 3, once its wait has run out; the `verify.yml` line of step 3 of sections 1 and 3 (`failed=1`). A failed gate
inside any other playbook is a plain stop. Run this block (it saves every view):
```
for n in 1 2 3 4 5 6; do p=$(on $n 'systemctl is-active --quiet cc5 && echo cc5 || echo dse'); nt $n $p status > $C/$D/stale-n$n.txt 2>&1; echo "node $n ($p): $(grep -c '^UN ' $C/$D/stale-n$n.txt) UN; DN: $(grep '^DN ' $C/$D/stale-n$n.txt | awk '{print $2}' | paste -sd' ' -)"; done | tee $C/$D/stale-views.txt
```
The rule applies only if: exactly one line has one `DN` address; that line's node (the viewer) is `(cc5)` with `5 UN`;
every other line reads `6 UN; DN: ` with nothing after it; and the line of the `DN` node (`192.168.57.1N` is node `N`)
is `(cc5)`. Anything else: stop and report. Then, writing the viewer's number in place of `VIEWER`, drain it and, if the
drain succeeded, restart it and wait (about 20 minutes, at most about 50):
```
n=VIEWER; nt $n cc5 drain; r=$?; echo "drain exit $r"; [ $r = 0 ] && { on $n 'sudo systemctl restart cc5'; date -u +%T | tee $C/$D/stale-restart-n$n.txt; for i in $(seq 20); do [ "$(nt $n cc5 status 2>/dev/null | grep -c '^UN ')" = 6 ] && break; sleep 30; done; echo "node $n: $(nt $n cc5 status 2>/dev/null | grep -c '^UN ') UN" | tee -a $C/$D/stale-restart-n$n.txt; }
```
Expected: `drain exit 0`, the time, `node N: 6 UN`. Otherwise: stop and report. Then run the step again from its start
(in step 3 of sections 1 and 3, only its `verify.yml` line), and **(report and continue)** with the two blocks' lines.
From then on, `coordinator dse-node-<viewer>.lab was unavailable N time(s)` is allowed in every `cr` line and every
canary `RESULT` line of Q54 (the `canary-after-dse-node-5.lab.txt` lines of section 2 step 3 and section 4 step 2
included) and in section 4's totals; a failed request during the restart is **(report and continue)**, with the host's
kernel log saved (`AGENTS.md`). Once in all of Q54; a second time: stop and report. (The restart of `dse-node-6` in the
recovery of section 1a, in the status above, does not count.)

### If your session stops (restart block)
New terminal, `bash`, repository root, the setup's second block, then:
```
git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash; git -C $R/docs/dse-to-cc5/lab fetch -q origin; git -C $R/docs/dse-to-cc5/lab checkout -q 080b4394ba6d2a3888716c6aca9e72387ec8735b; lab; git -C ../.. status -sb | head -1; git -C ../.. status --short collect/answers; git -C ../.. log -3 --format='%cI %s' -- collect/answers/A54-t2-echo-reset-6926.md collect/answers/captures/q54-6926
```
Expected: `lab 080b439`, the branch line without `[ahead N]` (with it: `git -C ../.. push -q` once and the restart line
again; still ahead: stop and report). The newest `A54: section <section>` line is the last section committed: go on with
the next section, from its line "If the session stops" (second restart of 2026-10-13: after `A54: section 1-rollback`,
while no `A54: section 1b-prep` line is there, go on with section 1b; after `A54: section 1b-prep`, with section 1 from
its "If the session stops" line (its third run) only if `D=1b-prep; pb 1b-prep/05-reupgrade` prints `finished:` and
A54's section 1b has step 5's `cr` lines; otherwise stop and report). **Never run a rollback (`rollback-node.yml`) a
second time:** if a section stops in its rollback step, stop and report. The exceptions, by the owner on 2026-10-13, are
for section 1 only: its rollback ran a second time after section 1a (its first run stopped on a lab bug, before anything
was deleted or restored and before DSE was started), and runs a third time after section 1b (its second run stopped in
T2 on a lab bug, after the restore; section 1b ends it by hand and upgrades `dse-node-5` again). If that third run stops
too, it is a plain stop and report, with no further exception.

---

### 0. The cluster, the build, the canaries
`D=0-start`. About 10 minutes. *If the session stops in this section:* start it again (step 4 resets the canaries).

1. The VMs and what each node runs. Expected: `7`, `7`, then `node 1: dse`, `node 2: dse`, `node 3: dse`, `node 4:
   cc5`, `node 5: cc5`, `node 6: cc5`. Anything else: stop and report (do not start anything).
   ```
   D=0-start; mkdir -p $C/$D; virsh -c qemu:///system list --all --name | grep -c '^dselab_'; virsh -c qemu:///system list --name | grep -c '^dselab_'; for n in 1 2 3 4 5 6; do echo "node $n: $(on $n 'systemctl is-active --quiet cc5 && echo cc5 || { systemctl is-active --quiet dse && echo dse || echo none; }')"; done | tee $C/$D/01-nodes.txt
   ```
2. Memory, then every node's view. Expected: `MEMORY OK`; then six lines `node N: 6 UN`.
   ```
   mem $D 2048; for n in 1 2 3 4 5 6; do p=$(cut -d' ' -f3 <<< "$(grep "^node $n:" $C/$D/01-nodes.txt)"); echo "node $n: $(nt $n $p status 2>&1 | tee $C/$D/02-status-n$n.txt | grep -c '^UN ') UN"; done
   ```
3. The build. Expected: `no code change since 48749214c4f`, then
   `e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1` with the tarball's path, then `1`. `CODE CHANGED`,
   another checksum or `0`: stop and report.
   ```
   git -C $R fetch -q https://github.com/eolivelli/cassandra.git dse-to-cc5-integration && git -C $R diff --quiet 48749214c4f FETCH_HEAD -- src test build.xml conf bin tools pylib redhat debian && echo "no code change since 48749214c4f" || echo "CODE CHANGED"
   sha256sum artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | tee $C/$D/sha256.txt; tar tzf artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | grep -c 'tools/bin/dsepreflight$'
   ```
4. DSE's legacy port setting on the three DSE nodes (off since Q51), then the three canaries started again (reset).
   Expected: three lines `enable_legacy_ssl_storage_port: false`; then three `failed=0`, the `grep` lines `consistency
   LOCAL_QUORUM, table lab.canary, keys 500`, `consistency QUORUM, table paxos_serial.canary, keys 500`, `consistency
   EACH_QUORUM, table paxos_serial.canary, keys 500`, the `conditional updates` lines and three `RESULT: GREEN`.
   ```
   for n in 1 2 3; do on $n "sudo grep -E '^ +enable_legacy_ssl_storage_port' /opt/dse/resources/cassandra/conf/cassandra.yaml"; done | tee $C/$D/04-legacy-lines.txt
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/04-canary${i:+-$i}.txt 2>&1; pr $C/$D/04-canary${i:+-$i}.txt; grep -oE '"(consistency|conditional updates|RESULT)[^"]*"' $C/$D/04-canary${i:+-$i}.txt; done
   ```
5. Wait two minutes, then a mark for section 1, then `oom`. Expected: three canary lines with `RESULT: GREEN`; six `oom`
   lines.
   ```
   sleep 120; cr -e canary_mark=q54-rb1; oom $D
   ```

In the answer: the node lines, the build lines, the canary lines. Then: `ci 0-start`

### 1a. `dse-node-5` back on HCD 2.0 before section 1 runs again (restart of 2026-10-13)
*Done (A54 section 1a, lab `43f35f0`); kept as it ran, do not run it again.* `D=1a-prep`. About 25 minutes. The first
rollback of section 1 drained, stopped and disabled HCD 2.0 on `dse-node-5` and stopped there
(`1-rollback-stop1/02-rollback.txt` after step 1): nothing was deleted or restored and DSE was not started. Starting HCD
2.0 again gives back the cluster that section 1 starts from. `dse-node-5` misses most writes of its downtime: the HCD
2.0 nodes hinted it for the first three hours (delivered when it starts), the DSE nodes keep theirs until it runs DSE
again, and no repair runs in the mixed phase; reads at QUORUM are not affected (runbook section 4, "Time limit"). *If
the session stops in this section:* start it again from step 1 (step 3 accepts HCD 2.0 already running).

1. The lab commit, the captures of the stopped rollback kept, memory. Expected: `lab 43f35f0`, then `MEMORY OK`.
   ```
   git -C $R/docs/dse-to-cc5/lab fetch -q origin; git -C $R/docs/dse-to-cc5/lab checkout -q 43f35f089adc7d75e4d0d1a5e2cd514b18d10c2a; lab
   [ -d $C/1-rollback-stop1 ] || mv $C/1-rollback $C/1-rollback-stop1; D=1a-prep; mem $D 2048
   ```
2. `dse-node-5`'s services. Expected: `cc5 inactive disabled`, `dse inactive` (or, after a restart of this section,
   `cc5 active enabled`). Anything else: stop and report.
   ```
   on 5 'echo "cc5 $(systemctl is-active cc5) $(systemctl is-enabled cc5)"; echo "dse $(systemctl is-active dse)"' | tee $C/$D/02-services.txt
   ```
3. HCD 2.0 started again on `dse-node-5`, then the wait (at most about 20 minutes) until every node shows `6 UN`, then
   the wait (at most about 3 minutes) for its client port. Expected: first a `Created symlink …` line (none after a restart
   of this section); the last wait line ends with `nodes with 6 UN: 6`; then `running`. Otherwise: stop and report.
   ```
   on 5 'sudo systemctl enable --now cc5'; for i in $(seq 20); do k=0; for n in 1 2 3 4 5 6; do p=dse; [ $n -ge 4 ] && p=cc5; [ "$(nt $n $p status 2>/dev/null | grep -c '^UN ')" = 6 ] && k=$((k+1)); done; echo "$(date -u +%T) nodes with 6 UN: $k"; [ $k = 6 ] && break; sleep 30; done | tee $C/$D/03-wait.txt
   for i in $(seq 24); do s=$(nt 5 cc5 statusbinary); [ "$s" = running ] && break; sleep 5; done; echo "$s" | tee $C/$D/03-statusbinary.txt
   ```
4. Two minutes, then the canaries since section 0's mark (the stopped rollback's window included) and a new mark for
   section 1, then `oom`. Expected: in each line `write_failures=0, read_failures=0, wrong_reads=0` and `cas_failures=0,
   cas_wrong=0`; `RESULT: GREEN`, or `RESULT: RED:` with only `coordinator dse-node-5.lab was unavailable N time(s)`
   (and `dse-node-6`, restarted in the recovery)
   **(report and continue)**; six `oom` lines.
   ```
   sleep 120; cr -e canary_since=q54-rb1 -e canary_mark=q54-rb1b; oom $D
   ```

In the answer: a section "1a" with each step's lines; in section 1's first run, note that its capture directory is now
`1-rollback-stop1` and change its `Files:` line to that directory. Then: `ci 1a-prep`. Then section 1 from step 1 (its
section of the answer: add "Second run (lab `43f35f0`)" under the first run, which stays as it is apart from that
`Files:` line).

### 1b. T3 by hand, then `dse-node-5` on HCD 2.0 again (second restart of 2026-10-13)
`D=1b-prep`, capture tag `$G`. About 40 minutes. Section 1's second run (`1-rollback`) restored DSE on `dse-node-5`,
started it with its client port off and stopped in T2 on the lab bug of the status above: T2 restarted nothing and T3
did not run. This section shows the bug on the node (step 2), ends that rollback by hand as its stop message says (T3:
every node's view, the client port on, the `start_native_transport` line back; steps 3 and 4) and upgrades `dse-node-5`
again with DSE's legacy port still off, so that its new rollback point has the port off as before (step 5). Then
section 1 runs a third time.
*If the session stops in this section,* in this order (a `failed: …` line: stop and report):
* `D=1b-prep; pb 1b-prep/05-reupgrade` prints `finished:`: go on from step 5's `grep` line.
* `pb 1b-prep/05-reupgrade` prints `interrupted:`: stop and report.
* otherwise: from step 1 (steps 1 to 4 can run again).

1. The lab commit, the captures of the second run kept, memory. Expected: `lab 080b439`, then `MEMORY OK`.
   ```
   git -C $R/docs/dse-to-cc5/lab fetch -q origin; git -C $R/docs/dse-to-cc5/lab checkout -q 080b4394ba6d2a3888716c6aca9e72387ec8735b; lab
   [ -d $C/1-rollback-stop2 ] || mv $C/1-rollback $C/1-rollback-stop2; [ -d ../captures/$G-rb1-stop2 ] || mv ../captures/$G-rb1 ../captures/$G-rb1-stop2; D=1b-prep; mem $D 2048
   ```
2. The bug, on the node: the lab's script run by Ansible as the rollback ran it, on `dse-node-5`'s log since the second
   run's DSE start (10:53:14 UTC; with a deadline of 0, so it reads the log once). Expected: one line
   `normal=2026-10-13T10:54:07.545Z\r\n` (the line found; `\r\n` as written, the line end Ansible kept), then `1` (the
   same line without `\r\n` in the split lines the fixed playbook reads). A first line without `\r\n` at its end:
   **(report and continue)**. Nothing, `normal=none`, or `0`: stop and report.
   ```
   s=$(date -u -d 2026-10-13T10:53:14Z +%s); ansible $I dse-node-5.lab -b -m ansible.builtin.script -a "playbooks/files/t2_logs.py normal /var/log/cassandra $s 192.168.57.15 0 executable=/usr/bin/python3" > $C/$D/02-normal-script.txt 2>&1; grep -oE 'normal=[^"\\]*(\\r)?(\\n)?' $C/$D/02-normal-script.txt | head -1; grep -c '^ *"normal=2026-10-13T10:54:07.545Z",\?$' $C/$D/02-normal-script.txt
   ```
3. T3's first check by hand: every node's view (at most about 10 minutes). Expected: the last line ends with `nodes
   with 6 UN: 6`. Otherwise: stop and report.
   ```
   for i in $(seq 20); do k=0; for n in 1 2 3 4 5 6; do p=dse; [ $n = 4 -o $n = 6 ] && p=cc5; [ "$(nt $n $p status 2>/dev/null | grep -c '^UN ')" = 6 ] && k=$((k+1)); done; echo "$(date -u +%T) nodes with 6 UN: $k"; [ $k = 6 ] && break; sleep 30; done | tee $C/$D/03-p1.txt
   ```
4. T3's end by hand: the client port on, the line back, then two minutes and the canaries since the mark `q54-rb1b` of
   section 1a (section 1's second run and its window included). Expected: `running`; `start_native_transport: true`;
   then `cr`: RED allowed only for `dse-node-5`.
   ```
   nt 5 dse enablebinary; sleep 5; nt 5 dse statusbinary | tee $C/$D/04-statusbinary.txt
   on 5 "sudo sed -i 's/^start_native_transport: false\$/start_native_transport: true/' /opt/dse/resources/cassandra/conf/cassandra.yaml; sudo grep -E '^start_native_transport:' /opt/dse/resources/cassandra/conf/cassandra.yaml" | tee $C/$D/04-yaml-line.txt
   sleep 120; cr -e canary_since=q54-rb1b -e canary_mark=q54-rb1c-up
   ```
5. `dse-node-5` upgraded again. Expected: `failed=0`; `Upgraded 1 node(s): ['dse-node-5.lab']`; `RESULT: GREEN`; then
   `cr`: RED allowed only for `dse-node-5`; six `oom` lines.
   ```
   rm -f ../captures/$G/canary-after-dse-node-5.lab.txt; ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=1 -e lab_canary_since=q54-rb1c-up -e capture_tag=$G > $C/$D/05-reupgrade.txt 2>&1; pr $C/$D/05-reupgrade.txt
   grep -o '"Upgraded[^"]*' $C/$D/05-reupgrade.txt; grep -h '^RESULT' ../captures/$G/canary-after-dse-node-5.lab.txt
   cr -e canary_since=q54-rb1c-up -e canary_mark=q54-rb1c; oom $D
   ```

In the answer: a section "1b" with each step's lines (step 2's lines pasted as printed); in section 1's second run,
note that its capture directory is now `1-rollback-stop2`, change every `1-rollback/` path of that run's part to
`1-rollback-stop2/`, and in its `Files:` line say that `1-rollback-stop2/lab/q54-dc-rb1/` holds `t2.txt` only and that
the lab's capture directory of that run, with its twelve log files, is in `1b-prep/lab/q54-dc-rb1-stop2/`. Then: `ci
1b-prep $G $G-rb1-stop2`. Then section 1 from step 1 (its section of the answer: add "Third run (lab `080b439`)" under
the second run, which stays as it is apart from those paths).

### 1. The rollback of `dse-node-5` with T2 as in runbook 1.2 (DSE's legacy port off)
`D=1-rollback`, capture tag `$G-rb1`. About 30 minutes.
*If the session stops in this section,* in this order (a `failed: …` line: stop and report):
* `D=1-rollback; pb 1-rollback/03` prints `finished:`: go on from step 3's `cr` line.
* `$C/1-rollback/01-rollback-start.txt` exists and `pb 1-rollback/02-rollback` does not print `finished:`: stop and
  report.
* `D=1-rollback; pb 1-rollback/02-rollback` prints `finished:`: run step 2's `t2` line, then go on from step 3.
* otherwise: from step 1.

`dse-node-5`'s rollback point (its last upgrade, in section 1b step 5) has DSE's legacy port off, as in Q51 section 5,
so the restored node listens on `storage_port` only and the case of runbook section 4 applies. `dse-node-4` and
`dse-node-6` stay on HCD 2.0: they reach both `dse-node-5` and the `dc1` nodes, so the rolled-back node is expected to
hear of every `dc1` node and to send echoes to any it cannot reach. The lab's T2 (`echo_reset`): the check 10 s after
`dse-node-5`'s `NORMAL` line; the list from `dse-node-5`'s own view; for each DSE node of the list, its echo failures in
`dse-node-5`'s `debug.log` and the wait for the reset line (at most 10 minutes from the `NORMAL` line); then the
restart, behind the lab's gate, of each candidate that still shows `dse-node-5` `DN` at its turn. **(report and
continue)** whatever T2 decides (a list empty, nodes freed by the reset, nodes restarted): Q54 is here to see it. A
failed or refused rollback (a gate that did not pass, a T2 or T3 message with `stop and report`, `outcome: stopped`) is
a stop. A failed request during a restart of T2 or T3 is **(report and continue)**, with the host's kernel log saved (as
in Q51 section 4).

1. Memory. Expected: `MEMORY OK`.
   ```
   D=1-rollback; mem $D 2048
   ```
2. **The rollback** (once). About 15 minutes (the reset wait can take up to 10 of them). Expected:
   * `failed=0`;
   * `T0 …`, `T1 statusbinary not running`, then `internode_encryption dc, listening on storage_port 7000 only: the case
     of runbook section 4 applies` and one `LISTEN` line on `192.168.57.15:7000`; with `listening on ssl_storage_port
     7001` instead, T2 does not run: expect `T2 skipped: …` and a `T2 on …: skipped` summary as in section 3, and
     **(report and continue)**;
   * T2's check: `T2 check at …`, `dse-node-5.lab's view: …`, `view of dse-node-5.lab (…): …`, `list (DN in …): …` (or
     `T2's list is empty: …`); then the `event …` lines, the reset-wait lines (`freed by reset: …`, `no-echo …`,
     `candidates …`), and the `T2 re-check at …` and `dse-node-N.lab restarted at …` lines, if any;
   * T3: `P1 passed; polls per node …`. Or `T3 (runbook 1.2, the second case …)` followed by `P1 passed after case b
     (…)`: **(report and continue)**. Any T3 line with `stop and report`: stop and report;
   * **one line `T2 (3bc) on dse-node-5…: check …; list: …; freed by reset: …; restarted: …; …; outcome: done; clocks:
     …`**: paste it whole (`outcome: stopped (…)`: stop and report);
   * the log lines: `logs of the rollback window …`, then six lines `dse-node-N…: system.log <n> lines, debug.log <n>
     lines, <product>; 3al: <n> handshake ERROR line(s) since …`: on `dse-node-5` (product `dse`) the count is `2` (one
     per upgraded node, `dse-node-4` and `dse-node-6`), on the others `0`; a line with `FLAG` or `not reachable` or
     `failed`: **(report and continue)**.
   ```
   date -u '+%F %T' | tee $C/$D/01-rollback-start.txt; ansible-playbook $I playbooks/rollback-node.yml -e target=dse-node-5.lab -e lab_rollback_client_port_closed=true -e lab_rollback_t2=true -e capture_tag=$G-rb1 > $C/$D/02-rollback.txt 2>&1; pr $C/$D/02-rollback.txt; date -u '+%F %T' | tee $C/$D/02a-rollback-end.txt
   t2 $C/$D/02-rollback.txt
   ```
3. After it. Expected: verify `failed=0`; `cr`: RED allowed only for `dse-node-5` and the nodes T2 or T3 (case b)
   restarted; the TLS check `failed=0` with its lines (**(report and continue)**); then the capture directory of the
   rollback holds `t2.txt` (the first `find` prints it) and twelve `.log.gz` files (six
   nodes, `system.log` and `debug.log`); six `oom` lines.
   ```
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL > $C/$D/03-verify.txt 2>&1; pr $C/$D/03-verify.txt
   cr -e canary_since=q54-rb1c -e canary_mark=q54-legacy
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls1 > $C/$D/03-tls-check.txt 2>&1; pr $C/$D/03-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/03-tls-check.txt
   find ../captures/$G-rb1 -name t2.txt -exec cat {} +; find ../captures/$G-rb1 -name '*.log.gz' | wc -l; oom $D
   ```

In the answer: the T0/T1 lines, **the `T2 (3bc)` line in full**, the whole content of `t2.txt` (pasted between two lines
of three backticks: it has the views at the check and every event), the T3 lines, the log lines, the canary lines, the
TLS lines. Then: `ci 1-rollback $G-rb1 $G-tls1`

### 2. DSE's legacy port on, then `dse-node-5` upgraded again
`D=2-legacy`, capture tag `$G`. About 35 minutes.
*If the session stops in this section,* in this order (a `failed: …` line: stop and report):
* `D=2-legacy; pb 2-legacy/03-reupgrade` prints `finished:`: go on from step 3's `grep` line, then its `cr` line.
* `pb 2-legacy/03-reupgrade` prints `interrupted:`: stop and report.
* `D=2-legacy; pb 2-legacy/02-legacy-on` prints `finished:`: go on from step 2's second line, then step 3.
* otherwise: from step 1 (step 2 changes only the nodes still to change).

Runbook section 1 requires DSE's legacy port on every DSE node on DSE 6.9.7+ with internode TLS (decision 3ad). Here it
is turned on on the four DSE nodes (`dse-node-1` to `dse-node-3` and `dse-node-5`), one at a time, each restarted; then
`dse-node-5` is upgraded again, so that its rollback point has the port on.

1. Memory. Expected: `MEMORY OK`.
   ```
   D=2-legacy; mem $D 2048
   ```
2. The legacy port on. About 15 minutes. Expected: `failed=0`; four lines `dse-node-N.lab (dse): internode_encryption
   dc, enable_legacy_ssl_storage_port true, …`; then four lines `enable_legacy_ssl_storage_port: true`; then `cr`: RED
   allowed only for `dse-node-1`, `dse-node-2`, `dse-node-3` and `dse-node-5`.
   ```
   LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true ansible-playbook $I playbooks/internode-tls-apply.yml > $C/$D/02-legacy-on.txt 2>&1; pr $C/$D/02-legacy-on.txt; grep -oE '"dse-node-[0-9].lab \(dse\)[^"]*"' $C/$D/02-legacy-on.txt | cut -c1-140
   for n in 1 2 3 5; do on $n "sudo grep -E '^ +enable_legacy_ssl_storage_port' /opt/dse/resources/cassandra/conf/cassandra.yaml"; done | tee $C/$D/02-legacy-lines.txt
   cr -e canary_since=q54-legacy -e canary_mark=q54-reupgrade
   ```
3. `dse-node-5` upgraded again. Expected: `failed=0`; `Upgraded 1 node(s): ['dse-node-5.lab']`; `RESULT: GREEN`; then
   `cr`: RED allowed only for `dse-node-5`; six `oom` lines.
   ```
   rm -f ../captures/$G/canary-after-dse-node-5.lab.txt; ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=1 -e lab_canary_since=q54-reupgrade -e capture_tag=$G > $C/$D/03-reupgrade.txt 2>&1; pr $C/$D/03-reupgrade.txt
   grep -o '"Upgraded[^"]*' $C/$D/03-reupgrade.txt; grep -h '^RESULT' ../captures/$G/canary-after-dse-node-5.lab.txt
   cr -e canary_since=q54-reupgrade -e canary_mark=q54-rb2; oom $D
   ```

In the answer: the legacy lines, the `Upgraded` line, the canary lines. Then: `ci 2-legacy $G`

### 3. The rollback of `dse-node-5` with DSE's legacy port on (T2 must not apply)
`D=3-rollback`, capture tag `$G-rb2`. About 25 minutes. Same restart rules as section 1, with `3-rollback` in place of
`1-rollback`.

1. Memory. Expected: `MEMORY OK`. The legacy port is on since section 2: the `export` keeps the environment in line
   (after a restart of the session in sections 3 or 4, run this line again).
   ```
   D=3-rollback; export LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true; mem $D 2048
   ```
2. **The rollback** (once). Expected: `failed=0`; `T0 …`, `T1 statusbinary not running`, then `listening on
   ssl_storage_port 7001: the case of runbook section 4 does not apply` (the exact text the playbook prints) and two
   `LISTEN` lines (7000 and 7001); `T2 skipped: …`; `P1 passed; polls per node …` (T3); the summary line `T2 on
   dse-node-5…: skipped (the case of runbook section 4 does not apply, T1); T3: …; outcome: done`; the log lines as in
   section 1 step 2 (`dse-node-5`: `2`, the others `0`). With `the case of runbook section 4 applies` instead, or any T2
   restart: **(report and continue)**; `outcome: stopped (…)`: stop and report.
   ```
   date -u '+%F %T' | tee $C/$D/01-rollback-start.txt; ansible-playbook $I playbooks/rollback-node.yml -e target=dse-node-5.lab -e lab_rollback_client_port_closed=true -e lab_rollback_t2=true -e capture_tag=$G-rb2 > $C/$D/02-rollback.txt 2>&1; pr $C/$D/02-rollback.txt; date -u '+%F %T' | tee $C/$D/02a-rollback-end.txt
   t2 $C/$D/02-rollback.txt
   ```
3. After it. Expected: as section 1 step 3 (RED allowed only for `dse-node-5`), except that T2 did not run, so there is
   no `t2.txt`: the first `find` prints nothing, the second `12`.
   ```
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL > $C/$D/03-verify.txt 2>&1; pr $C/$D/03-verify.txt
   cr -e canary_since=q54-rb2 -e canary_mark=q54-finish
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls2 > $C/$D/03-tls-check.txt 2>&1; pr $C/$D/03-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/03-tls-check.txt
   find ../captures/$G-rb2 -name t2.txt; find ../captures/$G-rb2 -name '*.log.gz' | wc -l; oom $D
   ```

In the answer: the T0 to T3 lines, the summary line, the log lines, the canary lines, the TLS lines. Then: `ci
3-rollback $G-rb2 $G-tls2`

### 4. `dse-node-5` upgraded again; the canaries stopped
`D=4-finish`, capture tag `$G`. About 20 minutes.
*If the session stops in this section:* `pb 4-finish/02` prints `finished:`: go on from step 3; `interrupted:`: stop
and report; otherwise from step 1.

1. Memory. Expected: `MEMORY OK`.
   ```
   D=4-finish; export LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true; mem $D 2048
   ```
2. `dse-node-5` upgraded again (`dc2` all on HCD 2.0 as before Q54; `dc1` now with DSE's legacy port on). Expected:
   `failed=0`; `Upgraded 1 node(s): ['dse-node-5.lab']`; `RESULT: GREEN`.
   ```
   rm -f ../captures/$G/canary-after-dse-node-5.lab.txt; ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=1 -e lab_canary_since=q54-finish -e capture_tag=$G > $C/$D/02-upgrade.txt 2>&1; pr $C/$D/02-upgrade.txt
   grep -o '"Upgraded[^"]*' $C/$D/02-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-after-dse-node-5.lab.txt
   ```
3. The canaries stopped, their totals since section 0, `oom`. The totals hold section 1a's window, whose reports had
   failures (A54 section 1a step 4). Expected: three `failed=0`; three lines `<canary>: totals: … RESULT: …` with
   `wrong_reads=0` and `cas_wrong=0`; `write_failures`, `read_failures` and `cas_failures` each no higher than the sum
   of that counter in the section 1a step 4 report of the same canary and in that canary's later `cr` lines; `RESULT:
   GREEN`, or `RESULT: RED:` whose reasons are only those three counters within that bound and `coordinator … was
   unavailable` for these nodes: the nodes switched or restarted on purpose in sections 1 to 4; `dse-node-5` (its stops
   of section 1's first and second runs, until sections 1a and 1b); `dse-node-6`, restarted in the recovery of section
   1a; `dse-node-1` and `dse-node-3`, accepted by the owner in section 1a step 4; a viewer restarted under the
   stale-view rule. Six `oom` lines.
   ```
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-stop.yml ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/03-canary-stop${i:+-$i}.txt 2>&1; pr $C/$D/03-canary-stop${i:+-$i}.txt; echo "${i:-local-quorum}: $(grep -hE '^ *(totals|RESULT)' ../captures/$G/canary${i:+-$i}-report-final.txt | paste -sd' ' -)"; done; oom $D
   ```

In the answer: the `Upgraded` line, the final canary lines. Then: `ci 4-finish $G`

### End
Set the Completeness row of the answer's header, then search the answer file for `{`, `}`, `;` at line ends, `public `,
`private `, `return `, `import `, `new ` (`AGENTS.md`); a hit in a pasted output is fine; one in your own sentences
means code: rewrite it. Leave the cluster as it is: `dse-node-1..3` on DSE 6.9.26 with `enable_legacy_ssl_storage_port:
true`, `dse-node-4..6` on HCD 2.0, the canaries stopped; write this state at the end of the answer. Then (expected:
`PUSHED: A54: final`, then `lab 080b439`):
```
ci final
```

