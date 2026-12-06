# Q55 — The late echo answer on purpose, before and after decision 3be (DSE 6.9.26, two data centers)

**Status: READY (2026-10-14).** Run it on the cluster Q54 left up. Its section 0 commits A54's window logs first, if
that is not done yet.

Q55 is a checklist: run the steps in order, copying each command block whole. **If anything differs from the expected
result, stop and report; do not recover or improvise.** The only exceptions are the results marked **(report and
continue)**: write down what you saw and go on. It does not destroy the cluster. About 2 hours.

**What it is for.** In A54 section 1a, during a stall of the lab host, `dse-node-6` (HCD 2.0) kept `dse-node-4` (HCD
2.0) `DN` for about four hours, until `dse-node-6` was restarted: most likely the answer to its echo request arrived
after the request had expired, and HCD 2.0 sent the request again only to DSE nodes. Decision 3be changed the code: in
`DSE_6` mode an unanswered or failed echo request is sent again to every peer. The owner made a lab round of it part
of stage 14's gate (decision 3bf). Q55 makes the late answer happen on purpose (the lab's `echo-loss.yml`: the peer's
HCD 2.0 process paused for 30 s, so every node marks it down, then the connections it opens to the viewer, which carry
its answers, delayed by 20 s for 60 s, longer than the echo request's 10 s timeout), first on the build Q54 ran
(section 2: the view is expected to stay `DN`), clears that view as runbook section 3b step 6c says (section 3),
installs a build with 3be on the three HCD 2.0 nodes (sections 1 and 4) and runs the same thing twice more (section 5:
the peer is expected to be marked up again without a restart).

**The cluster as Q54 left it.** `dse-node-1..3` (`dc1`, 192.168.57.11 to .13) on DSE 6.9.26 with
`enable_legacy_ssl_storage_port: true`; `dse-node-4..6` (`dc2`, .14 to .16) on HCD 2.0 (Q49's build);
`internode_encryption: dc`; the canaries stopped.

**Build and lab.** A new build, from `dse-to-cc5-integration` at commit `fa15ef2ba82` (its only code change since Q49's
build `48749214c4f` is decision 3be), in section 1. Q49's tarball is kept under another name. Lab commit `2b9c773` (it
adds `cc5-build-update.yml` and `echo-loss.yml`). The submodule pointer of the branch stays where it is: the setup
checks `2b9c773` out by hand. **Never run `git submodule update` after the setup's first block.** Every `pull` below
runs with `-c submodule.recurse=false`. `git status` shows `docs/dse-to-cc5/lab` as modified: never add or commit it.

**Answer** in `collect/answers/A55-echo-loss-3be-6926.md`, header from `collect/ANSWER-TEMPLATE.md` (questionnaire
`Q55-echo-loss-3be-6926.md`; DSE version `6.9.26` with its tag and DSE commit; secondary version: HCD 2.0 at
`48749214c4f` (Q49's build) and at `fa15ef2ba82` (section 1's build); comparison baseline n/a (lab run);
Completeness: the sections answered), then one section per section of Q55. For every step: its number, the UTC time
(`date -u`) and "as expected" or what differed. Every command writes its output into the capture directory; a summary
in the answer never replaces the file. No passwords in committed files. Facts only, no DSE code. Command lines may be
longer than the text: copy them whole.

### Host memory (`AGENTS.md`, "The lab host") Run no other heavy workload on the host (no browser with many tabs, IDE,
other build, container or VM). Every section from section 1 starts with `mem <dir> <MB> [<file name>]`: it saves `free
-m` and the number of running Docker and Podman containers (in `<dir>/host-free.txt`, or `<dir>/<file name>.txt`),
prints them, then `MEMORY OK` or `MEMORY LOW: stop`, then `containers: 0` or `CONTAINERS RUNNING: stop` (where `docker
ps` or `podman ps` cannot be read, it counts their processes instead). On a `stop`: close other workloads, run the same
`mem` line once more; still a `stop`: stop and report. **One exception, by the owner on 2026-10-14 (decision 3bg): the
build of section 1 runs on the lab host with the VMs up** (`AGENTS.md` forbids builds during a lab session): the
canaries are stopped then, `mem` asks for 8192 MB, and every node's view and `oom` are checked right after it. On a
stall or failed request during the build, save the host's kernel log (`AGENTS.md`).

### Setup
Once, from the repository root. Expected last line: `2b9c773`. Otherwise stop and report.
```
git fetch && git checkout dse-to-cc5 && git -c submodule.recurse=false pull && git submodule update --init docs/dse-to-cc5/lab && git -C docs/dse-to-cc5/lab fetch -q origin && git -C docs/dse-to-cc5/lab checkout -q 2b9c773b89210f6e54f2b91985b3dec8d68369d2 && git -C docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```

In every terminal you use, from the repository root, type `bash` and Enter first, then paste this block:
```
T=dc; cd docs/dse-to-cc5/lab/ansible
export DSE_VERSION=6.9.26 LAB_TOPOLOGY=two-dc LAB_MEM=2048 TOOLS_MEM=1024 LAB_OFFHEAP_RESERVE_MB=1280 LAB_INTERNODE_COMPRESSION=dc LAB_CANARY_CONSISTENCY=LOCAL_QUORUM LAB_CANARY_LWT_KEYS=50 ANSIBLE_TIMEOUT=60 LAB_INTERNODE_ENCRYPTION=$T LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true
unset LAB_NODES LAB_CPUS LAB_BOX LAB_SUBNET LAB_PREFIX LAB_LIBVIRT_URI LAB_CANARY_TABLE CC5_NODES CC5_TARBALL CC5_VERSION REF_ENABLED TOOLS_ENABLED TOOLS_NODES TOOLS_CPUS LAB_CANARY_LOCAL_DC LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED
I="-i inventories/vagrant/hosts.yml"; R=$(cd ../../../.. && pwd); C=$R/docs/dse-to-cc5/collect/answers/captures/q55-6926; K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519; G=q55-dc; A=collect/answers/A55-echo-loss-3be-6926.md
on() { local node=$1; shift; ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "$@"; }
nt() { local node=$1 prod=$2; shift 2; timeout 120 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "sudo /opt/$prod/bin/nodetool $*"; }
pr() { grep -E '^[A-Za-z0-9.-]+ +: ok=' "$1" | awk '{h++} /(failed|unreachable)=[1-9]/ {b = b " " $1} END {print "recap: " h " host line(s), " (b ? "FAILED or UNREACHABLE:" b : "failed=0, unreachable=0")}'; }
pb() { for f in $C/$1*.txt; do [ -e "$f" ] || continue; if ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $f"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $f"; else echo "finished: $f"; fi; done; }
mem() { local f=$C/$1/${3:-host-free}.txt d p; mkdir -p $C/$1; d=$(docker ps -q 2>/dev/null) && d="$(printf '%s' "$d" | grep -c .) (docker ps)" || d="$(pgrep -c '^(containerd-shim|docker-proxy)') (docker processes)"; p=$(podman ps -q 2>/dev/null) && p="$(printf '%s' "$p" | grep -c .) (podman ps)" || p="$(pgrep -c '^conmon$') (podman processes)"; { free -m; echo "containers: $d, $p"; } > $f; cat $f; awk -v min=$2 '/^Mem:/ {a=$7} END {print ((a >= min) ? "MEMORY OK" : "MEMORY LOW: stop")}' $f; grep -qE '^containers: 0 \([a-z ]+\), 0 \([a-z ]+\)$' $f && echo "containers: 0" || echo "CONTAINERS RUNNING: stop"; }
oom() { mkdir -p $C/$1; for n in 1 2 3 4 5 6; do c=$(on $n 'grep "^oom_kill " /proc/vmstat | cut -d" " -f2'); echo "node $n: kernel OOM kills ${c:-? (ssh failed)}"; [ "${c:-0}" = 0 ] || on $n 'sudo dmesg -T | grep -i "killed process"'; done | tee $C/$1/oom.txt; }
lab() { [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 2b9c773 ] && echo "lab 2b9c773" || echo "LAB NOT AT 2b9c773: stop"; }
views() { for n in 1 2 3 4 5 6; do p=$(on $n 'systemctl is-active --quiet cc5 && echo cc5 || echo dse'); nt $n $p status > $C/$D/$1-n$n.txt 2>&1; echo "node $n ($p): $(grep -c '^UN ' $C/$D/$1-n$n.txt) UN; DN: $(grep '^DN ' $C/$D/$1-n$n.txt | awk '{print $2}' | paste -sd' ' -)"; done | tee $C/$D/$1.txt; }
cr() { for i in "" quorum each-quorum; do m=$(mktemp); f=$C/$D/canary${i:+-$i}-$(date -u +%H%M%S).txt; ansible-playbook $I playbooks/canary-report.yml -e capture_tag=$G ${i:+-e canary_instance=$i} "$@" > $f 2>&1; r=$(find ../captures/$G -maxdepth 1 -name "canary${i:+-$i}-report-2*.txt" -newer $m | sort | tail -1); rm -f $m; echo "${i:-local-quorum}: $(pr $f | cut -d' ' -f2-) ${r:+$(grep -hE '^ *(totals|RESULT)' $r | paste -sd' ' -)}${r:-NO NEW REPORT}"; done; }
bc() { for i in "" quorum each-quorum; do echo "${i:-local-quorum}:"; grep -E '^  dse-node-[0-9]\.lab ' "$(ls -t ../captures/$G/canary${i:+-$i}-report-2*.txt | head -1)"; done | tee $C/$D/$1.txt; }
el() { grep -oE '"echo-loss on ([^"\\]|\\.)*' "$1" | head -1 | sed -e 's/^"//' -e 's/\\"/"/g'; }
ci() { local d=$1 t m="A55: section $1"; shift; [ $d = final ] && m="A55: final"; for t in "$@"; do [ -d ../captures/$t ] || { echo "no captures for $t (skipped)"; continue; }; mkdir -p $C/$d/lab/$t && cp -r ../captures/$t/. $C/$d/lab/$t/ || { echo "CAPTURES NOT COPIED: $t: stop"; return 1; }; done; find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \; ; [ "$(du -sm $C | cut -f1)" -lt 300 ] && [ -z "$(find $C -size +50M)" ] || { echo "TOO LARGE: stop, do not commit"; du -sm $C; find $C -size +50M; return 1; }; git -C ../.. add $A && git -C ../.. add -f collect/answers/captures/q55-6926 && git -C ../.. commit -q -m "$m" && { git -C ../.. push -q || { git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash && git -C ../.. push -q; }; } && echo "PUSHED: $m"; lab; }
mkdir -p $C; touch ../../$A; lab; ls -d $R/AGENTS.md $C
```
Expected: `lab 2b9c773`, then the paths of `AGENTS.md` and of the capture directory. Helpers, as in Q54: `pr <file>`
prints `recap: <n> host line(s), failed=0, unreachable=0` (below, "`failed=0`" means this line) or `… FAILED or
UNREACHABLE: <hosts>`; `pb <prefix>` prints `finished:`, `failed:` or `interrupted:` for each output file of a step
whose name starts with that prefix; `nt <node> <dse|cc5> <args>` runs `nodetool` on a node; `on <node> <command>` runs a
command on a node; **`oom` expected every time: exactly six lines `node N: kernel OOM kills 0`; anything else: stop and
report**. New: `mem` also counts running containers (above); `views <name>` saves every node's `nodetool status` and
prints six lines `node N (<product>): <n> UN; DN: <addresses>`; `el <file>` prints the summary line `echo-loss on …` of
an `echo-loss.yml` output, quotes included; `bc <name>` prints (and saves) the `per coordinator` lines of the newest
report of each canary. `cr <options>` reports the three canaries (expected unless a step says
otherwise: in each line `write_failures=0, read_failures=0, wrong_reads=0` and `cas_failures=0, cas_wrong=0`; `RESULT:
GREEN`, or `RESULT: RED:` with only `coordinator dse-node-N.lab was unavailable N time(s)` for the nodes the step names;
`NO NEW REPORT`, `FAILED` or anything else: stop and report). `ci <section> [<capture tags>]` commits as `A55: section
<section>`, the logs included (`git add -f`: the repository's `.gitignore` has `logs/`); if the captures take 300 MB or
more, or a file is over 50 MB, it prints `TOO LARGE: stop, do not commit` and commits nothing (then stop and report with
the lines it printed). **Expected: `PUSHED: A55: section <section>`, then `lab 2b9c773`** (outside stop and report, a
`no captures for … (skipped)` line: stop and report). Write the section's part of the answer before running it. Each
section sets `D=<its directory>` in its first block; after a restart, set it again.

**Stop and report** means: run `oom $D`; save the host's kernel log if a request failed (`AGENTS.md`; the failures that
sections 2 and 5 cause on purpose, within what their steps allow, do not count); write the answer up to that step; run
the section's `ci` line (after `TOO LARGE`, do not run it again); then stop. Never destroy, restart, roll back or
replace anything because of a stop, and **never restart a node to clear a view, except in section 3**.

### If your session stops (restart block)
New terminal, `bash`, repository root, the setup's second block, then:
```
git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash; git -C $R/docs/dse-to-cc5/lab fetch -q origin; git -C $R/docs/dse-to-cc5/lab checkout -q 2b9c773b89210f6e54f2b91985b3dec8d68369d2; lab; git -C ../.. status -sb | head -1; git -C ../.. status --short collect/answers; git -C ../.. log -3 --format='%cI %s' -- $A collect/answers/captures/q55-6926
```
Expected: `lab 2b9c773`, the branch line without `[ahead N]` (with it: `git -C ../.. push -q` once and the restart line
again; still ahead: stop and report). The newest `A55: section <section>` line is the last section committed: go on with
the next section, from its line "If the session stops". **Never run a step's playbook (`echo-loss.yml`,
`cc5-build-update.yml`) again after it started:** if a section stops in such a step, stop and report.

---

### 0. A54's window logs
`D=0-a54`. A few minutes. Its lines go into `$C/0-a54/` and are committed with section 1. *If the session stops in
this section:* start it again (after a failed push, the restart block's `[ahead N]` rule applies first).

1. Whether the commit `A54: window logs` exists. Expected: either the line `A54: window logs` (then go on with section
   1), or nothing (then step 2).
   ```
   D=0-a54; mkdir -p $C/$D; git -C ../.. log --format=%s --grep='^A54: window logs$' | head -1 | tee $C/$D/01-commit.txt
   ```
2. Only if step 1 printed nothing: commit them as they are (they were left out by `.gitignore`'s `logs/`). Expected: a
   number above 0; a size under 300; nothing from the third command; then this step's first number again, `0`, and
   `PUSHED`. A difference before the commit: `git -C $R reset -q`, then stop and report. A failed push (no `PUSHED`
   after the commit): stop and report (the commit stays; the restart block's `[ahead N]` rule pushes it).
   ```
   Q=$R/docs/dse-to-cc5/collect/answers/captures/q54-6926; { find $Q -path '*/logs/*' -type f | wc -l; du -sm $Q | cut -f1; find $Q -path '*/logs/*' -size +50M; } | tee $C/$D/02-logs.txt
   find $Q -path '*/logs/*' -type f -print0 | xargs -0 git -C $R add -f; { git -C $R diff --cached --name-only | grep -c '/logs/'; git -C $R diff --cached --name-only | grep -vc '/logs/'; } | tee -a $C/$D/02-logs.txt
   git -C $R commit -q -m "A54: window logs" && { git -C $R push -q || { git -C $R -c submodule.recurse=false pull -q --rebase --autostash && git -C $R push -q; }; } && echo PUSHED
   ```

In the answer: a section "0" with the lines printed.

### 1. The state, the build with 3be
`D=1-build`. About 20 minutes. *If the session stops in this section:* start it again from step 1 (step 6 is skipped
when its tarball is already in place: see there).

1. The VMs and what each node runs, the memory for the build (the owner's exception above), every node's view.
   Expected: `7`, `7`, then `node 1: dse`, `node 2: dse`, `node 3: dse`, `node 4: cc5`, `node 5: cc5`, `node 6: cc5`;
   `MEMORY OK` and `containers: 0`; six lines `node N (<product>): 6 UN; DN: ` with nothing after `DN:`. Anything else:
   stop and report (do not start anything).
   ```
   D=1-build; mkdir -p $C/$D; virsh -c qemu:///system list --all --name | grep -c '^dselab_'; virsh -c qemu:///system list --name | grep -c '^dselab_'; for n in 1 2 3 4 5 6; do echo "node $n: $(on $n 'systemctl is-active --quiet cc5 && echo cc5 || { systemctl is-active --quiet dse && echo dse || echo none; }')"; done | tee $C/$D/01-nodes.txt; mem $D 8192; views 01-views
   ```
2. What `echo-loss.yml` needs on the HCD 2.0 nodes (the boxes are AlmaLinux 9: `tc` comes with `iproute-tc`, the
   `netem` queueing discipline with `kernel-modules-extra` of the running kernel), installed if missing, then loaded.
   It installs only these two packages and their dependencies. Expected: three lines `node N: netem ok` (N = 4, 5, 6),
   then six `oom` lines. A line `netem MISSING`: stop and report, with the output of `on N 'sudo dnf -y install
   iproute-tc kernel-modules-extra-$(uname -r)'` for that node in the answer.
   ```
   for n in 4 5 6; do echo "node $n: $(on $n 'sudo dnf -y -q --setopt=install_weak_deps=False install iproute-tc kernel-modules-extra-$(uname -r) >/dev/null 2>&1; sudo modprobe sch_prio && sudo modprobe sch_netem && sudo modprobe cls_u32 && command -v tc >/dev/null && echo "netem ok" || echo "netem MISSING"')"; done | tee $C/$D/02-netem.txt; oom $D
   ```
3. The build Q54 ran, kept under another name, and the checksum the HCD 2.0 nodes record for it. Expected: the line
   `e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1  artifacts/cc5-q49-48749214c4f.tar.gz`, then three
   lines `node N: e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1` (N = 4, 5, 6). Otherwise: stop and
   report.
   ```
   [ -f artifacts/cc5-q49-48749214c4f.tar.gz ] || cp artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz artifacts/cc5-q49-48749214c4f.tar.gz; sha256sum artifacts/cc5-q49-48749214c4f.tar.gz | tee $C/$D/03-q49-sha256.txt
   for n in 4 5 6; do echo "node $n: $(on $n 'cat /opt/cc5/.cc5-tarball.sha256')"; done | tee $C/$D/03-installed.txt
   ```
4. A clean source tree at `fa15ef2ba82`, in its own directory, and its code changes since Q49's build. Expected: `3be:
   yes`; the three paths `src/java/org/apache/cassandra/gms/DseEchoRetries.java`,
   `src/java/org/apache/cassandra/gms/Gossiper.java`, `test/unit/org/apache/cassandra/gms/DseEchoRetryTest.java` (in
   any order) and nothing else; the last line starts with `fa15ef2ba82`.
   ```
   git -C $R fetch -q https://github.com/eolivelli/cassandra.git dse-to-cc5-integration; git -C $R worktree remove --force $HOME/hcd-q55-build 2>/dev/null; git -C $R worktree prune; git -C $R worktree add --detach $HOME/hcd-q55-build fa15ef2ba82 2>&1 | tail -1
   git -C $HOME/hcd-q55-build merge-base --is-ancestor 0dbce127ec9 HEAD && echo "3be: yes" || echo "3be: NO"; git -C $HOME/hcd-q55-build diff --name-only 48749214c4f HEAD -- src test build.xml conf bin tools pylib | tee $C/$D/04-changes.txt; git -C $HOME/hcd-q55-build log -1 --format='%H %cI %s' | tee $C/$D/04-commit.txt
   ```
5. The JDK 17 you used in Q49 (A49, section 0 step 3, names its directory), in place of `<jdk17>` (no quotes).
   Expected: a line containing `"17.`.
   ```
   J=<jdk17>; "$J/bin/java" -version 2>&1 | head -1 | tee $C/$D/05-jdk.txt
   ```
6. Build (A49's took about 3 minutes), then the tarball the lab takes, at the name the lab reads by default. Expected:
   the three lines printed include `BUILD SUCCESSFUL` and a `Total time:` line; then the two `-bin.tar.gz` files; `1`; a
   sha256 line for `artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz` that is **not** `e04ab52a…`. Anything else: stop and
   report, with the last 200 lines of `$HOME/q55-ant.txt` in the answer. (After a restart: if `06-sha256.txt` exists and
   its checksum is not `e04ab52a…`, skip this step.)
   ```
   ( cd $HOME/hcd-q55-build && JAVA_HOME=$J ant realclean && JAVA_HOME=$J ant -Dno-checkstyle=true -Drat.skip=true artifacts ) > $HOME/q55-ant.txt 2>&1; tail -40 $HOME/q55-ant.txt > $C/$D/06-ant.txt; tail -3 $C/$D/06-ant.txt
   ls $HOME/hcd-q55-build/build/*-bin.tar.gz | tee $C/$D/06-tarball.txt; cp $HOME/hcd-q55-build/build/dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz && tar tzf artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | grep -c 'tools/bin/dsepreflight$'
   sha256sum artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | tee $C/$D/06-sha256.txt
   ```
7. After the build (the owner's exception): every node's view, `oom`, memory. Expected: six lines `6 UN; DN: ` with
   nothing after it; six `oom` lines; `MEMORY OK` and `containers: 0`.
   ```
   views 07-views; oom $D; mem $D 2048 07-host-free
   ```
8. The canaries started again (reset), two minutes, a mark for section 2, `oom`. Expected: three `failed=0`, the `grep`
   lines `consistency LOCAL_QUORUM, table lab.canary, keys 500`, `consistency QUORUM, table paxos_serial.canary, keys
   500`, `consistency EACH_QUORUM, table paxos_serial.canary, keys 500`, the `conditional updates` lines and three
   `RESULT: GREEN`; then three `cr` lines with `RESULT: GREEN`; six `oom` lines.
   ```
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/08-canary${i:+-$i}.txt 2>&1; pr $C/$D/08-canary${i:+-$i}.txt; grep -oE '"(consistency|conditional updates|RESULT)[^"]*"' $C/$D/08-canary${i:+-$i}.txt; done
   sleep 120; cr -e canary_mark=q55-old; oom $D
   ```

In the answer: the node, `netem` and view lines, the checksums, the changed paths, the commit, the build lines, the
canary lines. Then: `ci 1-build $G`

**The canaries in sections 2 and 5.** A paused node and a delayed link make some requests fail on purpose. In the `cr`
lines of those sections, `write_failures`, `read_failures` and `cas_failures` above 0 are allowed, through any
coordinator (`bc <name>` prints the newest report's `per coordinator` lines of each canary: paste them in the
answer); `wrong_reads=0` and `cas_wrong=0` are required; `coordinator … was unavailable` is
allowed for the two nodes of the round. They do not call for the host's kernel log.

### 2. The late echo answer on the build Q54 ran (`dse-node-6` viewing `dse-node-4`)
`D=2-old`. About 15 minutes. *If the session stops in this section:* `pb 2-old/01` prints `finished:`: go on from step
2; `failed:` or `interrupted:`: stop and report; otherwise from step 1.

1. Memory, then the round. The playbook pauses `dse-node-4`'s HCD 2.0 process for 30 s, delays its packets to
   `dse-node-6` by 20 s for 60 s, then watches `dse-node-6`'s view of `dse-node-4` for 5 more minutes. Expected:
   `MEMORY OK`, `containers: 0`; `failed=0`; one line `echo-loss on dse-node-6.lab viewing dse-node-4.lab (pause 30 s,
   delay 20000 ms to port 7000 held 60 s; builds e04ab52aa155 and e04ab52aa155, mode DSE_6): … outcome: still DN <n> s
   after the delay was removed (viewer clock minus peer clock)` with `<n>` about 300; in it at least `1 "ECHO_RSP
   messages were dropped" report(s)`, `0 "sending it again"`, `0 "answered the echo request sent again"`, `0 "is now
   UP"`, `log windows:` with line counts for both nodes (no `logs missing`), and in `every node's view of the peer now:`
   `cc5 DN` for `dse-node-6.lab` and `UN` for every other node. The outcome `UN <n> s after the delay was removed`:
   **(report and continue)**, and skip section 3 (go on with section 4). `not reproduced (…)`, `unknown (…)`, `not run
   (…)`, `failed=1` or any other difference: stop and report.
   ```
   D=2-old; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt; ansible-playbook $I playbooks/echo-loss.yml -e echo_loss_viewer=dse-node-6.lab -e echo_loss_peer=dse-node-4.lab -e capture_tag=$G > $C/$D/01-echo-loss.txt 2>&1; pr $C/$D/01-echo-loss.txt; el $C/$D/01-echo-loss.txt
   ```
2. Every node's view, the viewer's lines about the peer, the canaries since section 1, `oom`. Expected after the outcome
   `still DN …`: `node 6 (cc5): 5 UN; DN: 192.168.57.14` and five lines `6 UN; DN: ` with nothing after `DN:`; the
   `echo-lines.txt` lines pasted as printed, in time order (`is now DOWN` for `/192.168.57.14`, then at least one
   `ECHO_RSP messages were dropped … cross node` report, no `is now UP` after it). After the outcome `UN …`: six lines
   `6 UN; DN: `, and the `echo-lines.txt` lines pasted as printed, whatever they are. In both cases: three `cr` lines as
   "The canaries in sections 2 and 5" says (the nodes of the round: `dse-node-4` and `dse-node-6`); six `oom` lines.
   ```
   views 02-views; cat $(ls -d ../captures/$G/echo-loss-dse-node-6.lab/*/ | tail -1)echo-lines.txt; cr -e canary_since=q55-old -e canary_mark=q55-6c; bc 02-coordinators; oom $D
   ```

In the answer: the summary line whole, the view lines, the `echo-lines.txt` lines, the canary lines and the report
files' lines by coordinator. Then: `ci 2-old $G`

### 3. Runbook section 3b step 6c: the view cleared by restarting the viewer `D=3-6c`. About 15 minutes. Only after an
outcome `still DN …` in section 2. *If the session stops in this section:* `$C/3-6c/02-restart.txt` ends with `node 6: 6
UN`: go on from step 3; it exists otherwise: stop and report; it does not exist: from step 1.

1. Memory, then runbook 6c's condition and its precondition (the logs of both nodes are collected: section 2 saved
   their windows). Expected: `MEMORY OK`, `containers: 0`; the same six lines as section 2 step 2 (`node 6 (cc5): 5 UN;
   DN: 192.168.57.14`, every other line `6 UN; DN: ` with nothing after it); then two reads of `dse-node-6`'s
   `gossipinfo` for `dse-node-4`, 10 s apart, each with a `STATUS` line holding `NORMAL` and a `heartbeat` line, the
   second heartbeat higher than the first. Otherwise: stop and report.
   ```
   D=3-6c; mem $D 2048; views 01-views; for k in 1 2; do nt 6 cc5 gossipinfo | awk '/^\/192\.168\.57\.14/ {f=1; next} /^[^ \t]/ {f=0} f && /STATUS|heartbeat/' | tee -a $C/$D/01-gossipinfo.txt; [ $k = 1 ] && sleep 10; done
   ```
2. The restart of `dse-node-6` as runbook "Stopping a node" says (client traffic off, 15 s, drain, `DRAINED` in its log,
   then a restart), and the wait until it shows every node `UN` (at most 10 minutes). Expected: `disablebinary exit 0`,
   `drain exit 0`, `DRAINED lines since the drain: 1` (or more; the restart runs only after a drain that logged it), the
   restart time, then a last line `node 6: 6 UN`. Otherwise: stop and report.
   ```
   (c0=$(on 6 'sudo grep -c DRAINED /var/log/cassandra/system.log'); nt 6 cc5 disablebinary; echo "disablebinary exit $?"; sleep 15; nt 6 cc5 drain; r=$?; echo "drain exit $r"; c1=$(on 6 'sudo grep -c DRAINED /var/log/cassandra/system.log'); echo "DRAINED lines since the drain: $((c1 - c0))"; [ $r = 0 ] && [ $((c1 - c0)) -gt 0 ] && { on 6 'sudo systemctl restart cc5'; echo "restart $(date -u +%T)"; for i in $(seq 20); do [ "$(nt 6 cc5 status 2>/dev/null | grep -c '^UN ')" = 6 ] && break; sleep 30; done; echo "node 6: $(nt 6 cc5 status 2>/dev/null | grep -c '^UN ') UN"; }) | tee $C/$D/02-restart.txt
   ```
3. The wait until every node shows every node `UN` (at most 5 minutes), the client port of `dse-node-6`, the canaries
   since section 2, `oom`. Expected: a last line `nodes with 6 UN: 6`; `running`; three `cr` lines with only
   `coordinator dse-node-6.lab was unavailable` allowed in `RESULT: RED:`; six `oom` lines.
   ```
   for i in $(seq 10); do views 03-views > /dev/null; k=$(grep -c ': 6 UN; DN: $' $C/$D/03-views.txt); echo "$(date -u +%T) nodes with 6 UN: $k"; [ $k = 6 ] && break; sleep 30; done | tee $C/$D/03-wait.txt; nt 6 cc5 statusbinary | tee $C/$D/03-statusbinary.txt; cr -e canary_since=q55-6c -e canary_mark=q55-update; oom $D
   ```

In the answer: the lines of the three steps. Then: `ci 3-6c`

### 4. The build with 3be on `dse-node-4..6`
`D=4-update`. About 25 minutes. *If the session stops in this section:* `pb 4-update/01` prints `finished:`: go on
from step 2; `interrupted:` or `failed:`: stop and report; otherwise from step 1.

1. Memory, then the playbook: it replaces the build on the three HCD 2.0 nodes, one at a time (client traffic off,
   drain, stop, the new build, the node's own configuration kept, start, every node `UN`). Expected: `MEMORY OK`,
   `containers: 0`; `failed=0`; three lines `dse-node-N.lab: build
   e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1 replaced by <the checksum of section 1 step 6>; conf
   kept (saved in …); the old build in …; shows every node UN and every node shows it UN` (N = 4, 5, 6, in that order).
   A `failed=1`: stop and report, with the playbook's last message (a failure before the node's start puts its old
   build back and starts it; a failed view check after the start leaves the new build running).
   ```
   D=4-update; mem $D 2048; ansible-playbook $I playbooks/cc5-build-update.yml > $C/$D/01-update.txt 2>&1; pr $C/$D/01-update.txt; grep -oE '"dse-node-[0-9]\.lab: build [^"]*' $C/$D/01-update.txt | tr -d '"'
   ```
2. On each HCD 2.0 node: the checksum it records and the mode in its configuration; then every node's view,
   `verify.yml`, the canaries since section 3 (or section 2, after its outcome `UN …`), `oom`. Expected: three lines
   `node N: <the checksum of section 1 step 6> internode_compatibility_mode: DSE_6`; six lines `6 UN; DN: ` with nothing
   after it; `failed=0`; three `cr` lines with only `coordinator … was unavailable` for `dse-node-4.lab`,
   `dse-node-5.lab` or `dse-node-6.lab` allowed in `RESULT: RED:`; six `oom` lines.
   ```
   for n in 4 5 6; do echo "node $n: $(on $n 'cat /opt/cc5/.cc5-tarball.sha256') $(on $n 'grep -E "^internode_compatibility_mode:" /opt/cc5/conf/cassandra.yaml')"; done | tee $C/$D/02-nodes.txt; views 02-views
   ansible-playbook $I playbooks/verify.yml > $C/$D/02-verify.txt 2>&1; pr $C/$D/02-verify.txt; s=$([ -f $C/3-6c/03-views.txt ] && echo q55-update || echo q55-6c); cr -e canary_since=$s -e canary_mark=q55-new; oom $D
   ```

In the answer: the `build … replaced` lines, the node lines, the view lines, the canary lines. Then: `ci 4-update`

### 5. The late echo answer on the build with 3be (twice)
`D=5-new`. About 30 minutes. *If the session stops in this section:* `pb 5-new/01` prints `finished:` and `pb 5-new/03`
prints nothing: go on from step 2; `pb 5-new/03` prints `finished:`: go on from step 4; `failed:` or `interrupted:`
anywhere: stop and report; otherwise from step 1.

1. Memory, then the same round as section 2, `dse-node-6` viewing `dse-node-4`. Expected: `MEMORY OK`, `containers: 0`;
   `failed=0`; one line `echo-loss on dse-node-6.lab viewing dse-node-4.lab (pause 30 s, delay 20000 ms to port 7000
   held 60 s; builds X and X, mode DSE_6): … outcome: UN <n> s after the delay was removed (viewer clock minus peer
   clock)`, where `X` is the first 12 characters of section 1 step 6's checksum, with `<n>` at most 60; in it at least
   `1 "ECHO_RSP messages were dropped" report(s)`, at least `1 "answered the echo request sent again"`, at least `1 "is
   now UP"`, `log windows:` with line counts for both nodes; in `every node's view of the peer now:` `UN` for every
   node. **An outcome `still DN …`: stop and report, without any restart** (that is the result 3be must not give). `not
   reproduced (…)`: **(report and continue)** (step 2 then pastes what there is). Anything else: stop and report.
   ```
   D=5-new; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt; ansible-playbook $I playbooks/echo-loss.yml -e echo_loss_viewer=dse-node-6.lab -e echo_loss_peer=dse-node-4.lab -e capture_tag=$G > $C/$D/01-echo-loss.txt 2>&1; pr $C/$D/01-echo-loss.txt; el $C/$D/01-echo-loss.txt
   ```
2. Every node's view, the viewer's lines about the peer, the canaries since section 4, `oom`. Expected: six lines `6
   UN; DN: ` with nothing after it; after the outcome `UN …`, the `echo-lines.txt` lines pasted as printed, in time
   order (`is now DOWN`, at least one `ECHO_RSP messages were dropped` report, `DSE 6 compatibility mode: peer
   /192.168.57.14:7000 … sending it again (attempt <n>) …` lines, then `DSE 6 compatibility mode: peer
   /192.168.57.14:7000 answered the echo request sent again (attempt <n>); marking it up` and `is now UP`); after `not
   reproduced (…)`, those lines pasted as printed, whatever they are; three `cr` lines as "The canaries in sections 2
   and 5" says (the nodes of the round: `dse-node-4` and `dse-node-6`); six `oom` lines.
   ```
   views 02-views; cat $(ls -d ../captures/$G/echo-loss-dse-node-6.lab/*/ | tail -1)echo-lines.txt; cr -e canary_since=q55-new -e canary_mark=q55-new2; bc 02-coordinators; oom $D
   ```
3. Another pair, `dse-node-4` viewing `dse-node-5`. Expected as in step 1 without the memory lines, with `dse-node-4.lab
   viewing dse-node-5.lab`.
   ```
   ansible-playbook $I playbooks/echo-loss.yml -e echo_loss_viewer=dse-node-4.lab -e echo_loss_peer=dse-node-5.lab -e capture_tag=$G > $C/$D/03-echo-loss.txt 2>&1; pr $C/$D/03-echo-loss.txt; el $C/$D/03-echo-loss.txt
   ```
4. As step 2, for that pair (the lines with `/192.168.57.15:7000`; the nodes of the round: `dse-node-4` and
   `dse-node-5`).
   ```
   views 04-views; cat $(ls -d ../captures/$G/echo-loss-dse-node-4.lab/*/ | tail -1)echo-lines.txt; cr -e canary_since=q55-new2 -e canary_mark=q55-end; bc 04-coordinators; oom $D
   ```

If neither step 1 nor step 3 gave an outcome `UN …` (both `not reproduced`), say so at the top of the answer's section
5: the gate needs the round again, and Q55 goes on with section 6.

In the answer: the two summary lines whole, the view lines, the `echo-lines.txt` lines, the canary lines and the report
files' lines by coordinator. Then: `ci 5-new $G`

### 6. The canaries stopped; the end
`D=6-end`. About 10 minutes. *If the session stops in this section:* start it again.

1. Memory, `verify.yml`, the canaries stopped with their totals since section 1, `oom`. Expected: `MEMORY OK`,
   `containers: 0`; `failed=0`; three `failed=0`; three lines `<canary>: totals: … RESULT: …` with `wrong_reads=0` and
   `cas_wrong=0`; `write_failures`, `read_failures` and `cas_failures` each no higher than the sum of that counter in
   the `cr` lines of sections 2 to 5 of the same canary; `RESULT: GREEN`, or `RESULT: RED:` whose reasons are only those
   three counters within that bound and `coordinator … was unavailable` for `dse-node-4.lab`, `dse-node-5.lab` or
   `dse-node-6.lab`. Six `oom` lines.
   ```
   D=6-end; mem $D 2048; ansible-playbook $I playbooks/verify.yml > $C/$D/01-verify.txt 2>&1; pr $C/$D/01-verify.txt
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-stop.yml ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/01-canary-stop${i:+-$i}.txt 2>&1; pr $C/$D/01-canary-stop${i:+-$i}.txt; echo "${i:-local-quorum}: $(grep -hE '^ *(totals|RESULT)' ../captures/$G/canary${i:+-$i}-report-final.txt | paste -sd' ' -)"; done; oom $D
   ```
2. Set the Completeness row of the answer's header, then search the answer file for `{`, `}`, `;` at line ends,
   `public `, `private `, `return `, `import `, `new ` (`AGENTS.md`); a hit in a pasted output is fine; one in your own
   sentences means code: rewrite it. Leave the cluster as it is: `dse-node-1..3` on DSE 6.9.26 with
   `enable_legacy_ssl_storage_port: true`; `dse-node-4..6` on HCD 2.0 at `fa15ef2ba82`, each with Q49's build kept in
   `/opt/cc5-5.0.7.0-SNAPSHOT.old-<UTC>` and its saved configuration (with the store passwords) under
   `/var/lib/cassandra/build-update/<UTC>/` (both left for the owner); the canaries stopped; the build worktree
   `$HOME/hcd-q55-build` kept. Write this state at the end of the answer. Then (expected: `PUSHED: A55: final`, then
   `lab 2b9c773`):
   ```
   ci final $G
   ```
