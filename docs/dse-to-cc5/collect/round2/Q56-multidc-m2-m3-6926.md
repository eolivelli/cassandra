# Q56 — M2 and M3 across data centers: every consistency level, paging, batches, views (DSE 6.9.26, two data centers)

**Status: READY (2026-10-14).** Run it on the cluster Q55 left up, after A55's cleanup (the `.old-` builds and the saved
configurations removed).

Q56 is a checklist: run the steps in order, copying each command block whole. **If anything differs from the expected
result, stop and report; do not recover or improvise.** The only exceptions are the results marked **(report and
continue)**: write down what you saw and go on. It restarts nothing, changes no configuration and destroys nothing: the
checks write scratch rows, counter rows and rows of the data set's `lab.wide` (for its view), and delete them at the
end; the canaries write their own rows. About 1 hour 30 minutes.

**What it is for.** Stage 14's gate still lacks M2 and M3 across data centers beyond the canaries' single-row requests:
reads beyond single rows and paging at `QUORUM` and `EACH_QUORUM`, logged batches and materialized views. The lab's
three checks run them through every coordinator: `m2-checks.yml` (with the new `m2_levels=multi-dc`: writes and reads at
`ONE`, `QUORUM`, `ALL`, `LOCAL_QUORUM` and `EACH_QUORUM` through every pair of coordinators, the data set's range, `IN`,
`GROUP BY`, static, token-range and SAI reads at the five levels through every node, and paging that alternates
coordinators page by page at `QUORUM` and `EACH_QUORUM`), `m3-checks.yml` (LWT from every coordinator on the same
partitions, counters, logged, unlogged and conditional batches through every coordinator) and `m1-views-check.yml` (the
data set's view through one DSE node and one HCD 2.0 node, at `ALL`). On this cluster each data center runs one product,
so the two products meet at `QUORUM`, `EACH_QUORUM` and `ALL` and on the write path between the data centers;
`LOCAL_QUORUM` within one data center involves one product only (a data center with both products comes with the second
data center's upgrade, in the later round on new clusters).

**The cluster as Q55 left it.** `dse-node-1..3` (`dc1`, 192.168.57.11 to .13) on DSE 6.9.26 with
`enable_legacy_ssl_storage_port: true`; `dse-node-4..6` (`dc2`, .14 to .16) on HCD 2.0 at `fa15ef2ba82` (tarball
checksum `7e42a50fb80a…`); `internode_encryption: dc`; the canaries stopped.

**Lab.** Commit `62e3b41` (it adds `m2_levels=multi-dc` to `m2-checks.yml`). The submodule pointer of the branch is at
that commit; the setup also checks it out by hand. **Never run `git submodule update` after the setup's first block.**
Every `pull` below runs with `-c submodule.recurse=false`. If `git status` shows `docs/dse-to-cc5/lab` as modified,
never add or commit it.

**Answer** in `collect/answers/A56-multidc-m2-m3-6926.md`, header from `collect/ANSWER-TEMPLATE.md` (questionnaire
`Q56-multidc-m2-m3-6926.md`; DSE version `6.9.26` with its tag and DSE commit; secondary version: HCD 2.0 at
`fa15ef2ba82`; comparison baseline n/a (lab run); Completeness: the sections answered), then one section per section of
Q56. For every step: its number, the UTC time (`date -u`) and "as expected" or what differed. Every command writes its
output into the capture directory; a summary in the answer never replaces the file. No passwords in committed files.
Facts only, no DSE code. Command lines may be longer than the text: copy them whole.

### Host memory (`AGENTS.md`, "The lab host")
Run no other heavy workload on the host (no browser with many tabs, IDE, build, container or VM). Every section starts
with `mem <dir> 2048`: it saves `free -m` and the number of running Docker and Podman containers (in
`<dir>/host-free.txt`), prints them, then `MEMORY OK` or `MEMORY LOW: stop`, then `containers: 0` or `CONTAINERS
RUNNING: stop`. On a `stop`: close other workloads, run the same `mem` line once more; still a `stop`: stop and report.

### Setup
Once, from the repository root. Expected last line: `62e3b41`. Otherwise stop and report.
```
git fetch && git checkout dse-to-cc5 && git -c submodule.recurse=false pull && git submodule update --init docs/dse-to-cc5/lab && git -C docs/dse-to-cc5/lab fetch -q origin && git -C docs/dse-to-cc5/lab checkout -q 62e3b41e1f8a40de60f102ad9da13e680cc35e22 && git -C docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```

In every terminal you use, from the repository root, type `bash` and Enter first, then paste this block:
```
T=dc; cd docs/dse-to-cc5/lab/ansible
export DSE_VERSION=6.9.26 LAB_TOPOLOGY=two-dc LAB_MEM=2048 TOOLS_MEM=1024 LAB_OFFHEAP_RESERVE_MB=1280 LAB_INTERNODE_COMPRESSION=dc LAB_CANARY_CONSISTENCY=LOCAL_QUORUM LAB_CANARY_LWT_KEYS=50 ANSIBLE_TIMEOUT=60 LAB_INTERNODE_ENCRYPTION=$T LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true
unset LAB_NODES LAB_CPUS LAB_BOX LAB_SUBNET LAB_PREFIX LAB_LIBVIRT_URI LAB_CANARY_TABLE CC5_NODES CC5_TARBALL CC5_VERSION REF_ENABLED TOOLS_ENABLED TOOLS_NODES TOOLS_CPUS LAB_CANARY_LOCAL_DC LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED
I="-i inventories/vagrant/hosts.yml"; R=$(cd ../../../.. && pwd); C=$R/docs/dse-to-cc5/collect/answers/captures/q56-6926; K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519; G=q56-dc; A=collect/answers/A56-multidc-m2-m3-6926.md
on() { local node=$1; shift; ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "$@"; }
nt() { local node=$1 prod=$2; shift 2; timeout 120 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "sudo /opt/$prod/bin/nodetool $*"; }
pr() { grep -E '^[A-Za-z0-9.-]+ +: ok=' "$1" | awk '{h++} /(failed|unreachable)=[1-9]/ {b = b " " $1} END {print "recap: " h " host line(s), " (b ? "FAILED or UNREACHABLE:" b : "failed=0, unreachable=0")}'; }
pb() { for f in $C/$1*.txt; do [ -e "$f" ] || continue; if ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $f"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $f"; else echo "finished: $f"; fi; done; }
mem() { local f=$C/$1/${3:-host-free}.txt d p; mkdir -p $C/$1; d=$(docker ps -q 2>/dev/null) && d="$(printf '%s' "$d" | grep -c .) (docker ps)" || d="$(pgrep -c '^(containerd-shim|docker-proxy)') (docker processes)"; p=$(podman ps -q 2>/dev/null) && p="$(printf '%s' "$p" | grep -c .) (podman ps)" || p="$(pgrep -c '^conmon$') (podman processes)"; { free -m; echo "containers: $d, $p"; } > $f; cat $f; awk -v min=$2 '/^Mem:/ {a=$7} END {print ((a >= min) ? "MEMORY OK" : "MEMORY LOW: stop")}' $f; grep -qE '^containers: 0 \([a-z ]+\), 0 \([a-z ]+\)$' $f && echo "containers: 0" || echo "CONTAINERS RUNNING: stop"; }
oom() { mkdir -p $C/$1; for n in 1 2 3 4 5 6; do c=$(on $n 'grep "^oom_kill " /proc/vmstat | cut -d" " -f2'); echo "node $n: kernel OOM kills ${c:-? (ssh failed)}"; [ "${c:-0}" = 0 ] || on $n 'sudo dmesg -T | grep -i "killed process"'; done | tee $C/$1/oom.txt; }
lab() { [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 62e3b41 ] && echo "lab 62e3b41" || echo "LAB NOT AT 62e3b41: stop"; }
views() { for n in 1 2 3 4 5 6; do p=$(on $n 'systemctl is-active --quiet cc5 && echo cc5 || echo dse'); nt $n $p status > $C/$D/$1-n$n.txt 2>&1; echo "node $n ($p): $(grep -c '^UN ' $C/$D/$1-n$n.txt) UN; DN: $(grep '^DN ' $C/$D/$1-n$n.txt | awk '{print $2}' | paste -sd' ' -)"; done | tee $C/$D/$1.txt; }
cr() { for i in "" quorum each-quorum; do m=$(mktemp); f=$C/$D/canary${i:+-$i}-$(date -u +%H%M%S).txt; ansible-playbook $I playbooks/canary-report.yml -e capture_tag=$G ${i:+-e canary_instance=$i} "$@" > $f 2>&1; r=$(find ../captures/$G -maxdepth 1 -name "canary${i:+-$i}-report-2*.txt" -newer $m | sort | tail -1); rm -f $m; echo "${i:-local-quorum}: $(pr $f | cut -d' ' -f2-) ${r:+$(grep -hE '^ *(totals|RESULT)' $r | paste -sd' ' -)}${r:-NO NEW REPORT}"; done; }
ci() { local d=$1 t m="A56: section $1"; shift; [ $d = final ] && m="A56: final"; for t in "$@"; do [ -d ../captures/$t ] || { echo "no captures for $t (skipped)"; continue; }; mkdir -p $C/$d/lab/$t && cp -r ../captures/$t/. $C/$d/lab/$t/ || { echo "CAPTURES NOT COPIED: $t: stop"; return 1; }; done; find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \; ; [ "$(du -sm $C | cut -f1)" -lt 300 ] && [ -z "$(find $C -size +50M)" ] || { echo "TOO LARGE: stop, do not commit"; du -sm $C; find $C -size +50M; return 1; }; git -C ../.. add $A && git -C ../.. add -f collect/answers/captures/q56-6926 && git -C ../.. commit -q -m "$m" && { git -C ../.. push -q || { git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash && git -C ../.. push -q; }; } && echo "PUSHED: $m"; lab; }
kl() { local f=$C/$1/host-kernel.txt s="$(cat $C/$1/00-start.txt 2>/dev/null)" e="$(date -u '+%F %T')" p=; [ -n "$s" ] || { echo "KERNEL LOG NOT SAVED (no $1/00-start.txt): stop"; return 1; }; journalctl _TRANSPORT=kernel --utc --since "$s UTC" --until "$e UTC" --no-pager > $f 2>&1; grep -qE 'insufficient permissions|not seeing messages' $f && p=sudo; [ -n "$p" ] && sudo journalctl _TRANSPORT=kernel --utc --since "$s UTC" --until "$e UTC" --no-pager > $f 2>&1; $p journalctl -u systemd-oomd --utc --since "$s UTC" --until "$e UTC" --no-pager >> $f 2>&1; if grep -qE 'Failed to parse|^sudo:|No journal files|insufficient permissions|not seeing messages' $f; then echo "KERNEL LOG NOT SAVED (see $f): stop"; return 1; else echo "kernel log $s to $e UTC: $(wc -l < $f) lines in $f"; fi; }
ck() { local f=../captures/$G/$1; echo "check: $(grep -E '^RESULT: [0-9]+ (passed|failure)' $f | head -1)"; echo "FAIL/UNEXPECTED/KNOWN lines: $(grep -cE '^(FAIL|UNEXPECTED|KNOWN)' $f)"; grep -E '^(FAIL|UNEXPECTED|KNOWN)' $f | head -40; echo "canary over the check: $(sed -n '/^== canary over the checks/,$p' $f | grep -E '^ *(totals|RESULT)' | paste -sd' ' -)"; }
mkdir -p $C; touch ../../$A; lab; ls -d $R/AGENTS.md $C
```

Expected: `lab 62e3b41`, then the paths of `AGENTS.md` and of the capture directory. The helpers are Q55's: `pr <file>`
prints `recap: <n> host line(s), failed=0, unreachable=0` (below, "`failed=0`" means this line) or `recap: … FAILED or
UNREACHABLE: <hosts>`; `pb <prefix>` prints `finished:`, `failed:` or `interrupted:` for each output file of a step
whose name starts with that prefix; `nt <node> <dse|cc5> <args>` runs `nodetool` on a node; `on <node> <command>` runs a
command on a node; **`oom` expected every time: exactly six lines `node N: kernel OOM kills 0`; anything else: stop and
report**; `views <name>` prints six lines `node N (<product>): <n> UN; DN: <addresses>`. `cr <options>` reports the
three canaries (expected unless a section says otherwise: in each line `write_failures=0, read_failures=0,
wrong_reads=0` and `cas_failures=0, cas_wrong=0` and `RESULT: GREEN`; `NO NEW REPORT`, `FAILED` or anything else: stop
and report). New: `ck <file>` prints the check's own `RESULT` line, the number of its `FAIL`, `UNEXPECTED` and `KNOWN`
lines and the first 40 of them, then the canary's report over the check (the playbook appends it after the line `==
canary over the checks (not judged)`, with a `RESULT` line of its own); `kl <dir>` saves the host's kernel log and
`systemd-oomd`'s log from the time in `<dir>/00-start.txt` to now, in UTC (`AGENTS.md`). `ci <section> [<capture tags>]`
commits as `A56: section <section>`, the captures included (`git add -f`); if the captures take 300 MB or more, or a
file is over 50 MB, it prints `TOO LARGE: stop, do not commit` and commits nothing (then stop and report with the lines
it printed). **Expected: `PUSHED: A56: section <section>`, then `lab 62e3b41`** (outside stop and report, a `no captures
for … (skipped)` line: stop and report). Write the section's part of the answer before running it. Each section sets
`D=<its directory>` in its first block; after a restart, set it again.

**Stop and report** means: run `oom $D`; if a request failed (a canary's or a check's) or a step stalled (the 20-minute
Ctrl-C below included), run `kl $D`; write the answer up to that step; run the section's `ci` line (after `TOO LARGE`,
do not run it again); then stop. Never destroy, restart, roll back or replace anything because of a stop, and never run
a check playbook (`m2-checks.yml`, `m3-checks.yml`, `m1-views-check.yml`) a second time. A check playbook that has not
returned after 20 minutes: press Ctrl-C once, then stop and report. What `m3-checks.yml` counts as its own outcomes
under contention ("unknown outcome", "SERIAL read timeouts", counter increments "unknown") are not failed requests: they
need no kernel log.

**The canaries in sections 2 to 4.** The checks load every coordinator, and these checks never ran with six coordinators
in two data centers on this lab. In the `cr` lines of those sections, and in the canary line `ck` prints (the default
canary over the check alone), `RESULT: GREEN` is expected; a `RESULT: RED:` whose only reasons are `write_failures`,
`read_failures`, `cas_failures` or `coordinator … was unavailable` is **(report and continue)**: paste the line, run `kl
$D` (it saves the host's kernel log since the section's start, as `AGENTS.md` asks on a failed request; expected `kernel
log … lines in …`, while `KERNEL LOG NOT SAVED`: stop and report) and go on. The same `kl $D` runs after any check that
printed `FAIL`, `UNEXPECTED` or `KNOWN` lines (a failed read or write among them is a failed request). `wrong_reads` or
`cas_wrong` above 0, `NO NEW REPORT`, `FAILED` or any other reason: stop and report.

### If your session stops (restart block)
New terminal, `bash`, repository root, the setup's second block, then:
```
git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash; git -C $R/docs/dse-to-cc5/lab fetch -q origin; git -C $R/docs/dse-to-cc5/lab checkout -q 62e3b41e1f8a40de60f102ad9da13e680cc35e22; lab; git -C ../.. status -sb | head -1; git -C ../.. status --short collect/answers; git -C ../.. log -3 --format='%cI %s' -- $A collect/answers/captures/q56-6926
```

Expected: `lab 62e3b41`, the branch line without `[ahead N]` (with it: `git -C ../.. push -q` once and the restart line
again; still ahead: stop and report). The newest `A56: section <section>` line is the last section committed: go on with
the next section, from its line "If the session stops".

---

### 1. The state, the canaries started
`D=1-start`. About 10 minutes. *If the session stops in this section:* start it again.

1. Memory, every node's view, the build of each HCD 2.0 node, `oom`. Expected: `MEMORY OK`, `containers: 0`; six lines
   `6 UN; DN: ` with nothing after `DN:`; three lines `node N:
   7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5` (N = 4, 5, 6); six `oom` lines.
   ```
   D=1-start; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt; views 01-views; for n in 4 5 6; do echo "node $n: $(on $n 'cat /opt/cc5/.cc5-tarball.sha256')"; done | tee $C/$D/01-builds.txt; oom $D
   ```
2. The canaries started (reset), two minutes, a mark for section 2. Expected: three `failed=0`, the `grep` lines
   `consistency LOCAL_QUORUM, table lab.canary, keys 500`, `consistency QUORUM, table paxos_serial.canary, keys 500`,
   `consistency EACH_QUORUM, table paxos_serial.canary, keys 500`, the `conditional updates` lines and three `RESULT:
   GREEN`; then three `cr` lines as the helpers say.
   ```
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/02-canary${i:+-$i}.txt 2>&1; pr $C/$D/02-canary${i:+-$i}.txt; grep -oE '"(consistency|conditional updates|RESULT)[^"]*"' $C/$D/02-canary${i:+-$i}.txt; done
   sleep 120; cr -e canary_mark=q56-m2
   ```

In the answer: the view lines, the build lines, the canary lines. Then: `ci 1-start $G`

### 2. M2 across data centers
`D=2-m2`. About 30 minutes. *If the session stops in this section:* `pb 2-m2/01` prints `finished:`, or prints `failed:`
and `grep -c '^FAIL  precondition' ../captures/q56-dc/m2-checks.txt` prints `0`: go on from step 2; `interrupted:`, or
`failed:` with another count or a `No such file` error: stop and report; otherwise from step 1.

1. Memory, then `m2-checks.yml` at the five levels. Expected: `MEMORY OK`, `containers: 0`; `failed=0`; the line
   `levels: multi-dc`; a `coordinators:` line with six nodes, `dse-node-1.lab` to `-3.lab` with `dc1 dse` and
   `dse-node-4.lab` to `-6.lab` with `dc2 hcd`; then from `ck`: `check: RESULT: <n> passed, 0 failure(s), 0 known
   issue(s)`, `FAIL/UNEXPECTED/KNOWN lines: 0`, and a canary line as "The canaries in sections 2 to 4" says. A line
   `FAIL  precondition: …` (nothing was written): stop and report. `recap: … FAILED or UNREACHABLE: tools-node-1.lab`
   with `FAIL`, `UNEXPECTED` or `KNOWN` lines (the check found a difference): **(report and continue)**: paste the count
   and the lines `ck` printed (at most 40; the capture file has them all), run `kl $D`, do not run the playbook again,
   and go on with step 2.
   ```
   D=2-m2; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt; ansible-playbook $I playbooks/m2-checks.yml -e capture_tag=$G -e m2_levels=multi-dc > $C/$D/01-m2.txt 2>&1; pr $C/$D/01-m2.txt; grep -E '^(levels|coordinators|FAIL  precondition)' ../captures/$G/m2-checks.txt; ck m2-checks.txt
   ```
2. The canaries since section 1, `oom`. Expected: three `cr` lines as "The canaries in sections 2 to 4" says; six `oom`
   lines.
   ```
   cr -e canary_since=q56-m2 -e canary_mark=q56-m3; oom $D
   ```

In the answer: the `levels` and `coordinators` lines, the lines `ck` printed, the canary lines. Then: `ci 2-m2 $G`

### 3. M3 across data centers
`D=3-m3`. About 15 minutes. *If the session stops in this section:* `pb 3-m3/01` prints `finished:`, or prints `failed:`
and `grep -c '^FAIL  precondition' ../captures/q56-dc/m3-checks.txt` prints `0`: go on from step 2; `interrupted:`, or
`failed:` with another count or a `No such file` error: stop and report; otherwise from step 1.

1. Memory, then `m3-checks.yml`. Expected: `MEMORY OK`, `containers: 0`; `failed=0`; from `ck`: `check: RESULT: <n>
   passed, 0 failure(s), 0 known issue(s)`, `FAIL/UNEXPECTED/KNOWN lines: 0`, and a canary line as "The canaries in
   sections 2 to 4" says; then the check's lines per coordinator (`applied …, unknown outcome …, SERIAL read timeouts …,
   errors 0`, `… increments acknowledged, … unknown, 0 errors`), which are counts, not failures. A line
   `FAIL  precondition: …`: stop and report. `recap: … FAILED or UNREACHABLE: tools-node-1.lab` with `FAIL`,
   `UNEXPECTED` or `KNOWN` lines: **(report and continue)** as in section 2.
   ```
   D=3-m3; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt; ansible-playbook $I playbooks/m3-checks.yml -e capture_tag=$G > $C/$D/01-m3.txt 2>&1; pr $C/$D/01-m3.txt; grep -E '^FAIL  precondition' ../captures/$G/m3-checks.txt; ck m3-checks.txt; grep -E '^  .*(applied|increments acknowledged)' ../captures/$G/m3-checks.txt
   ```
2. The canaries since section 2, `oom`. Expected: three `cr` lines as "The canaries in sections 2 to 4" says; six `oom`
   lines.
   ```
   cr -e canary_since=q56-m3 -e canary_mark=q56-views; oom $D
   ```

In the answer: the lines `ck` printed, the lines per coordinator, the canary lines. Then: `ci 3-m3 $G`

### 4. Views across data centers
`D=4-views`. About 10 minutes. *If the session stops in this section:* `pb 4-views/01` prints `finished:`, or prints
`failed:` and `grep -c '^RESULT:' ../captures/q56-dc/views-check.txt` prints `1`: go on from step 2; `interrupted:`, or
`failed:` with another count or a `No such file` error: stop and report; otherwise from step 1.

1. Memory, then `m1-views-check.yml` (one DSE coordinator and one HCD 2.0 coordinator; on this cluster they are in
   different data centers). Expected: `MEMORY OK`, `containers: 0`; `failed=0`; the `PASS` lines and a last line
   `RESULT: 0 failure(s)`. `recap: … FAILED or UNREACHABLE: …` with `FAIL` lines: **(report and continue)** as in
   section 2.
   ```
   D=4-views; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt; ansible-playbook $I playbooks/m1-views-check.yml -e capture_tag=$G > $C/$D/01-views.txt 2>&1; pr $C/$D/01-views.txt; grep -E '^(PASS|FAIL|RESULT)' ../captures/$G/views-check.txt
   ```
2. The canaries since section 3, `oom`. Expected: three `cr` lines as "The canaries in sections 2 to 4" says; six `oom`
   lines.
   ```
   cr -e canary_since=q56-views -e canary_mark=q56-end; oom $D
   ```

In the answer: the `PASS`, `FAIL` and `RESULT` lines, the canary lines. Then: `ci 4-views $G`

### 5. The canaries stopped; the end
`D=5-end`. About 10 minutes. *If the session stops in this section:* start it again.

1. Memory, `verify.yml`, the canaries stopped with their totals since section 1, every node's view, `oom`. Expected:
   `MEMORY OK`, `containers: 0`; `failed=0`; three `failed=0`; three lines `<canary>: totals: … RESULT: …` with
   `wrong_reads=0` and `cas_wrong=0`; `write_failures`, `read_failures`, `cas_failures` and `coordinator_unavailable`
   each no higher than the sum of that counter in the `cr` lines of sections 2 to 4 of the same canary (all `0` when
   those lines were all `RESULT: GREEN`); `RESULT: GREEN`, or `RESULT: RED:` whose reasons are only those counters
   within that bound; six lines `6 UN; DN: ` with nothing after `DN:`; six `oom` lines.
   ```
   D=5-end; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt; ansible-playbook $I playbooks/verify.yml > $C/$D/01-verify.txt 2>&1; pr $C/$D/01-verify.txt
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-stop.yml ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/01-canary-stop${i:+-$i}.txt 2>&1; pr $C/$D/01-canary-stop${i:+-$i}.txt; echo "${i:-local-quorum}: $(grep -hE '^ *(totals|RESULT)' ../captures/$G/canary${i:+-$i}-report-final.txt | paste -sd' ' -)"; done; views 01-views; oom $D
   ```
2. Set the Completeness row of the answer's header, then search the answer file for `{`, `}`, `;` at line ends, `public
   `, `private `, `return `, `import `, `new ` (`AGENTS.md`); a hit in a pasted output is fine; one in your own
   sentences means code: rewrite it. Leave the cluster as it is (as at the start, the canaries stopped) and write that
   at the end of the answer. Then (expected: `PUSHED: A56: final`, then `lab 62e3b41`):
   ```
   ci final $G
   ```
