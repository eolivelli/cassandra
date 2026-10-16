# Q58 — The cross-DC handshake, a failed forwarded write, internode TLS `all` across data centers (DSE 6.9.26)

**Status: READY (2026-10-15).** Run it after A57 and its post-review (both committed): Q58 destroys the cluster A57
left.

Q58 is a checklist: run the steps in order, copying each command block whole. **If anything differs from the expected
result, stop and report; do not recover or improvise.** The only exceptions are the results marked **(report and
continue)**: write down what you saw and go on. It builds a new HCD 2.0 tarball, then two clusters (section 3 destroys
the first), upgrades them, and at the end drops the compatibility flag of the second one. About 6 hours for sections 0
to 7; it can run over several sessions.

**What it is for.** The rest of stage 14's gate (several data centers):

* **The new build** (section 0): HCD 2.0 from `dse-to-cc5-integration` at `d603c5fca24`, which has the fix of
  2026-10-15 (every pre-4.0 message param read within its declared length: DSE pads its `FWD_TO`, and an upgraded
  forwarder used to drop the `CAL_BAC` param after it). Its only code change since Q55's build (`fa15ef2ba82`) is that
  fix, in one file; the rest are tests and documents.
* **The handshake across data centers, captured** (section 1): a cluster without internode TLS and with
  `internode_compression: dc`. The capture runs on `dse-node-1`, `dse-node-4`, `dse-node-5` and `dse-node-6` from
  before `dse-node-5` is upgraded, so the connections the upgraded node opens and the ones the DSE nodes open to it, in
  both directions across data centers and within `dc2`, open under capture (A57 section 1 started its capture after the
  upgrades and saw none open; A51 captured inside `dc2` only). Expected: HCD 2.0's pre-4.0 first message with the
  compression bit set across data centers and clear within one, as its code says; DSE's plain pre-4.0 words with the
  bit set across data centers, expected by the 3.0 header layout (bit 2 is its compression flag) and to be seen (A51's
  DSE words, all within one data center, have it clear); DSE's own first message (`0x0600ff…`) recorded with no
  expectation on the bit. *(Erratum at review, 2026-10-16: the plain DSE word was not to be expected on a first
  contact: DSE 6.9.26 completes its flagged handshake on the same socket (A34, Q34.07), so it opens every connection to
  an upgraded node with `0x0600ff…`; A58 saw only those, with the compression bit set across data centers. See
  `collect/REVIEW-ROUND3.md`, A58.)*
* **A DSE coordinator's write failing behind an HCD 2.0 forwarder** (sections 1 and 2; owed with the next build since
  the fix of 2026-10-15): `dse-node-6` alone refuses mutations above 1024 KiB (`LAB_MAX_MUTATION_NODE`, DSE's
  `max_mutation_size_in_kb`, then HCD 2.0's `max_mutation_size`); every other node keeps the default, 16 MiB. The lab's
  `fwd-failure-check.yml` writes values of 1536 KiB at `ALL` through each DSE coordinator of `dc1`; each write is sent
  to one replica of `dc2`, the forwarder, which forwards it to the others there, and `dse-node-6` refuses it, as the
  forwarder or as a target. Its failure answer reaches the DSE coordinator only if the message it got asks for one
  (DSE's `CAL_BAC`), and then the coordinator fails the write at once (`WriteFailure`) instead of timing out after 2 s
  (`WriteTimeout`). Section 1 runs it with every node on DSE (the comparison), section 2 with `dc2` on HCD 2.0 (the
  check).
* **Internode TLS `all` across data centers** (sections 3 to 7; decision 3bn: the gate waits for it), with DSE's
  `enable_legacy_ssl_storage_port: true` and HCD 2.0's `legacy_ssl_storage_port_enabled: false`: Q57's sections 2, 3,
  4, 6 and 7 with `all`: `dc2` upgraded, then `dc1` partly (the second data center's upgrade under TLS), the last node
  with DSE's legacy TLS port on, and the flag drop, with the TLS evidence after each phase, the forwarding check after
  each upgrade phase, after the flag drop each node's outbound connections from its log (with `all`, every one
  encrypted, the node's connection to itself too), and before Q58 ends each node's connection lines from its logs.

Expected throughout: no wrong read and no wrong CAS result in the three canaries; only the nodes switched or restarted
on purpose may be unavailable (each step names them).

**Not in Q58:** M2 and M3 (A57 ran them with a data center running both products under TLS), rollbacks (T0 to T3, the
restart gate), the seeds test, `prefer_local`, `Ec2MultiRegionSnitch`, scale, DSE 6.8, the held hints per DSE node.

**Build and lab.** A new build in section 0, from `dse-to-cc5-integration` at commit
`d603c5fca245c6f0ddb3a85e0b0bbc6fdbb122eb`; Q55's tarball is kept under another name. Lab commit `174b2c9`: it adds
`fwd-failure-check.yml` and the `LAB_MAX_MUTATION_NODE` setting, the compression bit and `--dc` in
`pcap_handshakes.py`, `conn_summary.py` (the connection lines of a log counted by kind), and in
`internode-tls-check.yml` the node's connections to itself counted apart from its outbound list (A57 follow-up 1). The
submodule pointer of the branch is at that commit; the setup also checks it out by hand. **Never run `git submodule
update` after the setup's first block.** Every `pull` below runs with `-c submodule.recurse=false`. If `git status`
shows `docs/dse-to-cc5/lab` as modified, never add or commit it.

**Answer** in `collect/answers/A58-handshake-failed-write-tls-all-6926.md`, header from `collect/ANSWER-TEMPLATE.md`
(questionnaire `Q58-handshake-failed-write-tls-all-6926.md`; DSE version `6.9.26` with its tag and DSE commit; secondary
version: HCD 2.0 at `d603c5fca24`, section 0's build; comparison baseline n/a (lab run); Completeness: the sections
answered), then one section per section of Q58. For every step: its number, the UTC time (`date -u`, at the step's
start: A57 did not record them) and "as expected" or what differed. Every command writes its output into the capture
directory; a summary in the answer never replaces the file. No passwords in committed files, and no packet capture
(`.pcap`) and no whole `system.log` either: they stay in the lab's `captures/` until A58 is reviewed. Facts only, no DSE
code. Command lines may be longer than the text: copy them whole.

### Host memory (`AGENTS.md`, "The lab host")
Run no other heavy workload on the host (no browser with many tabs, IDE, build, container or VM; no test run that starts
JVMs or containers, A57 follow-up 3). The seven VMs take 13312 MB. `mem <dir> <minimum>` saves `free -m` and the number
of running Docker and Podman containers (in `<dir>/host-free.txt`), prints them, then `MEMORY OK` or `MEMORY LOW: stop`,
then `containers: 0` or `CONTAINERS RUNNING: stop`. The minimum is `17408` before the VMs are created and `2048` while
they run. On a `stop`: close other workloads, run the same `mem` line once more; still a `stop`: stop and report. The
build of section 0 runs with no VM up.

### Setup
Once, from the repository root. Expected last line: `174b2c9`. Otherwise stop and report.
```
git fetch && git checkout dse-to-cc5 && git -c submodule.recurse=false pull && git submodule update --init docs/dse-to-cc5/lab && git -C docs/dse-to-cc5/lab fetch -q origin && git -C docs/dse-to-cc5/lab checkout -q 174b2c9f46a26237cd1ba3e57ce8a08ecd203140 && git -C docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```

In every terminal you use, from the repository root, type `bash` and Enter first, then paste this block. **`T=none` in
its first line** is the internode TLS setting of the cluster: `none` for sections 0 to 2, **`all` from section 3 on**
(section 3 says when to open a new terminal with it). The second line derives from it DSE's legacy TLS port (unset
without TLS, `true` with it) and the node with the small maximum mutation size (`dse-node-6.lab` without TLS, none with
it). The internode compression is `dc` in both clusters.
```
T=none; cd docs/dse-to-cc5/lab/ansible
L=true M=; [ $T = none ] && L= M=dse-node-6.lab
export DSE_VERSION=6.9.26 LAB_TOPOLOGY=two-dc LAB_MEM=2048 TOOLS_MEM=1024 LAB_OFFHEAP_RESERVE_MB=1280 LAB_INTERNODE_COMPRESSION=dc LAB_CANARY_CONSISTENCY=LOCAL_QUORUM LAB_CANARY_LWT_KEYS=50 ANSIBLE_TIMEOUT=60 LAB_INTERNODE_ENCRYPTION=$T LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=$L LAB_MAX_MUTATION_NODE=$M
unset LAB_NODES LAB_CPUS LAB_BOX LAB_SUBNET LAB_PREFIX LAB_LIBVIRT_URI LAB_CANARY_TABLE CC5_NODES CC5_TARBALL CC5_VERSION REF_ENABLED TOOLS_ENABLED TOOLS_NODES TOOLS_CPUS LAB_CANARY_LOCAL_DC LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED LAB_MAX_MUTATION_KIB
I="-i inventories/vagrant/hosts.yml"; R=$(cd ../../../.. && pwd); C=$R/docs/dse-to-cc5/collect/answers/captures/q58-6926; K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519; G=q58-$T; A=collect/answers/A58-handshake-failed-write-tls-all-6926.md
DCS="--dc dc1=192.168.57.11,192.168.57.12,192.168.57.13 --dc dc2=192.168.57.14,192.168.57.15,192.168.57.16"
on() { local node=$1; shift; ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "$@"; }
nt() { local node=$1 prod=$2; shift 2; timeout 120 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "sudo /opt/$prod/bin/nodetool $*"; }
pr() { grep -E '^[A-Za-z0-9.-]+ +: ok=' "$1" | awk '{h++} /(failed|unreachable)=[1-9]/ {b = b " " $1} END {print "recap: " h " host line(s), " (b ? "FAILED or UNREACHABLE:" b : "failed=0, unreachable=0")}'; }
pb() { for f in $C/$1*.txt; do [ -e "$f" ] || continue; if ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $f"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $f"; else echo "finished: $f"; fi; done; }
mem() { local f=$C/$1/${3:-host-free}.txt d p; mkdir -p $C/$1; d=$(docker ps -q 2>/dev/null) && d="$(printf '%s' "$d" | grep -c .) (docker ps)" || d="$(pgrep -c '^(containerd-shim|docker-proxy)') (docker processes)"; p=$(podman ps -q 2>/dev/null) && p="$(printf '%s' "$p" | grep -c .) (podman ps)" || p="$(pgrep -c '^conmon$') (podman processes)"; { free -m; echo "containers: $d, $p"; } > $f; cat $f; awk -v min=$2 '/^Mem:/ {a=$7} END {print ((a >= min) ? "MEMORY OK" : "MEMORY LOW: stop")}' $f; grep -qE '^containers: 0 \([a-z ]+\), 0 \([a-z ]+\)$' $f && echo "containers: 0" || echo "CONTAINERS RUNNING: stop"; }
oom() { mkdir -p $C/$1; for n in 1 2 3 4 5 6; do c=$(on $n 'grep "^oom_kill " /proc/vmstat | cut -d" " -f2'); echo "node $n: kernel OOM kills ${c:-? (ssh failed)}"; [ "${c:-0}" = 0 ] || on $n 'sudo dmesg -T | grep -i "killed process"'; done | tee $C/$1/oom.txt; }
lab() { [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 174b2c9 ] && echo "lab 174b2c9" || echo "LAB NOT AT 174b2c9: stop"; }
views() { for n in 1 2 3 4 5 6; do p=$(on $n 'systemctl is-active --quiet cc5 && echo cc5 || echo dse'); nt $n $p status > $C/$D/$1-n$n.txt 2>&1; echo "node $n ($p): $(grep -c '^UN ' $C/$D/$1-n$n.txt) UN; DN: $(grep '^DN ' $C/$D/$1-n$n.txt | awk '{print $2}' | paste -sd' ' -)"; done | tee $C/$D/$1.txt; }
cr() { for i in "" quorum each-quorum; do m=$(mktemp); f=$C/$D/canary${i:+-$i}-$(date -u +%H%M%S).txt; ansible-playbook $I playbooks/canary-report.yml -e capture_tag=$G ${i:+-e canary_instance=$i} "$@" > $f 2>&1; r=$(find ../captures/$G -maxdepth 1 -name "canary${i:+-$i}-report-2*.txt" -newer $m | sort | tail -1); rm -f $m; echo "${i:-local-quorum}: $(pr $f | cut -d' ' -f2-) ${r:+$(grep -hE '^ *(totals|RESULT)' $r | paste -sd' ' -)}${r:-NO NEW REPORT}"; done; }
ci() { local d=$1 t m="A58: section $1"; shift; [ $d = final ] && m="A58: final"; for t in "$@"; do [ -d ../captures/$t ] || { echo "no captures for $t (skipped)"; continue; }; mkdir -p $C/$d/lab/$t && cp -r ../captures/$t/. $C/$d/lab/$t/ || { echo "CAPTURES NOT COPIED: $t: stop"; return 1; }; done; find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \; ; [ "$(du -sm $C | cut -f1)" -lt 300 ] && [ -z "$(find $C -size +50M)" ] || { echo "TOO LARGE: stop, do not commit"; du -sm $C; find $C -size +50M; return 1; }; git -C ../.. add $A && git -C ../.. add -f collect/answers/captures/q58-6926 && git -C ../.. commit -q -m "$m" && { git -C ../.. push -q || { git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash && git -C ../.. push -q; }; } && echo "PUSHED: $m"; lab; }
kl() { local f=$C/$1/host-kernel.txt s="$(cat $C/$1/00-start.txt 2>/dev/null)" e="$(date -u '+%F %T')" p=; [ -n "$s" ] || { echo "KERNEL LOG NOT SAVED (no $1/00-start.txt): stop"; return 1; }; journalctl _TRANSPORT=kernel --utc --since "$s UTC" --until "$e UTC" --no-pager > $f 2>&1; grep -qE 'insufficient permissions|not seeing messages' $f && p=sudo; [ -n "$p" ] && sudo journalctl _TRANSPORT=kernel --utc --since "$s UTC" --until "$e UTC" --no-pager > $f 2>&1; $p journalctl -u systemd-oomd --utc --since "$s UTC" --until "$e UTC" --no-pager >> $f 2>&1; if grep -qE 'Failed to parse|^sudo:|No journal files|insufficient permissions|not seeing messages' $f; then echo "KERNEL LOG NOT SAVED (see $f): stop"; return 1; else echo "kernel log $s to $e UTC: $(wc -l < $f) lines in $f"; fi; }
ck() { local f=../captures/$G/$1; echo "check: $(grep -E '^RESULT: [0-9]+ (passed|failure)' $f | head -1)"; echo "FAIL/UNEXPECTED/KNOWN lines: $(grep -cE '^(FAIL|UNEXPECTED|KNOWN)' $f)"; grep -E '^(FAIL|UNEXPECTED|KNOWN)' $f | head -40; echo "canary over the check: $(sed -n '/^== canary over the checks/,$p' $f | grep -E '^ *(totals|RESULT)' | paste -sd' ' -)"; }
fc() { local f=../captures/$G/fwd-failure-$1.txt r=../captures/$G/fwd-failure-$1-replica.txt; ck fwd-failure-$1.txt; grep -hE '^(replica refusing|== answers)' $f; grep -hE '^(maximum|from |values|== log lines|== system.log was)' $r; }
mkdir -p $C; touch ../../$A; lab; echo "settings: internode_encryption $T, internode_compression dc, enable_legacy_ssl_storage_port ${L:-unset}, small maximum mutation size on ${M:-no node}"; ls -d $R/AGENTS.md $C
```

Expected: `lab 174b2c9`, `settings: internode_encryption none, internode_compression dc, enable_legacy_ssl_storage_port
unset, small maximum mutation size on dse-node-6.lab` (with `T=all`: `all, internode_compression dc,
enable_legacy_ssl_storage_port true, small maximum mutation size on no node`), then the paths of `AGENTS.md` and of the
capture directory. Nodes as in Q57: `dse-node-1..3` in `dc1` (192.168.57.11 to .13), `dse-node-4..6` in `dc2` (.14 to
.16); in each data center the first two nodes in `rack1`, the third in `rack2`; seeds `dse-node-1` and `dse-node-4`. The
helpers are Q57's: `pr <file>` prints `recap: <n> host line(s), failed=0, unreachable=0` (below, "`failed=0`" means this
line) or `recap: … FAILED or UNREACHABLE: <hosts>`; `pb <prefix>` prints `finished:`, `failed:` or `interrupted:` for
each output file of a step whose name starts with that prefix; `nt <node> <dse|cc5> <args>` runs `nodetool` on a node;
`on <node> <command>` runs a command on a node; **`oom` expected every time: exactly six lines `node N: kernel OOM kills
0`; anything else: stop and report**; `views <name>` prints six lines `node N (<product>): <n> UN; DN: <addresses>`. `cr
<options>` reports the three canaries (the default one at `LOCAL_QUORUM`, the instances `quorum` and `each-quorum`;
expected unless a step says otherwise: in each line `write_failures=0, read_failures=0, wrong_reads=0` and
`cas_failures=0, cas_wrong=0` and `RESULT: GREEN`; `NO NEW REPORT`, `FAILED` or anything else: stop and report). `ck
<file>` prints a check's own `RESULT` line, the number of its `FAIL`, `UNEXPECTED` and `KNOWN` lines and the first 40
of them, then the canary's report over the check; `fc <label>` does the same for `fwd-failure-<label>.txt`, then prints
its `replica refusing` and `== answers` lines and, from `fwd-failure-<label>-replica.txt`, the replica's maximum, the
bytes it received per sender and its log count; `kl <dir>` saves the host's kernel log and `systemd-oomd`'s log from
the time in `<dir>/00-start.txt` to now, in UTC (`AGENTS.md`). `ci <section> [<capture tags>]` commits as `A58: section
<section>`, the captures included (`git add -f`); if the captures take 300 MB or more, or a file is over 50 MB, it
prints `TOO LARGE: stop, do not commit` and commits nothing (then stop and report with the lines it printed).
**Expected: `PUSHED: A58: section <section>`, then `lab 174b2c9`** (outside stop and report, a `no captures for …
(skipped)` line: stop and report). Write the section's part of the answer before running it. Each section sets
`D=<its directory>` and saves its start time in its first block; after a restart, set `D=` again.

**Stop and report** means: run `oom $D`; if a request failed (a canary's or a check's) or a step stalled (the 20-minute
Ctrl-C below included), run `kl $D`; write the answer up to that step; run the section's `ci` line (after `TOO LARGE`,
do not run it again); then stop. Never destroy, restart, upgrade or replace anything because of a stop, and never run a
playbook that changes the cluster (`upgrade-cluster.yml`, `drop-compat.yml`) or a check playbook
(`fwd-failure-check.yml`) a second time, except as a section's "If the session stops" says. A check playbook that has
not returned after 20 minutes: press Ctrl-C once, then stop and report.

**The canaries at an upgrade or a restart** (sections 1, 2, 4, 5, 6 and 7). A drained node can let a request already
sent to it time out through another coordinator (A55), and an `EACH_QUORUM` coordinator in the other data center waits
for it too. So in the `cr` lines of those sections, and in the final totals, `write_failures`, `read_failures` and
`cas_failures` above 0 in the instances `quorum` and `each-quorum` are **(report and continue)**: paste the line, run
`kl $D` (expected `kernel log … lines in …`; `KERNEL LOG NOT SAVED`: stop and report) and go on. `wrong_reads` or
`cas_wrong` above 0, or a failure in the default canary (`local-quorum`; the playbooks' gates read it and refuse): stop
and report. The writes of `fwd-failure-check.yml` fail on purpose; the canaries do not see them.

### If your session stops (restart block)
New terminal, `bash`, repository root, the setup's second block with the `T=` of the section you were in, then:
```
git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash; git -C $R/docs/dse-to-cc5/lab fetch -q origin; git -C $R/docs/dse-to-cc5/lab checkout -q 174b2c9f46a26237cd1ba3e57ce8a08ecd203140; lab; git -C ../.. status -sb | head -1; git -C ../.. status --short collect/answers; git -C ../.. log -3 --format='%cI %s' -- $A collect/answers/captures/q58-6926
```

Expected: `lab 174b2c9`, the branch line without `[ahead N]` (with it: `git -C ../.. push -q` once and the restart line
again; still ahead: stop and report). The newest `A58: section <section>` line is the last section committed: go on with
the next section, from its line "If the session stops". The VMs, the canaries and a running packet capture keep running
meanwhile.

---

### 0. The old cluster destroyed; the build (no VMs)
`D=0-build`. About 30 minutes. *If the session stops in this section:* start it again from step 1 (step 5 is skipped
when its tarball is already in place: see there).

1. A57's post-review is committed, then the cluster A57 left is destroyed (its captures are committed; the lab's
   `captures/q57-*` stay on disk), then memory. Expected: a line starting with `c58987a32b` and ending with `A57:
   section post-review`; `Lab destroyed.`; `0`; `MEMORY OK` with 17408 and `containers: 0`.
   ```
   D=0-build; mkdir -p $C/$D; date -u '+%F %T' | tee $C/$D/00-start.txt; git -C $R log --oneline -1 --grep '^A57: section post-review' | tee $C/$D/01-a57.txt; ../test-env/scripts/destroy.sh 2>&1 | tail -1; virsh -c qemu:///system list --all --name | grep -c '^dselab_'; mem $D 17408
   ```
2. Q55's tarball, kept under another name. Expected: the line
   `7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5  artifacts/cc5-q55-fa15ef2ba82.tar.gz`. Otherwise:
   stop and report.
   ```
   [ -f artifacts/cc5-q55-fa15ef2ba82.tar.gz ] || cp artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz artifacts/cc5-q55-fa15ef2ba82.tar.gz; sha256sum artifacts/cc5-q55-fa15ef2ba82.tar.gz | tee $C/$D/02-q55-sha256.txt
   ```
3. A clean source tree at `d603c5fca24`, in its own directory, and its code changes since Q55's build. Expected: the
   last line of `worktree add` (`HEAD is now at d603c5fca… Merge dse-to-cc5 into dse-to-cc5-integration (A57
   post-review: …`); `fix: yes`; then exactly the line `72	3	src/java/org/apache/cassandra/net/Message.java` (two
   numbers and the path, tab-separated) and the line ` 1 file changed, 72 insertions(+), 3 deletions(-)`; then a last
   line starting with `d603c5fca245c6f0ddb3a85e0b0bbc6fdbb122eb 2026-10-15T20:32:15+02:00`. Another file, other
   numbers, `fix: NO` or another commit: stop and report.
   ```
   git -C $R fetch -q https://github.com/eolivelli/cassandra.git dse-to-cc5-integration; git -C $R worktree remove --force $HOME/hcd-q58-build 2>/dev/null; git -C $R worktree prune; git -C $R worktree add --detach $HOME/hcd-q58-build d603c5fca245c6f0ddb3a85e0b0bbc6fdbb122eb 2>&1 | tail -1
   git -C $HOME/hcd-q58-build merge-base --is-ancestor c90ed8ac96f HEAD && echo "fix: yes" || echo "fix: NO"; git -C $HOME/hcd-q58-build diff --numstat fa15ef2ba82 HEAD -- src build.xml conf bin tools pylib redhat debian | tee $C/$D/03-changes.txt; git -C $HOME/hcd-q58-build diff --stat fa15ef2ba82 HEAD -- src build.xml conf bin tools pylib redhat debian | tail -1 | tee -a $C/$D/03-changes.txt; git -C $HOME/hcd-q58-build log -1 --format='%H %cI %s' | tee $C/$D/03-commit.txt
   ```
4. The JDK 17 you used in Q55 (A55, section 1 step 5, names its directory), in place of `<jdk17>` (no quotes).
   Expected: a line containing `"17.`.
   ```
   J=<jdk17>; "$J/bin/java" -version 2>&1 | head -1 | tee $C/$D/04-jdk.txt
   ```
5. Build (Q55's took a few minutes), then the tarball the lab takes, at the name the lab reads by default. Expected: the
   three lines printed include `BUILD SUCCESSFUL` and a `Total time:` line; then the two `-bin.tar.gz` files; `1`; a
   sha256 line for `artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz` that is **not** `7e42a50f…`. Anything else: stop and
   report, with the last 200 lines of `$HOME/q58-ant.txt` in the answer. (After a restart: if `05-sha256.txt` exists and
   its checksum is not `7e42a50f…`, skip this step.)
   ```
   ( cd $HOME/hcd-q58-build && JAVA_HOME=$J ant realclean && JAVA_HOME=$J ant -Dno-checkstyle=true -Drat.skip=true artifacts ) > $HOME/q58-ant.txt 2>&1; tail -40 $HOME/q58-ant.txt > $C/$D/05-ant.txt; tail -3 $C/$D/05-ant.txt
   ls $HOME/hcd-q58-build/build/*-bin.tar.gz | tee $C/$D/05-tarball.txt; cp $HOME/hcd-q58-build/build/dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz && tar tzf artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | grep -c 'tools/bin/dsepreflight$'
   sha256sum artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | tee $C/$D/05-sha256.txt
   ```
6. After the build: memory. Expected: `MEMORY OK` with 17408 and `containers: 0`.
   ```
   mem $D 17408 06-host-free
   ```

In the answer: the lines printed, the checksums, the changed path, the commit, the build lines. Then: `ci 0-build`

### 1. Without TLS, `internode_compression: dc`: the comparison on DSE, then the handshakes of `dse-node-5` captured
`D=none-1-hs`, capture tags `$G` and `$G-hs` (`T=none`). About 80 minutes. **This cluster is for sections 1 and 2
only: no repair and no preflight, and section 3 destroys it.** *If the session stops in this section,* in this order
(a `failed:` line: stop and report, except where a case below says otherwise):
* `pb none-1-hs/08-capture-stop` prints `finished:`: go on from step 8's second line (it writes its files again), then
  step 9.
* `pb none-1-hs/07-upgrade-rerun` prints `finished:`: run step 7's `grep` line with `07-upgrade-rerun.txt` in place of
  `07-upgrade.txt` (a gate file missing for the node: stop and report), then go on from step 8; it prints
  `interrupted:`: stop and report.
* `pb none-1-hs/07-upgrade` prints only `interrupted:` lines: run once `cr -e canary_since=q58-$T-hs -e
  canary_mark=q58-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  `dse-node-5`, and with the exception of "The canaries at an upgrade or a restart"), then `ansible-playbook $I
  playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order": ["dse-node-5.lab"]}' -e lab_canary_since=q58-$T-rerun -e
  capture_tag=$G > $C/$D/07-upgrade-rerun.txt 2>&1; pr $C/$D/07-upgrade-rerun.txt` (a node already on HCD 2.0 is
  skipped; expected `failed=0`; its preflight refusing, or a second interruption: stop and report), then the case above.
  The capture keeps running meanwhile.
* `pb none-1-hs/07-upgrade` prints `finished:`: go on from step 7's `grep` line, then step 8.
* `pb none-1-hs/06-capture-start` prints `finished:`: go on from step 7.
* `pb none-1-hs/05-fwdfail` prints `finished:`, or prints `failed:` while `grep -c '^RESULT: [0-9]'
  ../captures/$G/fwd-failure-dse-forwarders.txt` prints `1` and `grep -c '^FAIL  precondition'
  ../captures/$G/fwd-failure-dse-forwarders.txt` prints `0`: go on from step 5's second line, then step 6; it prints
  `interrupted:`: wait one minute, then run step 5 once more (a new run takes new row ids; rows of the interrupted run
  may stay in `lab.scratch`, which `verify.yml` does not count), then step 6.
* `pb none-1-hs/04-canary` prints three `finished:` lines: go on from step 4's `sleep 120` line.
* `pb none-1-hs/03-verify` prints `finished:`: go on from step 4.
* `pb none-1-hs/03-paxos-schema` prints `finished:`: go on from step 3's `m1-prepare.yml` line.
* `pb none-1-hs/03-dataset` prints `finished:`: go on from step 3's `paxos-rounds.yml` line.
* `pb none-1-hs/01-e2e` prints `finished:` (no `03-` file yet): go on from step 2.
* otherwise: start from step 1 (it destroys the VMs first).

1. Memory, then the VMs (`<path>`: the directory of your DSE 6.9.26 tarball, as in Q57). Expected: `Lab destroyed.`;
   `MEMORY OK` with 17408 and `containers: 0`; then from the second block: `recap: … failed=0, unreachable=0`, the count
   of `SUCCESS — DSE 6.9.26 deployed.` `1`, the count of `topology two-dc` `1`, and the line `Internode encryption: <T>;
   enable_legacy_ssl_storage_port: <legacy>` with the values of the setup's `settings:` line (`none` and `unset` here;
   `all` and `true` in section 3).
   ```
   D=none-1-hs; ../test-env/scripts/destroy.sh 2>&1 | tail -1; mem $D 17408; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
   ```
   DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz ../test-env/scripts/e2e.sh > $C/$D/01-e2e.txt 2>&1; pr $C/$D/01-e2e.txt; grep -c 'SUCCESS — DSE 6.9.26 deployed.' $C/$D/01-e2e.txt; grep -c 'topology two-dc' $C/$D/01-e2e.txt; grep -m1 '^Internode encryption' $C/$D/01-e2e.txt
   ```
2. The cluster is up, nothing was killed, nothing between the nodes is encrypted, the compression is `dc`, and
   `dse-node-6` alone has a maximum mutation size. Expected: six lines `6 UN; DN: ` with nothing after `DN:`; node 1's
   `status` with `Datacenter: dc1` (.11 and .12 in `rack1`, .13 in `rack2`) and `Datacenter: dc2` (.14 and .15 in
   `rack1`, .16 in `rack2`); the six `oom` lines; `MEMORY OK` with 2048; then two lines `node N:` (N = 1, 4) each with
   `internode_compression: dc` and `internode_encryption: none` (or no `internode_encryption` at all: DSE's default is
   `none`); then six lines `node N:`, nothing after the colon for nodes 1 to 5, `max_mutation_size_in_kb: 1024` for
   node 6.
   ```
   views 02-views; cat $C/$D/02-views-n1.txt; oom $D; mem $D/vms 2048
   for n in 1 4; do echo "node $n: $(on $n "sudo grep -E '^internode_compression:|^ *internode_encryption:' /opt/dse/resources/cassandra/conf/cassandra.yaml" | paste -sd' ' -)"; done | tee $C/$D/02-internode.txt
   for n in 1 2 3 4 5 6; do echo "node $n: $(on $n "sudo grep -E '^max_mutation_size' /opt/dse/resources/cassandra/conf/cassandra.yaml")"; done | tee $C/$D/02-max-mutation.txt
   ```
3. The data set, the Paxos keyspaces (the two canaries at `QUORUM` and `EACH_QUORUM` write `paxos_serial.canary`),
   NodeSync off, the counts. Expected: `failed=0` in the four recaps; `PASS  keyspace paxos_local replication ({'class':
   'org.apache.cassandra.locator.NetworkTopologyStrategy', 'dc1': '3', 'dc2': '3'})`, the same for `paxos_serial`, and
   `RESULT: 2 passed, 0 failure(s), 0 known issue(s)`; then 24 count lines, each of the eight tables three times
   (`LOCAL_QUORUM through 192.168.57.11`, `LOCAL_QUORUM through 192.168.57.14`, and at `ALL` without a suffix), the same
   number in the three lines of a table: `lab.types_all` 300, `lab.wide` and `lab.wide_by_v` 5000, `lab.ttl_tomb` 147,
   `lab.lwt`, `lab.batched_a`, `lab.batched_b` and `lab.counters` 100.
   ```
   ansible-playbook $I playbooks/dataset.yml > $C/$D/03-dataset.txt 2>&1; pr $C/$D/03-dataset.txt
   ansible-playbook $I playbooks/paxos-rounds.yml -e paxos_step=schema -e paxos_target=dse-node-5.lab -e capture_tag=$G > $C/$D/03-paxos-schema.txt 2>&1; pr $C/$D/03-paxos-schema.txt; grep -E '^(PASS|FAIL|RESULT)' ../captures/$G/paxos-schema.txt
   ansible-playbook $I playbooks/m1-prepare.yml > $C/$D/03-m1-prepare.txt 2>&1; pr $C/$D/03-m1-prepare.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL > $C/$D/03-verify.txt 2>&1; pr $C/$D/03-verify.txt; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/$D/03-verify.txt
   ```
4. The three canaries (`LOCAL_QUORUM` with conditional updates at `LOCAL_SERIAL` in `lab.canary`; `QUORUM` and
   `EACH_QUORUM` with conditional updates at `SERIAL` in `paxos_serial.canary`), two minutes, a mark. Expected: three
   `failed=0`; the `grep` prints `consistency LOCAL_QUORUM, table lab.canary, keys 500`, `consistency QUORUM, table
   paxos_serial.canary, keys 500`, `consistency EACH_QUORUM, table paxos_serial.canary, keys 500`, the three
   `conditional updates` lines (serial consistency `LOCAL_SERIAL`, `SERIAL`, `SERIAL`) and three `RESULT: GREEN`; then
   three `cr` lines as the setup says.
   ```
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/04-canary${i:+-$i}.txt 2>&1; pr $C/$D/04-canary${i:+-$i}.txt; grep -oE '"(consistency|conditional updates|RESULT)[^"]*"' $C/$D/04-canary${i:+-$i}.txt; done
   sleep 120; cr -e canary_mark=q58-$T-up
   ```
5. **The comparison: the failed write with every node on DSE.** Through `dse-node-1`, `-2` and `-3`, four writes each
   at `ALL` of a value of 1536 KiB, which `dse-node-6` (DSE, maximum 1024 KiB) refuses, whether it is the forwarder of
   `dc2` or a target there; then the rows deleted. Then the canaries, a mark for step 7. About 3 minutes. Expected: the
   recap line; `0` (no `Nothing was written`: the playbook checked the replica's maximum and wrote); no `FAIL
   precondition` line; then from `fc` one `check: RESULT: …` line, the lines `replica refusing the value:
   dse-node-6.lab(dse) (192.168.57.16) dc2 4.0.0.6926; writes at ALL through dse-node-1.lab dse-node-2.lab
   dse-node-3.lab; 4 per coordinator, values of 1536 KiB; write timeout 2000 ms`, `== answers: 12 write(s), …` and,
   from the replica's file, `maximum mutation size: 1024 (1024 KiB); value written: 1536 KiB`, the bytes per sender and
   the log count; then 12 `WRITE` lines. **The rest is (report and continue)**, whatever it is, a `failed=1` and `FAIL`
   lines included: this is DSE's own behaviour, the comparison for section 2 (by the Apache 3.x lineage, and as A39 saw
   a DSE coordinator answer `WriteFailure` at `ALL` when an HCD 2.0 replica failed, each write is expected to be a
   `WriteFailure` answered in well under 2 s): `WriteFailure` or `WriteTimeout`, and the times; paste every line
   printed. A count above `0`, a `FAIL  precondition` line, no `RESULT` line, or a `WRITE` line with `"outcome":
   "applied"` (the write was taken: the replica's maximum did not apply) or with an error of the coordinator itself
   (`InvalidRequest`, e.g. a DSE guardrail on the value's size): stop and report. Then three `cr` lines as the setup
   says.
   ```
   ansible-playbook $I playbooks/fwd-failure-check.yml -e capture_tag=$G -e fwdfail_node=dse-node-6.lab -e fwdfail_label=dse-forwarders > $C/$D/05-fwdfail.txt 2>&1; pr $C/$D/05-fwdfail.txt; grep -c 'Nothing was written' $C/$D/05-fwdfail.txt; grep -E '^FAIL  precondition' ../captures/$G/fwd-failure-dse-forwarders.txt; fc dse-forwarders; grep -h '^WRITE' ../captures/$G/fwd-failure-dse-forwarders.txt | cut -c1-260
   cr -e canary_since=q58-$T-up -e canary_mark=q58-$T-hs
   ```
6. The capture starts, whole packets, on `dse-node-1` (`dc1`) and the three `dc2` nodes, before `dse-node-5` is
   upgraded. Expected: `failed=0`.
   ```
   ansible-playbook $I playbooks/capture-start.yml -e capture_tag=$G-hs --limit dse-node-1.lab,dse-node-4.lab,dse-node-5.lab,dse-node-6.lab > $C/$D/06-capture-start.txt 2>&1; pr $C/$D/06-capture-start.txt; date -u '+%F %T' | tee $C/$D/06-time-of-capture.txt
   ```
7. `dse-node-5`, the first node of the plan (`dc2` first, the nodes that are not seeds first). About 8 minutes.
   Expected: `failed=0`; `Upgraded 1 node(s): ['dse-node-5.lab']`; then `RESULT: GREEN` from `canary-preflight.txt` and
   from the gate after the node. The upgrade's gates read the default canary only; a failed request there stops the
   playbook (`failed=1`): stop and report.
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=1 -e lab_canary_since=q58-$T-hs -e capture_tag=$G > $C/$D/07-upgrade.txt 2>&1; pr $C/$D/07-upgrade.txt; grep -o '"Upgraded[^"]*' $C/$D/07-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-dse-node-5.lab.txt
   ```
8. The capture stops; the connections each capture saw open to or from `dse-node-5` (`--host 192.168.57.15`), each
   marked across or within data centers (`$DCS`); then the connection lines of `dse-node-5`'s whole
   `/var/log/cassandra/system.log`, counted by kind (DSE wrote the same file before the upgrade: harmless, DSE writes no
   line of these kinds, A57's post-review); then the size and sha256 of each capture file (keep the files until A58 is
   reviewed). Expected: `failed=0`; then for each node a block `== node N`, its lines with the magic and its last two
   lines:
   * from `192.168.57.15` (HCD 2.0) to `.11`, `.12` and `.13`: words `0x00000b05`, `0x00000b06` or `0x00000b07`
     (`version 11, no range, compression bit set [across data centers]`): the pre-4.0 first message at version 11 with
     the LZ4 framing bit, for its urgent, small and large connections; to `.14` and `.16`: words `0x00000b11`,
     `0x00000b12` or `0x00000b13` (`compression bit clear [within dc2]`: the CRC framing bit, no compression);
   * from `.11`, `.12` and `.13` (DSE) to `.15`: a plain pre-4.0 word (`0x00000b04` at version 11, `0x00000c04` at 12)
     with `compression bit set [across data centers]`, as the 3.0 header layout has it (to be seen: no DSE word across
     data centers is captured yet); DSE's own first message (`0x0600ff…`, version 255): recorded, no expectation on the
     bit; from `.14` and `.16` (DSE) to `.15`: each `compression bit clear [within dc2]` (A51: `0x00000b00`,
     `0x00000c00`, `0x0600ff00`);
     *(Erratum at review, 2026-10-16: no plain DSE word is expected here; DSE 6.9.26 completes the handshake of
     its flagged first message on the same socket, A34 Q34.07; see the erratum in "What it is for" above.)*
   * the line before the last: node 5, `magic lines across data centers: <a>, compression bit set in <s>; within a data
     center: <w>, compression bit set in 0` with <a> and <w> above 0 and <s> at least the number of its lines across
     data centers that are not `0x0600ff…` words; node 1, the same with <w> `0`; nodes 4 and 6, the same with <a> `0`;
   * no `TLS` line; and from `.15` no word `0x6e0c6e…` (HCD 2.0's 4.0 handshake: it takes the DSE nodes it can
     identify from the release they had to speak the dialect, so it dials them at 11 directly).

   A word or a line other than these, a count with the bit set where it should be clear or the reverse, or <a> or <w>
   `0` where above 0 is expected: **(report and continue)**, the lines are the facts. Then from the log
   (`08-conn-summary.txt`): lines `<direction> <scope>: version …, framing …, unencrypted: <n>`, expected exactly these
   kinds (a `self` kind may be missing, the others not): `inbound across: version 11, framing LZ4` (DSE's connections
   from `dc1`), `inbound within: version 11, framing UNPROTECTED` (from `.14` and `.16`), `outbound across: version
   11, framing LZ4`, `outbound within: version 11, framing CRC`, `inbound self` and `outbound self` with `version 110,
   framing CRC`; the last line `connection lines: … unencrypted <n>; LEGACY_MESSAGES <m>` with <n> the number of lines
   and <m> above 0. Another kind, or `NOT READ` on the last line: **(report and continue)**.
   ```
   ansible-playbook $I playbooks/capture-stop.yml -e capture_tag=$G-hs --limit dse-node-1.lab,dse-node-4.lab,dse-node-5.lab,dse-node-6.lab > $C/$D/08-capture-stop.txt 2>&1; pr $C/$D/08-capture-stop.txt
   for n in 1 4 5 6; do python3 -I playbooks/files/pcap_handshakes.py ../captures/$G-hs/$G-hs-dse-node-$n.lab.pcap --host 192.168.57.15 --accepted $DCS > $C/$D/08-hs-n$n.txt; echo "== node $n"; grep -h '  magic, word' $C/$D/08-hs-n$n.txt | cut -c26-; tail -2 $C/$D/08-hs-n$n.txt; done
   on 5 "sudo grep -hE 'connection established|successfully connected' /var/log/cassandra/system.log" > $C/$D/08-conn-n5.txt; python3 -I playbooks/files/conn_summary.py $C/$D/08-conn-n5.txt --self 192.168.57.15 $DCS | tee $C/$D/08-conn-summary.txt
   ls -l ../captures/$G-hs/*.pcap | tee $C/$D/08-pcap-files.txt; sha256sum ../captures/$G-hs/*.pcap | tee -a $C/$D/08-pcap-files.txt
   ```
9. The canaries since step 5, a mark for section 2, `oom`. Expected: three `cr` lines as the setup says, `RED` allowed
   only with `coordinator … was unavailable` for `dse-node-5`, and with the planned-restart exception of "The canaries
   at an upgrade or a restart"; the six `oom` lines.
   ```
   cr -e canary_since=q58-$T-hs -e canary_mark=q58-$T-dc2; oom $D
   ```

In the answer: the maximum mutation size lines, the replication lines, every line step 5 printed (the comparison), the
`Upgraded` line, the four `== node N` blocks, the connection summary, the capture files with their sizes and sha256,
the canary lines. Then: `ci none-1-hs $G` (the capture files stay in the lab's `captures/$G-hs/`; the handshake lists
and the connection lines above are committed)

### 2. `dc2` on HCD 2.0: the failed write behind HCD 2.0 forwarders
`D=none-2-fail`, capture tag `$G` (`T=none`, the cluster of section 1). About 35 minutes. *If the session stops in this
section,* in this order (a `failed:` line: stop and report, except where a case below says otherwise):
* `pb none-2-fail/06-canary-stop` prints three `finished:` lines: go on from the section's `ci` line.
* `pb none-2-fail/05-fwd` prints `finished:`: go on from step 6.
* `pb none-2-fail/04-fwdfail` prints `finished:`, or prints `failed:` while `grep -c '^RESULT: [0-9]'
  ../captures/$G/fwd-failure-hcd-forwarders.txt` prints `1` and `grep -c '^FAIL  precondition'
  ../captures/$G/fwd-failure-hcd-forwarders.txt` prints `0`: go on from step 4's second line, then step 5; it prints
  `interrupted:`: wait one minute, then run step 4 once more (a new run takes new row ids; rows of the interrupted run
  may stay in `lab.scratch`, which `verify.yml` does not count), then step 5.
* `pb none-2-fail/02-upgrade-rerun` prints `finished:`: run step 2's `grep` line with `02-upgrade-rerun.txt` in place
  of `02-upgrade.txt` (a gate file missing for a node: stop and report), then step 2's `cr` line with `-e
  canary_since=q58-$T-rerun`, then go on from step 3; it prints `interrupted:`: stop and report.
* `pb none-2-fail/02-upgrade` prints only `interrupted:` lines: run once `cr -e canary_since=q58-$T-dc2 -e
  canary_mark=q58-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  the nodes this section upgraded so far, the one at the stop included, and with the exception of "The canaries at an
  upgrade or a restart"), then `ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":
  ["dse-node-6.lab", "dse-node-4.lab"]}' -e lab_canary_since=q58-$T-rerun -e capture_tag=$G >
  $C/$D/02-upgrade-rerun.txt 2>&1; pr $C/$D/02-upgrade-rerun.txt` (the nodes already on HCD 2.0 are skipped; expected
  `failed=0`; its preflight refusing, or a second interruption: stop and report), then the case above.
* `pb none-2-fail/02-upgrade` prints `finished:`: go on from step 2's `grep` line and its `cr` line, then step 3.
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048, `containers: 0`.
   ```
   D=none-2-fail; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
2. `dse-node-6`, then the seed `dse-node-4`: `dc2` all on HCD 2.0, every forwarder of `dc2` an upgraded node. About 18
   minutes. Expected: `failed=0`; `Upgraded 2 node(s): ['dse-node-6.lab', 'dse-node-4.lab']`; then `RESULT: GREEN` from
   `canary-preflight.txt` and from the gate after each node. The upgrade's gates read the default canary only; a failed
   request there stops the playbook (`failed=1`): stop and report. Then the canaries since section 1, a mark for step
   4: three `cr` lines as the setup says, `RED` allowed only with `coordinator … was unavailable` for `dse-node-4` and
   `dse-node-6`, and with the planned-restart exception of "The canaries at an upgrade or a restart".
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=2 -e lab_canary_since=q58-$T-dc2 -e capture_tag=$G > $C/$D/02-upgrade.txt 2>&1; pr $C/$D/02-upgrade.txt; grep -o '"Upgraded[^"]*' $C/$D/02-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-dse-node-6.lab.txt ../captures/$G/canary-after-dse-node-4.lab.txt
   cr -e canary_since=q58-$T-dc2 -e canary_mark=q58-$T-fail
   ```
3. The maximum mutation size the upgraded nodes run with. Expected: `node 4: `, `node 5: ` (nothing after the colon)
   and `node 6: max_mutation_size: 1024KiB`. Otherwise: stop and report.
   ```
   for n in 4 5 6; do echo "node $n: $(on $n "sudo grep -E '^max_mutation_size' /opt/cc5/conf/cassandra.yaml")"; done | tee $C/$D/03-max-mutation.txt
   ```
4. **The check: the failed write behind HCD 2.0 forwarders.** As section 1 step 5, `dse-node-6` now on HCD 2.0 (its
   maximum 1024 KiB, from the setting above) and every forwarder of `dc2` on HCD 2.0. About 3 minutes. Expected:
   `failed=0`, `0` (no `Nothing was written`), no `FAIL  precondition` line; then from `fc`: `check: RESULT: 7 passed, 0
   failure(s), 0 known issue(s)`, `FAIL/UNEXPECTED/KNOWN lines: 0`, a canary line with `RESULT: GREEN`, `replica
   refusing the value: dse-node-6.lab(hcd) (192.168.57.16) dc2 5.0.7.0-SNAPSHOT; writes at ALL through dse-node-1.lab
   dse-node-2.lab dse-node-3.lab; 4 per coordinator, values of 1536 KiB; write timeout 2000 ms`, `== answers: 12
   write(s), fastest …, median …, slowest <s> ms` with <s> below 2000, and from the replica's file `maximum mutation
   size: 1024KiB (1024 KiB); value written: 1536 KiB`; then 12 `WRITE` lines, each with `"outcome": "WriteFailure"` and
   `"failures": 1` or more. The checks the `RESULT` counts: per coordinator its four outcomes (`{'WriteFailure': 4}`)
   and its slowest answer below 2000 ms, then the rows deleted. From the replica's file, **(report and continue)** when
   they differ: `values received from another data center (the replica the forwarder): <f>; from its own data center
   (the replica a target): <t>` with <f> and <t> each 1.0 or more and their sum from 12 to 14 (the canaries' traffic
   counts too; which replica forwards a write depends on its key, so both cases are expected among 12 writes), and `==
   log lines about refused mutations since the writes started: 12`. A `FAIL` line (a `WriteTimeout`, another outcome, or
   a slowest answer of 2000 ms or more): **(report and continue)**: paste every line `fc` printed and the 12 `WRITE`
   lines, run `kl $D`, do not run the playbook again, and go on with the canaries' line of the block. A write
   `dse-node-6` refused as the forwarder never reached `dse-node-4` and `-5`: the DSE coordinators hint them, and keep
   those hints (DSE never delivers to an upgraded node); this cluster is not upgraded further, so they stay.
   ```
   ansible-playbook $I playbooks/fwd-failure-check.yml -e capture_tag=$G -e fwdfail_node=dse-node-6.lab -e fwdfail_label=hcd-forwarders > $C/$D/04-fwdfail.txt 2>&1; pr $C/$D/04-fwdfail.txt; grep -c 'Nothing was written' $C/$D/04-fwdfail.txt; grep -E '^FAIL  precondition' ../captures/$G/fwd-failure-hcd-forwarders.txt; fc hcd-forwarders; grep -h '^WRITE' ../captures/$G/fwd-failure-hcd-forwarders.txt | cut -c1-260
   cr -e canary_since=q58-$T-fail -e canary_mark=q58-$T-fwd
   ```
5. The forwarding check with `dc2` upgraded and `dc1` on DSE. Expected: `failed=0`; `RESULT: 25 passed, 0 failure(s), 0
   known issue(s)`.
   ```
   ansible-playbook $I playbooks/forwarding-check.yml -e capture_tag=$G > $C/$D/05-fwd.txt 2>&1; pr $C/$D/05-fwd.txt; grep -h '^RESULT: [0-9]' ../captures/$G/forwarding-check.txt
   ```
6. The canaries stopped, their totals since section 1, `oom`. Expected: three `failed=0`; three lines `<canary>:
   totals: … RESULT: …` with `wrong_reads=0` and `cas_wrong=0`, `RESULT: GREEN` or `RESULT: RED:` with only
   `coordinator … was unavailable` for `dse-node-4`, `dse-node-5` and `dse-node-6`, and with the exception of "The
   canaries at an upgrade or a restart"; the six `oom` lines.
   ```
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-stop.yml ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/06-canary-stop${i:+-$i}.txt 2>&1; pr $C/$D/06-canary-stop${i:+-$i}.txt; echo "${i:-local-quorum}: $(grep -hE '^ *(totals|RESULT)' ../captures/$G/canary${i:+-$i}-report-final.txt | paste -sd' ' -)"; done; oom $D
   ```

In the answer: the `Upgraded` line, the maximum mutation size lines, every line step 4 printed with the 12 `WRITE`
lines, the forwarding result, the final canary lines. Then: `ci none-2-fail $G`

### 3. A new cluster with internode TLS `all`, the data set, the preflight
**Open a new terminal: `bash`, the repository root, the setup's second block with `T=all` in its first line**
(expected `settings: internode_encryption all, internode_compression dc, enable_legacy_ssl_storage_port true, small
maximum mutation size on no node`). `D=$T-3-fresh`, capture tags `$G-preflight` and `$G-tls-dse`. About 60 minutes.
*If the session stops in this section,* in this order (a `failed:` line: stop and report):
* `pb all-3-fresh/05` prints `finished:`: go on from the section's `ci` line.
* `pb all-3-fresh/04-preflight` prints `finished:`: go on from step 4's `echo "nodes with INTERNODE_TLS…` line, then
  step 5.
* `pb all-3-fresh/04-repair` prints `finished:`: go on from step 4's preflight line.
* `pb all-3-fresh/03-verify` prints `finished:`: go on from step 4.
* `pb all-3-fresh/03-paxos-schema` prints `finished:`: go on from step 3's `m1-prepare.yml` line.
* `pb all-3-fresh/03-dataset` prints `finished:`: go on from step 3's `paxos-rounds.yml` line.
* `pb all-3-fresh/01-e2e` prints `finished:` (no `03-` file yet): go on from step 2.
* otherwise: start from step 1 (it destroys the VMs first).

1. Memory, then the VMs, which destroys section 1's cluster (`<path>` as in section 1). Expected: `Lab destroyed.`;
   `MEMORY OK` with 17408 and `containers: 0`; then from the second block: `recap: … failed=0, unreachable=0`, the count
   of `SUCCESS — DSE 6.9.26 deployed.` `1`, the count of `topology two-dc` `1`, and the line `Internode encryption:
   all; enable_legacy_ssl_storage_port: true`.
   ```
   D=$T-3-fresh; ../test-env/scripts/destroy.sh 2>&1 | tail -1; mem $D 17408; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
   ```
   DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz ../test-env/scripts/e2e.sh > $C/$D/01-e2e.txt 2>&1; pr $C/$D/01-e2e.txt; grep -c 'SUCCESS — DSE 6.9.26 deployed.' $C/$D/01-e2e.txt; grep -c 'topology two-dc' $C/$D/01-e2e.txt; grep -m1 '^Internode encryption' $C/$D/01-e2e.txt
   ```
2. The cluster is up, with TLS. Expected: six lines `6 UN; DN: ` with nothing after `DN:`; the six `oom` lines; `MEMORY
   OK` with 2048; then node 1's `server_encryption_options` with `internode_encryption: all`,
   `enable_legacy_ssl_storage_port: true`, `require_client_auth: true`, `require_endpoint_verification: true` and the
   two `.p12` stores; then two `LISTEN` lines, on `192.168.57.11:7000` and `192.168.57.11:7001` (one line, on `:7001`
   only: **(report and continue)**); then six lines `node N: ` with nothing after the colon (no node has a maximum
   mutation size).
   ```
   views 02-views; oom $D; mem $D/vms 2048
   on 1 "sudo awk '/^server_encryption_options:/ {b=1; print; next} b && /^[^ #]/ {b=0} b' /opt/dse/resources/cassandra/conf/cassandra.yaml | grep -v password" | tee $C/$D/02-tls-yaml-n1.txt; on 1 'sudo ss -tlnH "( sport = :7000 or sport = :7001 )"' | tee -a $C/$D/02-tls-yaml-n1.txt
   for n in 1 2 3 4 5 6; do echo "node $n: $(on $n "sudo grep -E '^max_mutation_size' /opt/dse/resources/cassandra/conf/cassandra.yaml")"; done | tee $C/$D/02-max-mutation.txt
   ```
3. The data set, the Paxos keyspaces, NodeSync off, the counts. Expected: as section 1 step 3.
   ```
   ansible-playbook $I playbooks/dataset.yml > $C/$D/03-dataset.txt 2>&1; pr $C/$D/03-dataset.txt
   ansible-playbook $I playbooks/paxos-rounds.yml -e paxos_step=schema -e paxos_target=dse-node-5.lab -e capture_tag=$G > $C/$D/03-paxos-schema.txt 2>&1; pr $C/$D/03-paxos-schema.txt; grep -E '^(PASS|FAIL|RESULT)' ../captures/$G/paxos-schema.txt
   ansible-playbook $I playbooks/m1-prepare.yml > $C/$D/03-m1-prepare.txt 2>&1; pr $C/$D/03-m1-prepare.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL > $C/$D/03-verify.txt 2>&1; pr $C/$D/03-verify.txt; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/$D/03-verify.txt
   ```
4. The full repair, then the preflight. Expected: `failed=0` twice; six repair lines `dse-node-N.lab (dcX):
   ['<duration>', '<duration>'] (repair, system_distributed)`; six lines `dse-node-N.lab (dcX/rackY): exit=0; ['Result:
   READY (0 blocking, …)']`; the aggregate with `Reports read: 6, in 2 data centers` and `Result: READY`; then `nodes
   with INTERNODE_TLS: 6` (with the legacy port set, the finding is a warning with the settings to carry, decision 3am;
   `BLOCKING` or another number: stop and report) and the first `INTERNODE_TLS` lines of node 1 (they still say that
   internode TLS is validated in one data center only: A57 follow-up 4, for a later build; the runbook's header
   supersedes them); the six `oom` lines. Other warnings: `AUTH_CONFIG_CHANGE` and `PROXY_GRANT` expected,
   `SSTABLE_WITHOUT_TOC` possible; any other: **(report and continue)**.
   ```
   ansible-playbook $I playbooks/dse-repair.yml -e dse_repair_runbook=true -e capture_tag=$G > $C/$D/04-repair.txt 2>&1; pr $C/$D/04-repair.txt; grep -o '"dse-node-[0-9].lab (dc[12]): [^"]*"' $C/$D/04-repair.txt
   ansible-playbook $I playbooks/dse-preflight.yml -e capture_tag=$G-preflight > $C/$D/04-preflight.txt 2>&1; pr $C/$D/04-preflight.txt; grep -o '"dse-node-[0-9].lab (dc[12]/rack[12]): [^"]*"' $C/$D/04-preflight.txt; grep -E 'Reports read|^Result' ../captures/$G-preflight/aggregate.txt
   echo "nodes with INTERNODE_TLS: $(grep -l 'WARN.*INTERNODE_TLS\|\[INTERNODE_TLS\]' ../captures/$G-preflight/preflight-dse-node-*.lab.txt | wc -l)"; grep -h 'INTERNODE_TLS' ../captures/$G-preflight/preflight-dse-node-1.lab.txt | head -3; oom $D
   ```
5. The TLS evidence, every node on DSE. Expected: `failed=0`; six lines `dse-node-N.lab (dse 6.9.26):
   internode_encryption all, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN,
   connected to <list>; captures/…` (the lists: no expectation; they are what the capture is for).
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-dse > $C/$D/05-tls-check.txt 2>&1; pr $C/$D/05-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/05-tls-check.txt
   ```

In the answer: the replication lines, the repair durations, the aggregate, the `INTERNODE_TLS` lines, step 5's six
lines. Then: `ci $T-3-fresh $G-preflight $G-tls-dse`

### 4. The canaries; `dc2` upgraded under TLS `all`
`D=$T-4-dc2`, capture tags `$G` and `$G-tls-dc2`. About 40 minutes. *If the session stops in this section,* in this
order (a `failed:` line: stop and report):
* `pb all-4-dc2/05` prints `finished:`: go on from step 6.
* `pb all-4-dc2/04` prints `finished:`: go on from step 5.
* `pb all-4-dc2/03-upgrade-rerun` prints `finished:`: run step 3's `grep` line with `03-upgrade-rerun.txt` in place of
  `03-upgrade.txt` (a gate file missing for a node: stop and report), then go on from step 4; it prints `interrupted:`:
  stop and report.
* `pb all-4-dc2/03-upgrade` prints only `interrupted:` lines: run once `cr -e canary_since=q58-$T-dc2 -e
  canary_mark=q58-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  the nodes this section upgraded so far, the one at the stop included, and with the exception of "The canaries at an
  upgrade or a restart"), then `ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":
  ["dse-node-5.lab", "dse-node-6.lab", "dse-node-4.lab"]}' -e lab_canary_since=q58-$T-rerun -e capture_tag=$G >
  $C/$D/03-upgrade-rerun.txt 2>&1; pr $C/$D/03-upgrade-rerun.txt` (the nodes already on HCD 2.0 are skipped; expected
  `failed=0`; its preflight refusing, or a second interruption: stop and report), then the case above.
* `pb all-4-dc2/03-upgrade` prints `finished:`: go on from step 3's `grep` line, then step 4.
* `pb all-4-dc2/02-canary` prints three `finished:` lines: go on from step 2's `sleep 120` line.
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048, `containers: 0`.
   ```
   D=$T-4-dc2; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
2. The three canaries, two minutes, a mark. Expected: as section 1 step 4.
   ```
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/02-canary${i:+-$i}.txt 2>&1; pr $C/$D/02-canary${i:+-$i}.txt; grep -oE '"(consistency|conditional updates|RESULT)[^"]*"' $C/$D/02-canary${i:+-$i}.txt; done
   sleep 120; cr -e canary_mark=q58-$T-dc2
   ```
3. `dse-node-5`, `dse-node-6`, then the seed `dse-node-4`: `dc2` all on HCD 2.0. About 18 minutes. Expected: `failed=0`;
   `Upgraded 3 node(s): ['dse-node-5.lab', 'dse-node-6.lab', 'dse-node-4.lab']`; then `RESULT: GREEN` from
   `canary-preflight.txt` and from the gate after each node. The upgrade's gates read the default canary only; a failed
   request there stops the playbook (`failed=1`): stop and report.
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=3 -e lab_canary_since=q58-$T-dc2 -e capture_tag=$G > $C/$D/03-upgrade.txt 2>&1; pr $C/$D/03-upgrade.txt; grep -o '"Upgraded[^"]*' $C/$D/03-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-dse-node-5.lab.txt ../captures/$G/canary-after-dse-node-6.lab.txt ../captures/$G/canary-after-dse-node-4.lab.txt
   ```
4. The TLS evidence with `dc2` upgraded. The playbook asserts, on each upgraded node, the connections each DSE node's
   pair with it gives (with `all` every pair is encrypted). Expected: `failed=0`; three DSE lines as in section 3 step 5
   (nodes 1 to 3); three lines `dse-node-N.lab (cc5): internode_encryption all, legacy_ssl_storage_port_enabled false,
   listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected
   from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to <list>; captures/…` (N = 4, 5, 6).
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-dc2 > $C/$D/04-tls-check.txt 2>&1; pr $C/$D/04-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/04-tls-check.txt
   ```
5. The forwarding check with `dc2` upgraded and `dc1` on DSE. Expected: `failed=0`; `RESULT: 25 passed, 0 failure(s), 0
   known issue(s)`.
   ```
   ansible-playbook $I playbooks/forwarding-check.yml -e capture_tag=$G > $C/$D/05-fwd.txt 2>&1; pr $C/$D/05-fwd.txt; grep -h '^RESULT: [0-9]' ../captures/$G/forwarding-check.txt
   ```
6. The canaries since step 2, a mark for section 5, `oom`. Expected: three `cr` lines as the setup says, `RED` allowed
   only with `coordinator … was unavailable` for the nodes this section upgraded, and with the planned-restart exception
   of "The canaries at an upgrade or a restart" (here nodes 4 to 6); the six `oom` lines.
   ```
   cr -e canary_since=q58-$T-dc2 -e canary_mark=q58-$T-dc1; oom $D
   ```

In the answer: the `Upgraded` line, step 4's six lines, the forwarding result, the canary lines. Then: `ci $T-4-dc2 $G
$G-tls-dc2`

### 5. `dc1` partly upgraded under TLS `all`: the second data center's upgrade
`D=$T-5-dc1`, capture tags `$G` and `$G-tls-dc1`. About 30 minutes. *If the session stops in this section,* in this
order (a `failed:` line: stop and report):
* `pb all-5-dc1/04` prints `finished:`: go on from step 5.
* `pb all-5-dc1/03` prints `finished:`: go on from step 4.
* `pb all-5-dc1/02-upgrade-rerun` prints `finished:`: run step 2's `grep` line with `02-upgrade-rerun.txt` in place of
  `02-upgrade.txt` (a gate file missing for a node: stop and report), then go on from step 3; it prints `interrupted:`:
  stop and report.
* `pb all-5-dc1/02-upgrade` prints only `interrupted:` lines: run once `cr -e canary_since=q58-$T-dc1 -e
  canary_mark=q58-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  the nodes this section upgraded so far, the one at the stop included, and with the exception of "The canaries at an
  upgrade or a restart"), then `ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":
  ["dse-node-2.lab", "dse-node-3.lab"]}' -e lab_canary_since=q58-$T-rerun -e capture_tag=$G > $C/$D/02-upgrade-rerun.txt
  2>&1; pr $C/$D/02-upgrade-rerun.txt` (the nodes already on HCD 2.0 are skipped; expected `failed=0`; its preflight
  refusing, or a second interruption: stop and report), then the case above.
* `pb all-5-dc1/02-upgrade` prints `finished:`: go on from step 2's `grep` line, then step 3.
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048, `containers: 0`.
   ```
   D=$T-5-dc1; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
2. `dse-node-2`, then `dse-node-3` (the nodes of `dc1` that are not seeds; the seed `dse-node-1` stays on DSE until
   section 6). About 12 minutes. Expected: `failed=0`; `Upgraded 2 node(s): ['dse-node-2.lab', 'dse-node-3.lab']`; then
   `RESULT: GREEN` from `canary-preflight.txt` and from the gate after each node. The upgrade's gates read the default
   canary only; a failed request there stops the playbook (`failed=1`): stop and report.
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=2 -e lab_canary_since=q58-$T-dc1 -e capture_tag=$G > $C/$D/02-upgrade.txt 2>&1; pr $C/$D/02-upgrade.txt; grep -o '"Upgraded[^"]*' $C/$D/02-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-dse-node-2.lab.txt ../captures/$G/canary-after-dse-node-3.lab.txt
   ```
3. The TLS evidence with `dc1` partly upgraded: `dse-node-1` is the only DSE node, and with `all` each of its pairs is
   encrypted, the one with `dse-node-2` (same data center, same rack) too. Expected: `failed=0`; one DSE line
   `dse-node-1.lab (dse 6.9.26): internode_encryption all, enable_legacy_ssl_storage_port true, listening on [7000,
   7001], sees 6 node(s) UN, connected to <list>; captures/…`; five `cc5` lines as in section 4 step 4 except their
   `connected from` list: `192.168.57.11` for every one of nodes 2 to 6.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-dc1 > $C/$D/03-tls-check.txt 2>&1; pr $C/$D/03-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/03-tls-check.txt
   ```
4. The forwarding check: the only DSE coordinator is `dse-node-1`, in a data center partly upgraded, and `dc2` is fully
   upgraded. Expected: `failed=0`; `RESULT: 25 passed, 0 failure(s), 0 known issue(s)` (`forwarding-check.txt` is
   rewritten; section 4's copy is committed).
   ```
   ansible-playbook $I playbooks/forwarding-check.yml -e capture_tag=$G > $C/$D/04-fwd.txt 2>&1; pr $C/$D/04-fwd.txt; grep -h '^RESULT: [0-9]' ../captures/$G/forwarding-check.txt
   ```
5. The canaries since section 4, a mark for section 6, `oom`. Expected: three `cr` lines as the setup says, `RED`
   allowed only with `coordinator … was unavailable` for the nodes this section upgraded, and with the planned-restart
   exception of "The canaries at an upgrade or a restart" (here nodes 2 and 3); the six `oom` lines.
   ```
   cr -e canary_since=q58-$T-dc1 -e canary_mark=q58-$T-last; oom $D
   ```

In the answer: the `Upgraded` line, step 3's six lines, the forwarding result, the canary lines. Then: `ci $T-5-dc1 $G
$G-tls-dc1`

### 6. The last node: `dse-node-1`, with DSE's legacy TLS port on
`D=$T-6-last`, capture tags `$G` and `$G-tls-last`. About 25 minutes. *If the session stops in this section,* in this
order (a `failed:` line: stop and report):
* `pb all-6-last/04` prints `finished:`: go on from step 5.
* `pb all-6-last/03` prints `finished:`: go on from step 4.
* `pb all-6-last/02-upgrade-rerun` prints `finished:`: run step 2's `grep` line with `02-upgrade-rerun.txt` in place of
  `02-upgrade.txt` (a gate file missing for a node: stop and report), then go on from step 3; it prints `interrupted:`:
  stop and report.
* `pb all-6-last/02-upgrade` prints only `interrupted:` lines: run once `cr -e canary_since=q58-$T-last -e
  canary_mark=q58-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  `dse-node-1`, and with the exception of "The canaries at an upgrade or a restart"), then `ansible-playbook $I
  playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order": ["dse-node-1.lab"]}' -e lab_canary_since=q58-$T-rerun -e
  capture_tag=$G > $C/$D/02-upgrade-rerun.txt 2>&1; pr $C/$D/02-upgrade-rerun.txt` (a node already on HCD 2.0 is
  skipped; expected `failed=0`; its preflight refusing, or a second interruption: stop and report), then the case above.
* `pb all-6-last/02-upgrade` prints `finished:`: go on from step 2's `grep` line, then step 3.
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048, `containers: 0`.
   ```
   D=$T-6-last; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
2. `dse-node-1`, the seed of `dc1` and the last DSE node, its `enable_legacy_ssl_storage_port: true` unchanged (runbook
   section 1 keeps it on until the end). About 8 minutes. Expected: `failed=0`; `Upgraded 1 node(s):
   ['dse-node-1.lab']`; then `RESULT: GREEN` from `canary-preflight.txt` and from the gate after the node. The upgrade's
   gates read the default canary only; a failed request there stops the playbook (`failed=1`): stop and report.
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_canary_since=q58-$T-last -e capture_tag=$G > $C/$D/02-upgrade.txt 2>&1; pr $C/$D/02-upgrade.txt; grep -o '"Upgraded[^"]*' $C/$D/02-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-dse-node-1.lab.txt
   ```
3. The TLS evidence with every node upgraded, still in `DSE_6`. Expected: `failed=0`; six lines `dse-node-N.lab (cc5):
   internode_encryption all, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO
   line present (expected), connected from  on 7001 and to <list>; captures/…` (`connected from` lists nothing: no DSE
   node is left).
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-last > $C/$D/03-tls-check.txt 2>&1; pr $C/$D/03-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/03-tls-check.txt
   ```
4. The forwarding check, every node upgraded. Expected: `failed=0`; `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`.
   ```
   ansible-playbook $I playbooks/forwarding-check.yml -e capture_tag=$G > $C/$D/04-fwd.txt 2>&1; pr $C/$D/04-fwd.txt; grep -h '^RESULT: [0-9]' ../captures/$G/forwarding-check.txt
   ```
5. The canaries since section 5, a mark for section 7, `oom`. Expected: three `cr` lines as the setup says, `RED`
   allowed only with `coordinator … was unavailable` for `dse-node-1`, and with the planned-restart exception of "The
   canaries at an upgrade or a restart"; the six `oom` lines.
   ```
   cr -e canary_since=q58-$T-last -e canary_mark=q58-$T-drop; oom $D
   ```

In the answer: the `Upgraded` line, step 3's six lines, the forwarding result, the canary lines. Then: `ci $T-6-last $G
$G-tls-last`

### 7. The flag drop and F3 under TLS `all` (runbook section 5); the connection lines of every node
`D=$T-7-drop`, capture tags `$G` and `$G-tls-none`. About 60 minutes. *If the session stops in this section,* in this
order (a `failed:` line: stop and report):
* `pb all-7-drop/04-canary-stop` prints three `finished:` lines: go on from step 5 (it copies the logs and writes its
  files again).
* `pb all-7-drop/03-tls` prints `finished:`: go on from step 4.
* `pb all-7-drop/02-drop-rerun` prints `finished:`: run step 2's second line (the `grep` of the gate files; one missing
  for a node: stop and report) and its first line's last `grep` with `02-drop-rerun.txt` in place of `02-drop.txt`, then
  step 3; it prints `interrupted:`: stop and report.
* `pb all-7-drop/02-drop` prints only `interrupted:` lines: run once `cr -e canary_since=q58-$T-drop -e
  canary_mark=q58-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  the nodes restarted so far, and with the exception of "The canaries at an upgrade or a restart"), then
  `ansible-playbook $I playbooks/drop-compat.yml -e lab_canary_since=q58-$T-rerun -e capture_tag=$G >
  $C/$D/02-drop-rerun.txt 2>&1; pr $C/$D/02-drop-rerun.txt` (the nodes already on `NONE` are skipped; expected
  `failed=0`; a refusal or a second interruption: stop and report), then the case above.
* `pb all-7-drop/02-drop` prints `finished:`: go on from step 2's last `grep` of its first line, then its second line,
  then step 3.
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048, `containers: 0`.
   ```
   D=$T-7-drop; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
2. The flag drop: every node restarted with `internode_compatibility_mode: NONE`, one at a time (each gated: every node
   `UN`, the counts, the canary), then on every node, `dc1` then `dc2`, `nodetool repair -full -pr` and `nodetool repair
   -full -pr system_distributed`, then the rebuild of `system_auth.resource_role_permissons_index`. About 40 minutes.
   Expected: `failed=0`; six lines `dse-node-N.lab (dcX): N repair command(s) (one per keyspace) completed in …,
   system_distributed in …; … Repair completed successfully … Repair completed successfully`; eight lines `RESULT:
   GREEN` (`canary-dc-preflight.txt`, one after each node, `canary-final.txt`).
   ```
   ansible-playbook $I playbooks/drop-compat.yml -e lab_canary_since=q58-$T-drop -e capture_tag=$G > $C/$D/02-drop.txt 2>&1; pr $C/$D/02-drop.txt; grep -o '"dse-node-[0-9].lab (dc[12]): [0-9]* repair[^"]*"' $C/$D/02-drop.txt
   grep -h '^RESULT' ../captures/$G/canary-dc-preflight.txt ../captures/$G/canary-after-none-*.txt ../captures/$G/canary-final.txt
   ```
3. The TLS evidence after the flag drop, with the connections each node opened since its `NONE` start, from its log
   (HCD 2.0 logs each outbound connection with `successfully connected, … encryption = …`; the playbook reads the
   rotated log too, and counts the node's connections to its own address apart). Expected: `failed=0`; six lines
   `dse-node-N.lab (cc5): internode_encryption all, legacy_ssl_storage_port_enabled false, listening on [7000], sees 6
   node(s) UN, INFO line absent (not expected); captures/…` (`listening on [7000, 7001]`: **(report and continue)**);
   then six lines `dse-node-N.lab outbound since its last start: <a> encrypted, 0 unencrypted; plain to: none; to itself
   (not counted): <s> encrypted, 0 unencrypted` with <a> above 0 and <s> above 0 (with `all` the node's connection to
   itself is encrypted too: `EncryptionOptions.shouldEncrypt` is true for every address under `all`). <a> `0`, <s> `0`,
   or an unencrypted connection: **(report and continue)**.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-none > $C/$D/03-tls-check.txt 2>&1; pr $C/$D/03-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/03-tls-check.txt; grep -o '"dse-node-[0-9].lab outbound[^"]*"' $C/$D/03-tls-check.txt
   ```
4. The final counts, the canaries stopped with their totals since section 4, every node's view, `oom`. Expected:
   `failed=0`; three `failed=0`; three lines `<canary>: totals: … RESULT: …` with `wrong_reads=0` and `cas_wrong=0`,
   `RESULT: GREEN` or `RESULT: RED:` with only `coordinator … was unavailable` reasons (every node was switched and
   restarted on purpose), and with the exception of "The canaries at an upgrade or a restart"; six lines `6 UN; DN: `
   with nothing after `DN:`; the six `oom` lines.
   ```
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL > $C/$D/04-verify.txt 2>&1; pr $C/$D/04-verify.txt
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-stop.yml ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/04-canary-stop${i:+-$i}.txt 2>&1; pr $C/$D/04-canary-stop${i:+-$i}.txt; echo "${i:-local-quorum}: $(grep -hE '^ *(totals|RESULT)' ../captures/$G/canary${i:+-$i}-report-final.txt | paste -sd' ' -)"; done; views 04-views; oom $D
   ```
5. The connection lines of every node, before the cluster is ever destroyed (A57's post-review did it by hand): each
   node's `system.log` and its rotated files copied into the lab's `captures/$G-logs/` (not committed), the lines `…
   connection established …` and `… successfully connected …` extracted (`conn-nN.txt`, committed) and counted by kind
   (`05-summary-nN.txt`). With `all`, every connection of every node is encrypted: the DSE nodes' connections to each
   upgraded node in the mixed phase (type `LEGACY_MESSAGES`), the upgraded nodes' own, the streaming ones of F3's
   repairs and each node's connection to itself. Only rotated files whose names end in `.zip` are read. Expected: six
   lines `node N: system.log` (with rotated files after it, if any) and no line `node N: NOT A ZIP: <file>` (one: its
   lines are not read, **(report and continue)**); then six lines `node N: connection lines: <n> (inbound …, outbound …,
   inbound streaming …); unencrypted 0; LEGACY_MESSAGES <m>` with <n> above 0, `unencrypted 0` on every node and no `NOT
   READ`; <m> `0` for node 1 (no DSE node was left when it started HCD 2.0) and above 0 for nodes 2 to 6. `unencrypted`
   above 0 on a node: **(report and continue)**: paste its `05-summary-nN.txt`. Another <m>, or `NOT READ`: **(report
   and continue)**.
   ```
   mkdir -p ../captures/$G-logs; for n in 1 2 3 4 5 6; do on $n 'sudo ls /var/log/cassandra' | grep -E '^system\.log' > $C/$D/05-files-n$n.txt; echo "node $n: $(paste -sd' ' $C/$D/05-files-n$n.txt)"; grep -vE '^system\.log$|\.zip$' $C/$D/05-files-n$n.txt | sed "s/^/node $n: NOT A ZIP: /"; done | tee $C/$D/05-files.txt
   for n in 1 2 3 4 5 6; do for f in $(cat $C/$D/05-files-n$n.txt); do on $n "sudo cat /var/log/cassandra/$f" > ../captures/$G-logs/n$n-$f; done; { for f in $(grep -E '\.zip$' $C/$D/05-files-n$n.txt | sort); do python3 -I -c 'import sys, zipfile; z = zipfile.ZipFile(sys.argv[1]); sys.stdout.write(z.read(z.namelist()[0]).decode("utf-8", "replace"))' ../captures/$G-logs/n$n-$f; done; cat ../captures/$G-logs/n$n-system.log; } | grep -E 'connection established|successfully connected' > $C/$D/conn-n$n.txt; echo "node $n: $(python3 -I playbooks/files/conn_summary.py $C/$D/conn-n$n.txt --self 192.168.57.1$n $DCS | tee $C/$D/05-summary-n$n.txt | tail -1)"; done | tee $C/$D/05-summary.txt
   ```

In the answer: the repair durations per node, step 3's twelve lines, the final canary lines, step 5's twelve lines.
Leave the cluster as it is. Then: `ci $T-7-drop $G $G-tls-none` (the copied logs stay in the lab's `captures/$G-logs/`)

### End
Set the Completeness row of the answer's header, then search the answer file for `{`, `}`, `;` at line ends, `public `,
`private `, `return `, `import `, `new ` (`AGENTS.md`); a hit in a pasted output is fine; one in your own sentences
means code: rewrite it. Leave the last cluster as it is and write which one it is at the end of the answer. Then
(expected: `PUSHED: A58: final`, then `lab 174b2c9`):
```
ci final
```
