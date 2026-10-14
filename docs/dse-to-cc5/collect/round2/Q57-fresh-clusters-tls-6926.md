# Q57 — New clusters: DSE's `FWD_TO` in plain; internode TLS across data centers to the flag drop (DSE 6.9.26)

**Status: READY (2026-10-14).** Run it after A56 (committed): Q57 destroys the cluster Q55 and Q56 ran on.

Q57 is a checklist: run the steps in order, copying each command block whole. **If anything differs from the expected
result, stop and report; do not recover or improvise.** The only exceptions are the results marked **(report and
continue)**: write down what you saw and go on. It builds new clusters (each section that builds one destroys the one
before), upgrades them, and at the end drops the compatibility flag of the second one. About 6 hours for sections 0 to
7, and about 3 hours 30 minutes more for section 8 (if your time allows); it can run over several sessions.

**What it is for.** The last items of stage 14's gate (several data centers), which need new clusters:

* **The golden bytes of DSE's `FWD_TO`** (section 1): a DSE coordinator sends a write for the other data center to one
  replica there, with the parameter `FWD_TO` listing the other targets and a message id for each. A capture of the bytes
  a DSE 6.9.26 coordinator sends to an upgraded forwarder, for a golden-bytes unit test of this software's pre-4.0
  `FWD_TO` layout. It needs plain bytes between the data centers: a cluster without internode TLS and without internode
  compression, with two nodes of `dc2` upgraded, used only for that.
* **Internode TLS `rack` across data centers** (sections 2 to 7), with DSE's `enable_legacy_ssl_storage_port: true`
  (required, runbook section 1) and HCD 2.0's `legacy_ssl_storage_port_enabled: false`: `dc2` upgraded, then `dc1`
  (**the second data center's upgrade under TLS**: one data center fully upgraded, the other partly), **the last node of
  a data center upgraded with DSE's legacy TLS port on**, and **the flag drop under TLS**, with the TLS evidence after
  each phase and, after the flag drop, which connections each node opened encrypted. Then, if your time allows, the same
  with `internode_encryption: all` (section 8); without it, `all` across data centers stays open for a later round.
* **M2 and M3 with a data center running both products** (section 5): with `dc1` partly upgraded (`dse-node-1` on DSE,
  `dse-node-2` and `dse-node-3` on HCD 2.0), the checks Q56 ran, so that `LOCAL_QUORUM` inside `dc1` meets both
  products.

Expected throughout: no wrong read and no wrong CAS result in the three canaries; only the nodes switched or restarted
on purpose may be unavailable (each step names them).

**Not in Q57:** rollbacks (T0 to T3, the restart gate), the seeds test, `prefer_local`, `Ec2MultiRegionSnitch`, scale,
DSE 6.8, the held hints per DSE node.

**Build and lab.** No new build: Q55's tarball, HCD 2.0 at `fa15ef2ba82` (section 0 checks that the branch has no change
outside its tests since then, and that the tarball is still Q55's). Lab commit `7cd879f`: `m3_checks.py` counts decision
3t's SERIAL read answered with a CAS write timeout through HCD 2.0 as `KNOWN` rather than as an error, and
`pcap_handshakes.py --dump` prints the bytes of the packets that carry a text. The submodule pointer of the branch is at
that commit; the setup also checks it out by hand. **Never run `git submodule update` after the setup's first block.**
Every `pull` below runs with `-c submodule.recurse=false`. If `git status` shows `docs/dse-to-cc5/lab` as modified,
never add or commit it.

**Answer** in `collect/answers/A57-fresh-clusters-tls-6926.md`, header from `collect/ANSWER-TEMPLATE.md` (questionnaire
`Q57-fresh-clusters-tls-6926.md`; DSE version `6.9.26` with its tag and DSE commit; secondary version: HCD 2.0 at
`fa15ef2ba82`, Q55's build; comparison baseline n/a (lab run); Completeness: the sections answered), then one section
per section of Q57. For every step: its number, the UTC time (`date -u`) and "as expected" or what differed. Every
command writes its output into the capture directory; a summary in the answer never replaces the file. No passwords in
committed files, and no packet capture (`.pcap`) either: the captures stay in the lab's `captures/` until A57 is
reviewed. Facts only, no DSE code. Command lines may be longer than the text: copy them whole.

### Host memory (`AGENTS.md`, "The lab host")
Run no other heavy workload on the host (no browser with many tabs, IDE, build, container or VM). The seven VMs take
13312 MB. `mem <dir> <minimum>` saves `free -m` and the number of running Docker and Podman containers (in
`<dir>/host-free.txt`), prints them, then `MEMORY OK` or `MEMORY LOW: stop`, then `containers: 0` or `CONTAINERS
RUNNING: stop`. The minimum is `17408` before the VMs are created and `2048` while they run. On a `stop`: close other
workloads, run the same `mem` line once more; still a `stop`: stop and report.

### Setup
Once, from the repository root. Expected last line: `7cd879f`. Otherwise stop and report.
```
git fetch && git checkout dse-to-cc5 && git -c submodule.recurse=false pull && git submodule update --init docs/dse-to-cc5/lab && git -C docs/dse-to-cc5/lab fetch -q origin && git -C docs/dse-to-cc5/lab checkout -q 7cd879f3a258f342503850e7d25ed9cf4c56d0cc && git -C docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```

In every terminal you use, from the repository root, type `bash` and Enter first, then paste this block. **`T=none` in
its first line** is the internode TLS setting of the cluster: `none` for sections 0 and 1, **`rack` from section 2 on**
(section 2 says when to open a new terminal with it), `all` in section 8. The second line derives the internode
compression and DSE's legacy TLS port from it: `none` and unset without TLS (the bytes between the data centers stay
readable), `dc` and `true` with TLS.
```
T=none; cd docs/dse-to-cc5/lab/ansible
Z=dc; L=true; [ $T = none ] && Z=none L=
export DSE_VERSION=6.9.26 LAB_TOPOLOGY=two-dc LAB_MEM=2048 TOOLS_MEM=1024 LAB_OFFHEAP_RESERVE_MB=1280 LAB_INTERNODE_COMPRESSION=$Z LAB_CANARY_CONSISTENCY=LOCAL_QUORUM LAB_CANARY_LWT_KEYS=50 ANSIBLE_TIMEOUT=60 LAB_INTERNODE_ENCRYPTION=$T LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=$L
unset LAB_NODES LAB_CPUS LAB_BOX LAB_SUBNET LAB_PREFIX LAB_LIBVIRT_URI LAB_CANARY_TABLE CC5_NODES CC5_TARBALL CC5_VERSION REF_ENABLED TOOLS_ENABLED TOOLS_NODES TOOLS_CPUS LAB_CANARY_LOCAL_DC LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED
I="-i inventories/vagrant/hosts.yml"; R=$(cd ../../../.. && pwd); C=$R/docs/dse-to-cc5/collect/answers/captures/q57-6926; K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519; G=q57-$T; A=collect/answers/A57-fresh-clusters-tls-6926.md
on() { local node=$1; shift; ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "$@"; }
nt() { local node=$1 prod=$2; shift 2; timeout 120 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "sudo /opt/$prod/bin/nodetool $*"; }
pr() { grep -E '^[A-Za-z0-9.-]+ +: ok=' "$1" | awk '{h++} /(failed|unreachable)=[1-9]/ {b = b " " $1} END {print "recap: " h " host line(s), " (b ? "FAILED or UNREACHABLE:" b : "failed=0, unreachable=0")}'; }
pb() { for f in $C/$1*.txt; do [ -e "$f" ] || continue; if ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $f"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $f"; else echo "finished: $f"; fi; done; }
mem() { local f=$C/$1/${3:-host-free}.txt d p; mkdir -p $C/$1; d=$(docker ps -q 2>/dev/null) && d="$(printf '%s' "$d" | grep -c .) (docker ps)" || d="$(pgrep -c '^(containerd-shim|docker-proxy)') (docker processes)"; p=$(podman ps -q 2>/dev/null) && p="$(printf '%s' "$p" | grep -c .) (podman ps)" || p="$(pgrep -c '^conmon$') (podman processes)"; { free -m; echo "containers: $d, $p"; } > $f; cat $f; awk -v min=$2 '/^Mem:/ {a=$7} END {print ((a >= min) ? "MEMORY OK" : "MEMORY LOW: stop")}' $f; grep -qE '^containers: 0 \([a-z ]+\), 0 \([a-z ]+\)$' $f && echo "containers: 0" || echo "CONTAINERS RUNNING: stop"; }
oom() { mkdir -p $C/$1; for n in 1 2 3 4 5 6; do c=$(on $n 'grep "^oom_kill " /proc/vmstat | cut -d" " -f2'); echo "node $n: kernel OOM kills ${c:-? (ssh failed)}"; [ "${c:-0}" = 0 ] || on $n 'sudo dmesg -T | grep -i "killed process"'; done | tee $C/$1/oom.txt; }
lab() { [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 7cd879f ] && echo "lab 7cd879f" || echo "LAB NOT AT 7cd879f: stop"; }
views() { for n in 1 2 3 4 5 6; do p=$(on $n 'systemctl is-active --quiet cc5 && echo cc5 || echo dse'); nt $n $p status > $C/$D/$1-n$n.txt 2>&1; echo "node $n ($p): $(grep -c '^UN ' $C/$D/$1-n$n.txt) UN; DN: $(grep '^DN ' $C/$D/$1-n$n.txt | awk '{print $2}' | paste -sd' ' -)"; done | tee $C/$D/$1.txt; }
cr() { for i in "" quorum each-quorum; do m=$(mktemp); f=$C/$D/canary${i:+-$i}-$(date -u +%H%M%S).txt; ansible-playbook $I playbooks/canary-report.yml -e capture_tag=$G ${i:+-e canary_instance=$i} "$@" > $f 2>&1; r=$(find ../captures/$G -maxdepth 1 -name "canary${i:+-$i}-report-2*.txt" -newer $m | sort | tail -1); rm -f $m; echo "${i:-local-quorum}: $(pr $f | cut -d' ' -f2-) ${r:+$(grep -hE '^ *(totals|RESULT)' $r | paste -sd' ' -)}${r:-NO NEW REPORT}"; done; }
ci() { local d=$1 t m="A57: section $1"; shift; [ $d = final ] && m="A57: final"; for t in "$@"; do [ -d ../captures/$t ] || { echo "no captures for $t (skipped)"; continue; }; mkdir -p $C/$d/lab/$t && cp -r ../captures/$t/. $C/$d/lab/$t/ || { echo "CAPTURES NOT COPIED: $t: stop"; return 1; }; done; find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \; ; [ "$(du -sm $C | cut -f1)" -lt 300 ] && [ -z "$(find $C -size +50M)" ] || { echo "TOO LARGE: stop, do not commit"; du -sm $C; find $C -size +50M; return 1; }; git -C ../.. add $A && git -C ../.. add -f collect/answers/captures/q57-6926 && git -C ../.. commit -q -m "$m" && { git -C ../.. push -q || { git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash && git -C ../.. push -q; }; } && echo "PUSHED: $m"; lab; }
kl() { local f=$C/$1/host-kernel.txt s="$(cat $C/$1/00-start.txt 2>/dev/null)" e="$(date -u '+%F %T')" p=; [ -n "$s" ] || { echo "KERNEL LOG NOT SAVED (no $1/00-start.txt): stop"; return 1; }; journalctl _TRANSPORT=kernel --utc --since "$s UTC" --until "$e UTC" --no-pager > $f 2>&1; grep -qE 'insufficient permissions|not seeing messages' $f && p=sudo; [ -n "$p" ] && sudo journalctl _TRANSPORT=kernel --utc --since "$s UTC" --until "$e UTC" --no-pager > $f 2>&1; $p journalctl -u systemd-oomd --utc --since "$s UTC" --until "$e UTC" --no-pager >> $f 2>&1; if grep -qE 'Failed to parse|^sudo:|No journal files|insufficient permissions|not seeing messages' $f; then echo "KERNEL LOG NOT SAVED (see $f): stop"; return 1; else echo "kernel log $s to $e UTC: $(wc -l < $f) lines in $f"; fi; }
ck() { local f=../captures/$G/$1; echo "check: $(grep -E '^RESULT: [0-9]+ (passed|failure)' $f | head -1)"; echo "FAIL/UNEXPECTED/KNOWN lines: $(grep -cE '^(FAIL|UNEXPECTED|KNOWN)' $f)"; grep -E '^(FAIL|UNEXPECTED|KNOWN)' $f | head -40; echo "canary over the check: $(sed -n '/^== canary over the checks/,$p' $f | grep -E '^ *(totals|RESULT)' | paste -sd' ' -)"; }
mkdir -p $C; touch ../../$A; lab; echo "settings: internode_encryption $T, internode_compression $Z, enable_legacy_ssl_storage_port ${L:-unset}"; ls -d $R/AGENTS.md $C
```

Expected: `lab 7cd879f`, `settings: internode_encryption none, internode_compression none,
enable_legacy_ssl_storage_port unset` (with `T=rack`: `rack, internode_compression dc, enable_legacy_ssl_storage_port
true`; with `T=all`: the same with `all`), then the paths of `AGENTS.md` and of the capture directory. Nodes as in Q49
and Q51: `dse-node-1..3` in `dc1` (192.168.57.11 to .13), `dse-node-4..6` in `dc2` (.14 to .16); in each data center the
first two nodes in `rack1`, the third in `rack2`; seeds `dse-node-1` and `dse-node-4`. The helpers are Q56's: `pr
<file>` prints `recap: <n> host line(s), failed=0, unreachable=0` (below, "`failed=0`" means this line) or `recap: …
FAILED or UNREACHABLE: <hosts>`; `pb <prefix>` prints `finished:`, `failed:` or `interrupted:` for each output file of a
step whose name starts with that prefix; `nt <node> <dse|cc5> <args>` runs `nodetool` on a node; `on <node> <command>`
runs a command on a node; **`oom` expected every time: exactly six lines `node N: kernel OOM kills 0`; anything else:
stop and report**; `views <name>` prints six lines `node N (<product>): <n> UN; DN: <addresses>`. `cr <options>` reports
the three canaries (the default one at `LOCAL_QUORUM`, the instances `quorum` and `each-quorum`; expected unless a step
says otherwise: in each line `write_failures=0, read_failures=0, wrong_reads=0` and `cas_failures=0, cas_wrong=0` and
`RESULT: GREEN`; `NO NEW REPORT`, `FAILED` or anything else: stop and report). `ck <file>` prints a check's own `RESULT`
line, the number of its `FAIL`, `UNEXPECTED` and `KNOWN` lines and the first 40 of them, then the canary's report over
the check; `kl <dir>` saves the host's kernel log and `systemd-oomd`'s log from the time in `<dir>/00-start.txt` to now,
in UTC (`AGENTS.md`). `ci <section> [<capture tags>]` commits as `A57: section <section>`, the captures included (`git
add -f`); if the captures take 300 MB or more, or a file is over 50 MB, it prints `TOO LARGE: stop, do not commit` and
commits nothing (then stop and report with the lines it printed). **Expected: `PUSHED: A57: section <section>`, then
`lab 7cd879f`** (outside stop and report, a `no captures for … (skipped)` line: stop and report). Write the section's
part of the answer before running it. Each section sets `D=<its directory>` and saves its start time in its first block;
after a restart, set `D=` again.

**Stop and report** means: run `oom $D`; if a request failed (a canary's or a check's) or a step stalled (the 20-minute
Ctrl-C below included), run `kl $D`; write the answer up to that step; run the section's `ci` line (after `TOO LARGE`,
do not run it again); then stop. Never destroy, restart, upgrade or replace anything because of a stop, and never run a
playbook that changes the cluster (`upgrade-cluster.yml`, `drop-compat.yml`) or a check playbook (`m2-checks.yml`,
`m3-checks.yml`, `m1-views-check.yml`) a second time, except as a section's "If the session stops" says. A check
playbook that has not returned after 20 minutes: press Ctrl-C once, then stop and report. What `m3-checks.yml` counts as
its own outcomes under contention ("unknown outcome", "SERIAL read timeouts", "SERIAL reads with a CAS write timeout",
counter increments "unknown") are not failed requests: they need no kernel log.

**The canaries at an upgrade or a restart** (sections 1, 3, 4, 6 and 7). A drained node can let a request already sent
to it time out through another coordinator (A55), and an `EACH_QUORUM` coordinator in the other data center waits for it
too. So in the `cr` lines of those sections, and in the final totals, `write_failures`, `read_failures` and
`cas_failures` above 0 in the instances `quorum` and `each-quorum` are **(report and continue)**: paste the line, run
`kl $D` (expected `kernel log … lines in …`; `KERNEL LOG NOT SAVED`: stop and report) and go on. `wrong_reads` or
`cas_wrong` above 0, or a failure in the default canary (`local-quorum`; the playbooks' gates read it and refuse): stop
and report.

### If your session stops (restart block)
New terminal, `bash`, repository root, the setup's second block with the `T=` of the section you were in, then:
```
git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash; git -C $R/docs/dse-to-cc5/lab fetch -q origin; git -C $R/docs/dse-to-cc5/lab checkout -q 7cd879f3a258f342503850e7d25ed9cf4c56d0cc; lab; git -C ../.. status -sb | head -1; git -C ../.. status --short collect/answers; git -C ../.. log -3 --format='%cI %s' -- $A collect/answers/captures/q57-6926
```

Expected: `lab 7cd879f`, the branch line without `[ahead N]` (with it: `git -C ../.. push -q` once and the restart line
again; still ahead: stop and report). The newest `A57: section <section>` line is the last section committed: go on with
the next section, from its line "If the session stops". The VMs and the canaries keep running meanwhile.

---

### 0. The old cluster destroyed; the build (no VMs)
`D=0-build`. About 5 minutes. *If the session stops in this section:* start it again.

1. Destroy the cluster Q55 and Q56 ran on, then memory. Expected: `Lab destroyed.`; `0`; `MEMORY OK` with 17408 and
   `containers: 0`.
   ```
   D=0-build; mkdir -p $C/$D; date -u '+%F %T' | tee $C/$D/00-start.txt; ../test-env/scripts/destroy.sh 2>&1 | tail -1; virsh -c qemu:///system list --all --name | grep -c '^dselab_'; mem $D 17408
   ```
2. The branch has no change outside its tests since Q55's build (code round 2 of stage 14 changed tests only), and the
   lab's tarball is still Q55's. Expected: `no code change since fa15ef2ba82`, then
   `7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5` with the tarball's path, then `1`. `CODE CHANGED`,
   another checksum or `0`: stop and report (we send a rebuild block).
   ```
   git -C $R fetch -q https://github.com/eolivelli/cassandra.git dse-to-cc5-integration && git -C $R diff --quiet fa15ef2ba82 FETCH_HEAD -- src build.xml conf bin tools pylib redhat debian && echo "no code change since fa15ef2ba82" || echo "CODE CHANGED"
   sha256sum artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | tee $C/$D/sha256.txt; tar tzf artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | grep -c 'tools/bin/dsepreflight$'
   ```

In the answer: the lines printed. Then: `ci 0-build`

### 1. Without TLS: two `dc2` nodes upgraded, the capture of DSE's `FWD_TO`
`D=none-1-fwd`, capture tags `$G` and `$G-fwd` (`T=none`). About 80 minutes. **This cluster is only for the capture: no
repair and no preflight, and section 2 destroys it.** *If the session stops in this section,* in this order (a `failed:`
line: stop and report):
* `pb none-1-fwd/07` prints three `finished:` lines: go on from the section's `ci` line.
* `pb none-1-fwd/06-capture-stop` prints `finished:`: go on from step 6's fourth line (the `for n in 4 5 6` loop).
* `pb none-1-fwd/06-capture-start` prints `finished:`, whatever the files after it: run step 6's third line
  (`capture-stop.yml`), then its first line again, then the whole step 6 block from its second line.
* `pb none-1-fwd/05-upgrade-rerun` prints `finished:`: run step 5's `grep` line with `05-upgrade-rerun.txt` in place of
  `05-upgrade.txt` (a gate file missing for a node: stop and report), then go on from step 6; it prints `interrupted:`:
  stop and report.
* `pb none-1-fwd/05-upgrade` prints only `interrupted:` lines: run once `cr -e canary_since=q57-$T-up -e
  canary_mark=q57-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  the nodes this section upgraded so far, the one at the stop included, and with the exception of "The canaries at an
  upgrade or a restart"), then `ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":
  ["dse-node-5.lab", "dse-node-6.lab"]}' -e lab_canary_since=q57-$T-rerun -e capture_tag=$G > $C/$D/05-upgrade-rerun.txt
  2>&1; pr $C/$D/05-upgrade-rerun.txt` (the nodes already on HCD 2.0 are skipped; expected `failed=0`; its preflight
  refusing, or a second interruption: stop and report), then the case above.
* `pb none-1-fwd/05-upgrade` prints `finished:`: go on from step 5's `grep` line, then step 6.
* `pb none-1-fwd/04-canary` prints three `finished:` lines: go on from step 4's `sleep 120` line.
* `pb none-1-fwd/03-verify` prints `finished:`: go on from step 4.
* `pb none-1-fwd/03-paxos-schema` prints `finished:`: go on from step 3's `m1-prepare.yml` line.
* `pb none-1-fwd/03-dataset` prints `finished:`: go on from step 3's `paxos-rounds.yml` line.
* `pb none-1-fwd/01-e2e` prints `finished:` (no `03-` file yet): go on from step 2.
* otherwise: start from step 1 (it destroys the VMs first).

1. Memory, then the VMs (`<path>`: the directory of your DSE 6.9.26 tarball, as in Q51). Expected: `Lab destroyed.`;
   `MEMORY OK` with 17408 and `containers: 0`; then from the second block: `recap: … failed=0, unreachable=0`, the count
   of `SUCCESS — DSE 6.9.26 deployed.` `1`, the count of `topology two-dc` `1`, and the line `Internode encryption: <T>;
   enable_legacy_ssl_storage_port: <legacy>` with the values of the setup's `settings:` line (`none` and `unset` in
   section 1; `rack` or `all` and `true` later).
   ```
   D=none-1-fwd; ../test-env/scripts/destroy.sh 2>&1 | tail -1; mem $D 17408; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
   ```
   DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz ../test-env/scripts/e2e.sh > $C/$D/01-e2e.txt 2>&1; pr $C/$D/01-e2e.txt; grep -c 'SUCCESS — DSE 6.9.26 deployed.' $C/$D/01-e2e.txt; grep -c 'topology two-dc' $C/$D/01-e2e.txt; grep -m1 '^Internode encryption' $C/$D/01-e2e.txt
   ```
2. The cluster is up, nothing was killed, nothing between the nodes is encrypted or compressed. Expected: six lines `6
   UN; DN: ` with nothing after `DN:`; node 1's `status` with `Datacenter: dc1` (.11 and .12 in `rack1`, .13 in `rack2`)
   and `Datacenter: dc2` (.14 and .15 in `rack1`, .16 in `rack2`); the six `oom` lines; `MEMORY OK` with 2048; then two
   lines `node N:` (N = 1, 4) each with `internode_compression: none` and `internode_encryption: none` (or no
   `internode_encryption` at all: DSE's default is `none`).
   ```
   views 02-views; cat $C/$D/02-views-n1.txt; oom $D; mem $D/vms 2048
   for n in 1 4; do echo "node $n: $(on $n "sudo grep -E '^internode_compression:|^ *internode_encryption:' /opt/dse/resources/cassandra/conf/cassandra.yaml" | paste -sd' ' -)"; done | tee $C/$D/02-internode.txt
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
   sleep 120; cr -e canary_mark=q57-$T-up
   ```
5. `dse-node-5`, then `dse-node-6` (the plan takes `dc2` first, the nodes that are not seeds first). About 12 minutes.
   Expected: `failed=0`; `Upgraded 2 node(s): ['dse-node-5.lab', 'dse-node-6.lab']`; then `RESULT: GREEN` from
   `canary-preflight.txt` and from the gate after each node. The upgrade's gates read the default canary only; a failed
   request there stops the playbook (`failed=1`): stop and report.
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=2 -e lab_canary_since=q57-$T-up -e capture_tag=$G > $C/$D/05-upgrade.txt 2>&1; pr $C/$D/05-upgrade.txt; grep -o '"Upgraded[^"]*' $C/$D/05-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-dse-node-5.lab.txt ../captures/$G/canary-after-dse-node-6.lab.txt
   ```
6. The capture: whole packets on the three `dc2` nodes while the forwarding check writes at `EACH_QUORUM` and `ALL`
   through every node. A DSE coordinator of `dc1` sends each write for `dc2` to one replica there with `FWD_TO`; on
   `dse-node-5` and `dse-node-6` (HCD 2.0) the capture holds what DSE sends an upgraded forwarder. Then, per node, the
   packets that carry `FWD_TO` and `FWD_FRM` counted by direction, the first ones with `FWD_TO` dumped in hex
   (`--dump`), and the connections the capture saw open. Expected: `failed=0` for the two capture playbooks; `failed=0`;
   `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`; then for each node a block `== node N` with the count lines, a
   line `packets dumped with FWD_TO: <n>` and a line `connections: …`. For nodes 5 and 6: at least one line
   `192.168.57.1X -> 192.168.57.15:7000  <N> packet(s) with FWD_TO` (and `… -> 192.168.57.16:7000`) with X of `dc1` (1,
   2 or 3) and N above 0, and `packets dumped with FWD_TO:` above 0. For node 4 (DSE, which talks to DSE in its own
   messaging): no expectation. No `dc1` line towards node 5, or none towards node 6: **(report and continue)**. Then the
   size and sha256 of each capture file: keep the files until A57 is reviewed (we may ask for more bytes from them).
   ```
   ansible-playbook $I playbooks/capture-start.yml -e capture_tag=$G-fwd --limit dse-node-4.lab,dse-node-5.lab,dse-node-6.lab > $C/$D/06-capture-start.txt 2>&1; pr $C/$D/06-capture-start.txt
   ansible-playbook $I playbooks/forwarding-check.yml -e capture_tag=$G > $C/$D/06-fwd.txt 2>&1; pr $C/$D/06-fwd.txt; grep -h '^RESULT: [0-9]' ../captures/$G/forwarding-check.txt
   ansible-playbook $I playbooks/capture-stop.yml -e capture_tag=$G-fwd --limit dse-node-4.lab,dse-node-5.lab,dse-node-6.lab > $C/$D/06-capture-stop.txt 2>&1; pr $C/$D/06-capture-stop.txt
   for n in 4 5 6; do f=../captures/$G-fwd/$G-fwd-dse-node-$n.lab.pcap; for t in FWD_TO FWD_FRM; do python3 playbooks/files/pcap_handshakes.py $f --count $t; done > $C/$D/06-counts-n$n.txt; python3 playbooks/files/pcap_handshakes.py $f --dump FWD_TO --max 4 > $C/$D/06-dump-fwd-to-n$n.txt; python3 playbooks/files/pcap_handshakes.py $f --accepted > $C/$D/06-connections-n$n.txt; echo "== node $n"; cat $C/$D/06-counts-n$n.txt; tail -1 $C/$D/06-dump-fwd-to-n$n.txt; tail -1 $C/$D/06-connections-n$n.txt; done
   ls -l ../captures/$G-fwd/*.pcap | tee $C/$D/06-pcap-files.txt; sha256sum ../captures/$G-fwd/*.pcap | tee -a $C/$D/06-pcap-files.txt
   ```
7. The canaries stopped, their totals since the start, `oom`. Expected: three `failed=0`; three lines `<canary>: totals:
   … RESULT: …` with `wrong_reads=0` and `cas_wrong=0`, `RESULT: GREEN` or `RESULT: RED:` with only `coordinator … was
   unavailable` for `dse-node-5` and `dse-node-6`, and with the exception of "The canaries at an upgrade or a restart";
   the six `oom` lines.
   ```
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-stop.yml ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/07-canary-stop${i:+-$i}.txt 2>&1; pr $C/$D/07-canary-stop${i:+-$i}.txt; echo "${i:-local-quorum}: $(grep -hE '^ *(totals|RESULT)' ../captures/$G/canary${i:+-$i}-report-final.txt | paste -sd' ' -)"; done; oom $D
   ```

In the answer: the `Upgraded` line, the forwarding result, the three `== node N` blocks, the capture files with their
sizes and sha256, the final canary lines. Then: `ci none-1-fwd $G` (the capture files stay in the lab's
`captures/$G-fwd/`; the counts and dumps above are committed)

### 2. A new cluster with internode TLS (`$T`), the data set, the preflight
**Coming from section 1: open a new terminal: `bash`, the repository root, the setup's second block with `T=rack` in its
first line** (expected `settings: internode_encryption rack, internode_compression dc, enable_legacy_ssl_storage_port
true`). In section 8 you already have `T=all`: skip this sentence. `D=$T-2-fresh`, capture tags `$G-preflight` and
`$G-tls-dse`. About 60 minutes. *If the session stops in this section,* in this order (a `failed:` line: stop and
report; `$T` as in your terminal):
* `pb $T-2-fresh/05` prints `finished:`: go on from the section's `ci` line.
* `pb $T-2-fresh/04-preflight` prints `finished:`: go on from step 4's `echo "nodes with INTERNODE_TLS…` line, then step
  5.
* `pb $T-2-fresh/04-repair` prints `finished:`: go on from step 4's preflight line.
* `pb $T-2-fresh/03-verify` prints `finished:`: go on from step 4.
* `pb $T-2-fresh/03-paxos-schema` prints `finished:`: go on from step 3's `m1-prepare.yml` line.
* `pb $T-2-fresh/03-dataset` prints `finished:`: go on from step 3's `paxos-rounds.yml` line.
* `pb $T-2-fresh/01-e2e` prints `finished:` (no `03-` file yet): go on from step 2.
* otherwise: start from step 1 (it destroys the VMs first).

1. Memory, then the VMs (`<path>`: the directory of your DSE 6.9.26 tarball, as in Q51). Expected: `Lab destroyed.`;
   `MEMORY OK` with 17408 and `containers: 0`; then from the second block: `recap: … failed=0, unreachable=0`, the count
   of `SUCCESS — DSE 6.9.26 deployed.` `1`, the count of `topology two-dc` `1`, and the line `Internode encryption: <T>;
   enable_legacy_ssl_storage_port: <legacy>` with the values of the setup's `settings:` line (`none` and `unset` in
   section 1; `rack` or `all` and `true` later).
   ```
   D=$T-2-fresh; ../test-env/scripts/destroy.sh 2>&1 | tail -1; mem $D 17408; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
   ```
   DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz ../test-env/scripts/e2e.sh > $C/$D/01-e2e.txt 2>&1; pr $C/$D/01-e2e.txt; grep -c 'SUCCESS — DSE 6.9.26 deployed.' $C/$D/01-e2e.txt; grep -c 'topology two-dc' $C/$D/01-e2e.txt; grep -m1 '^Internode encryption' $C/$D/01-e2e.txt
   ```
2. The cluster is up, with TLS. Expected: six lines `6 UN; DN: ` with nothing after `DN:`; the six `oom` lines; `MEMORY
   OK` with 2048; then node 1's `server_encryption_options` with `internode_encryption: <T>`,
   `enable_legacy_ssl_storage_port: true`, `require_client_auth: true`, `require_endpoint_verification: true` and the
   two `.p12` stores; then two `LISTEN` lines, on `192.168.57.11:7000` and `192.168.57.11:7001` (one line, on `:7001`
   only: **(report and continue)**).
   ```
   views 02-views; oom $D; mem $D/vms 2048
   on 1 "sudo awk '/^server_encryption_options:/ {b=1; print; next} b && /^[^ #]/ {b=0} b' /opt/dse/resources/cassandra/conf/cassandra.yaml | grep -v password" | tee $C/$D/02-tls-yaml-n1.txt; on 1 'sudo ss -tlnH "( sport = :7000 or sport = :7001 )"' | tee -a $C/$D/02-tls-yaml-n1.txt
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
4. The full repair, then the preflight. Expected: `failed=0` twice; six repair lines `dse-node-N.lab (dcX):
   ['<duration>', '<duration>'] (repair, system_distributed)`; six lines `dse-node-N.lab (dcX/rackY): exit=0; ['Result:
   READY (0 blocking, …)']`; the aggregate with `Reports read: 6, in 2 data centers` and `Result: READY`; then `nodes
   with INTERNODE_TLS: 6` (with the legacy port set, the finding is a warning with the settings to carry, decision 3am;
   `BLOCKING` or another number: stop and report); the six `oom` lines. Other warnings: `AUTH_CONFIG_CHANGE` and
   `PROXY_GRANT` expected, `SSTABLE_WITHOUT_TOC` possible; any other: **(report and continue)**.
   ```
   ansible-playbook $I playbooks/dse-repair.yml -e dse_repair_runbook=true -e capture_tag=$G > $C/$D/04-repair.txt 2>&1; pr $C/$D/04-repair.txt; grep -o '"dse-node-[0-9].lab (dc[12]): [^"]*"' $C/$D/04-repair.txt
   ansible-playbook $I playbooks/dse-preflight.yml -e capture_tag=$G-preflight > $C/$D/04-preflight.txt 2>&1; pr $C/$D/04-preflight.txt; grep -o '"dse-node-[0-9].lab (dc[12]/rack[12]): [^"]*"' $C/$D/04-preflight.txt; grep -E 'Reports read|^Result' ../captures/$G-preflight/aggregate.txt
   echo "nodes with INTERNODE_TLS: $(grep -l 'WARN.*INTERNODE_TLS\|\[INTERNODE_TLS\]' ../captures/$G-preflight/preflight-dse-node-*.lab.txt | wc -l)"; grep -h 'INTERNODE_TLS' ../captures/$G-preflight/preflight-dse-node-1.lab.txt | head -3; oom $D
   ```
5. The TLS evidence, every node on DSE. Expected: `failed=0`; six lines `dse-node-N.lab (dse 6.9.26):
   internode_encryption <T>, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN,
   connected to <list>; captures/…` (the lists: no expectation; they are what the capture is for).
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-dse > $C/$D/05-tls-check.txt 2>&1; pr $C/$D/05-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/05-tls-check.txt
   ```

In the answer: the replication lines, the aggregate, the `INTERNODE_TLS` lines, step 5's six lines. Then: `ci $T-2-fresh
$G-preflight $G-tls-dse`

### 3. The canaries; `dc2` upgraded under TLS
`D=$T-3-dc2`, capture tags `$G` and `$G-tls-dc2`. About 40 minutes. *If the session stops in this section,* in this
order (a `failed:` line: stop and report):
* `pb $T-3-dc2/05` prints `finished:`: go on from step 6.
* `pb $T-3-dc2/04` prints `finished:`: go on from step 5.
* `pb $T-3-dc2/03-upgrade-rerun` prints `finished:`: run step 3's `grep` line with `03-upgrade-rerun.txt` in place of
  `03-upgrade.txt` (a gate file missing for a node: stop and report), then go on from step 4; it prints `interrupted:`:
  stop and report.
* `pb $T-3-dc2/03-upgrade` prints only `interrupted:` lines: run once `cr -e canary_since=q57-$T-dc2 -e
  canary_mark=q57-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  the nodes this section upgraded so far, the one at the stop included, and with the exception of "The canaries at an
  upgrade or a restart"), then `ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":
  ["dse-node-5.lab", "dse-node-6.lab", "dse-node-4.lab"]}' -e lab_canary_since=q57-$T-rerun -e capture_tag=$G >
  $C/$D/03-upgrade-rerun.txt 2>&1; pr $C/$D/03-upgrade-rerun.txt` (the nodes already on HCD 2.0 are skipped; expected
  `failed=0`; its preflight refusing, or a second interruption: stop and report), then the case above.
* `pb $T-3-dc2/03-upgrade` prints `finished:`: go on from step 3's `grep` line, then step 4.
* `pb $T-3-dc2/02-canary` prints three `finished:` lines: go on from step 2's `sleep 120` line.
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048, `containers: 0`.
   ```
   D=$T-3-dc2; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
2. The three canaries, two minutes, a mark. Expected: three `failed=0`; the `grep` prints `consistency LOCAL_QUORUM,
   table lab.canary, keys 500`, `consistency QUORUM, table paxos_serial.canary, keys 500`, `consistency EACH_QUORUM,
   table paxos_serial.canary, keys 500`, the three `conditional updates` lines (serial consistency `LOCAL_SERIAL`,
   `SERIAL`, `SERIAL`) and three `RESULT: GREEN`; then three `cr` lines as the setup says.
   ```
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/02-canary${i:+-$i}.txt 2>&1; pr $C/$D/02-canary${i:+-$i}.txt; grep -oE '"(consistency|conditional updates|RESULT)[^"]*"' $C/$D/02-canary${i:+-$i}.txt; done
   sleep 120; cr -e canary_mark=q57-$T-dc2
   ```
3. `dse-node-5`, `dse-node-6`, then the seed `dse-node-4`: `dc2` all on HCD 2.0. About 18 minutes. Expected: `failed=0`;
   `Upgraded 3 node(s): ['dse-node-5.lab', 'dse-node-6.lab', 'dse-node-4.lab']`; then `RESULT: GREEN` from
   `canary-preflight.txt` and from the gate after each node. The upgrade's gates read the default canary only; a failed
   request there stops the playbook (`failed=1`): stop and report.
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=3 -e lab_canary_since=q57-$T-dc2 -e capture_tag=$G > $C/$D/03-upgrade.txt 2>&1; pr $C/$D/03-upgrade.txt; grep -o '"Upgraded[^"]*' $C/$D/03-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-dse-node-5.lab.txt ../captures/$G/canary-after-dse-node-6.lab.txt ../captures/$G/canary-after-dse-node-4.lab.txt
   ```
4. The TLS evidence with `dc2` upgraded. The playbook asserts, on each upgraded node, the connections each DSE node's
   pair with it gives (every pair across data centers is encrypted, with `rack` as with `all`). Expected: `failed=0`;
   three DSE lines as in section 2 step 5 (nodes 1 to 3); three lines `dse-node-N.lab (cc5): internode_encryption <T>,
   legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected),
   connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to <list>; captures/…` (N = 4, 5, 6).
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-dc2 > $C/$D/04-tls-check.txt 2>&1; pr $C/$D/04-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/04-tls-check.txt
   ```
5. The forwarding check with `dc2` upgraded and `dc1` on DSE. Expected: `failed=0`; `RESULT: 25 passed, 0 failure(s), 0
   known issue(s)`.
   ```
   ansible-playbook $I playbooks/forwarding-check.yml -e capture_tag=$G > $C/$D/05-fwd.txt 2>&1; pr $C/$D/05-fwd.txt; grep -h '^RESULT: [0-9]' ../captures/$G/forwarding-check.txt
   ```
6. The canaries since step 2, a mark for section 4, `oom`. Expected: three `cr` lines as the setup says, `RED` allowed
   only with `coordinator … was unavailable` for the nodes this section upgraded, and with the planned-restart exception
   of "The canaries at an upgrade or a restart" (here nodes 4 to 6); the six `oom` lines.
   ```
   cr -e canary_since=q57-$T-dc2 -e canary_mark=q57-$T-dc1; oom $D
   ```

In the answer: the `Upgraded` line, step 4's six lines, the forwarding result, the canary lines. Then: `ci $T-3-dc2 $G
$G-tls-dc2`

### 4. `dc1` partly upgraded under TLS: the second data center's upgrade
`D=$T-4-dc1`, capture tags `$G` and `$G-tls-dc1`. About 30 minutes. *If the session stops in this section,* in this
order (a `failed:` line: stop and report):
* `pb $T-4-dc1/04` prints `finished:`: go on from step 5.
* `pb $T-4-dc1/03` prints `finished:`: go on from step 4.
* `pb $T-4-dc1/02-upgrade-rerun` prints `finished:`: run step 2's `grep` line with `02-upgrade-rerun.txt` in place of
  `02-upgrade.txt` (a gate file missing for a node: stop and report), then go on from step 3; it prints `interrupted:`:
  stop and report.
* `pb $T-4-dc1/02-upgrade` prints only `interrupted:` lines: run once `cr -e canary_since=q57-$T-dc1 -e
  canary_mark=q57-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  the nodes this section upgraded so far, the one at the stop included, and with the exception of "The canaries at an
  upgrade or a restart"), then `ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":
  ["dse-node-2.lab", "dse-node-3.lab"]}' -e lab_canary_since=q57-$T-rerun -e capture_tag=$G > $C/$D/02-upgrade-rerun.txt
  2>&1; pr $C/$D/02-upgrade-rerun.txt` (the nodes already on HCD 2.0 are skipped; expected `failed=0`; its preflight
  refusing, or a second interruption: stop and report), then the case above.
* `pb $T-4-dc1/02-upgrade` prints `finished:`: go on from step 2's `grep` line, then step 3.
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048, `containers: 0`.
   ```
   D=$T-4-dc1; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
2. `dse-node-2`, then `dse-node-3` (the nodes of `dc1` that are not seeds; the seed `dse-node-1` stays on DSE until
   section 6). About 12 minutes. Expected: `failed=0`; `Upgraded 2 node(s): ['dse-node-2.lab', 'dse-node-3.lab']`; then
   `RESULT: GREEN` from `canary-preflight.txt` and from the gate after each node. The upgrade's gates read the default
   canary only; a failed request there stops the playbook (`failed=1`): stop and report.
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=2 -e lab_canary_since=q57-$T-dc1 -e capture_tag=$G > $C/$D/02-upgrade.txt 2>&1; pr $C/$D/02-upgrade.txt; grep -o '"Upgraded[^"]*' $C/$D/02-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-dse-node-2.lab.txt ../captures/$G/canary-after-dse-node-3.lab.txt
   ```
3. The TLS evidence with `dc1` partly upgraded: `dse-node-1` is the only DSE node. With `rack` its pair with
   `dse-node-2` (same data center, same rack) is plain and its pairs with the four others are encrypted; with `all`
   every pair is. Expected: `failed=0`; one DSE line `dse-node-1.lab (dse 6.9.26): internode_encryption <T>,
   enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to <list>; captures/…`;
   five `cc5` lines as in section 3 step 4 except their `connected from` list: `192.168.57.11` for nodes 3 to 6, and for
   `dse-node-2.lab` nothing with `rack` (`connected from  on 7001`: the plain pair is on 7000) and `192.168.57.11` with
   `all`.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-dc1 > $C/$D/03-tls-check.txt 2>&1; pr $C/$D/03-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/03-tls-check.txt
   ```
4. The forwarding check: the only DSE coordinator is `dse-node-1`, in a data center partly upgraded, and `dc2` is fully
   upgraded. Expected: `failed=0`; `RESULT: 25 passed, 0 failure(s), 0 known issue(s)` (`forwarding-check.txt` is
   rewritten; section 3's copy is committed).
   ```
   ansible-playbook $I playbooks/forwarding-check.yml -e capture_tag=$G > $C/$D/04-fwd.txt 2>&1; pr $C/$D/04-fwd.txt; grep -h '^RESULT: [0-9]' ../captures/$G/forwarding-check.txt
   ```
5. The canaries since section 3, a mark for section 5, `oom`. Expected: three `cr` lines as the setup says, `RED`
   allowed only with `coordinator … was unavailable` for the nodes this section upgraded, and with the planned-restart
   exception of "The canaries at an upgrade or a restart" (here nodes 2 and 3); the six `oom` lines.
   ```
   cr -e canary_since=q57-$T-dc1 -e canary_mark=q57-$T-m2; oom $D
   ```

In the answer: the `Upgraded` line, step 3's six lines, the forwarding result, the canary lines. Then: `ci $T-4-dc1 $G
$G-tls-dc1`

### 5. M2, M3 and the views with `dc1` running both products
`D=$T-5-m2m3`, capture tag `$G`. About 60 minutes. Run it with `T=rack` only (section 8 skips it). *If the session stops
in this section:* for step 3 (views), step 2 (`m3`), then step 1 (`m2`), the first that holds (`<f>` is the check's
file: `views-check.txt`, `m3-checks.txt`, `m2-checks.txt`):
* `pb $T-5-m2m3/0N` (N the step) prints `finished:`, or prints `failed:` while `grep -c '^RESULT:' ../captures/$G/<f>`
  prints `1` and `grep -c '^FAIL  precondition' ../captures/$G/<f>` prints `0`: go on from step N's second line (its
  `cr` line; running it again only saves the mark again), then the next step.
* `pb $T-5-m2m3/0N` prints `interrupted:`, or `failed:` with other counts or a `No such file` error: stop and report.
* none of the three files is there: from step 1.

**The canaries in this section.** The checks load every coordinator. In the `cr` lines and in the canary line `ck`
prints, `RESULT: GREEN` is expected; a `RESULT: RED:` whose only reasons are `write_failures`, `read_failures`,
`cas_failures` or `coordinator … was unavailable` is **(report and continue)**: paste the line, run `kl $D` and go on.
The same `kl $D` runs after any check that printed `FAIL` or `UNEXPECTED` lines, or `KNOWN` lines other than decision
3t's (those are `m3-checks.yml`'s own outcomes under contention, as the setup says: no kernel log). `wrong_reads` or
`cas_wrong` above 0, `NO NEW REPORT`, `FAILED` or any other reason: stop and report.

1. Memory, then `m2-checks.yml` at the five levels (`ONE`, `QUORUM`, `ALL`, `LOCAL_QUORUM`, `EACH_QUORUM`;
   `LOCAL_QUORUM` inside `dc1` now meets both products). Expected: `MEMORY OK`, `containers: 0`; `failed=0`; the line
   `levels: multi-dc`; a `coordinators:` line with `dse-node-1.lab dc1 dse`, `dse-node-2.lab` and `-3.lab` with `dc1
   hcd`, `dse-node-4.lab` to `-6.lab` with `dc2 hcd`; then from `ck`: `check: RESULT: <n> passed, 0 failure(s), 0 known
   issue(s)`, `FAIL/UNEXPECTED/KNOWN lines: 0`, and a canary line as "The canaries in this section" says. A line
   `FAIL  precondition: …` (nothing was written): stop and report. `recap: … FAILED or UNREACHABLE: tools-node-1.lab`
   with `FAIL`, `UNEXPECTED` or `KNOWN` lines (the check found a difference): **(report and continue)**: paste the count
   and the lines `ck` printed (at most 40; the capture file has them all), run `kl $D`, do not run the playbook again,
   and go on with the canaries' line of the block.
   ```
   D=$T-5-m2m3; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt; ansible-playbook $I playbooks/m2-checks.yml -e capture_tag=$G -e m2_levels=multi-dc > $C/$D/01-m2.txt 2>&1; pr $C/$D/01-m2.txt; grep -E '^(levels|coordinators|FAIL  precondition)' ../captures/$G/m2-checks.txt; ck m2-checks.txt
   cr -e canary_since=q57-$T-m2 -e canary_mark=q57-$T-m3; oom $D
   ```
2. `m3-checks.yml`: LWT from every coordinator on the same partitions, counters, logged, unlogged and conditional
   batches. Expected: `failed=0`; from `ck`: `check: RESULT: <n> passed, 0 failure(s), <k> known issue(s)` with as many
   `KNOWN` lines, all of decision 3t: `KNOWN  LWT: no SERIAL read through HCD 2.0 answered with a CAS write timeout: got
   <m>, expected 0; decision 3t: …` (A56 had 4 such reads) and, rarely, `KNOWN  LWT final SERIAL read via
   dse-node-N.lab(hcd): WriteTimeout: …; decision 3t: …`; they need no kernel log. Then the lines per coordinator
   (`dse-node-N.lab: applied …, unknown outcome …, SERIAL read timeouts …, SERIAL reads with a CAS write timeout …,
   errors 0 []; outcome samples […]`, then `dse-node-N.lab: … increments acknowledged, … unknown, 0 errors …`), which
   are counts, not failures, and a canary line as "The canaries in this section" says. `errors` above 0 on a line, a
   `FAIL` or `UNEXPECTED` line, or another `KNOWN` line: **(report and continue)** as in step 1. `FAIL  precondition:
   …`: stop and report.
   ```
   mem $D 2048; ansible-playbook $I playbooks/m3-checks.yml -e capture_tag=$G > $C/$D/02-m3.txt 2>&1; pr $C/$D/02-m3.txt; grep -E '^FAIL  precondition' ../captures/$G/m3-checks.txt; ck m3-checks.txt; grep -E '^  dse-node-[0-9][.]lab: ' ../captures/$G/m3-checks.txt
   cr -e canary_since=q57-$T-m3 -e canary_mark=q57-$T-views; oom $D
   ```
3. `m1-views-check.yml`: the data set's view through one DSE coordinator and one HCD 2.0 coordinator, at `ALL` (here
   `dse-node-1` and `dse-node-2`, both in `dc1`). Expected: `failed=0`; the `PASS` lines and a last line `RESULT: 0
   failure(s)`. `recap: … FAILED or UNREACHABLE: …` with `FAIL` lines: **(report and continue)** as in step 1.
   ```
   mem $D 2048; ansible-playbook $I playbooks/m1-views-check.yml -e capture_tag=$G > $C/$D/03-views.txt 2>&1; pr $C/$D/03-views.txt; grep -E '^(PASS|FAIL|RESULT)' ../captures/$G/views-check.txt
   cr -e canary_since=q57-$T-views -e canary_mark=q57-$T-last; oom $D
   ```
4. The counts after the checks (they delete what they wrote). Expected: `failed=0` and the 24 count lines of section 2
   step 3, with the same numbers.
   ```
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL > $C/$D/04-verify.txt 2>&1; pr $C/$D/04-verify.txt; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/$D/04-verify.txt
   ```

In the answer: the `levels` and `coordinators` lines, the lines `ck` printed for each check, the lines per coordinator,
the `PASS`, `FAIL` and `RESULT` lines of the views, the canary lines. Then: `ci $T-5-m2m3 $G`

### 6. The last node: `dse-node-1`, with DSE's legacy TLS port on
`D=$T-6-last`, capture tags `$G` and `$G-tls-last`. About 25 minutes. *If the session stops in this section,* in this
order (a `failed:` line: stop and report):
* `pb $T-6-last/04` prints `finished:`: go on from step 5.
* `pb $T-6-last/03` prints `finished:`: go on from step 4.
* `pb $T-6-last/02-upgrade-rerun` prints `finished:`: run step 2's `grep` line with `02-upgrade-rerun.txt` in place of
  `02-upgrade.txt` (a gate file missing for a node: stop and report), then go on from step 3; it prints `interrupted:`:
  stop and report.
* `pb $T-6-last/02-upgrade` prints only `interrupted:` lines: run once `cr -e canary_since=q57-$T-last -e
  canary_mark=q57-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  the nodes this section upgraded so far, the one at the stop included, and with the exception of "The canaries at an
  upgrade or a restart"), then `ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":
  ["dse-node-1.lab"]}' -e lab_canary_since=q57-$T-rerun -e capture_tag=$G > $C/$D/02-upgrade-rerun.txt 2>&1; pr
  $C/$D/02-upgrade-rerun.txt` (the nodes already on HCD 2.0 are skipped; expected `failed=0`; its preflight refusing, or
  a second interruption: stop and report), then the case above.
* `pb $T-6-last/02-upgrade` prints `finished:`: go on from step 2's `grep` line, then step 3.
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048, `containers: 0`. **In section 8 only** (section 5 skipped), then the second
   block: the canaries since section 4 and the mark section 5 would have saved (expected: three `cr` lines as the setup
   says; with `T=rack` it prints `not section 8: skipped`).
   ```
   D=$T-6-last; mem $D 2048; date -u '+%F %T' | tee $C/$D/00-start.txt
   ```
   ```
   [ "$T" = all ] && cr -e canary_since=q57-$T-m2 -e canary_mark=q57-$T-last || echo "not section 8: skipped"
   ```
2. `dse-node-1`, the seed of `dc1` and the last DSE node, its `enable_legacy_ssl_storage_port: true` unchanged (runbook
   section 1 keeps it on until the end). About 8 minutes. Expected: `failed=0`; `Upgraded 1 node(s):
   ['dse-node-1.lab']`; then `RESULT: GREEN` from `canary-preflight.txt` and from the gate after each node. The
   upgrade's gates read the default canary only; a failed request there stops the playbook (`failed=1`): stop and
   report.
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_canary_since=q57-$T-last -e capture_tag=$G > $C/$D/02-upgrade.txt 2>&1; pr $C/$D/02-upgrade.txt; grep -o '"Upgraded[^"]*' $C/$D/02-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-dse-node-1.lab.txt
   ```
3. The TLS evidence with every node upgraded, still in `DSE_6`. Expected: `failed=0`; six lines `dse-node-N.lab (cc5):
   internode_encryption <T>, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO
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
   allowed only with `coordinator … was unavailable` for the nodes this section upgraded, and with the planned-restart
   exception of "The canaries at an upgrade or a restart" (here node 1); the six `oom` lines.
   ```
   cr -e canary_since=q57-$T-last -e canary_mark=q57-$T-drop; oom $D
   ```

In the answer: the `Upgraded` line, step 3's six lines, the forwarding result, the canary lines. Then: `ci $T-6-last $G
$G-tls-last`

### 7. The flag drop and F3 under TLS (runbook section 5)
`D=$T-7-drop`, capture tags `$G` and `$G-tls-none`. About 50 minutes. *If the session stops in this section,* in this
order (a `failed:` line: stop and report):
* `pb $T-7-drop/04-canary-stop` prints three `finished:` lines: go on from the section's `ci` line.
* `pb $T-7-drop/03-tls` prints `finished:`: go on from step 4.
* `pb $T-7-drop/02-drop-rerun` prints `finished:`: run step 2's second line (the `grep` of the gate files; one missing
  for a node: stop and report) and its first line's last `grep` with `02-drop-rerun.txt` in place of `02-drop.txt`, then
  step 3; it prints `interrupted:`: stop and report.
* `pb $T-7-drop/02-drop` prints only `interrupted:` lines: run once `cr -e canary_since=q57-$T-drop -e
  canary_mark=q57-$T-rerun` (each line as the setup says, `RED` allowed only with `coordinator … was unavailable` for
  the nodes restarted so far, and with the exception of "The canaries at an upgrade or a restart"), then
  `ansible-playbook $I playbooks/drop-compat.yml -e lab_canary_since=q57-$T-rerun -e capture_tag=$G >
  $C/$D/02-drop-rerun.txt 2>&1; pr $C/$D/02-drop-rerun.txt` (the nodes already on `NONE` are skipped; expected
  `failed=0`; a refusal or a second interruption: stop and report), then the case above.
* `pb $T-7-drop/02-drop` prints `finished:`: go on from step 2's last `grep` of its first line, then its second line,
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
   ansible-playbook $I playbooks/drop-compat.yml -e lab_canary_since=q57-$T-drop -e capture_tag=$G > $C/$D/02-drop.txt 2>&1; pr $C/$D/02-drop.txt; grep -o '"dse-node-[0-9].lab (dc[12]): [0-9]* repair[^"]*"' $C/$D/02-drop.txt
   grep -h '^RESULT' ../captures/$G/canary-dc-preflight.txt ../captures/$G/canary-after-none-*.txt ../captures/$G/canary-final.txt
   ```
3. The TLS evidence after the flag drop, with the connections each node opened since its `NONE` start, from its log (HCD
   2.0 logs each outbound connection with `successfully connected, … encryption = …`; the playbook reads the rotated log
   too). Expected: `failed=0`; six lines `dse-node-N.lab (cc5): internode_encryption <T>,
   legacy_ssl_storage_port_enabled false, listening on [7000], sees 6 node(s) UN, INFO line absent (not expected);
   captures/…` (`listening on [7000, 7001]`: **(report and continue)**); then six lines `dse-node-N.lab outbound since
   its last start: <a> encrypted, <b> unencrypted; plain to: <list>` with <a> above 0 and, with `rack`, <list> the node
   of the same rack and data center only: `192.168.57.12` for node 1, `192.168.57.11` for node 2, `192.168.57.15` for
   node 4, `192.168.57.14` for node 5, `none` for nodes 3 and 6 (with `all`: `none` for every node, <b> `0`). Another
   list, or <a> `0`: **(report and continue)**.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-none > $C/$D/03-tls-check.txt 2>&1; pr $C/$D/03-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/03-tls-check.txt; grep -o '"dse-node-[0-9].lab outbound[^"]*"' $C/$D/03-tls-check.txt
   ```
4. The final counts, the canaries stopped with their totals since section 3, every node's view, `oom`. Expected:
   `failed=0`; three `failed=0`; three lines `<canary>: totals: … RESULT: …` with `wrong_reads=0` and `cas_wrong=0`,
   `RESULT: GREEN` or `RESULT: RED:` with only `coordinator … was unavailable` reasons (every node was switched and
   restarted on purpose), and with the exception of "The canaries at an upgrade or a restart"; six lines `6 UN; DN: `
   with nothing after `DN:`; the six `oom` lines.
   ```
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL > $C/$D/04-verify.txt 2>&1; pr $C/$D/04-verify.txt
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-stop.yml ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/04-canary-stop${i:+-$i}.txt 2>&1; pr $C/$D/04-canary-stop${i:+-$i}.txt; echo "${i:-local-quorum}: $(grep -hE '^ *(totals|RESULT)' ../captures/$G/canary${i:+-$i}-report-final.txt | paste -sd' ' -)"; done; views 04-views; oom $D
   ```

In the answer: the repair durations per node, step 3's twelve lines, the final canary lines. Leave the cluster as it is.
Then: `ci $T-7-drop $G $G-tls-none`

### 8. The same with `internode_encryption: all` (if your time allows)
Only after `A57: section rack-7-drop` is pushed. If you have less than 4 hours, stop here: go to "End". Otherwise open a
new terminal, type `bash`, go to the repository root and paste the setup's second block with **`T=all`** in its first
line (expected: `settings: internode_encryption all, internode_compression dc, enable_legacy_ssl_storage_port true`).
Then run sections 2, 3, 4, 6 and 7 again, in that order, exactly as written, each with its own directory (`all-2-fresh`,
…: the `D=` lines do it) and its `ci` line (`$T` and `$G` are now `all` and `q57-all`); skip sections 1 and 5, and in
section 6 step 1 run the `cr` line it gives for a skipped section 5. Section 2 step 1 destroys the `rack` cluster. Where
a step says "with `all`", follow it. Skipping section 8 is fine: say so in the answer.

### End
Set the Completeness row of the answer's header, then search the answer file for `{`, `}`, `;` at line ends, `public `,
`private `, `return `, `import `, `new ` (`AGENTS.md`); a hit in a pasted output is fine; one in your own sentences
means code: rewrite it. Leave the last cluster as it is and write which one it is at the end of the answer. Then
(expected: `PUSHED: A57: final`, then `lab 7cd879f`):
```
ci final
```
