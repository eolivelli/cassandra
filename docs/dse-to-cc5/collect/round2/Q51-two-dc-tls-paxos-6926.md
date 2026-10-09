# Q51 — Lab round on DSE 6.9.26: two data centers with internode TLS, the rollback's Paxos steps

**Status: READY (2026-10-09). Run it after A49 (committed): Q51 destroys the Q49 cluster.** Q51 is a checklist: run the
steps in order, exactly as written, copying each command block whole. **If anything differs from the expected result,
stop and report; do not recover or improvise.** Results marked **(report and continue)** are the only exceptions: write
down what you saw and go on. In the answer, for every step: its number, the UTC time (`date -u`) and "as expected" or
what differed.

**What it is for.** Stage 14's two blockers for the runbook's several data centers (decisions 3ap and 3as):
* **B2, internode TLS between data centers**: a fresh DSE 6.9.26 cluster of two data centers (as in Q49) with
  `internode_encryption: dc` (TLS only between data centers), DSE's `enable_legacy_ssl_storage_port: true` (required,
  decision 3ad) and HCD 2.0's `legacy_ssl_storage_port_enabled: false`; `dc2` upgraded, a rollback, `dc2` finished.
  Then, if your time allows, the same with `internode_encryption: all` (section 6).
* **B1, the rollback's Paxos steps** (runbook §4 steps 5 and 6, as written): before the rollback the lab makes open
  Paxos rounds in a keyspace written at `LOCAL_SERIAL` and one written at `SERIAL` (as lab M5 did: proposals written
  into `system.paxos`); the rollback of `dse-node-5` runs `dsepreflight --paxos-rollback` before the restore and the
  reads it lists through `dse-node-4` (a DSE node of `dc2`); after it, every value must be the one the rounds must keep.
* **T2 with `dc`** (decision 3at): with `dc`, only the DSE nodes of the other data center are expected to see a
  rolled-back node `DN` when DSE's legacy port is off. Section 4 checks it: the legacy port off, a second rollback, and
  only the DSE nodes that show the node `DN` restarted.
* Cheap extras: the canary at `QUORUM` and at `EACH_QUORUM` beside the one at `LOCAL_QUORUM`; a packet capture of the
  forwarding inside `dc2` (DSE's forwarder towards upgraded nodes) and of the rolled-back node's handshakes (which peer
  dials with which handshake).

Expected throughout: no failed request and no wrong read in the three canaries; only the nodes being switched or
restarted on purpose may be unavailable (each step names them).

**Not in Q51:** `rack` across data centers, and `dc1`'s upgrade and the flag drop with internode TLS (Q49 ran them
without TLS; with TLS they stay open, decision 3as); the golden bytes of DSE's `FWD_TO` (encrypted across data centers
with `dc` and `all`); M2 and M3 across data centers beyond the canaries; the placement check on replication factors 1
and 2; the seeds test; the held hints per DSE node.

**Build and lab.** No new build: Q49's tarball (section 0 checks that the branch has no code change since and that the
tarball is still Q49's). Lab commit `0deb724` (the lab's master; it has the Paxos playbook, T2 and the canary
instances). The submodule pointer of the branch stays where it is: the setup checks `0deb724` out by hand. **Never run
`git submodule update` after the setup's first block.** Every `pull` below runs with `-c submodule.recurse=false`.
`git status` shows `docs/dse-to-cc5/lab` as modified: never add or commit it.

**Answer** in `collect/answers/A51-two-dc-tls-paxos-6926.md`, header from `collect/ANSWER-TEMPLATE.md` (questionnaire
`Q51-two-dc-tls-paxos-6926.md`; DSE version `6.9.26` with its tag and DSE commit; secondary version: HCD 2.0 at
`48749214c4f`, Q49's build; comparison baseline n/a (lab run); Completeness: the sections answered), then one section
per section of Q51. Every command writes its output into the capture directory; a summary in the answer never replaces
the file. No passwords in committed files. Facts only, no DSE code. Command lines may be longer than the text: copy them
whole.

### Host memory (`AGENTS.md`, "The lab host")
Run no other heavy workload on the host. The seven VMs take 13312 MB. `mem <dir> <minimum>` saves `free -m`, prints it
and prints `MEMORY OK` or `MEMORY LOW: stop`. The minimum is `17408` before the VMs are created and `2048` while they
run. On `MEMORY LOW: stop`: close other workloads, run the same `mem` line once more; still low: stop and report.

### Setup
Once, from the repository root. Expected last line: `0deb724`. Otherwise stop and report.
```
git fetch && git checkout dse-to-cc5 && git -c submodule.recurse=false pull && git submodule update --init docs/dse-to-cc5/lab && git -C docs/dse-to-cc5/lab fetch -q origin && git -C docs/dse-to-cc5/lab checkout -q 0deb7241f52b7b3919470065d93afba0e8c4c159 && git -C docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```

In every terminal you use, from the repository root, type `bash` and Enter first, then paste this block. **`T=dc`**
in its first line is the TLS setting of the cluster: `dc` for sections 0 to 5; section 6 says when to use `T=all`.
```
T=dc; cd docs/dse-to-cc5/lab/ansible
export DSE_VERSION=6.9.26 LAB_TOPOLOGY=two-dc LAB_MEM=2048 TOOLS_MEM=1024 LAB_OFFHEAP_RESERVE_MB=1280 LAB_INTERNODE_COMPRESSION=dc LAB_CANARY_CONSISTENCY=LOCAL_QUORUM LAB_CANARY_LWT_KEYS=50 ANSIBLE_TIMEOUT=60 LAB_INTERNODE_ENCRYPTION=$T LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true
unset LAB_NODES LAB_CPUS LAB_BOX LAB_SUBNET LAB_PREFIX LAB_LIBVIRT_URI LAB_CANARY_TABLE CC5_NODES CC5_TARBALL CC5_VERSION REF_ENABLED TOOLS_ENABLED TOOLS_NODES TOOLS_CPUS LAB_CANARY_LOCAL_DC LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED
I="-i inventories/vagrant/hosts.yml"; R=$(cd ../../../.. && pwd); C=$R/docs/dse-to-cc5/collect/answers/captures/q51-6926; K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519; G=q51-$T; SC='{"lab_rollback_paxos_serial_consistency": ["lab=LOCAL_SERIAL", "paxos_local=LOCAL_SERIAL", "paxos_serial=SERIAL"]}'
on() { local node=$1; shift; ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "$@"; }
nt() { local node=$1 prod=$2; shift 2; timeout 120 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i $K vagrant@192.168.57.1$node "sudo /opt/$prod/bin/nodetool $*"; }
pr() { grep -E '^[A-Za-z0-9.-]+ +: ok=' "$1" | awk '{h++} /(failed|unreachable)=[1-9]/ {b = b " " $1} END {print "recap: " h " host line(s), " (b ? "FAILED or UNREACHABLE:" b : "failed=0, unreachable=0")}'; }
pb() { for f in $C/$1*.txt; do [ -e "$f" ] || continue; if ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $f"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $f"; else echo "finished: $f"; fi; done; }
mem() { mkdir -p $C/$1; free -m > $C/$1/host-free.txt; cat $C/$1/host-free.txt; awk -v min=$2 '/^Mem:/ {a=$7} END {print ((a >= min) ? "MEMORY OK" : "MEMORY LOW: stop")}' $C/$1/host-free.txt; }
oom() { mkdir -p $C/$1; for n in 1 2 3 4 5 6; do c=$(on $n 'grep "^oom_kill " /proc/vmstat | cut -d" " -f2'); echo "node $n: kernel OOM kills ${c:-? (ssh failed)}"; [ "${c:-0}" = 0 ] || on $n 'sudo dmesg -T | grep -i "killed process"'; done | tee $C/$1/oom.txt; }
lab() { [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 0deb724 ] && echo "lab 0deb724" || echo "LAB NOT AT 0deb724: stop"; }
cr() { for i in "" quorum each-quorum; do m=$(mktemp); f=$C/$D/canary${i:+-$i}-$(date -u +%H%M%S).txt; ansible-playbook $I playbooks/canary-report.yml -e capture_tag=$G ${i:+-e canary_instance=$i} "$@" > $f 2>&1; r=$(find ../captures/$G -maxdepth 1 -name "canary${i:+-$i}-report-2*.txt" -newer $m | sort | tail -1); rm -f $m; echo "${i:-local-quorum}: $(pr $f | cut -d' ' -f2-) ${r:+$(grep -hE '^ *(totals|RESULT)' $r | paste -sd' ' -)}${r:-NO NEW REPORT}"; done; }
ci() { local d=$1 t m="A51: section $1"; shift; [ $d = final ] && m="A51: final"; for t in "$@"; do mkdir -p $C/$d/lab/$t && cp -r ../captures/$t/. $C/$d/lab/$t/ || { echo "CAPTURES MISSING: $t: stop"; return 1; }; done; find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \; ; git -C ../.. add collect/answers/A51-two-dc-tls-paxos-6926.md collect/answers/captures/q51-6926 && git -C ../.. commit -q -m "$m" && { git -C ../.. push -q || { git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash && git -C ../.. push -q; }; } && echo "PUSHED: $m"; lab; }
mkdir -p $C; touch $C/../../A51-two-dc-tls-paxos-6926.md; lab; echo "TLS setting: $T"; ls -d $R/AGENTS.md $C
```
Expected: `lab 0deb724`, `TLS setting: dc` (`all` in section 6), then the paths of `AGENTS.md` and of the capture
directory. `pr <file>` prints one line for the recaps of a playbook's output: `recap: <n> host line(s), failed=0,
unreachable=0` (below, "`failed=0`" means this line), or `… FAILED or UNREACHABLE: <hosts>`. Nodes as in Q49:
`dse-node-1..3` in `dc1` (192.168.57.11 to .13), `dse-node-4..6` in `dc2` (.14 to .16); in each data center the first
two nodes in `rack1`, the third in `rack2`; seeds `dse-node-1` and `dse-node-4`. Helpers: `on`, `nt`, `pb`, `mem`, `oom`
as in Q49 (**`oom` expected every time: exactly six lines `node N: kernel OOM kills 0`; anything else: stop and
report**). Each section sets `D=<its directory>` in its first block (the blocks write there); after a restart, set it
again before going on (`D=<the section's directory>`).
* `cr <options>` reports the three canaries (the default one at `LOCAL_QUORUM`, the instances `quorum` and
  `each-quorum`) with the options given and prints one line each: `local-quorum: 1 host line(s), failed=0,
  unreachable=0 totals: … RESULT: …`, `quorum: …`, `each-quorum: …` (`NO NEW REPORT` or `FAILED` in a line: stop and
  report). Expected unless a step says otherwise: in each line `write_failures=0, read_failures=0,
  wrong_reads=0` and `cas_failures=0, cas_wrong=0`; `RESULT: GREEN`, or `RESULT: RED:` with only `coordinator
  dse-node-N.lab was unavailable N time(s)` for the nodes the step names. Anything else: stop and report (a failed
  request: also save the host's kernel log for the window, `AGENTS.md`).
* `ci <section> [<capture tags>]`: as in Q49, commits as `A51: section <section>`. **Expected: `PUSHED: A51: section
  <section>`, then `lab 0deb724`.** Write the section's part of the answer before running it.

**Stop and report** means: run `oom $D`; save the host's kernel log if a request failed (`AGENTS.md`); write the answer
up to that step; run the section's `ci` line; then stop.
Never destroy, restart or roll back anything because of a stop.

### If your session stops (restart block)
New terminal, `bash`, repository root, the setup's second block (with the `T=` of the section you were in), then:
```
git -C ../.. -c submodule.recurse=false pull -q --rebase --autostash; git -C $R/docs/dse-to-cc5/lab checkout -q 0deb7241f52b7b3919470065d93afba0e8c4c159; lab; git -C ../.. status -sb | head -1; git -C ../.. status --short collect/answers; git -C ../.. log -3 --format='%cI %s' -- collect/answers/A51-two-dc-tls-paxos-6926.md collect/answers/captures/q51-6926
```
Expected: `lab 0deb724`, the branch line without `[ahead N]` (with it: `git -C ../.. push -q` once and the restart
line again; still ahead: stop and report). The newest `A51: section <section>` line is the last section committed: go
on with the next section, from its line "If the session stops". **Never run a rollback (`rollback-node.yml`) a second
time:** if a section stops in its rollback step, stop and report. The VMs and the canaries keep running meanwhile.

---

### 0. The build, the old cluster (no VMs)
`D=0-build`. About 5 minutes. *If the session stops in this section:* start it again.

1. Destroy the Q49 cluster, then memory. Expected: `Lab destroyed.`; `0`; `MEMORY OK` with 17408.
   ```
   D=0-build; mkdir -p $C/$D; ../test-env/scripts/destroy.sh 2>&1 | tail -1; virsh -c qemu:///system list --all --name | grep -c '^dselab_'; mem $D 17408
   ```
2. The branch has no code change since Q49's build, and the lab's tarball is still Q49's. Expected: `no code change
   since 48749214c4f`, then `e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1` with the tarball's path,
   then `1`. `CODE CHANGED`, another checksum or `0`: stop and report (we send a rebuild block).
   ```
   git -C $R fetch -q https://github.com/eolivelli/cassandra.git dse-to-cc5-integration && git -C $R diff --quiet 48749214c4f FETCH_HEAD -- src test build.xml conf bin tools pylib redhat debian && echo "no code change since 48749214c4f" || echo "CODE CHANGED"
   sha256sum artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | tee $C/$D/sha256.txt; tar tzf artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | grep -c 'tools/bin/dsepreflight$'
   ```

In the answer: the two lines. Then: `ci 0-build`

### 1. A fresh cluster with internode TLS (`$T`), the data set, the Paxos keyspaces, the preflight
`D=$T-1-fresh`, capture tags `$G-preflight` and `$G-tls-dse`. About 60 minutes.
*If the session stops in this section,* in this order (a `failed: …` line: stop and report):
* `pb $T-1-fresh/04-preflight` prints `finished:`: go on from step 4's `echo "nodes with INTERNODE_TLS…` line, then step
  5.
* `pb $T-1-fresh/04-repair` prints `finished:`: go on from step 4's preflight line.
* `pb $T-1-fresh/03-verify` prints `finished:`: go on from step 4.
* `pb $T-1-fresh/03-paxos-schema` prints `finished:`: go on from step 3's `m1-prepare.yml` line.
* `pb $T-1-fresh/03-dataset` prints `finished:`: go on from step 3's `paxos-rounds.yml` line (no `03-paxos-schema` file
  yet; with one but not `finished:`: stop and report).
* `pb $T-1-fresh/01-e2e` prints `finished:`: go on from step 2.
* otherwise: start from step 1 (it destroys the VMs first).

1. Memory, then the VMs (`<path>`: the directory of your DSE 6.9.26 tarball). Expected: `Lab destroyed.`; `MEMORY OK`
   with 17408; then the e2e file contains `SUCCESS — DSE 6.9.26 deployed.` and every recap has `failed=0` and
   `unreachable=0`; the last line printed is `1`.
   ```
   D=$T-1-fresh; ../test-env/scripts/destroy.sh 2>&1 | tail -1; mem $D 17408
   ```
   ```
   DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz ../test-env/scripts/e2e.sh 2>&1 | tee $C/$D/01-e2e.txt; pr $C/$D/01-e2e.txt; grep -c 'topology two-dc' $C/$D/01-e2e.txt
   ```
2. The cluster is up, with TLS. Expected: `node 1 sees UN: 6`, `node 4 sees UN: 6`; the six `oom` lines; `MEMORY OK`
   with 2048; then node 1's `server_encryption_options` with `internode_encryption: <T>` (`dc` or `all`, as `T`),
   `enable_legacy_ssl_storage_port: true`, `require_client_auth: true`, `require_endpoint_verification: true`, the two
   `.p12` stores; then two `LISTEN` lines, on `192.168.57.11:7000` and `192.168.57.11:7001` (one line, on `:7001`
   only: **(report and continue)**).
   ```
   for n in 1 4; do echo "node $n sees UN: $(nt $n dse status | tee $C/$D/02-status-n$n.txt | grep -c '^UN')"; done; oom $D; mem $D/vms 2048
   on 1 "sudo awk '/^server_encryption_options:/ {b=1; print; next} b && /^[^ #]/ {b=0} b' /opt/dse/resources/cassandra/conf/cassandra.yaml | grep -v password" | tee $C/$D/02-tls-yaml-n1.txt; on 1 'sudo ss -tlnH "( sport = :7000 or sport = :7001 )"' | tee -a $C/$D/02-tls-yaml-n1.txt
   ```
3. The data set, the Paxos keyspaces, NodeSync off, the counts. Expected: `failed=0` in the four recaps; the `paxos`
   lines `PASS  keyspace paxos_local replication ({'class': 'org.apache.cassandra.locator.NetworkTopologyStrategy',
   'dc1': '3', 'dc2': '3'})`, the same for `paxos_serial`, and `RESULT: 2 passed, 0 failure(s), 0 known issue(s)`;
   then the 24 count lines of Q49 section 1 step 4 (each of the eight tables three times, the same number in the three:
   `types_all` 300, `wide` and `wide_by_v` 5000, `ttl_tomb` 147, the four others 100).
   ```
   ansible-playbook $I playbooks/dataset.yml > $C/$D/03-dataset.txt 2>&1; pr $C/$D/03-dataset.txt
   ansible-playbook $I playbooks/paxos-rounds.yml -e paxos_step=schema -e paxos_target=dse-node-5.lab -e capture_tag=$G > $C/$D/03-paxos-schema.txt 2>&1; pr $C/$D/03-paxos-schema.txt; grep -E '^(PASS|FAIL|RESULT)' ../captures/$G/paxos-schema.txt
   ansible-playbook $I playbooks/m1-prepare.yml > $C/$D/03-m1-prepare.txt 2>&1; pr $C/$D/03-m1-prepare.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL > $C/$D/03-verify.txt 2>&1; pr $C/$D/03-verify.txt; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/$D/03-verify.txt
   ```
4. The full repair, then the preflight. Expected: `failed=0` twice; six repair lines as in Q49; six lines
   `dse-node-N.lab (dcX/rackY): exit=0; ['Result: READY (0 blocking, …)']`; the aggregate with `Reports read: 6, in 2
   data centers` and `Result: READY`; then `nodes with INTERNODE_TLS: 6` (with the legacy port set, the finding is a
   warning with the settings to carry, decision 3am; `BLOCKING` or a number other than 6: stop and report); the six
   `oom` lines. Other warnings as in Q49 (`AUTH_CONFIG_CHANGE`, `PROXY_GRANT`, maybe `SSTABLE_WITHOUT_TOC`); any other:
   **(report and continue)**.
   ```
   ansible-playbook $I playbooks/dse-repair.yml -e dse_repair_runbook=true -e capture_tag=$G > $C/$D/04-repair.txt 2>&1; pr $C/$D/04-repair.txt; grep -o '"dse-node-[0-9].lab (dc[12]): [^"]*"' $C/$D/04-repair.txt
   ansible-playbook $I playbooks/dse-preflight.yml -e capture_tag=$G-preflight > $C/$D/04-preflight.txt 2>&1; pr $C/$D/04-preflight.txt; grep -o '"dse-node-[0-9].lab (dc[12]/rack[12]): [^"]*"' $C/$D/04-preflight.txt; grep -E 'Reports read|^Result' ../captures/$G-preflight/aggregate.txt
   echo "nodes with INTERNODE_TLS: $(grep -l 'WARN.*INTERNODE_TLS\|\[INTERNODE_TLS\]' ../captures/$G-preflight/preflight-dse-node-*.lab.txt | wc -l)"; grep -h 'INTERNODE_TLS' ../captures/$G-preflight/preflight-dse-node-1.lab.txt | head -3; oom $D
   ```
5. The TLS evidence, every node on DSE. Expected: `failed=0`; six lines `dse-node-N.lab (dse 6.9.26):
   internode_encryption <T>, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN,
   connected to <list>; captures/…` (the lists: no expectation, they are what the capture is for).
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-dse > $C/$D/05-tls-check.txt 2>&1; pr $C/$D/05-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/05-tls-check.txt
   ```

In the answer: the replication lines, the aggregate, the `INTERNODE_TLS` lines, step 5's six lines. Then:
`ci $T-1-fresh $G-preflight $G-tls-dse`

### 2. The canaries; `dse-node-5` and `dse-node-6` upgraded; TLS and forwarding with `dc2` partly upgraded
`D=$T-2-dc2`, capture tags `$G` and `$G-tls-mixed`. About 40 minutes.
*If the session stops in this section,* in this order (a `failed: …` line: stop and report):
* `pb $T-2-dc2/05` prints `finished:`: go on from step 6.
* `pb $T-2-dc2/04-upgrade` prints `finished:`: go on from step 4's `grep` line, then step 5.
* `pb $T-2-dc2/04-upgrade` prints `interrupted:`: run `D=$T-2-dc2; rm -f ../captures/$G/canary-after-dse-node-*.txt;
  cr -e canary_mark=q51-rerun` (RED allowed only for `dse-node-5` or `dse-node-6`), then step 4's block with
  `-e lab_canary_since=q51-rerun` added to the `upgrade-cluster.yml` line.
* `pb $T-2-dc2/03-paxos-before` prints `finished:`: go on from step 4.
* `pb $T-2-dc2/02-canary` prints three `finished:` lines: go on from step 3.
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048.
   ```
   D=$T-2-dc2; mem $D 2048
   ```
2. The three canaries (`LOCAL_QUORUM` with conditional updates at `LOCAL_SERIAL` in `lab.canary`; `QUORUM` and
   `EACH_QUORUM` with conditional updates at `SERIAL` in `paxos_serial.canary`). Expected: three `failed=0`; the `grep`
   prints `consistency LOCAL_QUORUM, table lab.canary, keys 500`, `consistency QUORUM, table paxos_serial.canary, keys
   500`, `consistency EACH_QUORUM, table paxos_serial.canary, keys 500`, the `conditional updates` lines (serial
   consistency `LOCAL_SERIAL`, `SERIAL`, `SERIAL`) and three `RESULT: GREEN`.
   ```
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/02-canary${i:+-$i}.txt 2>&1; pr $C/$D/02-canary${i:+-$i}.txt; grep -oE '"(consistency|conditional updates|RESULT)[^"]*"' $C/$D/02-canary${i:+-$i}.txt; done
   ```
3. Before `dse-node-5`'s upgrade: in `paxos_local`, partition 30 committed (777, then 1000), then 777 accepted again on
   `dse-node-5` alone with a newer ballot (it goes into the snapshot of its upgrade). Expected: `failed=0`; `PASS  C:
   777 inserted through dse-node-4.lab(dse) (True)`, `PASS  C: 1000 committed …`, then the `system.paxos` rows of the
   six nodes, where only `dse-node-5.lab` has a `proposal` (version 1536 on DSE 6.9.26, where 6.8.65 wrote 1024; a few
   dozen bytes) newer than its `commit_at`; `RESULT: 2 passed, 0 failure(s), 0 known issue(s)`.
   ```
   ansible-playbook $I playbooks/paxos-rounds.yml -e paxos_step=before -e paxos_target=dse-node-5.lab -e capture_tag=$G > $C/$D/03-paxos-before.txt 2>&1; pr $C/$D/03-paxos-before.txt; sed -n '/^PASS/,/^RESULT/p' ../captures/$G/paxos-before.txt
   ```
4. `dse-node-5`, then `dse-node-6` (the plan takes the non-seed nodes of `dc2` first; `dse-node-4`, the seed, stays on
   DSE, so that a DSE node of `dc2` coordinates the rollback's `LOCAL_SERIAL` reads). About 12 minutes. Expected:
   `failed=0`; `Upgraded 2 node(s): ['dse-node-5.lab', 'dse-node-6.lab']`; three `RESULT: GREEN`.
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=2 -e capture_tag=$G > $C/$D/04-upgrade.txt 2>&1; pr $C/$D/04-upgrade.txt
   grep -o '"Upgraded[^"]*' $C/$D/04-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-dse-node-{5,6}.lab.txt
   ```
5. The TLS evidence with `dc2` partly upgraded. The playbook asserts, on each upgraded node, the connections the
   pairs' encryption gives (with `dc`: the `dc1` DSE nodes encrypted on `ssl_storage_port`, `dse-node-4` plain on
   `storage_port`; with `all`: every DSE node encrypted). Expected: `failed=0`; four DSE lines as in section 1 step 5;
   two lines `dse-node-5.lab (cc5): internode_encryption <T>, legacy_ssl_storage_port_enabled false, listening on
   [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from <addresses> on 7001 and to <list>`
   (and `dse-node-6.lab`), where `connected from` lists `192.168.57.11 192.168.57.12 192.168.57.13` with `dc` (and
   `192.168.57.14` too with `all`).
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-mixed > $C/$D/05-tls-check.txt 2>&1; pr $C/$D/05-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/05-tls-check.txt
   ```
6. The forwarding check (writes at `EACH_QUORUM` and `ALL` through every node, read back through the other data center)
   with `dc2` partly upgraded: `dse-node-4` (DSE) can forward a `dc1` coordinator's write to the upgraded nodes. With
   `dc` only, a capture on nodes 5 and 6 (plain inside `dc2`) counts the forwarded writes that carry `FWD_FRM`.
   Expected: `failed=0` (with `dc`, also for the two capture runs); `RESULT: 25 passed, 0 failure(s), 0 known
   issue(s)`; with `dc`, two blocks with lines `192.168.57.14 -> 192.168.57.15:7000  <N> packet(s) with FWD_FRM` (and
   `… -> 192.168.57.16:7000`), N above 0 (DSE's forwarder towards an upgraded node; lines from .15 or .16 towards .14
   are the upgraded nodes forwarding to DSE). No line from .14: **(report and continue)**. With `all`, skip the first
   and last lines of the block (run only the `forwarding-check.yml` line).
   ```
   ansible-playbook $I playbooks/capture-start.yml -e capture_tag=$G-fwd -e capture_snaplen=1024 --limit dse-node-5.lab,dse-node-6.lab > $C/$D/06-capture-start.txt 2>&1; pr $C/$D/06-capture-start.txt
   ansible-playbook $I playbooks/forwarding-check.yml -e capture_tag=$G > $C/$D/06-fwd.txt 2>&1; pr $C/$D/06-fwd.txt; grep -h '^RESULT: [0-9]' ../captures/$G/forwarding-check.txt
   ansible-playbook $I playbooks/capture-stop.yml -e capture_tag=$G-fwd --limit dse-node-5.lab,dse-node-6.lab > $C/$D/06-capture-stop.txt 2>&1; pr $C/$D/06-capture-stop.txt; for n in 5 6; do python3 playbooks/files/pcap_handshakes.py ../captures/$G-fwd/$G-fwd-dse-node-$n.lab.pcap --count FWD_FRM | tee $C/$D/06-fwd-frm-n$n.txt; done
   ```
7. The canaries since the start, a mark for section 3, `oom`. Expected: three lines as the setup says, RED allowed only
   for `dse-node-5` and `dse-node-6`; the six `oom` lines.
   ```
   cr -e canary_mark=q51-open; oom $D
   ```

In the answer: the `Upgraded` line, step 5's lines, the forwarding result and the `FWD_FRM` counts, the canary lines.
In the answer, with `dc`, also each pcap file's size and sha256 (`ls -l ../captures/$G-fwd/*.pcap; sha256sum
../captures/$G-fwd/*.pcap`); keep the files until A51 is reviewed. Then: `ci $T-2-dc2 $G $G-tls-mixed` (the pcap files
stay in the lab's `captures/`; the counts above are committed)

### 3. Open Paxos rounds; the rollback of `dse-node-5` with steps 5 and 6 (B1) and internode TLS (B2)
`D=$T-3-rollback`, capture tags `$G` and `$G-tls-after`. About 40 minutes.
*If the session stops in this section,* in this order (a `failed: …` line: stop and report):
* `pb $T-3-rollback/06-verify` prints `finished:`: go on from step 5's `cr` line.
* `pb $T-3-rollback/05` prints `finished:`: go on from step 5.
* `$C/$T-3-rollback/03-rollback-start.txt` exists and `pb $T-3-rollback/04-rollback` does not print `finished:`:
  stop and report. Never run the rollback again.
* `pb $T-3-rollback/04-rollback` prints `finished:`: run step 3's fourth line (the one starting with `grep`) and, with
  `dc`, its last line (the capture stop), then go on from step 4. Never run its second line again. If `04a-rollback-end.txt` is missing, write
  `date -u -r $C/$D/04-rollback.txt '+%F %T'` in the answer as the end time.
* `pb $T-3-rollback/02-paxos-open` prints `finished:`: go on from step 2's `sed` line (its `cr` line saves the mark
  step 5 counts from), then step 3.
* `$C/$T-3-rollback/02-paxos-open.txt` exists (no `finished:`): stop and report (the open step runs once).
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048.
   ```
   D=$T-3-rollback; mem $D 2048
   ```
2. The open rounds (`dse-node-5` runs HCD 2.0). The playbook first stops `dse-node-4` (the witness: it misses the next
   commit of partition 30, as node 1 did at M5), commits 2000 on partition 30 through `dse-node-6`, starts
   `dse-node-4` again, then in both keyspaces makes partition 10 (X accepted again by a quorum that includes
   `dse-node-5`) and partition 20 (X accepted by `dse-node-5` alone). About 6 minutes. Expected: `failed=0`; the
   `open-c` file with `PASS  C: 2000 committed through dse-node-6.lab(hcd) while dse-node-4.lab is down (True)`, `PASS
   C: LOCAL_SERIAL read through dse-node-6.lab(hcd) ((2000, 'new'))`, `RESULT: 2 passed, …`; the `open-qm` file with
   eight `PASS` lines and `RESULT: 8 passed, 0 failure(s), 0 known issue(s)`, and after each `==` line the six rows,
   where the nodes named in the `==` line (`['dse-node-5.lab', 'dse-node-4.lab']` for `paxos_local Q`;
   `['dse-node-5.lab', 'dse-node-4.lab', 'dse-node-1.lab', 'dse-node-2.lab']` for `paxos_serial Q`;
   `['dse-node-5.lab']` for both `M`) have a `proposal` newer than their `commit_at` (versions: 1536 on the DSE nodes
   of 6.9.26, 12 on HCD 2.0). Then the canaries since section 2:
   RED allowed only for `dse-node-4` (stopped by this step).
   ```
   ansible-playbook $I playbooks/paxos-rounds.yml -e paxos_step=open -e paxos_target=dse-node-5.lab -e capture_tag=$G > $C/$D/02-paxos-open.txt 2>&1; pr $C/$D/02-paxos-open.txt
   sed -n '/^PASS/,/^RESULT/p' ../captures/$G/paxos-open-c.txt; sed -n '/^PASS/,/^RESULT/p' ../captures/$G/paxos-open-qm.txt
   cr -e canary_since=q51-open -e canary_mark=q51-rollback
   ```
3. **The rollback of `dse-node-5`** (once): the runbook's T0, T1 and T3, and steps 5 and 6 before the restore
   (`dsepreflight --paxos-rollback` on the node with `--snapshot` of this rollback and the serial consistency of each
   keyspace: `lab` and `paxos_local` written at `LOCAL_SERIAL`, `paxos_serial` at `SERIAL`; both files of reads through
   `dse-node-4`, a DSE node of `dc2`). With DSE's legacy port, T2 does not apply (runbook §4). With `dc`, a capture on
   `dse-node-5` around it. About 5 minutes. Expected:
   * `failed=0` (with `dc`, also in the two capture recaps);
   * the step 5 lines: `"exit=0"` and `"Result: READS_LISTED (<n> partitions with an open round; reads listed: <a> at
     SERIAL, <b> at LOCAL_SERIAL; 0 need no read, 0 cannot be protected, 0 need their serial consistency, 0 to check, 0
     to handle by hand)"`; then two step 6 lines `"via dse-node-4.lab (192.168.57.14): <a> reads, <a> results, 0 error
     line(s)"` and the same with `<b>`;
   * `T0 start_native_transport was true, set to false`, `T1 statusbinary not running`, `listening on ssl_storage_port
     7001: the case of runbook section 4 does not apply`, `LISTEN` lines on `192.168.57.15:7001` and (expected)
     `:7000` (no `:7000` line: **(report and continue)**);
   * `every node sees every node UN: [<the six nodes>]; polls until this node's view showed every node UN …, by data
     center: ['dc1 dse-node-1.lab <n>', …, 'dc2 dse-node-6.lab <n>']`: the polls are the T2 facts (1 = `UN` at the
     first poll; more: that node's view did not yet show every node `UN`), **(report and continue)** whatever they are.

   A failed step 5 (`exit=1`, or a keyspace named in the report that is not one of the three) or step 6: stop and
   report; never run the rollback again, never start DSE or HCD 2.0 by hand. With `all`, skip the first and last lines
   of the block.
   ```
   ansible-playbook $I playbooks/capture-start.yml -e capture_tag=$G-rb -e capture_snaplen=256 --limit dse-node-5.lab > $C/$D/03-capture-start.txt 2>&1; pr $C/$D/03-capture-start.txt
   date -u '+%F %T' | tee $C/$D/03-rollback-start.txt; ansible-playbook $I playbooks/rollback-node.yml -e target=dse-node-5.lab -e lab_rollback_client_port_closed=true -e lab_rollback_paxos=true -e "$SC" -e capture_tag=$G > $C/$D/04-rollback.txt 2>&1; pr $C/$D/04-rollback.txt
   date -u '+%F %T' | tee $C/$D/04a-rollback-end.txt
   grep -E '^ +"(exit=|Result: |via dse|T0 |T1 |listening on|internode_encryption |LISTEN|dc[12] dse-node|this node in)|"msg": "(dse-node-[0-9].lab (restarted at|shows)|T2 skipped|every node sees)' $C/$D/04-rollback.txt | cut -c1-400
   ansible-playbook $I playbooks/capture-stop.yml -e capture_tag=$G-rb --limit dse-node-5.lab > $C/$D/04-capture-stop.txt 2>&1; pr $C/$D/04-capture-stop.txt
   ```
4. The values after the rollback, per data center. Expected: `failed=0`; 47 `PASS` lines: `paxos_local` partitions 10,
   20 and 30 read at `LOCAL_SERIAL` through `dse-node-4`, `-5` and `-6` (`dc2`): `(555, 'X')` for 10 (a value accepted
   by a quorum is not lost), `(666, 'Y')` for 20 and `(2000, 'new')` for 30 (no stale proposal comes back); a
   conditional update through each, then the row at `ALL`; `paxos_serial` partitions 10 and 20 at `SERIAL` through the
   six nodes, `(555, 'X')` and `(666, 'Y')`, the same updates; `RESULT: 47 passed, 0 failure(s), 0 known issue(s)`.
   **Any `FAIL` line is the anomaly the runbook's steps prevent: stop and report.**
   ```
   ansible-playbook $I playbooks/paxos-rounds.yml -e paxos_step=check -e paxos_target=dse-node-5.lab -e capture_tag=$G > $C/$D/05-paxos-check.txt 2>&1; pr $C/$D/05-paxos-check.txt; grep -E '^(PASS|FAIL|RESULT)' ../captures/$G/paxos-check.txt
   ```
5. After the rollback: verify, the canaries, the logs, the TLS evidence. Expected:
   * verify `failed=0`;
   * `cr`: RED allowed only for `dse-node-5`;
   * m1-logs: as in Q49 section 3 step 3 (decision 3al), here with **one** upgraded peer (`dse-node-6`): `failed=1` on
     `dse-node-5.lab` only, the only failed task `Assert no DSE node logged a handshake error`, node 5's file with
     `handshake_errors=1` and one ERROR message, `InboundHandshakeHandler… Unexpected error while negotiating internode
     protocol handshake`; or `failed=0` (no such line: our 6.8.65 run with `all` had none): fine too.
     `handshake_errors=` above 1, another ERROR message, or a failure on another node: stop and report;
   * the TLS check: `failed=0`; `dse-node-6.lab (cc5)` as in section 2 step 5 (with `all`, `192.168.57.15` too in
     `connected from`); five DSE lines, `dse-node-5.lab (dse 6.9.26)` included, each with its `connected to` list:
     **(report and continue)**, they are the T2 facts (on which port each DSE node of each data center reaches
     `dse-node-5` now: `192.168.57.15:7000` or `:7001`);
   * with `dc`, the capture: the connections to and from `dse-node-5` since the rollback started, then a count line.
     Expected: from `192.168.57.16` (HCD 2.0) one line with `word 0x6e0c6e11: version 110, range 12..110` (its first
     dial with the 4.0 handshake, decision 3al) and later lines with `word 0x00000b…: version 11, no range`; from
     `.11`, `.12`, `.13` (`dc1`) `TLS handshake` lines; from `.14` lines with other words (DSE to DSE): **(report and
     continue)**, the lines are the facts; more than one `0x6e0c6e11` line from `.16`, or one from another address:
     write it at the top of the answer's section 3 and go on. With `all` there is no capture: skip the `python3` line
     (not the `oom` line after it).
   ```
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL > $C/$D/06-verify.txt 2>&1; pr $C/$D/06-verify.txt
   cr -e canary_since=q51-rollback -e canary_mark=q51-reupgrade
   ansible-playbook $I playbooks/m1-logs.yml -e capture_tag=$G/logs-rollback -e "m1_since=\"$(cat $C/$D/03-rollback-start.txt)\"" 2>&1 | tee $C/$D/06-m1-logs.txt | grep -E '^dse-node-[1-6]\.lab +:'; awk '/^TASK \[/ {t = $0} /^(fatal|failed):/ {print substr(t, 1, 80); print substr($0, 1, 80)}' $C/$D/06-m1-logs.txt; grep -E 'handshake_errors|^ +[0-9]+ ' ../captures/$G/logs-rollback/logs-dse-node-5.lab.txt
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-after > $C/$D/06-tls-check.txt 2>&1; pr $C/$D/06-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/06-tls-check.txt
   python3 playbooks/files/pcap_handshakes.py ../captures/$G-rb/$G-rb-dse-node-5.lab.pcap --since "$(cat $C/$D/03-rollback-start.txt)" --accepted | tee $C/$D/06-handshakes.txt | grep -v TLS; tail -1 $C/$D/06-handshakes.txt
   oom $D
   ```

In the answer: the rollback's start and end, the step 5 and 6 lines, the T lines with the polls, the 47 results (or the
`FAIL` lines), the canary lines, the m1-logs result, the TLS lines, the handshake lines, and with `dc` the pcap's size
and sha256 (`ls -l ../captures/$G-rb/*.pcap; sha256sum ../captures/$G-rb/*.pcap`; keep the file until A51 is reviewed).
Then (the pcap stays in the lab's `captures/`; the listing above is committed): `ci $T-3-rollback $G $G-tls-after`

### 4. T2 with `dc`: DSE's legacy port off, a second rollback (only with `T=dc`)
`D=dc-4-t2`, capture tag `$G`. About 50 minutes. With `T=all`, skip this section.
*If the session stops in this section,* in this order (a `failed: …` line: stop and report):
* `pb dc-4-t2/05-verify` prints `finished:`: go on from step 5's `cr` line.
* `pb dc-4-t2/05-paxos-check` prints `finished:`: go on from step 5's `verify.yml` line.
* `$C/dc-4-t2/04-rollback-start.txt` exists and `pb dc-4-t2/04-rollback` does not print `finished:`: stop and report.
* `pb dc-4-t2/04-rollback` prints `finished:`: run step 4's `grep` line, then go on from step 5.
* `pb dc-4-t2/03-reupgrade` prints `finished:`: go on from step 3's `grep` line (then its `cr` line), then step 4.
  Never run step 3's first line again (it would upgrade `dse-node-4`).
* `pb dc-4-t2/03-reupgrade` prints `interrupted:`: `D=dc-4-t2; cr -e canary_since=q51-reupgrade2 -e
  canary_mark=q51-rerun` (RED allowed only for `dse-node-5`), then step 3's block with `-e lab_canary_since=q51-rerun`
  in place of `-e lab_canary_since=q51-reupgrade2`.
* `pb dc-4-t2/02-legacy-off` prints `finished:`: go on from step 2's second line, then step 3.
* otherwise: from step 1 (step 2 changes only the nodes still to change).

Decision 3at: after a rollback with internode TLS on DSE 6.9 and without DSE's legacy port (T0 to T3, runbook §4), T2
restarts only the DSE nodes that show the rolled-back node `DN`; with `dc` they are expected to be those of the other
data center. Here the legacy port is turned off on the five DSE nodes, `dse-node-5` is upgraded again (its rollback
point then has the port off) and rolled back again, with the lab's T2: one check of every node's view of it, then a
restart, behind the restart gate, of each DSE node that shows it `DN`. The lab's gate is stricter than the runbook's
(decision 3an): it also waits for the restarted node's client port (DSE startup complete; a question for the owner).
A failed request during one of T2's restarts is **(report and continue)** here, with the host's kernel log saved
(our 6.8.65 run saw one `QUORUM` write time out during such a restart).

1. Memory. Expected: `MEMORY OK` with 2048.
   ```
   D=dc-4-t2; mem $D 2048
   ```
2. DSE's legacy port off on every DSE node (nodes 1 to 5; `dse-node-6` runs HCD 2.0 and is left alone), one node at a
   time, each restarted and waited for. About 15 minutes. Expected: `failed=0`; five lines `dse-node-N.lab (dse):
   internode_encryption dc, enable_legacy_ssl_storage_port false, …`; then five lines
   `enable_legacy_ssl_storage_port: false`; then `cr`: RED allowed only for `dse-node-1` to `dse-node-5`.
   ```
   LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=false ansible-playbook $I playbooks/internode-tls-apply.yml > $C/$D/02-legacy-off.txt 2>&1; pr $C/$D/02-legacy-off.txt; grep -oE '"dse-node-[0-9].lab \(dse\)[^"]*"' $C/$D/02-legacy-off.txt | cut -c1-140
   for n in 1 2 3 4 5; do on $n "sudo grep -E '^ +enable_legacy_ssl_storage_port' /opt/dse/resources/cassandra/conf/cassandra.yaml"; done | tee $C/$D/02-legacy-lines.txt
   cr -e canary_since=q51-reupgrade -e canary_mark=q51-reupgrade2
   ```
3. `dse-node-5` upgraded again. Expected: `failed=0`; `Upgraded 1 node(s): ['dse-node-5.lab']`; `RESULT: GREEN`; then
   `cr`: RED allowed only for `dse-node-5`.
   ```
   rm -f ../captures/$G/canary-after-dse-node-5.lab.txt; ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=1 -e lab_canary_since=q51-reupgrade2 -e capture_tag=$G > $C/$D/03-reupgrade.txt 2>&1; pr $C/$D/03-reupgrade.txt
   grep -o '"Upgraded[^"]*' $C/$D/03-reupgrade.txt; grep -h '^RESULT' ../captures/$G/canary-after-dse-node-5.lab.txt
   cr -e canary_since=q51-reupgrade2 -e canary_mark=q51-rollback2
   ```
4. **The second rollback of `dse-node-5`** (once), with T0 to T3 (T2 by the lab) and steps 5 and 6 again. Expected:
   * `failed=0`;
   * the step 5 and 6 lines as in section 3 step 3 (other numbers);
   * `T0 …`, `T1 statusbinary not running`, then **`internode_encryption dc, listening on storage_port 7000 only: the
     case of runbook section 4 applies`** (the port is off on the restored node) and one `LISTEN` line, on
     `192.168.57.15:7000`; with `listening on ssl_storage_port 7001: the case … does not apply` instead: **(report and
     continue)**;
   * **the T2 lines** (the facts decision 3at asks for): five lines `dcX dse-node-N.lab <product> <state>`, each node's
     view of `dse-node-5` at the check, then `this node in dc2; showing it DN: <list>; to restart (T2, several data
     centers: those only, each checked again at its turn): <list>`. Expected by the theory: the three `dc1` nodes `dse
     DN`, `dc2 dse-node-4.lab dse UN`, `dc2 dse-node-6.lab cc5 UN`, and both lists `dse-node-1.lab, dse-node-2.lab,
     dse-node-3.lab`. Then for each node of the list either `<node> restarted at <UTC> UTC; it showed every node UN
     after <n> poll(s); every node showed it UN, polls per node: […]` (its restart gate passed) or `<node> shows
     dse-node-5.lab UN at its turn: not restarted`. **(report and continue)** whatever they show: a `dc1` node `UN`
     (not restarted), or `dse-node-4` `DN` (it is restarted too: write it at the top of the answer's section 4). `T2
     skipped: the case of runbook section 4 does not apply` (with the line above): **(report and continue)**;
   * `every node sees every node UN: …` with the polls (T3).

   A failed or refused rollback (a restart gate that did not pass included): stop and report.
   ```
   date -u '+%F %T' | tee $C/$D/04-rollback-start.txt; ansible-playbook $I playbooks/rollback-node.yml -e target=dse-node-5.lab -e lab_rollback_client_port_closed=true -e lab_rollback_t2=true -e lab_rollback_paxos=true -e "$SC" -e capture_tag=$G-rb2 > $C/$D/04-rollback.txt 2>&1; pr $C/$D/04-rollback.txt; date -u '+%F %T' | tee $C/$D/04a-rollback-end.txt
   grep -E '^ +"(exit=|Result: |via dse|T0 |T1 |listening on|internode_encryption |LISTEN|dc[12] dse-node|this node in)|"msg": "(dse-node-[0-9].lab (restarted at|shows)|T2 skipped|every node sees)' $C/$D/04-rollback.txt | cut -c1-400
   ```
5. After it. Expected: the Paxos check as in section 3 step 4 (`RESULT: 47 passed, 0 failure(s), 0 known issue(s)`; the
   values are those the previous check left, each one higher); verify `failed=0`; `cr`: RED allowed only for
   `dse-node-5` and the nodes T2 restarted (and a failed request during a T2 restart: report and continue, see above);
   the TLS check `failed=0` with its lines (**(report and continue)**).
   ```
   ansible-playbook $I playbooks/paxos-rounds.yml -e paxos_step=check -e paxos_target=dse-node-5.lab -e capture_tag=$G > $C/$D/05-paxos-check.txt 2>&1; pr $C/$D/05-paxos-check.txt; grep -E '^(FAIL|RESULT)' ../captures/$G/paxos-check.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL > $C/$D/05-verify.txt 2>&1; pr $C/$D/05-verify.txt
   cr -e canary_since=q51-rollback2 -e canary_mark=q51-reupgrade
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-after2 > $C/$D/05-tls-check.txt 2>&1; pr $C/$D/05-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/05-tls-check.txt
   ```
6. Expected: the six `oom` lines.
   ```
   oom $D
   ```

In the answer: the legacy lines, the T0/T1 lines, **the T2 lines in full**, the canary lines. Then:
`ci dc-4-t2 $G $G-rb2 $G-tls-after2`

### 5. `dc2` finished; the end of this cluster
`D=$T-5-finish`, capture tags `$G` and `$G-tls-end`. About 25 minutes.
*If the session stops in this section,* in this order (a `failed: …` line: stop and report):
* `pb $T-5-finish/04` prints `finished:`: go on from the section's `ci` line.
* `pb $T-5-finish/03` prints `finished:` (three lines): go on from step 4.
* `pb $T-5-finish/02-upgrade` prints `finished:`: run step 2's second line (the `grep`), then go on from step 3.
* `pb $T-5-finish/02-upgrade` prints `interrupted:`: `D=$T-5-finish; cr -e canary_since=q51-reupgrade -e
  canary_mark=q51-rerun` (RED allowed only for `dse-node-5`
  or `dse-node-4`), then step 2's block with `-e lab_canary_since=q51-rerun` on the `upgrade-cluster.yml` line.
* otherwise: from step 1.

1. Memory. Expected: `MEMORY OK` with 2048.
   ```
   D=$T-5-finish; mem $D 2048
   ```
2. `dse-node-5` upgraded again, then `dse-node-4` (the seed): `dc2` all on HCD 2.0 (decision 3ar: the data center of
   the rolled-back node finished first). Expected: `failed=0`; `Upgraded 2 node(s): ['dse-node-5.lab',
   'dse-node-4.lab']`; two `RESULT: GREEN`.
   ```
   rm -f ../captures/$G/canary-after-dse-node-5.lab.txt; ansible-playbook $I playbooks/upgrade-cluster.yml -e lab_upgrade_limit=2 -e lab_canary_since=q51-reupgrade -e capture_tag=$G > $C/$D/02-upgrade.txt 2>&1; pr $C/$D/02-upgrade.txt
   grep -o '"Upgraded[^"]*' $C/$D/02-upgrade.txt; grep -h '^RESULT' ../captures/$G/canary-after-dse-node-{5,4}.lab.txt
   ```
3. The forwarding check with `dc2` all upgraded, the TLS evidence, the Paxos values once more. Expected: `RESULT: 25
   passed, 0 failure(s), 0 known issue(s)`; the TLS check `failed=0` (three DSE lines, three `cc5` lines with `INFO line
   present (expected)`); the Paxos check `RESULT: 47 passed, 0 failure(s), 0 known issue(s)`.
   ```
   ansible-playbook $I playbooks/forwarding-check.yml -e capture_tag=$G > $C/$D/03-fwd.txt 2>&1; pr $C/$D/03-fwd.txt; grep -h '^RESULT: [0-9]' ../captures/$G/forwarding-check.txt
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=$G-tls-end > $C/$D/03-tls-check.txt 2>&1; pr $C/$D/03-tls-check.txt; grep -o '"dse-node-[0-9].lab ([^"]*"' $C/$D/03-tls-check.txt
   ansible-playbook $I playbooks/paxos-rounds.yml -e paxos_step=check -e paxos_target=dse-node-5.lab -e capture_tag=$G > $C/$D/03-paxos-check.txt 2>&1; pr $C/$D/03-paxos-check.txt; grep -E '^(FAIL|RESULT)' ../captures/$G/paxos-check.txt
   ```
4. The canaries stopped, their totals since the start, `oom`. Expected: three `failed=0`; three lines `<canary>: totals:
   … RESULT: …` with `write_failures=0, read_failures=0, wrong_reads=0` and `cas_failures=0, cas_wrong=0`, RED only
   with `coordinator … was unavailable` reasons (every node switched or restarted on purpose in sections 2 to 5), except a
   failed request already reported in section 4 (a T2 restart); the six `oom` lines.
   ```
   for i in "" quorum each-quorum; do ansible-playbook $I playbooks/canary-stop.yml ${i:+-e canary_instance=$i} -e capture_tag=$G > $C/$D/04-canary-stop${i:+-$i}.txt 2>&1; pr $C/$D/04-canary-stop${i:+-$i}.txt; echo "${i:-local-quorum}: $(grep -hE '^ *(totals|RESULT)' ../captures/$G/canary${i:+-$i}-report-final.txt | paste -sd' ' -)"; done; oom $D
   ```

In the answer: the `Upgraded` line, the three results, the final canary lines. Then: `ci $T-5-finish $G $G-tls-end`

### 6. The same with `internode_encryption: all` (if your time allows)
Only after `A51: section dc-5-finish` is pushed. If you have less than 3 hours, stop here: go to "End". Otherwise open a
new terminal, type `bash`, go to the repository root and paste the setup's second block with **`T=all`** in its first
line (expected: `TLS setting: all`). Then run sections 1, 2, 3 and 5 again, in that order, exactly as written, each
with its own directory (`all-1-fresh`, …: the `D=` lines do it) and its `ci` line (`$T` and `$G` are now `all` and
`q51-all`); skip section 4. Section 1 step 1 destroys the `dc` cluster. Where a step says "with `all`", follow it.

### End
Set the Completeness row of the answer's header, then search the answer file for `{`, `}`, `;` at line ends, `public `,
`private `, `return `, `import `, `new ` (`AGENTS.md`); a hit in a pasted output is fine; one in your own sentences
means code: rewrite it. Leave the last cluster as it is. Then (expected: `PUSHED: A51: final`, then `lab 0deb724`):
```
ci final
```
