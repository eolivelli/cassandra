# Q44 — Lab round on DSE 6.9.26 with the stage 12b build: schema pulls, NodeSync, the flag drop

**Status: READY (2026-10-07) for sections 0 to 6. Section 7 (internode TLS) is NOT READY: it waits for a lab update;
do not run anything for it.** Q44 is a checklist: run the steps in order, exactly as written, copying each command
block whole. **If anything differs from the expected result, stop and report; do not recover or improvise.** Steps
marked **(report and continue)** are the only exceptions. In the answer, for every step: its number, the UTC time
(`date -u`) and "as expected" or what differed.

**What it is for.** The first version of the runbook needs these lab facts (`plan/stages.md`, stage 11; the A45, A46
and A47 reviews in `collect/REVIEW-ROUND3.md`):
* how often DSE asks an upgraded node for its schema, and why, with a build that has stage 8's gossip fix (section 4,
  and node 2 in section 5): the A46 review's three steps;
* NodeSync: the runbook's whole user-table procedure (every user table, then the full repair and what it covered),
  and the same change on DSE's own tables with a DSE restart, to see whether DSE accepts and keeps it (sections 2, 3);
* the flag drop with lab `0644cca`, which takes the client traffic off a node before each drain: how many requests are
  refused, and zero failed requests (section 5); the runbook's F3 with `system_distributed`;
* how long the upgraded nodes take to see a restarted DSE node `UN` (section 5);
* four NodeSync and repair source questions (section 6).

**On purpose against the runbook.** Section 2 also turns the NodeSync flag off on DSE's own tables and raises
`gc_grace_seconds` on five of them, which runbook §1 item 6 tells operators not to do: it is the check that decides
whether the runbook may allow it. Sections 3 to 5 therefore run on a schema where those tables have the flag off;
say so at the top of the answer.

**Left for later.** Internode TLS (section 7, after the lab update). Q48, after a lab change too: a DSE node that is
not a seed restarted while every seed it lists runs HCD 2.0, and a rollback in that state (the lab makes every node a
seed today).

**Answer** in `collect/answers/A44-lab-round-6926.md`, header from `collect/ANSWER-TEMPLATE.md` (questionnaire
`Q44-lab-round-6926.md`; DSE version `6.9.26` with its tag and DSE commit; secondary version: HCD 2.0 with the commit
you build in section 0; comparison baseline n/a (lab run); Completeness: the sections answered), then one section per
section of Q44. Every command writes its output straight into the capture directory (`$C/<section>/<file>`); a summary
in the answer never replaces the file. No passwords in committed files. Facts only, no DSE code. No commits in the lab
submodule or of its pointer. Command lines in the blocks may be longer than the text: copy them whole.

### Host memory (`AGENTS.md`, "The lab host")
Before and during every lab section run no other heavy workload on the host (browsers with many tabs, IDEs, other
builds, other VMs). Each section starts with `mem <dir> <minimum>` (defined in the setup): it saves `free -m` into
`$C/<dir>/host-free.txt`, prints it, and prints `MEMORY OK` or `MEMORY LOW: stop`. The minimum is `18432` before the
VMs are created and `4096` while they run; swap used must be below 512. On `MEMORY LOW: stop`: close other workloads
and run the same `mem` line again; if it still says `MEMORY LOW: stop`, stop and report. Do not turn swap off and on.
On any failed request, stall or failed playbook, also save the host's kernel log and the log of `systemd-oomd` for the
window, with UTC times, as `AGENTS.md` says.

### Setup
Once, from the repository root:
```
git fetch && git checkout dse-to-cc5 && git pull && git submodule update --init docs/dse-to-cc5/lab && git -C docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```
Expected last line: `0644cca`. Otherwise stop and report.

In every terminal you use, from the repository root. The terminal must run bash (zsh splits `$I` differently and has
no `PIPESTATUS`): type `bash` and Enter first, then paste the block:
```
cd docs/dse-to-cc5/lab/ansible
export DSE_VERSION=6.9.26 LAB_INTERNODE_COMPRESSION=all ANSIBLE_TIMEOUT=60
I="-i inventories/vagrant/hosts.yml"; R=$(cd ../../../.. && pwd); C=$R/docs/dse-to-cc5/collect/answers/captures/q44-6926; K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519
on() { local node=$1; shift; ssh -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -i $K vagrant@192.168.57.1$node "$@"; }
cq() { on $1 "sudo /opt/$2/bin/cqlsh 192.168.57.1$1 2>&1"; }
nt() { local node=$1 prod=$2; shift 2; on $node "sudo /opt/$prod/bin/nodetool $*"; }
pb() { for f in $C/$1*.txt; do [ -e "$f" ] || continue; if ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $f"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $f"; else echo "finished: $f"; fi; done; }
mem() { mkdir -p $C/$1; free -m > $C/$1/host-free.txt; cat $C/$1/host-free.txt; awk -v min=$2 '/^Mem:/ {a=$7} /^Swap:/ {s=$3} END {print ((a >= min && s < 512) ? "MEMORY OK" : "MEMORY LOW: stop")}' $C/$1/host-free.txt; }
mkdir -p $C; touch $C/../../A44-lab-round-6926.md; ls -d $R/AGENTS.md $C
```
Expected: the last line prints the path of `AGENTS.md` and of the capture directory. `on N '<command>'` runs a command
on node N (192.168.57.1N); `cq N dse` or `cq N cc5` runs the CQL it reads from stdin through node N with DSE's or
HCD 2.0's cqlsh (its errors included in the output); `nt N dse <args>` or `nt N cc5 <args>` runs nodetool on node N.
`pb <dir>/<file prefix>` is for the restart rules below: for each output file of a playbook run with that prefix it
prints `finished: <file>` (the run reached its recap with no failed or unreachable host), `failed: <file>` (it reached
its recap with a failed or unreachable host: a deviation, stop and report) or `interrupted: <file>` (no recap: the
session stopped during the run), and nothing when there is no such file. The `touch` creates the answer file if it does
not exist yet. `ANSIBLE_TIMEOUT=60` is the SSH timeout Q42 guidance 1 introduced (Ansible's default timeout broke the
"Stop DSE" task once).

**At the end of each section** (`D` its directory, `T` its capture tag; sections without a tag: skip the first line):
```
mkdir -p $C/D/lab && cp -r ../captures/T/. $C/D/lab/
find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
git -C ../.. add collect/answers/A44-lab-round-6926.md collect/answers/captures/q44-6926 && git -C ../.. commit -m "A44: section D" && git -C ../.. push
```
Write the section's part of the answer **before** this commit. Expected: the push succeeds. If the push is rejected
(someone pushed to the branch meanwhile), run `git -C ../.. pull --rebase && git -C ../.. push` once; if that fails
too, stop and report. Never commit anything else.

### If your session stops (restart block)
Open a new terminal, type `bash`, go to the repository root (`cd <the directory that holds AGENTS.md>`), paste the
second block of the setup (not the first), then:
```
git -C ../.. pull; git -C ../.. status --short collect/answers; git -C ../.. log -3 --format='%cI %s' -- collect/answers/A44-lab-round-6926.md collect/answers/captures/q44-6926
```
The newest `A44: section D` line is the last section committed: go on with the next section, from the line "If the
session stops in this section" of the interrupted section. Files listed by `status` belong to the interrupted section:
leave them, the steps you repeat rewrite them. The VMs and the canary keep running while your session is stopped: do
not destroy or restart anything because of the stop.

---

### 0. The HCD 2.0 build of stage 12b (no VMs)
Directory `0-build`, no tag. The build must come from branch `dse-to-cc5-integration` at or after the merge of stage
12b (the TLS ports with DSE 6 nodes and the `EC2_NAMING` and `INTERNODE_TLS` warnings are not in the A41/A42 build).
*If the session stops in this section:* start the section again from step 1.

1. Destroy the Q42 cluster (nothing of it is needed any more), then the memory check. Expected: `destroy.sh` ends
   without an error; `MEMORY OK` with the minimum 18432.
   ```
   unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -5; mem 0-build 18432
   ```
2. A clean source tree of the branch, in its own directory (your checkout of `dse-to-cc5` stays as it is). Expected:
   the line `merge: 1` (or a number above 1: the stage 12b merge is in the branch; `merge: 0`: stop and report); the
   last line prints the commit, its date and subject.
   ```
   git -C $R fetch https://github.com/eolivelli/cassandra.git dse-to-cc5-integration 2>&1 | tail -2
   git -C $R worktree remove --force $HOME/hcd-q44-build 2>/dev/null; git -C $R worktree prune; git -C $R worktree add --detach $HOME/hcd-q44-build FETCH_HEAD 2>&1 | tail -1
   echo "merge: $(git -C $HOME/hcd-q44-build log --format=%s | grep -c -F 'Merge dse-to-cc5-s12b-preflight into dse-to-cc5-integration (TLS ports')"
   git -C $HOME/hcd-q44-build log -1 --format='%H %cI %s' | tee $C/0-build/01-commit.txt
   ```
3. Find a JDK 17. Expected: at least one directory is listed; for the one you choose, the second block prints a line
   such as `openjdk version "17.0.x" …`, which contains `"17.`.
   ```
   ls -d /usr/lib/jvm/*17* $HOME/.sdkman/candidates/java/17* 2>/dev/null
   ```
   Put that directory in place of `<jdk17>` (no quotes) and run:
   ```
   J=<jdk17>; "$J/bin/java" -version 2>&1 | head -1 | tee $C/0-build/02-jdk.txt
   ```
   If no directory is listed or none prints a line with `"17.`: stop and report.
4. Build (about 10 to 20 minutes). The whole log goes to `$HOME/q44-ant.txt` (outside the repository: too large to
   commit), its last 40 lines into the capture directory. Expected: the three lines printed include `BUILD SUCCESSFUL`
   and a `Total time:` line; `BUILD FAILED` or anything else: stop and report, with the last 200 lines of
   `$HOME/q44-ant.txt` pasted in the answer.
   ```
   ( cd $HOME/hcd-q44-build && JAVA_HOME=$J ant realclean && JAVA_HOME=$J ant -Dno-checkstyle=true -Drat.skip=true artifacts ) > $HOME/q44-ant.txt 2>&1; tail -40 $HOME/q44-ant.txt > $C/0-build/03-ant.txt; tail -3 $C/0-build/03-ant.txt
   ```
5. Put the tarball where the lab takes it, and check it. Expected: the first line lists exactly one file ending in
   `-5.0.7.0-SNAPSHOT-bin.tar.gz`; the `grep -c` prints `1`; a sha256 line is printed.
   ```
   ls $HOME/hcd-q44-build/build/*-bin.tar.gz | tee $C/0-build/04-tarball.txt
   cp $HOME/hcd-q44-build/build/*-5.0.7.0-SNAPSHOT-bin.tar.gz artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz && tar tzf artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | grep -c 'tools/bin/dsepreflight$'
   sha256sum artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz | tee $C/0-build/05-sha256.txt
   ```
   If the first line lists two files or none: stop and report.

In the answer: the commit and the sha256. Commit (section `0-build`; skip the `cp` line).

### 1. Fresh DSE 6.9.26 cluster
Directory `1-fresh`, no tag. The same rebuild as Q42 section 1, with the memory check first.
*If the session stops in this section:* start the section again from step 1 (it destroys the VMs again; no DDL has
run yet).

1. Memory, then new VMs: replace `<path>` with the directory of your DSE 6.9.26 tarball (the file name is the one of
   Q42). Expected: `MEMORY OK` with 18432; the e2e file contains the line `SUCCESS — DSE 6.9.26 deployed.` (other
   lines follow it) and every recap in it has `failed=0`.
   ```
   mem 1-fresh 18432
   ```
   ```
   unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -2; DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz LAB_MEM=4096 TOOLS_MEM=2048 ../test-env/scripts/e2e.sh 2>&1 | tee $C/1-fresh/01-e2e.txt
   ```
2. Memory with the VMs running, then the data set, NodeSync off and compression, counts. Expected: `MEMORY OK` with
   4096 (the line `mem 1-fresh/vms 4096`); `failed=0` in the three recaps; m1-prepare reports `internode_compression
   all` and NodeSync not running on every node; verify passes `Assert every counter holds the expected value`.
   ```
   mem 1-fresh/vms 4096
   ansible-playbook $I playbooks/dataset.yml 2>&1 | tee $C/1-fresh/02-dataset.txt
   ansible-playbook $I playbooks/m1-prepare.yml 2>&1 | tee $C/1-fresh/03-m1-prepare.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/1-fresh/04-verify.txt
   ```
3. `python3` on the DSE nodes (section 4 counts the log lines with it). Expected: one path per node, such as
   `/usr/bin/python3`.
   ```
   for n in 1 2 3; do echo "== node $n"; on $n 'command -v python3'; done 2>&1 | tee $C/1-fresh/05-python3.txt
   ```

In the answer: the time NodeSync was turned off (the m1-prepare run, runbook §1 item 3). Commit (section `1-fresh`;
skip the `cp` line).

### 2. NodeSync: every user table, and DSE's own tables, with a DSE restart (runbook §1 item 6)
Directory `2-nodesync`, no tag. These are the only schema changes of Q44, before the preflight.
*If the session stops in this section:* if `pb 2-nodesync/05-rolling-restart` prints `failed: …`, stop and report.
If it prints `finished: …`, go on from step 6's second line (`nt 1 dse status …`), then step 7. If it prints
`interrupted: …`, run step 6's first line again (with the same file name), then go on as step 6 says and with step 7,
and write in the answer that the restart was interrupted once. Never run the `ALTER`s again once step 6 has started,
since step 7 checks whether DSE kept them. Otherwise (no `05-rolling-restart.txt`), if
`$C/2-nodesync/01-schema-before.txt` exists and is not empty, keep it and start again from step 3; otherwise start
again from step 1. (The `ALTER`s can run twice before the restart; the file of step 2 must show the schema before any
`ALTER`.)

1. Memory. Expected: `MEMORY OK` with 4096.
   ```
   mem 2-nodesync 4096
   ```
2. Schema before any change; it is also the runbook's saved copy of every table's `nodesync` map. Expected (as on the
   fresh cluster of A42): `(66 rows)`, `(1 rows)` and `(15 rows)`; every table has `'enabled': 'true'` in `nodesync`.
   A different count or map: **(report and continue)**.
   ```
   printf '%s\n' "SELECT keyspace_name, table_name, gc_grace_seconds, nodesync FROM system_schema.tables;" "SELECT keyspace_name, view_name, gc_grace_seconds, nodesync FROM system_schema.views;" "SELECT keyspace_name, replication FROM system_schema.keyspaces;" | cq 1 dse > $C/2-nodesync/01-schema-before.txt; grep -E '^\([0-9]+ rows\)' $C/2-nodesync/01-schema-before.txt
   ```
3. **User tables** (runbook §1 item 6): the flag off on every table of `lab` (the base table of the view `wide`, the
   counter table `counters` and the SAI-indexed table `types_all` among them), then their flags and the view's flag.
   Expected: no error line; the first result has nine rows, each `{'enabled': 'false'}`; the second has one row
   (`wide_by_v`): **(report and continue)** whatever its `nodesync` shows.
   ```
   { for t in batched_a batched_b canary counters lwt scratch ttl_tomb types_all wide; do echo "ALTER TABLE lab.$t WITH nodesync = {'enabled': 'false'};"; done; echo "SELECT table_name, nodesync FROM system_schema.tables WHERE keyspace_name = 'lab';"; echo "SELECT view_name, nodesync FROM system_schema.views WHERE keyspace_name = 'lab';"; } | cq 1 dse > $C/2-nodesync/02-alter-lab.txt; cat $C/2-nodesync/02-alter-lab.txt
   ```
4. **DSE's own tables (report and continue)**: the flag off on every table of DSE's replicated keyspaces (the ones the
   runbook tells operators to leave alone), and `gc_grace_seconds` raised on the five with a short value. The runbook
   does not know yet whether DSE accepts these statements: **any error line is a result, not a reason to stop**.
   ```
   { for t in system_auth.role_members system_auth.role_permissions system_auth.roles system_distributed.backup_task_state system_distributed.backups system_distributed.nodesync_status system_distributed.nodesync_user_validations system_distributed.parent_repair_history system_distributed.repair_history system_distributed.restore_task_state system_distributed.view_build_status system_traces.events system_traces.sessions system_backups.backup_configurations system_backups.backup_stores dse_system.encrypted_keys dse_leases.leases dse_leases.logs dse_insights.insights_config dse_insights.tokens dse_perf.node_slow_log dse_security.digest_tokens dse_security.role_options dse_security.spark_security solr_admin.solr_resources; do echo "ALTER TABLE $t WITH nodesync = {'enabled': 'false'};"; done; for t in dse_insights.insights_config dse_insights.tokens dse_perf.node_slow_log system_traces.events system_traces.sessions; do echo "ALTER TABLE $t WITH gc_grace_seconds = 864000;"; done; } | cq 1 dse > $C/2-nodesync/03-alter-dse.txt; cat $C/2-nodesync/03-alter-dse.txt
   ```
5. Schema after the changes, through node 1:
   ```
   printf '%s\n' "SELECT keyspace_name, table_name, gc_grace_seconds, nodesync FROM system_schema.tables;" "SELECT keyspace_name, view_name, gc_grace_seconds, nodesync FROM system_schema.views;" "SELECT keyspace_name, replication FROM system_schema.keyspaces;" | cq 1 dse > $C/2-nodesync/04-schema-after-alter.txt; grep -E '^\([0-9]+ rows\)' $C/2-nodesync/04-schema-after-alter.txt
   ```
   Expected: the same three counts as in step 2.
6. **DSE restart**: a rolling restart of the three DSE nodes (the lab takes the client port off before each drain).
   Expected: `failed=0` in the recap; then three lines starting with `UN` in the status.
   ```
   ansible-playbook $I playbooks/dse-rolling-restart.yml 2>&1 | tee $C/2-nodesync/05-rolling-restart.txt
   nt 1 dse status | tee $C/2-nodesync/06-status.txt
   ```
7. Schema after the restart, through node 1 and through node 3, and the comparison with step 5. Expected: `SAME`
   twice. A difference **(report and continue)**: it is the answer to "does DSE keep the change".
   ```
   for n in 1 3; do printf '%s\n' "SELECT keyspace_name, table_name, gc_grace_seconds, nodesync FROM system_schema.tables;" "SELECT keyspace_name, view_name, gc_grace_seconds, nodesync FROM system_schema.views;" "SELECT keyspace_name, replication FROM system_schema.keyspaces;" | cq $n dse > $C/2-nodesync/07-schema-after-restart-n$n.txt; { diff $C/2-nodesync/04-schema-after-alter.txt $C/2-nodesync/07-schema-after-restart-n$n.txt && echo SAME; } 2>&1 | tee $C/2-nodesync/08-diff-n$n.txt; done
   ```
   **No DDL from here on.**

In the answer, one table with a row for each of the 25 tables of step 4: keyspace and table; the statement accepted
(yes, or the error text); `nodesync` and `gc_grace_seconds` before (step 2), after the `ALTER` (step 5) and after the
restart (step 7). Then the flag of the view `wide_by_v` (step 3). Commit (section `2-nodesync`; skip the `cp` line).

### 3. Preflight with the new build, and the full repair (runbook §1 items 0 and 6)
Directory `3-preflight`, no tag.
*If the session stops in this section:* start again from step 2; if it stopped during step 5, start from step 5 and
say so in the answer (a repair can run twice).

1. Memory. Expected: `MEMORY OK` with 4096.
   ```
   mem 3-preflight 4096
   ```
2. A JDK 17 for the tool and the new tarball on every node (as Q42 2.1). Expected: `/usr/lib/jvm/jre-17-openjdk` and
   `/tmp/hcd/tools/bin/dsepreflight` printed for each node.
   ```
   for n in 1 2 3; do on $n 'sudo dnf -y -q install java-17-openjdk-headless && ls -d /usr/lib/jvm/jre-17-openjdk; java -version 2>&1'; on $n 'rm -rf /tmp/hcd && mkdir -p /tmp/hcd && tar xzf - -C /tmp/hcd --strip-components=1' < artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz; on $n 'ls /tmp/hcd/tools/bin/dsepreflight'; done 2>&1 | tee $C/3-preflight/00-jdk-and-tool.txt
   ```
3. Preflight on every node. Expected for each: `Result: READY` and `exit=0`; warnings `AUTH_CONFIG_CHANGE` and
   `PROXY_GRANT` (as in A42). Another warning or note: **(report and continue)**. A blocking finding or another exit
   code: stop and report.
   ```
   for n in 1 2 3; do nt $n dse flush system_schema; nt $n dse flush system_auth; on $n 'sudo JAVA_HOME=/usr/lib/jvm/jre-17-openjdk /tmp/hcd/tools/bin/dsepreflight --nodetool /opt/dse/bin/nodetool --json /tmp/preflight-$(hostname).json; echo "exit=$?"' 2>&1 | tee $C/3-preflight/preflight-n$n.txt; on $n 'sudo cat /tmp/preflight-$(hostname).json' > $C/3-preflight/preflight-n$n.json; done
   ```
4. Aggregate, on node 1, and the schema version. Expected: `Result: READY`, `exit=0`; the `grep` prints three lines
   (one per node report) with the same version. Write that version in the answer: sections 4 and 5 compare with it.
   ```
   on 1 'rm -rf /tmp/pf; mkdir /tmp/pf'; for n in 1 2 3; do on 1 "cat > /tmp/pf/n$n.json" < $C/3-preflight/preflight-n$n.json; done
   on 1 'sudo JAVA_HOME=/usr/lib/jvm/jre-17-openjdk /tmp/hcd/tools/bin/dsepreflight --aggregate /tmp/pf; echo "exit=$?"' 2>&1 | tee $C/3-preflight/aggregate.txt
   for n in 1 2 3; do grep -m1 -h '"schema_version"' $C/3-preflight/preflight-n$n.json; done | tee $C/3-preflight/schema-version.txt
   ```
5. **Full repair**, one node after the other (runbook §1 item 6). Expected: in each repair file no error, a `Repair
   command #… finished` line for each keyspace it repairs, and `exit=0` at the end.
   ```
   date -u '+%F %T' | tee $C/3-preflight/repair-start.txt
   for n in 1 2 3; do nt $n dse repair -full -pr 2>&1 | tee $C/3-preflight/repair-pr-n$n.txt; echo "exit=${PIPESTATUS[0]}" | tee -a $C/3-preflight/repair-pr-n$n.txt; nt $n dse repair -full -pr system_distributed 2>&1 | tee $C/3-preflight/repair-sd-n$n.txt; echo "exit=${PIPESTATUS[0]}" | tee -a $C/3-preflight/repair-sd-n$n.txt; done
   ```
6. What the repair covered: the skip lines of each node, and `parent_repair_history` read at `ALL` (runbook §1 item
   6). Expected: no table of `lab` in any skip line; in `repair-history.txt`, among the rows whose `started_at` is
   after the time in `repair-start.txt`, three rows for `lab` (one per node's run), each listing the nine tables of
   step 2.3 and `wide_by_v` in `columnfamily_names`. A `lab` table or the view missing from any of the three rows:
   stop and report (the runbook does not start the upgrade then). What the rows of DSE's keyspaces list: **(report
   and continue)**.
   ```
   for n in 1 2 3; do echo "== node $n"; on $n "sudo grep -E 'Skipping anti-entropy repair|Cannot run anti-entropy repair' /var/log/cassandra/system.log"; done > $C/3-preflight/skip-lines.txt 2>&1; cat $C/3-preflight/skip-lines.txt
   printf '%s\n' "CONSISTENCY ALL;" "SELECT keyspace_name, columnfamily_names, started_at, finished_at FROM system_distributed.parent_repair_history;" | cq 1 dse > $C/3-preflight/repair-history.txt
   ```

In the answer: per keyspace with more than one replica, the tables the repair covered (from the rows after
`repair-start.txt`) and the ones it skipped (from `skip-lines.txt`); whether the DSE tables whose flag step 2.4 turned
off were repaired. Commit (section `3-preflight`; skip the `cp` line).

### 4. Node 3 upgraded; one hour of schema pulls (runbook §3b "Expected load"; the A46 review §3)
Directory `4-node3`, capture tag `q44-node3`.
*If the session stops in this section,* go on from the first case below that holds, in this order (if a `pb` line
below prints `failed: …`, stop and report):
* `$C/4-node3/10-canary.txt` exists: run step 11 again, then the end of the section.
* `$C/4-node3/07-soak-end.txt` exists: go on from step 9.
* `$C/4-node3/06-soak-start.txt` exists: never run step 6 again; wait until 60 minutes after the time in that file
  (step 7), then go on from step 8.
* `pb 4-node3/04-upgrade-node3` prints a `finished: …` line: go on from step 4's `grep` line, then step 5.
* `pb 4-node3/04-upgrade-node3` prints only `interrupted: …` lines: if node 3 answers neither `nt 3 cc5 status` nor
  `nt 3 dse status`, stop and report; otherwise run step 4's **rerun line** (not its first line: `03-t0.txt` must
  keep the first run's time), then go on as step 4 says.
* `$C/4-node3/01-canary-start.txt` exists: go on from step 3.
* otherwise: from step 1.
**Never run step 2 again** once `01-canary-start.txt` exists (it resets the canary).

1. Memory. Expected: `MEMORY OK` with 4096.
   ```
   mem 4-node3 4096
   ```
2. Canary. Expected: `failed=0` and `RESULT: GREEN`. **This is the only `canary_reset` of Q44**; never reset it later.
   ```
   ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true -e capture_tag=q44-node3 2>&1 | tee $C/4-node3/01-canary-start.txt
   ```
3. Batches on node 3 (runbook §3b). Expected: `(0 rows)`, or only rows less than two minutes old.
   ```
   echo "SELECT id, toTimestamp(id), version FROM system.batches;" | cq 3 dse > $C/4-node3/02-batches.txt; cat $C/4-node3/02-batches.txt
   ```
4. Upgrade node 3, then its canary gates. Expected: `failed=0` in the recap and the line `Upgraded 1 node(s):
   ['dse-node-3.lab']`; the `grep` prints two lines, both `RESULT: GREEN` (the gate before the upgrade and the one
   after it, written by the playbook into the lab's capture directory).
   ```
   date -u '+%F %T' | tee $C/4-node3/03-t0.txt; ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-node3 2>&1 | tee $C/4-node3/04-upgrade-node3.txt
   grep -h '^RESULT' ../captures/q44-node3/canary-preflight.txt ../captures/q44-node3/canary-after-dse-node-3.lab.txt
   ```
   **Rerun line** (only after a stop, as the restart rules say; it keeps the earlier files and writes a new one):
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-node3 2>&1 | tee $C/4-node3/04-upgrade-node3-rerun-$(date -u +%H%M%S).txt
   ```
   Expected on a rerun: `failed=0`, and `Upgraded 0 node(s): []` if node 3 was already upgraded (otherwise as above);
   then the `grep` line, which must print two `RESULT: GREEN` lines (`canary-preflight.txt` is then the rerun's
   gate).
5. P7 and P9 (runbook §3a), and the log levels on the DSE nodes. Expected (text to compare with, not commands):
   * the first `grep` prints four lines: `Internode compatibility mode : DSE_6`; a line that starts with `SAI version
     pinned` and goes on with `: ca, derived from DSE 6.9 (…)`; and two lines, one for `192.168.57.11:7000` and one
     for `192.168.57.12:7000`, each ending with `11  (pre-4.0 dialect)`;
   * `describecluster` on node 1 lists the schema version of step 3.4;
   * for each of nodes 1 and 2 the last `grep` prints a line with `org.apache.cassandra` followed by `DEBUG`.
   ```
   nt 3 cc5 compatstatus > $C/4-node3/05-compatstatus-n3.txt; grep -E '^Internode compatibility mode : DSE_6$|^SAI version pinned +: ca,|^  192\.168\.57\.1[12]:7000 +11  \(pre-4\.0 dialect\)$' $C/4-node3/05-compatstatus-n3.txt
   nt 1 dse describecluster > $C/4-node3/05-describecluster-n1.txt; cat $C/4-node3/05-describecluster-n1.txt
   for n in 1 2; do echo "== node $n"; nt $n dse getlogginglevels | grep -E 'org\.apache\.cassandra( |\.schema\.MigrationManager|\.schema\.PullRequestScheduler)'; done 2>&1 | tee $C/4-node3/05-logging-levels.txt
   ```
   If a node shows another level than `DEBUG` for `org.apache.cassandra`, run for that node (`N` its number) the line
   below, then the `getlogginglevels` line again: it must then show `DEBUG` for both loggers. Write in the answer that
   you had to.
   ```
   nt N dse setlogginglevel org.apache.cassandra.schema.MigrationManager DEBUG; nt N dse setlogginglevel org.apache.cassandra.schema.PullRequestScheduler DEBUG
   ```
6. Start of the hour (once). Expected: the `compatstatus` file starts with `Internode compatibility mode : DSE_6`.
   ```
   date -u '+%F %T' | tee $C/4-node3/06-soak-start.txt; nt 3 cc5 compatstatus > $C/4-node3/06-compatstatus-start.txt; head -1 $C/4-node3/06-compatstatus-start.txt
   ```
7. **Wait 60 minutes** from the time in `06-soak-start.txt`. Do nothing else on the host or the lab meanwhile.
8. End of the hour. Expected: the `compatstatus` file starts with `Internode compatibility mode : DSE_6`; `MEMORY OK`
   with 4096.
   ```
   date -u '+%F %T' | tee $C/4-node3/07-soak-end.txt; nt 3 cc5 compatstatus > $C/4-node3/07-compatstatus-end.txt; head -1 $C/4-node3/07-compatstatus-end.txt; mem 4-node3/after-soak 4096
   ```
9. The counting script (the counts of the A46 review's step 2, with an optional time window) is in this repository:
   `docs/dse-to-cc5/tools/count-schema-pulls.sh`. Expected: `31` (its line count).
   ```
   wc -l < $R/docs/dse-to-cc5/tools/count-schema-pulls.sh
   ```
10. Count on nodes 1 and 2 (they still run DSE; node 1's count must be taken now, before section 5 upgrades it):
    first everything in the logs, then only the soak hour (the second line passes the two times of steps 6 and 8).
    Expected: each `08-pulls-*` file has lines `<count> <date> <hour>h <peer> <reason>`, then the six `== …`
    headings, each followed by its own count lines or by nothing; each `09-pulls-soak-*` file starts with `== window:
    from <start> to <end>`, then the same form. **(report and continue)** whatever the counts are: they are the
    result. The A46 review expects few requests, nearly all `endpoint joined` or `endpoint alive`, and none in the soak
    hour. An `08-pulls-*` file with only the headings, or an error: stop and report.
    ```
    for n in 1 2; do on $n 'sudo bash -s' < $R/docs/dse-to-cc5/tools/count-schema-pulls.sh > $C/4-node3/08-pulls-n$n.txt 2>&1; echo "== node $n"; cat $C/4-node3/08-pulls-n$n.txt; done
    for n in 1 2; do on $n "sudo bash -s -- '$(cat $C/4-node3/06-soak-start.txt)' '$(cat $C/4-node3/07-soak-end.txt)'" < $R/docs/dse-to-cc5/tools/count-schema-pulls.sh > $C/4-node3/09-pulls-soak-n$n.txt 2>&1; echo "== node $n"; cat $C/4-node3/09-pulls-soak-n$n.txt; done
    ```
11. Canary. Expected: in the `totals:` line `write_failures=0, read_failures=0, wrong_reads=0`. The RESULT line may
    be RED only with `coordinator dse-node-3.lab was unavailable N time(s)` (its switch); any other reason: stop and
    report.
    ```
    ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q44-node3 2>&1 | tee $C/4-node3/10-canary.txt
    ```

In the answer, for each of nodes 1 and 2: a table of the requests (hour, peer, reason, count) and one of the six
other lines (text, hour, count), for the whole log and for the soak hour; then the `schema pull (answered with no
schema)` count of node 3 at the start and the end of the hour (`06-` and `07-compatstatus`; if the line is missing,
write `none`). Commit (section `4-node3`, tag `q44-node3`).

### 5. Nodes 1 and 2; a DSE restart seen from the upgraded nodes; the flag drop with the new drain; F3
Directory `5-m4`, capture tag `q44-m4`. The same canary run: never reset it.
*If the session stops in this section,* go on from the first case below that holds, in this order (`pb` as in the
setup). If at any point a node answers neither `nt N cc5 status` nor `nt N dse status`, or a `pb` line below prints
`failed: …`, stop and report.
* `pb 5-m4/11-drop-compat` prints a `finished: …` line: go on from step 7's second line, then steps 8 to 10 (they can
  run again).
* `pb 5-m4/11-drop-compat` prints only `interrupted: …` lines: run step 7's **rerun line**, then go on as step 7
  says.
* `pb 5-m4/10-upgrade-node2` prints a `finished: …` line: go on from step 6's `grep` line, then step 7.
* `pb 5-m4/10-upgrade-node2` prints only `interrupted: …` lines: run step 6's **rerun line** (not the batches line),
  then go on as step 6 says.
* `$C/5-m4/08-pulls-n2.txt` exists: go on from step 6.
* `$C/5-m4/03-restart-time.txt` exists: **never run step 3's first block again** (it restarts node 2); run step 3's
  **rerun block**, then go on from step 4.
* `pb 5-m4/02-upgrade-node1` prints a `finished: …` line: go on from step 2's `grep` line, then step 3.
* `pb 5-m4/02-upgrade-node1` prints only `interrupted: …` lines: run step 2's **rerun line** (not the batches line),
  then go on as step 2 says.
* otherwise: from step 1.
A rerun line accepts `Upgraded 0 node(s): []` for a node already upgraded, and the flag drop's rerun reports `ready
for the flag drop (already on NONE)` for the nodes already restarted; the `grep` lines must still print only
`RESULT: GREEN`.

1. Memory. Expected: `MEMORY OK` with 4096.
   ```
   mem 5-m4 4096
   ```
2. Upgrade node 1. Expected: batches as in 4.3; `failed=0`, `Upgraded 1 node(s): ['dse-node-1.lab']`; the `grep`
   prints two `RESULT: GREEN` lines.
   ```
   echo "SELECT id, toTimestamp(id), version FROM system.batches;" | cq 1 dse > $C/5-m4/01-batches-n1.txt; cat $C/5-m4/01-batches-n1.txt
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-1.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-m4 2>&1 | tee $C/5-m4/02-upgrade-node1.txt
   grep -h '^RESULT' ../captures/q44-m4/canary-preflight.txt ../captures/q44-m4/canary-after-dse-node-1.lab.txt; mkdir -p $C/5-m4/lab-node1 && cp -r ../captures/q44-m4/. $C/5-m4/lab-node1/
   ```
   **Rerun line** (only after a stop, as the restart rules say):
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-1.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-m4 2>&1 | tee $C/5-m4/02-upgrade-node1-rerun-$(date -u +%H%M%S).txt
   ```
3. **A DSE restart seen from the upgraded nodes** (A42 review follow-up 8): restart node 2 as the runbook's "Stopping
   a node" says (client port off, 15 s, drain), then follow from nodes 1, 3 and 2 how each sees node 2, about every
   10 to 15 s, until all three see it `UN`. Every other seed of node 2 runs HCD 2.0 (the lab lists every node as a
   seed), as in Q42. First block, **once**. Expected: `restart command exit=0`.
   ```
   date -u '+%F %T' | tee $C/5-m4/03-restart-time.txt; on 2 'sudo /opt/dse/bin/nodetool disablebinary && sleep 15 && sudo /opt/dse/bin/nodetool drain && sudo systemctl restart dse'; echo "restart command exit=$?" | tee -a $C/5-m4/03-restart-time.txt
   ```
   Second block, right after the first. It stops by itself once nodes 1 and 3 have shown node 2 as not `UN` and then
   all three show it `UN` (at most about 30 minutes). Expected: the first lines show node 2 as `DN` (or nothing) from
   nodes 1 and 3; the last line is `node1-sees=UN node3-sees=UN node2-sees=UN`. If the last line is not that one: stop
   and report.
   ```
   seen=; for i in $(seq 1 120); do a=$(nt 1 cc5 status 2>/dev/null | grep '192\.168\.57\.12 ' | cut -c1-2); b=$(nt 3 cc5 status 2>/dev/null | grep '192\.168\.57\.12 ' | cut -c1-2); c=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.12 ' | cut -c1-2); echo "$(date -u +%T) node1-sees=$a node3-sees=$b node2-sees=$c"; [ "$a$b" != UNUN ] && seen=1; [ -n "$seen" ] && [ "$a$b$c" = UNUNUN ] && break; sleep 5; done 2>&1 | tee $C/5-m4/04-un-poll.txt
   ```
   **Rerun block** (only after a stop, when `03-restart-time.txt` exists): it keeps `04-un-poll.txt` and writes
   `04b-un-poll.txt`, stopping as soon as all three show `UN`. Expected as the second block.
   ```
   for i in $(seq 1 120); do a=$(nt 1 cc5 status 2>/dev/null | grep '192\.168\.57\.12 ' | cut -c1-2); b=$(nt 3 cc5 status 2>/dev/null | grep '192\.168\.57\.12 ' | cut -c1-2); c=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.12 ' | cut -c1-2); echo "$(date -u +%T) node1-sees=$a node3-sees=$b node2-sees=$c"; [ "$a$b$c" = UNUNUN ] && break; sleep 5; done 2>&1 | tee $C/5-m4/04b-un-poll.txt
   ```
4. After the restart. Expected: three lines starting with `UN` in each status file; `0` from the `grep -c`; in the
   canary report's `totals:` line `write_failures=0, read_failures=0, wrong_reads=0`, and a RESULT line that is GREEN
   or RED only with `coordinator dse-node-N.lab was unavailable N time(s)` parts (node 2's restart, the switched
   nodes).
   ```
   for n in 1 3; do nt $n cc5 status > $C/5-m4/05-status-n$n.txt; done; nt 2 dse status > $C/5-m4/05-status-n2.txt; grep -c '^UN' $C/5-m4/05-status-n*.txt
   on 2 "sudo grep -c 'Unable to gossip with any peers' /var/log/cassandra/system.log" | tee $C/5-m4/06-unable-to-gossip.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q44-m4 2>&1 | tee $C/5-m4/07-canary-after-restart.txt
   ```
   (The first line's `grep -c` prints each file with `:3`.) Only if all of this is as expected, run the next block: it
   moves the canary gate past node 2's restart (the next upgrade's gate counts from it). Expected: `failed=0`; the same
   totals; a line `marked last-gate at …`; if the RESULT line is RED, also the line `WARNING: mark last-gate saved
   over a red report`; anything else: stop and report.
   ```
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q44-m4 -e canary_mark=last-gate 2>&1 | tee $C/5-m4/07b-canary-mark.txt
   ```
5. Schema pulls on node 2, after its restart and before its upgrade. Node 2's restart reset its log levels: check them
   first, as in 4.5 (and set them as there if they are not `DEBUG`, and write in the answer that the lines logged
   between the restart and then are missing from the count), then the same count as 4.10 for the whole log. Expected
   and rules as in 4.10 (node 2 now has two upgraded peers).
   ```
   nt 2 dse getlogginglevels | grep -E 'org\.apache\.cassandra( |\.schema\.MigrationManager|\.schema\.PullRequestScheduler)' | tee $C/5-m4/08-logging-levels-n2.txt
   on 2 'sudo bash -s' < $R/docs/dse-to-cc5/tools/count-schema-pulls.sh > $C/5-m4/08-pulls-n2.txt 2>&1; cat $C/5-m4/08-pulls-n2.txt
   ```
6. Upgrade node 2. Expected as step 2, with `dse-node-2.lab`.
   ```
   echo "SELECT id, toTimestamp(id), version FROM system.batches;" | cq 2 dse > $C/5-m4/09-batches-n2.txt; cat $C/5-m4/09-batches-n2.txt
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-2.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-m4 2>&1 | tee $C/5-m4/10-upgrade-node2.txt
   grep -h '^RESULT' ../captures/q44-m4/canary-preflight.txt ../captures/q44-m4/canary-after-dse-node-2.lab.txt; mkdir -p $C/5-m4/lab-node2 && cp -r ../captures/q44-m4/. $C/5-m4/lab-node2/
   ```
   **Rerun line** (only after a stop, as the restart rules say):
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-2.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-m4 2>&1 | tee $C/5-m4/10-upgrade-node2-rerun-$(date -u +%H%M%S).txt
   ```
7. **Flag drop** (runbook §5 F2, with the client port taken off before each drain). Expected: `failed=0`; three
   `ready for the flag drop` lines; the task `Set internode_compatibility_mode NONE` on each node; in
   `../captures/q44-m4/`: a `repair-dse-node-N.lab.txt` per node with `rc 0`, `resource-role-permissions-index.txt`
   with no FAIL line, `RESULT: GREEN` in `canary-dc-preflight.txt`, in every `canary-after-none-*.txt` and in
   `canary-final.txt`; the last `grep -c` prints `3`.
   ```
   ansible-playbook $I playbooks/drop-compat.yml -e capture_tag=q44-m4 2>&1 | tee $C/5-m4/11-drop-compat.txt
   grep -h '^RESULT' ../captures/q44-m4/canary-dc-preflight.txt ../captures/q44-m4/canary-after-none-*.txt ../captures/q44-m4/canary-final.txt
   for n in 1 2 3; do nt $n cc5 compatstatus; done > $C/5-m4/12-compatstatus.txt; grep -c '^Internode compatibility mode : NONE$' $C/5-m4/12-compatstatus.txt
   ```
   **Rerun line** for the first line (only after a stop, as the restart rules say), then the other two lines:
   ```
   ansible-playbook $I playbooks/drop-compat.yml -e capture_tag=q44-m4 2>&1 | tee $C/5-m4/11-drop-compat-rerun-$(date -u +%H%M%S).txt
   ```
8. **F3 with `system_distributed`** (runbook §5 F3; the lab's flag drop repairs the other keyspaces only). Expected:
   `exit=0` in each file, no error line.
   ```
   for n in 1 2 3; do nt $n cc5 repair -full -pr system_distributed 2>&1 | tee $C/5-m4/13-repair-sd-n$n.txt; echo "exit=${PIPESTATUS[0]}" | tee -a $C/5-m4/13-repair-sd-n$n.txt; done
   ```
9. The gate. Expected: verify passes; in the final canary report's `totals:` line `write_failures=0,
   read_failures=0, wrong_reads=0` **since the start of the run** (step 4.2: the stage 11 gate); the first `grep -c`
   prints the number of refused requests (`coordinator_refused` events: requests that HCD 2.0 refused without running
   them, at `disablebinary` or at a drain, counted as an unavailable coordinator, not as a failure) **(report and
   continue)** whatever the number; m1-logs ends with `failed=0`.
   ```
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/5-m4/14-verify.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q44-m4 2>&1 | tee $C/5-m4/15-canary-final.txt
   grep -c coordinator_refused ../captures/q44-m4/canary-events.jsonl | tee $C/5-m4/16-refused-count.txt; grep coordinator_refused ../captures/q44-m4/canary-events.jsonl | cut -c1-300 > $C/5-m4/16b-refused-events.txt
   ansible-playbook $I playbooks/m1-logs.yml -e capture_tag=q44-m4 -e "m1_since=\"$(cat $C/4-node3/03-t0.txt)\"" 2>&1 | tee $C/5-m4/17-m1-logs.txt
   ```
10. Stop the canary and leave the cluster as it is. Expected: `failed=0`.
    ```
    ansible-playbook $I playbooks/canary-stop.yml -e capture_tag=q44-m4 2>&1 | tee $C/5-m4/18-canary-stop.txt
    ```

In the answer: for step 3, the restart time and, from `04-un-poll.txt`, the first time each of the three nodes shows
node 2 `UN` again (and the minutes from the restart); for step 5 the tables of 4.10 for node 2; for step 9, the refused
requests per coordinator and per phase (switch of a node, node 2's restart, flag drop), from `16b-refused-events.txt`.
Commit (section `5-m4`, tag `q44-m4`).

### 6. Source questions (NodeSync and repair; no lab work)
Directory: none (answer only). The memory rule does not apply to this section.
*If the session stops in this section:* write again the question that was interrupted; never rewrite one already in
the committed answer.

Rules (as in Q46): read, do not infer, and give the DSE file and line for every answer (`UNANSWERED` and where you
looked otherwise); **no DSE code**, not even short (no line, expression, comparison, assignment, call or array
access; names alone are fine; behaviour in words); log texts with `<x>` for each placeholder; answer in exactly the
form asked, no extra paragraphs, no drafting text; only files of the DSE tree are evidence about DSE (this
repository is a different code line); DSE citations start with `bdp/` (6.9.26), `bdp-6.8.65/` (the 6.8.65 tree of
Q45.1) or `6.8.66:` followed by the path (tag `6.8.66` of your DSE clone, read with `git -C $HOME/dev/bdp show
6.8.66:<path>`; 6.8.66 is the 6.8 release the runbook now requires).

1. **The flag on new tables in DSE 6.8.** One table:

   | Question | Answer | file:line |
   |---|---|---|
   | In 6.8.66, does a table created without a `nodesync` option get `'enabled': 'true'`? (yes / no / depends: on what) | | |
   | The same for a materialized view in 6.8.66 | | |
   | The same for a table in 6.8.65 (the release of our lab) | | |
   | The same for a table in 6.9.26 (the lab saw yes) | | |

2. **A NodeSync user validation instead of a repair.** One table, for 6.9.26:

   | Question | Answer | file:line |
   |---|---|---|
   | What a user validation (`nodesync validation submit`, DSE's `nodesync` tool) does with a difference it finds between replicas: writes the missing data to the replica that lacks it, or only records it | | |
   | Does it run while the NodeSync service is not running? | | |
   | Does it run on a table whose `nodesync` flag is `'enabled': 'false'`? | | |
   | Where its result is recorded (keyspace, table, columns) | | |

3. **Whether NodeSync was keeping up.** One table, for 6.9.26:

   | Question | Answer | file:line |
   |---|---|---|
   | The table and columns where NodeSync records, per table and range, when it last validated it successfully | | |
   | The command an operator runs to see, per table, how long ago every range was last validated (name the command; no output needed) | | |
   | The setting or option that holds NodeSync's target time per table (`deadline_target_sec`?), and its default | | |

4. **The consistency level of the repair history.** One table, for 6.9.26:

   | Question | Answer | file:line |
   |---|---|---|
   | The consistency level DSE writes `system_distributed.parent_repair_history` with | | |
   | The consistency level DSE writes `system_distributed.repair_history` with | | |

Commit (section `6`, answer only: `git -C ../.. add collect/answers/A44-lab-round-6926.md && git -C ../.. commit -m
"A44: section 6" && git -C ../.. push`).

### 7. Internode TLS — NOT READY (waits for a lab update; do not run)
The lab cannot yet run HCD 2.0 with internode encryption: the upgraded node's configuration does not carry DSE's TLS
settings, and DSE's encryption and its legacy port setting cannot be chosen per run. The lab is updated first; this
section is then written with exact commands and expected results, on a new fresh cluster built with TLS from the
start, and announced. What it will check (`plan/stages.md` stage 11, update of 2026-10-07): on DSE 6.9.26 with the
build of section 0, `internode_encryption: all`, one node upgraded, three configurations (DSE's
`enable_legacy_ssl_storage_port` and our `legacy_ssl_storage_port_enabled` both `false`, nothing changed on DSE, the
runbook's configuration; DSE's `false` and ours `true`; both `true` after a rolling restart of the DSE nodes), all
three expected to work in both directions, then the first one again with `internode_encryption: rack`; captured:
the upgraded node's startup INFO `DSE 6 compatibility mode: also listening for TLS-only internode connections on …`
(in the runs with ours `false`), `ss -tn` on both sides, `nodetool status` from both sides, the canary and
`compatstatus`. Do not wait for it: answer sections 0 to 6 now.

### End
Set the Completeness row of the answer's header, then search the answer file for `{`, `}`, `;` at line ends,
`public `, `private `, `return `, `import `, `new ` (`AGENTS.md`); a hit in a pasted command output or log line is
fine; a hit in your own sentences means code: rewrite it. Then:
```
git -C ../.. add collect/answers/A44-lab-round-6926.md && git -C ../.. commit -m "A44: final" && git -C ../.. push
```
