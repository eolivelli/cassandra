# Q44 — Lab round on DSE 6.9.26 with the stage 12b build: schema pulls, NodeSync, the flag drop

**Status: READY (2026-10-07) for sections 0 to 7.** Section 7 (internode TLS) was added while sections 0 to 6 ran; it
checks out a newer lab commit by hand (its step 0). Q44 is a checklist: run the steps in order, exactly as written,
copying each command block whole. **If anything differs from the expected result, stop and report; do not recover or
improvise.** Steps marked **(report and continue)** are the only exceptions. In the answer, for every step: its number,
the UTC time (`date -u`) and "as expected" or what differed.

**What it is for.** The first version of the runbook needs these lab facts (`plan/stages.md`, stage 11; the A45, A46
and A47 reviews in `collect/REVIEW-ROUND3.md`):
* how often DSE asks an upgraded node for its schema, and why, with a build that has stage 8's gossip fix (section 4,
  and node 2 in section 5): the A46 review's three steps;
* NodeSync: the runbook's whole user-table procedure (every user table, then the full repair and what it covered),
  and the same change on DSE's own tables with a DSE restart, to see whether DSE accepts and keeps it (sections 2, 3);
* the flag drop with lab `0644cca`, which takes the client traffic off a node before each drain: how many requests are
  refused, and zero failed requests (section 5); the runbook's F3 with `system_distributed`;
* how long the upgraded nodes take to see a restarted DSE node `UN` (section 5);
* four NodeSync and repair source questions (section 6);
* internode TLS between DSE 6.9.26 and the stage 12b build, with lab `8009c3b`: the runbook's configuration
  (`internode_encryption: all`, nothing changed on DSE), then DSE's and our legacy port settings changed, then `rack`
  with a rollback, then `dc` in one data center (section 7).

**On purpose against the runbook.** Section 2 also turns the NodeSync flag off on DSE's own tables and raises
`gc_grace_seconds` on five of them, which runbook §1 item 6 tells operators not to do: it is the check that decides
whether the runbook may allow it. Sections 3 to 5 therefore run on a schema where those tables have the flag off;
say so at the top of the answer.

**Left for later.** Q48, after a lab change: a DSE node that is not a seed restarted while every seed it lists runs
HCD 2.0, and a rollback in that state (the lab makes every node a seed today).

**Answer** in `collect/answers/A44-lab-round-6926.md`, header from `collect/ANSWER-TEMPLATE.md` (questionnaire
`Q44-lab-round-6926.md`; DSE version `6.9.26` with its tag and DSE commit; secondary version: HCD 2.0 with the commit
you build in section 0; comparison baseline n/a (lab run); Completeness: the sections answered), then one section per
section of Q44. Every command writes its output straight into the capture directory (`$C/<section>/<file>`); a summary
in the answer never replaces the file. No passwords in committed files. Facts only, no DSE code. No commits in the lab
submodule or of its pointer. Command lines in the blocks may be longer than the text: copy them whole.

### Host memory (`AGENTS.md`, "The lab host")
Before and during every lab section run no other heavy workload on the host (browsers with many tabs, IDEs, other
builds, other VMs). Each section starts with `mem <dir> <minimum>` (defined in the setup): it saves `free -m` into
`$C/<dir>/host-free.txt`, prints it, and prints `MEMORY OK` or `MEMORY LOW: stop`. The minimum is `16384` before the
VMs are created and `2048` while they run (relaxed 2026-10-07, see `AGENTS.md`); swap used must be below 512. On `MEMORY LOW: stop`: close other workloads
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

**Section 7** commits after each of its sub-runs (`A44: section 7 (c1)` and so on). If the newest line is one of these
other than `A44: section 7 (dc)`, or is `A44: final` while no `A44: section 7 (dc)` line exists (End was run before
section 7 was added), the interrupted section is 7: go on from its line "If the session stops in this section". From
section 7's step 0 on, the lab must be at `8009c3b`, not `0644cca`: never run the setup's first block or `git submodule
update` again. The `pull` above can put the lab back to `0644cca` (it does when git's `submodule.recurse` is set);
section 7's restart rules start by checking out `8009c3b` again.

---

### 0. The HCD 2.0 build of stage 12b (no VMs)
Directory `0-build`, no tag. The build must come from branch `dse-to-cc5-integration` at or after the merge of stage
12b (the TLS ports with DSE 6 nodes and the `EC2_NAMING` and `INTERNODE_TLS` warnings are not in the A41/A42 build).
*If the session stops in this section:* start the section again from step 1.

1. Destroy the Q42 cluster (nothing of it is needed any more), then the memory check. Expected: `destroy.sh` ends
   without an error; `MEMORY OK` with the minimum 16384.
   ```
   unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -5; mem 0-build 16384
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
   Q42). Expected: `MEMORY OK` with 16384; the e2e file contains the line `SUCCESS — DSE 6.9.26 deployed.` (other
   lines follow it) and every recap in it has `failed=0`.
   ```
   mem 1-fresh 16384
   ```
   ```
   unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -2; DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz LAB_MEM=4096 TOOLS_MEM=2048 ../test-env/scripts/e2e.sh 2>&1 | tee $C/1-fresh/01-e2e.txt
   ```
2. Memory with the VMs running, then the data set, NodeSync off and compression, counts. Expected: `MEMORY OK` with
   2048 (the line `mem 1-fresh/vms 2048`); `failed=0` in the three recaps; m1-prepare reports `internode_compression
   all` and NodeSync not running on every node; verify passes `Assert every counter holds the expected value`.
   ```
   mem 1-fresh/vms 2048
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

1. Memory. Expected: `MEMORY OK` with 2048.
   ```
   mem 2-nodesync 2048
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

1. Memory. Expected: `MEMORY OK` with 2048.
   ```
   mem 3-preflight 2048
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

1. Memory. Expected: `MEMORY OK` with 2048.
   ```
   mem 4-node3 2048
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
   with 2048.
   ```
   date -u '+%F %T' | tee $C/4-node3/07-soak-end.txt; nt 3 cc5 compatstatus > $C/4-node3/07-compatstatus-end.txt; head -1 $C/4-node3/07-compatstatus-end.txt; mem 4-node3/after-soak 2048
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

1. Memory. Expected: `MEMORY OK` with 2048.
   ```
   mem 5-m4 2048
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

### 7. Internode TLS (runbook sections 0 and 3b step 3; plan stage 11, update of 2026-10-07)
Directory `7-tls`, capture tags `q44-tls-all` (sub-runs c1, c2 and c3, steps 0 to 9), `q44-tls-rack` (sub-run rack,
steps 10 to 14) and `q44-tls-dc` (sub-run dc, steps 15 to 18). Run it after section 6 is committed. It destroys the
cluster of section 5 (nothing of it is needed any more) and builds three new ones with TLS, one after the other: the
first two are each destroyed before the next is built (two clusters do not fit in the host's memory), the last is left
running. It uses the HCD 2.0 tarball of section 0, which is still in `artifacts/`. If you have already committed `A44:
final` (section 7 did not exist yet then), run section 7 all the same, then "End" again as it says. Five sub-runs, each
committed and pushed at its end: c1 (steps 0 to 6), c2 (step 7), c3 (steps 8 and 9), rack (steps 10 to 14), dc (steps 15
to 18).

**The lab commit.** Section 7 needs lab commit `8009c3b` (internode TLS per run, `internode-tls-apply.yml`,
`internode-tls-check.yml`), which the repository's submodule pointer does not name yet: the pointer stays at `0644cca`
until Q44 is done, then the owner moves it. Step 0 checks `8009c3b` out by hand. **From step 0 on, never run the
setup's first block or `git submodule update`**: they put the lab back to `0644cca`. `git status` then shows
`docs/dse-to-cc5/lab` as modified: never add or commit it (the commit lines of this section name only
`collect/answers/...`, as in the other sections). A `git pull` of the repository can also put the lab back to
`0644cca` (it does when git's `submodule.recurse` is set): the restart rules below and the push fallback of each commit
check the lab again.

**On purpose against the runbook.** c2 and c3 change DSE's `enable_legacy_ssl_storage_port` on running DSE nodes; the
runbook changes nothing on DSE. They check that the build also works when an operator has changed it.

**DSE's stores stay where they are.** The upgraded node reads the keystore and truststore DSE uses, still under
`/opt/dse/resources/cassandra/conf/certs/` (the lab carries their paths as runbook section 3b step 3 says). They must be
moved, and the paths in HCD 2.0's `cassandra.yaml` changed, before DSE is uninstalled. Nothing in section 7 uninstalls
DSE: neither `upgrade-cluster.yml` nor `rollback-node.yml` does, and neither the flag drop nor `dse-uninstall.yml` runs
here. Never run `dse-uninstall.yml` in this section; each cluster is destroyed whole by `destroy.sh`.

**The canary.** Each new cluster gets a new canary run (`canary_reset=true` at steps 5, 11 and 16): the rule of step
4.2 ("the only `canary_reset` of Q44") covers sections 4 and 5. Never reset a canary inside a sub-run otherwise.

**The TLS variables of the lab.** Each command line below sets the variables it needs itself; never `export` them.
* `e2e.sh` reads `LAB_INTERNODE_ENCRYPTION` (the encryption of the new cluster: `all`, `rack` or `dc` here) and
  `LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT` (left unset here: DSE's file then has no `enable_legacy_ssl_storage_port`,
  DSE's default `false`, as on a cluster the runbook upgrades).
* `internode-tls-apply.yml` (c2 and c3) reads `LAB_INTERNODE_ENCRYPTION`, `LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT` and
  `LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED`. It refuses a value of `LAB_INTERNODE_ENCRYPTION` other than the one the
  DSE nodes run with. With one of the other two unset it keeps that setting as it is on the nodes. It writes and
  restarts only the nodes whose setting changes, one at a time.
* The upgrade (`upgrade-cluster.yml`, which runs `upgrade-node.yml`) reads the ports and `server_encryption_options`
  from the DSE node's own `cassandra.yaml` and sets our `legacy_ssl_storage_port_enabled` from
  `LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED` (or `-e lab_cc5_legacy_ssl_storage_port_enabled=…`), `false` when unset:
  this section sets neither at an upgrade (the runbook's `false`).
* The other playbooks of this section do not use the TLS variables: `dataset.yml`, `m1-prepare.yml`, `verify.yml`, the
  canary playbooks, `m1-logs.yml` and `rollback-node.yml`; `internode-tls-check.yml` reads the settings from each
  node's `cassandra.yaml`. `LAB_PREFIX` stays unset (the default `dselab_`: the same lab as sections 0 to 5). Never
  run `dse.yml` or `site.yml` by hand in this section (only `e2e.sh` runs `site.yml`, on new VMs): they refuse to
  render a DSE node with other TLS values than it runs with.

**What it checks**, with the build of section 0 (stage 12b) on DSE 6.9.26, node 3 upgraded:

| Sub-run | `internode_encryption` | DSE's `enable_legacy_ssl_storage_port` | our `legacy_ssl_storage_port_enabled` | Expected |
|---|---|---|---|---|
| c1 (steps 0–6) | `all` | unset (DSE's default `false`; the runbook changes nothing on DSE) | `false` (the runbook's TLS configuration) | works in both directions; node 3 logs the INFO "also listening for TLS-only …" |
| c2 (step 7) | `all` | `false`, written (rolling restart of nodes 1 and 2) | `true` (node 3 restarted) | works in both directions; no INFO line (the socket is opened the upstream way) |
| c3 (steps 8–9) | `all` | `true` (rolling restart of nodes 1 and 2) | `true` (unchanged) | works in both directions; no INFO line |
| rack (steps 10–14) | `rack` | unset | `false` | as c1 (every pair crosses racks: the lab has three racks of one node); then node 3 rolled back to DSE |
| dc (steps 15–18) | `dc` | unset | `false` | works in plain text in both directions (one data center: no pair is encrypted); the INFO line, which names `(dc)` |

"Works in both directions", for an encrypted pair (A45 and A46 reviews, §1, with the dated note of A46 §1; stages.md
stage 11, update of 2026-10-07):
* each DSE node is connected to node 3's `ssl_storage_port` (7001): DSE 6.9.7+ dials a peer whose messaging version is
  below 6.9.7's on that port, whatever its own setting;
* node 3 is connected to each DSE node's `storage_port` (7000): HCD 2.0 dials DSE 6.9.7+ on the port its release
  listens on;
* every node sees every node `UN`;
* the canary has no failed request and no wrong read.

For an unencrypted pair (dc), both connections are on `storage_port` (7000), in plain text.
`playbooks/internode-tls-check.yml` asserts these connections on node 3, every node `UN` from every node, node 3
listening on both ports, and the INFO line exactly when it is expected (ours `false`), and fails otherwise.

**First runs.** Our lab ran c1 and the change of our setting on DSE 6.8.65 (green); these were never run anywhere, so
section 7 is their first test:
* a DSE 6.9.26 cluster built with internode TLS (`e2e.sh`, for `all`, `rack` and `dc`), the upgrade carrying 6.9.26's
  `server_encryption_options` (it refuses a key HCD 2.0 does not have), and `internode-tls-check.yml` on 6.9.26.
  Expected: as each step says. A failed build, a refused upgrade or a failed check: stop and report, with that output.
  DSE's `enable_legacy_ssl_storage_port` shown as `false` where a step expects `unset` (the lab merges its keys onto
  the block DSE ships, which may set it): **(report and continue)**;
* changing DSE's `enable_legacy_ssl_storage_port` on DSE 6.9.7+ (c2, c3). Expected: DSE starts with the key written
  and the cluster works as the table says. DSE refusing to start, or a configuration that does not work: stop and
  report;
* `rack` (DSE 6.9.7+'s TLS on `storage_port` was read for `all` only) and `dc` with one data center (every pair
  unencrypted: plain text on `storage_port` both ways, while node 3 still opens its TLS-only socket). A configuration
  that does not work: stop and report;
* a rollback with TLS (step 14). Expected: node 3 back on DSE, every node `UN`, the canary without failures. The DSE
  nodes stored version 11 for node 3 and may first dial its `ssl_storage_port`, where the restored DSE (setting unset)
  does not listen: failed connections from nodes 1 and 2 to node 3 right after its start are **(report and
  continue)**. The rollback failing, or a node not `UN`: stop and report.

**Stop or continue.** Stop and report on: a recap with `failed` or `unreachable` above 0 (a failed check included); the
lab not at `8009c3b`; a canary failure or wrong read; a RESULT line that is RED for a reason other than `coordinator
dse-node-N.lab was unavailable N time(s)`; a `compatstatus` `grep` that does not print its two lines. **(report and
continue)**, with the facts in the answer: the listening ports of the DSE nodes; in node 3's `Report` line, connections
listed beyond the expected ones (the check asserts the expected ones; it does not forbid others); the refused or failed
connections in node 3's log (a few in the first seconds after a start are expected: a DSE node whose release it did not
know yet); the DSE nodes' warnings after the rollback, and a failed `m1-logs.yml` after the rollback (step 14 says
which); other preflight warnings; the count of the `require_client_auth` WARN. The `grep -c` of node 3's connection
errors counts log lines, not connection attempts, from node 3's last start in `system.log`; if `system.log` has rotated
since that start it counts the whole current file: say so.

*If the session stops in this section,* first run step 0's two lines in the new terminal (after the restart block); the
first must print `8009c3b`. Then go on from the first case below that holds, in this order (`pb` as in the setup; "the
`log` line" is the output of the restart block's `git log`, which lists the newest commits). If a `pb` line below prints
`failed: …`, run the log-save line of the step that wrote that file, if it has one, then stop and report. If a node
answers neither `nt N cc5 status` nor `nt N dse status`, save the logs with this line, then stop and report:
```
for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/7-tls/restart-fail-n$n-log.txt; done
```

* The `log` line shows `A44: section 7 (dc)`: section 7 is done; go on with "End".
* `pb 7-tls/74-canary-stop-dc` prints `finished: …`: write the dc part of the answer and run step 18's commit lines.
* `pb 7-tls/67-upgrade-dc` prints a `finished: …` line: go on from step 16's `grep` lines, then steps 17 and 18.
* `pb 7-tls/67-upgrade-dc` prints only `interrupted: …` lines: run step 16's **rerun line**, then go on as step 16
  says.
* `$C/7-tls/65-canary-start-dc.txt` exists: go on from step 16's second line (never run its canary line again).
* `pb 7-tls/60-e2e-dc` prints `finished: …`: go on from step 15's third block.
* The `log` line shows `A44: section 7 (rack)`: go on from step 15.
* `pb 7-tls/55-canary-stop-rack` prints `finished: …`: write the rack part of the answer and run step 14's commit
  lines.
* `pb 7-tls/49-rollback-n3` prints `finished: …`: run step 14's **rerun poll** (it keeps `49b-un-poll.txt`), then go
  on from step 14's third block.
* `$C/7-tls/48-rollback-start.txt` exists: stop and report. Never run the rollback again and never start DSE or HCD
  2.0 by hand.
* `pb 7-tls/40-upgrade-rack` prints a `finished: …` line: go on from step 11's `grep` lines, then steps 12 to 14.
* `pb 7-tls/40-upgrade-rack` prints only `interrupted: …` lines: run step 11's **rerun line**, then go on as step 11
  says.
* `$C/7-tls/37-canary-start-rack.txt` exists: go on from step 11's second line (never run its canary line again).
* `pb 7-tls/30-e2e-rack` prints `finished: …`: go on from step 10's third block.
* The `log` line shows `A44: section 7 (c3)`: go on from step 10.
* `pb 7-tls/29-canary-stop` prints `finished: …`: write the c3 part of the answer and run step 9's commit lines.
* `pb 7-tls/24-apply-c3` prints a `finished: …` line: go on from step 8's second block, then step 9.
* `pb 7-tls/24-apply-c3` prints only `interrupted: …` lines: run step 8's **rerun line** (it restarts only what is
  left), then go on as step 8 says.
* The `log` line shows `A44: section 7 (c2)`: go on from step 8.
* `pb 7-tls/18-apply-c2` prints a `finished: …` line: go on from step 7's second block.
* `pb 7-tls/18-apply-c2` prints only `interrupted: …` lines: run step 7's **rerun line**, then go on as step 7 says.
* The `log` line shows `A44: section 7 (c1)`: go on from step 7.
* `pb 7-tls/10-upgrade-c1` prints a `finished: …` line: go on from step 5's `grep` lines, then step 6.
* `pb 7-tls/10-upgrade-c1` prints only `interrupted: …` lines: run step 5's **rerun line**, then go on as step 5 says.
* `$C/7-tls/09-canary-start.txt` exists: go on from step 5's second line (never run its canary line again).
* `pb 7-tls/03-e2e` prints `finished: …`: go on from step 2's second block.
* Otherwise: from step 1.

**The commit lines of a sub-run** (`<run>` is `c1`, `c2`, `c3`, `rack` or `dc`; `<tag>` and `<lab>` as each step
says). Write the sub-run's part of the answer **before** them. Expected: the push succeeds.
```
mkdir -p $C/7-tls/<lab> && cp -r ../captures/<tag>/. $C/7-tls/<lab>/
find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
git -C ../.. add collect/answers/A44-lab-round-6926.md collect/answers/captures/q44-6926 && git -C ../.. commit -m "A44: section 7 (<run>)" && git -C ../.. push
```
If the push is rejected, run this once; expected: the push succeeds and the last line prints `8009c3b`. If it fails, or
prints anything else, stop and report.
```
git -C ../.. -c submodule.recurse=false pull --rebase && git -C ../.. push; git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
```

*Update (2026-10-08):* the lab commit is now `8009c3b` (it was `d8c6531`). DSE 6.9.7+ ships
`enable_legacy_ssl_storage_port: false` in its own `cassandra.yaml`; `d8c6531` expected the key to be absent when
`LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT` is unset, and the first e2e run of step 2 failed on that. With `8009c3b` an
unset variable keeps the shipped value. So wherever section 7 expects `enable_legacy_ssl_storage_port` `unset` on a
DSE node (the e2e line of steps 2, 10 and 15 excepted, which print the variable), `false` is expected; in step 4's
`INTERNODE_TLS` text, `(its enable_legacy_ssl_storage_port, false, may stay)` in place of `unset` is expected too.

**Sub-run c1** (`all`, the runbook's configuration).

0. The lab commit with internode TLS. Expected: the first line prints `8009c3b`; the second prints `unset unset unset
   unset`.
   ```
   git -C $R/docs/dse-to-cc5/lab fetch -q origin && git -C $R/docs/dse-to-cc5/lab checkout -q 8009c3bda51246799c02fae787094fad5038f9f8 && git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7
   unset LAB_INTERNODE_ENCRYPTION LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED LAB_PREFIX; echo "${LAB_INTERNODE_ENCRYPTION:-unset} ${LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT:-unset} ${LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED:-unset} ${LAB_PREFIX:-unset}"
   ```
   If the first line prints anything else: stop and report.
1. The cluster of section 5 destroyed, then memory. Expected: `destroy.sh` ends without an error; `MEMORY OK` with
   16384.
   ```
   unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -2; mem 7-tls 16384
   ```
2. A fresh DSE 6.9.26 cluster with `internode_encryption: all` (`<path>` as in section 1.1). First block. Expected:
   the e2e file contains the line `SUCCESS — DSE 6.9.26 deployed.` and right after it `Internode encryption: all;
   enable_legacy_ssl_storage_port: unset`; every recap in it has `failed=0`.
   ```
   LAB_INTERNODE_ENCRYPTION=all DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz LAB_MEM=4096 TOOLS_MEM=2048 ../test-env/scripts/e2e.sh 2>&1 | tee $C/7-tls/03-e2e.txt
   ```
   Second block: memory with the VMs running, the data set, NodeSync off and compression, counts. Expected as section
   1.2 (`MEMORY OK` with 2048 included).
   ```
   mem 7-tls/vms 2048
   ansible-playbook $I playbooks/dataset.yml 2>&1 | tee $C/7-tls/04-dataset.txt
   ansible-playbook $I playbooks/m1-prepare.yml 2>&1 | tee $C/7-tls/05-m1-prepare.txt
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/7-tls/06-verify.txt
   ```
3. DSE before any upgrade. Expected: `failed=0`, and three `Report` lines such as `dse-node-1.lab (dse 6.9.26):
   internode_encryption all, enable_legacy_ssl_storage_port unset, listening on [7000], sees 3 node(s) UN;
   captures/q44-tls-all/c0/tls-dse-node-1.lab.txt` (`6.9.26` is what `dse -v` prints). Other listening ports on a DSE
   node, or `enable_legacy_ssl_storage_port false` in place of `unset` (here and in steps 4 and 5): **(report and
   continue)**.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q44-tls-all/c0 2>&1 | tee $C/7-tls/07-check-c0.txt
   ```
4. The preflight on node 3 (the tool of section 3, on the new cluster). Expected: `Result: READY` and `exit=0`, and a
   warning `INTERNODE_TLS` whose text contains `internode_encryption: all`, `leave out keystore_type,
   truststore_type`, `set store_type: PKCS12`, `carry ssl_storage_port: 7001`, `leave legacy_ssl_storage_port_enabled
   false and do not carry enable_legacy_ssl_storage_port` and `(its enable_legacy_ssl_storage_port, unset, may
   stay)`. Also expected: `AUTH_CONFIG_CHANGE` and `PROXY_GRANT` (as in section 3; m1-prepare has written
   `nodesync: enabled: false` into DSE's file, so no `NODESYNC` warning; the tables keep their `nodesync` flag on in
   this section, which the tool does not report). Other warnings, or other keys after `leave out`: **(report and
   continue)**. A blocking finding or another exit code: stop and report. The first line installs the JDK and the
   tarball as section 3.2 does; expected: `/usr/lib/jvm/jre-17-openjdk` and `/tmp/hcd/tools/bin/dsepreflight`.
   ```
   { on 3 'sudo dnf -y -q install java-17-openjdk-headless && ls -d /usr/lib/jvm/jre-17-openjdk'; on 3 'rm -rf /tmp/hcd && mkdir -p /tmp/hcd && tar xzf - -C /tmp/hcd --strip-components=1' < artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz; on 3 'ls /tmp/hcd/tools/bin/dsepreflight'; } 2>&1 | tee $C/7-tls/08a-jdk-and-tool.txt
   nt 3 dse flush system_schema; nt 3 dse flush system_auth; on 3 'sudo JAVA_HOME=/usr/lib/jvm/jre-17-openjdk /tmp/hcd/tools/bin/dsepreflight --nodetool /opt/dse/bin/nodetool; echo "exit=$?"' 2>&1 | tee $C/7-tls/08-preflight-n3.txt
   ```
5. **c1**: the canary (a new run on this cluster), then node 3 upgraded with the runbook's TLS configuration (nothing
   changed on DSE, ours `false`). Expected:
   * canary: `failed=0` and `RESULT: GREEN`;
   * upgrade: `failed=0` and `Upgraded 1 node(s): ['dse-node-3.lab']`;
   * the first `grep` prints two `RESULT: GREEN` lines;
   * the second `grep` prints `dse-node-3.lab: storage_port 7000, ssl_storage_port 7001, internode_encryption all,
     server_encryption_options keys carried: keystore, keystore_password, require_client_auth,
     require_endpoint_verification, store_type, truststore, truststore_password (passwords not shown), DSE's
     enable_legacy_ssl_storage_port unset not carried, legacy_ssl_storage_port_enabled false` (more keys carried, such
     as `protocol`: **(report and continue)**).
   ```
   ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true -e capture_tag=q44-tls-all 2>&1 | tee $C/7-tls/09-canary-start.txt
   date -u '+%F %T' | tee $C/7-tls/09b-t0.txt; ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-tls-all 2>&1 | tee $C/7-tls/10-upgrade-c1.txt
   grep -h '^RESULT' ../captures/q44-tls-all/canary-preflight.txt ../captures/q44-tls-all/canary-after-dse-node-3.lab.txt
   grep -h -o 'dse-node-3.lab: storage_port [^"]*' ../captures/q44-tls-all/upgrade-dse-node-3.lab.log
   ```
   **Rerun line** (only after a stop, as the restart rules say; it keeps the earlier files and writes a new one):
   ```
   ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-tls-all 2>&1 | tee $C/7-tls/10-upgrade-c1-rerun-$(date -u +%H%M%S).txt
   ```
   Expected on a rerun: `failed=0`, and `Upgraded 0 node(s): []` if node 3 was already upgraded (otherwise as above);
   then the two `grep` lines, as above.
   A configuration that does not work shows up here as a failed upgrade (node 3 not `UN` on both sides, or a red
   gate). Then save the last 200 lines of each node's `system.log`, and stop and report:
   ```
   for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/7-tls/10-fail-n$n-log.txt; done
   ```
6. c1 evidence. Expected:
   * check: `failed=0`, and node 3's `Report` line `dse-node-3.lab (cc5): internode_encryption all,
     legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 3 node(s) UN, INFO line present
     (expected), connected from 192.168.57.11 192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000;
     captures/q44-tls-all/c1/tls-dse-node-3.lab.txt`;
   * nodes 1 and 2: as in step 3, with `captures/q44-tls-all/c1/…`;
   * the first `grep` prints node 3's INFO line, ending `also listening for TLS-only internode connections on
     /192.168.57.13:7001 (ssl_storage_port) although legacy_ssl_storage_port_enabled is false, because DSE 6 nodes
     connect to this node on ssl_storage_port whenever internode_encryption (all) encrypts the connection`;
   * `compatstatus`: the two lines of section 4.5 (each DSE node at `11  (pre-4.0 dialect)`);
   * canary: totals `write_failures=0, read_failures=0, wrong_reads=0`; RESULT GREEN, or RED only with `coordinator
     dse-node-3.lab was unavailable N time(s)` (its switch);
   * the last `grep -c` (refused or failed connections in node 3's log since its start): **(report and continue)**
     whatever the number.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q44-tls-all/c1 2>&1 | tee $C/7-tls/11-check-c1.txt
   grep -h -F 'also listening for TLS-only internode connections' ../captures/q44-tls-all/c1/tls-dse-node-3.lab.txt
   nt 3 cc5 compatstatus > $C/7-tls/12-compatstatus-c1.txt; grep -E '^  192\.168\.57\.1[12]:7000 +11  \(pre-4\.0 dialect\)$' $C/7-tls/12-compatstatus-c1.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q44-tls-all 2>&1 | tee $C/7-tls/13-canary-c1.txt
   on 3 "sudo awk '/Node configuration:\[/{n=NR} {l[NR]=\$0} END{for(i=n;i<=NR;i++) print l[i]}' /var/log/cassandra/system.log | grep -i -E 'failed to connect|Connection refused|SSLHandshakeException'" > $C/7-tls/14-n3-conn-errors-c1.txt; grep -c . $C/7-tls/14-n3-conn-errors-c1.txt
   ```
   Write the c1 part of the answer (steps 0 to 6), then the commit lines with `<lab>` = `lab-all`, `<tag>` =
   `q44-tls-all`, `<run>` = `c1`:
   ```
   mkdir -p $C/7-tls/lab-all && cp -r ../captures/q44-tls-all/. $C/7-tls/lab-all/
   find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
   git -C ../.. add collect/answers/A44-lab-round-6926.md collect/answers/captures/q44-6926 && git -C ../.. commit -m "A44: section 7 (c1)" && git -C ../.. push
   ```

**Sub-run c2** (DSE's setting written `false`, ours `true`).

7. Memory, then DSE's `enable_legacy_ssl_storage_port: false` written (a rolling restart of nodes 1 and 2) and ours
   `true` (node 3 restarted). First two blocks. Expected: `MEMORY OK` with 2048; `failed=0`, and the `Report` lines
   * `dse-node-1.lab (dse): internode_encryption all, enable_legacy_ssl_storage_port false, restarted (settings
     changed); sees every node UN`;
   * the same for node 2;
   * `dse-node-3.lab (cc5): legacy_ssl_storage_port_enabled true, restarted (settings changed); sees every node UN`.
   ```
   mem 7-tls/c2 2048
   ```
   Only after `MEMORY OK`:
   ```
   LAB_INTERNODE_ENCRYPTION=all LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=false LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED=true ansible-playbook $I playbooks/internode-tls-apply.yml 2>&1 | tee $C/7-tls/18-apply-c2.txt
   ```
   **Rerun line** (only after a stop, as the restart rules say). Expected: `failed=0`; the nodes already done report
   `unchanged, not restarted`, a node left half done `restarted (pending from an interrupted run)` or `restarted
   (settings changed)`:
   ```
   LAB_INTERNODE_ENCRYPTION=all LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=false LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED=true ansible-playbook $I playbooks/internode-tls-apply.yml 2>&1 | tee $C/7-tls/18-apply-c2-rerun-$(date -u +%H%M%S).txt
   ```
   If the apply fails (a node does not start, or is not `UN` everywhere), save the logs, then stop and report:
   ```
   for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/7-tls/18-fail-n$n-log.txt; done
   ```
   Second block. Expected:
   * check: `failed=0`; node 3 `dse-node-3.lab (cc5): internode_encryption all, legacy_ssl_storage_port_enabled true,
     listening on [7000, 7001], sees 3 node(s) UN, INFO line absent (not expected), connected from 192.168.57.11
     192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000; …`;
   * nodes 1 and 2: `… internode_encryption all, enable_legacy_ssl_storage_port false, listening on [7000], sees 3
     node(s) UN; …` (their ports: **(report and continue)**);
   * `compatstatus`: as in step 6;
   * canary report: totals `write_failures=0, read_failures=0, wrong_reads=0`, and a RESULT line that is GREEN, or RED
     only with `coordinator dse-node-N.lab was unavailable N time(s)` parts (the restarts);
   * the `grep -c`: **(report and continue)**.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q44-tls-all/c2 2>&1 | tee $C/7-tls/19-check-c2.txt
   nt 3 cc5 compatstatus > $C/7-tls/20-compatstatus-c2.txt; grep -E '^  192\.168\.57\.1[12]:7000 +11  \(pre-4\.0 dialect\)$' $C/7-tls/20-compatstatus-c2.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q44-tls-all 2>&1 | tee $C/7-tls/21-canary-c2.txt
   on 3 "sudo awk '/Node configuration:\[/{n=NR} {l[NR]=\$0} END{for(i=n;i<=NR;i++) print l[i]}' /var/log/cassandra/system.log | grep -i -E 'failed to connect|Connection refused|SSLHandshakeException'" > $C/7-tls/23-n3-conn-errors-c2.txt; grep -c . $C/7-tls/23-n3-conn-errors-c2.txt
   ```
   Write the c2 part of the answer, then the commit lines with `lab-all`, `q44-tls-all` and `c2`:
   ```
   mkdir -p $C/7-tls/lab-all && cp -r ../captures/q44-tls-all/. $C/7-tls/lab-all/
   find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
   git -C ../.. add collect/answers/A44-lab-round-6926.md collect/answers/captures/q44-6926 && git -C ../.. commit -m "A44: section 7 (c2)" && git -C ../.. push
   ```

**Sub-run c3** (both settings `true`).

8. Memory, then DSE's `enable_legacy_ssl_storage_port: true` (a rolling restart of nodes 1 and 2), ours `true` (node 3
   unchanged). First two blocks. Expected: `MEMORY OK` with 2048; `failed=0`; nodes 1 and 2 `…
   enable_legacy_ssl_storage_port true, restarted (settings changed); sees every node UN`; node 3 `dse-node-3.lab (cc5):
   legacy_ssl_storage_port_enabled true, unchanged, not restarted; sees every node UN`.
   ```
   mem 7-tls/c3 2048
   ```
   Only after `MEMORY OK`:
   ```
   LAB_INTERNODE_ENCRYPTION=all LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED=true ansible-playbook $I playbooks/internode-tls-apply.yml 2>&1 | tee $C/7-tls/24-apply-c3.txt
   ```
   **Rerun line** (only after a stop, as the restart rules say; expected as step 7's rerun line):
   ```
   LAB_INTERNODE_ENCRYPTION=all LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT=true LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED=true ansible-playbook $I playbooks/internode-tls-apply.yml 2>&1 | tee $C/7-tls/24-apply-c3-rerun-$(date -u +%H%M%S).txt
   ```
   If the apply fails, save the logs, then stop and report:
   ```
   for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/7-tls/24-fail-n$n-log.txt; done
   ```
   Second block. Expected as step 7's second block, except: nodes 1 and 2 `…
   enable_legacy_ssl_storage_port true, listening on [7000, 7001], …` (their ports: **(report and continue)**), and
   node 3's `Report` line the same as in c2: still connected to the DSE nodes' 7000 (the check fails if it is not).
   Node 3 is not restarted in c3: the last `grep -c` counts from its restart in c2.
   ```
   ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q44-tls-all/c3 2>&1 | tee $C/7-tls/25-check-c3.txt
   nt 3 cc5 compatstatus > $C/7-tls/26-compatstatus-c3.txt; grep -E '^  192\.168\.57\.1[12]:7000 +11  \(pre-4\.0 dialect\)$' $C/7-tls/26-compatstatus-c3.txt
   ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q44-tls-all 2>&1 | tee $C/7-tls/27-canary-c3.txt
   on 3 "sudo awk '/Node configuration:\[/{n=NR} {l[NR]=\$0} END{for(i=n;i<=NR;i++) print l[i]}' /var/log/cassandra/system.log | grep -i -E 'failed to connect|Connection refused|SSLHandshakeException'" > $C/7-tls/27b-n3-conn-errors-c3.txt; grep -c . $C/7-tls/27b-n3-conn-errors-c3.txt
   ```
9. The gate of the `all` cluster, then the canary stopped. Expected: verify passes (`Assert every counter holds the
   expected value`); m1-logs `failed=0`; canary-stop `failed=0`, with totals `write_failures=0, read_failures=0,
   wrong_reads=0` (no failed request since step 5).
   ```
   ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/7-tls/28-verify.txt
   ansible-playbook $I playbooks/m1-logs.yml -e capture_tag=q44-tls-all/logs -e "m1_since=\"$(cat $C/7-tls/09b-t0.txt)\"" 2>&1 | tee $C/7-tls/28b-m1-logs.txt
   ansible-playbook $I playbooks/canary-stop.yml -e capture_tag=q44-tls-all 2>&1 | tee $C/7-tls/29-canary-stop.txt
   ```
   Write the c3 part of the answer (steps 8 and 9), then the commit lines with `lab-all`, `q44-tls-all` and `c3`:
   ```
   mkdir -p $C/7-tls/lab-all && cp -r ../captures/q44-tls-all/. $C/7-tls/lab-all/
   find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
   git -C ../.. add collect/answers/A44-lab-round-6926.md collect/answers/captures/q44-6926 && git -C ../.. commit -m "A44: section 7 (c3)" && git -C ../.. push
   ```

**Sub-run rack** (`internode_encryption: rack`, the runbook's configuration, then a rollback). It destroys the `all`
cluster first: a second cluster does not fit in the host's memory, and nothing of the first is needed any more.

10. The lab checked, the `all` cluster destroyed, memory, then the new cluster. First block. Expected: `lab 8009c3b`
    (`LAB NOT AT 8009c3b: stop`: stop and report, before the e2e block); `destroy.sh` ends without an error; `MEMORY
    OK` with 16384.
    ```
    [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 8009c3b ] && echo "lab 8009c3b" || echo "LAB NOT AT 8009c3b: stop"
    unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -2; mem 7-tls/rack 16384
    ```
    Only after `MEMORY OK`, the new cluster. Expected: the e2e file contains `SUCCESS — DSE 6.9.26 deployed.` and right
    after it `Internode encryption: rack; enable_legacy_ssl_storage_port: unset`; every recap has `failed=0`.
    ```
    LAB_INTERNODE_ENCRYPTION=rack DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz LAB_MEM=4096 TOOLS_MEM=2048 ../test-env/scripts/e2e.sh 2>&1 | tee $C/7-tls/30-e2e-rack.txt
    ```
    Third block. Expected as step 2's second block, then step 3's `Report` lines with `internode_encryption rack` and
    `captures/q44-tls-rack/c0/…`.
    ```
    mem 7-tls/rack-vms 2048
    ansible-playbook $I playbooks/dataset.yml 2>&1 | tee $C/7-tls/31-dataset-rack.txt
    ansible-playbook $I playbooks/m1-prepare.yml 2>&1 | tee $C/7-tls/32-m1-prepare-rack.txt
    ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/7-tls/33-verify-rack.txt
    ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q44-tls-rack/c0 2>&1 | tee $C/7-tls/34-check-rack-c0.txt
    ```
11. The canary (a new run on this cluster), then node 3 upgraded (DSE's setting unset, ours `false`). Expected as
    step 5, with `q44-tls-rack`, and `internode_encryption rack` in the carried line.
    ```
    ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true -e capture_tag=q44-tls-rack 2>&1 | tee $C/7-tls/37-canary-start-rack.txt
    date -u '+%F %T' | tee $C/7-tls/39-t0-rack.txt; ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-tls-rack 2>&1 | tee $C/7-tls/40-upgrade-rack.txt
    grep -h '^RESULT' ../captures/q44-tls-rack/canary-preflight.txt ../captures/q44-tls-rack/canary-after-dse-node-3.lab.txt
    grep -h -o 'dse-node-3.lab: storage_port [^"]*' ../captures/q44-tls-rack/upgrade-dse-node-3.lab.log
    ```
    **Rerun line** (only after a stop, as the restart rules say; expected as step 5's rerun line):
    ```
    ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-tls-rack 2>&1 | tee $C/7-tls/40-upgrade-rack-rerun-$(date -u +%H%M%S).txt
    ```
    A failed upgrade: save the logs, then stop and report:
    ```
    for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/7-tls/40-fail-n$n-log.txt; done
    ```
12. rack evidence. Expected as step 6, with `internode_encryption rack`, `captures/q44-tls-rack/c1/…`, and the INFO
    line ending `whenever internode_encryption (rack) encrypts the connection`; verify passes. Node 3's log also has,
    at its start, the WARN `Setting require_client_auth is incompatible with 'rack' and 'dc' internode_encryption
    values.` (HCD 2.0's own warning; `require_client_auth: true` is carried from DSE): its `grep -c` prints `1` or more
    **(report and continue)**; write the number down.
    ```
    ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q44-tls-rack/c1 2>&1 | tee $C/7-tls/41-check-rack.txt
    grep -h -F 'also listening for TLS-only internode connections' ../captures/q44-tls-rack/c1/tls-dse-node-3.lab.txt
    on 3 "sudo grep -c 'Setting require_client_auth is incompatible' /var/log/cassandra/system.log" | tee $C/7-tls/41b-n3-client-auth-warn.txt
    nt 3 cc5 compatstatus > $C/7-tls/42-compatstatus-rack.txt; grep -E '^  192\.168\.57\.1[12]:7000 +11  \(pre-4\.0 dialect\)$' $C/7-tls/42-compatstatus-rack.txt
    ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/7-tls/43-verify-rack.txt
    on 3 "sudo awk '/Node configuration:\[/{n=NR} {l[NR]=\$0} END{for(i=n;i<=NR;i++) print l[i]}' /var/log/cassandra/system.log | grep -i -E 'failed to connect|Connection refused|SSLHandshakeException'" > $C/7-tls/44-n3-conn-errors-rack.txt; grep -c . $C/7-tls/44-n3-conn-errors-rack.txt
    ```
13. The canary and the logs before the rollback. Expected: totals `write_failures=0, read_failures=0,
    wrong_reads=0`; RESULT GREEN, or RED only with `coordinator dse-node-3.lab was unavailable N time(s)`; m1-logs
    `failed=0`.
    ```
    ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q44-tls-rack 2>&1 | tee $C/7-tls/45-canary-rack.txt
    ansible-playbook $I playbooks/m1-logs.yml -e capture_tag=q44-tls-rack/logs -e "m1_since=\"$(cat $C/7-tls/39-t0-rack.txt)\"" 2>&1 | tee $C/7-tls/46-m1-logs-rack.txt
    ```
14. **A rollback with TLS** (runbook section 4 as the lab automates it, without section 4 step 5: no
    `dsepreflight --paxos-rollback` here; M5b checked it). First block, **once**: node 3 back to DSE. Expected:
    `failed=0` (the playbook delivers node 3's hints first, waits up to 10 minutes for that, then restores DSE's
    configuration saved at the upgrade and starts DSE until node 3 sees itself `UN`). If it fails or refuses: save the
    logs with the line below, then stop and report; never run the rollback again, and never start DSE or HCD 2.0 by
    hand.
    ```
    date -u '+%F %T' | tee $C/7-tls/48-rollback-start.txt; ansible-playbook $I playbooks/rollback-node.yml -e target=dse-node-3.lab 2>&1 | tee $C/7-tls/49-rollback-n3.txt
    ```
    Only if the rollback failed or refused, or the poll below does not end as expected:
    ```
    for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/7-tls/49-fail-n$n-log.txt; done
    ```
    Second block, right after a rollback that ended with `failed=0`: how node 3 is seen from nodes 1, 2 and 3, every
    10 to 15 s, until all three see it `UN` (at most about 30 minutes). Nodes 1 and 2 may take a while: they stored
    version 11 for node 3 and may first dial its `ssl_storage_port`. Expected: the last line is `node1-sees=UN
    node2-sees=UN node3-sees=UN`; how long it took is a result. If the last line is not that one: save the logs with
    the line above, then stop and report.
    ```
    for i in $(seq 1 120); do a=$(nt 1 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); b=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); c=$(nt 3 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node1-sees=$a node2-sees=$b node3-sees=$c"; [ "$a$b$c" = UNUNUN ] && break; sleep 10; done 2>&1 | tee $C/7-tls/49b-un-poll.txt
    ```
    **Rerun poll** (only after a stop, as the restart rules say; expected as the second block):
    ```
    for i in $(seq 1 120); do a=$(nt 1 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); b=$(nt 2 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); c=$(nt 3 dse status 2>/dev/null | grep '192\.168\.57\.13 ' | cut -c1-2); echo "$(date -u +%T) node1-sees=$a node2-sees=$b node3-sees=$c"; [ "$a$b$c" = UNUNUN ] && break; sleep 10; done 2>&1 | tee $C/7-tls/49c-un-poll.txt
    ```
    Third block. Expected:
    * check: `failed=0`, and three `Report` lines `dse-node-N.lab (dse 6.9.26): internode_encryption rack,
      enable_legacy_ssl_storage_port unset, listening on [7000], sees 3 node(s) UN; captures/q44-tls-rack/rollback/…`
      (ports: **(report and continue)**);
    * the WARN and ERROR lines of nodes 1 and 2 that name node 3 (`192.168.57.13`): **(report and continue)**; in the
      answer, those dated after the time in `48-rollback-start.txt`, and their count;
    * verify passes;
    * canary report: totals `write_failures=0, read_failures=0, wrong_reads=0`; RESULT GREEN, or RED only with
      `coordinator dse-node-3.lab was unavailable N time(s)` (its switches);
    * m1-logs, which reads only the time from the rollback on: `failed=0`, or a failure whose only cause is
      `handshake_errors` above 0 on a DSE node: **(report and continue)**, with that node's `logs-…` file from
      `../captures/q44-tls-rack/logs-rollback/` pasted in the answer; any other failure: stop and report;
    * canary-stop `failed=0` with the same totals.
    ```
    ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q44-tls-rack/rollback 2>&1 | tee $C/7-tls/50-check-rollback.txt
    for n in 1 2; do on $n "sudo grep -E '^(WARN|ERROR) ' /var/log/cassandra/system.log | grep -F '192.168.57.13' | tail -60" > $C/7-tls/51-n$n-warn-node3.txt; echo "node $n: $(grep -c . $C/7-tls/51-n$n-warn-node3.txt)"; done
    ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/7-tls/52-verify-rollback.txt
    ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q44-tls-rack 2>&1 | tee $C/7-tls/53-canary-rollback.txt
    ansible-playbook $I playbooks/m1-logs.yml -e capture_tag=q44-tls-rack/logs-rollback -e "m1_since=\"$(cat $C/7-tls/48-rollback-start.txt)\"" 2>&1 | tee $C/7-tls/54-m1-logs-rollback.txt
    ansible-playbook $I playbooks/canary-stop.yml -e capture_tag=q44-tls-rack 2>&1 | tee $C/7-tls/55-canary-stop-rack.txt
    ```
    Write the rack part of the answer (steps 10 to 14), then the commit lines with `lab-rack`, `q44-tls-rack` and
    `rack`:
    ```
    mkdir -p $C/7-tls/lab-rack && cp -r ../captures/q44-tls-rack/. $C/7-tls/lab-rack/
    find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
    git -C ../.. add collect/answers/A44-lab-round-6926.md collect/answers/captures/q44-6926 && git -C ../.. commit -m "A44: section 7 (rack)" && git -C ../.. push
    ```

**Sub-run dc** (`internode_encryption: dc` in one data center: no pair is encrypted). It destroys the `rack` cluster
first, for the same reason.

15. As step 10, with `dc`. First block. Expected as step 10's first block.
    ```
    [ "$(git -C $R/docs/dse-to-cc5/lab log -1 --format=%h --abbrev=7)" = 8009c3b ] && echo "lab 8009c3b" || echo "LAB NOT AT 8009c3b: stop"
    unset LAB_NODES CC5_NODES TOOLS_ENABLED; ../test-env/scripts/destroy.sh 2>&1 | tail -2; mem 7-tls/dc 16384
    ```
    Only after `MEMORY OK`, the new cluster. Expected as step 10's second block, with `Internode encryption: dc;
    enable_legacy_ssl_storage_port: unset`.
    ```
    LAB_INTERNODE_ENCRYPTION=dc DSE_TARBALL=<path>/dse-6.9.26-0c77b67-bin.tar.gz LAB_MEM=4096 TOOLS_MEM=2048 ../test-env/scripts/e2e.sh 2>&1 | tee $C/7-tls/60-e2e-dc.txt
    ```
    Third block. Expected as step 2's second block, then step 3's `Report` lines with `internode_encryption dc` and
    `captures/q44-tls-dc/c0/…` (ports: **(report and continue)**).
    ```
    mem 7-tls/dc-vms 2048
    ansible-playbook $I playbooks/dataset.yml 2>&1 | tee $C/7-tls/61-dataset-dc.txt
    ansible-playbook $I playbooks/m1-prepare.yml 2>&1 | tee $C/7-tls/62-m1-prepare-dc.txt
    ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/7-tls/63-verify-dc.txt
    ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q44-tls-dc/c0 2>&1 | tee $C/7-tls/64-check-dc-c0.txt
    ```
16. The canary (a new run on this cluster), then node 3 upgraded. Expected as step 5, with `q44-tls-dc`, and
    `internode_encryption dc` in the carried line.
    ```
    ansible-playbook $I playbooks/canary-start.yml -e canary_reset=true -e capture_tag=q44-tls-dc 2>&1 | tee $C/7-tls/65-canary-start-dc.txt
    date -u '+%F %T' | tee $C/7-tls/66-t0-dc.txt; ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-tls-dc 2>&1 | tee $C/7-tls/67-upgrade-dc.txt
    grep -h '^RESULT' ../captures/q44-tls-dc/canary-preflight.txt ../captures/q44-tls-dc/canary-after-dse-node-3.lab.txt
    grep -h -o 'dse-node-3.lab: storage_port [^"]*' ../captures/q44-tls-dc/upgrade-dse-node-3.lab.log
    ```
    **Rerun line** (only after a stop, as the restart rules say; expected as step 5's rerun line):
    ```
    ansible-playbook $I playbooks/upgrade-cluster.yml -e '{"lab_upgrade_order":["dse-node-3.lab"]}' -e lab_upgrade_limit=1 -e capture_tag=q44-tls-dc 2>&1 | tee $C/7-tls/67-upgrade-dc-rerun-$(date -u +%H%M%S).txt
    ```
    A failed upgrade: save the logs, then stop and report:
    ```
    for n in 1 2 3; do on $n 'sudo tail -200 /var/log/cassandra/system.log' > $C/7-tls/67-fail-n$n-log.txt; done
    ```
17. dc evidence. Expected:
    * check: `failed=0`, and node 3's `Report` line `dse-node-3.lab (cc5): internode_encryption dc,
      legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 3 node(s) UN, INFO line present
      (expected), connected from  on 7001 and to 192.168.57.11:7000 192.168.57.12:7000;
      captures/q44-tls-dc/c1/tls-dse-node-3.lab.txt`: the list after `connected from` is empty (nothing on 7001: no
      pair is encrypted), and the check has asserted, per DSE node, a connection from it to node 3's 7000 and one from
      node 3 to its 7000 (a DSE node connected to node 3's 7001 anyway: **(report and continue)**);
    * the INFO line as in step 6, ending `whenever internode_encryption (dc) encrypts the connection`;
    * the WARN count, `compatstatus`, verify and the `grep -c` as in step 12.
    ```
    ansible-playbook $I playbooks/internode-tls-check.yml -e capture_tag=q44-tls-dc/c1 2>&1 | tee $C/7-tls/68-check-dc.txt
    grep -h -F 'also listening for TLS-only internode connections' ../captures/q44-tls-dc/c1/tls-dse-node-3.lab.txt
    on 3 "sudo grep -c 'Setting require_client_auth is incompatible' /var/log/cassandra/system.log" | tee $C/7-tls/68b-n3-client-auth-warn-dc.txt
    nt 3 cc5 compatstatus > $C/7-tls/69-compatstatus-dc.txt; grep -E '^  192\.168\.57\.1[12]:7000 +11  \(pre-4\.0 dialect\)$' $C/7-tls/69-compatstatus-dc.txt
    ansible-playbook $I playbooks/verify.yml -e lab_count_consistency=ALL 2>&1 | tee $C/7-tls/70-verify-dc.txt
    on 3 "sudo awk '/Node configuration:\[/{n=NR} {l[NR]=\$0} END{for(i=n;i<=NR;i++) print l[i]}' /var/log/cassandra/system.log | grep -i -E 'failed to connect|Connection refused|SSLHandshakeException'" > $C/7-tls/71-n3-conn-errors-dc.txt; grep -c . $C/7-tls/71-n3-conn-errors-dc.txt
    ```
18. Canary report and stop, m1-logs; leave the cluster as it is. Expected: canary totals `write_failures=0,
    read_failures=0, wrong_reads=0` and RESULT as in step 13; `failed=0` in the three recaps.
    ```
    ansible-playbook $I playbooks/canary-report.yml -e capture_tag=q44-tls-dc 2>&1 | tee $C/7-tls/72-canary-dc.txt
    ansible-playbook $I playbooks/m1-logs.yml -e capture_tag=q44-tls-dc/logs -e "m1_since=\"$(cat $C/7-tls/66-t0-dc.txt)\"" 2>&1 | tee $C/7-tls/73-m1-logs-dc.txt
    ansible-playbook $I playbooks/canary-stop.yml -e capture_tag=q44-tls-dc 2>&1 | tee $C/7-tls/74-canary-stop-dc.txt
    ```
    Write the dc part of the answer (steps 15 to 18), then the commit lines with `lab-dc`, `q44-tls-dc` and `dc`:
    ```
    mkdir -p $C/7-tls/lab-dc && cp -r ../captures/q44-tls-dc/. $C/7-tls/lab-dc/
    find $C -name '*.log' -exec sh -c 'mv "$1" "${1%.log}.txt"' _ {} \;
    git -C ../.. add collect/answers/A44-lab-round-6926.md collect/answers/captures/q44-6926 && git -C ../.. commit -m "A44: section 7 (dc)" && git -C ../.. push
    ```

In the answer (each sub-run's part with its commit):
* the lab commit printed by step 0;
* one table, a row per sub-run (c1, c2, c3, rack, rack after the rollback, dc), with: node 3's and a DSE node's
  listening ports; the connections of node 3's `Report` line (n/a after the rollback: node 3 runs DSE); the INFO line
  present or absent; every node `UN` from every node (yes/no); the canary totals; node 3's refused or failed connections
  since its start (the count and, when there are any, the first three lines with their times against node 3's start,
  from the `Node configuration:` line);
* the preflight's `INTERNODE_TLS` text (step 4), pasted whole;
* the count of the `require_client_auth` WARN (steps 12 and 17);
* for the rollback (step 14): its start time, how long it took (from its file), the time each node first shows node 3
  `UN` in `49b-un-poll.txt`, and the warnings of nodes 1 and 2 that name node 3 after the start time.

### End
Set the Completeness row of the answer's header, then search the answer file for `{`, `}`, `;` at line ends,
`public `, `private `, `return `, `import `, `new ` (`AGENTS.md`); a hit in a pasted command output or log line is
fine; a hit in your own sentences means code: rewrite it. Then:
```
git -C ../.. add collect/answers/A44-lab-round-6926.md && git -C ../.. commit -m "A44: final" && git -C ../.. push
```
If you ran this End before section 7 was added: after section 7, set the Completeness row again (sections 0 to 7),
repeat the search, and commit with the message `A44: final (section 7)` in place of `A44: final`. Once section 7 has
run, if this push is rejected, use section 7's fallback line (it keeps the lab at `8009c3b`) in place of the setup's.
