---
name: lab-dse-hcd-upgrade
description: Use when the user asks to run the end-to-end lab demo of the DSE 6 to HCD 2.0 upgrade, or to set up the lab, install a DSE cluster, upgrade it to HCD 2.0 and finalize the upgrade. Takes a DSE tarball and an HCD 2.0 tarball (it builds nothing), creates a DSE 6.8 or 6.9 cluster on lab VMs (default 3 nodes, 1 data center), verifies it, upgrades every node in place as the runbook says, verifies again, then drops the compatibility mode.
metadata:
  argument-hint: "[DSE tarball] [HCD 2.0 tarball]"
---

# Lab demo: DSE 6 → HCD 2.0, end to end

This skill runs the whole in-place upgrade in the lab (`docs/dse-to-cc5/lab`, Vagrant VMs driven by Ansible). It
builds nothing: it takes a DSE tarball and an HCD 2.0 tarball, and does only the deployment and the runbook.

1. Check the two tarballs.
2. Create a DSE cluster and verify it.
3. Do the runbook's preparation (section 1).
4. Upgrade every node under the canary (section 3), then verify the cluster again.
5. Finalize: drop the compatibility mode (section 5).

With 3 nodes the steps ran for about 40 minutes in the test run (the last section has each step's time); count more
with 6.

The standing rules of `AGENTS.md` apply, especially "The lab submodule" and "The lab host". On top of them:

* **Stop on anything unexpected.** Each step lists what it expects. If the output differs, stop. On a failed request
  or a stall, save the host's kernel log first: `kl <step>` (for example `kl 07`). Then tell the user the step, the
  lines you saw and the output files. Do not recover, retry or improvise.
* **Commit nothing.** The outputs stay in `$HOME/lab-demo/` and in the lab's `captures/`. Only an answer file named
  in the user's prompt may be committed, and only under `docs/dse-to-cc5/collect/answers/`.
* **Never run `git submodule update`**, except the `--init` of step 1 when the lab is not initialised yet. Never add
  or commit `docs/dse-to-cc5/lab`.
* **Keep secrets and binaries out of what you report.** Never paste a password, a `.pcap` or a whole `system.log`
  in your report. Never write the path of a tarball in a committed file.
* **Use the shell blocks as written.** Run every block with `execute_command`, in bash, from
  `docs/dse-to-cc5/lab/ansible`, after step 2. Command lines may be long: copy them whole. Every block starts with
  `need`, which stops it when the settings are not loaded. In a new terminal, load them again first, from any
  directory: `source $HOME/lab-demo/current` (it prints the line of step 2, with the same run tag).
* **Rerun only where a step says so** (steps 7 and 9, after a session that ended). Nothing else is rerun, with one
  exception: a `MEMORY LOW` or `CONTAINERS RUNNING` line from the `mem` that opens a block means nothing else of the
  block ran; close the other workloads (`AGENTS.md`, "The lab host") and run the same block once more. A second `stop`:
  stop.

## Step 0 — Inputs

Use `ask_followup_question` for each answer that is missing from the user's prompt:

| Input | Default | Notes |
|---|---|---|
| DSE tarball | none, required | absolute path of `dse-6.8.<n>…-bin.tar.gz` or `dse-6.9.<n>…-bin.tar.gz`; the release comes from the name |
| HCD 2.0 tarball | none, required | absolute path of a `.tar.gz` of HCD 2.0 with the DSE 6 compatibility code: the HCD product tarball (`hcd-<version>/bin/hcd`, Cassandra under `resources/cassandra`) or a Cassandra tarball of the Apache layout (`bin/cassandra` at its top); it must have `tools/bin/dsepreflight` in its Cassandra tree, which the HCD packaging does not ship yet: ask the user for a tarball that carries it |
| Topology | `one-dc` | `one-dc`: 3 nodes in `dc1`; `two-dc`: 6 nodes, `dc1` and `dc2` (upgraded `dc2` first, the seed last in each) |
| VM prefix and subnet | `dselab_`, `192.168.57` | others only to run beside another lab on the same host (the lab's README), for example `dselab2_` and `192.168.59`; the subnet must not be used by another lab or interface (step 4 checks it) |
| Destroy the current lab? | none, required | yes is required to go on: step 4 destroys every VM of this checkout's lab |

If the user does not confirm the destroy, stop. The flag drop of step 9, after which the lab's cluster cannot go back
to DSE, is part of the demo the user asked for: no other confirmation is asked.

## Step 1 — Checkout and lab commit

From the repository root. The branch checked out must be `dse-to-cc5` or `dse-to-cc5-integration` (any other: stop;
do not check out another branch). This pulls that branch (a fast-forward only: a refusal means local commits, stop)
and checks the lab out at the commit it pins. Expected: `branch <name>`, the `pinned:` line, then `lab at <commit>`
with the same 7 characters.
```
B=$(git branch --show-current); case "$B" in dse-to-cc5|dse-to-cc5-integration) echo "branch $B";; *) echo "branch '$B' is not dse-to-cc5 or dse-to-cc5-integration: stop"; false;; esac && git -c submodule.recurse=false pull --ff-only -q && { [ -e docs/dse-to-cc5/lab/.git ] || git submodule update --init docs/dse-to-cc5/lab; } && P=$(git ls-tree HEAD docs/dse-to-cc5/lab | awk '{print $3}') && [ -n "$P" ] && echo "pinned: ${P:0:7}" && git -C docs/dse-to-cc5/lab fetch -q origin && git -C docs/dse-to-cc5/lab checkout -q $P && [ "$(git -C docs/dse-to-cc5/lab rev-parse HEAD)" = "$P" ] && echo "lab at ${P:0:7}"
```

## Step 2 — Settings

Replace `<topology>`, `<dse tarball>` and `<hcd tarball>` with the step 0 answers. In front of the line, put
`unset LAB_PREFIX LAB_SUBNET; ` for the default VM prefix and subnet, or `export LAB_PREFIX=<prefix>
LAB_SUBNET=<subnet>; ` for others. From the repository root:
```
cd docs/dse-to-cc5/lab/ansible && source ../../../../.bob/skills/lab-dse-hcd-upgrade/lab-env.sh <topology> <dse tarball> <hcd tarball>
```

Expected: one line `settings: DSE <release>, HCD 2.0 <tarball name> (<hcd or apache> layout), topology <topology>
(<3 or 6> nodes), …, VM prefix <prefix>, subnet <subnet>, run demo-<release digits>-<topology>-<UTC time>, outputs in
…; lab <commit>`, with the VM prefix and the subnet of step 0. A line ending in `stop`, or another prefix or subnet,
means stop. Each source of this line starts a new run, with its own tag and
output directory; `$HOME/lab-demo/current` names the last one.

`lab-env.sh` defines the helpers used below:

| Helper | What it does |
|---|---|
| `need` | stops the block unless the settings are loaded in this shell and it is in `docs/dse-to-cc5/lab/ansible` |
| `play <name> <playbook> [args]` | runs the playbook into `$C/<name>.txt` (refused when the file exists) and prints `recap: <n> host line(s), failed=0, unreachable=0`, or the failed hosts |
| `pb <name>` | says whether that playbook is `running`, `finished`, `failed`, `interrupted` or `not run` |
| `tarball <name>` | prints the sha256 of the two tarballs and checks the files of the HCD 2.0 tarball |
| `views <name>` | prints one line per node: its product (`dse`, `cc5`, or `none` when neither runs) and how many nodes it sees `UN` |
| `daemon <name>` | prints the main class of each node's JVM |
| `compat <name>` | prints the compatibility modes of each upgraded node |
| `cr <name> [args]` | reports the canary |
| `subnet` | says whether the lab's subnet is free, or used only by the network of this prefix's lab |
| `mem <name> <MB>` | checks the host's free memory and that no container runs; on a `stop` it fails, and the rest of the block does not run |
| `kl <name>` | saves the host's kernel log since the start of the run |
| `oom <name>` | counts the kernel OOM kills on each node |
| `on <n>` / `nt <n> <dse\|cc5>` | runs a command, or `nodetool`, on node `n` |

## Step 3 — The two tarballs

Before anything is destroyed. This starts the run: it writes its start time. Expected: the start time (UTC), a sha256
line for each tarball, then `layout ok: hcd` (the HCD product tarball) or `layout ok: apache`. A `… is not empty: stop`
line: the run's directory is in use; source step 2's line again for a new run.

A `MISSING` line: the HCD 2.0 tarball lacks what the lab installs (`bin/cassandra`, `bin/nodetool`, `conf/…` of its
Cassandra tree; with the HCD layout also `bin/hcd`, `resources/hcd/conf/hcd.yaml` and exactly one `hcd-core` jar,
without which `bin/hcd` does not start) or what the runbook runs (`tools/bin/dsepreflight`, the preflight tool of the
DSE 6 compatibility code). Stop.
```
need && { [ -z "$(ls -A "$C")" ] || { echo "$C is not empty: stop"; false; }; } && date -u '+%F %T' | tee $C/00-start.txt && tarball 03-tarballs
```

## Step 4 — Destroy the current lab; host checks

Close other heavy workloads first (`AGENTS.md`, "The lab host"). Two-DC settings name the most VMs, so the destroy
uses them, whatever the topology chosen; it destroys only the VMs this checkout's lab created. Expected:
* `Lab destroyed.`;
* then `0`: no VM of the prefix is left (another number: VMs of another checkout with the same prefix, stop);
* then `subnet <subnet>: free`, or `subnet <subnet>: network <name>, no VM of another lab on it` (the network this
  lab left); a `SUBNET … stop` line: another lab uses the subnet, stop;
* then `check-host: exit 0, 0 FAIL line(s)`;
* then the memory lines, `MEMORY OK` with 16384 and `containers: 0`.

A `MEMORY LOW` or `CONTAINERS RUNNING` line: close the other workloads, then run `need && mem 04b 16384`. Still a
`stop`: stop.
```
need && { LAB_TOPOLOGY=two-dc ../test-env/scripts/destroy.sh 2>&1 | tail -1; virsh -c qemu:///system list --all --name | grep -c "^${LAB_PREFIX:-dselab_}"; subnet && { ../test-env/scripts/check-host.sh > $C/04-check-host.txt 2>&1; echo "check-host: exit $?, $(grep -c '^FAIL' $C/04-check-host.txt) FAIL line(s)"; mem 04 16384; }; }
```

## Step 5 — The DSE cluster

About 12 minutes. Expected:
* `MEMORY OK` with 16384 and `containers: 0` (the VMs are created now);
* `recap: … failed=0, unreachable=0`;
* `SUCCESS — DSE <release> deployed.`;
* then, in the `views` lines, every node `(dse)` with `<N> UN; DN: ` and nothing after `DN:` (N = 3 or 6);
* the `oom` lines all `kernel OOM kills 0`;
* `MEMORY OK` with 2048 and `containers: 0`.
```
need && mem 05a 16384 && { ../test-env/scripts/e2e.sh > $C/05-e2e.txt 2>&1; pr $C/05-e2e.txt; grep -m1 '^SUCCESS' $C/05-e2e.txt; views 05-views; oom 05-oom; mem 05 2048; }
```

Then the data set and the counts read at `ALL` (about 1 minute). Expected: `failed=0` twice, then the count lines:
with `one-dc`, one line per table, `"lab.<table>: <n> rows"` (eight tables, from `lab.types_all: 300 rows` to
`lab.counters: 100 rows`); with `two-dc`, three lines per table: at `LOCAL_QUORUM` through a node of `dc1`, then of
`dc2` (each ending in `(LOCAL_QUORUM through <node>)`), then at `ALL`. Write the counts down: every later count must
give the same.
```
need && { play 05-dataset dataset.yml; play 05-verify verify.yml -e lab_count_consistency=ALL; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/05-verify.txt; }
```

## Step 6 — Before the first node (runbook section 1)

The runbook's order: the preflight inspection first, then NodeSync off, then the full repair right before the first
node. About 3 minutes.

First the memory, then `dsepreflight` on every DSE node and its aggregate. Expected:
* `MEMORY OK` with 2048 and `containers: 0`;
* `failed=0`;
* per node a `Result: READY …` line and `exit=0` (warnings in the report are fine);
* from the aggregate, `Reports read: <N>`, `Result: READY` and `exit=0`.

`BLOCKED`, `NOT READY` or an exit other than 0: stop.
```
need && mem 06 2048 && { play 06-preflight dse-preflight.yml -e capture_tag=$G-preflight; grep -HE '^(Result|exit=)' ../captures/$G-preflight/preflight-*.txt; grep -E '^(Reports read|Result|exit=)' ../captures/$G-preflight/aggregate.txt; }
```

Then the runbook's quick check of the build ("Build requirement": the preflight tool lists `--paxos-rollback`,
`--paxos-dir` reads only the directory given, and every node report has the `DSE_RELEASE` note), and the DSE schema
version, to write down before the first node. Expected: `help: 1 --paxos-rollback line, 1 --paxos-dir line;
DSE_RELEASE note in <N> of <N> reports`; then `Schema versions:` and one version line with the addresses of the N
nodes.
```
need && { on 1 "sudo env JAVA_HOME=/usr/lib/jvm/jre-17-openjdk MAX_HEAP_SIZE=256M /tmp/hcd/${T}tools/bin/dsepreflight --help" > $C/06-help.txt 2>&1; echo "help: $(grep -cE '^ +--paxos-rollback ' $C/06-help.txt) --paxos-rollback line, $(grep -c 'Only the directory given is read, not its subdirectories' $C/06-help.txt) --paxos-dir line; DSE_RELEASE note in $(grep -l '^  \[DSE_RELEASE\]' ../captures/$G-preflight/preflight-*.txt | wc -l) of $N reports"; nt 1 dse describecluster > $C/06-schema.txt 2>&1; grep -A1 'Schema versions' $C/06-schema.txt; }
```

Then NodeSync off on DSE, and the full repair, node by node. Expected: `failed=0` twice, then one line per node
`dse-node-<n>.lab (dc<n>): [<two times>] (repair, system_distributed)`.
```
need && { play 06-prepare m1-prepare.yml; play 06-repair dse-repair.yml -e dse_repair_runbook=true -e capture_tag=$G-repair; grep -o '"dse-node-[0-9].lab (dc[12]): [^"]*"' $C/06-repair.txt; }
```

## Step 7 — The upgrade (runbook section 3), under the canary

The canary writes and reads through every node all the time, conditional updates included (`LAB_CANARY_LWT_KEYS`).
Start it, let it run two minutes, mark the start. Expected:
* `MEMORY OK` with 2048 and `containers: 0`;
* `failed=0`;
* then `canary: 1 host line(s), failed=0, unreachable=0 totals: … RESULT: GREEN (report …)`.
```
need && mem 07 2048 && { play 07-canary-start canary-start.yml -e canary_reset=true -e capture_tag=$G; sleep 120; cr 07-canary-mark -e canary_mark=demo-upgrade; }
```
If the session ended before this block printed its last line: stop and report (it is not rerun).

Then every node, one at a time: hints check, drain, HCD 2.0 install with `internode_compatibility_mode: DSE_6`,
start, then a gate. The gate checks the ring, the counts at `ALL` and the canary. About 4 minutes per node.

Expected:
* `failed=0`;
* `Upgraded <N> node(s): […]`;
* `RESULT: GREEN` for the preflight gate and for the gate after each node.
```
need && { play 07-upgrade upgrade-cluster.yml -e lab_canary_since=demo-upgrade -e capture_tag=$G; grep -o '"Upgraded[^"]*' $C/07-upgrade.txt; grep -H '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-*.txt; }
```

*If the session ended before the block printed its lines*, run `need && pb 07-upgrade` (in a new terminal, after
`source $HOME/lab-demo/current`):
* `running: …`: the playbook still runs. Wait, and run `pb` again every few minutes until it says something else.
  Never start a second one.
* `finished`: run the block's two `grep` commands.
* `failed`: stop and report.
* `not run`: the block did not start the playbook. Stop and report.
* `interrupted`: the playbook was killed with the session. Mark the canary again, then rerun the playbook, once. It
  skips the nodes already on HCD 2.0. A refusal of the rerun (a node stopped in the middle of its upgrade runs no
  product: `views` shows it `(none)`), a failure or a second interruption: stop and report.
  ```
  need && { cr 07-canary-rerun -e canary_mark=demo-upgrade-rerun && play 07-upgrade-rerun upgrade-cluster.yml -e lab_canary_since=demo-upgrade-rerun -e capture_tag=$G; grep -o '"Upgraded[^"]*' $C/07-upgrade-rerun.txt; }
  ```

## Step 8 — HCD 2.0 verified

About 1 minute. Expected:
* `MEMORY OK` with 2048 and `containers: 0`;
* every node `(cc5)` with `<N> UN; DN: `;
* each node `main class com.datastax.hcd.server.HcdDaemon` with the `hcd` layout (the HCD jars are loaded), or
  `org.apache.cassandra.service.CassandraDaemon` with the `apache` layout;
* each node `Internode compatibility mode : DSE_6`;
* `failed=0` and the same row counts as step 5;
* then `canary: … RESULT: GREEN (report …)`, or `RED` only with `coordinator … was unavailable` for upgraded nodes
  (each was restarted once);
* the `oom` lines all `0`.
```
need && mem 08 2048 && { views 08-views; daemon 08-daemon; compat 08-compat; play 08-verify verify.yml -e lab_count_consistency=ALL; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/08-verify.txt; cr 08-canary -e canary_since=demo-upgrade -e canary_mark=demo-drop; oom 08-oom; }
```

## Step 9 — Finalize: drop the compatibility mode (runbook section 5)

There is no way back to DSE after this step. Every node restarts with `internode_compatibility_mode: NONE`, one at a
time, each one gated. Then comes a full repair node by node, then the rebuild of the permissions index. About 6
minutes.

Expected:
* `MEMORY OK` with 2048 and `containers: 0`;
* `failed=0`;
* one line per node `dse-node-<n>.lab (dc<n>): … repair command(s) … completed in …`;
* `RESULT: GREEN` for each gate file.
```
need && mem 09 2048 && { play 09-drop drop-compat.yml -e lab_canary_since=demo-drop -e capture_tag=$G; grep -o '"dse-node-[0-9].lab (dc[12]): [0-9]* repair[^"]*"' $C/09-drop.txt; grep -H '^RESULT' ../captures/$G/canary-dc-preflight.txt ../captures/$G/canary-after-none-*.txt ../captures/$G/canary-final.txt; }
```

*If the session ended before the block printed its lines*, run `need && pb 09-drop` (in a new terminal, after
`source $HOME/lab-demo/current`):
* `running: …`: the playbook still runs. Wait, and run `pb` again every few minutes until it says something else.
  Never start a second one.
* `finished`: run the block's two `grep` commands.
* `failed`: stop and report. The refusals are listed in `../captures/$G/refusals.txt`.
* `not run`: the block did not start the playbook. Stop and report.
* `interrupted`: the playbook was killed with the session. Mark the canary again, then rerun the playbook, once. It
  skips the nodes already on `NONE`. A refusal of the rerun, a failure or a second interruption: stop and report.
  ```
  need && { cr 09-canary-rerun -e canary_mark=demo-drop-rerun && play 09-drop-rerun drop-compat.yml -e lab_canary_since=demo-drop-rerun -e capture_tag=$G; grep -o '"dse-node-[0-9].lab (dc[12]): [0-9]* repair[^"]*"' $C/09-drop-rerun.txt; }
  ```

Then the final checks. The canary stops and prints its totals since its start (about 1 minute). Expected:
* each node `Internode compatibility mode : NONE`;
* every node `(cc5)` with `<N> UN; DN: `;
* `failed=0` twice, and the same row counts as step 5;
* the canary's `totals` with `wrong_reads=0`, then `RESULT: GREEN`, or `RED` only with `coordinator … was
  unavailable` (every node was restarted twice in this run); any failure count above 0: say so in the report, with
  the report file;
* the `oom` lines all `0`.
```
need && { compat 09-compat; views 09-views; play 09-verify verify.yml -e lab_count_consistency=ALL; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/09-verify.txt; play 09-canary-stop canary-stop.yml -e capture_tag=$G; grep -hE '^ *(totals|RESULT)' ../captures/$G/canary-report-final.txt; oom 09-oom; date -u '+%F %T' | tee $C/99-end.txt; }
```

## Step 10 — Report

Give the user a short report:

* DSE release, topology, the names and sha256 of the two tarballs and the layout (`$C/03-tarballs.txt`);
* the start and end times (UTC, `$C/00-start.txt` and `$C/99-end.txt`);
* one line per step: as expected, or what differed;
* the DSE schema version of step 6;
* the row counts before and after;
* the canary's final totals;
* where the outputs are (`$C` and `../captures/$G*`).

Leave the cluster running: the user decides when to destroy it, with `../test-env/scripts/destroy.sh`, the same
`LAB_TOPOLOGY`, and the same `LAB_PREFIX` and `LAB_SUBNET`. Do not commit the outputs.

## Durations of the test run

On 2026-10-22, `one-dc`, DSE 6.9.26 and an HCD 2.0 product tarball (`hcd` layout), VMs of 4096 MB, step 1 without its
pull: every step as expected. The times are those of the blocks; the whole run took 55 minutes, pauses between the
steps included.

| Step | Time |
|---|---|
| 3: the two tarballs | a few seconds |
| 4: destroy, host checks | under 1 minute |
| 5: DSE cluster (`e2e.sh`); data set and counts | 12 minutes; 1 minute |
| 6: preflight and aggregate; build check and schema; NodeSync off and repair | 1 minute; under 1 minute; 1 minute |
| 7: canary start; upgrade of 3 nodes | 3 minutes; 12 minutes |
| 8: checks on HCD 2.0 | 1 minute |
| 9: flag drop; final checks | 6 minutes; 1 minute |

The canary's final report was `RED` only for `coordinator dse-node-<n>.lab was unavailable 2 time(s)` on each node (the
upgrade's restart and the flag drop's), with `wrong_reads=0` and no failure.
