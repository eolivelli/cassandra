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

With 3 nodes the steps ran for 34 to 41 minutes in the test runs, with the large VMs (the last section has each
step's time); count more with 6. With the default VM size, small, the host needs 9216 MB of available memory before the
VMs start with 3 nodes, 15360 MB with 6 (step 0).

The standing rules of `AGENTS.md` apply, especially "The lab submodule" and "The lab host". On top of them:

* **Stop on anything unexpected.** Each step lists what it expects. If the output differs, stop. On a failed request
  or a stall, save the host's kernel log first: `need && kl <step>` (for example `need && kl 07`). Then tell the user
  the step, the lines you saw and the output files. Do not recover, retry or improvise, except as the rerun rule below
  says.
* **Asking the user.** Where this skill says to ask the user, use `ask_followup_question` when your tools have it;
  else stop and ask in your reply.
* **Commit nothing.** The outputs stay in `$HOME/lab-demo/` and in the lab's `captures/`. Only an answer file named
  in the user's prompt may be committed, and only under `docs/dse-to-cc5/collect/answers/`.
* **Never run `git submodule update`**, except the `--init` of step 1 when the lab is not initialised yet. Never add
  or commit `docs/dse-to-cc5/lab`.
* **Keep secrets and binaries out of what you report.** Never paste a password, a `.pcap` or a whole `system.log`
  in your report. Never write the path of a tarball in a committed file.
* **Use the shell blocks as written.** Run every block with `execute_command`, in bash. Command lines may be long:
  copy them whole. Every block starts with `need`, which stops it when the settings are not loaded or the shell is not
  in `docs/dse-to-cc5/lab/ansible`.
* **Source `lab-env.sh` with arguments once, in step 2.** That source starts the run (its tag, its output directory)
  and writes the settings file `$HOME/lab-demo/current-<prefix>`, where `<prefix>` is the VM prefix of step 0
  (`dselab_` by default; `ls $HOME/lab-demo/current-*` lists the files). Never source `lab-env.sh` with arguments
  again: while the run has not ended that is refused (`the run … is not finished: … stop`).
* **Load the settings file in every command, from step 3 on.** Each `execute_command` call runs in a new shell: neither
  the settings nor the directory carry over, and its `cwd` parameter does not load them. So put `source
  $HOME/lab-demo/current-<prefix> && ` in front of every block and every `wt` call, before `need && `, for example
  `source $HOME/lab-demo/current-dselab_ && need && wt 05-cluster`. From any directory, it loads the run's settings,
  changes to `docs/dse-to-cc5/lab/ansible` and prints one line, `settings: run <tag> loaded, VM size <size> (host memory
  check <MB> MB), VM prefix <prefix>, subnet <subnet>; lab <commit>`, before the block's lines (another tag or a line
  ending in `stop`: stop). The same applies to the short blocks quoted in the text. `need: command not found` or `the
  settings are not loaded in this shell …` means it was left out: run the block again with it.
* **Long blocks run in the background.** `execute_command` ends a command after 270 seconds, and a block that runs a
  playbook can take longer (about 10 minutes with 3 nodes, about 20 with 6). Each of them is marked **long** below and
  is written as a here-document given to `long <name>`: copy its lines from `need && ` (with the load of the settings
  file in front, above) to the closing `BLOCK`, which stands alone at the start of its line, as one command.
  `long` starts the block in the background, detached from the terminal and the session, and prints `started <name>
  …`. Then run `need && wt <name>`. **The poll rule:** each time `wt` prints `running: …`, run `need && wt <name>`
  again right away; it waits by itself, at most 4 minutes per call, so never sleep or wait yourself, and start nothing
  else meanwhile (when the tool warns that the same call repeats, that is expected: call it again). When the block
  ends, `wt` prints `finished exit=<n>: <name>, output below` and then the block's lines, which are the lines the step
  expects (`exit=<n>` is the status of the block's last command: judge by the lines). `died: …` (no process of the
  block is left, and it wrote no exit status): stop and report, except for the blocks `07-upgrade` and `09-drop`,
  whose steps say what to do. If the session ends while a long block runs, the block goes on: in the new session,
  `source $HOME/lab-demo/current-<prefix> && need && wt <name>`. The other blocks are short (under 1 minute) and run
  directly.
* **Rerun only where this skill says so**, once, and keep the earlier outputs: put `rerun && ` right after `need && `
  in the block (`need && rerun && long <name> <<'BLOCK'` for a long block). In that block, an output file written
  again is not refused or overwritten: the earlier one is kept as `<name>.failed-<n>.<ext>`. A rerun is allowed:
  * in steps 7 and 9, when the upgrade or the flag drop was interrupted (they say how, with blocks of their own);
  * after a `VPN ON` line from step 4's `vpn`, once the user turned the VPNs off: nothing after it ran, rerun the
    same block (when the user says to go on with the VPN on, run the block without `vpn && `);
  * after a `MEMORY LOW` or `CONTAINERS RUNNING` line from a `mem`. Close the other workloads (`AGENTS.md`, "The lab
    host"). When that `mem` opens its block, nothing after it ran: rerun the same block. When it closes its block (the
    last `mem` of steps 4 and 5), rerun only that check, under the same name with `b` added:
    `need && mem 04b $HOST_MIN_MB`, `need && mem 05b 2048`; never the destroy or the cluster again;
  * after a lab network problem, except in the blocks `07-upgrade`, `07-upgrade-rerun`, `09-drop` and `09-drop-rerun`
    (there a failure follows the step's own `failed` path: stop and report). A lab network problem is a download that
    failed: a `dnf` package (a curl error or a timeout on the AlmaLinux mirrors, `Failed to download`, `Cannot download
    repomd.xml`; the lab's `dnf` tasks retry five times first), the Vagrant box or the Ansible collections of `e2e.sh`;
    or a `NETWORK DOWN` line from `net`. It is a problem of the host, not a result of the step (a preflight `BLOCKED` is
    a result). Run `need && net`. When a line is not `200`, check the host: its VPNs with `need && vpn` (connecting or
    disconnecting one can break the NAT of the VMs; here its `VPN ON` line is a finding to report, not a stop of its
    own), `sysctl net.ipv4.ip_forward` (must be `1`) and its default route (`ip route`); tell the user what you found
    and let them fix it. Once `net` prints `200` on every line, rerun the failed block (step 5 has a block of its own
    for it).

  A second `stop` or failure of the same block: stop.

## Step 0 — Inputs

Take the answers from the user's prompt. Ask the user for each one missing (the rules).

| Input | Default | Notes |
|---|---|---|
| DSE tarball | none, required | absolute path of `dse-6.8.<n>…-bin.tar.gz` or `dse-6.9.<n>…-bin.tar.gz`; the release comes from the name |
| HCD 2.0 tarball | none, required | absolute path of a `.tar.gz` of HCD 2.0 with the DSE 6 compatibility code: the HCD product tarball (`hcd-<version>/bin/hcd`, Cassandra under `resources/cassandra`) or a Cassandra tarball of the Apache layout (`bin/cassandra` at its top); it must have `tools/bin/dsepreflight` in its Cassandra tree, which the HCD packaging does not ship yet: ask the user for a tarball that carries it |
| Topology | `one-dc` | `one-dc`: 3 nodes in `dc1`; `two-dc`: 6 nodes, `dc1` and `dc2` (upgraded `dc2` first, the seed last in each) |
| VM size | `small` | `small`: node VMs of 2048 MB (heaps of 531 MB) and a tools VM of 1024 MB; the host needs 9216 MB available before the VMs start with `one-dc`, 15360 MB with `two-dc`. `large`: node VMs of 4096 MB and a tools VM of 2048 MB, `one-dc` only, the host needs 16384 MB. Only these two words; `two-dc` takes only `small` |
| VM prefix and subnet | `dselab_`, `192.168.57` | others only to run beside another lab on the same host (the lab's README), for example `dselab2_` and `192.168.59`; the subnet must not be used by another lab or interface (step 4 checks it) |
| Destroy the current lab? | none, required | yes is required to go on: step 4 destroys every VM of this checkout's lab |

If the user does not confirm the destroy, stop. The flag drop of step 9, after which the lab's cluster cannot go back
to DSE, is part of the demo the user asked for: no other confirmation is asked.

## Step 1 — Checkout and lab commit

From the repository root. The branch checked out must be `dse-to-cc5` or `dse-to-cc5-integration` (any other: stop;
do not check out another branch). This pulls that branch (a fast-forward only: a refusal means local commits, stop)
and checks the lab out at the commit it pins. Expected: `branch <name>`, the `pinned:` line, then `lab at <commit>`
with the same 7 characters. When the pull changed this skill, a line `the pull changed the skill: …` comes after
`branch <name>`: read this file again (`lab-env.sh` comes from the new commit by itself), then start again from step
0 with the new text (running step 1 again is harmless: its second pull changes nothing).
```
B=$(git branch --show-current); case "$B" in dse-to-cc5|dse-to-cc5-integration) echo "branch $B";; *) echo "branch '$B' is not dse-to-cc5 or dse-to-cc5-integration: stop"; false;; esac && K0=$(git rev-parse HEAD:.bob/skills/lab-dse-hcd-upgrade) && git -c submodule.recurse=false pull --ff-only -q && { [ "$K0" = "$(git rev-parse HEAD:.bob/skills/lab-dse-hcd-upgrade)" ] || echo "the pull changed the skill: read .bob/skills/lab-dse-hcd-upgrade/SKILL.md again, then start again from step 0"; } && { [ -e docs/dse-to-cc5/lab/.git ] || git submodule update --init docs/dse-to-cc5/lab; } && P=$(git ls-tree HEAD docs/dse-to-cc5/lab | awk '{print $3}') && [ -n "$P" ] && echo "pinned: ${P:0:7}" && git -C docs/dse-to-cc5/lab fetch -q origin && git -C docs/dse-to-cc5/lab checkout -q $P && [ "$(git -C docs/dse-to-cc5/lab rev-parse HEAD)" = "$P" ] && echo "lab at ${P:0:7}"
```

## Step 2 — Settings

Replace `<topology>`, `<vm size>` (`small` or `large`), `<dse tarball>` and `<hcd tarball>` with the step 0 answers. In
front of the line, put `unset LAB_PREFIX LAB_SUBNET; ` for the default VM prefix and subnet, or `export
LAB_PREFIX=<prefix> LAB_SUBNET=<subnet>; ` for others. Run it once (the rules); from the repository root:
```
cd docs/dse-to-cc5/lab/ansible && source ../../../../.bob/skills/lab-dse-hcd-upgrade/lab-env.sh <topology> <vm size> <dse tarball> <hcd tarball>
```

Expected: one line `settings: DSE <release>, HCD 2.0 <tarball name> (<hcd or apache> layout), topology <topology>
(<3 or 6> nodes), VM size <vm size> (VMs <MB> MB + tools <MB> MB, host memory check <MB> MB), …, VM prefix <prefix>,
subnet <subnet>, run demo-<release digits>-<topology>-<UTC time>, outputs in …; lab <commit>`, with the VM size, the VM
prefix and the subnet of step 0. The host memory check is the memory steps 4 and 5 ask for before the VMs start
(`HOST_MIN_MB` in their blocks): 9216 with `one-dc small`, 16384 with `one-dc large`, 15360 with `two-dc small`. A line
ending in `stop`, or another VM size, prefix or subnet, means stop (`two-dc` with `large` is refused: `the VM size large
is for one-dc only … stop`; a line without the VM size: `the second argument must be the VM size … stop`). This source
starts the run, with its own tag and output directory; `$HOME/lab-demo/current-<prefix>` names it, and loads it again in
a shell without the settings (the rules).

`the run <tag> is not finished: … stop`: an earlier run of this lab did not reach its end. Ask the user whether to
start a new run anyway; only on a yes, run the line again with `--new ` before `<topology>`; on a no, stop.

`lab-env.sh` defines the helpers used below:

| Helper | What it does |
|---|---|
| `need` | stops the block unless the settings are loaded in this shell and it is in `docs/dse-to-cc5/lab/ansible` |
| `step <n>` | after `need` (and `rerun`) in the first block of a step: records that the step begins; prints nothing |
| `long <name>` | runs a long block (its here-document) in the background; prints `started <name> …` |
| `wt <name>` | waits for that long block, at most 4 minutes per call: `running: …`, `finished exit=<n>: …` and the block's lines, `died: …` or `not started: …` |
| `rerun` | right after `need`: in this block, earlier outputs are kept as `<name>.failed-<n>.<ext>` instead of refused or overwritten |
| `play <name> <playbook> [args]` | runs the playbook into `$C/<name>.txt` (refused when the file exists, except in a rerun) and prints `recap: <n> host line(s), failed=0, unreachable=0`, or the failed hosts |
| `pb <name>` | says whether the playbook of `play <name>` is `running`, `finished`, `failed`, `interrupted` or `not run` |
| `tarball <name>` | prints the sha256 of the two tarballs and checks the files of the HCD 2.0 tarball |
| `views <name>` | prints one line per node: its product (`dse`, `cc5`, or `none` when neither runs) and how many nodes it sees `UN` |
| `daemon <name>` | prints the main class of each node's JVM |
| `compat <name>` | prints the compatibility modes of each upgraded node |
| `cr <name> [args]` | reports the canary |
| `subnet` | says whether the lab's subnet is free, or used only by the network of this prefix's lab |
| `chk <name>` | runs the lab's host check and prints its exit status and its number of `FAIL` lines |
| `mem <name> <MB>` | checks the host's available memory, `MEMORY OK: <n> MB available, at least <MB> MB needed` (or `MEMORY LOW: … stop`), and that no container runs (a count above 0 is looked at again 10 seconds later); on a `stop` it fails, and the rest of the block does not run |
| `vpn` | prints `vpn: none found`, or the connected VPNs it found (interfaces that are up, NetworkManager connections, client processes), then `VPN ON: stop` |
| `net` | prints `node <n>: 200` for each node and `tools: 200` for the tools VM when they reach the AlmaLinux mirrors, else `NETWORK DOWN … stop` |
| `kl <name>` | saves the host's kernel log since the start of the run |
| `oom <name>` | counts the kernel OOM kills on each node |
| `on <n>` / `nt <n> <dse\|cc5>` | runs a command, or `nodetool`, on node `n` |
| `rundata` | at the end (step 10): writes the run's summary and checks the run data (below) |

The helpers also write down what they find, from step 3 on, without printing anything more: see "The run data"
below.

## Step 3 — The two tarballs

Before anything is destroyed. This records the run's start time. Expected: the start time (UTC), a sha256 line for
each tarball, then `layout ok: hcd` (the HCD product tarball) or `layout ok: apache`. A `… is not empty: stop` line:
step 3 ran already in this run: stop and report.

A `MISSING` line: the HCD 2.0 tarball lacks what the lab installs (`bin/cassandra`, `bin/nodetool`, `conf/…` of its
Cassandra tree; with the HCD layout also `bin/hcd`, `resources/hcd/conf/hcd.yaml` and exactly one `hcd-core` jar,
without which `bin/hcd` does not start) or what the runbook runs (`tools/bin/dsepreflight`, the preflight tool of the
DSE 6 compatibility code). Stop.
```
need && { [ -z "$(ls -A "$C")" ] || { echo "$C is not empty: stop"; false; }; } && date -u '+%F %T' | tee $C/00-start.txt && step 3 && tarball 03-tarballs
```

## Step 4 — Destroy the current lab; host checks

Close other heavy workloads first (`AGENTS.md`, "The lab host"). Short: under 1 minute, and a few seconds when no VM
is left. First the host's VPNs, which can break the network of the VMs. Two-DC settings name the most VMs, so the
destroy uses them, whatever the topology chosen; it destroys only the VMs this checkout's lab created. Expected:
* `vpn: none found`; a `VPN ON: stop` line (after the interfaces, NetworkManager connections or processes found):
  nothing else ran; stop and ask the user to turn them off, then run the block again (the rerun rule: `need && rerun &&
  step 4 && vpn && …`), or, when the user says to go on with the VPN on, run it without `vpn && `;
* `Lab destroyed.`;
* then `0`: no VM of the prefix is left (another number: VMs of another checkout with the same prefix, stop);
* then `subnet <subnet>: free`, or `subnet <subnet>: network <name>, no VM of another lab on it` (the network this
  lab left); a `SUBNET … stop` line: another lab uses the subnet, stop;
* then `check-host: exit 0, 0 FAIL line(s)`;
* then the memory lines, `MEMORY OK: <n> MB available, at least <MB> MB needed` with the host memory check of the
  settings line (step 2: 9216, 16384 or 15360), and `containers: 0`.

A `MEMORY LOW` or `CONTAINERS RUNNING` line: close the other workloads, then rerun only the check,
`need && mem 04b $HOST_MIN_MB`, never the destroy. Still a `stop`: stop. Its file `$C/04b-host-free.txt` is the rerun
of the check and is the one that counts (`04-host-free.txt` keeps the first check).
```
need && step 4 && vpn && { LAB_TOPOLOGY=two-dc ../test-env/scripts/destroy.sh 2>&1 | tail -1; virsh -c qemu:///system list --all --name | grep -c "^${LAB_PREFIX:-dselab_}"; subnet && { chk 04; mem 04 $HOST_MIN_MB; }; }
```

## Step 5 — The DSE cluster

**Long**, about 10 minutes. Expected, after `finished`:
* `MEMORY OK: … at least <MB> MB needed` with the host memory check of the settings line, and `containers: 0` (the
  VMs are created now);
* `recap: … failed=0, unreachable=0`;
* `SUCCESS — DSE <release> deployed.`;
* then, in the `views` lines, every node `(dse)` with `<N> UN; DN: ` and nothing after `DN:` (N = 3 or 6);
* the `oom` lines all `kernel OOM kills 0`;
* `node <n>: 200` for every node and `tools: 200` (the VMs reach the package mirrors; a `NETWORK DOWN` line here,
  with every other line as expected, needs no rerun: check the host as the rerun rule says, and go on once `need &&
  net` prints `200` on every line);
* `MEMORY OK: … at least 2048 MB needed` and `containers: 0` (a `stop` here: the rerun rule, `need && mem 05b 2048`
  only; the file `05b-host-free.txt` is then the one that counts).
```
need && step 5 && long 05-cluster <<'BLOCK'
mem 05a $HOST_MIN_MB && fresh $C/05-e2e.txt && { ../test-env/scripts/e2e.sh > $C/05-e2e.txt 2>&1; pr $C/05-e2e.txt; grep -m1 '^SUCCESS' $C/05-e2e.txt; views 05-views; oom 05-oom; net; mem 05 2048; }
BLOCK
```
Then `need && wt 05-cluster`, again while it prints `running` (the rules).

After a lab network problem in this block (the rerun rule), the VMs may be up already, so its rerun leaves out the
memory check that comes before them; the same lines are expected, without the first memory lines:
```
need && rerun && long 05-cluster <<'BLOCK'
fresh $C/05-e2e.txt && { ../test-env/scripts/e2e.sh > $C/05-e2e.txt 2>&1; pr $C/05-e2e.txt; grep -m1 '^SUCCESS' $C/05-e2e.txt; views 05-views; oom 05-oom; net; mem 05 2048; }
BLOCK
```
Then `need && wt 05-cluster`, again while it prints `running`.

Then the data set and the counts read at `ALL`. **Long**, about 1 minute. Expected: `failed=0` twice, then the count
lines: with `one-dc`, one line per table, `"lab.<table>: <n> rows"` (eight tables, from `lab.types_all: 300 rows` to
`lab.counters: 100 rows`); with `two-dc`, three lines per table: at `LOCAL_QUORUM` through a node of `dc1`, then of
`dc2` (each ending in `(LOCAL_QUORUM through <node>)`), then at `ALL`. Write the counts down: every later count must
give the same.
```
need && long 05-data <<'BLOCK'
play 05-dataset dataset.yml; play 05-verify verify.yml -e lab_count_consistency=ALL; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/05-verify.txt
BLOCK
```
Then `need && wt 05-data`, again while it prints `running`.

## Step 6 — Before the first node (runbook section 1)

The runbook's order: the preflight inspection first, then NodeSync off, then the full repair right before the first
node. About 2 minutes.

First the memory and the network, then `dsepreflight` on every DSE node and its aggregate. **Long**, about
1 minute. Expected:
* `MEMORY OK: … at least 2048 MB needed` and `containers: 0`;
* `node <n>: 200` for every node and `tools: 200`;
* `failed=0`;
* per node a `Result: READY …` line and `exit=0` (warnings in the report are fine);
* from the aggregate, `Reports read: <N>`, `Result: READY` and `exit=0`.

`BLOCKED`, `NOT READY` or an exit other than 0: stop. A failed install of the JDK (the playbook's first task) with a
download error is a lab network problem: the rerun rule.
```
need && step 6 && long 06-preflight <<'BLOCK'
mem 06 2048 && net && { play 06-preflight dse-preflight.yml -e capture_tag=$G-preflight; grep -HE '^(Result|exit=)' ../captures/$G-preflight/preflight-*.txt; grep -E '^(Reports read|Result|exit=)' ../captures/$G-preflight/aggregate.txt; }
BLOCK
```
Then `need && wt 06-preflight`, again while it prints `running`.

Then the runbook's quick check of the build ("Build requirement": the preflight tool lists `--paxos-rollback`,
`--paxos-dir` reads only the directory given, and every node report has the `DSE_RELEASE` note), and the DSE schema
version, to write down before the first node. Short. Expected: `help: 1 --paxos-rollback line, 1 --paxos-dir line;
DSE_RELEASE note in <N> of <N> reports`; then `Schema versions:` and one version line with the addresses of the N
nodes.
```
need && { on 1 "sudo env JAVA_HOME=/usr/lib/jvm/jre-17-openjdk MAX_HEAP_SIZE=256M /tmp/hcd/${T}tools/bin/dsepreflight --help" > $C/06-help.txt 2>&1; echo "help: $(grep -cE '^ +--paxos-rollback ' $C/06-help.txt) --paxos-rollback line, $(grep -c 'Only the directory given is read, not its subdirectories' $C/06-help.txt) --paxos-dir line; DSE_RELEASE note in $(grep -l '^  \[DSE_RELEASE\]' ../captures/$G-preflight/preflight-*.txt | wc -l) of $N reports"; nt 1 dse describecluster > $C/06-schema.txt 2>&1; grep -A1 'Schema versions' $C/06-schema.txt; }
```

Then NodeSync off on DSE, and the full repair, node by node. **Long**, under 1 minute. Expected:
`failed=0` twice, then one line per node `dse-node-<n>.lab (dc<n>): [<two times>] (repair, system_distributed)`.
```
need && long 06-repair <<'BLOCK'
play 06-prepare m1-prepare.yml; play 06-repair dse-repair.yml -e dse_repair_runbook=true -e capture_tag=$G-repair; grep -o '"dse-node-[0-9].lab (dc[12]): [^"]*"' $C/06-repair.txt
BLOCK
```
Then `need && wt 06-repair`, again while it prints `running`.

## Step 7 — The upgrade (runbook section 3), under the canary

The canary writes and reads through every node all the time, conditional updates included (`LAB_CANARY_LWT_KEYS`).
Start it, let it run two minutes, mark the start. A mark (`canary_mark=<label>` of a report) saves the canary's counters
under a label; a report given `canary_since=<label>`, or a playbook given `lab_canary_since=<label>` for its first gate
(each later gate counts from the gate before), counts only what came after it. The marks of this run:
* `demo-upgrade`, made by this block: the start of the upgrade, which step 7's first gate and step 8's report count
  from;
* `demo-drop`, made by step 8's report: the start of the flag drop, which step 9's first gate counts from;
* `demo-upgrade-rerun` and `demo-drop-rerun`, made only by the rerun blocks of steps 7 and 9.

**Long**, about 3 minutes. Expected:
* `MEMORY OK: … at least 2048 MB needed` and `containers: 0`;
* `failed=0`;
* then `canary: 1 host line(s), failed=0, unreachable=0 totals: … RESULT: GREEN (report …)`.
```
need && step 7 && long 07-canary <<'BLOCK'
mem 07 2048 && { play 07-canary-start canary-start.yml -e canary_reset=true -e capture_tag=$G; sleep 120; cr 07-canary-mark -e canary_mark=demo-upgrade; }
BLOCK
```
Then `need && wt 07-canary`, again while it prints `running`. `died`: stop and report (not rerun after `died`).

Then every node, one at a time: hints check, drain, HCD 2.0 install with `internode_compatibility_mode: DSE_6`,
start, then a gate. The gate checks the ring, the counts at `ALL` and the canary. **Long**, about 9 minutes
(about 3 minutes per node).

Expected:
* `failed=0`;
* `Upgraded <N> node(s): […]`;
* `RESULT: GREEN` for the preflight gate and for the gate after each node.
```
need && long 07-upgrade <<'BLOCK'
play 07-upgrade upgrade-cluster.yml -e lab_canary_since=demo-upgrade -e capture_tag=$G; grep -o '"Upgraded[^"]*' $C/07-upgrade.txt; grep -H '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-*.txt
BLOCK
```
Then `need && wt 07-upgrade`, again while it prints `running`.

*If `wt` prints `died`*, run `need && pb 07-upgrade`:
* `running: …`: the playbook still runs without its block. Stop and report; never start a second one.
* `finished`: print the block's lines with this short block, then go on as if `wt` had printed them:
  `need && { grep -o '"Upgraded[^"]*' $C/07-upgrade.txt; grep -H '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-*.txt; }`
* `failed`: stop and report.
* `not run`: the block did not start the playbook. Stop and report.
* `interrupted`: the playbook was killed. Mark the canary again, then rerun the playbook, once (a new block, no
  `rerun` needed). It skips the nodes already on HCD 2.0. A refusal of the rerun (a node stopped in the middle of its
  upgrade runs no product: `views` shows it `(none)`), a failure, or a second `died`: stop and report. The block
  (long):

```
need && long 07-upgrade-rerun <<'BLOCK'
cr 07-canary-rerun -e canary_mark=demo-upgrade-rerun && play 07-upgrade-rerun upgrade-cluster.yml -e lab_canary_since=demo-upgrade-rerun -e capture_tag=$G; grep -o '"Upgraded[^"]*' $C/07-upgrade-rerun.txt
BLOCK
```
Then `need && wt 07-upgrade-rerun`, again while it prints `running`.

## Step 8 — HCD 2.0 verified

Its canary report counts from `demo-upgrade` and marks `demo-drop`, from which step 9's first gate counts (step 7).
**Long**, under 1 minute. Expected:
* `MEMORY OK: … at least 2048 MB needed` and `containers: 0`;
* every node `(cc5)` with `<N> UN; DN: `;
* each node `main class com.datastax.hcd.server.HcdDaemon` with the `hcd` layout (the HCD jars are loaded), or
  `org.apache.cassandra.service.CassandraDaemon` with the `apache` layout;
* each node `Internode compatibility mode : DSE_6`;
* `failed=0` and the same row counts as step 5;
* then `canary: … RESULT: GREEN (report …)`, or `RED` only with `coordinator … was unavailable` for upgraded nodes
  (each was restarted once);
* the `oom` lines all `0`.
```
need && step 8 && long 08-checks <<'BLOCK'
mem 08 2048 && { views 08-views; daemon 08-daemon; compat 08-compat; play 08-verify verify.yml -e lab_count_consistency=ALL; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/08-verify.txt; cr 08-canary -e canary_since=demo-upgrade -e canary_mark=demo-drop; oom 08-oom; }
BLOCK
```
Then `need && wt 08-checks`, again while it prints `running`.

## Step 9 — Finalize: drop the compatibility mode (runbook section 5)

There is no way back to DSE after this step. Every node restarts with `internode_compatibility_mode: NONE`, one at a
time, each one gated. Then comes a full repair node by node, then the rebuild of the permissions index. **Long**, about
5 minutes.

Expected:
* `MEMORY OK: … at least 2048 MB needed` and `containers: 0`;
* `failed=0`;
* one line per node `dse-node-<n>.lab (dc<n>): … repair command(s) … completed in …`;
* `RESULT: GREEN` for each gate file.
```
need && step 9 && long 09-drop <<'BLOCK'
mem 09 2048 && { play 09-drop drop-compat.yml -e lab_canary_since=demo-drop -e capture_tag=$G; grep -o '"dse-node-[0-9].lab (dc[12]): [0-9]* repair[^"]*"' $C/09-drop.txt; grep -H '^RESULT' ../captures/$G/canary-dc-preflight.txt ../captures/$G/canary-after-none-*.txt ../captures/$G/canary-final.txt; }
BLOCK
```
Then `need && wt 09-drop`, again while it prints `running`.

*If `wt` prints `died`*, run `need && pb 09-drop`:
* `running: …`: the playbook still runs without its block. Stop and report; never start a second one.
* `finished`: print the block's lines with this short block, then go on as if `wt` had printed them:
  `need && { grep -o '"dse-node-[0-9].lab (dc[12]): [0-9]* repair[^"]*"' $C/09-drop.txt; grep -H '^RESULT' ../captures/$G/canary-dc-preflight.txt ../captures/$G/canary-after-none-*.txt ../captures/$G/canary-final.txt; }`
* `failed`: stop and report. The refusals are listed in `../captures/$G/refusals.txt`.
* `not run`: the block did not start the playbook. Stop and report.
* `interrupted`: the playbook was killed. Mark the canary again, then rerun the playbook, once (a new block, no
  `rerun` needed). It skips the nodes already on `NONE`. A refusal of the rerun, a failure or a second `died`: stop
  and report. The block (long):

```
need && long 09-drop-rerun <<'BLOCK'
cr 09-canary-rerun -e canary_mark=demo-drop-rerun && play 09-drop-rerun drop-compat.yml -e lab_canary_since=demo-drop-rerun -e capture_tag=$G; grep -o '"dse-node-[0-9].lab (dc[12]): [0-9]* repair[^"]*"' $C/09-drop-rerun.txt
BLOCK
```
Then `need && wt 09-drop-rerun`, again while it prints `running`.

Then the final checks. The canary stops and prints its totals since its start. **Long**, under 1 minute.
Expected:
* each node `Internode compatibility mode : NONE`;
* every node `(cc5)` with `<N> UN; DN: `;
* `failed=0` twice, and the same row counts as step 5;
* the canary's `totals` with `wrong_reads=0`, then `RESULT: GREEN`, or `RED` only with `coordinator … was
  unavailable` (every node was restarted twice in this run); any failure count above 0: say so in the report, with
  the report file;
* the `oom` lines all `0`.
```
need && long 09-final <<'BLOCK'
compat 09-compat; views 09-views; play 09-verify verify.yml -e lab_count_consistency=ALL; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/09-verify.txt; play 09-canary-stop canary-stop.yml -e capture_tag=$G; grep -hE '^ *(totals|RESULT)' ../captures/$G/canary-report-final.txt; oom 09-oom; date -u '+%F %T' | tee $C/99-end.txt
BLOCK
```
Then `need && wt 09-final`, again while it prints `running`. Its last line, the end time, ends the run.

## Step 10 — Report

First the run data: this records the run's end, writes `$C/summary.json` from `$C/run.jsonl` and checks both. Short.
Expected: `summary: <path>/summary.json`, then `run data: ok (<n> records)`. Problem lines, then `run data: <n>
problem(s): stop`: copy them into the report (the run itself is judged by the steps' lines, not by this check).
```
need && step 10 && rundata
```

Then the visual report of the run: HTML pages in `$C/report/`, built from the run data by the skill
`lab-demo-report` (which can build it again later, without a new run). Short: a few seconds. Expected: `report:
<path>/report/index.html, 10 pages, run <status>` (`<status>`: `green`, `red` or `incomplete`, as `summary.json` says),
then `report check: ok (10 pages, <n> links)`. A line ending in `stop` or any other line: copy the lines into the
report (the run itself is judged by the steps' lines, not by its report); never write or edit the report's files. A
report built before (a second run of this block) is kept as `report.old-<n>` (the three latest are kept).
```
need && python3 ../../../../.bob/skills/lab-demo-report/report.py build $C --force && python3 ../../../../.bob/skills/lab-demo-report/report.py check $C
```

Then give the user a short report:

* DSE release, topology and VM size (the settings line of step 2, or the `VM size <size>` of any load line);
* the names and sha256 of the two tarballs and the layout (`$C/03-tarballs.txt`);
* the start and end times (UTC, `$C/00-start.txt` and `$C/99-end.txt`);
* one line per step: as expected, or what differed; with each rerun (its block, why, and the `*.failed-<n>.*` files
  it kept). A `b` file (`04b-host-free.txt`, `05b-host-free.txt`) is the rerun of a check and is the one that counts;
* the DSE schema version of step 6;
* the row counts before and after;
* the canary's final totals;
* where the outputs are (`$C` and `../captures/$G*`), and the `run data` line with `$C/run.jsonl` and
  `$C/summary.json`;
* the `report:` line, with the path of the visual report's `index.html`, and the `report check:` line, copied.

Leave the cluster running: the user decides when to destroy it, with `../test-env/scripts/destroy.sh`, the same
`LAB_TOPOLOGY`, and the same `LAB_PREFIX` and `LAB_SUBNET`. Do not commit the outputs.

## The run data

The helpers record what they find in the run's output directory, so that a later tool can build a report from it.
Nothing here is for the collector to write or edit; never write these files by hand.

| File | What it holds |
|---|---|
| `$C/run.jsonl` | JSON Lines, one record per line, appended from step 3 on: the run's start (settings, lab commit, tarball names and sha256), each step's start, each long block's start and end, and what each helper found (memory, network, VPNs, subnet, host check, ring views, main classes, compatibility modes, OOM kills, playbook recaps, canary reports, row counts, preflight results, gates, repairs, kernel logs, reruns and kept files) |
| `$C/summary.json` | written by `rundata` (step 10): the settings, each step's status, attempts and duration, each node's state after steps 5, 8 and 9, the row counts, the preflight, the canary's final totals, the gates, the reruns, and the paths of the lab's own files (`canary-events.jsonl`, `canary-status.json`, the preflight JSON reports and their `aggregate.json`) |
| `$C/run-data.log` | only when a recording failed (`rundata` then reports it); the blocks never fail because of it |
| `$C/report/` | the visual report of step 10 (static HTML pages), built from the two files above by the skill `lab-demo-report` |

`run-data.py`, beside `lab-env.sh`, holds the schema of both files. It also rebuilds them for a run that is over from
the files the run left (`python3 run-data.py from-outputs <run directory> <captures directory>`); this is not part of
the steps above.

## Durations of the test run

The times below were measured with the large VM size (VMs of 4096 MB, then the only size of `one-dc`). The small
size, the default, has not been run end to end with this skill yet; the lab's own two-DC runs used the same VM sizes.

On 2026-10-25, `one-dc`, DSE 6.9.26 and an HCD 2.0 product tarball (`hcd` layout), VMs of 4096 MB, every long block
run with `long` and `wt`, the settings loaded from the settings file in every new shell, and no shell call longer than
270 seconds: every step as expected. The times are those of the blocks; steps 3 to 9 took 34 minutes, pauses between
the blocks and one run of step 5's network rerun block included (under 2 minutes on the running VMs).

| Step | Time |
|---|---|
| 3: the two tarballs | a few seconds |
| 4: destroy, host checks | under 1 minute (seconds with no VM left) |
| 5: DSE cluster (`e2e.sh`), **long**; data set and counts, **long** | 10 minutes; 1 minute |
| 6: preflight and aggregate, **long**; build check and schema; NodeSync off and repair, **long** | 1 minute; a few seconds; under 1 minute |
| 7: canary start, **long**; upgrade of 3 nodes, **long** | 3 minutes; 9 minutes |
| 8: checks on HCD 2.0, **long** | under 1 minute |
| 9: flag drop, **long**; final checks, **long** | 5 minutes; under 1 minute |

The canary's final report was `RED` only for `coordinator dse-node-<n>.lab was unavailable 2 time(s)` on each node (the
upgrade's restart and the flag drop's), with `wrong_reads=0` and no failure.

The collector's own run of the same day, with its `execute_command`, took 38 minutes from step 3 to step 9, every step
as expected and no rerun.

On 2026-10-26, the same test twice with the run data: every step as expected, no rerun; with this version of the
helpers, the second gave `run data: ok (72 records)` in step 10 (the first ran an earlier version). Steps 3 to 9 took
41 and 40 minutes, the upgrade of 3 nodes 13 of them. The second run also went through step 7's path for a block that
died while its upgrade went on and finished (`pb` said `finished`).
