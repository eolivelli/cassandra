---
name: lab-dse-hcd-upgrade
description: Use when the user asks to run the end-to-end lab demo of the DSE 6 or DSE 5.1 to HCD 2.0 upgrade, or to set up the lab, install a DSE cluster, upgrade it to HCD 2.0 and finalize the upgrade. Takes a DSE tarball and an HCD 2.0 tarball (it builds nothing), creates a DSE 6.8, 6.9 or 5.1 cluster on lab VMs (default 3 nodes, 1 data center), verifies it, upgrades every node in place as the runbook says, verifies again, then ends it with the switch to storage_compatibility_mode UPGRADING.
metadata:
  argument-hint: "[DSE tarball] [HCD 2.0 tarball]"
---

# Lab demo: DSE 6 or DSE 5.1 → HCD 2.0, end to end

This skill runs the whole in-place upgrade in the lab (`docs/dse-to-cc5/lab`, Vagrant VMs driven by Ansible). It
builds nothing: it takes a DSE tarball and an HCD 2.0 tarball, and does only the deployment and the runbook.

1. Check the two tarballs.
2. Create a DSE cluster and verify it.
3. Do the runbook's preparation (section 1).
4. Upgrade every node under the canary (section 3), then verify the cluster again.
5. Finalize: the switch to `storage_compatibility_mode: UPGRADING` (section 5).

The DSE release comes from the name of the DSE tarball: DSE 6.8 runs the upgrade in
`storage_compatibility_mode: DSE_6_8`, DSE 6.9 in `DSE_6_9` (the DSE 6 mode), DSE 5.1 (5.1.51, `one-dc` only) in
`DSE_5_1`. With DSE 5.1, steps 6 and 7 run
blocks of their own, marked **DSE 5.1** in those steps: the preparation of DSE 5.1 before the preflight, and in step 7
the first node alone, the checks of the mixed cluster, the rollback of that node to DSE 5.1, then every node. Run only
the blocks of the DSE release of the settings line (step 2); the other steps are the same for both.

With 3 nodes the steps ran for 34 to 41 minutes in the test runs, with the large VMs (the last section has each step's
time); count more with 6; DSE 5.1 with the small VMs: 46 minutes. With the default VM size, small, the host needs
9216 MB of available memory before the VMs start with 3 nodes, 15360 MB with 6 (step 0).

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
  check <MB> MB), VM prefix <prefix>, subnet <subnet>; lab <commit>` (with internode TLS `all`: `…, subnet <subnet>,
  internode TLS all; lab <commit>`), before the block's lines (another tag or a line ending in `stop`: stop). The same
  applies to the short blocks quoted in the text. `need: command not found` or `the settings are not loaded in this
  shell …` means it was left out: run the block again with it.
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
  * in steps 7 and 9, when the upgrade or the switch to `UPGRADING` was interrupted (they say how, with blocks of their
    own);
  * after a `VPN ON` line from step 4's `vpn`, once the user turned the VPNs off: nothing after it ran, rerun the
    same block (when the user says to go on with the VPN on, run the block without `vpn && `);
  * after a `MEMORY LOW` or `CONTAINERS RUNNING` line from a `mem`. Close the other workloads (`AGENTS.md`, "The lab
    host"). When that `mem` opens its block, nothing after it ran: rerun the same block. When it closes its block (the
    last `mem` of steps 4 and 5), rerun only that check, under the same name with `b` added:
    `need && mem 04b $HOST_MIN_MB`, `need && mem 05b 2048`; never the destroy or the cluster again;
  * after a lab network problem, except in the blocks `07-upgrade`, `07-upgrade-rerun`, `09-drop` and `09-drop-rerun`,
    and with DSE 5.1 `07a-upgrade`, `07a-mixed` and `07b-rollback` (there a failure follows the step's own `failed`
    path: stop and report). A lab network problem is a download that failed: a `dnf` package (a curl error or a timeout
    on the AlmaLinux mirrors, `Failed to download`, `Cannot download repomd.xml`; the lab's `dnf` tasks retry five times
    first), the Vagrant box or the Ansible collections of `e2e.sh`; or a `NETWORK DOWN` line from `net`. It is a problem
    of the host, not a result of the step (a preflight `BLOCKED` is a result). Run `need && net`. When a line is not
    `200`, check the host: its VPNs with `need && vpn` (connecting or disconnecting one can break the NAT of the VMs;
    here its `VPN ON` line is a finding to report, not a stop of its own), `sysctl net.ipv4.ip_forward` (must be `1`)
    and its default route (`ip route`); tell the user what you found and let them fix it. Once `net` prints `200` on
    every line, rerun the failed block (step 5 has a block of its own for it).

  A second `stop` or failure of the same block: stop.

## Step 0 — Inputs

Take the answers from the user's prompt. Ask the user for each one missing (the rules).

| Input | Default | Notes |
|---|---|---|
| DSE tarball | none, required | absolute path of `dse-6.8.<n>…-bin.tar.gz`, `dse-6.9.<n>…-bin.tar.gz` or `dse-5.1.<n>…-bin.tar.gz` (DSE 5.1.51); the release comes from the name |
| HCD 2.0 tarball | none, required | absolute path of a `.tar.gz` of HCD 2.0 with the DSE compatibility code (DSE 6, and for a DSE 5.1 tarball DSE 5.1 too): the HCD product tarball (`hcd-<version>/bin/hcd`, Cassandra under `resources/cassandra`) or a Cassandra tarball of the Apache layout (`bin/cassandra` at its top); it must have `tools/bin/dsepreflight` in its Cassandra tree, which the HCD packaging does not ship yet: ask the user for a tarball that carries it |
| Topology | `one-dc` | `one-dc`: 3 nodes in `dc1`; `two-dc`: 6 nodes, `dc1` and `dc2` (upgraded `dc2` first, the seed last in each); DSE 5.1: `one-dc` only |
| VM size | `small` | `small`: node VMs of 2048 MB (heaps of 531 MB) and a tools VM of 1024 MB; the host needs 9216 MB available before the VMs start with `one-dc`, 15360 MB with `two-dc`. `large`: node VMs of 4096 MB and a tools VM of 2048 MB, `one-dc` only, the host needs 16384 MB. Only these two words; `two-dc` takes only `small` |
| VM prefix and subnet | `dselab_`, `192.168.57` | others only to run beside another lab on the same host (the lab's README), for example `dselab2_` and `192.168.59`; the subnet must not be used by another lab or interface (step 4 checks it) |
| Destroy the current lab? | none, required | yes is required to go on: step 4 destroys every VM of this checkout's lab |
| Internode TLS | `none` | DSE 5.1 only: `all` builds the cluster with `internode_encryption: all`, which the upgrade carries, and adds the TLS checks (step 2); client TLS is not taken |

If the user does not confirm the destroy, stop. The switch to `UPGRADING` of step 9, after which the lab's cluster
cannot go back to DSE, is part of the demo the user asked for: no other confirmation is asked.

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
LAB_PREFIX=<prefix> LAB_SUBNET=<subnet>; ` for others; with internode TLS `all`, put `--internode-tls all ` before
`<topology>`. Run it once (the rules); from the repository root:
```
cd docs/dse-to-cc5/lab/ansible && source ../../../../.bob/skills/lab-dse-hcd-upgrade/lab-env.sh <topology> <vm size> <dse tarball> <hcd tarball>
```

Expected: one line `settings: DSE <release>, HCD 2.0 <tarball name> (<hcd or apache> layout), topology <topology> (<3 or
6> nodes), VM size <vm size> (VMs <MB> MB + tools <MB> MB, host memory check <MB> MB), …, VM prefix <prefix>, subnet
<subnet>, run demo-<release digits>-<topology>-<UTC time>, outputs in …; lab <commit>`, with the VM size, the VM prefix
and the subnet of step 0, `internode TLS none` (`all` with `--internode-tls all`; every load line then has `, internode
TLS all` after the subnet), and `DSE <release>` the release of the DSE tarball (`DSE 5.1.51` for a DSE 5.1 tarball: run
the blocks marked **DSE 5.1** in steps 6 and 7). The host memory check is the memory steps 4 and 5 ask for before the
VMs start (`HOST_MIN_MB` in their blocks): 9216 with `one-dc small`, 16384 with `one-dc large`, 15360 with `two-dc
small`. A line ending in `stop`, or another VM size, prefix or subnet, means stop (`two-dc` with `large` is refused:
`the VM size large is for one-dc only … stop`; `two-dc` with DSE 5.1 too: `DSE 5.1.<n> runs with the topology one-dc
only … stop`, and a DSE 5.1 release other than 5.1.51: `… only 5.1.51 is upgraded to HCD 2.0: stop`; a line without the
VM size: `the second argument must be the VM size … stop`). This source starts the run, with its own tag and output
directory; `$HOME/lab-demo/current-<prefix>` names it, and loads it again in a shell without the settings (the rules).

**Internode TLS `all`** (DSE 5.1): run the TLS check block below, named `<n>-tls`, at five points: `05-tls` after
`05-data`; `07a-tls` after `07a-mixed`; `07b-tls` after `07b-rollback`; `08-tls` after `08-checks`; `09-tls` after
`09-drop`, before `09-final`. **Long**, about 1 minute. It saves each node's settings, sockets and log lines in
`../captures/$G-<n>-tls/`. Expected: `recap: … failed=0, unreachable=0`, then per node:
* a DSE node: `dse-node-<n>.lab (dse 5.1.51): internode_encryption all, … listening on [7001], sees <N> node(s) UN,
  connected to <address>:7001 …` (every peer on 7001), and `… log since its last start: encrypted listener on 7001,
  plain listener 0, outbound done <n>, SSL error lines <n>`;
* an upgraded node in `DSE_5_1`: `… (cc5): internode_encryption all, legacy_ssl_storage_port_enabled false,
  listening on [7000, 7001], …, INFO line present (expected), connected from <the DSE nodes> on 7001 and to …` (each
  DSE node on 7001; in `08-tls`, every node on HCD 2.0, the list is empty); `… outbound since its last start: <n>
  encrypted, 0 unencrypted; plain to: none; …`; and `… since its last start: outbound <n> encrypted, 0 unencrypted,
  versions …; inbound <n> encrypted, 0 unencrypted, versions …, plain from none; protocols …; ciphers …` (version 11
  with DSE 5.1 nodes);
* in `09-tls` (mode `UPGRADING`): every node `(cc5)`, `listening on [7000]`, `INFO line absent (not expected)`,
  `0 unencrypted`.

A failed assertion (`failed=` above 0; its message is in `$C/<n>-tls.txt`) or an unencrypted connection: stop, the
cluster left up (`need && kl <n>-tls`). `SSL error lines` above 0 is reported, not a stop.
```
need && long <n>-tls <<'BLOCK'
tlsck <n>-tls
BLOCK
```
Then `need && wt <n>-tls`, again while it prints `running`.

`the run <tag> is not finished: … stop`: an earlier run of this lab did not reach its end. Ask the user whether to
start a new run anyway; only on a yes, run the line again with `--new ` before `<topology>` (any order with
`--internode-tls all`); on a no, stop.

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
| `compat <name>` | prints the storage compatibility mode of each upgraded node |
| `cr <name> [args]` | reports the canary |
| `subnet` | says whether the lab's subnet is free, or used only by the network of this prefix's lab |
| `chk <name>` | runs the lab's host check and prints its exit status and its number of `FAIL` lines |
| `mem <name> <MB>` | checks the host's available memory, `MEMORY OK: <n> MB available, at least <MB> MB needed` (or `MEMORY LOW: … stop`), and that no container runs (a count above 0 is looked at again 10 seconds later); on a `stop` it fails, and the rest of the block does not run |
| `vpn` | prints `vpn: none found`, or the connected VPNs it found (interfaces that are up, NetworkManager connections, client processes), then `VPN ON: stop` |
| `net` | prints `node <n>: 200` for each node and `tools: 200` for the tools VM when they reach the AlmaLinux mirrors, else `NETWORK DOWN … stop` |
| `kl <name>` | saves the host's kernel log since the start of the run |
| `tlsck <name>` | with internode TLS `all`: runs `internode-tls-check.yml` into `$C/<name>.txt`, prints its recap and its report lines |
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
DSE compatibility code). Stop.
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
node. About 2 minutes. **DSE 5.1**: skip to "With DSE 5.1" at the end of this step.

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

**With DSE 5.1** (the settings line says `DSE 5.1.51`; a load line names the run `demo-5151-…`), in place of the three
blocks above, in the order of section 1
of the runbook for DSE 5.1 (`docs/dse-to-cc5/RUNBOOK-DSE51.md`). DSE 5.1 has no NodeSync, and its installed
`cassandra.yaml` turns Thrift on, which the preflight tool blocks: the preparation comes first. About 6 minutes.

First the preparation, one node at a time: `nodetool upgradesstables` and the live sstables by version, the refusal of
a second native port, then Thrift off (`start_rpc: false`) and the internode compression, and a restart of the node.
**Long**, about 4 minutes. Expected:
* `MEMORY OK: … at least 2048 MB needed` and `containers: 0`;
* `failed=0`;
* one line per node, `dse-node-<n>.lab: start_rpc false, internode_compression dc (restarted), Thrift not running,
  sstables ['<count> me-big']` (`me-big` alone: every live sstable at the version DSE 5.1.51 writes).

```
need && step 6 && long 06-prepare51 <<'BLOCK'
mem 06 2048 && { play 06-prepare51 dse51-prepare.yml; grep -o '"dse-node-[0-9].lab: start_rpc false[^"]*"' $C/06-prepare51.txt; }
BLOCK
```
Then `need && wt 06-prepare51`, again while it prints `running`.

Then `dsepreflight` on every DSE node (DSE 5.1 is recognised by the tool from the installation) and its aggregate; the
lab keeps DSE 5.1's Java 8 as the node's default `java` after it installs the JDK 17 of the tool. **Long**, about 1
minute (its memory check is named `06p`, the preparation's `06`). Expected as for DSE 6: the memory and network lines,
`failed=0`, per node a `Result: READY …` line and `exit=0`, and from the aggregate `Reports read: <N>`, `Result: READY`
and `exit=0`. `BLOCKED`, `NOT READY`, `INCOMPLETE` (exit 3: the live checks through DSE's `nodetool` did not run; the
lab gives the tool DSE 5.1's Java 8 for it with `--nodetool-java-home`) or an exit other than 0: stop. A failed install
of the JDK with a download error is a lab network problem: the rerun rule.
```
need && long 06-preflight <<'BLOCK'
mem 06p 2048 && net && { play 06-preflight dse-preflight.yml -e capture_tag=$G-preflight; grep -HE '^(Result|exit=)' ../captures/$G-preflight/preflight-*.txt; grep -E '^(Reports read|Result|exit=)' ../captures/$G-preflight/aggregate.txt; }
BLOCK
```
Then `need && wt 06-preflight`, again while it prints `running`.

Then the quick check of the build (the runbook for DSE 5.1, section 1, "Build requirement": the preflight tool lists
`--rollback-check` and `--jvm-options`, the options of the DSE 5.1 path, and every node report has the `DSE_RELEASE`
note) and the DSE schema version, to write down before the first node. Short. Expected: `help: 1 --rollback-check
line, 1 --jvm-options line; DSE_RELEASE note in <N> of <N> reports`, then `Schema versions:` and one version line with
the addresses of the N nodes.
```
need && { on 1 "sudo env JAVA_HOME=/usr/lib/jvm/jre-17-openjdk MAX_HEAP_SIZE=256M /tmp/hcd/${T}tools/bin/dsepreflight --help" > $C/06-help.txt 2>&1; echo "help: $(grep -cE '^ +--rollback-check ' $C/06-help.txt) --rollback-check line, $(grep -cE '^ +--jvm-options ' $C/06-help.txt) --jvm-options line; DSE_RELEASE note in $(grep -l '^  \[DSE_RELEASE\]' ../captures/$G-preflight/preflight-*.txt | wc -l) of $N reports"; nt 1 dse describecluster > $C/06-schema.txt 2>&1; grep -A1 'Schema versions' $C/06-schema.txt; }
```

Then the full repair, node by node. **Long**, under 1 minute. Expected: `failed=0`, then one line per node
`dse-node-<n>.lab (dc<n>): [<two times>] (repair, system_distributed)`.
```
need && long 06-repair <<'BLOCK'
play 06-repair dse-repair.yml -e dse_repair_runbook=true -e capture_tag=$G-repair; grep -o '"dse-node-[0-9].lab (dc[12]): [^"]*"' $C/06-repair.txt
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
* `demo-drop`, made by step 8's report: the start of the switch to `UPGRADING`, which step 9's first gate counts from;
* `demo-upgrade-rerun` and `demo-drop-rerun`, made only by the rerun blocks of steps 7 and 9;
* **DSE 5.1**: `demo-upgrade-2`, made by the block of the rollback below: the start of the upgrade of every node, which
  the upgrade block of DSE 5.1 counts from.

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

**DSE 5.1**: skip to "With DSE 5.1" at the end of this step.

Then every node, one at a time: hints check, drain, HCD 2.0 install with `storage_compatibility_mode` `DSE_6_8` or
`DSE_6_9` (the mode of its DSE release), start, then a gate. The gate checks the ring, the counts at `ALL`, the names of
the SAI files the node writes after a flush (`SAI+ca+` with `DSE_6_9`, `SAI_` with `DSE_6_8`) and the canary. Before the
first node and in each gate, before its canary, the static column check (`lab_static_digest_check=true`, plan item
7.2.30): reads that select some of a table's static columns, and two controls that select all of them, through every
node at `QUORUM` and `ALL`, traced, with the read-repair counters of every node. It answers whether a DSE 6 replica and
an HCD 2.0 replica give different digests for such a read: it reports a digest mismatch and fails only on a wrong result
or a failed read. **Long**, about 15 minutes (about 3 minutes per node, and about 1 to 2 minutes per static column
check: not timed yet).

Expected:
* `failed=0`;
* `Upgraded <N> node(s): […]`;
* `RESULT: GREEN` for the preflight gate and for the gate after each node;
* one `STATICS RESULT: <phase> (<cluster>): 0 WRONG_RESULT, 0 ERROR, <n> DIGEST_MISMATCH, <n> NO_TRACE, <n> MATCH`
  line per check (N + 1 lines; in the order of their names, not of their times): `after-<node>` for each node, its
  cluster `mixed` and, after the last one, `all HCD 2.0`, and `before-<first node>` with `all DSE`;
* then the `VERDICT` lines that are not `MATCH`, or `no VERDICT line other than MATCH`. A `DIGEST_MISMATCH` or a
  `NO_TRACE` (too few traces to judge) is a result to report, not a stop. A `WRONG_RESULT` or an `ERROR` fails the
  playbook (a `failed=` above 0): stop and report, as for any failure.
```
need && long 07-upgrade <<'BLOCK'
play 07-upgrade upgrade-cluster.yml -e lab_canary_since=demo-upgrade -e lab_static_digest_check=true -e capture_tag=$G; grep -o '"Upgraded[^"]*' $C/07-upgrade.txt; grep -H '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-*.txt; grep -h '^STATICS RESULT' ../captures/$G/static-digest-*.txt; { grep -h '^VERDICT' ../captures/$G/static-digest-*.txt | grep -v ': MATCH;' || echo 'no VERDICT line other than MATCH'; }
BLOCK
```
Then `need && wt 07-upgrade`, again while it prints `running`.

*If `wt` prints `died`*, run `need && pb 07-upgrade`:
* `running: …`: the playbook still runs without its block. Stop and report; never start a second one.
* `finished`: print the block's lines with this short block, then go on as if `wt` had printed them:
  `need && { grep -o '"Upgraded[^"]*' $C/07-upgrade.txt; grep -H '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-*.txt; grep -h '^STATICS RESULT' ../captures/$G/static-digest-*.txt 2>/dev/null; { grep -h '^VERDICT' ../captures/$G/static-digest-*.txt 2>/dev/null | grep -v ': MATCH;' || echo 'no VERDICT line other than MATCH'; }; }`
* `failed`: stop and report.
* `not run`: the block did not start the playbook. Stop and report.
* `interrupted`: the playbook was killed. Mark the canary again, then rerun the playbook, once (a new block, no
  `rerun` needed). It skips the nodes already on HCD 2.0. A refusal of the rerun (a node stopped in the middle of its
  upgrade runs no product: `views` shows it `(none)`), a failure, or a second `died`: stop and report. The block
  (long):

```
need && long 07-upgrade-rerun <<'BLOCK'
cr 07-canary-rerun -e canary_mark=demo-upgrade-rerun && play 07-upgrade-rerun upgrade-cluster.yml -e lab_canary_since=demo-upgrade-rerun -e lab_static_digest_check=true -e capture_tag=$G; grep -o '"Upgraded[^"]*' $C/07-upgrade-rerun.txt; grep -h '^STATICS RESULT' ../captures/$G/static-digest-*.txt 2>/dev/null; { grep -h '^VERDICT' ../captures/$G/static-digest-*.txt 2>/dev/null | grep -v ': MATCH;' || echo 'no VERDICT line other than MATCH'; }
BLOCK
```
Then `need && wt 07-upgrade-rerun`, again while it prints `running`. Its static column check starts again before the
first node left (`before-<node>`, a `mixed` cluster) and goes on in each gate; it prints the same static column
lines as the block above.

**With DSE 5.1**, after the canary block above (`07-canary`), in place of the upgrade block of DSE 6: four blocks, in
this order. A block that prints `died` here: for the last one, `07-upgrade`, the path of DSE 6 above; for the first
three, run `need && pb <name>` for each playbook output of the block (`07a-upgrade`; `07a-m2`, `07a-m3` and
`07a-refusals`; `07b-rollback`, `07b-verify` and `07b-canary`), then stop and report what `pb` says.

First the first node alone (`dse-node-1.lab`): hints check, drain, HCD 2.0 install with
`storage_compatibility_mode: DSE_5_1`, start, then a gate. **Long**, about 4 minutes. Expected:
* `failed=0`;
* `Upgraded 1 node(s): ['dse-node-1.lab']`;
* `RESULT: GREEN` for the preflight gate and for the gate after the node.
```
need && long 07a-upgrade <<'BLOCK'
play 07a-upgrade upgrade-cluster.yml -e lab_upgrade_limit=1 -e lab_canary_since=demo-upgrade -e capture_tag=$G-first; grep -o '"Upgraded[^"]*' $C/07a-upgrade.txt; grep -H '^RESULT' ../captures/$G-first/canary-preflight.txt ../captures/$G-first/canary-after-*.txt
BLOCK
```
Then `need && wt 07a-upgrade`, again while it prints `running`.

Then the checks of the mixed cluster: the modes of node 1, reads and writes through both products at `ONE`, `QUORUM`
and `ALL` with paging and GROUP BY across coordinators (`m2-checks.yml`), conditional updates, counters and batches
through every coordinator (`m3-checks.yml`), and the refusals of the mode through node 1 (`dse51-refusals.yml`: a
`CREATE TABLE` and an SAI index). **Long**, about 2 minutes. Expected:
* `Storage compatibility mode   : DSE_5_1` (node 1's `nodetool compatstatus`);
* `failed=0` three times;
* `RESULT: <n> passed, 0 failure(s), <k> known issue(s)` for `m2-checks.txt` and for `m3-checks.txt`;
* `schema freeze refused through dse-node-1.lab: schema changes are frozen during the DSE 5.1 upgrade` and `SAI index
  refused through dse-node-1.lab: no Storage Attached Index (SAI) is created`.

A failure count above 0, or a statement not refused: stop and report (the files in `../captures/$G-mixed/`).
```
need && long 07a-mixed <<'BLOCK'
nt 1 cc5 compatstatus > $C/07a-compatstatus.txt 2>&1; grep -E '^Storage compatibility mode' $C/07a-compatstatus.txt; play 07a-m2 m2-checks.yml -e capture_tag=$G-mixed; play 07a-m3 m3-checks.yml -e capture_tag=$G-mixed; play 07a-refusals dse51-refusals.yml -e capture_tag=$G-mixed; grep -H '^RESULT: [0-9]' ../captures/$G-mixed/m2-checks.txt ../captures/$G-mixed/m3-checks.txt; grep -o '"[a-zA-Z ]* refused through [^"]*"' $C/07a-refusals.txt
BLOCK
```
Then `need && wt 07a-mixed`, again while it prints `running`.

Then the rollback of node 1 to DSE 5.1, after section 4 of the runbook for DSE 5.1 (`rollback-node-dse51.yml`: the
hints for HCD 2.0 nodes, the drain, `dsepreflight --paxos-rollback` and its serial reads, `dsepreflight
--rollback-check`, the files removed and kept, the restore of `system` and `system_schema`, DSE 5.1 started), the ring,
the counts at `ALL` and one schema version (`verify.yml`, P1 and P2 of the runbook), and the canary since
`demo-upgrade`, which marks `demo-upgrade-2`. Where the playbook differs from the runbook: the serial reads run right
after `--paxos-rollback`, before `--rollback-check` (the runbook runs both modes, then the reads); the files are removed
before the restore (the runbook restores first); step 0 (`system.batches`) and the drop-in `rolled-back.conf` of step
6 are not done (the node is upgraded again below). **Long**, about 3 minutes. Expected:
* `failed=0`;
* `dse-node-1.lab rolled back to DSE 5.1: hints […]; paxos-rollback exit 0, <n> serial read(s); rollback-check exit 0
  […]; removed <n>: …; kept: …; restored <n> table directories from pre-hcd-<timestamp>; …; ERROR lines since the start
  of DSE 5.1: <n> …; reports in …` (the ERROR lines are reported, not judged: copy their number and lines into the
  report);
* every node `(dse)` with `<N> UN; DN: `;
* `failed=0` and the same row counts as step 5;
* `canary: … RESULT: GREEN (report …)`, or `RED` only with `coordinator dse-node-1.lab was unavailable` (its upgrade
  and its rollback); no canary line when the rollback failed (the mark `demo-upgrade-2` is made only after a rollback
  without a failed host).

A rollback that stops prints what is left to do: copy the message, stop and report.
```
need && long 07b-rollback <<'BLOCK'
play 07b-rollback rollback-node-dse51.yml -e target=dse-node-1.lab -e capture_tag=$G-rollback; grep -o '"dse-node-1.lab rolled back to DSE 5.1[^"]*"' $C/07b-rollback.txt; views 07b-views; play 07b-verify verify.yml -e lab_count_consistency=ALL; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/07b-verify.txt; grep -qE '^dse-node-1\.lab +: .* failed=0 ' $C/07b-rollback.txt && cr 07b-canary -e canary_since=demo-upgrade -e canary_mark=demo-upgrade-2
BLOCK
```
Then `need && wt 07b-rollback`, again while it prints `running`.

Then every node, one at a time, node 1 again included, as for DSE 6 but in the DSE 5.1 modes, the first gate counting
from `demo-upgrade-2`. **Long**, about 10 minutes. Expected:
* `failed=0`;
* `Upgraded 3 node(s): […]`;
* `RESULT: GREEN` for the preflight gate and for the gate after each node.
```
need && long 07-upgrade <<'BLOCK'
play 07-upgrade upgrade-cluster.yml -e lab_canary_since=demo-upgrade-2 -e capture_tag=$G; grep -o '"Upgraded[^"]*' $C/07-upgrade.txt; grep -H '^RESULT' ../captures/$G/canary-preflight.txt ../captures/$G/canary-after-*.txt
BLOCK
```
Then `need && wt 07-upgrade`, again while it prints `running`. `died`: the path of DSE 6 above, its rerun block as it
is (the static column check is for DSE 6: the lab skips it with DSE 5.1, and those blocks print no static column
line but `no VERDICT line other than MATCH`).

## Step 8 — HCD 2.0 verified

Its canary report counts from `demo-upgrade` and marks `demo-drop`, from which step 9's first gate counts (step 7).
**Long**, under 1 minute. Expected:
* `MEMORY OK: … at least 2048 MB needed` and `containers: 0`;
* every node `(cc5)` with `<N> UN; DN: `;
* each node `main class com.datastax.hcd.server.HcdDaemon` with the `hcd` layout (the HCD jars are loaded), or
  `org.apache.cassandra.service.CassandraDaemon` with the `apache` layout;
* each node `Storage compatibility mode : DSE_6_8` with DSE 6.8, `DSE_6_9` with DSE 6.9 (**DSE 5.1**: `Storage
  compatibility mode : DSE_5_1`);
* `failed=0` and the same row counts as step 5;
* then `canary: … RESULT: GREEN (report …)`, or `RED` only with `coordinator … was unavailable` for upgraded nodes
  (each was restarted once; **DSE 5.1**: node 1 also at its first upgrade and its rollback);
* the `oom` lines all `0`.
```
need && step 8 && long 08-checks <<'BLOCK'
mem 08 2048 && { views 08-views; daemon 08-daemon; compat 08-compat; play 08-verify verify.yml -e lab_count_consistency=ALL; grep -o '"lab\.[a-z_]*: [0-9]* rows[^"]*"' $C/08-verify.txt; cr 08-canary -e canary_since=demo-upgrade -e canary_mark=demo-drop; oom 08-oom; }
BLOCK
```
Then `need && wt 08-checks`, again while it prints `running`.

## Step 9 — Finalize: the switch to `UPGRADING` (runbook section 5)

There is no way back to DSE after this step, nor to the mode of the DSE release: a node's first start in `UPGRADING`
writes files that mode refuses. Every node restarts with `storage_compatibility_mode: UPGRADING` (its upgrade marker and
record of DSE peers deleted while it is stopped, no trie version property), one at a time, each one gated. Then comes a
full repair node by node, then the check that each node filled the permissions index by itself (runbook F4: nothing to
run; the playbook polls each node's log for the line). **Long**, about 5 minutes. **DSE 5.1** (section 5 of its
runbook): the same blocks; each node restarts with `storage_compatibility_mode: UPGRADING`, after a check of its
transaction logs on the drained node; about 6 minutes. The later switch to `NONE` of the runbook is not part of the
demo (the playbook has it behind `-e lab_storage_mode_target=NONE`).

Expected:
* `MEMORY OK: … at least 2048 MB needed` and `containers: 0`;
* `failed=0`;
* one line per node `dse-node-<n>.lab (dc<n>): … repair command(s) … completed in …`;
* per node (`==> …/permissions-index-<node>.txt <==`) the line `… Filled system_auth.resource_role_permissons_index
  with an entry for each of the <n> rows of role_permissions` (every node: DSE 6's `role_permissions` has the
  `grantables` column, and with DSE 5.1 every node ran in the mode and recorded the fill it owes);
* `RESULT: GREEN` for each gate file.
```
need && step 9 && long 09-drop <<'BLOCK'
mem 09 2048 && { play 09-drop drop-compat.yml -e lab_canary_since=demo-drop -e capture_tag=$G; grep -o '"dse-node-[0-9].lab (dc[12]): [0-9]* repair[^"]*"' $C/09-drop.txt; tail -n1 ../captures/$G/permissions-index-*.txt; grep -H '^RESULT' ../captures/$G/canary-dc-preflight.txt ../captures/$G/canary-after-none-*.txt ../captures/$G/canary-final.txt; }
BLOCK
```
Then `need && wt 09-drop`, again while it prints `running`.

*If `wt` prints `died`*, run `need && pb 09-drop`:
* `running: …`: the playbook still runs without its block. Stop and report; never start a second one.
* `finished`: print the block's lines with this short block, then go on as if `wt` had printed them:
  `need && { grep -o '"dse-node-[0-9].lab (dc[12]): [0-9]* repair[^"]*"' $C/09-drop.txt; tail -n1 ../captures/$G/permissions-index-*.txt; grep -H '^RESULT' ../captures/$G/canary-dc-preflight.txt ../captures/$G/canary-after-none-*.txt ../captures/$G/canary-final.txt; }`
* `failed`: stop and report. The refusals are listed in `../captures/$G/refusals.txt`.
* `not run`: the block did not start the playbook. Stop and report.
* `interrupted`: the playbook was killed. Mark the canary again, then rerun the playbook, once (a new block, no
  `rerun` needed). It skips the nodes already on `UPGRADING`. A refusal of the rerun, a failure or a second `died`: stop
  and report. The block (long):

```
need && long 09-drop-rerun <<'BLOCK'
cr 09-canary-rerun -e canary_mark=demo-drop-rerun && play 09-drop-rerun drop-compat.yml -e lab_canary_since=demo-drop-rerun -e capture_tag=$G; grep -o '"dse-node-[0-9].lab (dc[12]): [0-9]* repair[^"]*"' $C/09-drop-rerun.txt
BLOCK
```
Then `need && wt 09-drop-rerun`, again while it prints `running`.

Then the final checks. The canary stops and prints its totals since its start. **Long**, under 1 minute.
Expected:
* each node `Storage compatibility mode : UPGRADING` (**DSE 5.1** too);
* every node `(cc5)` with `<N> UN; DN: `;
* `failed=0` twice, and the same row counts as step 5;
* the canary's `totals` with `wrong_reads=0`, then `RESULT: GREEN`, or `RED` only with `coordinator … was unavailable`
  (every node was restarted twice in this run; **DSE 5.1**: node 1 four times); any failure count above 0: say so in the
  report, with the report file;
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
* **DSE 5.1**: the lines of step 7's blocks `07a-upgrade`, `07a-mixed` and `07b-rollback` (the two `RESULT` lines of
  the mixed checks, the two refusals, the rollback's line with its ERROR lines), and where their outputs are
  (`../captures/$G-first`, `$G-mixed` and `$G-rollback`);
* **DSE 6**: step 7's static column check: its `STATICS RESULT` lines; every `VERDICT` line that is not `MATCH`, with
  the `TRACE` lines under it; the `COUNTERS` lines (`../captures/$G/static-digest-counters-*.txt`); and where its
  files are (`../captures/$G/static-digest-*.txt` and `.log`);
* the row counts before and after;
* **internode TLS `all`**: the lines of the five TLS checks, and where they are (`../captures/$G-*-tls`);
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
Every run below had a build where the mode took two settings, `internode_compatibility_mode` (`DSE_6` or `DSE_5_1`)
with `storage_compatibility_mode`, and step 9 set `internode_compatibility_mode: NONE`; no run has been made yet with
the one setting this skill now sets, nor with its end in `UPGRADING` (the tables below name that step 9 as the switch to
`HCD_1`, as this skill did before).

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
| 9: switch to `HCD_1`, **long**; final checks, **long** | 5 minutes; under 1 minute |

The canary's final report was `RED` only for `coordinator dse-node-<n>.lab was unavailable 2 time(s)` on each node (the
upgrade's restart and the switch to `HCD_1`'s), with `wrong_reads=0` and no failure.

The collector's own run of the same day, with its `execute_command`, took 38 minutes from step 3 to step 9, every step
as expected and no rerun.

On 2026-10-26, the same test twice with the run data: every step as expected, no rerun; with this version of the
helpers, the second gave `run data: ok (72 records)` in step 10 (the first ran an earlier version). Steps 3 to 9 took
41 and 40 minutes, the upgrade of 3 nodes 13 of them. The second run also went through step 7's path for a block that
died while its upgrade went on and finished (`pb` said `finished`).

On 2026-11-17, `one-dc`, DSE 5.1.51 and an HCD 2.0 product tarball (`hcd` layout) with the DSE 5.1 compatibility
code, small VMs, every block of this skill's DSE 5.1 path run as written, each in a new shell with the settings file
loaded, no rerun: every step as expected. Steps 3 to 9 took 46 minutes. The first node's mixed checks gave `RESULT: 275
passed, 0 failure(s), 0 known issue(s)` (`m2-checks.txt`) and `RESULT: 31 passed, 0 failure(s), 0 known issue(s)`
(`m3-checks.txt`) and both refusals; its rollback ran 2 serial reads, its rollback check was `READY`, and DSE 5.1 logged
no ERROR line after its start; the canary's final report was `RED` only for unavailable coordinators (node 1 four
times, the others twice), with `wrong_reads=0` and no failure; `run data: ok (91 records)`, report `run green`. The
times of the blocks:

| Step | Time |
|---|---|
| 3: the two tarballs; 4: destroy, host checks | a few seconds; under 1 minute |
| 5: DSE cluster (`e2e.sh`), **long**; data set and counts, **long** | 9 minutes; 1 minute |
| 6: preparation, **long**; preflight and aggregate, **long**; build check; repair, **long** | 4 minutes; 1 minute; seconds; under 1 minute |
| 7: canary start; first node; mixed checks; rollback; every node (**long** each) | 3; 4; 2; 3; 10 minutes |
| 8: checks on HCD 2.0, **long** | 1 minute |
| 9: switch to `HCD_1`, **long**; final checks, **long** | 6 minutes; 1 minute |

On 2026-11-26, the same DSE 5.1 path with `--internode-tls all`, every block as written plus the five TLS checks, no
rerun: every step as expected. Steps 3 to 9 took 67 minutes (the TLS checks under 1 minute each). Every TLS check
`failed=0`: the DSE 5.1 nodes listening on 7001 only, with no SSL error line; the upgraded node in `DSE_5_1` on 7000 and
7001, the DSE 5.1 nodes connected to it on 7001 and dialled there at version 11, TLSv1.3, `0 unencrypted` everywhere;
after the switch to `HCD_1` 7000 alone. The mixed checks, the refusals, the rollback (3 serial reads, no ERROR line) and
the canary as in the run above (`wrong_reads=0`, `RED` only for unavailable coordinators); `run data: ok (106 records)`,
report `run green`. An earlier start of that run stopped in step 5 (each DSE 5.1 node saw only itself): a fault of the
lab's truststore, fixed in the lab, after which the run was started again with `--new`. The times of the blocks that
differ from the run above: step 5's cluster 12 minutes, the preparation 5, the first node 5, every node 14, the switch
to `HCD_1` 9.
