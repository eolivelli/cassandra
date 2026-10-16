# Answers to Q58 — The cross-DC handshake, a failed forwarded write, internode TLS `all` across data centers (DSE 6.9.26)

| | |
|---|---|
| Questionnaire | `Q58-handshake-failed-write-tls-all-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `d603c5fca24` (section 0's build) |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-16 |
| Completeness | sections 0 to 7 answered (sections 1 and 2 twice: the first run is the record, the second the result); 0 UNANSWERED |

---

## Setup

Pull of the branch `dse-to-cc5` (remote `eolivelli`): `76c97bb444`, Q58 present. Setup block: last line `174b2c9`, as
expected. Second block: `lab 174b2c9`; `settings: internode_encryption none, internode_compression dc,
enable_legacy_ssl_storage_port unset, small maximum mutation size on dse-node-6.lab`; paths of `AGENTS.md` and the
capture directory printed. Host: no VM existed before section 0 (`virsh` count 0). Other workloads on the host during the
run: a browser, a chat client and the Bob sessions (the owner's relaxation of 2026-10-07).

## 0. The old cluster destroyed; the build (no VMs)

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 07:19:08 | `c58987a32b A57: section post-review`; `Lab destroyed.`; `0`; `MEMORY OK` (available 21828 MB, minimum 17408); `containers: 0`. As expected. |
| 2 | 2026-10-16 07:19:14 | `7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5  artifacts/cc5-q55-fa15ef2ba82.tar.gz`. As expected. |
| 3 | 2026-10-16 07:19:20 | `HEAD is now at d603c5fca2 Merge dse-to-cc5 into dse-to-cc5-integration (A57 post-review: DSE's connections encrypted; DSE's FWD_FRM golden bytes)`; `fix: yes`; `72	3	src/java/org/apache/cassandra/net/Message.java`; ` 1 file changed, 72 insertions(+), 3 deletions(-)`; `d603c5fca245c6f0ddb3a85e0b0bbc6fdbb122eb 2026-10-15T20:32:15+02:00 Merge dse-to-cc5 into dse-to-cc5-integration (A57 post-review: DSE's connections encrypted; DSE's FWD_FRM golden bytes)`. As expected. |
| 4 | 2026-10-16 07:19:26 | JDK `$HOME/.sdkman/candidates/java/17.0.19-tem` (A55 section 1 step 5): `openjdk version "17.0.19" 2026-04-21`. As expected. |
| 5 | 2026-10-16 07:19:29 | `BUILD SUCCESSFUL`, `Total time: 2 minutes 47 seconds`; tarballs `build/db-all-5.0.7.0-SNAPSHOT-bin.tar.gz` and `build/dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz`; `1` (dsepreflight in the tarball); sha256 of `artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`: `38588cfb6aac6f1e3100c6fcfed5eee95c659729fa6c0ce6cd6347331db84b57` (not `7e42a50f…`). As expected. |
| 6 | 2026-10-16 07:23:44 | `MEMORY OK` (available 20394 MB, minimum 17408); `containers: 0`. As expected. |

Build commit `d603c5fca245c6f0ddb3a85e0b0bbc6fdbb122eb`; only code change since Q55's build (`fa15ef2ba82`):
`src/java/org/apache/cassandra/net/Message.java` (72 insertions, 3 deletions). Q55's tarball kept as
`artifacts/cc5-q55-fa15ef2ba82.tar.gz`. Files: `captures/q58-6926/0-build/`.

## 1. Without TLS, `internode_compression: dc`: the comparison on DSE, then the handshakes of `dse-node-5` captured (first run)

`D=none-1-hs`, capture tags `q58-none` and `q58-none-hs`. Files: `captures/q58-6926/none-1-hs-run1/` (the pcap files stay in
the lab's `captures/q58-none-hs-run1/`, not committed).

### Step table

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 07:24:22 (destroy, memory), 07:24:26 (e2e) | `Lab destroyed.`; `MEMORY OK` (available 20304 MB, minimum 17408); `containers: 0`; e2e: `recap: 7 host line(s), failed=0, unreachable=0`; `SUCCESS — DSE 6.9.26 deployed.` count `1`; `topology two-dc` count `1`; `Internode encryption: none; enable_legacy_ssl_storage_port: unset`. As expected. |
| 2 | 2026-10-16 07:46:25 | Six lines `6 UN; DN: ` with nothing after `DN:`; node 1's status: `dc1` with .11 and .12 in `rack1`, .13 in `rack2`; `dc2` with .14 and .15 in `rack1`, .16 in `rack2`; six `oom` lines with 0 kills; `MEMORY OK` (available 8193 MB, minimum 2048), `containers: 0`; nodes 1 and 4: `internode_compression: dc` and `internode_encryption: none`; max mutation size: nodes 1 to 5 nothing, node 6 `max_mutation_size_in_kb: 1024`. As expected. |
| 3 | 2026-10-16 07:46:58 (dataset), 07:48:13 (Paxos schema), 07:48:54 (m1-prepare), 07:50:25 (verify) | Four recaps `failed=0` (7, 8, 6 and 7 host lines). `PASS  keyspace paxos_local replication` and `PASS  keyspace paxos_serial replication`, both NetworkTopologyStrategy with `dc1: 3`, `dc2: 3`; `RESULT: 2 passed, 0 failure(s), 0 known issue(s)`. 24 count lines: `lab.types_all` 300, `lab.wide` 5000, `lab.wide_by_v` 5000, `lab.ttl_tomb` 147, `lab.lwt` 100, `lab.batched_a` 100, `lab.batched_b` 100, `lab.counters` 100, each through .11, through .14 and at `ALL`, the same number in the three lines of a table. As expected. |
| 4 | 2026-10-16 07:52:26 (start), 07:55:47 (reports) | Three canary starts `failed=0`: `consistency LOCAL_QUORUM, table lab.canary, keys 500`; `consistency QUORUM, table paxos_serial.canary, keys 500`; `consistency EACH_QUORUM, table paxos_serial.canary, keys 500`; conditional updates at `LOCAL_SERIAL`, `SERIAL`, `SERIAL` (50 keys per lane); three `RESULT: GREEN`. After 120 s the three `cr` lines, all `failed=0`, wrong_reads 0, cas_wrong 0, write_failures 0, read_failures 0, cas_failures 0, `RESULT: GREEN` (local-quorum: writes 2421, cas_writes 505; quorum: writes 1511, cas_writes 327; each-quorum: writes 1648, cas_writes 361). As expected. |
| 5 | 2026-10-16 07:58:31 | See "The comparison" below. As expected, with the `WriteFailure` result the questionnaire asked to be recorded. |
| 6 | 2026-10-16 08:02:46 (memory 08:02:39: `MEMORY OK`, `containers: 0`; *(Corrected at review, 2026-10-16: file `vms/host-free-6.txt`, available 8460 MB)*) | Capture start on `dse-node-1`, `-4`, `-5`, `-6`: `recap: 4 host line(s), failed=0, unreachable=0`. Time of capture `2026-10-16 08:02:46`. As expected. |
| 7 | 2026-10-16 08:02:50 (end 08:08:12) | `recap: 7 host line(s), failed=0, unreachable=0`; `Upgraded 1 node(s): ['dse-node-5.lab']`; `RESULT: GREEN` from `canary-preflight.txt` and from the gate after `dse-node-5`. As expected. |
| 8 | 2026-10-16 08:11:29 | Capture stop `failed=0` (4 host lines); the blocks below. The DSE plain pre-4.0 word is not among them: see "Differences in step 8". |
| 9 | 2026-10-16 08:12:06 | Canary lines below (RED only with `dse-node-5` unavailable once); six `oom` lines with 0 kills. As expected. |

### The comparison (step 5): the failed write with every node on DSE

Printed by the check (playbook recap `failed=0`, 3 host lines; count of `Nothing was written` `0`; no `FAIL  precondition`
line):

* `check: RESULT: 7 passed, 0 failure(s), 0 known issue(s)`; `FAIL/UNEXPECTED/KNOWN lines: 0`; canary over the check:
  writes 128, reads 128, write_failures 0, read_failures 0, wrong_reads 0, cas_failures 0, cas_wrong 0, `RESULT: GREEN`.
* `replica refusing the value: dse-node-6.lab(dse) (192.168.57.16) dc2 4.0.0.6926; writes at ALL through dse-node-1.lab
  dse-node-2.lab dse-node-3.lab; 4 per coordinator, values of 1536 KiB; write timeout 2000 ms`.
* `== answers: 12 write(s), fastest 38.0 ms, median 73.6 ms, slowest 184.4 ms`.
* From the replica's file: `maximum mutation size: 1024 (1024 KiB); value written: 1536 KiB`; bytes received per sender:
  from .11 1617524 bytes (1.0 value), from .12 1610574 (1.0), from .13 6333119 (4.0), from .14 3200252 (2.0), from .15
  6344038 (4.0); `values received from another data center (the replica the forwarder): 6.1; from its own data center
  (the replica a target): 6.1`; `== log lines about refused mutations since the writes started: 12`.
* The checks: per coordinator (`dse-node-1`, `-2`, `-3`) four writes, outcomes `WriteFailure: 4` each, all PASS; rows
  deleted (read at `ALL` through `dse-node-3`) 0, PASS.
* The 12 `WRITE` lines: all 12 have outcome `WriteFailure` (CQL error code 1500, "Replica(s) failed to execute write"),
  `failures` 1, consistency `ALL`, required responses 6, received responses between 2 and 5, the failing endpoint always
  `/192.168.57.16` (reason `UNKNOWN`). Times in ms: the fastest 38.0 and the slowest 184.4; none is a `WriteTimeout`.
  The ids are 1300395800 to 1300395811, four per coordinator.

So with every node on DSE, a DSE coordinator at `ALL` answers `WriteFailure` at once (well under the 2000 ms timeout),
whether `dse-node-6` is the forwarder of `dc2` or a target. Section 2 compares against this.

The canaries after step 5 (`cr` with mark `q58-none-hs`), all `failed=0`, `wrong_reads=0`, `cas_wrong=0`, failures 0,
`RESULT: GREEN`: local-quorum writes 2634, cas_writes 658; quorum writes 1401, cas_writes 351; each-quorum writes 1400,
cas_writes 351.

### Step 8: the handshakes of `dse-node-5` (HCD 2.0 after step 7)

`magic, word` lines per capture, as printed (source -> destination, word, reading). Counts of `TLS` lines: 0 in all four
files. Words `0x6e0c6e…` from .15: none in any file.

**== node 1 (capture on dse-node-1, dc1)**

| Direction | Word | Reading |
|---|---|---|
| .11 -> .15 (three connections) | `0x0600ff04` | version 255, range 0..6, compression bit set [across data centers] |
| .15 -> .11 | `0x00000b05`, `0x00000b06`, `0x00000b07` (one each) | version 11, no range, compression bit set [across data centers] |

Last lines: `magic lines across data centers: 6, compression bit set in 6; within a data center: 0, compression bit set in 0` and
`connections: 6`.

**== node 4 (capture on dse-node-4, dc2)**

| Direction | Word | Reading |
|---|---|---|
| .14 -> .15 (three connections) | `0x0600ff00` | version 255, range 0..6, compression bit clear [within dc2] |
| .15 -> .14 | `0x00000b11`, `0x00000b12`, `0x00000b13` (one each) | version 11, no range, compression bit clear [within dc2] |

Last lines: `magic lines across data centers: 0, compression bit set in 0; within a data center: 6, compression bit set in 0` and
`connections: 6`.

**== node 5 (capture on dse-node-5, HCD 2.0)**

| Direction | Words (count) | Reading |
|---|---|---|
| .11, .12, .13 -> .15 (DSE, dc1) | `0x0600ff04` (8 connections) | version 255, range 0..6, compression bit set [across data centers] |
| .14, .16 -> .15 (DSE, dc2) | `0x0600ff00` (6 connections) | version 255, range 0..6, compression bit clear [within dc2] |
| .15 -> .11, .12, .13 (HCD 2.0 to dc1) | `0x00000b05` (3), `0x00000b06` (3), `0x00000b07` (1) | version 11, no range, compression bit set [across data centers] |
| .15 -> .14, .16 (HCD 2.0 within dc2) | `0x00000b11` (2), `0x00000b12` (2), `0x00000b13` (1) | version 11, no range, compression bit clear [within dc2] |

Last lines: `magic lines across data centers: 15, compression bit set in 15; within a data center: 11, compression bit set in 0` and
`connections: 26`.

**== node 6 (capture on dse-node-6, dc2)**

| Direction | Word | Reading |
|---|---|---|
| .16 -> .15 (three connections) | `0x0600ff00` | version 255, range 0..6, compression bit clear [within dc2] |
| .15 -> .16 | `0x00000b11`, `0x00000b12` (one each) | version 11, no range, compression bit clear [within dc2] |

Last lines: `magic lines across data centers: 0, compression bit set in 0; within a data center: 5, compression bit set in 0` and
`connections: 5`.

**Differences in step 8 (report and continue).**

1. The questionnaire expected, from `.11`, `.12` and `.13` (DSE) to `.15`, a plain pre-4.0 word (`0x00000b04` or
   `0x00000c04`) with the compression bit set, "to be seen". None was captured: all eight connections that DSE's dc1
   nodes opened to `dse-node-5` carry DSE's own first message, `0x0600ff04`, whose compression bit is **set** across data
   centers (bit 2 of the low byte is `4`). The plain pre-4.0 DSE word across data centers is therefore not observed in
   this capture; what is observed is DSE's own first message with the bit set. Within `dc2`, DSE's words are
   `0x0600ff00` (bit clear), not the plain `0x00000b00` / `0x00000c00` that the questionnaire listed from A51 as
   possible; A51's list also had `0x0600ff00`.
2. Everything else matched: HCD 2.0's words across data centers `0x00000b05` to `0x00000b07` with the bit set, within
   `dc2` `0x00000b11` to `0x00000b13` with the bit clear; node 5 across 15 / bit set in 15, within 11 / set in 0; node 1
   within 0; nodes 4 and 6 across 0; <s> = 15 (and 6 on node 1) is at least the number of lines that are not
   `0x0600ff…` words (7 on node 5, 3 on node 1); no `TLS` line; no `0x6e0c6e…` word from `.15`.

### Step 8: the connection lines of `dse-node-5`'s log (`08-conn-summary.txt`)

| Kind | Version, framing | unencrypted |
|---|---|---|
| inbound across | version 11, framing LZ4 | 6 |
| inbound self | version 110, framing CRC | 1 |
| inbound within | version 11, framing UNPROTECTED | 4 |
| outbound across | version 11, framing LZ4 | 7 |
| outbound self | version 110, framing CRC | 1 |
| outbound within | version 11, framing CRC | 5 |

Last line: `connection lines: 24 (inbound 11, outbound 13, inbound streaming 0); unencrypted 24; LEGACY_MESSAGES 10`. Exactly the
six expected kinds, `unencrypted` equal to the number of lines (24), `LEGACY_MESSAGES` above 0: as expected.

### Step 8: the capture files (kept in the lab's `captures/q58-none-hs-run1/`, not committed)

| File | Size (bytes) | sha256 |
|---|---|---|
| `q58-none-hs-dse-node-1.lab.pcap` | 36016072 | `2356aa29ef9e9d5e038ee8ad10e7fb1bed7d8087fa6cbaa1cf67aa6acc1f1865` |
| `q58-none-hs-dse-node-4.lab.pcap` | 36407202 | `ed809d612515d5008b59aeaaf49b45818a04291d7a4f91240a77e3bdbe7c6ade` |
| `q58-none-hs-dse-node-5.lab.pcap` | 25753749 | `e7740a1e51f0d714a7bd695cc45bd5f8cc43218eea89478b58e5bd6fa4d01044` |
| `q58-none-hs-dse-node-6.lab.pcap` | 34128065 | `9f1953abaa6ad03397d9a7a43f191fbc2c8ad890e8d1c139d6829d15c07fc228` |

### Step 9: the canaries since step 5

| Canary | Totals |
|---|---|
| local-quorum | writes 10302, reads 10302, write_failures 0, read_failures 0, wrong_reads 0, coordinator_unavailable 1, cas_writes 2576, serial_reads 2576, cas_failures 0, cas_wrong 0; `RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s)` |
| quorum | writes 5544, reads 5544, write_failures 0, read_failures 0, wrong_reads 0, coordinator_unavailable 1, cas_writes 1385, serial_reads 1385, cas_failures 0, cas_wrong 0; `RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s)` |
| each-quorum | writes 5496, reads 5496, write_failures 0, read_failures 0, wrong_reads 0, coordinator_unavailable 1, cas_writes 1373, serial_reads 1373, cas_failures 0, cas_wrong 0; `RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s)` |

`RED` only with `dse-node-5` unavailable (the planned upgrade restart), no wrong read, no wrong CAS result: as expected.
Six `oom` lines, 0 kills each.

No request failed outside the planned restart, so no kernel log was saved for this section.

## 2. `dc2` on HCD 2.0: the failed write behind HCD 2.0 forwarders — STOPPED at step 2 (first run)

`D=none-2-fail`, capture tag `q58-none`. Files: `captures/q58-6926/none-2-fail-run1/`.

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 08:16:33 | `MEMORY OK` (available 7467 MB, minimum 2048); `containers: 0`. As expected. |
| 2 | 2026-10-16 08:16:33 | **Differs.** `recap: 7 host line(s), FAILED or UNREACHABLE: localhost`; no `Upgraded` line. See below. |
| 3 to 6 | not run | Stopped. |

**What happened at step 2.** The upgrade playbook began with `dse-node-6` (the first node of its plan). The playbook's
preflight canary (`canary-preflight.txt`) printed `RESULT: GREEN`. The upgrade of `dse-node-6` then failed in the role
task "Install the JDK and cqlsh prerequisites" (`roles/cc5/tasks/java.yml`, line 2): the VM's package manager could not
download from the AlmaLinux mirror list `https://mirrors.almalinux.org/mirrorlist/9/appstream`:
`Curl error (28): Timeout was reached … Failed to connect to mirrors.almalinux.org port 443: Connection timed out`
(`upgrade-node.yml failed on dse-node-6.lab (rc 2)`). The playbook's rescue gave client traffic back to DSE, then its
"stop" task failed with the same message; recap: `dse-node-1` to `-6` each `failed=0, unreachable=0`, `localhost`
`ok=36 changed=5 failed=1 rescued=1`. The text of the failure is in `02-upgrade.txt`. At the time the host's kernel log
shows only a segfault of `AWSVPNClient` (08:18:24 UTC, in `libgtk-3`); I did not look further into whether this
relates to the VMs' route to the internet, as the questionnaire says not to improvise.

**State after the stop** (read only, after the playbook returned): `views`: nodes 1 to 5 each see `5 UN` and
`DN: 192.168.57.16`; `dse-node-6` is down (`systemctl is-active dse` and `cc5` on it both `inactive`; `/opt` on it has
`dse` and `dse-6.9.26`, no `cc5` directory); `dse-node-5` is on HCD 2.0 (section 1). The directory `/opt/cc5` is absent
on `dse-node-6`, so the node was not switched to HCD 2.0.

**The canary block run by my script after the playbook** (`cr` with `canary_since=q58-none-dc2`, mark `q58-none-fail`):
all three `failed=0`, `wrong_reads=0`, `cas_wrong=0`, `write_failures=0`, `read_failures=0`, `cas_failures=0`, each
`RESULT: RED: coordinator dse-node-6.lab was unavailable 1 time(s)`:

| Canary | writes | reads | cas_writes | serial_reads | coordinator_unavailable |
|---|---|---|---|---|---|
| local-quorum | 10431 | 10431 | 2605 | 2606 | 1 |
| quorum | 5545 | 5545 | 1387 | 1387 | 1 |
| each-quorum | 5527 | 5527 | 1383 | 1383 | 1 |

Six `oom` lines, 0 kills each. `kl none-2-fail` (from 08:16:33 to 08:28:18 UTC): 3 lines in `host-kernel.txt`, the
`AWSVPNClient` segfault above, no OOM kill and no `systemd-oomd` entry. The canaries are still running in the cluster
(not stopped: step 6 was not reached).

Nothing was destroyed, restarted, upgraded again or replaced after the failure, and the upgrade playbook was not run a
second time. The next step is the project owner's decision.

## Lab host restarted

The lab host was restarted after the stop of section 2 (the VMs went down without a drain); the cluster of the first run
of sections 1 and 2 can no longer be trusted. The earlier network failure came from VPN changes on the host, which are
now off.

**Step 1 of the new session** (UTC `2026-10-16 09:30:24`, `D=none-run1`, files in `captures/q58-6926/none-run1/`): the
pull gave `5cf5b29367` (A58: section none-2-fail), `lab 174b2c9`, the branch line without `[ahead N]`. The VMs of
`virsh -c qemu:///system list --all`: `dselab_dse-node-1` to `dselab_dse-node-6` and `dselab_tools-node-1`, all
`shut off` (the user session lists none). Memory: total 31510, used 10880, free 9947, available 20630 MB; swap used 0;
`containers: 0 (docker processes), 0 (podman processes)`; `MEMORY OK` (minimum 17408); `containers: 0`. Mirror check
`https://mirrors.almalinux.org/mirrorlist/9/appstream`: `host: 200`. As expected.

**The moves** (UTC `2026-10-16 09:30:39`): the lab's `captures/q58-none` became `captures/q58-none-run1` and
`captures/q58-none-hs` became `captures/q58-none-hs-run1` (the latter holds the 4 `.pcap` files of the first run, kept
for after the review; no `q58-none` or `q58-none-hs` is left). The committed directories `none-1-hs` and `none-2-fail`
under `captures/q58-6926/` became `none-1-hs-run1` and `none-2-fail-run1` (`git mv`).

The owner decided to run sections 1 and 2 again from step 1 on a new cluster, then sections 3 to 7.

## 1. Without TLS, `internode_compression: dc`: the comparison on DSE, then the handshakes of `dse-node-5` captured (second run)

New cluster after the host restart. `D=none-1-hs`, capture tags `q58-none` and `q58-none-hs`. Files:
`captures/q58-6926/none-1-hs/` (the pcap files stay in the lab's `captures/q58-none-hs/`, not committed).

### Step table

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 09:31:17 (destroy, memory; e2e started a few seconds later) | `Lab destroyed.`; `MEMORY OK` (available 21571 MB, minimum 17408); `containers: 0`; e2e: `recap: 7 host line(s), failed=0, unreachable=0`; `SUCCESS — DSE 6.9.26 deployed.` count `1`; `topology two-dc` count `1`; `Internode encryption: none; enable_legacy_ssl_storage_port: unset`. As expected. (The deployment took about 20 minutes: the host was busy with the seven VMs coming up after its restart.) |
| 2 | 2026-10-16 09:52:02 | Six lines `6 UN; DN: ` with nothing after `DN:`; node 1's status: `dc1` with .11 and .12 in `rack1`, .13 in `rack2`; `dc2` with .14 and .15 in `rack1`, .16 in `rack2`; six `oom` lines with 0 kills; `MEMORY OK` (available 8740 MB, minimum 2048), `containers: 0`; nodes 1 and 4: `internode_compression: dc` and `internode_encryption: none`; max mutation size: nodes 1 to 5 nothing, node 6 `max_mutation_size_in_kb: 1024`. As expected. |
| 3 | 2026-10-16 09:52:39 (dataset), 09:53:48 (Paxos schema), 09:54:27 (m1-prepare), 09:55:48 (verify) | Four recaps `failed=0` (7, 8, 6, 7 host lines). `PASS  keyspace paxos_local replication` and `PASS  keyspace paxos_serial replication`, both NetworkTopologyStrategy with `dc1: 3`, `dc2: 3`; `RESULT: 2 passed, 0 failure(s), 0 known issue(s)`. 24 count lines: `lab.types_all` 300, `lab.wide` 5000, `lab.wide_by_v` 5000, `lab.ttl_tomb` 147, `lab.lwt` 100, `lab.batched_a` 100, `lab.batched_b` 100, `lab.counters` 100, each through .11, through .14 and at `ALL`, equal within a table. As expected. |
| 4 | 2026-10-16 09:56:46 (start), 10:00:04 (reports) | Three canary starts `failed=0`: `consistency LOCAL_QUORUM, table lab.canary, keys 500`; `consistency QUORUM, table paxos_serial.canary, keys 500`; `consistency EACH_QUORUM, table paxos_serial.canary, keys 500`; conditional updates at `LOCAL_SERIAL`, `SERIAL`, `SERIAL` (50 keys per lane); three `RESULT: GREEN`. Three `cr` lines, `failed=0`, all failure and wrong counters 0, `RESULT: GREEN` (local-quorum writes 2464, cas_writes 515; quorum writes 1560, cas_writes 339; each-quorum writes 1729, cas_writes 382). As expected. |
| 5 | 2026-10-16 10:03:19 | See "The comparison". As expected, with the `WriteFailure` result the questionnaire asked to be recorded. |
| 6 | 2026-10-16 10:07:33 (memory 10:07:25: `MEMORY OK`, `containers: 0`; *(Corrected at review, 2026-10-16: file `vms/host-free-6.txt`, available 8118 MB)*) | Capture start on `dse-node-1`, `-4`, `-5`, `-6`: `recap: 4 host line(s), failed=0, unreachable=0`. As expected. |
| 7 | 2026-10-16 10:07:33 (end 10:13:18) | `recap: 7 host line(s), failed=0, unreachable=0`; `Upgraded 1 node(s): ['dse-node-5.lab']`; `RESULT: GREEN` from `canary-preflight.txt` and from the gate after `dse-node-5`. As expected. |
| 8 | 2026-10-16 10:14:26 | Capture stop `failed=0` (4 host lines); blocks below. Known difference from the questionnaire (DSE's words), see below: (report and continue). |
| 9 | 2026-10-16 10:14:54 | Canary lines below (RED only with `dse-node-5` unavailable once); six `oom` lines with 0 kills. As expected. |

### The comparison (step 5): the failed write with every node on DSE

Playbook recap `failed=0` (3 host lines); count of `Nothing was written` `0`; no `FAIL  precondition` line.

* `check: RESULT: 7 passed, 0 failure(s), 0 known issue(s)`; `FAIL/UNEXPECTED/KNOWN lines: 0`; canary over the check:
  writes 132, reads 132, all failure and wrong counters 0, `RESULT: GREEN`.
* `replica refusing the value: dse-node-6.lab(dse) (192.168.57.16) dc2 4.0.0.6926; writes at ALL through dse-node-1.lab
  dse-node-2.lab dse-node-3.lab; 4 per coordinator, values of 1536 KiB; write timeout 2000 ms`.
* `== answers: 12 write(s), fastest 30.8 ms, median 55.8 ms, slowest 134.9 ms`.
* From the replica's file: `maximum mutation size: 1024 (1024 KiB); value written: 1536 KiB`; bytes received per sender:
  from .11 3186617 bytes (2.0 values), from .12 1605692 (1.0), from .13 1610483 (1.0), from .14 6350797 (4.0), from .15
  6358656 (4.0); `values received from another data center (the replica the forwarder): 4.1; from its own data center
  (the replica a target): 8.1`; `== log lines about refused mutations since the writes started: 12`.
* The 12 `WRITE` lines: all 12 have outcome `WriteFailure` (CQL error code 1500, "Replica(s) failed to execute write"),
  `failures` 1, the failing endpoint always `/192.168.57.16`, consistency `ALL`, required responses 6, received responses
  3 (4 writes), 4 (6 writes) or 5 (2 writes). The ids are 1300408300 to 1300408311, four per coordinator. None is a
  `WriteTimeout`; the slowest answer is 134.9 ms.

So with every node on DSE, a DSE coordinator at `ALL` answers `WriteFailure` at once (well under the 2000 ms timeout),
whether `dse-node-6` is the forwarder of `dc2` or a target; this agrees with the first run (12 `WriteFailure`, slowest
184.4 ms; there 6.1 / 6.1 forwarder / target values, here 4.1 / 8.1: which replica forwards depends on the key).

Canaries after step 5 (`cr`, mark `q58-none-hs`), all `failed=0`, all failure and wrong counters 0, `RESULT: GREEN`:
local-quorum writes 3055, cas_writes 764; quorum writes 1666, cas_writes 417; each-quorum writes 1659, cas_writes 415.

### Step 8: the handshakes of `dse-node-5` (HCD 2.0 after step 7)

Counts of `TLS` lines: 0 in all four files. Words `0x6e0c6e…`: none in any file.

**== node 1 (capture on dse-node-1, dc1)**

| Direction | Word | Reading |
|---|---|---|
| .11 -> .15 (three connections) | `0x0600ff04` | version 255, range 0..6, compression bit set [across data centers] |
| .15 -> .11 | `0x00000b05`, `0x00000b06`, `0x00000b07` (one each) | version 11, no range, compression bit set [across data centers] |

Last lines: `magic lines across data centers: 6, compression bit set in 6; within a data center: 0, compression bit set in 0` and
`connections: 6`.

**== node 4 (capture on dse-node-4, dc2)**

| Direction | Word | Reading |
|---|---|---|
| .14 -> .15 (two connections) | `0x0600ff00` | version 255, range 0..6, compression bit clear [within dc2] |
| .15 -> .14 | `0x00000b11`, `0x00000b12` (one each) | version 11, no range, compression bit clear [within dc2] |

Last lines: `magic lines across data centers: 0, compression bit set in 0; within a data center: 4, compression bit set in 0` and
`connections: 4`. (The first run's capture on node 4 also had a third connection `0x00000b13` and a third DSE connection;
this time the capture saw four connections only.)

**== node 5 (capture on dse-node-5, HCD 2.0)**

| Direction | Words (count) | Reading |
|---|---|---|
| .11, .12, .13 -> .15 (DSE, dc1) | `0x0600ff04` (9 connections) | version 255, range 0..6, compression bit set [across data centers] |
| .14, .16 -> .15 (DSE, dc2) | `0x0600ff00` (5 connections) | version 255, range 0..6, compression bit clear [within dc2] |
| .15 -> .11, .12, .13 (HCD 2.0 to dc1) | `0x00000b05` (3), `0x00000b06` (3), `0x00000b07` (1) | version 11, no range, compression bit set [across data centers] |
| .15 -> .14, .16 (HCD 2.0 within dc2) | `0x00000b11` (2), `0x00000b12` (2) | version 11, no range, compression bit clear [within dc2] |

Last lines: `magic lines across data centers: 16, compression bit set in 16; within a data center: 9, compression bit set in 0` and
`connections: 25`.

**== node 6 (capture on dse-node-6, dc2)**

| Direction | Word | Reading |
|---|---|---|
| .16 -> .15 (three connections) | `0x0600ff00` | version 255, range 0..6, compression bit clear [within dc2] |
| .15 -> .16 | `0x00000b11`, `0x00000b12` (one each) | version 11, no range, compression bit clear [within dc2] |

Last lines: `magic lines across data centers: 0, compression bit set in 0; within a data center: 5, compression bit set in 0` and
`connections: 5`.

**Differences in step 8 (report and continue).**

1. As in the first run: from `.11`, `.12` and `.13` (DSE) to `.15`, no plain pre-4.0 DSE word (`0x00000b04` or
   `0x00000c04`) was captured; all 9 connections carry DSE's own first message `0x0600ff04`, with the compression bit
   **set** across data centers. Within `dc2`, DSE's words are `0x0600ff00` (bit clear).
2. This run captured no `0x00000b13` (large connection) from `.15` to `.14` or `.16`, and one connection fewer within
   `dc2`; the first run had one. Counts per word depend on which connections the nodes opened during the capture.
   *(Corrected at review, 2026-10-16: node 5's lines within `dc2` went from 11 to 9: no `0x00000b13`, and one
   `0x0600ff00` fewer from `.14` (the first run's early socket, "Post-review"). Not a difference: Q58 allows
   `0x00000b11`, `0x00000b12` or `0x00000b13`, and the large-message connection opens only when a large message needs
   it; in the first run it opened at 08:07:22, in this one the capture stopped before one was needed, while `.15` to
   `.11` `0x00000b07` opened at 10:12:37.)*
3. Everything else matched: HCD 2.0's words across data centers `0x00000b05` to `0x00000b07` with the bit set, within
   `dc2` `0x00000b11` and `0x00000b12` with the bit clear; node 5 across 16, bit set in 16 (HCD 2.0's own lines across:
   7), within 9, set in 0; node 1 within 0; nodes 4 and 6 across 0; no `TLS` line; no `0x6e0c6e…` word from `.15`.

### Step 8: the connection lines of `dse-node-5`'s log (`08-conn-summary.txt`)

| Kind | Version, framing | unencrypted |
|---|---|---|
| inbound across | version 11, framing LZ4 | 6 |
| inbound self | version 110, framing CRC | 1 |
| inbound within | version 11, framing UNPROTECTED | 4 |
| outbound across | version 11, framing LZ4 | 7 |
| outbound self | version 110, framing CRC | 1 |
| outbound within | version 11, framing CRC | 4 |

Last line: `connection lines: 23 (inbound 11, outbound 12, inbound streaming 0); unencrypted 23; LEGACY_MESSAGES 10`. Exactly the
six expected kinds, `unencrypted` equal to the number of lines, `LEGACY_MESSAGES` above 0: as expected (the first run
had 5 outbound within and 24 lines).

### Step 8: the capture files (kept in the lab's `captures/q58-none-hs/`, not committed)

| File | Size (bytes) | sha256 |
|---|---|---|
| `q58-none-hs-dse-node-1.lab.pcap` | 29409955 | `e306c3340418ec22ba539990b001c0928e5bbb2862779406eb7daa54f86a722f` |
| `q58-none-hs-dse-node-4.lab.pcap` | 28402666 | `0317521ab599d8e93cf0d7314b75c828755844e0015dc1b26f5f483c5cd853e6` |
| `q58-none-hs-dse-node-5.lab.pcap` | 18299363 | `d20bf6b2813115e1c64ce2430b4a7b70432a06a8b25f8328fc377200de4ac16e` |
| `q58-none-hs-dse-node-6.lab.pcap` | 27007338 | `4fa690aff23569203f88b79e1056758c83393a95a531cd838dbc38a9fb8b24f7` |

### Step 9: the canaries since step 5

| Canary | Totals |
|---|---|
| local-quorum | writes 8717, reads 8717, write_failures 0, read_failures 0, wrong_reads 0, coordinator_unavailable 1, cas_writes 2179, serial_reads 2179, cas_failures 0, cas_wrong 0; `RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s)` |
| quorum | writes 4657, reads 4657, write_failures 0, read_failures 0, wrong_reads 0, coordinator_unavailable 1, cas_writes 1162, serial_reads 1163, cas_failures 0, cas_wrong 0; `RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s)` |
| each-quorum | writes 4637, reads 4637, write_failures 0, read_failures 0, wrong_reads 0, coordinator_unavailable 1, cas_writes 1159, serial_reads 1159, cas_failures 0, cas_wrong 0; `RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s)` |

`RED` only with `dse-node-5` unavailable (the planned upgrade restart), no wrong read, no wrong CAS result: as expected.
Six `oom` lines, 0 kills each. No request failed outside the planned restart, so no kernel log was saved.

## 2. `dc2` on HCD 2.0: the failed write behind HCD 2.0 forwarders (second run)

`D=none-2-fail`, capture tag `q58-none` (the cluster of the second run of section 1). Files:
`captures/q58-6926/none-2-fail/`.

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 10:18:16 | `MEMORY OK` (available 7879 MB, minimum 2048); `containers: 0`. Mirror check before the upgrade: `host: 200` *(Corrected at review, 2026-10-16: printed only, no file in `none-2-fail/`)*. As expected. |
| 2 | 2026-10-16 10:18:23 (end 10:29:25) | `recap: 7 host line(s), failed=0, unreachable=0`; `Upgraded 2 node(s): ['dse-node-6.lab', 'dse-node-4.lab']`; `RESULT: GREEN` from `canary-preflight.txt`, after `dse-node-6` and after `dse-node-4`. The three `cr` lines (mark `q58-none-fail`) are below. As expected. |
| 3 | 2026-10-16 10:32:06 | `node 4: `, `node 5: ` (nothing after the colon), `node 6: max_mutation_size: 1024KiB`. As expected. |
| 4 | 2026-10-16 10:32:07 | See "The check". As expected. |
| 5 | 2026-10-16 10:35:03 | `recap: 1 host line(s), failed=0, unreachable=0`; `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`. As expected. |
| 6 | 2026-10-16 10:35:45 | Three `failed=0`; totals below; six `oom` lines, 0 kills each. As expected. |

**Step 2 canaries** (`canary_since=q58-none-dc2`), all `failed=0`, `write_failures=0`, `read_failures=0`,
`wrong_reads=0`, `cas_failures=0`, `cas_wrong=0`, `coordinator_unavailable=2`, `RESULT: RED: coordinator dse-node-4.lab
was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)` (the planned restarts): local-quorum
writes 11460, cas_writes 2866; quorum writes 6089, cas_writes 1521; each-quorum writes 5977, cas_writes 1494.

### The check (step 4): the failed write behind HCD 2.0 forwarders

Playbook recap `failed=0` (3 host lines); count of `Nothing was written` `0`; no `FAIL  precondition` line.

* `check: RESULT: 7 passed, 0 failure(s), 0 known issue(s)`; `FAIL/UNEXPECTED/KNOWN lines: 0`; canary over the check:
  writes 129, reads 129, all failure and wrong counters 0, `RESULT: GREEN`.
* `replica refusing the value: dse-node-6.lab(hcd) (192.168.57.16) dc2 5.0.7.0-SNAPSHOT; writes at ALL through
  dse-node-1.lab dse-node-2.lab dse-node-3.lab; 4 per coordinator, values of 1536 KiB; write timeout 2000 ms`.
* `== answers: 12 write(s), fastest 31.4 ms, median 48.4 ms, slowest 77.6 ms` (below 2000).
* From the replica's file: `maximum mutation size: 1024KiB (1024 KiB); value written: 1536 KiB`; bytes per sender: from
  .11 38695 bytes (0.0 values), from .12 3185991 (2.0), from .13 3195798 (2.0), from .14 7940042 (5.0), from .15 4793090
  (3.0); `values received from another data center (the replica the forwarder): 4.1; from its own data center (the
  replica a target): 8.1` (both at least 1.0, sum 12.2, inside 12 to 14); `== log lines about refused mutations since
  the writes started: 12`.
* The checks: per coordinator (`dse-node-1`, `-2`, `-3`) outcomes `{'WriteFailure': 4}` and the slowest answer 65.6, 77.6
  and 65.0 ms (before the 2000 ms timeout); rows deleted (read at `ALL` through `dse-node-3`) 0; all PASS.
* The 12 `WRITE` lines: all 12 have outcome `WriteFailure` (CQL error code 1500), `failures` 1, the failing endpoint
  always `/192.168.57.16`, consistency `ALL`, received responses 1 to 4. The ids are 1300411200 to 1300411211, four per
  coordinator. No `WriteTimeout`.

So behind HCD 2.0 forwarders (every forwarder of `dc2` upgraded, `dse-node-6` the refusing replica on HCD 2.0), a DSE
coordinator at `ALL` answers `WriteFailure` at once, as in the comparison of section 1 (12 `WriteFailure`, slowest 134.9
ms in the second run, 184.4 ms in the first): HCD 2.0's failure answer reaches the DSE coordinator. The writes
`dse-node-6` refused as the forwarder never reached `dse-node-4` and `-5`: the DSE coordinators hint them and keep those
hints (this cluster is not upgraded further). *(Corrected at review, 2026-10-16: the hints are Q58's expectation, not
observed: no hint count was captured. Observed, from the replica's file: all 12 writes went through HCD 2.0 forwarders
that read DSE's padded `FWD_TO` as the fix of 2026-10-15 does (a refusing node answers only when it has read DSE's
request for a failure answer, `CAL_BAC`, after the padded list); in 8 the refusing replica was a target, the values
reaching `dse-node-6` from the forwarders `.14` (5) and `.15` (3), so the forwarder also passed `CAL_BAC` on; in the
other 4 `dse-node-6` was the forwarder and refused before forwarding, the values coming straight from `.12` and `.13` (2
each); `.11` sent no value, 38695 bytes.)*

Canaries after step 4 (`cr`, mark `q58-none-fwd`), all `failed=0`, all failure and wrong counters 0, `RESULT: GREEN`:
local-quorum writes 2671, cas_writes 668; quorum writes 1440, cas_writes 359; each-quorum writes 1464, cas_writes 367.

### Step 6: the canaries stopped, totals since section 1

| Canary | Totals |
|---|---|
| local-quorum | writes 30754, reads 30754, write_failures 0, read_failures 0, wrong_reads 0, coordinator_unavailable 3, cas_writes 7588, serial_reads 7688, cas_failures 0, cas_wrong 0; `RESULT: RED: coordinator dse-node-4.lab was unavailable 1 time(s); coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)` |
| quorum | writes 16718, reads 16718, write_failures 0, read_failures 0, wrong_reads 0, coordinator_unavailable 3, cas_writes 4125, serial_reads 4177, cas_failures 0, cas_wrong 0; same `RESULT: RED` text |
| each-quorum | writes 16742, reads 16742, write_failures 0, read_failures 0, wrong_reads 0, coordinator_unavailable 3, cas_writes 4136, serial_reads 4186, cas_failures 0, cas_wrong 0; same `RESULT: RED` text |

`RED` only with `coordinator … was unavailable` for `dse-node-4`, `-5` and `-6` (the planned restarts), no wrong read, no
wrong CAS result: as expected. No request failed outside the planned restarts, so no kernel log was saved.

## 3. A new cluster with internode TLS `all`, the data set, the preflight

New terminal setting `T=all` (`settings: internode_encryption all, internode_compression dc, enable_legacy_ssl_storage_port
true, small maximum mutation size on no node`; `lab 174b2c9`). `D=all-3-fresh`, capture tags `q58-all-preflight` and
`q58-all-tls-dse`. Files: `captures/q58-6926/all-3-fresh/`.

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 10:38:37 | `Lab destroyed.` (section 2's cluster); `MEMORY OK` (available 21329 MB, minimum 17408); `containers: 0`; e2e: `recap: 7 host line(s), failed=0, unreachable=0`; `SUCCESS — DSE 6.9.26 deployed.` count `1`; `topology two-dc` count `1`; `Internode encryption: all; enable_legacy_ssl_storage_port: true`. As expected. |
| 2 | 2026-10-16 10:59:54 | See below. As expected. |
| 3 | 2026-10-16 11:00:28 (dataset), 11:01:39 (Paxos schema), 11:02:20 (m1-prepare), 11:03:51 (verify) | Four recaps `failed=0` (7, 8, 6, 7 host lines); both Paxos keyspaces `PASS` with NetworkTopologyStrategy `dc1: 3`, `dc2: 3` and `RESULT: 2 passed, 0 failure(s), 0 known issue(s)`; the 24 count lines as in section 1 (`types_all` 300, `wide` and `wide_by_v` 5000, `ttl_tomb` 147, `lwt`, `batched_a`, `batched_b`, `counters` 100, each three times with the same number). As expected. |
| 4 | 2026-10-16 11:04:55 (repair), 11:06:02 (preflight) | See below. As expected. |
| 5 | 2026-10-16 11:07:42 | See below. As expected. |

**Step 2.** Six lines `6 UN; DN: ` with nothing after `DN:`; six `oom` lines with 0 kills; `MEMORY OK` (available 8317 MB,
minimum 2048), `containers: 0`. Node 1's `server_encryption_options` (passwords filtered out): `enable_legacy_ssl_storage_port:
true`, `internode_encryption: all`, `keystore` and `truststore` the two `.p12` files (`node-keystore.p12`,
`node-truststore.p12`, type `PKCS12`), `require_client_auth: true`, `require_endpoint_verification: true`. Two `LISTEN`
lines: `192.168.57.11:7001` and `192.168.57.11:7000`. Six lines `node N: ` with nothing after the colon (no maximum
mutation size).

**Step 4, the full repair** (both runs per node: `repair`, `system_distributed`; playbook recap `failed=0`, 6 host lines):

| Node | repair | system_distributed |
|---|---|---|
| dse-node-1 (dc1) | 0:00:04.344946 | 0:00:03.417527 |
| dse-node-2 (dc1) | 0:00:03.520012 | 0:00:03.265014 |
| dse-node-3 (dc1) | 0:00:03.972916 | 0:00:03.019695 |
| dse-node-4 (dc2) | 0:00:03.219664 | 0:00:03.068220 |
| dse-node-5 (dc2) | 0:00:03.833541 | 0:00:03.624981 |
| dse-node-6 (dc2) | 0:00:04.253253 | 0:00:02.867324 |

**Step 4, the preflight** (recap `failed=0`, 7 host lines). Six node lines, each `exit=0`:

| Node | Result |
|---|---|
| dse-node-1 (dc1/rack1) | `Result: READY (0 blocking, 3 warnings, 4 notes)` |
| dse-node-2 (dc1/rack1) | `Result: READY (0 blocking, 4 warnings, 4 notes)` |
| dse-node-3 (dc1/rack2) | `Result: READY (0 blocking, 3 warnings, 4 notes)` |
| dse-node-4 (dc2/rack1) | `Result: READY (0 blocking, 3 warnings, 4 notes)` |
| dse-node-5 (dc2/rack1) | `Result: READY (0 blocking, 3 warnings, 4 notes)` |
| dse-node-6 (dc2/rack2) | `Result: READY (0 blocking, 3 warnings, 4 notes)` |

Aggregate: `Reports read: 6, in 2 data centers`; `Result: READY`. `nodes with INTERNODE_TLS: 6`. The findings in the six
reports: `AUTH_CONFIG_CHANGE`, `INTERNODE_TLS` and `PROXY_GRANT` on all six (the warnings), `SSTABLE_WITHOUT_TOC` on one
node (`dse-node-2`, the 4th warning there: "possible" in the questionnaire), and the four notes `VIEWS_HANDLED`,
`AUTH_REPLICA`, `SSTABLES_ONLY`, `LIVE_COMMAND_UNKNOWN` on all six. No other warning. The first `INTERNODE_TLS` lines of node
1 (as printed): "DSE's cassandra.yaml sets internode_encryption: all (server_encryption_options) on DSE 6.9.26, with
enable_legacy_ssl_storage_port: true, as required (runbook section 1); internode TLS between DSE and HCD 2.0 is validated
in one data center only, on DSE 6.9.26 (all, rack and dc with one upgraded node, rack with two) and DSE 6.8.65 (all, one
upgraded node); runbook section 0 lists what is not validated", and the action line "Section 3b, step 3 (internode TLS):
carry the keys of server_encryption_options HCD 2.0 accepts and ssl_storage_port, leave legacy_ssl_storage_port_enabled
false (see INTERNODE_TLS)". The finding still says "validated in one data center only" (A57 follow-up 4, a later build).
Six `oom` lines, 0 kills each.

**Step 5, the TLS evidence, every node on DSE** (recap `failed=0`, 6 host lines). Every line reads
`internode_encryption all, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN`:

| Node | connected to (port 7000) |
|---|---|
| dse-node-1 | .12 .13 .14 .15 .16 |
| dse-node-2 | .11 .13 .14 .15 .16 |
| dse-node-3 | .11 .12 .14 .15 .16 |
| dse-node-4 | .11 .12 .13 .15 .16 |
| dse-node-5 | .11 .12 .13 .14 .16 |
| dse-node-6 | .11 .12 .13 .14 .15 |

(each `192.168.57.<n>`; the evidence files are `captures/q58-all-tls-dse/tls-dse-node-N.lab.txt`, committed under
`captures/q58-6926/all-3-fresh/lab/`.)

## 4. The canaries; `dc2` upgraded under TLS `all`

`T=all`, `D=all-4-dc2`, capture tags `q58-all` and `q58-all-tls-dc2`. Files: `captures/q58-6926/all-4-dc2/`.

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 11:09:51 | `MEMORY OK` (available 8008 MB, minimum 2048); `containers: 0`. As expected. |
| 2 | 2026-10-16 11:09:51 | Three canary starts `failed=0`: `consistency LOCAL_QUORUM, table lab.canary, keys 500`; `consistency QUORUM, table paxos_serial.canary, keys 500`; `consistency EACH_QUORUM, table paxos_serial.canary, keys 500`; conditional updates at `LOCAL_SERIAL`, `SERIAL`, `SERIAL`; three `RESULT: GREEN`. After 120 s the three `cr` lines, `failed=0`, all failure and wrong counters 0, `RESULT: GREEN` (local-quorum writes 2496, cas_writes 526; quorum writes 1516, cas_writes 329; each-quorum writes 1619, cas_writes 354). As expected. |
| 3 | 2026-10-16 11:15:33 (end 11:30:44) | `recap: 7 host line(s), failed=0, unreachable=0`; `Upgraded 3 node(s): ['dse-node-5.lab', 'dse-node-6.lab', 'dse-node-4.lab']`; four `RESULT: GREEN` (`canary-preflight.txt` and after `dse-node-5`, `-6`, `-4`). As expected. |
| 4 | 2026-10-16 11:33:15 | See below. As expected. |
| 5 | 2026-10-16 11:33:41 | `recap: 1 host line(s), failed=0, unreachable=0`; `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`. As expected. |
| 6 | 2026-10-16 11:34:10 | Canary lines below; six `oom` lines, 0 kills each. As expected. |

**Step 4, the TLS evidence with `dc2` upgraded** (recap `failed=0`, 6 host lines). Three DSE lines, each `internode_encryption
all, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN`:

| Node | connected to |
|---|---|
| dse-node-1 | .12:7000 .13:7000 .14:7001 .15:7001 .16:7000 .16:7001 |
| dse-node-2 | .11:7000 .13:7000 .14:7000 .14:7001 .15:7001 .16:7000 .16:7001 |
| dse-node-3 | .11:7000 .12:7000 .14:7001 .15:7000 .15:7001 .16:7000 .16:7001 |

(each `192.168.57.<n>`; the DSE nodes reach the upgraded nodes on 7001, DSE's legacy TLS port; the lists include
connections to ports 7000 and 7001 of the same node in some cases. *(Corrected at review, 2026-10-16: the DSE nodes also
reach the upgraded nodes on `storage_port`: `.11` to `.16:7000`, `.12` to `.14:7000` and `.16:7000`, `.13` to `.15:7000`
and `.16:7000` here, and in section 5 also `.11` to `.12:7000` (6 distinct pairs); all encrypted, as section 7
step 5 shows: the 30 `LEGACY_MESSAGES` lines of the six nodes are `encrypted`, 9 of them on `storage_port`
(`->/<ip>:7000-`) and 21 on `ssl_storage_port` (`->/<ip>:7000(/<ip>:7001)-`).)*) Three `cc5` lines, each
`internode_encryption all, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO
line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to <list>`:

| Node | to |
|---|---|
| dse-node-4 | .11:7000 .12:7000 .13:7000 .15:7000 .16:7000 |
| dse-node-5 | .11:7000 .12:7000 .13:7000 .14:7000 .16:7000 |
| dse-node-6 | .11:7000 .12:7000 .13:7000 .14:7000 .15:7000 |

**Step 6, the canaries since step 2** (mark `q58-all-dc1`), all `failed=0`, `write_failures=0`, `read_failures=0`,
`wrong_reads=0`, `cas_failures=0`, `cas_wrong=0`, `coordinator_unavailable=3`, `RESULT: RED: coordinator dse-node-4.lab
was unavailable 1 time(s); coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable
1 time(s)` (the planned restarts): local-quorum writes 16588, cas_writes 4145; quorum writes 8778, cas_writes 2192;
each-quorum writes 8671, cas_writes 2169. As expected. No request failed outside the planned restarts, so no kernel log
was saved.

## 5. `dc1` partly upgraded under TLS `all`: the second data center's upgrade

`T=all`, `D=all-5-dc1`, capture tags `q58-all` and `q58-all-tls-dc1`. Files: `captures/q58-6926/all-5-dc1/`.

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 11:36:11 | `MEMORY OK` (available 7523 MB, minimum 2048); `containers: 0`. As expected. |
| 2 | 2026-10-16 11:36:11 (end 11:45:17) | `recap: 7 host line(s), failed=0, unreachable=0`; `Upgraded 2 node(s): ['dse-node-2.lab', 'dse-node-3.lab']`; three `RESULT: GREEN` (`canary-preflight.txt`, after `dse-node-2`, after `dse-node-3`). As expected. |
| 3 | 2026-10-16 11:49:05 | See below. As expected. |
| 4 | 2026-10-16 11:49:23 | `recap: 1 host line(s), failed=0, unreachable=0`; `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`. As expected. |
| 5 | 2026-10-16 11:49:53 | Canary lines below; six `oom` lines, 0 kills each. As expected. |

**Step 3, the TLS evidence with `dc1` partly upgraded** (recap `failed=0`, 6 host lines). One DSE line:
`dse-node-1.lab (dse 6.9.26): internode_encryption all, enable_legacy_ssl_storage_port true, listening on [7000, 7001],
sees 6 node(s) UN, connected to` .12:7000 .12:7001 .13:7001 .14:7001 .15:7001 .16:7000 .16:7001 (each
`192.168.57.<n>`). Five `cc5` lines, each `internode_encryption all, legacy_ssl_storage_port_enabled false, listening on
[7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 on 7001 and to <list>`:

| Node | to |
|---|---|
| dse-node-2 | .11:7000 .13:7000 .14:7000 .15:7000 .16:7000 |
| dse-node-3 | .11:7000 .12:7000 .14:7000 .15:7000 .16:7000 |
| dse-node-4 | .11:7000 .12:7000 .13:7000 .15:7000 .16:7000 |
| dse-node-5 | .11:7000 .12:7000 .13:7000 .14:7000 .16:7000 |
| dse-node-6 | .11:7000 .12:7000 .13:7000 .14:7000 .15:7000 |

`connected from` is `192.168.57.11` alone for every one of nodes 2 to 6, as expected: the only DSE node left is
`dse-node-1`, and its pair with `dse-node-2` (same data center, same rack) is encrypted too.

**Step 5, the canaries since section 4** (mark `q58-all-last`), all `failed=0`, `write_failures=0`, `read_failures=0`,
`wrong_reads=0`, `cas_failures=0`, `cas_wrong=0`, `coordinator_unavailable=2`, `RESULT: RED: coordinator dse-node-2.lab
was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 1 time(s)` (the planned restarts): local-quorum
writes 12628, cas_writes 3155; quorum writes 6723, cas_writes 1681; each-quorum writes 6678, cas_writes 1669. As
expected. No request failed outside the planned restarts, so no kernel log was saved.

## 6. The last node: `dse-node-1`, with DSE's legacy TLS port on

`T=all`, `D=all-6-last`, capture tags `q58-all` and `q58-all-tls-last`. Files: `captures/q58-6926/all-6-last/`.

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 11:51:36 | `MEMORY OK` (available 7711 MB, minimum 2048); `containers: 0`. As expected. |
| 2 | 2026-10-16 11:51:36 (end 11:55:38) | `recap: 7 host line(s), failed=0, unreachable=0`; `Upgraded 1 node(s): ['dse-node-1.lab']`; two `RESULT: GREEN` (`canary-preflight.txt`, after `dse-node-1`). As expected. |
| 3 | 2026-10-16 12:00:25 | See below. As expected. |
| 4 | 2026-10-16 12:00:40 | `recap: 1 host line(s), failed=0, unreachable=0`; `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`. As expected. |
| 5 | 2026-10-16 12:01:11 | Canary lines below; six `oom` lines, 0 kills each. As expected. |

**Step 3, the TLS evidence with every node upgraded** (recap `failed=0`, 6 host lines). Six `cc5` lines, each
`internode_encryption all, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line
present (expected), connected from  on 7001` (nothing listed after `from`: no DSE node is left) `and to <list>`:

| Node | to (port 7000) |
|---|---|
| dse-node-1 | .12 .13 .14 .15 .16 |
| dse-node-2 | .11 .13 .14 .15 .16 |
| dse-node-3 | .11 .12 .14 .15 .16 |
| dse-node-4 | .11 .12 .13 .15 .16 |
| dse-node-5 | .11 .12 .13 .14 .16 |
| dse-node-6 | .11 .12 .13 .14 .15 |

(each `192.168.57.<n>`.)

**Step 5, the canaries since section 5** (mark `q58-all-drop`), all `failed=0`, `write_failures=0`, `read_failures=0`,
`wrong_reads=0`, `cas_failures=0`, `cas_wrong=0`, `coordinator_unavailable=1`, `RESULT: RED: coordinator dse-node-1.lab
was unavailable 1 time(s)` (the planned restart): local-quorum writes 9140, cas_writes 2285; quorum writes 4893,
cas_writes 1224; each-quorum writes 4858, cas_writes 1215. As expected. No request failed outside the planned restart, so
no kernel log was saved.

## 7. The flag drop and F3 under TLS `all`; the connection lines of every node

`T=all`, `D=all-7-drop`, capture tags `q58-all` and `q58-all-tls-none`. Files: `captures/q58-6926/all-7-drop/` (the copied
logs stay in the lab's `captures/q58-all-logs/`, not committed).

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 12:02:48 | `MEMORY OK` (available 7135 MB, minimum 2048); `containers: 0`. As expected. |
| 2 | 2026-10-16 12:02:48 (end 12:18:06) | `recap: 8 host line(s), failed=0, unreachable=0`; six repair lines; eight `RESULT: GREEN` (`canary-dc-preflight.txt`, one after each node, `canary-final.txt`). As expected. |
| 3 | 2026-10-16 12:21:30 | See below. As expected. |
| 4 | 2026-10-16 12:21:49 | See below. As expected. |
| 5 | 2026-10-16 12:24:29 | See below. As expected. |

**Step 2, the repair durations per node** (12 repair commands, one per keyspace, then `system_distributed`; each pair of
repairs ended with `Repair completed successfully` twice):

| Node | 12 commands completed in | system_distributed in |
|---|---|---|
| dse-node-1 (dc1) | 0:00:05.597306 | 0:00:02.619663 |
| dse-node-2 (dc1) | 0:00:05.424706 | 0:00:03.208130 |
| dse-node-3 (dc1) | 0:00:05.185966 | 0:00:03.920523 |
| dse-node-4 (dc2) | 0:00:10.015573 | 0:00:05.165817 |
| dse-node-5 (dc2) | 0:00:05.484039 | 0:00:04.616331 |
| dse-node-6 (dc2) | 0:00:04.619063 | 0:00:04.609978 |

**Step 3, the TLS evidence after the flag drop** (recap `failed=0`, 6 host lines). Six lines of the form `dse-node-N.lab
(cc5): internode_encryption all, legacy_ssl_storage_port_enabled false, listening on [7000], sees 6 node(s) UN, INFO line
absent (not expected)`, for N = 1 to 6: listening on `[7000]` only on every node (no `[7000, 7001]`). Six outbound lines
(since each node's last start), `0 unencrypted` and `plain to: none` on every node:

| Node | outbound encrypted | to itself (not counted) encrypted |
|---|---|---|
| dse-node-1 | 34 | 2 |
| dse-node-2 | 30 | 1 |
| dse-node-3 | 26 | 1 |
| dse-node-4 | 21 | 2 |
| dse-node-5 | 18 | 1 |
| dse-node-6 | 15 | 1 |

<a> and <s> are above 0 on every node, so with `all` the connection of a node to itself is encrypted too, as the
questionnaire expects.

**Step 4, the final counts, the canaries, the views.** `verify.yml`: recap `failed=0`, 7 host lines. The three canaries
stopped (recaps `failed=0`), totals since section 4, all with `write_failures=0`, `read_failures=0`, `wrong_reads=0`,
`cas_failures=0`, `cas_wrong=0`, `coordinator_unavailable=12`, `RESULT: RED:` with only `coordinator dse-node-1.lab` to
`dse-node-6.lab was unavailable 2 time(s)` (each node was restarted twice on purpose: the upgrade and the flag drop):

| Canary | writes | reads | cas_writes | serial_reads |
|---|---|---|---|---|
| local-quorum | 57657 | 57657 | 14313 | 14412 |
| quorum | 31060 | 31060 | 7712 | 7764 |
| each-quorum | 30988 | 30988 | 7698 | 7746 |

Views: six lines `node N (cc5): 6 UN; DN: ` with nothing after `DN:`. Six `oom` lines, 0 kills each. No request failed
outside the planned restarts, so no kernel log was saved.

**Step 5, the connection lines of every node.** Each node listed only `system.log` (no rotated file, so no line `NOT A ZIP`).
Six summary lines (`unencrypted 0` everywhere, no `NOT READ`):

| Node | connection lines | inbound | outbound | inbound streaming | unencrypted | LEGACY_MESSAGES |
|---|---|---|---|---|---|---|
| 1 | 135 | 57 | 55 | 23 | 0 | 0 |
| 2 | 143 | 58 | 61 | 24 | 0 | 4 |
| 3 | 157 | 60 | 58 | 39 | 0 | 2 |
| 4 | 146 | 62 | 62 | 22 | 0 | 6 |
| 5 | 183 | 62 | 73 | 48 | 0 | 10 |
| 6 | 159 | 60 | 68 | 31 | 0 | 8 |

<m> is `0` for node 1 (no DSE node was left when it started HCD 2.0) and above 0 for nodes 2 to 6, as expected. Every
connection line of every node is encrypted, the node's connection to itself and the streaming ones of the repairs
included. The kinds seen at version 11 (the pre-4.0 dialect with DSE, `LEGACY_MESSAGES`), per node, all `encrypted`
*(Corrected at review, 2026-10-16: only the inbound lines from DSE senders are `LEGACY_MESSAGES`, 30 in all; the other
version-11 lines are HCD 2.0 nodes talking at 11 to a peer whose DSE release they still held, for example node 1's
inbound `/192.168.57.12:7000(…)->/192.168.57.11:7000-URGENT_MESSAGES-… version = 11` at 11:54:09, after its own upgrade,
which is why node 1 has version-11 lines and `LEGACY_MESSAGES 0`)*:

| Node | version 11 kinds |
|---|---|
| 1 | inbound across LZ4 2; inbound within CRC 2; outbound within CRC 1 |
| 2 | inbound across LZ4 2; inbound within CRC 1; inbound within UNPROTECTED 4; outbound within CRC 8 |
| 3 | inbound across LZ4 2; inbound within CRC 2; inbound within UNPROTECTED 2; outbound within CRC 6 |
| 4 | inbound across LZ4 6; inbound within CRC 3; outbound across LZ4 10 |
| 5 | inbound across LZ4 6; inbound within UNPROTECTED 4; outbound across LZ4 13; outbound within CRC 8 |
| 6 | inbound across LZ4 6; inbound within CRC 1; inbound within UNPROTECTED 2; outbound across LZ4 12; outbound within CRC 5 |

All other kinds are version 110 (HCD 2.0 to HCD 2.0): `across` with LZ4 framing, `within` and `self` with CRC framing,
`streaming` with UNPROTECTED framing (the per-node files are `05-summary-nN.txt` and `conn-nN.txt`).

## End

**The last cluster, left as it is:** the cluster of section 7 (`T=all`, internode encryption `all`, compression `dc`): six
nodes `dse-node-1` to `dse-node-6` in two data centers, every node on HCD 2.0 (`d603c5fca24`) with
`internode_compatibility_mode: NONE`, the flag dropped, the repairs of the flag drop done, and the three canaries stopped
(totals above). The seven VMs run. The earlier clusters (the first run of sections 1 and 2, and the cluster of the
second run of sections 1 and 2) were destroyed by section 3's step 1; their committed records are
`none-1-hs-run1`, `none-2-fail-run1`, `none-1-hs` and `none-2-fail`.

**End check.** Completeness in the header: sections 0 to 7 answered (sections 1 and 2 twice), 0 UNANSWERED. The search of
this file for `{`, `}`, `;` at line ends, `public `, `private `, `return `, `import ` and `new ` found hits only in pasted
outputs and in my own prose where the words are ordinary English (for example "new cluster", "new session", "returned");
no code is pasted. No `.pcap`, no log archive and no password is committed: the packet captures stay in the lab's
`captures/q58-none-hs-run1/` and `captures/q58-none-hs/`, the copied logs in `captures/q58-all-logs/`.

## Post-review

Read only: no playbook was run and the running cluster was not touched. `D=post-review`, files in
`captures/q58-6926/post-review/`. The pull gave `cae05e8827`; `lab 174b2c9`; the branch line without `[ahead N]`.

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 13:42:19 | Two sha256 lines and `tcpdump version 4.99.6`. As expected. |
| 2 | 2026-10-16 13:42:24 | Two files, each with 4 `== socket` blocks, every block with packet lines (13 to 24 per socket). As expected. |
| 3 | 2026-10-16 13:42:39 | Payload dumps of the first twelve packets with data of run 1's `.11:36177` (104 lines) and run 2's `.16:40583` (94 lines). Recorded below, no check. |

**sha256 of the capture on `dse-node-5`:**

| Run | File | sha256 |
|---|---|---|
| 1 | `captures/q58-none-hs-run1/q58-none-hs-dse-node-5.lab.pcap` | `e7740a1e51f0d714a7bd695cc45bd5f8cc43218eea89478b58e5bd6fa4d01044` (equal to the table of run 1) |
| 2 | `captures/q58-none-hs/q58-none-hs-dse-node-5.lab.pcap` | `d20bf6b2813115e1c64ce2430b4a7b70432a06a8b25f8328fc377200de4ac16e` (equal to the table of run 2) |

**Time zone.** `tcpdump -tttt` prints the host's local time, CEST (UTC+2); the tables give that time and the UTC time
beside it. Both captures are inside their step 7 upgrade window of `dse-node-5` (run 1: upgrade 08:02:50 to 08:08:12 UTC;
run 2: 10:07:33 to 10:13:18 UTC).

### The 8 sockets, each from its SYN to its close (all `-> 192.168.57.15:7000`)

"DSE" is the node that opened the connection. Payload lengths are the TCP payload bytes of each packet with data, in
order.

| Run | Socket | SYN (capture time / UTC) | `.15` answered SYN-ACK | DSE -> `.15` payload lengths, in order | `.15` -> DSE payload lengths | DSE sent after `.15`'s 4-byte answer? | First FIN | Other FIN / RST | SYN to first FIN | SYN to last packet |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | `.11:36177` | 10:05:01.987700 / 08:05:01.987700 | yes, after 0.079 ms | 8, 35, 495, 499, 161 | 4 | yes: 35, 495, 499, 161 bytes | `.15`, 10:05:07.046924 | DSE FIN 10:05:07.048112; no RST | 5.059 s | 5.060 s |
| 1 | `.13:34881` | 10:05:02.988101 / 08:05:02.988101 | yes, after 0.042 ms | 8, 35, 516, 161, 161, 161 | 4 | yes: 35, 516, 161, 161, 161 bytes | `.15`, 10:05:07.047113 | DSE FIN 10:05:07.047714; no RST | 4.059 s | 4.060 s |
| 1 | `.16:43079` | 10:05:04.450569 / 08:05:04.450569 | yes, after 0.112 ms | 8, 35, 143, 143, 143 | 4 | yes: 35, 143, 143, 143 bytes | `.15`, 10:05:07.047323 | DSE FIN 10:05:07.047810; no RST | 2.597 s | 2.597 s |
| 1 | `.14:34649` | 10:05:05.670098 / 08:05:05.670098 | yes, after 0.095 ms | 8, 35, 143 | 4 | yes: 35, 143 bytes | `.15`, 10:05:07.047240 | DSE FIN 10:05:07.047713; no RST | 1.377 s | 1.378 s |
| 2 | `.16:40583` | 12:09:53.071976 / 10:09:53.071976 | yes, after 0.068 ms | 8, 35, 937, 143 | 4 | yes: 35, 937, 143 bytes | `.15`, 12:09:58.512899 | DSE FIN 12:09:58.513253; no RST | 5.441 s | 5.441 s |
| 2 | `.11:43877` | 12:09:53.071977 / 10:09:53.071977 | yes, after 0.101 ms | 8, 35, 648, 103, 487, 161, 104, 161 | 4 | yes: 35, 648, 103, 487, 161, 104, 161 bytes | `.15`, 12:09:58.512491 | DSE FIN 12:09:58.513076; no RST | 5.441 s | 5.441 s |
| 2 | `.12:39551` | 12:09:54.073532 / 10:09:54.073532 | yes, after 0.053 ms | 8, 35, 524 | 4 | yes: 35, 524 bytes | `.15`, 12:09:58.512777 | DSE FIN 12:09:58.513606; no RST | 4.439 s | 4.440 s |
| 2 | `.13:45615` | 12:09:57.248436 / 10:09:57.248436 | yes, after 0.114 ms | 8, 35, 161 | 4 | yes: 35, 161 bytes | `.15`, 12:09:58.512845 | DSE FIN 12:09:58.515204; no RST | 1.264 s | 1.267 s |

What the table shows, facts only:

1. All 8 sockets completed the TCP handshake, DSE's 8-byte first message was acknowledged at once and answered by `.15`
   with 4 bytes, 0.15 to 1.5 ms after the 8 bytes (run 1: 1.5, 0.6, 0.2 and 0.8 ms; run 2: 0.9, 0.5, 0.15 and 1.5 ms).
2. In all 8, DSE sent more data after `.15`'s 4-byte answer: first a 35-byte packet right after the answer (0.2 to 0.6 ms later in the sockets I read), then larger packets. `.15` sent no data after its 4 bytes; it only acknowledged.
3. No socket has an RST. In all 8, `.15` sent the first FIN, and the DSE node answered with its own FIN 0.3 to 2.4
   ms later; `.15` acknowledged it last. The four first FINs of a run came within 0.4 ms of each other (run 1: 10:05:07.0469
   to 10:05:07.0473; run 2: 12:09:58.5125 to 12:09:58.5129), whatever the age of the socket (1.3 s to 5.4 s).
4. The packet times at the end are inside the step 7 upgrade window of `dse-node-5` in each run (see the time zone note);
   I did not read `dse-node-5`'s log to say what `.15` was doing at those instants.

### The payload of each run's first socket (hex dumps, step 3)

Only the starts are given; the full dumps are `03-run1-payload.txt` and `03-run2-payload.txt`.

| Run, socket | Packet, direction, length | First bytes of the payload (hex) | Reading |
|---|---|---|---|
| 1, `.11:36177` | 1st, DSE -> `.15`, 8 | `ca55 2dfa 0600 ff04` | the magic `ca552dfa`, then DSE's first-message word `0x0600ff04` (version 255, range 0..6, compression bit set) |
| 1 | 2nd, `.15` -> DSE, 4 | `0000 0600` | `.15`'s answer |
| 1 | 3rd, DSE -> `.15`, 35 | `0000 0600 04c0 a839 0b02 000e` then the ASCII `BASE_TIMESTAMP` | DSE's next message: the address `192.168.57.11` (`c0a8390b`) and the text `BASE_TIMESTAMP` |
| 1 | 4th, DSE -> `.15`, 495 | `4c5a 3442 6c6f 636b` ("LZ4Block") ... | the first LZ4 block, with JSON text (cluster name `dse-lab`, version `6.9.26`) in it |
| 2, `.16:40583` | 1st, DSE -> `.15`, 8 | `ca55 2dfa 0600 ff00` | the magic, then DSE's word `0x0600ff00` (compression bit clear) |
| 2 | 2nd, `.15` -> DSE, 4 | `0000 0600` | `.15`'s answer |
| 2 | 3rd, DSE -> `.15`, 35 | `0000 0600 04c0 a839 1002 000e` then the ASCII `BASE_TIMESTAMP` | the same shape; the address is `192.168.57.16` (`c0a83910`) |
| 2 | 4th, DSE -> `.15`, 937 | `0000 03a5 0501 0100 0000 0000` ... | no `LZ4Block` text in the first bytes (this socket is within `dc2`, where the compression bit of the first word is clear) |
