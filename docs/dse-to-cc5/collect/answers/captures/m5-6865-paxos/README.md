# M5 on DSE 6.8.65: Paxos state at the rollback (2026-10-03)

Build: HCD 2.0 from `dse-to-cc5-integration` at 6c0d06ea72 (clean `ant artifacts`, JDK 17), bin tarball
sha256 2451285aad7083f0fe78449982e68ed33a8634a0b41381dc0d3300e30291d832. Times are UTC (VM clocks).

Copied here from the lab (`captures/m5-6865-paxos/`, not tracked there): this README, the Paxos experiments
(`m5a-*`, `m5b-c-*`, `m5-mitigation-during-hold.txt`, `m5-after-rollback-risk-tests.txt`,
`injected-ballots-ids-20-22.txt`), `system-paxos-{before,after}-rollback.txt`, `node3-paxos-sstables-during-hold.txt`,
`rollback-node.txt` (the lab's `rollback-node.log`) and `after-rollback/{log-scan,lwt}-after-rollback.txt`. The
other files named below stay in the lab.

## Reset (reset/)
cc5 removed by hand on the three DSE VMs, `dse-uninstall.yml -e purge_data=true --limit dse`,
`site.yml --limit dse:tools` (DSE_VERSION=6.8.65), `dataset.yml` (100 LWT rows in lab.lwt), then on DSE:
keyspaces bbtest (table t, RF 3) and m5 (table px (id int PRIMARY KEY, v int, note text), RF 3; cf_id
0f59f853-bf41-11f1-9b7d-b57cc343566d), `m1-prepare.yml` (compression all), `verify.yml -e lab_count_consistency=ALL`.

## Step 3: node 3 upgraded under the canary
`canary-start.yml -e canary_reset=true`, `upgrade-cluster.yml` order [dse-node-3.lab], limit 1 (upgrade-cluster.log),
`m2-checks.yml` (m2-checks.txt: 275 passed; m2-checks-run1-stale-known.txt: the same run before the SAI KNOWN markers
were removed, its 2 failures are UNEXPECTED-PASS of the fixed DSE SAI issue), `m3-checks.yml` (30 passed),
`m3-hints.yml` (hints.txt; runs 1 and 2 failed only because the restarted DSE replica let the other replicas answer
its traced reads; the check now retries), lwt-on-dse-paxos-rows-step3.txt (CAS + SERIAL reads on lab.lwt, last written
by DSE LWTs, through every node), log-scan-step3.txt (0 errors on every node).

## How the Paxos states were made (direct writes to system.paxos as the superuser, cqlsh connected to that node)
A proposal "accepted but not committed" was produced by copying the `most_recent_commit` blob (and its version) of
an earlier real round of the same partition into `proposal`, with `proposal_ballot = in_progress_ballot` = a fresh
timeuuid newer than the partition's last commit; the node's version is kept (1024 on DSE, 12 on HCD 2.0). HCD 2.0
was restarted after its writes (it caches Paxos state in memory). Controls: on DSE, id 12 (P_old on node 3 alone),
SERIAL read through node 3 returned and committed 777; on HCD 2.0, id 20 (X on nodes 1 and 3), SERIAL read through
node 2 with node 1 down returned and committed 555. So both products complete such a proposal like a real one.

* ids 10, 11 (C, "proposal remembered again"): 777 committed, then 1000 committed; while node 3 still ran DSE,
  P_old = 777 accepted on node 3 only (ballots d7191240..., d7a302c1...), so it is in the pre-cc5 snapshot.
  While node 3 ran HCD 2.0, with node 1 down, a SERIAL read through node 2 completed 777 and a CAS committed 2000
  (m5b-c-hcd-era-node1-down.txt): node 1 missed both commits.
* ids 20, 21, 22 (B, "accepted value forgotten"): 555 then 666 committed with node 3 on HCD 2.0; then X = 555
  accepted on nodes 1 and 3 (a quorum) with one ballot each (injected-ballots-ids-20-22.txt), never committed.
* ids 100..109 (M5-a): ten chained CAS rounds through nodes 3, 1, 2, ... (m5a-lwt-all-coordinators.txt).

## Rollback (rollback-node.log, with -e lab_rollback_hold_file=...)
system-paxos-before-rollback.txt: every node's system.paxos with versions. During the hold (node 3 stopped,
system restored, DSE not started): node3-paxos-sstables-during-hold.txt (HCD 2.0's paxos sstables moved to the
quarantine, the restored DSE one), m5-mitigation-during-hold.txt (SERIAL reads of ids 22 and 11 through node 2).
After DSE started: system-paxos-after-rollback.txt (no version 12 row left), m5-after-rollback-risk-tests.txt
(the experiments), after-rollback/ (m3-checks: runs 1 and 2 failed the conditional batch through node 2 only, a client-timestamp vs ballot-timestamp race of the check itself, fixed in m3_checks.py, run 3 passed; LWTs, verify, canary report, log scan).

## Re-upgrade (reupgrade/)
upgrade-cluster.yml again for node 3, m3-checks (30 passed), LWTs through every node, log scan, verify at ALL;
canary stopped at the end (canary-report-final.txt: 56 530 writes and reads, 0 failures, 0 wrong reads, 13
coordinator-unavailable events, all during the deliberate stops).
