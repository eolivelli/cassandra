# M5b on DSE 6.8.65: rollback with `dsepreflight --paxos-rollback` (2026-10-04)

Build: HCD 2.0 from `dse-to-cc5-integration` at c47d5594b0 (detached worktree, `ant realclean`, then
`ant -Dno-checkstyle=true -Drat.skip=true artifacts`, JDK 17.0.19-tem); this is before the `--paxos-dir` fix of
umbrella 59cb7a8c3e (stage 12b 83b117465a). The bin tarball `build/dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz` has sha256
27aa0c34c17a2afad1d046b18a601a32ec4b8eded8be016267ab04f1f9b7939d. It is now
`ansible/artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`, and the previous one (6c0d06ea72, sha256 2451285a…d832) is
`.bak-20261004`. `lib/dse-db-5.0.7.0-SNAPSHOT.jar` has sha256 f8f054cb…cf10, the same on node 3 after the re-upgrade.
Lab playbooks: 6d9b552 (the hold of `rollback-node.yml` is from c4d7311). Times are UTC. The ansible outputs are kept
as `.txt` files (the repository ignores `*.log`).

Start: nodes 1 and 2 run DSE 6.8.65, node 3 runs HCD 2.0 6c0d06ea72 (from M5). Scratch keyspaces m5 (`px`) and bbtest
come from M5. m5.px has cf_id 0f59f853-bf41-11f1-9b7d-b57cc343566d and RF 3, and the cluster has one DC.

## Step 2: Paxos state on node 3 (HCD 2.0)
* `canary-start.yml -e canary_reset=true` (canary-start.txt): green.
* m5b-a-lwt-batches-all-coordinators.txt (scripts/m5b-traffic.sh):
  * 9 chained CAS rounds on m5.px ids 200..219, through nodes 1, 2, 3, 1, ...: 20/20 applied each time.
  * 30 LWTs that do not apply (ids 200..209, through every node), which leave empty proposals.
  * Two logged batches through each coordinator (m5.px 250..252 plus bbtest.t 9000..9002).
  * SERIAL reads of m5.px and QUORUM reads of bbtest.t are the same through every node.
* m5b-b-injected-open-rounds.txt (scripts/m5b-inject.sh, written directly into system.paxos as M5 did):
  * ids 240, 241 and 242 committed 555/X, then 666/Y.
  * 555/X was then accepted again with a fresh ballot and never committed: on nodes 1 and 3 for 240 (a quorum),
    on node 3 alone for 241, and on nodes 2 and 3 for 242 (a quorum).
  * HCD 2.0 on node 3 was then drained and restarted to reload its Paxos cache (m5b-b-hcd-restart.txt).
* system-paxos-before-rollback.txt: system.paxos of every node, with versions (1024 for DSE, 12 for HCD 2.0).

## Step 3: rollback of node 3 (runbook section 4)
* Step 0, before disablebinary: step0-batches-node3.txt, `SELECT id, toTimestamp(id), version FROM system.batches`
  through node 3 returned 0 rows.
* Steps 1 to 4 and the restore: `rollback-node.yml -e target=dse-node-3.lab
  -e lab_rollback_hold_file=/var/lib/cassandra/rollback/hold` (rollback-node.txt; started at the time in
  rollback-start-utc.txt).
  * Hints drain: "This node does not have any pending hints", 0 HCD 2.0 hints files left.
  * Drain succeeded, then the stop.
  * `restored 30 table directories from pre-cc5-20261003T163700Z`, quarantine
    `/var/lib/cassandra/cc5-written-quarantine/20261003T163700Z`.
  * The lab's hold comes after the restore, so the tool ran out of order (runbook step 5, `system` looks restored).
    This playbook version did not print the tool's arguments; lab aa9ed4d added that after this run and dfe3bf0
    corrected it (the empty quarantined table directory is passed, never `--not-restored`). Neither has been run on
    the lab yet.
* During the hold, node3-paxos-dirs-during-hold.txt shows:
  * the restored bb-5 sstable;
  * two pre-cc5 snapshots (one from each M5 upgrade);
  * HCD 2.0's bb-9 sstable in `<quarantine>/system/paxos-b7b7f0c2fd0a34108c053ef614bb7c2d`.
* Step 5 ran `dsepreflight --paxos-rollback` from the new tarball, unpacked at /tmp/hcd-c47 on node 3 and run as root
  with the system JDK 17 (scripts/runtool.sh). Each run is in `paxos-tool/<run>/` (report.txt, stderr.txt, exit.txt,
  the json and the two cql files):
  * run1-verbatim: the runbook's command line, exit 2: `several pre-cc5-<timestamp> snapshots ...; pass --snapshot
    <tag>`.
  * run2-snapshot: `--snapshot pre-cc5-20261003T163700Z`, exit 1, NEEDS_ATTENTION: `system looks already restored ...
    pass --paxos-dir with each directory they were moved to (such as <quarantine>/system/paxos-<id>)`.
  * run3-paxos-dir: plus `--paxos-dir <quarantine>/system/paxos-b7b7f0c2fd0a34108c053ef614bb7c2d`, exit 0,
    READS_LISTED.
    * 94 partitions, all from HCD 2.0's sstable (179 rows, 94 open): bbtest.t 3, lab.lwt 50, m5.px 41.
    * 91 of them are empty proposals (serial reads and LWTs that did not apply).
    * 240, 241 and 242 are listed as non-empty proposals.
    * The snapshot and the restored sstable have 137 rows and 0 open.
    * 94 reads at SERIAL, and none at LOCAL_SERIAL.
* Step 6: step6-reads-through-node2.txt and step6-serial-cqlsh-output.txt. `cqlsh 192.168.57.12 -f paxos-reads.cql`
  (DSE node 2) had rc 0 and 0 errors; 94 statements returned 81 rows and 13 empty results (partitions without a row).
  The LOCAL_SERIAL file has no reads. Afterwards nodes 1 and 2 hold no open round for 240..242.
  step6-values-240-242.txt: 240 = 555/X and 242 = 555/X (the quorum-accepted rounds were completed), 241 = 666/Y (the
  round only node 3 held is gone).
* Hold released at 17:02:04 (hold-released-utc.txt); DSE started and the playbook exited with rc 0.
* After the rollback:
  * lwt-after-rollback.txt: SERIAL reads of the 42 touched m5.px partitions and the 40 lab.lwt rows give the same md5
    through every node. CAS through every node: 13 applied and 3 not applied, as expected, with no error.
  * lwt-after-rollback-run1-reads-refused.txt is the first run of the check. Its multi-partition SERIAL `IN` reads
    were refused (`SERIAL/LOCAL_SERIAL consistency may only be requested for one partition at a time`: cqlsh with
    PAGING OFF). The check now reads one partition per statement; its CAS part is valid.
  * scripts/m5b-lwt-check.sh is the script after those two runs: only the header line of its CAS part was corrected
    since. Both after-rollback files still print the earlier header, `(m5.px 240..242: note -> note||'-<node>' IF
    note = current)`, which describes no statement of the script; the statements are the ones committed
    (`UPDATE m5.px SET v = 0 WHERE id = <id> IF v = -1` on 240..242, not applied, which the unchanged 555/666/555
    values show). reupgrade/lwt-after-reupgrade.txt was produced by the committed script. Its comment line names two
    arguments; it takes three: the label, the base id of the new chained rounds (260, 270 and 280 in the three runs)
    and the current value of the chained rows 200..202.
  * logs-after-rollback/ (playbook output logs-after-rollback.txt): 0 ERROR and 0 handshake errors on all three DSE
    nodes.
  * dse-node3-warn-scan-after-rollback.txt: only the usual lab WARNs.
  * canary-report-after-rollback.txt: 11 330 writes and reads, 0 failures, 0 wrong reads, and 2
    coordinator-unavailable events for node 3 (the HCD 2.0 restart and the rollback).

## Product issue: `--paxos-dir` without sstables is silently accepted (fixed in umbrella 59cb7a8c3e)
paxos-dir-variants-demo.txt and paxos-tool/demo*/ were run with the c47d5594b0 tool on a scratch copy of the
hold-time layout under /tmp/m5b-demo (data directories holding the restored sstables and the snapshot; the reports say
`schema read from: data directories`) with the real quarantine:
* demoA, with `--paxos-dir <quarantine>/system/paxos-<id>`: exit 0, READS_LISTED, 94 reads (same as run3).
* demoB, with `--paxos-dir <quarantine>`: exit 0, NOTHING_TO_READ, 0 reads, no problem, no line for the directory.
* demoC, with `--paxos-dir <quarantine>/system`: the same as demoB.

paxos-dir-variants-demo.txt starts with an ansible `[ERROR]` and ends with `non-zero return code`: each demo ends
with a `grep -c` count of the reads in its cql file (94, 0 and 0), and the last one, counting 0, exited 1, which made
the ad hoc command fail. The three demos ran in full; their exit codes are in the file and in
`paxos-tool/demo*/exit.txt`.

The tool only checked that the directory exists. A parent directory, which is a natural reading of the runbook's "each
directory HCD 2.0's system/paxos-<id> was moved to", made the tool skip HCD 2.0's Paxos state, including the two
quorum-accepted rounds. Stage 12b 83b117465a (umbrella 59cb7a8c3e) reports such a directory as a problem (exit 1) and
lists every directory read; that build has not been run on the lab.

## Step 4: re-upgrade of node 3 with c47d5594b0 (reupgrade/)
* `canary-report.yml -e canary_mark=last-gate` after the deliberate disturbance (canary-mark.txt).
* Section 3b batches check: 0 rows (batches-before-step0.txt).
* `upgrade-cluster.yml -e lab_upgrade_limit=1 -e '{"lab_upgrade_order": ["dse-node-3.lab"]}'` (upgrade-cluster.txt,
  and upgrade-dse-node-3.lab.txt for the node; started at the time in upgrade-start-utc.txt) had rc 0 and a green
  gate. Its side outputs: canary-preflight.txt and canary-after-dse-node-3.lab.txt (canary reports before and after
  the node), hints-before-dse-node-3.lab.yml (the hints inventory before the switch, every list empty), and
  logs-after-dse-node-3.lab/ with its playbook output logs-after-dse-node-3.lab.txt (log scan after the node). No DSE
  hints files were on node 3, so no conversion this time (hints-conversion-dse-node-3.lab.txt).
* step4-checks-node3.txt:
  * the jar matches the build;
  * `connecting to them with the pre-4.0 handshake at version 11` and `Identified /… as a DSE 6 node` for both peers;
  * 0 ERROR, no `cannot be decoded` batch line, and one WARN (StartupClusterConnectivityChecker timeout);
  * compatstatus: DSE_6, SAI aa, both DSE peers at 11; all nodes UN.
* m3-checks with `-e m3_scratch_table=lab.canary`: 30 passed and 0 failures (m3-checks.txt; playbook output
  m3-checks-playbook.txt). `verify.yml -e lab_count_consistency=ALL`: green (verify-after-dse-node-3.lab.txt from the
  upgrade's gate, verify-final.txt).
* lwt-after-reupgrade.txt: SERIAL reads are the same through every node, CAS gives 13 applied and 3 not applied
  through every node, and 240/241/242 still read 555/666/555.
* log-scan/ since 17:06 (playbook output log-scan.txt): 0 ERROR and 0 handshake errors on every node (DSE nodes: 2
  expected `Seed gossip version is 11` WARNs each).

## Step 5
canary-stop.txt: 19 659 writes and reads, 0 failures, 0 wrong reads, and 3 coordinator-unavailable events, all for
node 3 during the deliberate stops (cache restart, rollback, re-upgrade). Final state: nodes 1 and 2 run DSE 6.8.65,
node 3 runs HCD 2.0 c47d5594b0, and the canary is stopped. The temporary files on node 3 (/tmp/hcd-c47, the tool
outputs, the scratch layout) were removed.
