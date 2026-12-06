# Sources of the runbook, its reference and the user-facing documents

Since version 2.1 of the runbook (2026-10-21, decisions 3cu and 3cv), the five user-facing documents, `RUNBOOK.md`,
`RUNBOOK-REFERENCE.md`, `SECURITY.md`, `OVERVIEW.md` and `PREFLIGHT.md`, name no question, answer, decision, local run,
lab round or milestone, stage, test class, runbook change, pull request or commit of this project, and credit no run:
their readers, the operators and the owner's colleagues, cannot look them up. This file keeps the traceability those
ids gave. For each anchor of `RUNBOOK-REFERENCE.md` (which `RUNBOOK.md` shares for the parts it keeps), it lists the
ids that stood in the text on 2026-10-21, before they were removed, with what each supported, and the runbook changes
of version 2.1 that landed there. The text with the ids in place is the one of commit `440741367b9` of `dse-to-cc5`:
`git show 440741367b9:docs/dse-to-cc5/RUNBOOK-REFERENCE.md` (and the same for the four other files). Changes after
version 2.1 add their sources here, under the anchor they change; `tools/check-runbook-split.sh` (check (g)) keeps the
ids out of the five documents.

Abbreviations: `Ann` an answer of `collect/answers` (with its question `Qnn.mm`), `Lnn` a local run of
`collect/local`, `3x` a decision of `plan/stages.md` §5, M1 to M5 the lab milestones of `plan/implementation-plan.md`,
R-a to R-e and R9 to R11 the runbook changes of `collect/REVIEW-ROUND3.md`.

## Version 2.1: where the approved changes landed

| Change (`collect/REVIEW-ROUND3.md`) | Approved | Where (anchors of both files unless said) |
|---|---|---|
| R9: the INFO line of the extra TLS listener with its full ending, no caveat on older builds | 3cq | `s3b-step4`, `a9` (reference only: `RUNBOOK.md` quotes the line's start) |
| R10 (1), with R11 (12): the build requirement is the work as of 2026-10-21 (stage 15 (a)'s next code round, fork PR #64, merged into `dse-to-cc5-integration` as `672ee826e0a`; and, by the date alone, not by a decision, its A60 code round of the same day (fork PRs #65 to #67, merged into `dse-to-cc5-integration` as `51470627a8e` and `4fa9b316f2b`): the preflight texts of `SSTABLE_WITHOUT_TOC` and `MIXED_PHASE_MARKER` that `PREFLIGHT.md` describes; a build made earlier that day meets the date and prints the older texts, an open point for the owner, settled by 3dc: no build date since version 2.2), which includes the transaction logs of 2026-10-20 and the cell count histogram of 2026-10-21 | 3cq | `header`, `s1-build` |
| R10 (2): the transaction logs `bb_txn_<type>_<id>.log` kept; the `find` for `bti-*_txn_*.log` before DSE starts; stop and report, completion by hand only with the upgrade owner's go-ahead (rests on `86abd26f366`, confirmed by 3cy) | 3cq | `s4-restore` |
| R10 (3): a transaction log refused at DSE's start after a rollback, or at HCD 2.0's start after the flag drop (rests on `86abd26f366`, confirmed by 3cy) | 3cq | `s6-txn` (a new anchor), `s6` (the symptom table) |
| R10 (4): the offline sstable tools with HCD 2.0's `DSE_6` `cassandra.yaml` (rests on `86abd26f366`, confirmed by 3cy) | 3cq | `s3b-tools` (a new anchor, after "Hints to DSE nodes") |
| R10 (5): the WARN `Found a legacy log record …` after the flag drop (rests on `86abd26f366`, confirmed by 3cy) | 3cq | `s5-f2` |
| R10 (6): DSE 6.8 on JDK 11 or on a JDK 8 build with the fix of JDK-8177809 (L03's "Not covered") | 3cq; removed by 3cz | none: the runbook names no JDK for DSE |
| R10 (7), R11 (13): the Version and Status rows | 3cq, 3cu | `RUNBOOK.md`'s status block (version 2.1); the reference's `history`, rewritten without ids (the old text is below) |
| R11 (1): step 2b's restart only when steps 0 and 1 changed a file | 3cq | `s1-order-2b`, `brief` |
| R11 (2): the schema version in each JSON report's `node.schema_version` | 3cq | `s1-item0` |
| R11 (3): `SSTABLE_WITHOUT_TOC` after a repair (DSE 6.8.65's zero-copy streaming) | 3cq | `s1-item0`, `s3a-p0` |
| R11 (4): the keys of the shipped `conf/cassandra.yaml` (uncommented, `paxos_variant` added or left out) | 3cq | `s3b-step3` |
| R11 (5): `-Dcassandra.trie_index_format_version=bb` aligned with the shipped comment: the step keeps the line and says why (`DSE_6` sets the value itself; the line keeps `bb` after the flag drop) | 3cq | `s3b-step3` |
| R11 (6): step 5's seed condition | 3cq | `s3b-step5` |
| R11 (7): the WARNs expected at an upgraded node's start; the proxy-grant WARN | 3cq | `s3b-step4`, `security` (rule 2), `a3` (reference) |
| R11 (8): `PENDING_HINTS` at P0 | 3cq | `s3a-p0` |
| R11 (9): the restore table by table with a command block (the lab's `rollback-node.yml` method), `nodetool rebuild_view`, the narrower reason for the rebuild | 3cq | `s4-restore`, `s4-logs`, `s4-step5` (reference: the quarantine layout of `--paxos-dir`) |
| R11 (10): the upgrade marker after the last rollback (L04's proposal: keep it while the node may be upgraded again, delete it when the upgrade is abandoned for good) and at way back 4 (how to tell an empty marker of an earlier upgrade) | 3cq | `s4-logs`, `s1-item6`, `s3b-wayback` |
| R11 (11): internode TLS turned on with DSE's own procedure, before item 0 | 3cq | `s0`, `s1-tls69` (reference) |
| R11 (12): no `tablehistograms` caveat: the build requirement includes the fix (`933a0cb7252`) | 3cq | `header`, `s1-build`; `a11`, `b` (reference: the texts once quoted as a newer build's are the required build's) |
| R11 (13): the header credits no run (L04 not credited); Validated and Not validated unchanged in content | 3cu | `header`, `validated`, `not-validated` |

## Corrections after A60 and the docs review rounds (2026-10-21)

| Correction | Rests on | Where |
|---|---|---|
| Withdrawn by 3cz before it was approved: DSE 6.9 on JDK 11 only; DSE 6.8 on JDK 11 (11.0.2+) or JDK 8 (8u151+); the JDK 8 update validated; an older JDK 8 build inferred, not validated | A60 Q60.3 (d) (start scripts of 6.8.65 and 6.9.26; the precision itself UNANSWERED from the source), Q60.3 (a) to (c) (`File.lastModified`, the latest time over every file, exact comparison in ms); L03 (DSE 6.8.65 on JDK 8 update 504 completed the logs) | none (removed) |
| Zero-copy streaming leaves `TOC.txt` out, whole or partial, in DSE 6.8 and 6.9 alike (DSE 6.9 from DSE's code, not run), and DSE does not add it at its start (its `nodetool verify`, offline tools and backup service do); the `Writing entire component DATA` line accepted beside the partial one (a correction of R11 (3), approved by 3db; its "in `system.log`, `debug.log` or their archives, its log level not checked" became "in `system.log` or its archives" with 3dd, below) | A60 Q60.4; L04 (DSE 6.8.65); 3db; A61, 3dd | `s1-item0` (both files); `PREFLIGHT.md`, `SSTABLE_WITHOUT_TOC` |
| The restore of section 4 as one bash block for the node, over every data directory (HCD 2.0 can flush system tables into any of them), refusing a `dirs` entry without `system_schema`, an empty `dirs` or a repeated entry (`dirs` compared with `data_file_directories` by the operator first), refusing a snapshot that is not the newest by its time, marking the restore done only when every move, copy and chown succeeded, its stops named; the undo of an interrupted restore, which deletes only the block's copies and keeps the quarantine while a file is left (a correction of R11 (9), approved by 3db) | the docs review rounds of 2026-10-21; the lab's `rollback-node.yml` restore task; 3db | `s4-restore`, `s4-step5` (reference) |

## Version 2.2: the build dates removed

Decision 3dc (2026-10-21; owner, verbatim: "no need to specify any build date, anywhere. in any case the runbook will be
used only when the whole work is committed and a new release is cut."): the header's "Build required" row and section
1's "Build requirement" name the HCD 2.0 release that contains the whole DSE 6 compatibility work, including its sync
with the `main-5.0` code line, run on JDK 17, without a date, in both files (version 2.2). It settles the open point of
the A60 code round on the R10 (1) row above. What changed, with the removed text of `RUNBOOK-REFERENCE.md` word for word
as it stood at version 2.1 (in `RUNBOOK.md`, the header row and the opening sentence of `s1-build` were rewritten the
same way, and its shorter forms of the same caveats went); the text with the dates in place is that of `dse-to-cc5`
before this change, `74de9539d93` (the five user-facing files are the same at `abb1f229966`):
`git show 74de9539d93:docs/dse-to-cc5/RUNBOOK-REFERENCE.md`. The wording written beyond the ruling, approved by the
owner on 2026-10-22 (decision 3de): "development builds of this work" for the validated runs; the reason given for a
`bti-` log in section 4; the batches sentence of section 3b; section 3b step 6c and the quick check of section 1 without
an older build to contrast with; section 3b's "Expect a few …" on schema pulls; the reference's TDE note ("this work was
synced with") and appendix A ("the required build"); "DSE 6.8 with the required build" out of "Not validated".

- `header`, "Build required": "An HCD 2.0 tarball of a build that includes the whole DSE 6 compatibility work as of
  2026-10-21, after its sync with the `main-5.0` code line, run on JDK 17 (section 1, "Build requirement", lists what
  each dated build added). No validation run has used such a build yet: the validated runs below used earlier builds of
  this work." (`RUNBOOK.md`: the same without "lists what each dated build added"), now "The tarball of the HCD 2.0
  release that contains the whole DSE 6 compatibility work, including its sync with the `main-5.0` code line, run on JDK
  17 (section 1, "Build requirement"). No validation run has used that release yet: the validated runs below used
  development builds of this work." "Earlier builds of this work" is "development builds of this work" in `validated`
  too, and in `OVERVIEW.md` section 6.
- `s1-build`: "Use an HCD 2.0 build that includes the whole DSE 6 compatibility work as of 2026-10-21, after its sync
  with the `main-5.0` code line, run on JDK 17 (header, "Build required"): every text, check, override and
  `nodetool compatstatus` line that this runbook quotes comes from it. Passages of this runbook that say what "an
  earlier build" does describe builds older than the change each passage names. What the dated builds of this work
  added, newest first (a build that meets the requirement has all of it):", then the list below; now "Use the HCD 2.0
  release that contains the whole DSE 6 compatibility work, including its sync with the `main-5.0` code line, run on JDK
  17 (header, "Build required"; the required build below): every text, check, override and `nodetool compatstatus` line
  that this runbook quotes comes from it." (`RUNBOOK.md`: "Use the HCD 2.0 build of the header's "Build required""
  became "Use the HCD 2.0 release of the header's "Build required" (the required build below)"). The quick check of a
  tarball: "This shows only that the tool has the rollback mode and the `--paxos-dir` check, not the other fixes." is
  now "This shows only that the tarball has the rollback mode and the `--paxos-dir` check; it does not identify the
  release." (`RUNBOOK.md`: "(this shows only some of the fixes)" is now "(this shows only that the tarball has the
  rollback mode and the `--paxos-dir` check; it does not identify the release)"). Removed: "an earlier build prints no
  such note on DSE 6.9, and on DSE 6.8 one that cites an internal identifier. On a node installed from an older build,
  take the tool from a tarball of a build that meets this requirement: it only reads files."; "a build of 2026-10-15 or
  earlier still says that it is validated in one data center only, and one older than 2026-10-08 that it is not
  validated: the header and section 0 supersede them."; "a build older than 2026-10-08 lists no data center."
  (`RUNBOOK.md`: "On a node installed from an older build, take the preflight tool from a tarball of the required build:
  it only reads files.")
- `s1-tls69`: "(a build older than 2026-10-08 only warns)", on the preflight's check of `enable_legacy_ssl_storage_port`
  (stage 12b, 2026-10-08, made it blocking).
- `s3b-batches`: "HCD 2.0 replays any it finds (section 1, build requirement; section 6 if one cannot be decoded)",
  whose pointer led to the removed list ("earlier": the batchlog fix), is now "HCD 2.0 replays any it finds, including
  those DSE stored in its own format (section 6 if one cannot be decoded)".
- `s3b-step6c`: "Builds older than 2026-10-13 do not send the echo request again, and such a view can stay until a
  restart." (decision 3be, the echo change of 2026-10-13); "With the required build an unanswered or failed echo request
  is sent again to any peer" is now "An upgraded node sends an unanswered or failed echo request again to any peer"
  (reference), and "Not expected with the required build" "Not expected" (`RUNBOOK.md`): with no older build to contrast
  with, the qualifier went.
- `s3b-load`: "With builds since 2026-10-02, expect a few per DSE node at each node start" (now "Expect a few per DSE
  node at each node start") and "(builds before 2026-10-02 saw about two thousand per hour on DSE 6.9)" (the schema pull
  answers of 2026-10-02).
- `s4-restore`: the `find` for `bti-*_txn_*.log` stays (decisions 3cq, R10 (2), and 3cy); "such a log comes from a build
  older than the required one" is now "such a log is not expected (in `DSE_6` the node, and the offline tools run with
  its `cassandra.yaml`, name their logs for DSE; such a log comes only from HCD 2.0 run with a configuration other than
  `DSE_6`, such as an offline tool run with another `cassandra.yaml`: section 3b, "Offline sstable tools")" in
  `RUNBOOK.md` and, in the reference, whose sentence before already says how `DSE_6` names the logs, "such a log is not
  expected (it comes only from HCD 2.0 run with a configuration other than `DSE_6`, such as an offline tool run with
  another `cassandra.yaml`: section 3b, "Offline sstable tools")" (the transaction logs named for DSE in `DSE_6` since
  2026-10-20, `86abd26f366`; the reference's `s3b-tools` says what another configuration names).
- `s4-step5` (reference): "run the preflight tool of a tarball of a build that meets the build requirement of section 1
  in its rollback mode" is now "run the preflight tool of the required build (section 1, "Build requirement") in its
  rollback mode", as `RUNBOOK.md` says ("the preflight tool of the required build"). Throughout, "the required build"
  names the HCD 2.0 release of "Build required", and "the required release" stays the DSE release of section 1.
- `not-validated`: "DSE 6.8 with the required build" removed from both files: no validation run has used the release, on
  DSE 6.8 or 6.9, as the header says (the item meant that DSE 6.8 had not run with the build then required; L04 later
  ran its mixed phase and rollbacks on DSE 6.8.65).
- `s0` (reference, TDE): "The `main-5.0` code line (HCD 2.0) this build is based on had known open TDE bugs" is now "The
  `main-5.0` code (HCD 2.0) this work was synced with had known open TDE bugs".
- `a` (reference): "quoted from the HCD 2.0 source of a build that meets the build requirement of section 1" is now
  "quoted from the HCD 2.0 source of the required build (section 1, "Build requirement")".
- Appendix R: the reason "applies only to builds older than the requirement" and the row "What each dated build added";
  the rows of `header`, `s1-build` (the quick check) and `s3b-step6c` no longer name what older builds do or print (the
  `s1-build` row names what stays in the reference).
- The Header history: version 2.1's "The build requirement moved to the work as of 2026-10-21" is now "The build
  requirement raised"; version 2.2 added (3dc).

What the dated builds of this work added, newest first, as section 1 of the reference listed it:

- 2026-10-21: the preflight's texts: `SSTABLES_ONLY` names two flush commands, one keyspace each; no text holds an
  internal identifier; `SSTABLE_WITHOUT_TOC` names DSE's zero-copy streaming as the usual cause and lists
  at most 20 sstables per table; `MIXED_PHASE_MARKER` is right after the last rollback too; the node report's
  `INTERNODE_TLS` points to the header's Validated matrix and Not validated list. In `DSE_6` (the node, and the offline
  tools run with a `DSE_6` `cassandra.yaml`), new sstables carry DSE's cell count histogram (114 buckets), so that DSE's
  `nodetool tablehistograms` and its insights reporting work on a rolled-back node (sstables an earlier build wrote in
  `DSE_6` keep the longer histogram until a compaction rewrites them);
- 2026-10-20: in `DSE_6`, the node and the offline tools write transaction logs that DSE completes at its start (named
  `bb_txn_<type>_<id>.log`, their remove records with the update time DSE checks); the INFO line of the extra TLS
  listener ends with what each DSE release dials (section 3b step 4); the preflight's remedies ask to check DSE's JVM
  options for `-Dcassandra.storage_port` and `-Dcassandra.ssl_storage_port` (appendix A.11) and say that DSE 6.9.0 to
  6.9.6 dial `ssl_storage_port` on every encrypted connection, as DSE 6.8 does; the default memtable of
  `conf/cassandra_latest.yaml` pinned to `TrieMemtableStage2` as well;
- 2026-10-19: the sync with the `main-5.0` code line, the default memtable of `conf/cassandra.yaml` pinned to
  `TrieMemtableStage2`, and the two refusals in `DSE_6` of a custom compression selector and of `flush_compression`
  `adaptive` or `none` (appendix A.1); the aggregate's `INTERNODE_TLS` remedy gives the port each product dials with
  internode TLS, by DSE release; two DEBUG texts of the pre-4.0 handshake name DSE 6.8.65;
- 2026-10-16: `dsepreflight --aggregate` blocks `MIXED_STORAGE_PORTS` when the DSE nodes differ in `storage_port`, and
  compares neither `storage_port` nor the internode TLS settings of a report whose `cassandra.yaml` it could not read
  (appendix A.11; without it, the aggregate does not compare `storage_port` and counts such a report as
  `internode_encryption: none`); the node report's `INTERNODE_TLS` points to this runbook's header and section 0;
- 2026-10-15: with several data centers, an upgraded node that forwards a DSE coordinator's write keeps DSE's request
  for a failure answer (`CAL_BAC`, the param DSE writes after its padded list of targets, `FWD_TO`; without the fix the
  node took the padding for a further param and never read that request: a write whose failures leave the consistency
  level unreachable then times out at the DSE coordinator instead of failing at once; no data is lost and no answer is
  wrong). Validated: such writes through HCD 2.0 forwarders failed at once at the DSE coordinators, the forwarder
  passing DSE's request on when the refusing replica was a target;
- 2026-10-13: an upgraded node sends an unanswered or failed echo request again, to any peer, so a late echo answer no
  longer leaves the peer `DN` on that node until a restart (section 3b step 6c);
- 2026-10-08: with several data centers, an upgraded node that forwards a DSE coordinator's write into its data center
  sends each target the message id DSE listed for it (without it, the writes coordinated by DSE that need more than one
  acknowledgement from a data center an upgraded node forwards into time out: `ALL`, `EACH_QUORUM`, `QUORUM` where the
  other data centers cannot make the quorum, counters with a DSE leader at those levels; validated through every
  node); `dsepreflight --aggregate` lists the nodes by data center and rack and warns `TOPOLOGY_MISMATCH` (appendix
  A.11); `INTERNODE_TLS` blocks on DSE 6.9.7+ without DSE's legacy TLS port;
- 2026-10-07: with internode encryption on, HCD 2.0 in `DSE_6` mode listens with TLS on `ssl_storage_port` for the DSE
  nodes and dials each DSE node on the port its release listens on (without it, the configuration of section 0 fails in
  at least one direction with any DSE version), and `dsepreflight` warns `EC2_NAMING` and `INTERNODE_TLS`;
- earlier: `dsepreflight` has the `--paxos-rollback` mode a rollback needs (section 4, step 5), reports a `--paxos-dir`
  that holds no `system.paxos` sstable as a problem (exit 1), and states that problem correctly when there are several
  data directories; HCD 2.0 replays the batches DSE leaves in `system.batches` (without it, one such batch stops the
  batchlog replay of the node for good, and the batches ahead of it are re-sent every cycle); HCD 2.0 reads the Paxos
  state DSE leaves in `system.paxos` (without it, LWTs fail on partitions that took an LWT while any of their replicas
  ran DSE, within `gc_grace_seconds`).

## Corrections after A61 and the consistency pass (2026-10-22, approved the same day)

Decision 3dd; approved by the upgrade owner on 2026-10-22 (decision 3de). Version 2.2 kept; the status block of
`RUNBOOK.md` and the reference's Header history say that the upgrade owner approved these corrections. The removed text
is quoted in each row.

| Correction | Rests on | Where |
|---|---|---|
| The whole-sstable line looked for in `system.log` or its archives, like the partial one: both files lose "in `system.log`, `debug.log` or their archives: its log level was not checked" (and the `…` after "DATA to", now the sstable's `Data.db` file, as in the remedy); the reference gains "DSE logs both lines at INFO, which its shipped logging configuration writes to `system.log`" | A61 Q61.1 to Q61.3; the A61 code round (fork PR #68, `258870fd6eb`); L04 (the partial line in DSE 6.8.65's `system.log`) | `s1-item0` (both files); `PREFLIGHT.md`, `SSTABLE_WITHOUT_TOC` |
| The EC2 naming WARN quoted with "section 1, item 0", as `StartupChecks` logs it since `258870fd6eb` (the owner: "fix it") | the A61 code round | `a2` (reference only: `RUNBOOK.md` quotes the WARN's start) |
| Scale out of scope of this version: `RUNBOOK.md` loses "Validation at scale (tens to hundreds of nodes) is deferred.", replaced in section 0 by "Clusters of tens to hundreds of nodes are out of scope of this version: not validated.", the reference "is deferred until cloud VMs are available", replaced by "Validation at scale (the validated clusters have three and six nodes; production clusters have tens to hundreds) is out of scope of this version."; both "Not validated" lists say "out of scope of this version" | the owner's scope of 2026-10-21 ("TDE, docker tests and testing at scale are out of scope for now"); 3ak | `s0`, `not-validated` (both files) |
| TDE and KMIP out of scope of this version, in the reference: the heading "Encrypted (TDE) tables are not supported yet." and "The `main-5.0` code (HCD 2.0) this work was synced with had known open TDE bugs, so the upgrade of a cluster with TDE could not be tested; they are fixed in later `main-5.0` code, and TDE in the upgrade is planned for a later version." go, replaced by "The upgrade of a cluster with TDE was not tested." (the code this work was synced with already holds the TDE fixes, 3i's update and stage 15 (a)); "is not supported in this version**: HCD 2.0 has no KMIP key provider yet. KMIP support is expected in later `main-5.0` code; until then it stays out of scope even when TDE without KMIP becomes supported." becomes "is out of scope of this version**: the `main-5.0` code this work was synced with has no KMIP key provider."; "Not validated"'s "TDE." becomes "TDE and KMIP: out of scope of this version (section 0)." | the same scope; 3i, 3x, 3ck | `s0`, `not-validated` (reference) |
| TDE and KMIP out of scope of this version, in `RUNBOOK.md`: section 0's heading "No encrypted (TDE) tables, no KMIP key provider." gains ": out of scope of this version", its "A cluster that uses a KMIP key provider is not supported." ends "is out of scope of this version."; "Not validated"'s "TDE and KMIP: out of scope" gains "of this version", the reference's words | the same scope; 3i, 3x | `s0`, `not-validated` (`RUNBOOK.md`) |

## Version 2.5: materialized views not supported (2026-12-04)

Decision 3fv (`plan/stages.md`; `plan/patches.md` 7.1.75). `RUNBOOK.md` version 2.5, `RUNBOOK-DSE51.md` version 1.2.
Every view text of the documents rests on the code of the series as reworked by 3fv: the start refusal of the DSE 6
modes (P17, `Dse6NonCoreTraces`) and of `DSE_5_1` (P33, `verifyDse51BeforeSchemaLoad`, the leftover view row checked
first), the refusal of `CREATE MATERIALIZED VIEW` in every DSE mode (P15, `DseUpgradeGuards.refuseMaterializedView`; for
`DSE_5_1` P31), the preflight's `MATERIALIZED_VIEW` (P23, P24, P35, P36), the repair of `VIEW_TABLE_ROW` ending with the
drop of the view (P33, P36); the mutations of a dropped view skipped as those of an unknown table (P08 and P19 for DSE
6, P29 for DSE 5.1; no new code). Validated by unit and in-JVM tests only. The sources listed below for the view texts
that version 2.5 removed (the replay of the view updates DSE stored, the hidden view columns, the advice of `s6-batch`
for a view, the view items of `a9` and `a10`, the rebuild of the views at a rollback, `RESTRICTED_VIEW` and the remedy
of a view restricted to rows) are kept as history: those texts are gone.

## The header

### `header`

- Build required: decisions 3cd (the synced build of 2026-10-19), 3bu (raised rather than an exception), 3bl (as of
  2026-10-15), 3be (the echo change of 2026-10-13), 3am (the preflight's block on DSE's legacy TLS port); since
  version 2.1, 3cq (the work as of 2026-10-21). The lab rounds that ran earlier builds: A49 and A51 (builds of
  2026-10-08 and 2026-10-09), A56 and A57 (with 3be's change, without the fix of 2026-10-15), A58 (every change up to
  2026-10-15); the M1 re-run on DSE 6.8.65 with the synced build, L04 (a local run, not credited, 3cu). Which rounds
  of 2026-10-21 the date takes in, and the open point on a build made earlier that day: the R10 (1) row above.
  Since version 2.2, 3dc: no build date, the HCD 2.0 release that contains the whole work ("Version 2.2: the
  build dates removed", above).
- Scope: decision 3k (DSE 6.9 the target release; DSE 6.8.65 the development lab); A49, A51, A57, A58 (two data
  centers on DSE 6.9.26 without TLS, with `dc`, `rack` and `all`).
- The banner: R-a to R-e (version 1.2 with the A59 changes, 3ci); stage 15 (a)'s two refusals in A.1 (R8).
- 3dr (2026-10-28, approved by 3ds): the status block names the corrections of a start without
  the compatibility mode and of the import marker's file names.
- 3ds (2026-10-28): those corrections approved the same day (the owner: "yes"), with the correction of appendix A.8,
  in one list; the copy of DSE's node metadata directory (section 3b step 1, put back by section 4 step 5) added at the
  upgrade owner's request (the owner: "yes", `plan/patches.md` 7.1.9); the check at every rollback and the stop at every
  refusal of A.2, written beyond that answer, as awaiting the upgrade owner's approval (7.2.4).
- 3dt (2026-10-28): the check at every rollback and the stop at every refusal of A.2 approved by the upgrade owner the
  same day (the owner: "Approve both", `plan/patches.md` 7.2.4, now 7.1.11); "await the upgrade owner's approval"
  replaced by "were approved the same day".
- 3du (2026-10-29): the reference's opening note says that it carries every correction approved since, up to version
  2.2, "and the corrections awaiting approval that the Header history lists" (the hints lines, `plan/patches.md`
  7.2.7); the corrected parts of the reference are marked inline, "*(… corrected on 2026-10-29, awaiting the upgrade
  owner's approval; not validated.)*" or "*(New on 2026-10-29, …)*".
- 3dv (2026-10-29): the hints lines approved by the upgrade owner (the owner: "Approve + add the check",
  `plan/patches.md` 7.2.7, now 7.1.22); the reference's opening note ends "carries every correction approved since, up
  to version 2.2", its clause on the corrections awaiting approval removed; the inline marks of 3du are now
  "*(… not validated.)*" or "*(Not validated.)*"; the status block names the check of `hints_compression` added to
  section 1 at the owner's request.
- 3dy (2026-10-30, awaiting the upgrade owner's approval): the status block names the corrections of the same day for
  the preflight tool as HCD 2.0 now ships it (P22 to P25, fork PRs #99 to #102; on the integration branch `d040ecca9f`,
  `84dc15e9ea`, `74c0c885c7` and `ed17b13c51`): its texts cite no runbook section (cleanup C6 of `plan/patches.md`),
  its new checks (`HINTS_COMPRESSION`, `STALE_REPORT`, the 24-hour `valid_until` of the rollback mode) and the snapshot
  tag `pre-hcd-<timestamp>` (cleanup C7); the closing clause "and the preflight tool cites them" removed.
- 7.1.44 (2026-10-31, awaiting the upgrade owner's approval): the status block, and `OVERVIEW.md`'s status paragraph,
  name the correction of 2026-10-31: the preflight's check of the replication of `system_auth`, the code change the
  owner chose (7.2.23 (a)), and with it the higher replication factor of item 7 bounded by the nodes of the data center,
  decided while implementing (7.1.44). With the owner's answers to its choices (2026-10-31), the same block and
  paragraph, and `README.md`'s status, say that item 7 now asks for replicas of `system_auth` in every data center and
  recommends three, or as many as the nodes, so that single-node and small development clusters can be upgraded as they
  are.
- A63 (2026-10-31, awaiting the upgrade owner's approval): the status block ("its corrections of 2026-10-31, … and from
  a test run on DSE 6.9.26"), `OVERVIEW.md`'s status paragraph and `README.md` name the procedure for an HCD 2.0 node
  lost for good, validated up to its assassination, and the system property of its silence threshold.
- 7.1.47 and L07 (2026-11-01, awaiting the upgrade owner's approval): the status block, `OVERVIEW.md`'s status paragraph
  and `README.md`'s status name the corrections of 2026-11-01: the preflight's check of the other keyspaces of item 7
  with several data centers (`KEYSPACE_REPLICATION`, the code change the owner chose, 7.1.47), and, from L07, a single
  node and a data center of three nodes at one replica of `system_auth` upgraded as they are, with the fix the upgrade
  owner asked for (a missing `nodes/peers` read as no peer, a `nodes/peers` changed while read or left half written by
  DSE blocking), and, from the review of the restack of P24 and P25, a missing or empty `nodes/peers` while `nodetool
  status` lists other nodes blocking when the preflight runs nodetool, the aggregate's `NO_PEERS_RECORDED` and the
  rollback mode leaving a `nodes/peers` it cannot trust (changed while read, left half written, damaged, attributes
  unreadable) unused (section 4 in the status block).
- L07 (2026-11-01, awaiting the upgrade owner's approval): the reference's Scope row adds, to the racks as tested, "one
  data center of two or three nodes in one rack, and a single node, in test runs".

### `validated`

- DSE 6.8.65, one data center: M1 to M5 in the owner's lab, M4 (2026-10-03, the full upgrade and the flag drop), M5b
  (2026-10-04, the rollback with `dsepreflight --paxos-rollback`); internode TLS `all` with both settings of
  `legacy_ssl_storage_port_enabled` (the owner's lab, 2026-10-07).
- DSE 6.9.26, one data center: M1 with an earlier build (A34, A35); M2 and M3 (A41, A42); M5, M4 with the flag drop,
  F3 without its `system_distributed` repair, F4 (A42, 2026-10-06); replica placement for replication factor 1 and 2
  (decision 3s); the stage 11 gate met with four documented exceptions (A42); the NodeSync procedure, the flag drop
  with the clients taken off, F3 with `system_distributed`, internode TLS `all`, `rack` and `dc` in one data center, and
  the rollback with `rack` without DSE's legacy TLS port (A44, 2026-10-07/08; decision 3ab); DSE's legacy TLS port with
  a rollback, and two upgraded nodes with the rollback of one with T1 and T3 (A48); the repair failures after the last
  rollback with the port and the restart of every DSE node, and the rollback without it (A50).
- Two data centers, DSE 6.9.26 (stage 14): A49 (without TLS, end to end), A51 (`dc` with the legacy port, the two
  rollbacks with steps 5 and 6, T0 to T3), A54 (T2 as written, the echo reset), A56 (M2 and M3 with one product in each
  data center; decision 3t's write timeout), A57 (`rack`), A58 (`all`; the write failing behind upgraded forwarders;
  the handshakes captured).
- DSE 6.8.65, two data centers: the development runs of 2026-10-08 and 2026-10-09 (decision 3k).
- Since version 2.2, 3dc: "development builds of this work", where it said "earlier builds of this work": "Version 2.2:
  the build dates removed", above.
- A63 (2026-10-31, awaiting the upgrade owner's approval): the Validated paragraph names the assassination of an HCD 2.0
  node lost for good, with the system property of the silence threshold (30 seconds refused at startup, 120 taken), the
  live DSE node's assassination and the lost node's `removenode` refused; the reference adds the run's entry
  (`912bb42570`).
- L07 (2026-11-01, local run on DSE 6.9.26, awaiting the upgrade owner's approval): a single node on DSE's shipped
  configuration, authentication on and `system_auth` at one replica, upgraded and flag-dropped as it is; one data center
  of three nodes in one rack at one replica upgraded node by node, the preflight's `SYSTEM_AUTH_REPLICATION` warning and
  its mixed-phase remedy, the start refused with one node down and the two nodes started together; `RUNBOOK.md`'s
  Validated paragraph and `OVERVIEW.md`'s Validated item name both, the opening sentences of the Validated paragraph of
  both files add "or a single node" to the test clusters, and the reference adds the run's entry, "Test runs, DSE
  6.9.26, a single node and one data center of three nodes".

### `not-validated`

- Scale: decision 3ak (deferred until cloud VMs are available); A49's 18 to 22 KB of hints per upgraded node.
- The rack rule and replication factors 1 and 2 with several data centers: A49, A51 (three replicas per data center);
  stage 14's in-JVM tests (HCD 1.2 standing in for DSE).
- T2 and the restart gate as written: A54 (the one run as written), A51 (T2 with every node's view), A52 (the logs of
  that run), A53 (the echo reset, inferred), A44 and A50 (T2 in one data center).
- The restart after the last rollback: A50.
- The views check across data centers: A56, A57.
- The echo request sent again: decision 3be, A55.
- The preflight's blocking `INTERNODE_TLS`: decision 3am; A49, A51, A57, A58 ran a build with it.
- The `-Dcassandra.ssl_storage_port` part of A.11's check (1): A59 Q59.2 (DSE honours the option); L02 (the check run
  with the `storage_port` pattern only).
- `prefer_local`: decision 3aq.
- The seeds test: A49 (a non-seed rolled back with its data center's seed on HCD 2.0).
- The schema-pull counts: A49.
- The way back after a failed drain: decisions 3bo and 3bp; A58's first run.
- DSE 6.8 items: decision 3k.
- The bytes of DSE's `internode_compression: dc` framing: A49, A51, A57 (DSE's LZ4 rule in its logs), A58 (the first
  messages captured).
- Since version 2.2, 3dc: "DSE 6.8 with the required build" removed (no validation run has used the release): "Version
  2.2: the build dates removed", above.
- 3dd (approved by 3de): scale, TDE and KMIP "out of scope of this version": "Corrections after A61 and the
  consistency pass", above.
- 3dx (2026-10-30, awaiting the upgrade owner's approval): the removal of a DSE node lost for good and the rule that
  counts a node as lost (`s6-lost-node` below); P15's in-JVM `Dse6LostDseNodeTest` and `Dse6UpgradeGuardsTest` inject
  gossip states; the lab check planned as answer A62 (its prompt with the owner) had not run then (it ran the same
  day: `s6-lost-node` below).
- 3dy (2026-10-30): `HINTS_COMPRESSION` (P22) and `STALE_REPORT` (P24) blocking, unit tests only
  (`DsePreflightTest`, `ClusterAggregateTest`); DSE was not run with `hints_compression`.
- 3dz (2026-10-30, awaiting the upgrade owner's approval): the lost node now a DSE node or an HCD 2.0 node (P15's
  follow-up; in-JVM `Dse6LostDseNodeTest` and `Dse6LostNodeOfThisSoftwareTest` inject the lost node's gossip state); the
  replay of the view updates DSE stored (P26: `DseFixtures.dse68Mutation` builds them in DSE's layout, checked against
  the hints fixtures of DSE 6.8.65 and 6.9.26; no DSE-written stored view update, a collection item; validated since on
  DSE 6.8.65 and 6.9.26 by the docs commit `23249cfbf8` (whose source is left to the next documents round: the note
  under the reference's `history` below), the WARN path of an update it cannot translate still not validated); the
  refusal of the plain-text retry (P18's follow-up: `DseTlsFallbackTest`, unit tests with real sockets, no lab run).
- 7.1.44 (2026-10-31, awaiting the upgrade owner's approval): `SYSTEM_AUTH_REPLICATION`, blocking and warning, unit
  tests only (`DsePreflightTest`, P23's `5e367f2e3f`); the higher replication factor of item 7 bounded by the nodes of
  the data center, a rule decided while implementing, not exercised. With the owner's answers to its choices
  (2026-10-31): the finding regraded (P23's `29b83b5df5`, unit tests only), and a single node, or a data center with
  fewer than three replicas of `system_auth`, upgraded as it is, not exercised (the test run of two nodes with DSE's
  default, L05, only showed the start refused while the other node was down).
- A63 (2026-10-31, awaiting the upgrade owner's approval): the lost node's entry no longer names an HCD 2.0 node or the
  system property; it keeps `removenode` once no other DSE node is alive, steps 5 to 7, several data centers, DSE 6.8,
  the moment a silent node starts to count as lost, and the `NONE` mode (A62 and A63 ran in `DSE_6` only).
- L07 (2026-11-01, awaiting the upgrade owner's approval): the item "a single node, or a data center with fewer than
  three replicas of `system_auth`, upgraded as it is" narrowed to what L07 did not run (the flag drop of the three
  nodes, a rollback of either, several data centers, or a data center of more than three nodes, below three replicas, a
  data center of two nodes or of three at two replicas, a single node that once had peers, `NetworkTopologyStrategy` or
  `EverywhereStrategy` on a single node, DSE 6.8), and `SYSTEM_AUTH_REPLICATION`'s warning to its other cases; the
  preflight's silence on a single node with no `nodes/peers` (P23's fourth follow-up `681ce4c6ce`, integration
  `752d025a58`), unit tests only, L07 having run the version that warned there.
- 7.1.47 (2026-11-01, awaiting the upgrade owner's approval): `KEYSPACE_REPLICATION`, unit tests only.
- L07, the owner's request (2026-11-01, awaiting the upgrade owner's approval): the preflight's blocking
  `UNREADABLE_INPUT` on a `nodes/peers` changed while read or left half written by DSE, or missing or empty while
  `nodetool status` lists other nodes (from the review), and its `PENDING_HINTS` info then; the info `NO_PEERS_FILE` on
  a missing `nodes/peers` and its caveat on the remedies; the aggregate's `NO_PEERS_RECORDED` and the rollback mode
  leaving a `nodes/peers` it cannot trust (changed while read, left half written, damaged, attributes unreadable) unused
  (from the review of the restack of P24 and P25); unit tests only.

## The sections

In the order of the reference; anchors without ids are not listed.

### `brief`

- Decision 3ad: DSE's legacy TLS port required on DSE 6.9 with internode TLS (a rolled-back node can stay
  unreachable without it).
- Decision 3am: the preflight blocks without DSE's legacy TLS port on DSE 6.9.7 and later.
- Decision 3ai: with several data centers, the replicated system keyspaces on `NetworkTopologyStrategy` and repaired
  (section 1 item 7).
- R11 (1) (L04 section 7 item 1): the restart of step 2b only when `dse.yaml` or `cassandra.yaml` changed.
- 3dz: "the removal of a node lost for good", where it said "of a DSE node lost for good" (P15's follow-up,
  `plan/patches.md` 7.1.39); the same in section 1 item 5 of both files and in the reference's order of work.
- 7.1.44, the owner's answers to its choices (2026-10-31, awaiting the upgrade owner's approval): the procedure in brief
  asks for `system_auth` with replicas in every data center, three, or as many as the nodes, recommended, with several
  data centers on `NetworkTopologyStrategy` with the other replicated system keyspaces, repaired once changed (item 7),
  where it asked for three replicas, or as many as the nodes; the same in the reference's order of work and its diagram,
  and in `OVERVIEW.md`'s step 1.
- 7.1.47 (2026-11-01, awaiting the upgrade owner's approval): `OVERVIEW.md` step 1, "(for the others, the preflight
  warns where a data center lacks replicas of one)".

### `use`

- Decision 3g: production operators work by hand; the lab playbooks only automate the same steps for tests.
- Decision 3cj (2) and the owner's answers of 2026-10-21: the bullet "facts carry their source (answer ids, lab
  milestones, decisions)" removed; no ids in user-facing docs.
- 3dy (2026-10-30): neither `dsepreflight` nor HCD 2.0's messages cite a runbook section: cleanup C6, done in the
  tool by P22 to P25, and guarded by `DsePreflightTest` (`DOCUMENT_REFERENCE`, P25); the upgrade steps labelled
  (`NodeInspector.buildUpgradePath`); `PREFLIGHT.md` gives the sections.

### `security`

- A37: DSE 6.9.26 stores `MODIFY` itself (read as is).
- R11 (7) (L04 section 7 item 7): the WARN `Ignoring the unknown permission 'PROXY.LOGIN' …` quoted in rule 2.
- 3dt (2026-10-28, approved by the upgrade owner the same day, 3du, `plan/patches.md` 7.2.6, now 7.1.17): rule 2 says
  that DSE 6.8 and 6.9 store the creator's permissions and `GRANT ALL` as the pair and `GRANT MODIFY` as `MODIFY`, where
  it said that DSE 6.8 stores `GRANT MODIFY` as the pair, and how to revoke a `GRANT MODIFY` run on an upgraded node
  despite item 4 (once the upgrade is complete, or after a rollback to DSE); only the table level was tested. Source: a
  test on one DSE 6.8.65 node and one DSE 6.9.26 node (`GRANT MODIFY` stores `{'MODIFY'}` with DSE's deprecation
  warning; `REVOKE MODIFY` of a row holding `{'TRUNCATE', 'UPDATE'}` leaves it, with the warning "Role '…' was not
  granted MODIFY on <table …>"; `GRANT UPDATE` then `GRANT TRUNCATE` stores the pair); `CassandraAuthorizer` (P06,
  decision 3dt): `GRANT MODIFY` writes the pair in `DSE_6` ("Keep the pair"), and its `REVOKE MODIFY` removes `MODIFY`,
  `UPDATE` and `TRUNCATE`.
- 3du (2026-10-28): the approval (the owner: "Approve"); the note "(The lines on how DSE stores `MODIFY` and this revoke
  were corrected on 2026-10-28 and await the upgrade owner's approval.)" removed from rule 2.

### `stop`

- A44: a DSE 6.9.26 node restarted this way under the lab's canary with no refused or failed request; the flag drop
  of A44 (three HCD 2.0 drains) with no refused or failed request.
- A42 section 4 (flag drop): a request arriving while the port closes is answered `Server is shutting down`
  (Overloaded, code 1001) without being run.
- A55: the HCD 2.0 nodes of a two-data-center cluster drained one at a time under the lab's canaries; one read refused
  at `disablebinary`, one `EACH_QUORUM` read timed out at a drain.

### `s0`

- Decision 3q: not for production.
- Decision 3au: several data centers since version 1.1; the list of what is not validated with several.
- A49: two data centers without internode TLS (also: three replicas in a data center of three nodes, so the rack rule
  did not run).
- A51: two data centers with `internode_encryption: dc`, the rollback's Paxos steps on two data centers; the TLS
  rollbacks with and without the legacy port; the `dc` connection pattern across data centers.
- A57: two data centers with `rack` through the second data center's upgrade and the flag drop; connections encrypted
  across racks, on `storage_port` and `ssl_storage_port`; after the flag drop `storage_port` only; DSE asking for LZ4
  across data centers and none within one (asked in Q43.03).
- A58: two data centers with `all`; every connection encrypted; DSE's first messages with the compression bit set
  across data centers only.
- A56, A57: M2 and M3 across two data centers, one product in each and with a data center running both.
- Decision 3k: DSE 6.9 the target release, the DSE 6.8.65 lab the development lab; several data centers on DSE 6.8
  not validated.
- Decision 3ai: the replicated system keyspaces on `NetworkTopologyStrategy`, repaired, before the preflight.
- Decisions 3aj and 3ar: one data center at a time, seeds last, a data center with a rolled-back node finished first,
  no step while a data center is down.
- Decision 3ak: scale deferred until cloud VMs are available.
- A42 §1: with three racks of one node a rack-aware placement takes the same replicas as `SimpleStrategy`.
- Stage 14: the in-JVM tests of the rack rule and of replication factor 1 and 2 (HCD 1.2 standing in for DSE).
- Decision 3j: DSE Search, Graph, Analytics, DSEFS/CFS and Advanced Replication never supported.
- Decision 3w: only the latest DSE 6.8 or 6.9 patch release.
- A47: no persistent hint window before DSE 6.8.65 and 6.9.23; DSE 6.8.66 inferred from the settings its source
  names (its port code not read).
- Decision 3i: TDE not supported yet; stage 15: TDE in the upgrade (now "a later version").
- Decision 3x: KMIP key provider unsupported; stage 15's sync expected to bring it.
- A42: `internode_compression: all` on every node.
- A44: internode TLS in one data center on DSE 6.9.26 with `all`, `rack` and `dc` (DSE nodes connected to the upgraded
  node's `ssl_storage_port`; TLS accepted on `storage_port` with `all` and `rack`; `dc` plain in one data center); the
  rollback with `rack` where the other DSE nodes saw the node `DN`; the lab configuration c3 (legacy port `true` on
  HCD 2.0).
- A45: DSE 6.9.26 accepts TLS on `storage_port` with `all` (read in DSE's code).
- A46: the TLS port configuration of DSE releases.
- A48: `rack` with DSE's legacy port and HCD 2.0's `legacy_ssl_storage_port_enabled: false`, through a rollback; two
  upgraded nodes without the legacy port, the rolled-back node seen `UN` after 30 s; with the legacy port, `UN` after
  22 s.
- A50: the rollback without the legacy port again (the other node recovered about two minutes after a restart); with
  the legacy port, NodeSync refused and repairs failing until every DSE node was restarted.
- A52: one DSE node of the other data center stayed `DN` until restarted (the A51 rollback).
- Our DSE 6.8.65 lab: internode TLS with `all` (2026-10-07); development runs of 2026-10-08 (no TLS) and 2026-10-09
  (`dc` and `all`, two data centers).
- Decisions 3ab and 3ad: the rollback with TLS on DSE 6.9 and why the legacy port is required.
- Decision 3am and stage 12b's code round of 2026-10-08: the preflight's blocking `INTERNODE_TLS` (an earlier build
  only warns).
- Decisions 3av to 3ax, 3ba and 3bb: the T2 restarts behind a gate of two views and the client port.
- Decision 3ao: the restart of every DSE node after the last rollback with internode TLS on DSE 6.9.
- R11 (11) (L04 section 6 and section 7 item 11): turning internode TLS on is DSE's own procedure, finished before
  item 0; a DSE 6.8 node switched to `all` alone does not join the others.
- Decision 3t: serial reads under contention fail with a write timeout; A41 (first M3 run, 1 in 60), A42, A56 (M3,
  4 in 180), A57 (M3, 7 in 300): the counts removed.
- Decision 3p: a schema change through a DSE node is not prevented and not reported automatically.
- A39: a `CREATE TABLE` through DSE with one upgraded node: reads and writes of the new table fail through an upgraded
  coordinator and at `ALL`.
- Since version 2.2, 3dc: the reference's TDE note says "this work was synced with", where it said "this build is based
  on": "Version 2.2: the build dates removed", above.
- 3dd (approved by 3de): scale, TDE and KMIP "out of scope of this version" (the owner's scope of 2026-10-21), where
  the text resting on 3ak, 3i and 3x said "deferred", "not supported yet" and "expected": "Corrections after A61 and
  the consistency pass", above.
- 3dz (2026-10-30, 7.2.19, then the owner's decision 7.1.42; not validated): with `system_info_encryption` DSE also
  encrypts its hints files (7.2.19), and, read in the code of DSE 6.8.65 and 6.9.26, the tables `system.batches`,
  `system.paxos`, `system_backups.backup_stores` and `system_backups.backup_configurations` (the callers of
  `CompressionParams.forSystemTables`), its commit log and saved caches (`DseDaemon.maybeEncryptCommitLog`,
  `maybeEncryptSavedCache`), as P22's follow-up words `TDE_TABLE` (`d99b74159b`).
- 7.1.44, the owner's answers to its choices (2026-10-31, awaiting the upgrade owner's approval): the known limitations
  ask for `system_auth` with replicas in every data center, three, or as many as the nodes, recommended, single-node and
  small development clusters as they are, where they asked for three replicas, or as many as the nodes; the same in the
  reference's section 0.

### `s1-release`

- Decision 3w: only the latest DSE 6.8 or 6.9 patch release is supported.
- A47: DSE 6.8.66 and 6.9.26 as the newest release tags in DSE's source (scanned 2026-10-07); persistent hint window.
- "Validated in the labs on DSE 6.8.65 and 6.9.26": the lab rounds of the header.
- R10 (6), L03 (Not covered): the DSE 6.8 JDK note (JDK-8177809, file times in whole seconds), read in DSE's compiled
  `LogFile.verifyRecord`, inferred, not run.
- 3dv (2026-10-29, `plan/patches.md` 7.1.22): `hints_compression` left unset, checked with `grep`, removed with the
  changes of step 2b if set, with a file touched between DSE's stop and its start and a wait before item 0 until no DSE
  hints file older than it is left (`find … ! -newer`), not set again during the upgrade; at the owner's request
  ("Approve + add the check", option (b) of 7.2.7). Sources: `DseHintsConverter` of P08 (`01722bd817`; on the
  integration branch since `164fb26700`) refuses a DSE descriptor with parameters ("its descriptor has parameters …
  (compression or encryption), which the conversion does not support"), an `UnconvertibleFileException`, so the file
  stays with the WARN "Its content cannot be converted", at every start; A06 (Q06.06, read in DSE's source): the header
  of a DSE hints file carries its parameters as JSON, the compression under the key `compression`, so each file is read
  with the compression it was written with. That DSE opens its new files with the setting of its last start, and so
  writes uncompressed files from the restart of step 2b on, is inferred from that format and from Cassandra's hints
  code, not run on DSE (not validated). The lab's DSE 6.9.26 nodes logged `hints_compression=null` in their
  configuration (the captures of A42, A48, A50, A52 and A54). The wait: section 3b step 0 waits only for the files for
  DSE nodes on the node being upgraded, and DSE keeps the hints for an upgraded node until its own upgrade (`s3b-load`),
  so a compressed file held for a node upgraded meanwhile would reach HCD 2.0. The preflight does not read the key
  (`PREFLIGHT.md` section 6, a new row); a preflight finding is new code of P22 (`plan/patches.md`).
- 3dy (2026-10-30, awaiting the upgrade owner's approval): the preflight checks it, where the text said it did not:
  `NodeInspector`'s `HINTS_COMPRESSION` (P22, `ba13ced3d3`; integration `d040ecca9f`), blocking when DSE's
  `cassandra.yaml` sets `hints_compression` (`isSetValue`) and when a DSE hints file (`-v` in its name) records
  parameters in its header (`hintsFileParameters`: the header's checksums, then its JSON parameters, their names only in
  the message); `HINTS_UNREADABLE`, a warning, for a header it cannot read. The check of the headers was added at P22's
  reviewer's request, beyond the owner's approval (7.1.22, 7.1.30): `plan/patches.md` 7.2.19 asked the owner, with the
  blocking, and the owner kept both ("P22: block", 7.1.40). Unit tests only (`DsePreflightTest`, with the helper
  `HintsDescriptorBytes`).
- 3dz (2026-10-30, awaiting the upgrade owner's approval; not validated): DSE encrypts its hints files with `dse.yaml`'s
  `system_info_encryption`, through its encrypting compressor (`EncryptingLZ4Compressor`), which the header records as
  the hints compression, and decrypts them with the key the header names, from its key provider: read in DSE 6.9.26's
  jars (7.2.19), where the documents said `transparent_data_encryption_options`. The remedy as P22's amended commit
  words it (`180569f3ab`; on the integration branch `2b49cfe285`): both settings, the restart, the key kept in place,
  the wait. In `RUNBOOK.md` section 1 and the reference's "Required DSE release".
- 3dz (2026-10-30, the owner's decision 7.1.42; not validated): the restart with the system key in place, then, once DSE
  runs with `system_info_encryption` off on every node, `nodetool upgradesstables -a system batches paxos` and `nodetool
  upgradesstables -a system_backups` on every node, the system key kept until the rewrite is done and the older hints
  files are delivered, as P22's follow-up words `TDE_TABLE` (`d99b74159b`; for the integration branch `57a86d1e49`);
  what the setting encrypts read in the code of DSE 6.8.65 and 6.9.26 (`PREFLIGHT.md` below), where this paragraph named
  `nodetool upgradesstables -a system` only and said that DSE 6.8 was not checked.

### `s1-build`

- R10 (1), R11 (12): the requirement moved to the work as of 2026-10-21 (stage 15 (a)'s next code round, fork PR #64),
  past the date R10 proposed (2026-10-20); R9's caveat on the older INFO line ending dropped as moot. The A60 code
  round of the same day and the open point on an earlier build of that day: the R10 (1) row above.
- Since version 2.2, 3dc: no date, the release; the list of what each dated build added and what older builds printed
  moved: "Version 2.2: the build dates removed", above.
- Stage 12b's code round of 2026-10-08, decision 3am: `INTERNODE_TLS` blocks on DSE 6.9.7+ without the legacy TLS port;
  `runbook_steps` entry `Section 1, internode TLS on DSE 6.9:`; the old "not validated in the lab" text.
- Stage 14 (first code round, 2026-10-08): the forwarding fix; A49 and A51 checked it through every node.
- Decision 3be, A55: the echo request sent again (2026-10-13), checked on purpose in A55.
- A57, A58: the `CAL_BAC`/`FWD_TO` fix of 2026-10-15, unit-tested on A57's captures; A58: 12 of 12 forwarded writes
  failed at once, 8 with the refusing replica a target.
- Stage 14's preflight changes of 2026-10-16 and 2026-10-19 (`MIXED_STORAGE_PORTS`, `INTERNODE_TLS` texts).
- Lab M4 (2026-10-03): the Paxos-state fix was found there; A39 review (2026-10-04): the batchlog fix.
- A49, A51, A56, A57, A58 and the M1 re-run: which lab run used which build (credits removed; the runs are in
  the answers).
- A49: the aggregate's `Reports read: 6, in 2 data centers` line.
- A51, A57, A58: `INTERNODE_TLS` validated between two data centers with `dc`, `rack`, `all`.
- Stage 15 (a)'s code round of 2026-10-20 (fork PRs #61 to #63): transaction logs named for DSE (L03), the INFO line's
  new ending (A58 follow-up 15), the remedies' `-Dcassandra.ssl_storage_port` (R-e code part) and DSE 6.9.0 to 6.9.6
  (A59 addendum, A58 follow-up 17), `conf/cassandra_latest.yaml` pin (decision 3cf).
- Stage 15 (a)'s next code round of 2026-10-21 (fork PR #64): the preflight texts (queued items 1 to 3, L04 findings 1
  and 3) and the 114-bucket cell count histogram (L04 finding 4); the `DSE_RELEASE` note as the quick check.
- 3dy (2026-10-30, awaiting the upgrade owner's approval): the `DSE_RELEASE` note "… is accepted; the upgrade requires
  the latest DSE 6.9 patch release, which this tool does not check" (`NodeInspector`, P22; it said "the runbook
  requires" and cited section 1); the step `Internode TLS on DSE 6.9:` of `upgrade_steps` (it was `runbook_steps`, with
  `Section 1, internode TLS on DSE 6.9:`); the `INTERNODE_TLS` text ends at what is validated (the clause on the
  runbook's header and section 0 dropped); the remedies' check by hand ends "the command line of the running DSE process
  lists the -D options it was started with" (`NodeInspector.CHECK_SSL_STORAGE_PORT_OPTION`, `ClusterAggregate`'s
  `MIXED_STORAGE_PORTS`; it said "runbook appendix A.11"). The lab's quick check reads the help lines of
  `--paxos-rollback` and `--paxos-dir` and the `[DSE_RELEASE]` code, which these texts do not change.

### `s1-tls69`

- Decisions 3ab and 3ad: DSE's legacy TLS port required on DSE 6.9 with internode TLS.
- Stage 12b's code round of 2026-10-08, decision 3am: the preflight blocks without it; blocking only in unit tests.
- A44, A50 (DSE 6.9.26, `rack`): the rolled-back node seen `DN` until a DSE restart.
- Since version 2.2, 3dc: the caveat on a build older than 2026-10-08 (it only warned) moved: "Version 2.2: the build
  dates removed", above.
- A48 (one run; 22 s), A50 (7 s): with the port, the rolled-back node `UN` at once; A50's refusals after the last
  rollback, decision 3ao (restart every DSE node after the last rollback).
- A44 (config c3), A48, A50: the mixed phase with DSE's `true` and HCD 2.0's `true`/`false`; A57, A58: `rack` and `all`
  across two data centers to the flag drop; A44 (config c1), A48: the upgrade without the setting.

### `s1-tls-fallback`

- 3dz (2026-10-30; a new anchor, accepted in `tools/check-runbook-split.sh`; awaiting the upgrade owner's approval; not
  validated): the owner's "7.2.11: b" (`plan/patches.md` 7.1.33), implemented by P18's follow-up (`c840621f9c`; on the
  integration branch since `a47965428c`): `DseTlsPorts.sslFallback` and `plainFallbackRefusal`, called by
  `OutboundConnection` and `NettyStreamingConnectionFactory` (streaming beyond the decision, kept by the owner, 7.1.41);
  the WARN as `DseTlsPorts` logs it. `optional` without effect under `dc` and `rack`:
  `ServerEncryptionOptions.applyConfigInternal` and `EncryptionOptionsTest` (3dx, 7.2.11). The edge case of `all` with
  `optional` not `false` (an unset `optional` counts as `true` when a keystore is set, `EncryptionOptions.applyConfig`;
  found in review) and a DSE node without TLS: the upstream fallback (`OutboundConnection` cycles its strategies when
  the encryption is optional), which the refusal removes; section 0's rule that turning internode TLS on is finished
  before item 0. Also `SECURITY.md` section 4 and the WARN in appendix A.9.

### `s1-item0`

- Stage 12b follow-ups: the per-table NodeSync flag and the short `gc_grace_seconds` not checked by the tool.
- A49, A51: no `TOPOLOGY_MISMATCH` on six nodes in two data centers.
- A45 Q45.11: DSE has no `ec2_naming_scheme`, legacy EC2 names; "neither lab runs on EC2".
- R11 (2): `node.schema_version` in the JSON reports (L04 section 7 item 2).
- R11 (3): the `SSTABLE_WITHOUT_TOC` cause, DSE 6.8.65's zero-copy streaming (L04 section 7 item 3, section 9 finding
  1); at most 20 sstables per table (the round of fork PR #64, confirmed by the owner 2026-10-21).
- 3dd (approved by 3de): both zero-copy lines at INFO, so in `system.log` (A61 Q61.1 to Q61.3); `debug.log` and "its
  log level was not checked" removed: "Corrections after A61 and the consistency pass", above.
- 3dy (2026-10-30, awaiting the upgrade owner's approval): `-pwf <password file>` for `nodetool`, never `-pw` (the
  option help of `--nodetool-arg` and `LIVE_UNAVAILABLE`'s remedy, P22); the aggregate's release of the tool
  (`MIXED_TOOL_BUILDS` reworded to "release", P24) and its 24-hour limit (`STALE_REPORT`, P24,
  `ClusterAggregate.MAX_REPORT_AGE`).
- 7.1.44 (2026-10-31, awaiting the upgrade owner's approval; unit tests only): the tool checks the replication of
  `system_auth`, where the text said it did not (the owner's answer to 7.2.23, (a)): `SYSTEM_AUTH_REPLICATION` of P23's
  second follow-up `5e367f2e3f` (integration `36d3cf24ad`), blocking; in the mixed phase its remedy is to upgrade no
  further node and report to the upgrade owner; a warning when the nodes counted are a lower bound; with several data
  centers the other keyspaces of item 7 stay checks by hand (decided while implementing, 7.1.44).
- 7.1.44, the owner's answers to its choices (2026-10-31, awaiting the upgrade owner's approval; unit tests only): the
  tool blocks only where an upgraded node could not start even with every node up, warns below the recommendation in a
  data center of three nodes or more, or with so many replicas above its nodes that `LOCAL_QUORUM` needs every node (its
  remedy optional; in the mixed phase it only states the risk), and asks for the check by hand when the data centers are
  not all known (P23's `29b83b5df5`, integration `2ea81d5c5e`).
- 7.1.47 (2026-11-01, awaiting the upgrade owner's approval; unit tests only): with several data centers the tool checks
  the other keyspaces of item 7 (`KEYSPACE_REPLICATION`, P23's `681ce4c6ce`, integration `752d025a58`), where the text
  said it did not; L07: a node with no `nodes/peers` (DSE 6.9.26 did not write it on a node that never had a peer; DSE
  can also write an empty one) is a single node for the tool, where a missing file counted as not read; item 0 says that
  the tool warns, asking for the check by hand, also when `nodes/local` is missing or `nodes/peers` is being rewritten
  by DSE, that `SYSTEM_AUTH_REPLICATION` then blocks only on what blocks whatever the other nodes are, a `nodes/peers`
  unreadable, changed or half written being a blocking `UNREADABLE_INPUT`, and that `KEYSPACE_REPLICATION` checks the
  other keyspaces (with one data center, only a replication that gives no node a replica); from L07, the mark of
  `SYSTEM_AUTH_REPLICATION` adds "the warning on too few replicas validated on DSE 6.9.26 on one data center of three
  nodes at one replica".

### `s1-order-2b`

- R11 (1): no restart when steps 0 and 1 changed neither file (L04 section 7 item 1).
- 3dv (2026-10-29): `hints_compression` in the list, with `hint_window_persistent_enabled: false`, and on a node where
  it was removed the marker touched as root between DSE's stop and its start, then the wait before step 5 ("Required
  DSE release", above; the marker removed after the wait).

### `s1-item3`

- A34 Q34.10: `enabled: false` under `nodesync:` keeps the service off across restarts.

### `s1-item6`

- A44: DSE refuses `gc_grace_seconds` changes on `system_traces` and accepts the `nodesync` change everywhere; the
  statements typed out on every table, kept across a rolling restart, the repair covering them; the generator not run;
  `wide_by_v` covered in every run; A44 Q6.1 (no `nodesync` map on views, 6.8 sets it like 6.9), Q6.2 (user validation
  only while the service runs), Q6.3 (`nodesync_status.last_successful_validation`), Q6.4 (DSE writes
  `parent_repair_history` at `ONE`).
- A42 (§5.1), A41 Q40.10, A34 Q34.10: DSE's repair skips flagged tables; the stored flag alone decides; observed on
  6.9.26 (the labs ran with the service off); the repair after `ALTER KEYSPACE system_auth` repaired nothing (A41, A42).
- Decision 3ac: HCD 2.0 tolerates and ignores the NodeSync flag.
- A49: the data center order `dc1`, then `dc2`, of the full repair.
- Decision 3aj: one data center after the other.
- R11 (10): the marker deleted when the upgrade is abandoned for good (L04 section 7 item 10).

### `s1-item7`

- Decision 3ai: the replicated system keyspaces on `NetworkTopologyStrategy` with several data centers.
- A49 (and the other two-data-center lab runs): replication set at cluster creation, before any data; the repair copied
  nothing.
- L05 (2026-10-30, awaiting the upgrade owner's approval; the docs commit `23249cfbf8`, which did not record it here):
  `system_auth` on `NetworkTopologyStrategy` with three replicas, or as many as the nodes, with one data center too,
  and its repair, before the first node; the refusal `internode_compatibility_mode DSE_6 refused: unable to read
  system_auth.role_permissions at LOCAL_QUORUM …` seen on DSE 6.9.26 with the default and the holder down (open
  question 7.2.23 then).
- 7.1.44 (2026-10-31, awaiting the upgrade owner's approval; unit tests only): the preflight (item 0) checks
  `system_auth`'s replication, `SYSTEM_AUTH_REPLICATION` (P23's `5e367f2e3f`, integration `36d3cf24ad`); "keep a higher
  replication factor" bounded by the nodes of the data center, since more replicas than nodes can raise `LOCAL_QUORUM`
  (decided while implementing, 7.1.44).
- 7.1.44, the owner's answers to its choices (2026-10-31, awaiting the upgrade owner's approval): replicas of
  `system_auth` required in every data center, no more than its nodes can make a `LOCAL_QUORUM` of, three, or as many as
  the nodes, recommended, so that single-node and small development clusters can be upgraded as they are (the owner: "I
  would not focus too much on the number 3"); in a data center of one or two nodes no replication lets a node be down,
  and DSE's `EverywhereStrategy` is graded by the quorum of the ring, which over several data centers it never meets
  (decided while implementing); where the preflight warns, the operator changes the replication or writes down that
  every node of that data center must be up while an upgraded node there starts; sub-step 2 sets three replicas, or as
  many as the nodes if fewer, a higher factor kept up to the nodes; the reference's anchor table titles the item "The
  replication of the replicated system keyspaces", where it said "on `NetworkTopologyStrategy`"; with several data
  centers the other keyspaces keep three, or the nodes. The preflight's grading: P23's `29b83b5df5`, integration
  `2ea81d5c5e`.
- 7.1.47 (2026-11-01, awaiting the upgrade owner's approval; unit tests only): the other keyspaces follow the rule of
  `system_auth`, replicas in every data center, three recommended (the owner), where they needed at least three; the
  preflight checks them with several data centers (with one, only a replication that gives no node a replica),
  `KEYSPACE_REPLICATION`, a warning per keyspace, never blocking (the owner's rule: blocking only where a keyspace
  really breaks the upgrade; read in the code: an upgraded node needs none of them), its remedy sub-steps 1 to 3 for
  that keyspace, optional for a low count only (a data center without replicas, or a value that is no number, is to be
  changed), and in the mixed phase no change; where it warns on another keyspace that a data center has no replica of
  it, the operator changes it, and where it warns only of fewer replicas than three, changes it or writes down that it
  stays as it is; when the preflight's step says `not checked (…)` or `incomplete, see INSPECTION_ERROR`, or
  `SYSTEM_AUTH_REPLICATION` says that the other keyspaces were "checked against the nodes whose data center is known
  only", the operator checks them by hand; with one data center, a keyspace of which no node holds a replica is fixed
  with the sub-steps too.
- L07 (2026-11-01, awaiting the upgrade owner's approval): with one replica of `system_auth`, an upgraded node cannot
  start while any other node of its data center is down, even one with no row of `role_permissions` (L07 section 2),
  where the text said "a node holding a replica"; the mark of the preflight's check adds "the warning on too few
  replicas validated on DSE 6.9.26 on one data center of three nodes at one replica" (L07 section 2).

### `s2`

- Decision 3h: the SAI pin is mandatory while a rollback is possible.
- A34: a rollback on DSE 6.9.26 with the pin `ca` needed no SAI rebuild; the DSE 6.8.65 run of 2026-09-28 (with and
  without the pin, the control writing `ec`) is the "Validated" paragraph, formerly "Lab evidence".

### `s3-order-dc`

- Decision 3aj: one data center at a time, the seeds last in each.
- Decision 3ar: the data center of a rolled-back node finished first; no step while a data center is down; "an
  interpretation of the rule, not confirmed" is the former "our reading of decision 3ar".
- A49, A51: the order the two-data-center runs used (`dc2` then `dc1`; A51 `dc2` only), behind "nothing depends on
  which data center goes first".

### `s3-staging`

- Decisions 3bo and 3bp (3bp revising 3bo after its review): staging JDK 17 and HCD 2.0 before the drain.
- A58 (first run): a package download that timed out after the drain left a node down, the "Why" sentence.

### `s3a-p0`

- L07 (2026-11-01, awaiting the upgrade owner's approval): the `SYSTEM_AUTH_REPLICATION` warning written down at item 7
  came back at P0 of the second and third nodes with its mixed-phase remedy (L07 section 2); with it the
  `KEYSPACE_REPLICATION` warnings written down (7.1.47), expected at P0 too.

### `s3a-p3`

- Decision 3am, stage 12b's code round of 2026-10-08: the preflight's `INTERNODE_TLS` blocks on DSE 6.9.7+ without
  DSE's legacy TLS port; the sentence on earlier builds was dropped (the build requirement excludes them).

### `s3b-batches`

- A41: DSE 6.9.26's nodetool has `replaybatchlog`.
- Since version 2.2, 3dc: the pointer to section 1's build requirement (the batchlog fix in its list) replaced
  by what HCD 2.0 replays: "Version 2.2: the build dates removed", above.

### `s3b-wayback`

- Decisions 3bo and 3bp: the way back after a failed drain; not validated (no run of it).
- Runbook change R11 (10), local run L04 (section 7, item 10): way back 4 removes an empty marker only when the node
  never ran HCD 2.0 before this attempt; the marker kept after the last rollback while the node may be upgraded again.
- 3ds (2026-10-28): way back 4 removes the copy of DSE's node metadata directory with the snapshot of step 1 (the
  node never ran HCD 2.0 since the drain, so the copy is not needed; the copies of an earlier upgrade stay with their
  snapshots).

### `s3b-step1`

- 3ds (2026-10-28, the owner's "yes" to `plan/patches.md` 7.2.3): the copy of `<metadata_directory>/nodes` with
  `cp -a` to `<copies>/pre-cc5-<timestamp>/nodes`, under the snapshot's name, and its check. The snapshot holds no
  `nodes/` (`nodetool snapshot` snapshots tables). The files a copy may hold: `local` and `peers`, and `local.old`,
  `peers.old`, `local.txn` or `peers.txn` after an interrupted DSE write (`Dse6UpgradeNodesPersistence.RECOVERY_FILES`,
  `CC4NodesFileReader`'s `maybeRecoverTransaction`; DSE and HCD 2.0 recover them at their next read). The check's
  listing leaves out the size of directories (it depends on the file system: ext4 4096, tmpfs 80, so a copy on another
  file system would always differ). `<copies>` apart from `<quarantine>`: the restore block of section 4 stops on an
  existing `<quarantine>/pre-cc5-<timestamp>` and on any `<quarantine>/pre-cc5-*`, which the copy would be if they were
  one directory. A failure that stays undoes steps 0 and 1 (`nodetool enablebinary`, the snapshot cleared, the copy
  removed): a snapshot left behind would count as an earlier upgrade in way back 4 and in section 4 step 5. Not run on a
  node: the lab's `upgrade-node.yml` takes the same copy (lab commit `f340880`, which also undoes the attempt on a
  failure), its shell block run on scratch directories only, one with the copy on another file system.
- 3dy (2026-10-30, awaiting the upgrade owner's approval): the tag `pre-hcd-<timestamp>`, where it was
  `pre-cc5-<timestamp>` (cleanup C7: `PaxosRollback.SNAPSHOT_PREFIX`, P25; the disk-space finding and the snapshot step
  of `NodeInspector`, P22), in section 3b step 1, way back 4, section 4 steps 5 and the restore, and the copy of the
  node metadata directory under the snapshot's name. The lab takes the same tag (lab commit `cccb5ff`).

### `s3b-step3`

- Decision 3aq: `prefer_local` with two addresses per node not run; EC2 not run.
- Decision 3ad: DSE's legacy TLS port on DSE 6.9 required for a rollback.
- A44 (configuration c3): `enable_legacy_ssl_storage_port` set on a DSE node in the mixed phase, with one node
  upgraded, behind "validated with one node upgraded".
- Runbook change R11 (4), (5), local run L04 (section 7, items 4 and 5): the shipped `conf/cassandra.yaml`'s commented
  keys and missing `paxos_variant`; `-Dcassandra.trie_index_format_version=bb` not in "Settings to carry", set by
  `DSE_6` itself, harmless either way ("the validated runs set it" replaces "the lab sets it explicitly").
- 3dr (2026-10-28, approved by 3ds): set the mode before the first start; a start without it
  imports DSE's node metadata and moves `nodes/` to `nodes.migrated` (`CC4NodesFileReader.archiveCC4NodesDirectory`, an
  atomic move, outside `DSE_6` only), during the startup checks (`checkSystemKeyspaceState`, whose
  `SystemKeyspace.checkHealth()` initialises `Nodes`, before `checkDatacenter` and the later checks), so also when the
  start fails later; nothing refuses it (`checkDsePeersWithoutFlag` needs the upgrade marker or the record, written
  only in `DSE_6`); the owner on refusing it: "Leave as is" (`plan/patches.md` 7.1.8); the next `DSE_6` start refused
  by `checkDse6Artefacts` once that start wrote files DSE cannot read (appendix A.2).
- 3ds (2026-10-28): "section 4 step 5 puts back the copy of step 1" where it said that DSE does not find its node
  metadata after a rollback (section 4 step 5).

### `s3b-step3b`

- Decision 3l: HCD 2.0 converts DSE's hints files and delivers them to upgraded and DSE nodes.
- 3du (2026-10-29, approved by 3dv, `plan/patches.md` 7.1.22): the hints "naming a column HCD 2.0 does not know" among
  those dropped and counted. Source: `DseHintsConverter` of P08 (`122f18c75a`; on the integration branch `164fb26700`):
  a hint whose decoding fails on an unknown column is dropped, counted as `unknownColumn` and named in a WARN, where it
  failed the whole file.
- 3dz (2026-10-30, awaiting the upgrade owner's approval; reference only): a DSE hint of a view translated and
  delivered when the catalog lists exactly its hidden column, otherwise the WARN of appendix A.10 and the hint dropped
  for an unknown column: P26 (`7c43bffe6e`; on the integration branch since `a19d77fdaa`; `DseViewWireFormat`,
  `Columns.deserialize` with `storedByDse`, `DseHintsConverter`'s javadoc).

### `s3b-step4`

- A44: the upstream `require_client_auth` WARN, four lines at each start, with `rack` and `dc` ("several lines").
- Runbook change R9 (A58 follow-up 15, the code round of 2026-10-20; A59 Q59.2; local run L04 section 8): the new
  ending of the INFO line of the extra TLS listener, without a caveat for older builds (build requirement of
  2026-10-21).
- Runbook change R11 (7), local run L04 (section 7, item 7; section 9, finding 2): the WARNs expected at every start,
  `StartupClusterConnectivityChecker` from HCD-241 (code of the base), the proxy-grant WARN of "Security first" rule 2.
- 3du (2026-10-29, approved by 3dv, `plan/patches.md` 7.1.22): the summary of the hints conversion with `0 for an
  unknown column` before `E expired`, and (in the reference) `G gone before their conversion`; the hints dropped for an
  unknown column among the lost writes for F3; for an `unable to convert` WARN whose content cannot be converted, the
  conversion fails the same way at every start, the node starting all the same (appendix A.10); the WARNs of dropped
  hints are the only WARNs of `DseHintsConverter` step 4 accepts. Source: the summary and per-file INFO lines of
  `DseHintsConverter` (P08, `122f18c75a`; on the integration branch `164fb26700`): "{} hints file(s) written by DataStax
  Enterprise 6 found in {}, {} converted and deleted, {} gone before their conversion, {} left in place after a failure;
  {} hint(s) converted, {} dropped ({} for a host not in the ring, {} for an unknown table, {} for an unknown column, {}
  expired)". The validated runs logged the line without the two new counts.
- L07 (2026-11-01, awaiting the upgrade owner's approval): the WARN `No DSE peers found, the mode can be dropped …` at
  the start of a node with no DSE node left (the single node, and the last node of the three).

### `s3b-step5`

- Decision 3al: a rolled-back node logs the handshake ERROR at most once per upgraded node at its DSE start.
- Runbook change R11 (6), local run L04 (section 7, item 6; `plan/wp2-handshake-design.md` §2 and §8): the seed WARN
  only on DSE nodes whose seed list names the upgraded node.

### `s3b-step6`

- A42 §4 step 2: a DSE seed restarted while every other seed ran HCD 2.0, `DN` on upgraded nodes for less than about
  four minutes; A44: 21 s after the seed showed itself `UN`, 79 s after the restart command, one run (timings dropped).

### `s3b-step6b`

- A39, A41: on DSE 6.9.26 `Endpoint grouping range read will be disabled` came minutes after the upgrade, on both DSE
  nodes within half a second, as DSE-coordinated SAI queries started and passed; the open question for a later
  collector round is now "when DSE switches endpoint grouping off is not known (not validated)".
- A49: the same on the DSE nodes of every data center; `X_11_PADDING`, `X2` to `X7` and DSE's stale `system.peers`
  columns expected.

### `s3b-step6c`

- Decision 3be, stage 14's code change of 2026-10-13: the echo request sent again to any peer.
- A55: a late echo answer made on purpose twice, the peer marked up about 18 s after the delay ended, without a
  restart, behind "not validated beyond that test made on purpose".
- A54: once, on an older build, during a stall of the lab host (out of memory), such a view stayed until a restart.
- Since version 2.2, 3dc: the caveat on builds older than 2026-10-13 moved: "Version 2.2: the build dates removed",
  above.
- Since version 2.2, 3dc: "An upgraded node sends …", where it said "With the required build …" (reference);
  `RUNBOOK.md` "Not expected", where it said "Not expected with the required build".

### `s3b-auth-start`

- A49: `DSE access controls ignored  : 0 (found by a LOCAL_QUORUM read)` on every upgraded node of two data centers.
- Stage 14's in-JVM test: with `system_auth` on `SimpleStrategy` the refusal and the grant `dse_restrictions_local_
  check_only` misses ("shown by an in-JVM test").
- 7.1.44, the owner's answers to its choices (2026-10-31, awaiting the upgrade owner's approval): the last sentence
  says that the three replicas item 7 recommends rule out a node unable to start while a node holding a replica is down,
  from three nodes on, and that with fewer no replication does; the reference's "With several data centers and
  `system_auth` on `SimpleStrategy`", where it said "With `system_auth` on `SimpleStrategy`", since `SimpleStrategy` is
  allowed with one data center.
- L07 (2026-11-01, awaiting the upgrade owner's approval): with one replica, every other node of the data center must
  be up, even one that holds no row of `role_permissions`; with two nodes down, neither starts alone, both started
  together do (L07 section 2).

### `s3b-seeds`

- A42 (DSE 6.9.26): a DSE seed listing itself and two upgraded seeds restarted and rejoined.
- A45 Q45.9: from DSE's code (the Apache Cassandra 3.11 rule), the shadow round ends on any upgraded seed's answer;
  marked "inferred, not tested".
- A49: a DSE node that is not a seed rolled back while its data center's seed ran HCD 2.0 and the other data center's
  seed ran DSE, and it rejoined; the seed layouts of the one- and two-data-center runs.

### `s3b-load`

- A44 (DSE 6.9.26, a build with the gossip fix of 2026-10-02): 6 schema pulls after the upgraded node's start, none in
  the following hour; builds before that fix about two thousand per hour.
- Since version 2.2, 3dc: "with builds since 2026-10-02" and the count before it moved: "Version 2.2: the build dates
  removed", above.
- A49 (two data centers): about three pulls per DSE node at each upgraded node's start (15 with five DSE peers, down
  to 3; node 4 10 with three), none afterwards; the last DSE node held five hints files, 18 to 22 KB and 187 to 235
  hints each, at the lab's load (counts dropped).
- Decision 3aj: the worst case of one data center at a time for the hints DSE holds.
- A39: DSE 6.9.26's nodetool has no `listpendinghints`.
- The 6.8.65 lab's canary load: about 60 KB per DSE node for each switch ("tens of KB").
- 3dv (2026-10-29): `hints_compression` among the hints settings not to change on DSE during the upgrade
  (`s1-release`).

### `s3b-hints`

- Runbook change R10 (4), local run L03 and the code round of 2026-10-20: the offline sstable tools run with the
  `DSE_6` `cassandra.yaml` so that their transaction logs are named for DSE; L04 section 8 (`sstabledump` writes no
  log).
- Decision 3c: a filtered read above CL ONE involving a DSE replica can miss a row written by separate partial
  updates, as on DSE.

### `s4-paxos`

- M5 (DSE 6.8.65 development lab, 2026-10-03): the two LWT anomalies of a rollback without the Paxos steps reproduced.

### `s4-step5`

- M5b (development lab, 2026-10-04, DSE 6.8.65): `--paxos-rollback` on the out-of-order path, an earlier build without
  the `--paxos-dir` fix; 94 partitions listed, the reads through a DSE coordinator completed the accepted rounds.
- A41 (2026-10-05) and A42 (2026-10-06), the collector's M5 on DSE 6.9.26: out-of-order path, `READS_LISTED`, three open
  rounds each, reads through a DSE node before DSE started.
- Decision 3be (the echo request sent again), the fix of 2026-10-15: absent from the builds of 2026-10-09 that ran the
  path before the restore.
- Development runs on DSE 6.8.65 (2026-10-09, four rollbacks, 59 to 90 partitions) and A51 (DSE 6.9.26, two rollbacks,
  62 and 90 partitions): the path before the restore on two data centers, 47 of 47 checks after each.
- A51: one keyspace written at `SERIAL`, one at `LOCAL_SERIAL`, each passed with its own `--serial-consistency` level.
- Since version 2.2, 3dc (reference): "the preflight tool of the required build (section 1, "Build requirement")", where
  it said "of a tarball of a build that meets the build requirement of section 1": "Version 2.2: the build dates
  removed", above.
- 3dr (2026-10-28, approved by 3ds): a node whose `nodes/local` is missing (HCD 2.0 started
  without `DSE_6`) stops and is reported. Section 4 does not cover it as written: such a start writes commit log
  segments above version 7 (`StartupChecks.isCommitLogSegmentWrittenWithoutDse6Mode`: above `VERSION_40` and not
  DSE's 680), which the removal list leaves, and sstables DSE cannot read in every keyspace, which the restore of
  `system` and `system_schema` leaves; and the node is refused in `DSE_6` (`checkDse6Artefacts`). The reference's move
  back: `PaxosRollback.readDataCenters` reads `nodes/local` and `nodes/peers` (without them: "cannot read the nodes
  files of … the data centers of the cluster are unknown"); the move keeps DSE's files as the archive left them (the
  archive is a rename); the snapshot of section 3b step 1 holds no `nodes/` (7.2.3 of `plan/patches.md` asks the owner
  about a copy). Not exercised anywhere: the lab refuses such a node (`rollback-node.yml` asserts commit log version
  7) and restores `nodes/` only after its preflight run, from `nodes.migrated` (only when `nodes/` is absent, since
  3dr) or from a copy of its rollback point.
- 3ds (2026-10-28, the owner's "yes" to `plan/patches.md` 7.2.3; the check, written beyond it, approved by 3dt, 7.2.4):
  when `nodes/local` is missing, the copy of section 3b step 1 put back (`cp -a`, checked as at the copy) after what HCD
  2.0 left is moved next to the copy (`nodes/` to `nodes.left-by-hcd`, `nodes.migrated` to `nodes.migrated`), then the
  files DSE cannot read checked with `dsepreflight` in its default mode (`NodeInspector`: `SSTABLE_FORMAT` for big
  sstables up to `me` (`BIG_FORMAT`), trie sstables newer than `bb`, big ones newer than `me`, non-numeric identifiers
  and unknown names; `COMMITLOG_VERSION` for segments of a version other than DSE's 680, counted by version). The stop
  now comes only without a copy or with such a file. The correction of 3dr's note above: a start without the mode need
  not write a commit log segment above version 7: with `storage_compatibility_mode` `HCD_1` or `CASSANDRA_4` (section 3b
  step 3 sets `HCD_1`) it writes version 7 (`CommitLogDescriptor.currentStorageVersion`,
  `StorageCompatibilityMode.storageMessagingVersion`), and with `-Dcassandra.trie_index_format_version=bb` and
  `uuid_sstable_identifiers_enabled: false` it writes `bb` sstables with numeric identifiers; such a node can then be
  rolled back once its `nodes/` is back, hence the check rather than a stop, with every other setting of step 3, the SAI
  pin included (the check reads `-Data.db` names and commit log versions only: SAI components written without the pin
  are not seen). The check at every rollback, not only when `nodes/local` is missing:
  `CC4NodesFileReader.archiveCC4NodesDirectory` only logs `Failed to archive CC4 nodes directory` when the move fails
  (for example onto an existing `nodes.migrated`), so a start without the mode can leave `nodes/local` in place; a node
  in `DSE_6` passes it (version 7 segments, `bb` sstables with numeric identifiers). Step 5 now runs as root (the block
  needs it; it said "as root or as the DSE user"). The move back of `nodes.migrated` is gone: the copy is the one
  source. Not exercised anywhere: the lab's `rollback-node.yml` puts the copy back the same way, before its preflight
  run (lab commit `f340880`), and runs the check as a report only, before its Paxos block (the runbook stops on what the
  lab only shows; its storage mode is asserted, and its `upgrade-node.yml` always sets `bb`, numeric identifiers and the
  SAI pin), its shell block run on scratch directories only, the check by its syntax only.
- 3dy (2026-10-30, awaiting the upgrade owner's approval), from P25 (`52af03c110`; integration `ed17b13c51`):
  `--snapshot` takes a tag, not a path (`PaxosRollback`'s usage error); the trie format only, a `big` sstable refused
  before it is opened (`DseTableReader.readSSTable`: opening one offline deletes a `Summary.db` it cannot load and can
  rewrite `TOC.txt`, found by P23's review and confirmed by P25's tests); a proposal no later than its commit listed
  when the commit expires before it within 24 hours (`COMMIT_EXPIRY_MARGIN_SECONDS`); the problems of an unreadable
  `cassandra.yaml` with DSE's default directories assumed, of a data directory without `system/paxos-<id>` (a blocker of
  P25's review: its rounds were skipped with exit 0) and of no data center in the nodes files with an unreadable
  `cassandra-rackdc.properties`; the usage error adds the problems found before it (`problemsSoFar`). Unit tests
  (`PaxosRollbackTest`) and a run from the tarball on a fixture node; not run on a lab cluster.
- 7.1.47 and L07, from the review of the restack of P24 and P25 (2026-11-01, awaiting the upgrade owner's approval;
  unit tests only): an exit-1 entry for a `nodes/local` that cannot be read or a `nodes/peers` the tool cannot trust,
  the data centers unknown, `--serial-consistency` for the keyspaces whose reads the report leaves to choose, the entry
  kept at exit 1, then step 6, DSE not started before every read has succeeded (P25's second commit `a79c1783f5`,
  integration `b7b3ed7e31`); the reference adds why running the tool again as it was run finds the same problem.

### `s4-step6`

- A51: both files run through the DSE node of the rolled-back node's data center; its keyspaces had three replicas per
  data center (the replication-factor-2 rules covered by unit tests only); "the labs validated a DSE coordinator only".
- 3dy (2026-10-30, awaiting the upgrade owner's approval): the reads hold 24 hours: `valid_until` in the JSON, and
  "Run the tool again if DSE does not start before <time> (within 24 hours of the run): the Paxos state is read as of
  the run." in the screen output and both cqlsh files (`PaxosRollback.validity`, P25).

### `s4-restore`

- 3ds (2026-10-28): `<quarantine>` apart from section 3b step 1's `<copies>` (neither inside the other; `s3b-step1`).
- Decision 3ar: finish the rolled-back node's data center before any node of another data center.
- L04 section 7 item 9 (R11 (9)) and the lab's `rollback-node.yml`: the table-by-table restore the command block
  follows.
- R10 (2), L03: the `bb_txn_<type>_<id>.log` transaction logs DSE completes at its start, the `find` for
  `bti-*_txn_*.log` and the completion by hand; L04 section 8: no drain met a compaction in flight (the case still not
  exercised).
- Since version 2.2, 3dc: such a log "is not expected", the node and the offline tools run with the `DSE_6`
  `cassandra.yaml` naming their logs for DSE, such a log coming only from HCD 2.0 run with a configuration other than
  `DSE_6`, such as an offline tool run with another `cassandra.yaml` (`s3b-tools`), where it came "from a build older
  than the required one": "Version 2.2: the build dates removed", above.
- 3dr (2026-10-28, approved by 3ds): the import marker and its temporary file under HCD 2.0's
  names, `.imported-by-hcd-*` and `.hcd-import-marker.tmp` (cleanup C7 of `plan/patches.md`, P04, `d5d5c0e7c3` on
  the integration branch: `CC4UpgradeNodesPersistence.IMPORT_MARKER_PREFIX` and `MARKER_TEMP_NAME`, in
  `Dse6UpgradeNodesPersistence` since 3fc); no node in production carries the old names.
- 3fi (2026-11-20, the review of P04's origin PR): the import marker is one file of a fixed name,
  `.imported-by-hcd` (`Dse6UpgradeNodesPersistence.IMPORT_MARKER_NAME`), without the host id; its temporary file
  keeps its name; no released build wrote the per host id name.

### `s4-logs`

- Decision 3al: at most one handshake ERROR per upgraded node at the rolled-back node's DSE start is expected.
- A54: one line with two upgraded peers, from the peer that dialed first; no round showed more than one per peer.
- DSE 6.8.65 two-data-center development run: one line per upgraded node, no failed request.
- A48: one line with one other node upgraded; none for the rollback of the only upgraded node.
- A49: two lines with two upgraded peers in the node's data center; A51: one line, the peer's 4.0 dial captured.
- R11 (9) (b), (c), L04 section 5 and section 7 item 9: `nodetool rebuild_view` on DSE 6.8.65; view rows written by
  `INSERT` and rewritten by HCD 2.0's compaction read as live by DSE; `UPDATE`-created and HCD-generated rows untested.
- M5 and A51: the two Paxos anomalies prevented by steps 5 and 6, on one and two data centers; A51's second rollback
  read the live workload's open rounds, no wrong client read.
- R11 (10), L04 section 7 item 10: the marker kept while the node may be upgraded again, deleted when abandoned.

### `s4-tls`

- Decision 3ab: T0 to T3 for a rollback with internode TLS on DSE 6.9 without DSE's legacy TLS port.
- Decision 3ac: the client port kept closed by T0 and T1, confirmed by the upgrade owner.
- Decision 3ad: DSE's legacy TLS port required on every DSE 6.9 node.
- A44 (DSE 6.9.26, `rack`, only upgraded node): `DN` for about 90 minutes, until the restarts.
- A50 (the same case): still `DN` at 7 min 52 s; the first restart freed it, the other DSE node recovered about two
  minutes later without a restart.
- A48 (another node still upgraded): the other DSE node saw the node `UN` 30 s after the lab's rollback ended.
- A51 and A52 (two data centers, `dc`): every node `DN` until the join, all but one DSE node then `UN`; one restart.

### `s4-gate`

- Decisions 3an (no fixed wait), 3av (the client port in the gate), 3bb (two views, not every node's).
- A50: a repair started about 10 s after a restart failed with `Endpoint not alive`; 927 writes and 928 reads failed at
  `QUORUM` in 52 s while one DSE node did not see the restarted node; A44: 446 such failures.
- DSE 6.8.65 development lab: a `QUORUM` write timed out 20 s after a restarted DSE node showed `UN`, before its client
  port opened (the reason for 3av); A51: T2's restart passed the gate at the first poll.
- A44 and A50: 63 to 77 s from the restart command until every node `UN` (the basis of the 10-minute bound); A50: the
  other DSE node held the restarted one up about 15 s more.

### `s4-t2`

- A52: 21 and 26 s from gossip start to the `NORMAL` line, then 1.5 to 3.3 s until the reachable nodes showed `UN`.
- Decisions 3aw and 3ba: T2's list from this node's own view after its `NORMAL` line.
- A50 and A51: the DSE nodes in the list are those stuck on `ssl_storage_port` (inferred from their logs).
- Decision 3bc: wait for this node's echo reset before restarting; A44 and A50: no echo, nothing freed them.
- A53 and A50's logs: the echo reset moves the peer to `storage_port` (inferred from DSE's source); A50: `UN` 1.4 s
  after the reset line.
- A59 Q59.5: each echo attempt takes `request_timeout_in_ms` plus the 1 s gossip interval (R-d).
- Decision 3ax: candidates outside this node's data center first.
- Decision 3an: no fixed wait before or between the restarts.
- A51 and A52: what was observed with two data centers and `dc` (one DSE node of the other data center stuck, restarted
  about 10 s after the `NORMAL` line, `UN` about 64 s after it; six failed echo replies 11 s apart; reset expected about
  94 s after the line).
- A53 and A59 Q59.4: DSE's version store explains both cases (R-c).

### `s4-t3` (the paragraph "Validated" after T3; Appendix R row "Where T0 to T3 ran")

- A44: T2's restarts (both DSE nodes) with each node's own view as the gate.
- A48: T1 and T3 by hand without T0, T2 had no node to restart; A50: T1 about 8 s after DSE took clients, only T2's
  first restart.
- A49 (two data centers, no TLS, rehearsal) and A51 (two data centers, `dc`, T0 setting `start_native_transport` to
  `false`): T0, T1 and T3.
- A51's second rollback: T2 with its list from every node's view behind the lab's gate.
- A54 (in the old "Not validated"): T2's echo-reset wait ran end to end once, the reset freeing both DSE nodes about
  1 min 50 s after their first failed echo.
- Decisions 3ba and 3bb: T2 as written and the gate of two views, not yet run; decision 3az: the lab's check (the line
  and 10 s more), not yet in the lab's playbooks.
- A48: with DSE's legacy TLS port every node saw the node `UN` 22 s after the lab's rollback ended.

### `s4-last`

- Decision 3ao: restart every DSE node after the last rollback with internode TLS on DSE 6.9, in every case; it replaced
  decision 3af (restart only on signs of refusal).
- A48: the pair connected on `ssl_storage_port`; DSE's refusals at such a version as the collector read DSE's source.
- A50 (DSE 6.9.26, `rack`, one run): the last rolled-back node restarted last; 85 `Cannot write message READS.NODESYNC`
  lines, repairs failing with `Did not get replies from all endpoints.`, ended by the restarts; lines logged below WARN.

### `s5-f2`

- A49: the flag drop `dc1` then `dc2`; its client saw three new schema versions within a second, the DSE 6.8.65
  development run one.
- A42: a request refused with `Server is shutting down` at node 3's drain, before traffic was taken off first; A44: the
  flag drop with the traffic taken off, no refused and no failed request.
- R10 (5), L03: the WARN `Found a legacy log record …` after the flag drop.
- L07 (2026-11-01, awaiting the upgrade owner's approval): the WARN `No CC4 peer metadata found to migrate, falling
  back to system tables` at the first start in `NONE` of a node with no `nodes/peers` (the single node).

### `s5-f3`

- A49: F3 per node 3.9 to 5.8 s, `system_distributed` 2.5 to 4.3 s per node, at the lab's size.

### `s5`

- Decision 3ac (the bullet "NodeSync after the upgrade"): HCD 2.0 has no NodeSync; regular repairs after F3.
- Decision 3o (the `paxos_variant: v1` bullet): `v1` pinned for the mixed phase and until the largest LWT
  `gc_grace_seconds` has passed.

### `s6-batch`

- A39 Q39.08: DSE 6.9.26's batch messaging version 1536, from DSE's source.
- Q40.04: no `system.batches` row of DSE captured (the decoding of a real DSE batch row not validated).
- 3dx (2026-10-30, awaiting the upgrade owner's approval): the advice of the ERROR for a mutation of a materialized
  view, new code of P20 at the owner's word (`plan/patches.md` 7.1.27; `BatchlogManager.describeRepair`, on the
  integration branch since `1751a64229`); the DSE view update in DSE's batchlog that cannot be decoded:
  `DseViewWireFormat`'s javadoc (P20; `plan/patches.md` 7.2.14).
- 3dz (2026-10-30, awaiting the upgrade owner's approval): the advice for a view as P20's follow-up words it, the
  repair of the view on every node first (`BatchlogManager.describeRepair`, P20's `8bce824c5b`; on the integration
  branch since `cdfe5b5737`, with P15's suffix by the sibling rule; `plan/patches.md` 7.1.34); "the ERROR says to repair
  the view on every node, or its base table, or to rebuild the view", where it said "to repair its base table or
  rebuild the view". The view updates DSE stored, now replayed when the translation is certain, and the WARN once per
  view when it is not (`DseViewWireFormat.resolveStoredHiddenColumn`), where it said that such a batch cannot be
  decoded: P26 (`7c43bffe6e`; on the integration branch since `a19d77fdaa`; `plan/patches.md` 7.1.35).

### `s6-txn`

- R10 (3): the new entry for `Unexpected files detected for sstable …` at DSE's start after a rollback, and at HCD 2.0's
  start after the flag drop; L03 (DSE refusing a log whose sstable's stats file was written again after the record).

### `s6-tls-dn`

- A44, A50: the symptom (DSE 6.9.26, `rack`, legacy port off, the only upgraded node): other DSE nodes saw the
  rolled-back node `DN` until restarted (about 90 minutes in A44; until the first restart, 8 min 24 s, in A50); the
  `Creating SSL handler` lines, one connection to `storage_port`; the recovery about two minutes later after the echo
  resets (A50).
- A48: with another node still upgraded, no symptom (`UN` 30 s after the lab's rollback, dialed on `storage_port`).
- A51, A52: two data centers with `dc`: all but one node `UN` 1.6 to 3.3 s after `NORMAL`, one DSE node of the other
  data center stuck and restarted at its turn (T2); A52's logs for the dead-state sequence and the first rollback with
  the legacy port on (no harm).
- A53: the inferred echo reset of the rolled-back node (about 94 s after `NORMAL`).
- A59, A59 Q59.4, Q59.5: DSE 6.9.26's code for why the port changes (the previous generation's version stored, the new
  one ignored in the dead state).
- A42: rollbacks without internode TLS did not show the symptom.
- Decision 3ad: DSE's legacy TLS port required on DSE 6.9 (prevention).

### `s6-lost-node`

- 3dx (2026-10-30; a new anchor, accepted in `tools/check-runbook-split.sh`; awaiting the upgrade owner's approval; not
  validated): the owner's choice on P15's review finding F1, "Fix in DSE_6 too" (`plan/patches.md` 7.1.32); the
  procedure proposed by P15's worker, in seven steps, reworked in review: step 7 no longer says to use
  `ignore_dse_peers` when a start in `NONE` stays refused (appendix A.2 keeps that override for a lost marker only; F1
  and F2 of section 5 check and delete the record); DSE's own `removenode` during the mixed phase, the replacement in
  `NONE` and the HCD 2.0 node lost during the upgrade dropped (section 1 item 5; F1; `plan/patches.md` 7.2.18); the read
  risk of an assassination (writes missed at `QUORUM` until F3), the check of `nodetool status` on the DSE nodes, the
  threshold with the default `max_hint_window` (3 hours) and the generic refusal before it added. The rule and the texts
  are `DseUpgradeGuards.isLostDsePeer`, `lostPeerSilenceNanos`, `refuseAssassinateWhileUpgrading`,
  `refuseRemoveNodeWhileUpgrading`, `refuseForcedRemovalWhileUpgrading`, `refuseReplacementWhileUpgrading` and
  `refuseJoinWithDsePeersInGossip` (P15 at `be1fd14788`; on the integration branch since `9bdd59de4d`, the same texts at
  `703b9d6d6f`). The lab check planned as answer A62 (a stopped DSE node becomes lost after the threshold, a running one
  never does, in both modes) had not run then (it ran the same day, below).
- 3dz (2026-10-30, awaiting the upgrade owner's approval; not validated): the owner's "7.2.18: yes" and "7.2.16: ye"
  (`plan/patches.md` 7.1.39 and 7.1.37), implemented by P15's follow-up (`8a4b6c9b18`; on the integration branch since
  `c033c63435`): the heading "A node lost for good during the upgrade" (the label in `tools/check-runbook-split.sh`
  follows) and the symptom row; the rule for both kinds of node (`DseUpgradeGuards.isLostNode`, `lostNodeKind`,
  `DseDialectVersions.gossipedVersion40OrLater`), `removenode` once every DSE node still in the cluster is lost
  (`liveDsePeers`), the node off the record once removed; the property, its floor, its startup refusals and INFO line
  (`lostNodeSilenceNanos`, `lostNodeSilenceFloorMillis`, `checkLostNodeSilence`, `StartupChecks.checkLostNodeSilence`);
  the WARNs in seconds naming the kind of node, the caveat "being upgraded or rolled back"; step 5's refusal naming the
  removal only (`REPLACE_REMEDY`), with the replacement in `NONE` kept as the reason it is not the way; dropped: "An
  HCD 2.0 node lost during the upgrade cannot be removed … report it" in both files and the reference's paragraph
  "not covered". Step 6 also for an HCD 2.0 node, which ran DSE before (DSE's record of its peers). The lab check A62
  should now also cover a stopped HCD 2.0 node and the property (A62 did not: below).
- A62 (2026-10-30, DSE 6.9.26, one data center of three nodes; the docs commit `23249cfbf8`, recorded here on
  2026-10-31): the procedure for a DSE node lost for good validated up to the assassination (the refusals before the
  silence threshold, a DSE node stopped for a few minutes and started again not counted as lost, `removenode` refused
  while another DSE node is alive, the assassination with its WARN); the HCD 2.0 node, step 4 onwards, the system
  property, several data centers, DSE 6.8 and the moment a silent node starts to count as lost not validated. The
  other sources of that docs commit are left to the next documents round (the note under the reference's `history`
  below).
- A63 (2026-10-31, DSE 6.9.26, one data center of three nodes, two upgraded; `912bb42570`): the procedure for an HCD 2.0
  node lost for good validated up to its assassination, with the property
  `cassandra.internode_compatibility_mode.lost_node_silence_seconds` (30 refused at startup, 120 taken with its INFO
  line); the early assassination refused with the generic text; past the threshold, the assassination of the live DSE
  node refused, `removenode` of the lost node refused naming the DSE node and the assassination, the lost node's
  assassination allowed with its WARN (the node silent for 266 seconds); step 4 onwards, several data centers, DSE 6.8,
  the moment a silent node starts to count as lost and the `NONE` mode not validated; the header's status block,
  Validated and Not validated lists, section 6's mark, the reference's Validated entry, its appendix R row and its
  history, `OVERVIEW.md`'s status paragraph and `README.md` follow (the entries under `header`, `validated`,
  `not-validated` and the reference's `history`).

### `a`

- Stages 1, 2, 9 and 15 (a): the stages whose refusals appendix A quotes (preamble).
- Since version 2.2, 3dc: appendix A quotes "the required build", where it said "a build that meets the build
  requirement of section 1": "Version 2.2: the build dates removed", above.

### `a1`

- Stages 1 and 15 (a): the configuration refusals of the flag and the two refusals of the sync (compression selector,
  `flush_compression`); the outdated clause of builds before 2026-10-07 dropped from the WARN's quote.

### `a2`

- Stage 2: the startup checks.
- 3dd (approved by 3de): the EC2 naming WARN's "section 1, item 0" (the A61 code round, `258870fd6eb`).
- 3dx (2026-10-30, awaiting the upgrade owner's approval): the EC2 naming WARN as the code words it since P05's port
  (`fcbe601220`, C6): "Set ec2_naming_scheme=legacy in cassandra-rackdc.properties, with the dc_suffix of DSE's
  cassandra-rackdc.properties when it sets one", where the reference still quoted the earlier text with its runbook
  citation. `use`: HCD 2.0's own messages cite no runbook section since P16's and P17's C6 (`703b9d6d6f`,
  `c5f79d64e4`).
- 3ds (2026-10-28, approved by 3dt, `plan/patches.md` 7.2.4): the refusal (`checkDse6Artefacts`)
  lists files DSE cannot read, which section 4 does not remove and section 4 step 5's check stops on, now at every
  rollback: so it is always stopped and reported, where 3dr rolled a node back when `nodes/local` was present and no
  commit log segment was listed (that rollback would now stop at the check); the upgrade owner chooses as the message
  says. When `nodes/local` is missing it points to the copy of section 3b step 1. 3dr's "its commit log segment above
  version 7 alone fires the refusal" holds only with a `storage_compatibility_mode` other than `HCD_1` or `CASSANDRA_4`
  (`s4-step5` above).
- 3dr (2026-10-28, approved by 3ds): the refusal of a node that already ran without the mode
  now tells the two cases apart by `nodes/local`: missing (a start of HCD 2.0 without the mode, which also moved
  `nodes/`; its commit log segment above version 7 alone fires the refusal): stop and report, section 4 step 5; present
  (for example files of an offline tool run with another `cassandra.yaml`, which moves nothing): the rollback of section
  4 as before, unless the message lists a commit log segment (a start without the mode whose move failed:
  `CC4NodesFileReader.archiveCC4NodesDirectory` only logs `Failed to archive CC4 nodes directory`), which section 4 does
  not remove: stop and report.

### `a3`

- Stage 9: the DSE access-control refusals. R11 (7): the proxy-grant WARN `Ignoring the unknown permission …` quoted.
- 3dx (2026-10-30, awaiting the upgrade owner's approval): the texts of `Dse6AccessControlCheck` as P16 opened them
  (`fdb49d804d`; on the integration branch `703b9d6d6f`): the refusal without "(the rollback procedure of the runbook)"
  (C6) and with the new advice on possibly stale rows of the replica; the new refusal when
  `system_auth.role_permissions` is not in the schema (second pass); the WARNs of `ignore_dse_restrictions` and
  `dse_restrictions_local_check_only` at every start (`warnOfTheOverridesSet`) and of the periodic check with
  `ignore_dse_restrictions`; the introduction of appendix A follows, and so does `SECURITY.md`.
- 3du (2026-10-29, approved by 3dv, `plan/patches.md` 7.1.22): the WARN of lone `UPDATE` or `TRUNCATE` grants quoted as
  `Dse6AccessControlCheck` logs it since `13ff7f38fe` (P06's texts on the integration branch; the warning itself is
  P16's): "…, DataStax Enterprise permissions: this software has MODIFY only, …", where it said "…, written by DataStax
  Enterprise: …".

### `a4`

- Stage 9, decision 3j: refusal of DSE features outside DSE core (and the `ignore_dse_peer_workloads` override).
- 3ds (2026-10-28): DSE's node files that cannot be read are restored "from the copy of section 3b step 1", where it
  said "from the snapshot", which holds no `nodes/` (the product message, `Dse6NonCoreTraces`, still says "the
  pre-upgrade snapshot": an open item of `plan/patches.md` section 6, for P17).
- 3dx (2026-10-30, awaiting the upgrade owner's approval): the texts of `Dse6NonCoreTraces` and of the `NONE` refusal
  of a DSE-only index as P17 opened them (`6e1d0ee6ef`; on the integration branch `c5f79d64e4`): no "(the rollback
  procedure of the runbook)" nor "(see the DSE 6 upgrade runbook)" (C6), "the copy of the nodes directory made before
  the upgrade" where it said "the pre-upgrade snapshot" (the open item of 3ds closed), the `NONE` refusal's ending "(a
  node in DSE_6 mode refuses a DSE Search index and loads any other as a no-op index)".

### `a5`

- Stage 9, decision 3h: the SAI version pin.

### `a6`, `a7`

- Stage 9: the security settings that need tables DSE lacks; the operations refused during the upgrade.
- 3dx (2026-10-30, awaiting the upgrade owner's approval): `join` among the refused operations, the replacement's text
  in `DSE_6` with its ways out, the refusal of `removenode` of a lost DSE node while another is not known to be lost,
  and the pointer to section 6, from P15 (`be1fd14788`; `StorageService.joinRing`, `DseUpgradeGuards`).
- 3dz (2026-10-30, awaiting the upgrade owner's approval): the replacement's refusal as P15's follow-up words it, naming
  only the removal (`REPLACE_REMEDY`), the refusal of `removenode` naming "the DSE 6 node <node>" or "the node <node> of
  this software" (`describe`), the two startup refusals of
  `cassandra.internode_compatibility_mode.lost_node_silence_seconds` (`checkLostNodeSilence`,
  `parseLostNodeSilenceSeconds`), "a node lost for good, DSE or HCD 2.0" for the pointer to section 6 (`8a4b6c9b18`; on
  the integration branch since `c033c63435`).

### `a8`

- Stage 7: the reads refused in `DSE_6`.
- 3dn (2026-10-28; approved by the upgrade owner the same day, 3do: "Approved"): `an SAI optimizer option` among the
  refused features and its count `read with an SAI optimizer option`, from `DseReadGuard` as `70e73478bd` (fork PR #76,
  stage 15 (a)'s fourth sync) has it, option (a) of `plan/patches.md` 7.2.1; the read by key alone let through, from the
  same commit and its in-JVM test; the generic, uncounted `SAI optimizer options are not supported in clusters below DS
  20.` of CNDB-19234 (`22e36b32aa`, `OptimizerOptions.validate`), which runs first while the coordinator has a
  connection pool below `VERSION_DS_20` to a node of the keyspace's ring.

### `a9`

- Stages 7 to 9: gossip, schema and messaging texts. R9: the INFO line of the extra TLS listener with its ending of
  2026-10-20 (A58 follow-up 15), no caveat on older builds (build requirement now 2026-10-21).
- 3dx (2026-10-30, awaiting the upgrade owner's approval): the periodic status line with the entries of the record of
  DSE 6 peers that are not addresses (`DseUpgradeGuards.statusLine`, P15); the WARN of an unknown index class loaded as
  a no-op index in `DSE_6`, aligned by P17 on "it must be dropped on DSE before the upgrade".
- 3dz (2026-10-30, awaiting the upgrade owner's approval): the WARN of the refused plain-text retry, as
  `DseTlsPorts.sslFallback` logs it once per peer (P18's follow-up, `c840621f9c`; on the integration branch since
  `a47965428c`), with the reasons of `plainFallbackRefusal`; the row of section 6's table that points to it.

### `a10`

- Stages 7 and 10: commit log, hints, Paxos and batchlog texts; stage 2: the commit log listing refusal.
- 3du (2026-10-29, approved by 3dv, `plan/patches.md` 7.1.22): the WARNs of `DseHintsConverter` as P08 logs them
  (`122f18c75a`; on the integration branch `164fb26700`): the conversion that fails the same way at every start ("Its
  content cannot be converted: …", for a checksum mismatch, a record cut short, a descriptor that is not DSE's, a
  compressed or encrypted file or a hint that does not decode), the hints dropped for a host not in the ring and for an
  unknown column, an empty DSE file that could not be deleted, a companion file that could not be deleted (a
  `-Statistics.hints` companion matches P7's `*-v*.hints`, so P7 fails while it is there), the hints directory that
  could not be listed, for DSE hints files or for the companions of those gone ("unable to look in {} for companion
  files of DataStax Enterprise 6 hints files that are gone"); a compressed file is DSE's `hints_compression` (the
  converter refuses a descriptor with parameters, as before P08's review), an encrypted one TDE's (wrong: DSE's
  `system_info_encryption`, as appendix A.10 of the reference now says: 3dz, `s1-release` above); a file cut short
  converted whole or not at all (the owner: "Keep all-or-nothing", 7.1.20). The remedy for content that cannot be
  converted, stop and report, is the runbook's; the WARN's own (a repair after the flag drop, then the file moved out)
  is left to the upgrade owner. The table of appendix A's lookup gains the row of the dropped hints.
- 3dv (2026-10-29): in both files, a compressed file is one "written while DSE's `hints_compression` was set" (the
  reference adds "which section 1 rules out", `s1-release`, above), since such a file can remain after the key is
  removed.
- 3dz (2026-10-30, awaiting the upgrade owner's approval): the WARN of a view update DSE stored that is not translated,
  once per view (`DseViewWireFormat.resolveStoredHiddenColumn`, P26 at `7c43bffe6e`; on the integration branch since
  `a19d77fdaa`), with what follows for a batch, a hint and a commit log mutation; a commit log replay error stops the
  start with the default `commit_failure_policy` (`CommitLogReplayer.shouldSkipSegmentOnError`,
  `CommitLog.handleCommitError`; P26's `DseCommitLogReplayTest` ignores the replay errors as
  `cassandra.commitlog.ignorereplayerrors` would); the remedy, report it, is the runbook's.

### `a11`

- Stage 15 (a) (code round of 2026-10-20), decision 3ci (R-e): the `-Dcassandra.ssl_storage_port` part of the
  `INTERNODE_TLS` and `MIXED_STORAGE_PORTS` remedies and of check (1); quoted now as the required build's texts.
- Stage 12b (code round of 2026-10-08), decision 3am: `INTERNODE_TLS` blocking on DSE 6.9.7+ without the legacy port
  (unit tests only); the earlier build's warning-only text dropped.
- Stage 14 (first code round, 2026-10-08), A49, A51: listing by data center, `TOPOLOGY_MISMATCH`, `DUPLICATE_REPORT`,
  `UNREADABLE_REPORT` (six nodes in two data centers, no mismatch); stage 14's code follow-ups (2026-10-16):
  `MIXED_STORAGE_PORTS` (unit tests only).
- L01 (`collect/local/L01-dse-storage-port.md`): DSE 6.9.26 and 6.8.65 read ports as typed YAML integers (octal,
  hexadecimal) and honour `-Dcassandra.storage_port` over the file; `Node configuration:` prints the file's value; one
  `Starting Messaging Service` line per start without TLS.
- A59 Q59.2: DSE honours `-Dcassandra.ssl_storage_port` too (from DSE 6.9.26's and 6.8.65's code, not run).
- L02 (`collect/local/L02-a11-check-by-hand.md`): checks (1) and (2) run on DSE 6.9.26 and 6.8.65 (check (1) as the DSE
  user, `storage_port` pattern only; archives read on 6.9.26 only); two lines with the legacy port or DSE 6.8
  `dc`/`rack`; DSE 6.8.65 with `all` listening on `ssl_storage_port` only even with `-Dcassandra.storage_port`.
- A52: `system.log` captures with TLS (one line per start with the legacy port off, two with it on).
- A45: DSE 6.8 with `all` listens on `ssl_storage_port` only (from DSE 6.8.65's code).
- The quoted aggregate `INTERNODE_TLS` remedy of 2026-10-19 vs 2026-10-20 (A58 follow-up 17, A59 addendum): now the
  2026-10-20 text only.
- 3dy (2026-10-30, awaiting the upgrade owner's approval): the upgrade steps and their labels (P22); `HINTS_COMPRESSION`
  and `HINTS_UNREADABLE` (P22); the aggregate's strict reading (`ClusterAggregate.problem`, `REQUIRED_KEYS`, the 16 MiB
  limit, a key written twice), the regular files named `*.json` only, no link followed (`NOT_A_FILE_SKIPPED`), the
  options it takes (`DsePreflight.AGGREGATE_OPTIONS`), `--json` that replaces only an aggregate report, "nodes not
  ready" (`NODE_BLOCKED`), "release" for "build", and `STALE_REPORT` (24 hours, 10 minutes: `MAX_REPORT_AGE`,
  `MAX_CLOCK_SKEW`), all P24's (`35094ffb65`; integration `74c0c885c7`), unit tests only; the blocking of `STALE_REPORT`
  and its limits confirmed by the owner ("P24: yes", `plan/patches.md` 7.2.20, 7.1.40).

### `b`

- Stage 15 (a) (2026-10-20, R-e): the `-Dcassandra.ssl_storage_port` checks in the `INTERNODE_TLS` and
  `MIXED_STORAGE_PORTS` rows, now the required build's remedies.
- Stage 12b (2026-10-08): the `INTERNODE_TLS` block (unit tests only).
- Decision 3k: DSE 6.9 preferred.
- 3dy (2026-10-30): the row of `hints_compression` and compressed DSE hints files (`HINTS_COMPRESSION`, P22; unit tests
  only).
- 3dz: the row's remedy for encrypted files, `enabled: false` under `system_info_encryption` with the key kept in
  place, where it said `transparent_data_encryption_options` (7.2.19; `s1-release` above).
- 3dz (2026-10-30, the owner's decision 7.1.42; not validated): the rows of encrypted tables and of `hints_compression`
  name the restart with the system key in place, then, once DSE runs with `system_info_encryption` off on every node,
  `nodetool upgradesstables -a system batches paxos` and `nodetool upgradesstables -a system_backups`, and the restart
  for `transparent_data_encryption_options` keeps its keystore in place, as P22's follow-up words `TDE_TABLE` and
  `TDE_COMMITLOG` (`d99b74159b`; `s1-release` and `s0` above).

### `c`

- A08 Q08.01, Q08.03: DSE negotiates `DSE_V2`, HCD 2.0 accepts V3 to V5; one version per session.
- A08 Q08.05: the plain-text authenticator works with both products.
- Decision 3t: the serial read's `WriteTimeout` kept (upstream behaviour).
- A49: `system.peers` agree on data center and rack through the mixed phase.
- A49, A51, A57, A58: writes at `EACH_QUORUM` and `ALL` through every node; A51, A57, A58: single-row clients at
  `QUORUM`/`EACH_QUORUM` with `SERIAL`; A56 (one product per data center) and A57 (a data center running both): reads at
  `QUORUM`, `EACH_QUORUM`, `LOCAL_QUORUM` and paging.

## The other documents

### `RUNBOOK.md`, its status block

- Version 2.0, "the same procedure as version 1.2 plus the corrections R-a to R-e": decisions 3ci (R-a to R-e), 3cj (the
  split) and 3cp (version 2.0 approved); version 2.1: 3cq (R9 to R11), 3cu and 3cv (no run credits, no ids); version
  2.2: 3dc (no build date; the wording written beyond the ruling awaited the owner's confirmation, as the status block
  said); "and the corrections of 2026-10-22 await the upgrade owner's approval": 3dd. Both replaced by "and was approved
  by the upgrade owner on 2026-10-21 and 2026-10-22, its corrections of 2026-10-22 included": 3de. "Its correction of
  2026-10-28 (appendix A.8) awaits the upgrade owner's approval": 3dn; replaced by "its correction of 2026-10-28
  (appendix A.8) was approved the same day": 3do. "Its later corrections of 2026-10-28 (…) await the upgrade owner's
  approval": 3dr; replaced by "its corrections of 2026-10-28 (appendix A.8; a start without the compatibility mode, …;
  the import marker's file names, section 4) were approved the same day, and its copy of DSE's node metadata directory
  (section 3b step 1, put back by section 4 step 5) was added that day at the upgrade owner's request; its check at
  every rollback … and the stop and report at every refusal of appendix A.2 … await the upgrade owner's approval": 3ds;
  "await the upgrade owner's approval" there replaced by "were approved the same day": 3dt. "The reference's correction
  of how DSE stores `MODIFY` ("Security first", item 2) awaits the upgrade owner's approval": 3dt (`plan/patches.md`
  7.2.6); replaced by "…, as was the reference's correction of how DSE stores `MODIFY` ("Security first", item 2)": 3du.
  "Its correction of 2026-10-29, the lines HCD 2.0 now logs when it converts DSE's hints files (section 3b step 4,
  appendix A.10) and a WARN quoted in the reference's appendix A.3, awaits the upgrade owner's approval (not
  validated)": 3du (`plan/patches.md` 7.2.7); "awaits the upgrade owner's approval" there replaced by "was approved the
  same day, with a check of DSE's `hints_compression` added to section 1 at the upgrade owner's request": 3dv
  (`plan/patches.md` 7.1.22). "Its additions of 2026-10-30, the procedure for a DSE node lost for good during the
  upgrade (section 6), which follows the code change the upgrade owner chose, with the texts of appendices A.3, A.4,
  A.7 and A.9 as HCD 2.0 now words them and the advice for a materialized view in section 6's entry on a batch that
  cannot be decoded, await the upgrade owner's approval (not validated)": 3dx (`plan/patches.md` 7.1.32). "And its
  corrections of the same day, the preflight tool's texts as it now words them (…), its new checks (…) and the snapshot
  tag `pre-hcd-<timestamp>` (…), await the upgrade owner's approval": 3dy (P22 to P25 of `plan/patches.md`; the header
  section above).
- "No lab round has run such a build yet" (the Build required row): now "No validation run has used such a build
  yet" (3cu: the local runs L01 to L04 are not lab rounds and are not credited); since version 2.2, 3dc: "that
  release".
- The sentence on the two corrections awaiting the upgrade owner's approval (`TOC.txt` in section 1 item 0, the restore
  of section 4 as one block with its undo) removed: 3db approved them; version 2.1 now holds every correction approved
  on 2026-10-21.

### The reference's `history`

- Version 2.1's last sentence, "Corrected the same day, awaiting the upgrade owner's approval: …", now says that the
  upgrade owner approved those corrections that day: 3db.
- Version 2.2, and version 2.1's "build requirement raised" in place of its date: 3dc.
- Version 2.2's "Corrected on 2026-10-22, awaiting the upgrade owner's approval: …": 3dd; now "Corrected, and approved
  by the upgrade owner, on 2026-10-22: …", and "Approved by the upgrade owner on 2026-10-21 (the ruling) and on
  2026-10-22 (the wording written beyond it)" where it said "(the ruling; the wording written beyond it awaits the
  upgrade owner's confirmation)": 3de.
- Version 2.2's "Corrected on 2026-10-28, awaiting the upgrade owner's approval: …" (appendix A.8): 3dn; now "Corrected,
  and approved by the upgrade owner, on 2026-10-28: …": 3do.
- Version 2.2's "Corrected later on 2026-10-28, awaiting the upgrade owner's approval: …" (a start without the mode,
  the import marker's names): 3dr; now "Corrected later on 2026-10-28, and approved by the upgrade owner the same day:
  …": 3ds. "Corrected again on 2026-10-28, at the upgrade owner's request: …" (the copy of `nodes/`), and "Corrected a
  last time on 2026-10-28, awaiting the upgrade owner's approval: …" (the check at every rollback, A.2 always stopped):
  3ds; now "Corrected a last time on 2026-10-28, and approved by the upgrade owner the same day: …": 3dt. "Corrected
  after a test on DSE 6.8.65 and 6.9.26, on 2026-10-28, awaiting the upgrade owner's approval: …" (how DSE stores
  `MODIFY`, "Security first" item 2): 3dt; now "…, and approved by the upgrade owner the same day: …": 3du. "Corrected
  on 2026-10-29, awaiting the upgrade owner's approval: …" (the hints conversion lines): 3du (`plan/patches.md` 7.2.7);
  now "Corrected on 2026-10-29, and approved by the upgrade owner the same day: …": 3dv. "Corrected again on
  2026-10-29, at the upgrade owner's request: …" (the check of `hints_compression` in section 1, step 2b's list,
  appendix A.10's "which section 1 rules out"): 3dv (`plan/patches.md` 7.1.22). "Corrected on 2026-10-30, with the code
  change the upgrade owner chose, awaiting the upgrade owner's approval: …" (the lost DSE node, appendices A.3, A.4, A.7
  and A.9, the advice for a view batch): 3dx (`plan/patches.md` 7.1.32). "Corrected again on 2026-10-30, with the
  preflight tool as HCD 2.0 now ships it, awaiting the upgrade owner's approval: …": 3dy (the sections above).
  "Corrected on 2026-10-30, with the code changes the upgrade owner chose, awaiting the upgrade owner's approval: …":
  3dz (the sections above; `plan/patches.md` 7.1.33 to 7.1.35, 7.1.37, 7.1.39, 7.2.19 and 7.1.42). The status block of
  `RUNBOOK.md` names the same corrections. "Corrected on 2026-10-31, with the code change the upgrade owner chose, the
  preflight's check of the replication of `system_auth`, awaiting the upgrade owner's approval: …": 7.1.44 (the
  owner's answer to 7.2.23; the higher factor bounded by the nodes decided while implementing; with the owner's
  answers to its choices, of the same day, item 7 no longer requiring three replicas of `system_auth`). "Corrected on
  2026-10-31, from a test run on DSE 6.9.26, awaiting the upgrade owner's approval: …": A63 (`s6-lost-node`).
  "Corrected on 2026-11-01, with the code change the upgrade owner chose, awaiting the upgrade owner's approval: …":
  7.1.47 (the owner's answer on the other keyspaces of item 7, `KEYSPACE_REPLICATION`). "Corrected on 2026-11-01, from
  a test run on DSE 6.9.26, awaiting the upgrade owner's approval: …": L07 (`header`, `validated`, `not-validated`,
  `s1-item0`, `s1-item7`, `s3a-p0`, `s3b-auth-start`, `s3b-step4`, `s5-f2`, and the preflight's reading of a missing
  `nodes/peers`).
- Left to the next documents round (noted on 2026-10-31): the sources of the docs commit `23249cfbf8` (2026-10-30, from
  A62, L05 and L06) not recorded in this file, among them: the status block's "its corrections of 2026-10-30 from a
  test cluster on DSE 6.9.26 and test runs on DSE 6.8.65 and 6.9.26" and this history's "Corrected on 2026-10-30, from
  a test cluster …"; the lines it added to the Validated list (`validated`) and its changes to the Not validated list
  (`not-validated`: the lost node, a view update HCD 2.0 cannot translate, `TDE_TABLE`, `HINTS_COMPRESSION` split,
  the plain-text retry in its own entry);
  L06's whole key directory, its keytab and the order of the restart and of the rewrite (`s1-release`, `b`, `s0` with
  its check by hand that excepts the four system tables, `PREFLIGHT.md`); the hints not acknowledged with NodeSync
  left on (`s1-item3`, `s3b-hints`, and the troubleshooting table of the reference's `s6`, a new heading here); the
  replay of the view updates DSE stored, validated on DSE 6.8.65 and 6.9.26, the WARN path of an update it cannot
  translate still not validated (`s3b-step3b`, `s6-batch`, `a10`); `HINTS_COMPRESSION` validated for encrypted files;
  DSE 6.9.26 without `listpendinghints`; `OVERVIEW.md`'s status paragraph and DSE 6.8.65 line. Recorded already: L05
  under `s1-item7` only (its other anchors, `brief`, `s0`, `s1-order`, `s3b`, and `OVERVIEW.md` and
  `PREFLIGHT.md`, not), and the lost DSE node (A62, `s6-lost-node`).
- Version 1.2's revision of 2026-10-20 no longer names "the default memtable pinned to `TrieMemtableStage2`": 3de (the
  owner: the pin "is not relevant to this work").

### `SECURITY.md`

- The fail-fast rule: the owner's decision of 2026-09-25 (the same rule as for the reads only DSE can serve).
- `RESTRICT` stored only in `role_permissions.restricted`: A33 Q33.01; row-level access control (`DSE_RLACA` and
  `rows/…` grants): A33 Q33.02; the refusal at startup: stage 9; the check on `DSE_RLACA` alone: the decision of
  2026-09-26, applied after Q33.02 (2026-09-28).
- Scheme permissions blocked by the preflight, and proxy grants a warning: decision 3m.
- DSE 6.8.65 stores `GRANT MODIFY` as `UPDATE` + `TRUNCATE`: the M1 lab cluster; DSE 6.9.26 stores `MODIFY` itself, with
  a deprecation warning: A37; the pair read as `MODIFY`, a single one never widened: the owner's decision of 2026-09-26.
  Corrected by 3dt (approved by the upgrade owner the same day, 3du; `plan/patches.md` 7.2.6, now 7.1.17), from a test
  on one DSE 6.8.65 node and one DSE 6.9.26 node: both store `GRANT MODIFY` as `MODIFY`, with the deprecation warning,
  and the creator's permissions, `GRANT ALL` and a `GRANT UPDATE` followed by a `GRANT TRUNCATE` as the pair (the M1
  pair was one of these); DSE's `REVOKE MODIFY` removes only a literal `MODIFY` (so the table's former "a revoke on
  either product revokes everywhere" is gone, and the row's "What to do" says how to revoke and narrow); `GRANT UPDATE`
  alone exists on both releases (the "Still open" of the "Known" item answered); P06 writes the pair in `DSE_6` ("Keep
  the pair"). 3du: "awaiting the upgrade owner's approval" replaced by "and approved by the upgrade owner the same day"
  (the row and the "Known" item); what a lone `UPDATE` allows said as "writes, that is inserts, updates and deletes",
  and the "Known" item's "other statements were not tried" removed, at the owner's word (`plan/patches.md` 7.1.18: "no
  need to change the docs to add that level of detail, INSERTs are not much different than UPDATE or DELETE"); the row's
  "the role can still insert and truncate" now "write and truncate"; the row's citation "(the runbook's "Security
  first", item 4)", written by 3dt, now "(runbook, "Security first", item 4)", a form that check (a) of
  `tools/check-runbook-split.sh` knows (it failed on 3dt's).
- The open item on the preflight's text of `SCHEME_PERMISSIONS` (`scheme/...` against DSE's
  `authentication_schemes/<scheme>`, A21; a stage 12b follow-up): closed and removed, the tool's text naming
  `authentication_schemes/...` (`NodeInspector`, the required build).
- `ignore_dse_peer_workloads`: decision 3j.
- 3dx: the example refusal without "(the rollback procedure of the runbook)" (C6, P16), and the override logged at
  every start (`Dse6AccessControlCheck.warnOfTheOverridesSet`, P16's review), where it said "at every start where it
  drops something (or where a read fails)".
- 3dy (2026-10-30): the refusal for a `rows/…` resource granted permissions, where it said a `rows/…` resource: a row of
  a `rows/` resource without permissions grants nothing (`Dse6AccessControlCheck`, as P16 opened it; P23's
  `SchemaInspector` reads it the same way).
- 3dz (2026-10-30, awaiting the upgrade owner's approval): the new section 4, internode encryption without a
  plain-text retry towards DSE nodes (`s1-tls-fallback` above; P18's follow-up, `plan/patches.md` 7.1.33 and 7.2.21;
  streaming kept, 7.1.41).

### `OVERVIEW.md`

- Section 6: the separate test lab is the collector's (A34 to A58 on DSE 6.9.26); the team's own lab, the DSE 6.8.65
  development runs; "the first lab run with the synced build, on DSE 6.8.65, is next" was L04 (done on 2026-10-20, a
  local run, not credited: 3cu).
- Section 8: the in-JVM tests of the `net/` rule (§1 of `plan/stages.md`): `MessageForwardingTest`, `GossipTest` and
  `NativeMixedVersionTest`; the pull request that carries the general documents: decision 3cw. "The code rounds of
  2026-10-21" not counted: stage 15 (a)'s next code round (fork PR #64) and its A60 code round (fork PRs #65 to #67).
- Section 6, "The build": the release the runbook requires, and the validated results taken with development
  builds of this work, where it said "earlier builds" and "the build the runbook requires": 3dc. Section 8's "as of
  2026-10-20" dates the measurement of the code, not a build, and stays (2026-10-21 since 3dd, below).
- 3dd: section 5's TDE item "Out of scope of this version", where it said "TDE support in the upgrade is planned
  ([plan/stages.md](plan/stages.md)) but parked for now" (3ck), and its scale item "out of scope of this
  version", where it said "deferred" (3ak); section 6's new item "Out of scope of this version" (TDE and KMIP,
  the docker-based upgrade tests of stage 13, scale; the owner's scope of 2026-10-21), "scale" out of its "Not
  validated" item, and the runbook line's "some of its wording awaits the upgrade owner's confirmation" (3dc) and "and
  the corrections of 2026-10-22 await the upgrade owner's approval" (3dd).
  Section 8's counts measured again as of 2026-10-21, after the code rounds of that day (fork PRs #64 to #68: the
  preflight tool, `MetadataCollector`, their tests): `MetadataCollector` and `MetadataCollectorDse6Test` in group 6,
  the preflight's three classes and three tests in group 12, `InternodeCompatibilityModeToolTest` in group 2; the
  merge base with `main-5.0` is `de679319333`, as on 2026-10-20.
- 3de: the runbook line says that the upgrade owner approved version 2.2 on 2026-10-21 and 2026-10-22, its corrections
  of 2026-10-22 included, where it said that some wording awaited the owner's confirmation and the corrections the
  owner's approval. The memtable pin out of section 6 ("The build": "Its default memtable is pinned to
  `TrieMemtableStage2`, as HCD 2.0's packages (docker images and tarball) are."), out of group 2 of section 8 ("and the
  default memtable pin", and "The default memtable changes for every node that uses the shipped `conf/cassandra.yaml`;
  it can be its own small pull request.") and out of "How `NONE` mode stays unchanged" ("The one change for every node
  is the default memtable of the shipped `conf/cassandra.yaml`, pinned to `TrieMemtableStage2` as HCD 2.0's packages
  are."): the owner, "ignore the trie_stage2 in the RUNBOOK, it is not relevant to this work". Section 8's counts
  measured again as of 2026-10-22, after the second sync with `main-5.0` (fork PR #70): the merge base is `890bab186fb`;
  the one line more is `1eea19b1095`'s rewrap of `withoutTocRemedy`'s javadoc, in group 12. Section 8's "the code-only
  view of this work is to carry" now "carries": 3cw, done on 2026-10-22.
- 3dg: section 8's counts measured again as of 2026-10-22, after the third sync with `main-5.0` (fork PR #74): the
  merge base is `8cccc5f3ed9`; the counts are unchanged, the merge bringing upstream code only; "after the second merge
  of `main-5.0`" now "after the third merge".
- 3dn: section 8's counts measured again as of 2026-10-28, after the fourth sync with `main-5.0` (fork PR #76) and
  the split's first fixes (`cacea6614f`): the merge base is `b8bdd16490`; `DseReadGuard` (+7) in group 10 and its
  `Dse6ReadGuardTest` (+123); `.build/build-rat.xml` (+1) in group 14 and, there too, P00's two new tests,
  `Instance` (+13), `Dse6DialectSmokeTest` (+47) and `DseDialectTestBase` (+5); `DseFixtures` (+18) and
  `DseFixturesTest` (+386) in group 1; `V11SerializationAuditTest` (+91) in group 4; `DseBatchlogReplayTest` (+30) in
  group 6. "after the third merge of `main-5.0`" now "after the fourth merge".
- 3do: section 6's runbook line names the correction of 2026-10-28 (appendix A.8), which it did not name before, and its
  approval the same day, as the status block of `RUNBOOK.md` does. Section 8's counts measured again the same day, after
  P02's fixes reached the integration branch (`32dad18ee3`; the merge base is still `b8bdd16490`): `DseCompat` (+30,
  mostly the two helpers of cleanup C5), `InternodeCompatibilityMode` (+1) and the two yaml files (+2 each) in group 2,
  with the new `DseCompatTest` (+188); `DseDialectVersions` (−32, the helpers moved out) and `DseDialectVersionsTest`
  (−14, its release-version test moved to `DseCompatTest`) in group 3; `DseTransactionLogs` (+6) in group 6;
  `CompatStatus` (+6) and `CompatStatusTest` (+42) in group 13.
- 3ds: section 3, "It keeps the way back open" (the rollback restores DSE's node metadata, if HCD 2.0 moved it, from
  the copy taken with the snapshot), and section 4's item 3 (the copy of DSE's node metadata at the snapshot).
- 3ds: section 6's runbook line says that the corrections of 2026-10-28 were approved the same day (3dr's "await the
  upgrade owner's approval" gone), names the copy of DSE's node metadata directory added that day at the upgrade
  owner's request (not validated), and the check at every rollback and the stop at every refusal of A.2, which await
  the upgrade owner's approval.
- 3dt: section 6's runbook line says that the check at every rollback and the stop at every refusal of A.2 were
  approved the same day, where it said that they awaited the upgrade owner's approval. Section 8's counts measured
  again the same day, after P05's and P06's fixes reached the integration branch (`fcbe601220`, and `3a0f434853`
  merged as `ff43ae87d1`; the merge base is still `b8bdd16490`): `DsePeersRecord` (+57) in group 3 with
  `DsePeersRecordTest` (+132); `NoopIndex` (+29/−1) in group 5 with `Dse6IndexClassesTest` (+51);
  `CassandraAuthorizer` (+52) and `Resources` (+1) in group 8 with `CassandraAuthorizerDseRowsTest` (+190) and
  `ResourcesTest` (+17, a test file more); `StartupChecks` (+16) and `DseUpgradeMarker` (4 lines fewer) in group 11
  with `Dse6StartupChecksTest` (+178) and `Ec2Snitches` (+3); `MessagingServiceMBean` (+4),
  `MessagingServiceMBeanImpl` (+2) and `CompatStatus` (+5) in group 13 with `CompatStatusTest` (+6). The owner's
  feasibility report on DSE 5.1, on the integration branch only, is under `docs/` and is not counted. "after the fourth
  merge of `main-5.0` into this work" now ends "and the review fixes of the first pull requests". Section 6's runbook
  line also names the reference's correction of how DSE stores `MODIFY` and the same in `SECURITY.md`, awaiting the
  upgrade owner's approval (`plan/patches.md` 7.2.6).
- 3du: section 6's runbook line says that the reference's correction of how DSE stores `MODIFY`, and the same in
  `SECURITY.md`, were approved the same day (`plan/patches.md` 7.1.17), and names the reference's correction of
  2026-10-29 on the hints conversion lines, awaiting the upgrade owner's approval (7.2.7, not validated). Section 8's
  counts measured again on 2026-10-29, after the fixes of P06's second commit, P07 and P08 reached the integration
  branch (`13ff7f38fe` merged as `888ed3cdd3`, then `f0b3a45ce2`, `4afe9872c5` and `164fb26700`; the merge base is still
  `b8bdd16490`): group 1 gains the 354 files of P07's DSE view fixtures (+3,638) and the README's new section (+131);
  group 4 `DseViewHiddenColumns` (+49), `DseViewHiddenColumnCatalog` (+16), `UnfilteredSerializer` (+6),
  `SerializationHeader` (+1) and `DseViewWireFormat` (+1), with `DseViewHiddenColumnCatalogTest` (+522) and
  `DseViewUpdatesFixtureTest` (+687), two test files more, `DseViewHiddenColumnsTest` (+252) and `DseViewWireFormatTest`
  (145 lines fewer); group 6 `DseHintsConverter` (+286), `CommitLog` (+6) and `HintsDispatcher` (+1), with
  `DseHintsConversionTest` (+465), `CommitLogSegmentManagerCDCTest` (+39), `DseReplayedSegmentTest` (+11),
  `DseCommitLogReplayTest` (+2), `DseHintsContentTest` (+2) and `DseHintsFileTest` (one line fewer); group 8
  `CassandraAuthorizer` (+4) and `Dse6AccessControlCheck` (+1), with `CassandraAuthorizerDseRowsTest` (+7); group 14 the
  in-JVM `Dse6ViewStartupTest` (+146, a test file more) and `DseDialectTestBase` (+1). 210 binary files more (442 in
  all). "as of 2026-10-28" now "as of 2026-10-29". Then P09's fixes (`fe3d4a2b43`, the integration branch fast-forwarded
  to it): group 11 `Dse6SaiVersionPin` (2 lines fewer) with `Dse6SaiVersionPinTest` (+19); group 13 `CompatStatus` (one
  line fewer); group 14 `Dse6ModeSmokeTest` (+1). The totals: 151 main files, +22,117/−541; 838 test files,
  +57,008/−290; 989 files, +79,125/−831.
- 3dv: section 6's runbook line says that the correction of 2026-10-29 on the hints conversion lines was approved the
  same day, with a check, added at the upgrade owner's request, that DSE does not compress its hints files
  (`plan/patches.md` 7.1.22, not validated). Section 8's counts measured again on 2026-10-29, after the fixes of P07's
  follow-up and of P10 reached the integration branch (`e7cffb093c` and `5cb1a69636`, the integration branch
  fast-forwarded to each; the merge base is still `b8bdd16490`): group 3 `OutboundConnection` (+1); group 4 `Message`
  (+34, two lines more removed), `DataLimits` (+6, two lines fewer removed) and `InetAddressAndPort` (+1), with
  `Dse6RefusedVerbTest` (+47), `MessageTest` (+57, one line fewer removed), `DataLimitsTest` (+17),
  `V11SerializationAuditTest` (+13), `ColumnFilterTest` (+8) and `DseForwardFromCaptureTest` (one line fewer); group 6
  `DseHintsAcknowledgementTest` (one line fewer); group 10 `DseReadGuard` (+24) and `StorageProxy` (one line fewer),
  with `Dse6ReadGuardTest` (+7); P07's comment in `Dse6ViewStartupTest` (group 14) changes no count. The totals: 151
  main files, +22,182/−541; 838 test files, +57,155/−289; 989 files, +79,337/−830.
- 3dw: section 8's counts measured again on 2026-10-29, after the fixes of P11, P12, P18 and P13 reached the
  integration branch (`c6debdf154`, `07c80efda5`, `5c5f10067d` and `20d642a147`, the integration branch fast-forwarded
  to each; the merge base is still `b8bdd16490`; the owner's skill and its tests are under `.bob/`, not counted): group
  2 `DseCompatTest` (+3); group 3 `DsePeers` (+58), `OutboundConnection` (+32), `HandshakeProtocol` (+27),
  `InboundConnectionInitiator` (+10), `DseDialectVersions` (+7), `MessagingService` (+6), `FrameDecoderLegacy` (+5),
  `FrameDecoderLegacyLZ4` (+4), `OutboundConnectionInitiator` (+4) and `OutboundConnectionSettings` (+3), with
  `DseHandshakeTest` (+241), `DseDialectVersionsTest` (+157), `DseTlsPortsTest` (+80), `FramingTest` (+48),
  `LegacyLZ4FramingTest` (+47) and `DseLegacyLZ4ConnectionTest` (25 lines fewer); group 6 `DseCommitLogReplayTest`
  (+1); group 9 `DseGossipStates` (+3), `GossipDigestAckVerbHandler` and `Gossiper` (+1 each), `DseEchoRetries` and
  `VersionedValue` (one line fewer each), with `DsePeerGossipTest` (+41), `DseGossipTest` and `GossipMessages` (+20
  each) and `EndpointStateIndexStatusTest` (+1); group 11 `CassandraDaemon` (+3, the call of P12's WARN); group 13
  `CompatStatusTest` (+66); group 14 `build.xml` (+8) and `.build/run-tests.sh` (+7), with `Dse6DialectSmokeTest`
  (+53), the in-JVM `Dse6InternodeTlsPortTest` (+38), `DseDialectTestBase` (+30), `test/bin/build-hcd12-dtest-jar.sh`
  (+12), `TwoDataCenters` (+1), `Dse6GossipTest` (18 lines fewer), `Dse6RollbackArtefactsTest` (4 lines fewer),
  `MixedModeForwardingTest` and `MixedModeHintsTest` (one line fewer each); group 14's risk now says that the
  `jvm-dtest` split leaves out the new tests that start HCD 1.2 nodes. The totals: 151 main files, +22,359/−541; 838
  test files, +57,965/−289; 989 files, +80,324/−830.
- 3dx: section 3's exception for a DSE node gone for good (P15, `plan/patches.md` 7.1.32), and section 6's runbook line
  on the additions of 2026-10-30, awaiting the upgrade owner's approval. Section 8's counts measured again on
  2026-10-30, after the fixes of P19, P14, P15, P20 and P16 and the restack reached the integration branch
  (`e19fe7d865`, `8893a373d2`, `1cb0c68c4b`, `9bdd59de4d`, `1751a64229` and `703b9d6d6f`, the integration branch
  fast-forwarded to each; the merge base is still `b8bdd16490`; the skill change `0111d9ac94` is under `.bob/`, not
  counted), "as of 2026-10-29" now "as of 2026-10-30": group 2 `CassandraRelevantProperties` (+6); group 3
  `DsePeersRecord` (+43) and `DsePeers` (+6), with `DsePeersRecordTest` (+40) and the new `DsePeersRecordDrainTest`
  (+79); group 4 `DseViewWireFormat` (+10) and `DseViewHiddenColumnCatalog` (+1), with `ColumnFilterTest` (+33),
  `DseViewWireFormatTest` (+7), `DseViewHiddenColumnCatalogTest`, `DseViewHiddenColumnsTest` and
  `DseViewUpdatesFixtureTest` (+2 each); group 6 `BatchlogManager` (+94, one line more removed) and `PaxosRows` (+10,
  one line fewer removed), with `DseBatchlogReplayTest` (+341), `BatchlogManagerInterceptorTest` (+36) and
  `DsePaxosRowsTest` (+31); group 7 `DseSystemKeyspaces` (+3), with the new `StorageServiceDse6SystemKeyspacesTest`
  (+112) and `DseSystemKeyspacesTest` (+90); group 8 `Dse6AccessControlCheck` (+97) and `CassandraAuthorizer` (+1), with
  `Dse6AccessControlCheckTest` (+166); group 9 `Gossiper` (one line fewer); group 10 `DseUpgradeGuards` (+223),
  `DefaultSchemaUpdateHandler` (+30), `StorageService` (+9), `PrepareMessage` (+1) and `SSTableImporter` (one line
  fewer), with `Dse6UpgradeGuardsTest` (+356), `Dse6SchemaExchangeTest` (+120) and the new
  `DseUpgradeGuardsWithoutMessagingTest` (+64); group 13 `CompatStatus` (+3), with `CompatStatusTest` (+10); group 14
  the new in-JVM `Dse6LostDseNodeTest` (+292), `Dse6SystemKeyspacesTest` (+66), `Dse6GuardsTest` (+27),
  `MixedModeMaterializedViewTest` (+13), `DsePaxosStateTest` (+2), `DseBatchlogStateTest` and `Instance` (+1 each). The
  totals: 151 main files, +22,894/−541; 843 test files, +59,858/−289; 994 files, +82,752/−830. Then P17's fixes
  (`c5f79d64e4`, fast-forwarded): group 5 `SecondaryIndexManager` (+1) with `Dse6NonCoreTracesTest` (+2); group 13
  `MessagingServiceMBean` (+2) and `CompatStatus` (one line fewer); group 14
  `Dse6GuardsTest` (2 lines fewer). The totals: 151 main files, +22,896/−541; 843 test files, +59,858/−289; 994 files,
  +82,754/−830.
- 3dy: section 6's runbook line names the corrections of 2026-10-30 for the preflight tool (its texts without runbook
  sections, its new checks of compressed DSE hints files and of the age of the reports, the 24-hour validity of a
  rollback's reads, the snapshot named `pre-hcd-<timestamp>`), awaiting the upgrade owner's approval; section 7 says
  that the aggregate takes reports written at most 24 hours before it. Section 8's counts measured again against
  `b8bdd16490`, after the fixes of P22 to P25 and P21 reached the integration branch (`d040ecca9f`, `84dc15e9ea`,
  `74c0c885c7`, `ed17b13c51`, `612b479b15`, each a fast-forward): group 12 +586 in its main files (the
  `tools/dsepreflight` classes and `tools/bin/dsepreflight`; `nodes/DseNodeRecord`, in group 5, changed six lines and
  keeps its count) and +979 in its tests, with one test file more, `hints/HintsDescriptorBytes` (+46, the helper of the
  check of the hints files' headers, counted with the preflight's tests); group 14 +3 (the comments of the two-DC
  tests). The totals: 151 main files, +23,482/−541; 844 test files, +60,840/−289; 995 files, +84,322/−830.
- 3dz: section 3's exception for a node gone for good, DSE or HCD 2.0 (P15's follow-up), and section 6's runbook line
  on the corrections of 2026-10-30, awaiting the upgrade owner's approval. Section 8's counts measured again against
  `b8bdd16490`, after the follow-ups of P20, P18 and P15 and P26 reached the integration branch (`cdfe5b5737`,
  `a47965428c`, `a19d77fdaa`, `c033c63435`, each a fast-forward from the merge of 3dy's documents, `a534eda18a`); "as
  of 2026-10-30" stays (the code of that day): group 1 `DseFixtures` (+107); group 2 `CassandraRelevantProperties`
  (+7); group 3 `DseTlsPorts` (+111), `OutboundConnection` (+6, two lines more removed) and the new main file
  `streaming/async/NettyStreamingConnectionFactory` (+5), with the new `DseTlsFallbackTest` (+513); group 4
  `DseViewWireFormat` (+120), `DseViewHiddenColumnCatalog` (+38), `Columns` (+13, now named in the group's main code)
  and `SerializationHeader` (+2), with `DseViewWireFormatTest` (+159); group 6 `BatchlogManager` (+6) and
  `DseHintsConverter` (+1), with `DseBatchlogReplayTest` (+191), `DseCommitLogReplayTest` (+150) and
  `DseHintsConversionTest` (+150); group 10 `DseUpgradeGuards` (+89) and `StorageService` (+3, one line more removed),
  with `Dse6UpgradeGuardsTest` (+211); group 11 `StartupChecks` (+27), with `Dse6StartupChecksTest` (+42); group 14 the
  new in-JVM `Dse6StoredViewUpdatesTest` (+192) and `Dse6LostNodeOfThisSoftwareTest` (+113), `Dse6LostDseNodeTest`
  (+55) and `Dse6GuardsTest` (+3). `UnfilteredSerializer` and `DseDialectVersions` changed lines without changing their
  counts. Group 3's description and risk name the refusal of the plain-text retry and the streams, group 4's the view
  updates DSE stored. Then P22's remedy (`2b49cfe285`, fast-forwarded): group 12 `NodeInspector` (+5), with
  `DsePreflightTest` (+24); then the TDE texts (`57a86d1e49`, fast-forwarded, then merged as `e3750a9afb`): group 12
  `NodeInspector` (+16), with `DsePreflightTest` (+43). The totals, at `57a86d1e49`: 152 main files, +23,931/−544; 847
  test files, +62,793/−289; 999 files, +86,724/−833.

### `PREFLIGHT.md`

- `INTERNODE_TLS`'s message "also says what the lab validated": the lab rounds of the header's Validated matrix; now
  "what is validated".
- `SSTABLE_WITHOUT_TOC` and `MIXED_PHASE_MARKER`: the texts of the required build since stage 15 (a)'s A60 code round
  (fork PRs #65 to #67; A60 Q60.4, 3da, 3db), so the rows no longer note an older text; the approval note of the
  `TOC.txt` correction removed by 3db; `SSTABLE_WITHOUT_TOC`'s remedy column asks for the line for every such sstable of
  the table, as the remedy does since PR #65.
- 3dd: `SSTABLE_WITHOUT_TOC`'s remedy column in the words of the remedy since the A61 code round (fork PR #68): both
  lines in `system.log` or its archives, no `debug.log` and no "its log level not checked" (A61); `TDE_TABLE`'s "out
  of scope of this upgrade", the words of its `system_info_encryption` finding, where it said "for now".
- 3dv: section 6, a row for `hints_compression` unset in DSE's `cassandra.yaml`, which the tool does not read
  (`plan/patches.md` 7.1.22).
- 3dy (2026-10-30): every new or changed finding of P22 to P25 (`HINTS_COMPRESSION`, `HINTS_UNREADABLE`, `STALE_REPORT`,
  `NOT_A_FILE_SKIPPED`, the strict `UNREADABLE_REPORT`, `NODE_BLOCKED`'s "nodes not ready", `MIXED_TOOL_BUILDS`'s
  release, `UNREADABLE_SCHEMA`'s `big` sstables and remedy, `ROW_LEVEL_ACCESS`'s empty `rows/` rows,
  `LIVE_UNAVAILABLE`'s `-pwf`), the JSON key `upgrade_steps` with its labels and `access_controls` with its two keys,
  the rollback report's `valid_until`, the usage as `--help` prints it (the spacing of P24 and P25), the options of the
  aggregate mode, the rollback mode's problems, trie-only reading and 24-hour validity, `pre-hcd-<timestamp>`; section 6
  loses the row of `hints_compression`, which the tool now checks. Sources: the tool at `612b479b15`, equal to P25's
  branch (`52af03c110`); the blocking of `HINTS_COMPRESSION` with the check of the headers and of `STALE_REPORT` with
  its limits marked as confirmed by the upgrade owner ("P22: block", "P24: yes": `plan/patches.md` 7.1.40).
- 3dz (2026-10-30, awaiting the upgrade owner's approval; not validated): DSE encrypts its hints files with `dse.yaml`'s
  `system_info_encryption`, through its encrypting compressor (`EncryptingLZ4Compressor`), which the header records as
  the hints compression, and decrypts them with the key the header names, from its key provider: read in DSE 6.9.26's
  jars (7.2.19), where the documents said `transparent_data_encryption_options`. The remedy as P22's amended commit
  words it (`180569f3ab`; on the integration branch `2b49cfe285`): both settings, the restart, the key kept in place,
  the wait. The rows of `HINTS_COMPRESSION` and `HINTS_UNREADABLE` take the tool's new texts ("compressed or
  encrypted"); the row of `TDE_COMMITLOG` said that the tool's message wrongly named the hints, and the row of
  `TDE_TABLE` added the restart and the hints encrypted before, which its remedy did not name (the owner's question
  7.2.22).
- 3dz (2026-10-30, the owner's decision 7.1.42; not validated): the rows of `TDE_COMMITLOG`, `TDE_TABLE` and
  `HINTS_COMPRESSION` follow the texts of P22's follow-up (`d99b74159b`; for the integration branch `57a86d1e49`):
  `NodeInspector`'s `TDE_COMMITLOG` (the commit log only, the keystore kept for the restart's replay), `TDE_TABLE` for
  `system_info_encryption` (`SYSTEM_INFO_ENCRYPTED_TABLES`, the commit log, saved caches and hints files; the remedy's
  order with `SYSTEM_INFO_REWRITE`) and the two remedies of `HINTS_COMPRESSION`; what the setting encrypts read in the
  code of DSE 6.8.65 and 6.9.26 (the callers of `CompressionParams.forSystemTables`, `DseDaemon.maybeEncryptCommitLog`,
  `maybeEncryptHints` and `maybeEncryptSavedCache`). The runbook's section 0, section 1 and appendix B and the reference
  follow.
- 7.1.47 and L07 (2026-11-01, awaiting the upgrade owner's approval; unit tests only, but for the warning of
  `SYSTEM_AUTH_REPLICATION`, run by L07): the new row of `KEYSPACE_REPLICATION` (P23's fourth follow-up `681ce4c6ce`,
  integration `752d025a58`); the row of `SYSTEM_AUTH_REPLICATION` says that a missing `nodes/peers` is read as no peer,
  where it said that DSE always writes both files, that its check covers a file being rewritten, and that the other
  keyspaces are checked by `KEYSPACE_REPLICATION`, its mark now the validated warning; the row of `INSPECTION_ERROR` its
  warning for the check of `KEYSPACE_REPLICATION`; the row of `UNREADABLE_INPUT` the cases of `nodes/peers` changed or
  left half written, and the row of `PENDING_HINTS` its info then; the row of `SYSTEM_AUTH_REPLICATION` the mixed-phase
  caveat of its remedies when `nodes/peers` cannot be read or trusted; the labels of `upgrade_steps` the step
  "Replication of the other system keyspaces"; the table of what the tool does not check, those keyspaces when one data
  center is known at most and the data centers of the nodes are not all known, when their check failed
  (`INSPECTION_ERROR`), and, with several known, the data centers not known; the new row of `NO_PEERS_FILE` (a missing
  `nodes/peers` read as no peer, from L07), with its sentence in the row of `SYSTEM_AUTH_REPLICATION`; the texts of the
  `Hints` step (every part pointing to `PENDING_HINTS`, the hints directory not listed) and of the step "Replication of
  the other system keyspaces" (`incomplete, see INSPECTION_ERROR`, the keyspaces whose replication cannot be read); the
  header of the screen report (the number of peers `none (no nodes/peers file, see NO_PEERS_FILE)` or `not used (see
  UNREADABLE_INPUT)`); from the review of the restack of P24 and P25, the aggregate's new row `NO_PEERS_RECORDED` and
  its line in what `READY` needs (P24's second commit `d669269300`, integration `8277572289`), and the rollback's
  `NEEDS_ATTENTION` row, a `nodes/peers` not trusted (P25's second commit `a79c1783f5`, integration `b7b3ed7e31`).

## The Header history of the reference before version 2.1

Kept here word for word, as it stood at `440741367b9`, its three bold labels made headings (the reference's Header
history is now a short version history without ids).

The Version and Status rows of this text's header, word for word, with a paragraph per revision.

### Version

1.0, the first version (stage 12 of `plan/stages.md`), 2026-10-06;

revised 2026-10-07 (internode TLS, EC2 names, the hint window, the seeds symptom, the schema-pull counts; then the hint
window by DSE release; then the required DSE release and KMIP; then no lab run on DSE 6.8.66);

revised 2026-10-08 after the approval (internode TLS validated in one data center, DSE's legacy TLS port on DSE 6.9 and
the rollback with internode TLS, decision 3ab; the flag drop, F3 and the user-table NodeSync procedure validated on DSE
6.9.26, with the NodeSync facts of section 1 item 6; the schema-pull counts); then decision 3ac (the NodeSync flag off
on DSE's own tables too, regular repairs after the upgrade, the client port steps of a rollback with internode TLS
confirmed); then a dated note in appendix A.11 on the aggregate of stage 14's build; then the results of the collector's
lab round A48 (a rollback with internode TLS on DSE 6.9.26 with DSE's legacy TLS port, and one without it while another
node stayed upgraded); then decisions 3ad to 3af (DSE's legacy TLS port required with internode TLS on DSE 6.9, T2's
two-minute wait accepted, the DSE restarts after the last rollback only when refusals appear); then decisions 3al and
3am (DSE's handshake ERROR lines at a rollback expected; the preflight blocks internode TLS on DSE 6.9.7+ without DSE's
legacy TLS port, in builds with stage 12b's code round of 2026-10-08);

revised 2026-10-09 with the results of the collector's lab round A50 (after the last rollback with DSE's legacy TLS
port: the signs that call for the DSE restarts corrected, and the repair step made precise; a rollback without it: after
one DSE restart the other DSE node recovered by itself, so T2 waited after the first restart); then decisions 3an and
3ao, the same day (the waits and the signs replaced: T2 a rolling restart of the other DSE nodes behind a health gate
with a 10-minute stop-and-report timeout, without decision 3ae's fixed wait; after the last rollback with internode TLS
on DSE 6.9, every DSE node restarted the same way in every case before any repair or other operation, replacing decision
3af);

**version 1.1, 2026-10-10: one or more data centers** (stage 14 of `plan/stages.md`, the stage 14 audit's section 8
applied: the collector's two-data-center rounds on DSE 6.9.26, A49 without internode TLS and A51 with
`internode_encryption: dc` and the rollback's Paxos steps, and our development runs on DSE 6.8.65; decisions 3ai, 3aj,
3ar and 3at; the upgrade owner's answers of 2026-10-10, decisions 3au to 3ax: the revision applied with the items not
run listed as not validated, the restarted DSE node's client port added to the restart gate, T2 restricted in every
topology to the DSE nodes that still show the rolled-back node `DN` at their turn, and with several data centers a DSE
node of another data center restarted first);

**version 1.2, 2026-10-12: large clusters** (A52, decisions 3az to 3bb): the rollback's T2 and restart gate written for
an operator of a large cluster, T2's list read from the rolled-back node's own view once it has joined, the gate reading
two views and the clients' errors instead of every node's view; then T2's restart only for the DSE nodes the rolled-back
node's echo reset does not free (A53, decision 3bc); then, on 2026-10-13, section 3b step 6c: an upgraded node shown
`DN` by another upgraded node with current gossip, what to collect and the restart that clears it (A54, decision 3be);
then, on 2026-10-14, step 6c with A55's lab round on a build with decision 3be, the rolled-back node's handshake ERROR
lines counted as at most one per upgraded node (A54's window logs), and, in "Stopping a node", a read refused at
`disablebinary`, a read timed out at a replica's drain and a timed-out request told apart from a refused one (A55); then
the same day, the header's Status and "Not validated" rows brought up to date with A54's run of T2 as written, at the
owner's approval of this version (decision 3bh); then the same day, "Starting an upgraded node while other replicas are
down": `dse_restrictions_local_check_only` is no remedy for `system_auth` on `SimpleStrategy` with several data centers,
and can miss a grant this node does not replicate; the rack rule and replication factors 1 and 2 credited to the in-JVM
tests in section 0 and "Not validated" (stage 14's in-JVM tests); then the same day, M2 and M3 across data centers with
one product in each credited to A56 in the header's "Validated" and "Not validated" rows, section 0 and appendix C, and
the frequency of decision 3t's write timeout updated (these changes, made on 2026-10-14 after decision 3bh, approved by
the upgrade owner the same day: decision 3bk);

revised 2026-10-15: the build requirement is the whole work as of 2026-10-15, so it includes decision 3be's echo change
of 2026-10-13 and the reading of the pre-4.0 message params within their declared length, in the header's "Build
required", "Validated", "Not validated" (decision 3be's lab check by A55), "Status" and "Version" rows, section 1's
"Build requirement", the rollback's step on `--paxos-rollback` and the passage on upgraded nodes shown `DN` (approved by
the upgrade owner on 2026-10-15: decision 3bl); then the same day, the collector's lab round A57 credited: internode TLS
`rack` across two data centers on DSE 6.9.26, through the second data center's upgrade, the last node with DSE's legacy
TLS port on and the flag drop, and M2 and M3 with a data center running both products, in the header's "Scope",
"Validated" and "Not validated" rows, "The procedure in brief", section 0 (with a node's connection to itself, plain
under `rack`, and the frequency of decision 3t's write timeout), section 1 (DSE's legacy TLS port, and the preflight's
text on what is validated), section 3b step 3 and appendix C, with the levels of A57's writes and clients, and the DSE
nodes' connections to the upgraded nodes' `storage_port` from another rack credited as encrypted, by the upgraded nodes'
logs read after A57's review; then the same day, section 3b step 3, with a cross-reference in section 0: `storage_port`
kept as DSE's, the same on every node, and the "Not validated" row and section 0 with DSE's compression rule seen in
A57's logs (the changes of 2026-10-15 made after decision 3bl, this clause and the one before it, approved by the
upgrade owner the same day: decision 3bm);

revised 2026-10-16 with the collector's lab round A58: JDK 17 and the unpacked HCD 2.0 put on the node before it is
taken out of service, a way back to DSE after a failure between the drain and HCD 2.0's first start, and A58 credited
(internode TLS `all` across two data centers on DSE 6.9.26 through the second data center's upgrade, the last node with
DSE's legacy TLS port on and the flag drop; the DSE nodes' connections to the upgraded nodes' `storage_port`, and a
node's connection to itself, encrypted under `all`; a DSE coordinator's write failing at once behind an upgraded
forwarder; the first lab round on a build that meets the build requirement) in the header's "Build required", "Scope",
"Validated" and "Not validated" rows, "The procedure in brief", section 0, section 1 (the build requirement, DSE's
legacy TLS port and the paragraph on the preflight's text) and appendix C (these two changes as first proposed approved
by the upgrade owner the same day: decision 3bo); then the same day, after their review, their text revised: the staging
moved to section 3, before 3a, with a rule for DSE's JDK; the way back, retitled "A failure after the drain, before HCD
2.0 starts" and written as four numbered sub-steps, its checks skipped when HCD 2.0 is not on the node, otherwise
judged, before anything is copied onto the node, on the evidence that HCD 2.0 has not started since the drain (the
unit's journal, HCD 2.0's log files and their last dated lines, the upgrade marker's text, three preflight findings,
with the preflight check run from a scratch copy of the tarball, its own report file and its failure to inspect told
apart, a wrong commit log or metadata directory included), DSE stopped before any check if the failure left it running,
each check tied to the drain's UTC time written down at step 2, DSE's JDK and `JAVA_HOME` checked before DSE starts,
ending with HCD 2.0 refused on the node and `hcd` disabled, both checked with `systemctl` without starting it, and DSE's
drop-in gone (`RefuseManualStart=no`), the scratch copy removed, the step 1 snapshot cleared and section 4's "Time
limit" named; the unit of HCD 2.0 enabled in step 4 instead of step 3; section 3b step 3 (nothing installed there unless
it is missing, then from the tarball files only; the DSE drop-in checked with `systemctl show`, not by starting DSE; HCD
2.0's log directory its own; section 4 step 4's check of `rolled-back.conf` the same way; the tarball file kept on the
node until it is upgraded; internode TLS validated in two data centers with `dc`, `rack` and `all`); the diagrams and
"The procedure in brief" with the way back; the wording of A58's credits (approved by the upgrade owner the same day:
decision 3bp); then the same day, after stage 14's code follow-ups: section 3b step 3's `storage_port` rule rests on the
upgraded node alone, which gives every address of a pre-4.0 message its own `storage_port` (the reason that DSE dials
every peer on its own `storage_port` removed: with internode TLS DSE 6.8.65's code dials `ssl_storage_port` on every
connection it encrypts, and DSE 6.9.26's on one it encrypts to a peer below DSE 6.9.7), section 0's internode TLS item
worded to match, section 1's paragraph on the preflight's text with a later build's `INTERNODE_TLS` text, and the
aggregate's blocking `MIXED_STORAGE_PORTS` in appendices A.11 and B (these four corrections approved as proposed by the
upgrade owner the same day, before their review: decision 3bs); with them, the check by hand for the required build,
which does not have `MIXED_STORAGE_PORTS`, A.11's note on `INTERNODE_TLS`, section 0's wording of the TLS ports and
"with or without internode TLS" in section 3b step 3, written beyond the corrections (confirmed by the upgrade owner on
2026-10-19: decision 3bt);

revised 2026-10-19, after stage 14's second code round: the build requirement raised to the whole work as of 2026-10-19,
in this row's "Build required", section 1's "Build requirement" and the credits that name it, so the `INTERNODE_TLS` and
`MIXED_STORAGE_PORTS` texts of section 1 and appendix A.11 come from the required build (decision 3bu); DSE's reading of
`storage_port` and its use of `-Dcassandra.storage_port` verified on DSE 6.9.26 and DSE 6.8.65 (L01, runs on a
development machine) in appendix A.11; the check of DSE's JVM options for `-Dcassandra.storage_port` required in A.11
and appendix B, and A.11's check by hand kept for what the tool cannot see, the JVM options and the port DSE listens on
(`Starting Messaging Service on <address>:<port>`; with DSE 6.8 under `internode_encryption: all`, which listens on
`ssl_storage_port` only, the JVM options alone: written beyond R4's words, as are the reading of the rotated archives
and the comparison of the line whose port is not `ssl_storage_port`, all three confirmed by the upgrade owner on
2026-10-19: decision 3bx); the preflight aggregate's blocking `MIXED_STORAGE_PORTS` in "Not validated" (approved by the
upgrade owner the same day: decision 3bw); then the same day, A.11's check by hand run on DSE 6.9.26 and DSE 6.8.65
(L02, runs on a development machine): checks (1) and (2) (check (1) as the user who runs DSE, not as root), the rotated
archives (DSE 6.9.26) and DSE 6.8 under `internode_encryption: all` credited to L02, and the lines DSE 6.8 writes with
`dc` or `rack` verified, two at one start, `ssl_storage_port`'s then `storage_port`'s (approved by the upgrade owner the
same day: decision 3by);

revised 2026-10-20: the build requirement moved to the whole work as of 2026-10-19, after its sync with the `main-5.0`
code line, with the default memtable pinned to `TrieMemtableStage2` and two new refusals in `DSE_6`, in the header's
"Build required", section 1's "Build requirement" and the credits that name it, no lab round having run it yet (approved
by the upgrade owner on 2026-10-20: decision 3cd); then the same day, the two refusals' texts in appendix A.1 (a custom
compression selector, `flush_compression` `adaptive` or `none`) and section 3b step 3's note that `flush_compression`
must stay unset, `fast` or `table` (approved by the upgrade owner the same day: decision 3ce); then the same day, after
the collector's answer A59 (DSE 6.9.26's code): the cause of the rolled-back node seen `DN` with internode TLS in
section 6 corrected (at the node's generation change DSE stores the version the node gossiped before, HCD 2.0's 12, over
the one an earlier connection from it gave, and ignores its new version while its state is the dead one, so a connection
from the node that came first does not keep DSE on `storage_port`) and read in DSE 6.9.26's code rather than inferred,
section 4's T2 explanation limited to a node past its dead state, and T2's echo reset qualified: about two minutes after
the first failure only with the defaults of the rolled-back node's `request_timeout_in_ms` and
`echo_attempts_before_reset` (approved by the upgrade owner the same day: decision 3ci); then the same day, with stage
15 (a)'s code round: appendix A.11's check by hand (1) for `-Dcassandra.ssl_storage_port` too
(`cassandra\.(ssl_)?storage_port=`, each option absent or its value equal to the file's `storage_port` or, with
internode encryption, `ssl_storage_port`, the same on every node), its check (2) with a port that an option overrides,
and the quotes of the preflight's `MIXED_STORAGE_PORTS` and node and aggregate `INTERNODE_TLS` remedies in section 1 and
appendices A.11 and B brought up to that round's texts, from a build newer than the build requirement (with A58
follow-up 17's text of what was read in DSE's code), and check (1)'s `-Dcassandra.ssl_storage_port` part in "Not
validated" (approved by the upgrade owner the same day: decision 3ci)

### Status

First version, approved by the upgrade owner on 2026-10-08, then revised the same day with the results of the
collector's lab rounds A44 and A48 and decisions 3ab to 3af, 3al and 3am, and on 2026-10-09 with A50 and decisions 3an
and 3ao;

version 1.1 (2026-10-10) extends it to several data centers (decision 3au), and version 1.2 (2026-10-12) rewrites the
rollback's T2 and restart gate for large clusters (decisions 3az to 3bc; its T2 ran in a lab once as written, A54, its
gate not); 1.1's multi-data-center sections, 1.2's T2 and gate, the 2026-10-13 addition of section 3b step 6c (decision
3be) and the 2026-10-14 changes (step 6c with A55's lab round, the rolled-back node's handshake ERROR lines as at most
one per upgraded node, the read refused at `disablebinary` and the read timed out at a drain in "Stopping a node")
approved by the upgrade owner on 2026-10-14 (decision 3bh), and the changes made after decision 3bh that day ("Starting
an upgraded node while other replicas are down" in section 3, the credits to the in-JVM tests of stage 14 and to A56,
the frequency of decision 3t's write timeout) approved by the upgrade owner the same day (decision 3bk); the restart of
every DSE node after the last rollback stays for internode TLS on DSE 6.9 only, as section 4 writes it (decision 3bi;
without internode TLS, report any failed repair or refusal line there);

the build requirement revised on 2026-10-15 (the whole work as of that date, decision 3be's echo change and the reading
of the pre-4.0 message params within their declared length included) approved by the upgrade owner the same day
(decision 3bl), and the changes made on 2026-10-15 after decision 3bl (the credits to A57, the DSE nodes' connections to
the upgraded nodes' `storage_port` credited by the upgraded nodes' logs, the `storage_port` rule of section 3b step 3,
DSE's compression rule in "Not validated" and section 0) approved by the upgrade owner the same day (decision 3bm);

the two changes of 2026-10-16 as first proposed (JDK 17 and HCD 2.0 put on the node before the drain, and a way back to
DSE before HCD 2.0's first start; A58's credits) approved by the upgrade owner the same day (decision 3bo), and their
text as revised after review approved by the upgrade owner the same day (decision 3bp); the corrections of 2026-10-16
after stage 14's code follow-ups (the reason for section 3b step 3's `storage_port` rule, with section 0's internode TLS
item worded to match, a later build's `INTERNODE_TLS` text in section 1, `MIXED_STORAGE_PORTS` in appendices A.11 and B)
approved as proposed by the upgrade owner the same day, before their review; the text written beyond them (appendix
A.11's check by hand for the required build and its note on `INTERNODE_TLS`, section 0's wording of the TLS ports, "with
or without internode TLS" in section 3b step 3) confirmed by the upgrade owner on 2026-10-19 (decision 3bt), and the
build requirement raised rather than an exception stated (decision 3bu);

the changes of 2026-10-19 after stage 14's second code round (the build requirement as of 2026-10-19, DSE's reading of
the port verified on DSE 6.9.26 and DSE 6.8.65, the check of DSE's JVM options required, A.11's check of the port DSE
listens on, `MIXED_STORAGE_PORTS` in "Not validated") approved by the upgrade owner the same day (decision 3bw), and the
text of that check written beyond R4's words (the rotated archives, the line whose port is not `ssl_storage_port`, the
JVM options alone on DSE 6.8 under `internode_encryption: all`) confirmed by the upgrade owner on 2026-10-19 (decision
3bx); A.11's check by hand run on a development machine at the owner's request (L02) and credited, with the lines DSE
6.8 writes with `dc` or `rack` verified, approved by the upgrade owner the same day (decision 3by);

the changes of 2026-10-20 (the build requirement moved to the synced build of 2026-10-19, the two refusals of that build
in appendix A.1 and section 3b step 3) approved by the upgrade owner on 2026-10-20 (decisions 3cd and 3ce); the changes
of 2026-10-20 after A59 (the cause in section 6 of the rolled-back node seen `DN` with internode TLS, read in DSE
6.9.26's code; T2's explanation; the time of T2's echo reset) approved by the upgrade owner the same day (decision 3ci);
the change of 2026-10-20 with stage 15 (a)'s code round (appendix A.11's check by hand (1) for
`-Dcassandra.ssl_storage_port`, and the quotes of the preflight's remedy texts in section 1 and appendices A.11 and B)
approved by the upgrade owner the same day (decision 3ci). **Not for production** (decision 3q).

### The split

Stage 14b (begun on 2026-10-20, decision 3cj) splits the runbook in two: this file keeps the text above, version 1.2
with R-a to R-e, as the reference, and `RUNBOOK.md` becomes version 2.0, the short operator runbook, "the same procedure
as 1.2 plus R-a to R-e; not for production", approved by the upgrade owner on 2026-10-20 (a decision of
`plan/stages.md`). Changes to this text after the split are logged in `plan/stages.md`, not in this
header.
