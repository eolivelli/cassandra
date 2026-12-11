# DSE 6.9 → CC5 (HCD 2.0, branch `main`) in-place upgrade

This directory holds everything about making a **single-hop, rolling, in-place upgrade** from
DataStax Enterprise 6.9 to this code line (branch `main`, the Cassandra 5.0 based "converged
Cassandra" shipped as HCD 2.0) possible, and about automating it. In both repositories the
branch `main` was called `main-5.0` until 2026-11-14.

**Start here:** [OVERVIEW.md](OVERVIEW.md), the design in one page for readers new to the project.

Status (2026-12-09): **runbook version 2.9 and DSE 5.1 runbook version 1.6, not for production**; the changes since
version 2.2 are in the version history of `RUNBOOK-REFERENCE.md` and in `plan/stages.md` (the latest, decision 3fv:
materialized views are not supported). Version 2.2, as of 2026-11-01: version 2.0, the short operator runbook split from
1.2 (stage 14b) and approved by the upgrade owner (decision 3cp), with the runbook changes R9, R10 and R11 the owner
approved on 2026-10-21 (decision 3cq), the two corrections after A60 (decision 3db), no build date (decision 3dc) and
the corrections after A61 (decision 3dd), all approved (the wording written beyond 3dc and 3dd's corrections on
2026-10-22, decision 3de), and the correction of appendix A.8 of 2026-10-28 (3dn), approved the same day (3do); the
corrections of 2026-10-28 on a start without the compatibility mode and on the import marker's names (3dr), approved the
same day (3ds), and the copy of DSE's `nodes/` at section 3b step 1, put back by section 4 step 5, added the same day at
the upgrade owner's request (3ds, not validated), with the check at every rollback for files DSE cannot read and the
stop and report at every refusal of appendix A.2, approved the same day (3dt, not validated), and the reference's
correction of how DSE stores `MODIFY`, approved the same day (3du); the runbook's and the reference's correction of
2026-10-29, the lines HCD 2.0 now logs when it converts DSE's hints files (3du), approved the same day, with a check of
DSE's `hints_compression` added to section 1 at the owner's request (3dv, not validated); and the procedure for a DSE
node lost for good during the upgrade (section 6), which follows the code change the owner chose, with the texts of
appendices A.3, A.4, A.7 and A.9 as HCD 2.0 now words them and the advice for a view batch in section 6, added on
2026-10-30, awaiting the owner's approval (3dx, not validated), with the preflight tool's texts and checks as HCD 2.0
now ships them and the snapshot named `pre-hcd-<timestamp>`, corrected the same day, awaiting the owner's approval (3dy,
not validated), and the corrections of 2026-10-30 with the code changes the owner chose (a node lost for good, DSE or
HCD 2.0, with its silence threshold a property; the advice for a view batch; the view updates DSE stored now replayed;
no plain-text retry of internode TLS towards DSE nodes, also in `SECURITY.md`), awaiting the owner's approval (3dz, not
validated), the corrections of the same day from L05, L06 and A62 (the replication of `system_auth` with one data center
too, its three replicas a recommendation since the next day, among them), awaiting the owner's approval, and the
correction of 2026-10-31, the preflight's check of the replication of `system_auth` (`plan/patches.md` 7.1.44, the
owner's answer to 7.2.23; not validated), with the higher replication factor of item 7 bounded by the nodes, and, after
the owner's answers to its choices, replicas of `system_auth` required in every data center and three only recommended
(single-node and small development clusters upgraded as they are), awaiting the owner's approval; the answers to 7.2.24
and 7.2.25 (7.1.45, 7.1.46) need no code; and, from A63, the procedure for an HCD 2.0 node lost for good, with the
property of the silence threshold, validated on DSE 6.9.26 up to its assassination, awaiting the owner's approval; and
the corrections of 2026-11-01: the preflight's check of the other replicated system keyspaces of item 7 with several
data centers (`plan/patches.md` 7.1.47, the owner's answer; not validated), and, from L07, a single node and a data
center of three nodes at one replica of `system_auth` upgraded as they are, validated on DSE 6.9.26, with the fix the
owner asked for, the preflight's reading of a missing `nodes/peers` as no peer and its blocking on a `nodes/peers`
changed while read or left half written by DSE, a missing or empty `nodes/peers` while `nodetool status` lists other
nodes blocking when the preflight runs nodetool, the aggregate blocking on a node report that records no peer beside the
reports of other nodes, and the rollback mode leaving a `nodes/peers` it cannot trust (changed while read, left half
written, damaged, attributes unreadable) unused (not validated), awaiting the owner's approval; `RUNBOOK-REFERENCE.md`
is its reference (1.2 approved by decisions 3bh, 3bk, 3bl, 3bm, 3bo, 3bp, 3bs, 3bt, 3bu, 3bw, 3bx, 3by, 3cd, 3ce, 3ci
and 3q; the runbook split decided by 3bq; first version of 2026-10-06, stage 12). The product code is on the stacked
stage branches (stages 0–10 and 12b delivered, stage 14's code rounds, and stage 15 (a)'s sync with `origin/main`, its
code rounds of 2026-10-20 and 2026-10-21 and its second and third syncs of 2026-10-22 and fourth of 2026-10-27), merged
in the umbrella branch `dse-to-cc5-integration`; lab milestones M1–M5 are done on DSE 6.8.65 and on DSE 6.9.26 with the
collector (stage 11 gate met with four documented exceptions, A42). Stage 14's lab gate (several data centers) is
complete with A58: the cross-DC handshake captured, a DSE coordinator's write failing at once behind HCD 2.0 forwarders,
and internode TLS `all` across data centers to the flag drop (decision 3bn), on the first build that met the runbook's
build requirement as of 2026-10-15; the owner approved the runbook's changes after it (decisions 3bo and 3bp). Stage
14's first code round (2026-10-16) brought the comments on DSE 6.9's handshake, the preflight's `INTERNODE_TLS` text and
the aggregate's `MIXED_STORAGE_PORTS`, blocking (decision 3br), with the runbook's corrections after it (decision 3bs,
the text written beyond them confirmed by 3bt); its second (2026-10-19, fork PR #57) the aggregate's `INTERNODE_TLS`
remedy for DSE 6.9.7 and later, the debug lines naming DSE 6.8.65, and two test races fixed. Since 2026-10-19 runtime
questions on DSE 6.9 are answered on a development machine of the owner's team (decision 3bv: DSE 6.9.26; DSE 6.8.65
too, decision 3bz): the first runs, `collect/local/L01-dse-storage-port.md`, verified that DSE honours
`-Dcassandra.storage_port` and reads `07000` as octal, as `MIXED_STORAGE_PORTS` assumes; the collector reads DSE's code
only (Q59). The same day the owner approved five runbook changes (decision 3bw): the build requirement raised to the
whole work as of 2026-10-19 (decision 3bu), DSE's reading of the port verified, the check of DSE's JVM options required,
A.11's check of the port DSE listens on, and `MIXED_STORAGE_PORTS` in "Not validated". Then the owner confirmed A.11's
check by hand as written beyond those changes (decision 3bx) and had it tried rather than listed as not validated
(decision 3by): `collect/local/L02-a11-check-by-hand.md` ran it on DSE 6.9.26 and DSE 6.8.65, and A.11 now credits it,
with the two lines DSE 6.8 writes under `dc` or `rack` verified. Decision 3bz: whatever does not need DSE's code runs
locally, the collector answers source questions, and the collector's lab keeps only several hosts, the ansible upgrade
and captures; 3ca keeps the two settings of `plan/compat-mode-design.md`; 3cb sets the default memtable to `trie_stage2`
at stage 15's merge. The owner approved that merge, which went ahead of stage 14b, and it is done (stage 15 (a), fork PR
#60): `origin/main` was merged into the code line up to CNDB-18499 (since 3de, up to CNDB-19778), `conf/cassandra.yaml`
selected `trie_stage2` (until 3ex removed the pin; the lab sets it in its own node configuration), and `DSE_6` refuses
a custom compression selector and `flush_compression` `adaptive` or `none`;
the M1 re-run with the synced build (since done, L04) and the other items listed in stage 15 (a) were left of it then.
On 2026-10-20 the owner answered "Yes" to the six questions put after stage 15 (a): the two refusals stay (decision
3cc); the runbook's build requirement now names the synced build (3cd), and appendix A.1 quotes the two refusals, with
section 3b's note that `flush_compression` must stay unset, `fast` or `table` (3ce); `conf/cassandra_latest.yaml` is to
be pinned to `trie_stage2` too (3cf; removed with the other pin by 3ex) and an upstream Cassandra 4.1 dtest jar built
locally for the four in-JVM upgrade
tests (3cg, withdrawn the same day by 3co: upstream Cassandra 4.0 and 4.1 are out of scope), in the next code round;
every merge into `dse-to-cc5-integration` runs all the DSE unit and in-JVM test classes, and is pushed only when they
are green, or when every failure is explained and recorded (3ch). The same day the owner approved the runbook changes
R-a to R-e of the A59 review (3ci) and stage 14b's plan (3cj), parked the TDE work (3ck), had stage 14b's lanes run in
parallel with the code round (3cl), accepted the neutral comment above the pin (3cm) and left the runbook's "Not
validated" row as it is (3cn), and, once the round's brief had lifted the owner's wait for the performance tests on the
development machine, stage 15 (a)'s code round was done (fork PR #61): `conf/cassandra_latest.yaml` pinned too, the four
in-JVM upgrade tests green on JDK 11 against upstream 4.0 and 4.1 dtest jars built locally (a run kept as a record:
decision 3co withdrew 3cg the same day), A58 follow-ups 14, 15 and 19, and the `Dse6RollbackArtefactsTest` follow-up,
which led to L03 (`collect/local/L03-dse-transaction-logs.md`): DSE ignored the transaction logs this software wrote in
`DSE_6`, so it now names them, and writes their remove records, as DSE 6.9.26 and 6.8.65 complete them at their start
(for the owner to confirm); the runbook changes it calls for, R9 and R10, are proposed; with fork PRs #62 and #63 it
cites the collector's A59 (DSE's source on ports, the YAML loader and the versions map) and closes A58 follow-up 17, and
makes the code part of the runbook change R-e (the preflight asks to check `-Dcassandra.ssl_storage_port` too); R-e's
docs part followed in `RUNBOOK.md` the same day; left of it then: the owner's confirmation of the transaction log change
and of R9 and R10. The M1 re-run on DSE 6.8.65 with the synced build ran locally (`collect/local/L04-m1-rerun-6865.md`):
M1 is reached but for the capture items left to the collector's lab, with two nodes upgraded and rolled back and a
rollback with internode TLS `all` beyond it; its 13 runbook items are proposed to the owner as R11
(`collect/REVIEW-ROUND3.md`), with what it exercised of the runbook's header. The next code round (2026-10-21, fork PR
#64) made three of the four items queued for it on 2026-10-20 (decision 3cp): the preflight's texts (two flush commands,
no plan decision ids, the header's matrix and list); the fourth, the `.gitignore` lines, is not a code change; and it
fixed L04's findings in this work's code: the preflight's `SSTABLE_WITHOUT_TOC` and `MIXED_PHASE_MARKER` texts, and the
cell count histogram of the sstables written in `DSE_6`, now with DSE's 114 buckets, on which DSE's `nodetool
tablehistograms` failed after a rollback. A59's review fixes are checked, which closes A53 follow-up 3 and A58
follow-ups 10 and 13 (the ledger corrected with A59 in `collect/REVIEW-ROUND3.md`). Left of stage 14: the line in
section 1 item 0 (decision 3bs), the code follow-ups A58 16 and 18 (the owner's call), stage 14's lab follow-ups
(`upgrade-node.yml` installing before the drain with a rescue back to DSE and a mirror check, `debug.log` copied) and
scale, deferred (decision 3ak). The runbook split (stage 14b, decisions 3bq and 3cj, as production will not use the
lab's ansible files) is done and approved (decision 3cp): `RUNBOOK.md` became version 2.0, the short operator runbook,
and `RUNBOOK-REFERENCE.md` its reference, with Appendix R saying where each step went. On 2026-10-21 the owner approved
R9, R10 and R11 (3cq: `RUNBOOK.md` version 2.1, the build requirement the work as of 2026-10-21) and the three answers
of the code round and its docs review (3cr: the 20 sstable names per table of `SSTABLE_WITHOUT_TOC`; 3cs: the finding
code `MIXED_PHASE_MARKER` kept; 3ct: the DSE constants of the on-disk half next to their code), and ruled that the
runbooks credit no runs (3cu) and that the user-facing documents carry no ids (3cv): `RUNBOOK.md`,
`RUNBOOK-REFERENCE.md`, `SECURITY.md`, `OVERVIEW.md` and `PREFLIGHT.md` now state what to do and what is validated
without them, `plan/runbook-sources.md` keeps the sources of each section, and check (g) of
`tools/check-runbook-split.sh` keeps the ids out. The integration pull request carries `RUNBOOK.md` and `SECURITY.md`,
and the code-only view the general documents (3cw); the gate of 3ch runs this work's own 76 test classes, not those
changed only upstream (3cx). The same day the transaction log change was confirmed (3cy), the runbook set no JDK for DSE
(3cz) and the docs round's choices were approved (3da); A60 answered the `TOC.txt` and histogram questions from DSE's
source; the owner approved the two runbook corrections made after it, `TOC.txt` in section 1 item 0 and the restore of
section 4 as one block for the node, with its undo (3db); and the A60 code round (fork PRs #65 to #67) made the three
queued code changes: the preflight's `MIXED_PHASE_MARKER` for an abandoned upgrade and while the node may be upgraded
again, its `SSTABLE_WITHOUT_TOC` for DSE 6.8 and 6.9 with the whole-sstable line (without DSE's `nodetool verify`, left
to this work by 3db), the javadoc of the histogram constant citing A60. Then the owner ruled that the runbook names no
build date (3dc): the build required is the HCD 2.0 release that contains the whole work, `RUNBOOK.md` and its reference
became version 2.2, and the open point on a build made earlier on 2026-10-21 is closed. A61 (DSE's source, asked by the
owner directly) showed that DSE logs both zero-copy lines at INFO, in `system.log`; the A61 code round (fork PR #68)
dropped `debug.log` from `SSTABLE_WITHOUT_TOC`'s remedy and put the comma in the EC2 naming WARN's "section 1, item 0";
the docs round of 3dd followed it in the runbook, its reference and `PREFLIGHT.md`, presented TDE, the docker-based
upgrade tests and the validation at scale as out of scope of the first version (the owner's scope of 2026-10-21), and
refreshed `OVERVIEW.md` (its code counts as of 2026-10-21). On 2026-10-22 the owner approved the wording written beyond
3dc and 3dd's runbook corrections, which completes runbook version 2.2, and asked for the javadoc reflow left of stage
15 (a) and a second sync with `main` (3de, the owner: "let's do both"): fork PR #70 (CNDB-19778, the TrieMemtable read
path, merged without conflicts, the new merge base `890bab186fb`; the 174-column javadoc line of `withoutTocRemedy`
rewrapped), its gate green on the integration merge, no M1 re-run on DSE 6.8.65 owed for it (the owner: "skip"); the
memtable pin is out of the user-facing documents, `OVERVIEW.md` §8 included (the owner: not relevant to this work, "a
temporary hack for performance", 3de (4)), its reason kept in `plan/stages.md` (3cb); the code-only view (fork PR
#45, closed by the rename of 3ew and replaced by #132)
was refreshed on 2026-10-22 onto the merge base of the second sync (`890bab186fb`), with 3de's documents. The owner then
asked for a third sync with `main` (3dg, the owner: "Please merge latest commits so that the diffs are better."): fork
PR #74 (CNDB-19877, the OpOrder unlinking and the memtable recycling state, merged without conflicts, the new merge base
`8cccc5f3ed9`), its gate green on the integration merge; `OVERVIEW.md`'s code counts, measured again against it, are
unchanged; no M1 re-run on DSE 6.8.65 is owed for it (the owner: "skip"); the code-only view (fork PR #45) was refreshed
on 2026-10-22 onto the new merge base (`8cccc5f3ed9`). The work is being split into pull requests (`plan/patches.md`,
3dm). Before the cut, a fourth sync with `main` (3dn): fork PR #76 (ten commits, among them CNDB-19234's SAI optimizer
options, which `DSE_6` now refuses at the coordinator, option (a) of `plan/patches.md` 7.2.1), the new merge base
`b8bdd16490`, `OVERVIEW.md`'s code counts measured again, the runbook's appendix A.8 corrected; the code-only view stays
on `8cccc5f3ed9`. On 2026-10-28 the owner confirmed option (a), approved the A.8 correction and skipped the M1 re-run
for this sync, and ruled that the texts of each pull request describe only what that patch does (3do). The first three
pull requests of the split are open, all three drafts: P00 (fork PR #75), P01 (fork PR #77) and P02 (fork PR #78);
`OVERVIEW.md`'s code counts were measured again after P02's fixes reached the integration branch. P02's texts now
describe only P02, the sentences it leaves out listed with the later patch that restores each, and the integration
branch's `compatstatus` tests are split into one method per patch (the test counts of `OVERVIEW.md` measured again);
every pull request of the series carries the GitHub label `dse6-split`, which the owner uses to follow the port to
`origin` (3dp). P03 is open (fork PR #79, draft), with a new test and the effective ownership of `nodetool status`
computed on the keyspaces that own token ranges; the word "callers" of the class javadoc of `DseCompatRefusals` is kept
on both sides, decided while the patches were being prepared, not by the owner, who can overrule it (`plan/patches.md`
7.2.2, 3dq). P04 is open (fork PR #80, draft), the import of DSE's node metadata with the import marker renamed
(`.imported-by-hcd-<host id>`; one file, `.imported-by-hcd`, since 3fi) in the code, the runbook and the lab; a DSE node
started without the mode, which moves DSE's `nodes/` aside, is left as it is (the owner: "Leave as is"), and the runbook
says that the rollback of such a node stops and is reported; whether to copy DSE's `nodes/` aside before the upgrade is
put to the owner (`plan/patches.md` 7.2.3); P05 is in progress (3dr). The owner approved those runbook corrections, and
answered "yes" to the copy: section 3b step 1 copies DSE's `nodes/` aside under the snapshot's name, and a rollback that
finds `nodes/local` missing puts it back, in the runbook and the lab (not validated); a check at every rollback for
files DSE cannot read, and the stop and report at every refusal of appendix A.2 for a node that already ran without the
mode, were added beyond the answer and await the owner's approval (`plan/patches.md` 7.2.4; the lab runs the check as a
report only); P00 to P04 were rewritten with the author `enrico.olivelli@ibm.com` at the owner's request, every PR
commit has that author, and the PRs are ported to `datastax/cassandra` with the owner's Bob skill `dse6-pr-sync`, whose
fix is in progress (3ds). The owner approved the check at every rollback and the stop and report at every refusal of
appendix A.2 ("Approve both"); every PR title and PR commit subject of the series now starts with `HCD-608: `, the
umbrella ticket of the initiative, at the owner's request (P00 to P05 rewritten with the same trees, P06 opened so, then
every message cleaned of trailing blank lines); the skill's fix is pushed to the integration branch, with the owner's
three choices confirmed (a draft PR is ported as a draft, new commits are pushed to an open origin PR as a fast-forward,
the restack of origin PRs is left to the owner), and P00 is the first PR ported (`datastax/cassandra#2733`); the WARN of
a `DSE_6` start with no DSE peer known goes to P12, and a final write of the record of DSE peers at drain to a later
patch, P15. P05 (fork PR #81, draft: the startup checks, the upgrade marker and the record of DSE peers) and P06 (fork
PR #82, draft: DSE's grants in `system_auth` and DSE's index classes) are open, their fixes on the integration branch; a
DSE experiment showed that DSE's `REVOKE MODIFY` leaves the pair `UPDATE` + `TRUNCATE`, and that DSE stores `GRANT
MODIFY` as `MODIFY` (the owner: "Keep the pair", so P06 still writes the pair in `DSE_6`; `SECURITY.md`, the runbook
reference's "Security first" and `plan/runbook-sources.md` are corrected, awaiting the owner's approval,
`plan/patches.md` 7.2.6); P07 is in progress (3dt). The owner approved those corrections ("Approve"), and kept the
lone-grant warning's "inserts, updates and deletes" ("INSERTs are not much different than UPDATE or DELETE"); P06's PR
has its second commit, the corrected texts on how DSE stores `MODIFY`. P07 (fork PR #83, draft: the sstables of DSE
materialized views) is open, with a DSE-written view fixture of DSE 6.8.65 and 6.9.26 that checked the four facts about
DSE the code assumed (one was false, in the safe direction: no code change), at the owner's request ("Yes, local DSE
fixture"); P08 (fork PR #84, draft: DSE's commit log segments and hints files at the first start) is open, a DSE hints
file cut short kept all or nothing (the owner: "Keep all-or-nothing"), hints for a column HCD 2.0 does not know now
dropped and counted; the fixes of both are on the integration branch, and the lab reads both forms of the hints
conversion summary. P05 is restacked on P04, so that P09 has one base; P09 (fork PR #85, draft: the SAI on-disk version
pinned to the DSE release) is open, its fixes on the integration branch; every PR title now carries the patch number,
`HCD-608: [Pnn] …`, at the owner's request; the runbook's hints lines and where the SAI property of a view test is
restored were put to the owner (`plan/patches.md` 7.2.7 and 7.2.8; 3du). The owner approved the hints lines and asked
for a check that DSE does not compress its hints files ("Approve + add the check"): section 1 has it; the view test sets
the SAI property in P07 itself, a follow-up commit decided while the patches were being prepared, so nothing is restored
later. P08 is restacked on P09, so that P10 has one base; P10 (fork PR #86, draft: the pre-4.0 message codec, payload
serializers and the read guard) is open, its fixes on the integration branch. The owner ported P01 to P10 to
`datastax/cassandra`, and asked for the skill `dse6-pr-sync` to port every PR of the series, handle the stacking and
label the `datastax/cassandra` PRs `dse-to-hcd2` (in progress; the origin PRs carry the label already). P11 is next
(3dv). The skill is pushed to the integration branch, at the owner's word ("You can push the skill, I will test it from
Bob"), with its mock test suite, which the owner asked to commit (the owner's other three answers keep its design as it
is); the owner tests it from Bob. P11 (fork PR #88, draft: the pre-4.0 handshake and legacy framing), P12 (fork PR #89,
draft: gossip with DSE 6 peers, with the WARN of a node in the mode that knows no DSE peer, shown to the owner with the
PR), P18 (fork PR #90, draft: the internode TLS ports of DSE 6 peers) and P13 (fork PR #91, draft: the in-JVM
mixed-cluster harness on HCD 1.2 nodes, whose first run of P10 to P12 found no failure) are open, their fixes on the
integration branch; the owner ported P11, P12 and P18 to `datastax/cassandra`. P14 and P19 are in progress; P20 is
blocked, since its base does not hold the code of P07 it needs, and the same holds for P16 and P17 with P06 (and P03),
and for restores of texts of P06 and P07 planned in P14 and P15: to ask the owner, with a proposal, as is an existing
fallback to a plain connection with optional internode encryption that P18's review found (`plan/patches.md` 7.2.9 to
7.2.12; 3dw). The owner chose to move P03, P06 and P07 into the chain below P13 ("move them into the chain"), done the
same day; asked for a preview branch, `dse-to-hcd-server-side-preview` (`main` plus merges of the stack tops, kept in
sync on `datastax/cassandra` by the skill through a mock draft PR, fork PR #94), the base of the preflight tool PRs; and
answered the expanded questions: P20 rewords the advice of a kept batch that writes to a view, P12's startup WARN stays
with P15's status line, the preflight finding of `hints_compression` is approved, and, for the SSL fallback with
optional internode encryption, an explicit `optional: false` in the runbook, which the code turned out to ignore with
`dc` and `rack`, so it was not written and the question is put to the owner again. A DSE node lost for good during the
upgrade can now be removed, at the owner's choice ("Fix in DSE_6 too"), with a runbook procedure not validated until a
lab check the owner has to run. P14 (fork PR #92), P19 (#93), P15 (#95), P20 (#96), P16 (#97) and P17 (#98) are open,
their fixes on the integration branch; P21 needed a base holding both branches of P13 (proposed: the preview branch,
where it is now open, below), and P22 to P25 go on the preview branch now that P17 is in it (`plan/patches.md` 7.1.25 to
7.1.32, 7.2.11 and 7.2.13 to 7.2.18; 3dx). P22 to P25, the preflight tool (fork PRs #99 to #102, P22 on the preview
branch, each next one on the one before), and P21, the two-DC tests (#103, on the preview branch, as recommended and
then chosen by the owner), are open, their fixes on the integration branch: all 26 patches are open, and the
completeness check finds no split error. New in the tool: the blocking `HINTS_COMPRESSION` (with a check of the hints
files' headers beyond the owner's approval) and `STALE_REPORT`, both confirmed by the owner; the documents and the lab
follow the tool and its `pre-hcd-` snapshot tag. The owner answered the open questions the same day: the plain fallback
of optional internode encryption refused in `DSE_6` (P18), a lost HCD 2.0 node removable (P15), "or repair the view"
(P20), the lost-node silence threshold a property (P15), each a follow-up in progress, and a new patch, P26, for the
view updates DSE stored on its own disk (`plan/patches.md` 7.1.33 to 7.1.40; 3dy). The follow-ups of P15, P18 and P20
are done and P26 is open (#104, on P20), all on the integration branch; P18's refusal also covers streams, beyond the
owner's decision, kept by the owner (7.1.41); every PR of the series is ported to `datastax/cassandra`; the preview
branch is rebuilt, with P21 to P25 rebased on it, and P22's remedy names the setting that encrypts DSE's hints files,
`system_info_encryption` in `dse.yaml` (not transparent data encryption, as the documents said), corrected in the
documents too (7.2.19); the tool's TDE texts are fixed as the owner decided, P22's follow-up with P23 to P25 rebased on
it, and the documents follow (7.1.42; 3dz). Next: at the release cut, the release's version number in the runbook's
header and section 1. Stage 15's TDE work is parked (3ck) and out of scope of the first version, as are stage 13 and the
validation at scale (3dd). This branch holds the documents, questionnaires, answers and lab automation; `plan/stages.md`
and `plan/patches.md` record the decisions and the steps. The chronological log `HISTORY.md` was removed on 2026-10-30
at the owner's request: the mentions of it in the plan and the collection files refer to its copy in the git history,
found with `git log --diff-filter=D -- docs/dse-to-cc5/HISTORY.md`, then read with `git show
<commit>^:docs/dse-to-cc5/HISTORY.md`.

**Scope of the first version** (decision 3q): one data center (the labs have three racks, one node each), for the
owner's team to review, not for production. Several data centers and large clusters are stage 14 of `plan/stages.md`.
*Since 2026-10-10 (runbook 1.1, decision 3au):* one or more data centers, validated on two data centers of DSE 6.9.26
without internode TLS and with `internode_encryption: dc`; still not for production, and scale is deferred (decision
3ak). *Since 2026-10-15 (A57):* also with `rack`, through the second data center's upgrade and the flag drop (the
runbook credits no run since version 2.1, decision 3cu). *Since 2026-10-21 (the owner's scope, decision 3dd):* TDE (with
KMIP), the docker-based upgrade tests (stage 13) and the validation at scale are out of scope of the first version.
*Since 2026-11-19 (the owner, decision 3fd):* ANN workloads and tables with vector columns (DSE 6.9) are not supported
by the upgrade; the preflight blocks on them (`VECTOR_COLUMN`). *Since 2026-12-04 (the owner, decision 3fv):*
materialized views are not supported: they are dropped on DSE before the upgrade, the preflight blocks on them
(`MATERIALIZED_VIEW`), a node in a DSE mode refuses to start with a view in its schema and refuses
`CREATE MATERIALIZED VIEW`; P07, P20 and P26 are dropped (`plan/patches.md` 7.1.75).

## Scope in one sentence

The goal is an in-place, rolling upgrade **directly from DSE 6.8/6.9 to HCD 2.0 (branch `main`)**, with no
intermediate version: no HCD 1.2 and nothing else based on Cassandra 4.x in the upgrade path. HCD 1.2 (4.0
line, branch `origin/hcd-1.2.3`) appears in this project only as a *test stand-in* for a DSE peer in the
in-JVM harness, because it still speaks the pre-4.0 dialect DSE uses; it is never installed on a cluster
being upgraded.

## Why this directory exists

A feasibility study done on 2026-09-22 (`background/feasibility-report-2026-09-22.md`)
concluded that the single hop is blocked today by one thing: HCD 2.0 (branch `main`)
dropped the pre-4.0 internode dialect (CASSANDRA-18314), while DSE 6.x only talks to
non-DSE peers in the Cassandra 3.0.14 dialect. The documented workaround is a two-hop
upgrade through HCD 1.2.

The decision is now to **build the single hop**: re-introduce, behind a configuration flag,
what HCD 2.0 needs to live in a mixed cluster with DSE 6.9 nodes, and ship an automated
procedure that performs the upgrade on a real cluster. Once every node runs HCD 2.0, the
cluster is restarted once more without the flag.

DSE source code is not available to the people working in this repository. A separate
collector, who can read the private DSE code base but **must not share code**, fills in the
facts we cannot derive from this tree. The questionnaires in `collect/` are written for that
collector. Since 2026-10-19 (decision 3bv) the collector reads DSE's code only, and the
questions a running DSE 6.9 node can answer are answered on a development machine of the owner's
team (DSE 6.8.65 too, and anything else that does not need DSE's code: decision 3bz), each run written down under
`collect/local/`.

## Layout

| Path | What it is | Audience |
|---|---|---|
| `SECURITY.md` | **Read first.** DSE access controls this software does not enforce (`RESTRICT`, row-level access control, scheme permissions, DSE-only permissions) and the fail-fast rule. | everyone |
| `OVERVIEW.md` | The design in one page for readers new to the project: what, why, how the compatibility mode works, the phases, the limits, the status, the tools, where to read next, a glossary. | everyone |
| `RUNBOOK-DSE6.md` | The operator runbook of the upgrade from DSE 6.8 and 6.9 (named `RUNBOOK.md` until 2026-12-11), version 2.2 (version 2.0, approved by the owner, with the changes approved on 2026-10-21; version 2.2 names the HCD 2.0 release required, without a build date; one or more data centers; not for production): only what the operator does, with a "Details" link per section to the reference. Security, preflight, per-node procedure, rollback, flag drop, troubleshooting, error texts, DSE features to remove, drivers. | operators, everyone |
| `RUNBOOK-REFERENCE.md` | The reference of the runbook: the full procedure (version 1.2's text with every approved correction since), the rationale, the edge cases, what was and was not validated, the version history, and Appendix R, where each step went. Same section numbers and anchors as `RUNBOOK-DSE6.md`; no ids of the project (decision 3cv). | reviewers, engineers |
| `PREFLIGHT.md` | Every check of the preflight tool `dsepreflight`: its modes, options, exit codes and report, every finding code with its severity, condition, remedy and runbook section, and what it does not check. | operators, engineers |
| `RUNBOOK-DSE51.md` | The operator procedure of the upgrade from DSE 5.1.51 (version 1.0, run end to end twice, each time on one data center of three nodes, decision 3ex): the `DSE_5_1` modes, what to remove on DSE 5.1, the node-by-node upgrade, the rollback with `dsepreflight --rollback-check`, the flag drop, the texts of the mode (decision 3es). | operators |
| `background/feasibility-report-2026-09-22.md` | The original study: gates, evidence index, two-hop path. Read first. | everyone |
| `background/dse69-vs-cassandra311.md` | Earlier fact sheet produced from the DSE 6.9 source (formats, protocols, gossip). | everyone |
| `background/what-we-already-know.md` | DSE-compatibility code that already exists in `main` and in `origin/hcd-1.2.3`, so nobody re-collects it. | everyone |
| `collect/README.md` | Rules of engagement for the collector: what may be shared, how to answer, how to name files. | collector |
| `collect/ANSWER-TEMPLATE.md` | The answer skeleton. One copy per questionnaire. | collector |
| `collect/Q01` … `collect/Q11` | The questionnaires, one topic each, questions numbered `Qnn.mm`. | collector |
| `collect/answers/` | The collector's answers (`A01` onward) and their captures. | everyone |
| `collect/local/` | The runs made on a development machine of the owner's team (`L01` onward, decisions 3bv and 3bz): what ran, the log lines, what is not covered. | everyone |
| `collect/REVIEW-ROUND1.md` | Our review of round 1: confirmed, contradicted, unanswered items. Read before trusting an answer. | everyone |
| `collect/round2/` | Round-2 questionnaires (`Q12` onward): contradictions, byte-level gaps, lab milestones. | collector |
| `plan/stages.md` | The staged plan: stages 0–15, order, test plan, the owner's decisions. | engineers |
| `plan/implementation-plan.md` | Work packages, sequencing, milestones, risks. | engineers |
| `plan/compat-mode-design.md` | Design of the configuration flag and its lifecycle. | engineers |
| `plan/stage14-multidc-audit.md` | Stage 14: the audit of the data-center-dependent paths of the compatibility mode, the multi-DC runbook changes, the two-DC lab draft. | engineers |
| `plan/removal-ticket.md` | The code to remove once DSE 6 support is dropped: guarded call sites, new files, data that outlives the flag drop. | engineers |
| `plan/upgrade-automation.md` | Requirements for the real upgrade tool (lab and production). Details later. | engineers |
| `plan/runbook-sources.md` | The sources of the user-facing documents, which carry no ids: for each section of the runbook and its reference, the decisions, answers and runs behind it; where each change of version 2.1 landed, and those of version 2.2 with the build-date text it removed, word for word; the reference's Header history as it stood before. | engineers |
| `plan/patches.md` | The plan to split the work into pull requests (decision 3dm): the patches P00 to P43 (P07, P20 and P26 dropped, P43 new, decision 3fv), their files, tests, bases, gates and status; the completeness check; the cleanups. | engineers |
| `plan/gate-3ch-unit-classes.txt` | The unit test classes of the merge gate (decisions 3ch and 3cx): this work's own test classes. | engineers |
| `tools/check-runbook-split.sh` | Read-only check of the runbook split (stage 14b): the code's runbook citations, the anchors, links and Appendix R, no SHA or PR number, and no id of the project in the five user-facing documents. | engineers |

## Ground rules

1. **No DSE code in this repository**, not even snippets, not in comments, not in tests. Facts,
   constants, layouts and behaviour descriptions are fine. The collector's rules are in
   `collect/README.md`; the same rules apply to anyone pasting answers into `plan/`.
2. Every fact used by the implementation must be traceable: either to a file and line in this
   tree (`main` or `origin/hcd-1.2.3`), to a questionnaire answer id (`Q03.07`), or to a lab
   observation (a capture or a log line from a real DSE 6.9 node).
3. The mixed-version cluster is a **transitional state**. The compatibility flag exists to be
   removed after the upgrade; it is not a permanent feature.
4. Rollback per node is a requirement. Every design choice that writes something to disk in the
   mixed period must say what DSE 6.9 does with that artefact when the node is rolled back.

## How the pieces fit

```
collector (private DSE tree)          this repository (main + origin/hcd-1.2.3)
   answers Q01..Q11  ───────────────►  plan/* updated with facts
                                       WP2..WP8 implemented behind the flag
lab (DSE 6.9 binaries + our build)     unit tests with golden bytes captured in the lab
   captures, logs     ───────────────►  in-JVM dtests (pre-4.0 dialect via HCD 1.2 jar)
                                       real rolling upgrade driven by the automation tool
```

Order of work: collect → design freeze → implement handshake and gossip → reads/writes →
the rest of the verbs → schema and storage rules → startup checks → automation → rehearsal.
