# Project history: DSE 6.9 → CC5 in-place upgrade

Chronological log of every step taken on this project, kept so that the final report can be
written from it. Owned by the engineer driving the work on `dse-to-cc5`; the collector (Bob)
does not edit this file. Every entry says what was done, why, what came out of it, and where the
artefact lives (commit hashes are on branch `dse-to-cc5` of `eolivelli/cassandra` unless noted).

Conventions: dates are absolute (YYYY-MM-DD). "We" = the engineering side working in this
repository; "Bob" = the collector, with read access to the private DSE source tree.

---

## 2026-09-22 — Feasibility study (before this branch existed)

**Question asked.** Can a cluster on Cassandra 3.x, DSE 5.1 or DSE 6.8/6.9 be upgraded in place
to `main-5.0` (HCD 2.0) with no service interruption and a rollback option?

**What we did.** Inspected `main-5.0` (at `0df4e744c4`), `origin/hcd-1.2.3` (HCD 1.2, Cassandra
4.0 line), Apache Cassandra 3.11.19 source, DataStax public upgrade documentation, and a fact sheet
produced from the DSE 6.9 source ("DSE 6.9 vs Apache Cassandra 3.11").

**Outcome.** Single hop judged not feasible on `main-5.0` as it stands: `MessagingService
.minimum_version = VERSION_40` (CASSANDRA-18314) and the pre-4.0 handshake was removed, while
DSE 6.x talks to non-DSE peers only in the Cassandra 3.0.14 dialect. HCD 1.2 still has that
dialect plus DSE detection (HCD-136), so the documented two-hop path (DSE → HCD 1.2 → HCD 2.0) was
recommended. Report: `docs/dse-to-cc5/background/feasibility-report-2026-09-22.md` (copied onto
this branch on 2026-09-23).

## 2026-09-23 — Decision to build the single hop; branch and planning documents

**Decision (user).** Build the single-hop rolling upgrade DSE 6.9 → `main-5.0` in this
repository, behind a configuration flag that enforces wire compatibility during the mixed period
and is dropped with one more rolling restart afterwards. DSE source is not accessible to us; a
collector (Bob) will extract facts without sharing code. The end product must include a
real, automated upgrade procedure, not only tests.

**What we did.**
1. Re-surveyed both branches for existing DSE-compatibility code: HCD 1.2's pre-4.0 handshake and
   DSE detection (`net/HandshakeProtocol.java`, `net/InboundConnectionInitiator.java`), the
   `VERSION_DSE_68 = 168` constant and commit-log version 680 mapping on both branches, HCD-241's
   pre-4.0 gossip tolerance on `main-5.0`, `DataLimits` DSE ordinal remap, `StorageCompatibilityMode`
   (`HCD_1` keeps sstables `nb`/`cc`), sstable readers (`ma`+, `aa`+), `MigrationCoordinator` pull
   rules, in-JVM upgrade test infrastructure (`UpgradeTestBase` models only 4.0/4.1/5.0).
2. Created branch `dse-to-cc5` from `main-5.0` at `bd3b503745`.
3. Wrote `docs/dse-to-cc5/`:
   * `README.md` (ground rules: no DSE code in the repo, every fact traceable),
   * `background/` (feasibility report, DSE-vs-3.11 fact sheet, `what-we-already-know.md`),
   * `collect/README.md` (collector rules: what may be shared, answer format, output files),
     `collect/ANSWER-TEMPLATE.md`, questionnaires `Q01`–`Q11`,
   * `plan/implementation-plan.md` (strategy: port the pre-4.0 dialect from `origin/hcd-1.2.3`
     behind a flag; work packages WP0–WP12; milestones M0–M8; risks R1–R10; decision log),
   * `plan/compat-mode-design.md` (proposed `internode_compatibility_mode: NONE | DSE_6`, its
     runtime effects, lifecycle and startup safety net),
   * `plan/upgrade-automation.md` (requirements for the upgrade tool: lab mode and real mode,
     preflight, canary, per-node procedure, rollback, reports).
4. Committed as `c12a704b51` and pushed to `eolivelli/dse-to-cc5`.

**Key idea recorded.** HCD 1.2 already lives in a mixed cluster with DSE 6.8/6.9 by speaking
messaging version 11 through DSE's OSS-compatibility serializer; that code is in our own history,
so the port is mostly from `origin/hcd-1.2.3`. An HCD 1.2 dtest jar started with
`-Dds.current_messaging_version=11` speaks exactly that dialect, which gives in-JVM tests without
any DSE artefact. Lab captures of DSE ↔ HCD 1.2 traffic give golden bytes without DSE source.

## 2026-09-24 — Collection round 1 received

**What happened.** Bob worked from DSE tag `6.9.25` (commit `aad46d0e2c…`) and pushed two commits
to the branch: `6145e1f61a` (adds `bdp/` to `.gitignore`, its private working directory) and
`7aa6dc82c9` (answers `collect/answers/A01`–`A11`, about 3,300 lines). No captures (Q11.06): it
had no running DSE node.

**Instruction (user).** Do not trust the collector; challenge findings; iterate as many rounds as
needed to reach a concrete plan.

## 2026-09-24 — Review of round 1, round-2 questionnaires, plan update

**What we did.**
1. Read all eleven answer files and cross-checked them against code we own that already
   interoperates with DSE: HCD 1.2's handshake decoder (bits 8–15 requested, 16–23 min, 24–31 max;
   DSE recognised when `max == cassandra.dse.messaging.version`, default 4), HCD-136, HCD-241's
   gossip ordinal translation on `main-5.0` (`gms/EndpointState.java:534-625`), the CC4 node
   metadata reader (`nodes/CC4NodesFileReader.java`, msgpack `nodes/local` and `nodes/peers`), the
   DSE 6.8 `nodes/` fixture used by HCD 1.2's `NodesTest`, our `BtiFormat` capability flags for `cc`,
   our `StatsMetadata` field order, our schema digest, and the TDE classes present in this tree.
2. Wrote `collect/REVIEW-ROUND1.md`: per-answer verdicts (CONFIRMED / PLAUSIBLE / CONTRADICTED /
   NOT ANSWERED). Errors found in Bob's answers: DSE version byte position (16–23 vs 24–31),
   `INTERNAL_RESPONSE` verb id (21 vs 23), "OSS 4.0 ordinal 18 = STATUS_WITH_PORT" (it is 17),
   "payloads identical to Apache 3.0.14" (our `DataLimits` remap proves otherwise), TDE not read
   and wrongly declared unreadable by CC5, `system.paxos` columns wrongly called DSE-only, several
   answers inferred instead of read (A05.02, A05.08, A05.09, A06.07, A09.01, A09.07, A11.01).
3. Wrote round-2 questionnaires `collect/round2/Q12`–`Q18` with a README adding three rules
   (read don't infer; "identical to Apache" needs enum/flag tables; resolve each flagged
   contradiction). Topics: exact handshake bytes and state machine; serializer enums and layouts
   at version 11 with Apache 3.0.14 values given inline; gossip ordinal collisions,
   `maybeBelongsInCluster` without `DSE_GOSSIP_STATE`, `SCHEMA_COMPATIBILITY_VERSION`; schema
   digest byte feed and pull/push rules; sstable capability matrix for `bb/ca/cb/cc`, byte-comparable
   encoding, TDE class names; DSE `nodes/` metadata files (new topic); tests, fixtures, binaries.
4. Updated the plan with the facts settled by round 1 (`plan/implementation-plan.md` §6,
   `plan/compat-mode-design.md` §6, `background/what-we-already-know.md` §4):
   * dialect stays 11 (DSE's `OSS_40` keeps pre-4.0 framing);
   * repair and streaming are impossible while mixed (REPAIR group version null at 11; DSE refuses
     stream init to lower versions) → refused in code;
   * DSE pulls schema only from peers publishing `SCHEMA_COMPATIBILITY_VERSION`; we will not publish
     it → no schema traffic across the dialect, DDL guard on CC5 nodes, two schema versions tolerated;
   * DSE does not exclude non-DSE replicas from reads/writes; NodeSync stops by itself;
   * rollback deletes CC5 commit logs (DSE refuses version 7) after a clean drain; hints ignored;
     trie `cc` readable pending the `StatsMetadata` matrix;
   * new work item: import DSE 6.9 `nodes/` metadata files at first CC5 start;
   * new risks R11 (nodes-file import) and R12 (LZ4 internode compression toward DSE);
   * lab note: HCD 1.2 reference node needs `-Dcassandra.dse.messaging.version=6` for DSE 6.9.7+.
5. Committed as `6f37ac4200`, pushed. Wrote the prompt for Bob (delivery order Q12, Q14, Q13,
   Q15, Q16, Q17, Q18; commit only under `collect/answers/`).
6. Started polling `eolivelli/dse-to-cc5` once a minute for Bob's round-2 commits.

**Open at this point.** Everything in `collect/round2/`. Blocking for milestone M1: Q12 (handshake
bytes), Q14 (gossip: ACK/ECHO without `DSE_GOSSIP_STATE`, unknown-value handling in port slots).
Blocking for M2: Q13. Blocking for rollback design: Q16.02/03, Q17.

## 2026-09-24 — History file created

This file was created and committed (this entry). From now on every round, decision, experiment
and code change on the branch gets an entry here on the day it happens.

## 2026-09-24 — Round 2, first delivery (A12, A14)

**What happened.** Bob pushed `b0201df052` with `A12-handshake-exact-bytes.md` and
`A14-gossip-collisions-and-checks.md` (587 lines), about two hours after the prompt.

**What we did.**
1. Reviewed both in `collect/REVIEW-ROUND2.md`. Settled: DSE's relative version is in bits 24–31
   (exact first-message hex per release); connection type is not encoded; DSE closes a 4.0-style
   Initiate without answering; msg3 carries the negotiated version and the peer's broadcast address;
   LZ4 block-stream compression after msg3; DSE never uses gossip port states to pick our port;
   gossip works without `DSE_GOSSIP_STATE` (risk R1a retired); non-numeric values at ordinals 15–20
   crash DSE's gossip processing of that message; an unparseable `NET_VERSION` does the same.
2. Found new contradictions between rounds: A02.04 "unknown version → reply 1536" vs A12 "unknown
   version → close"; A02.03 "gossip does not seed the outbound version" vs A14 "`updateNetVersion`
   stores it and the outbound uses it"; four different results for `MessagingVersion.from` on OSS
   values above 12; a nonsensical "110 → DSE_681" row.
3. Reconstructed, from HCD 1.2's inbound code, the three-attempt DSE → HCD 1.2 sequence (HCD answers
   10, installs 4.0 decoders on purpose so the connection dies, DSE reconnects at 10, HCD answers 11,
   DSE settles on 11) and recorded it in the review for Bob to confirm.
4. Wrote `collect/round2/Q19-handshake-followup.md` (check order in `handleStart`, per-attempt
   sequence, `MessagingVersion.from` algorithm, gossip seeding of the outbound target, exact schema
   incompatibility logging, stale version entries).
5. Recorded design decisions in `plan/compat-mode-design.md` §7 (no `DSE_GOSSIP_STATE`; `NET_VERSION`
   candidates 11 vs 12 with their side effects on CC5 peers; `updateNetVersion` maps ≥ 256 → 11;
   answer 11 directly on inbound if DSE allows; keep numeric port states at 15/17) and plan §6.4.

## 2026-09-24 — A19 received: handshake state machine settled

**What happened.** Bob pushed `f30afc83c2` with `A19-handshake-followup.md`, withdrawing two of its
earlier statements (A12 "unknown version → close": wrong for OSS 13–255; A02.03 "gossip does not seed
the outbound target": wrong) and giving the `MessagingVersion.from` algorithm that explains all
earlier discrepancies.

**What we did.**
1. Reviewed in `collect/REVIEW-ROUND2.md` (A19 section). All six items consistent with HCD 1.2 code.
2. Wrote `plan/wp2-handshake-design.md`: our inbound answers 11 immediately to the DSE-flagged first
   message (DSE then sends msg3 at 11 on the same socket), our outbound recognises DSE from the
   4-byte `≥ 256` reply to our normal first message and retries at 11, we publish `NET_VERSION = 12`
   and map DSE gossip versions to 11 on receipt, legacy LZ4 framing when the CMP bit is set.
3. Closed the `NET_VERSION` question in `plan/compat-mode-design.md` §8.
4. Remaining from Bob: A13, A15, A16, A17, A18.

## 2026-09-24 — A13 part 1 received (verb ids, group versions, READS enums)

**What happened.** Bob pushed `5463fce1f5` with `A13-…-part1.md` (Q13.01–Q13.03).

**What we did.** Reviewed (`REVIEW-ROUND2.md`). Confirmed against our tree: `INTERNAL_RESPONSE` is 23;
DSE's `DataLimits.Kind` ordinals equal the `dseCompatibilityOrdinal` values already in our code;
`main-5.0` lost the `ColumnFilter` 3.0.14 branches that `origin/hcd-1.2.3` still has. New facts:
DSE asserts on OSS verb ids 36–41 (so HCD 1.2's "map to 37" trick is unsafe), and DSE's `Operator`
codes 15–17 (OR/NOT/ANN) collide with ours (ANN/NOT_IN/NOT_CONTAINS): codes above 14 must never be
sent at version 11. Plan §6.5 updated (WP3 fail-fast, WP4 items).

## 2026-09-24 — A13 part 2 received (write/LWT/hint/operation layouts, types, digest)

**What happened.** Bob pushed `49f6a5895e` with `A13-…-part2.md` (Q13.04–Q13.08).

**What we did.** Reviewed (`REVIEW-ROUND2.md`). Hint, batch, paxos, truncate and snapshot layouts
match Apache 3.0; type class names match ours; parameter keys confirmed; read digest feed described.
Two errors: the row/cell "wire format" is actually the digest feed (re-asked as
`collect/round2/Q20-row-and-cell-wire-format.md` with the Apache 3.0 flag values given inline), and
"Apache writes the counter consistency level as an int" is false (both write the UTF name). Plan §6.6.

## 2026-09-24 — A15 received (schema agreement, exchange, DDL)

**What happened.** Bob pushed `9fcf1eec6d` with `A15-schema-agreement.md`. My A13-part-2 commit had
to be rebased on it (`2b060a44f6`).

**What we did.** Reviewed (`REVIEW-ROUND2.md`). Settled: at OSS versions the schema pull request is
empty and pull/push payloads are `int count + mutations` (Apache 3.x layout); DSE pushes only to
compatible peers and does not wait for agreement, so a DDL on a DSE node never reaches CC5 nodes —
the automation must watch the DSE schema version and abort on change. Digest equality is now a
concrete stretch design (DSE table order + DSE-shaped schema metadata). Doubtful items sent back as
`collect/round2/Q21-keyspaces-and-auth-followup.md`: keyspace replication strategies, the
`dse_system.local/peers` vs `nodes/` contradiction, invented-looking auth resource strings. New WP7
item: tolerate DSE-only auth resource strings in `CassandraAuthorizer`. Plan §6.7.

## 2026-09-24 — A16 received (sstable matrix, byte-comparable encoding, TDE)

**What happened.** Bob pushed `1b5f0b402c` with `A16-sstable-matrix-and-tde.md`.

**What we did.** Reviewed (`REVIEW-ROUND2.md`). The ordered `StatsMetadata` field list DSE reads for
`cc` matches our writer field by field — the rollback gate R4 is reduced to sub-structure encodings
plus one lab test. TDE: same `Encryptor` class and option keys and key-file format as ours; only the
key-provider factory package differs (alias) and KMIP is unsupported here (preflight). SAI: alias
for the DSE 6.8 class name needed. Contradictions in the capability matrix (`hasLegacyMinMax`,
`hasKeyRange`, `hasImplicitlyFrozenTuples`) and the byte-comparable enum names re-asked in
`collect/round2/Q22-sstable-flags-followup.md`. Plan §6.8.

## 2026-09-24 — A17 received (node metadata files)

**What happened.** Bob pushed `badfac011f` with `A17-node-metadata-files.md`.

**What we did.** Reviewed (`REVIEW-ROUND2.md`). Confirmed the `nodes/` msgpack model against HCD 1.2's
`Nodes` and our `CC4NodesFileReader`; corrected `release_version` (it is `4.0.0.<build>`, per HCD
1.2's DSE 6.8 fixture assertions, not the DSE version). Found a rollback blocker in **our** code:
the CC4 importer moves `nodes/` to `nodes.migrated`, which would leave a rolled-back DSE node
without identity; compat mode must leave the directory in place (plan §6.9). Follow-up
`collect/round2/Q23-nodes-file-followup.md` (encodings, exact field names, a 6.9 fixture).

## 2026-09-24 — A18 received (tests, fixtures, binaries)

**What happened.** Bob pushed `bffd0abdc6` with `A18-tests-fixtures-binaries.md`.

**What we did.** Reviewed (`REVIEW-ROUND2.md`). DSE has no golden bytes for the OSS dialect and only
weak server-side coverage of `c*` sstables, so our lab produces both. DSE's `CrossClusterNodesTest`
confirms a peer without `DSE_GOSSIP_STATE` passes the cross-cluster check (even though the handlers
do run it, contrary to A14.03). `cassandra.yaml` unknown keys are rejected by DSE (A09.01 corrected).
`:dse-db:distTar` builds a Cassandra-only DDAC tarball, not DSE. Follow-up
`collect/round2/Q24-lab-binaries-followup.md`. Plan §6.10.

## 2026-09-24 — Standing instructions for the collector

Added a temporary `AGENTS.md` at the repository root with the collector's standing rules (pull
first, read the reviews, answer rules, where to write, what to commit, what not to touch), so prompts
no longer repeat them. To be removed when the project ends.

## 2026-09-24 — A22 received and rejected

**What happened.** Bob pushed `44fb4f0a7b` with `A22-sstable-flags-followup.md`.

**What we did.** Found that Q22.01/02/03(trie)/05 were answered from **our** `BtiFormat.java`,
`StatsMetadata.java` and `ByteComparable.java` (verbatim lines, our flag names, citations without the
`bdp/` prefix, a DSE file name that does not exist). Rejected those parts in `REVIEW-ROUND2.md`,
accepted the SAI part (Q22.04) and the DSE `ByteComparable.Version` constants, reissued `Q22` as
version 2 with an explicit "DSE tree only" rule, and added that rule to `AGENTS.md`.

## 2026-09-24 — A23 received (node metadata encodings)

**What happened.** Bob pushed `a9f071184c` with `A23-nodes-file-followup.md`.

**What we did.** Reviewed (`REVIEW-ROUND2.md`): DSE's msgpack encodings match our CC4 deserializers;
only field names and plain `InetAddress` fields differ (importer work is small). `release_version`
for 6.9.25 is `4.0.0.6925`. Two errors noted (`partitioner` is written; gossip ordinals 15/21 for
release/DSE version contradict A14.01) → `Q23.06` appended. Plan §6.11.

## 2026-09-24 — A21 received (keyspaces and auth)

**What happened.** Bob pushed `5a9742697e` with `A21-keyspaces-and-auth-followup.md`.

**What we did.** Reviewed (`REVIEW-ROUND2.md`). Keyspace replication strategies now read from the
creation code (A15.06 corrected); DSE auth resource prefixes and permission names known exactly,
which turns "tolerate DSE-only auth rows" into a mandatory WP7 item (our authorizer would otherwise
fail every request of a role holding a DSE-only grant). A21.02's claim that `system.local`/`peers`
are physical tables contradicts A17 and HCD 1.2's virtual views → `Q25`. Plan §6.12.

## 2026-09-24 — A24 received (lab binaries)

**What happened.** Bob pushed `7746265ff0` with `A24-lab-binaries-followup.md`.

**What we did.** Reviewed (`REVIEW-ROUND2.md`): a DDAC build carries the same messaging and gossip
layers as DSE 6.9 (usable for milestones M1/M2), while full DSE is needed later; the released tarball
needs a DataStax account; DSE's serializer test is round-trip only. Plan §6.13 (two-tier lab
binaries). Still expected from Bob: A20 (row/cell wire format), then A22 v2, A23.06, A25.

## 2026-09-24 — A12/A14 overwritten by a rerun; originals restored

**What happened.** After a restart Bob re-ran Q12 and Q14 and pushed `a3a3529272`, overwriting the
reviewed A12 and A14 with rewrites that contradict settled facts (wrong first-message hex, "4.0-style
Initiate breaks DSE", inconsistent ordinal correction, recommendation to publish `NET_VERSION` 1536).

**What we did.** Restored the reviewed originals from `b0201df052`, kept the rewrites as
`*-v2-rewrite-unreviewed.md`, documented the regressions in `REVIEW-ROUND2.md`, and added a rule to
`AGENTS.md`: reviewed answer files are never overwritten; corrections go into `A<nn>-v2-…` files.
Decisions unchanged (handshake design, `NET_VERSION` 12).

## 2026-09-24 — Lab design

**Decision (user).** Prepare a real lab: scripts to launch a DSE cluster on VMs and perform the
upgrade, to run on a Fedora machine; DSE 6.9 will be built there once the collection is done. An
existing in-house Ansible framework (`opensearch-ansible`: DSE/HCD tarball deployments, libvirt
Vagrant test environment, rolling restarts, tools box) is the template.

**What we did.** Surveyed the template (DSE and HCD roles, health-gated rolling restart, Vagrant
scripts, host setup for Fedora) and wrote `plan/lab-design.md`: a separate `dse-to-cc5-lab`
repository derived from it, a new `cc5` role for our Apache-layout tarballs, the CC5 config
derivation table, playbooks for data set, canary, captures, preflight, per-node upgrade, cluster
upgrade, rollback and flag drop, phases L0–L6 with exit criteria. Started the lab repository from
the template.

## 2026-09-24 — A20, A22-v2, A23-v2, A25 received; sstable version decision changed to `bb`

**What happened.** Bob pushed `6215b32289` with four answers. Two of them contained pasted Java
snippets, removed by us before committing (rule reminder issued).

**What we did.** Reviewed (`REVIEW-ROUND2.md`). A20 confirms the write-path wire format at version 11
is Apache 3.0's. A25 confirms `system.local`/`peers` are virtual views over the `nodes/` files (A21
was wrong). A23-v2 confirms the gossip ordinals (A23.01 was wrong). A22-v2, now read from the DSE
tree, revealed that DSE decodes every trie index with its `DSE6` encoding, so `cc` files written by
CC5 are unsafe on rollback: **decision changed — CC5 in `DSE_6` mode writes trie `bb`**, which our
`BtiFormat` already supports (plan §6.14, design §9). One last question to the collector (`Q26`,
SAI directory listing). Lab repository: template adaptation committed and syntax-checked.

## 2026-09-24 — A26 received; collection complete for the plan

Bob pushed `0122b67e1d` (A26): the SAI module does exist in the DSE tree; A06.09's file naming
stands. No open questionnaire remains; everything else is settled in the lab. Collection rounds:
1 (Q01–Q11), 2 (Q12–Q18), follow-ups (Q19–Q26). Next for the collector: DSE build instructions
from the user, then lab support.

## 2026-09-24 — Q27: build-and-run artefacts requested from the collector

With the questionnaires complete, the collector's next task is to build DSE 6.9.25 (instructions
from the project owner), run one or two nodes, and collect the lab artefacts no source reading can
provide: build layout, minimal configuration, gossip values, `nodes/` files, schema dumps, sstable
and commit-log samples, captures, and a script to regenerate them (`collect/round2/Q27`).

## 2026-09-24 — Lab phase L0: DSE cluster up on VMs

**What we did.** Created the `dse-to-cc5-lab` repository from the Ansible template (DSE role switched
to the Cassandra workload and Java 11, TLS optional, OpenSearch parts removed, `cc5`/`ref` groups,
own libvirt domain prefix and subnet), and ran its end-to-end script locally: three DSE 6.8 VMs
(Cassandra workload, internal authentication, security bootstrap) plus a tools box with cqlsh and a
Java driver configuration pinned to protocol v4. Result: all nodes `UN`, one schema version, release
version `4.0.0.6865` (confirms the `4.0.0.<build>` pattern). Two template leftovers fixed on the way
(a variable dropped while trimming the tools defaults, a colliding libvirt domain name). Data-set
role and `dataset.yml`/`verify.yml` written; CC5 tarball build started for the `cc5` role test.

## 2026-09-24 — A12/A14 overwritten a second time by a replayed task; originals restored again

Commit `f490f92b6a` from the collector's restarted queue rewrote the reviewed A12 and A14 once more.
Restored the reviewed versions (`b0201df052`), kept the rewrite as `*-v3-rewrite-unreviewed.md`. The
collector's queue replays finished tasks after a restart; the operator has been told.

## 2026-09-24 — Lab phases L2 and the first hard evidence: DSE reads CC5-written `bb` sstables

**What we did.** Built the CC5 tarball from the branch, wrote the `cc5` Ansible role, the standalone
`cc5.yml`, `upgrade-node.yml` (with a `cc5_start=false` mode), `rollback-node.yml`, capture playbooks
and the lab README; deployed a standalone three-node CC5 cluster (phase L2 green). Then ran the
rollback-format experiment: a CC5 node writing trie `bb` with numeric generations produced an sstable
that DSE 6.8's offline tools and a live DSE node read completely and identically (plan §6.15).
Along the way CC5's own startup checks showed that `bb` cannot coexist with `c*` files and that
UUID sstable identifiers cannot be switched off after the fact; both are now compat-mode rules.
The collector replayed and overwrote A12/A14 again; restored.

## 2026-09-24 — DSE 6.9 builds

**What happened.** The collector built DSE from the 6.9.25 branch with `./gradlew artifacts` in
`bdp/` (about 7.5 minutes, 205 tasks): `dse-6.9.26-0c77b67-bin.tar.gz` (1.6 GB, snapshot version
with the git sha, same branch as the tag), a standalone `cqlsh` tarball and a DDAC tarball. The
build is the first product we can actually run; Q27 continues with the single-node run and the
artefact collection, and the lab's `e2e.sh` accepts the tarball name as is.

## 2026-09-24 — A27: first artefacts from a running DSE 6.9, and a defect found by execution

**What happened.** The collector ran a 6.9.26 node and committed gossip, version, schema, sstable
and node-metadata artefacts (A27). We reviewed them (REVIEW-ROUND2, section A27): the gossip values
confirm the handshake and schema decisions (`NET_VERSION` 1536, schema compatibility `2`); the test
schema and the reproduction script fell short and the SAI conclusion was wrong (`'sai'` is not a class
name), so Q28 asks for a redo plus a two-node run.

**What we verified ourselves.** Feeding the real `nodes/{local,peers}` files (6.9.26 from A27, 6.8.65
from the lab) to main-5.0's node-metadata reader showed that it aborts on the 6.9 peers file (an empty
msgpack map where an array is expected) and silently drops every address on both versions. The
identity fields (host id, tokens, DC, rack, versions) decode correctly. This turns risk R11 into a
known defect with fixtures (plan §6.16).

## 2026-09-24 — A28: the peers file is an array, the truncation record decodes, SAI is there

**What happened.** The collector ran two 6.9.26 nodes and committed both nodes' metadata files, the
requested test schema (with the SAI index created under the name `StorageAttachedIndex`, reversing A27),
and a truncation record. We fed the files to main-5.0's reader again: the two-node peers file and the
truncation record decode correctly, so the node-identity work is reduced to the DSE address keys, the
empty-map case and not renaming the directory (plan §6.16). The committed sstable components are
inconsistent (old data files next to new SAI files) and the two log files were silently skipped by
the repository's `*.log` ignore rule; Q29 asks for both fixes. The DSE-written `t` sstable with its
SAI files will be imported into the lab's CC5 cluster once it is complete, as the read-direction test.

## 2026-09-24 — Read direction verified: CC5 reads a DSE 6.9 sstable and its SAI index in place

**What happened.** With the complete `t` sstable from A29, we loaded DSE 6.9.26's output into the
lab's CC5 cluster twice: through `nodetool import` (data correct, index rebuilt by the importer) and
cold, copied into the table directory of stopped nodes as an upgrade leaves it (data correct and the
SAI index served from DSE's own `ca` files, no rebuild). Both are lab playbooks now, and the cold one was repeated with
a sstable written by the lab's DSE 6.8 (SAI version `aa`) with the same result. Together with the
rollback-format gate this closes the storage question in both directions for 6.8 and 6.9 (plan §6.17).
The questionnaire rounds are complete (A01–A29); the next phase is the code work.

**Next.** The project owner asked to let the collector run the lab on the collector's machine with the
DSE builds available there; the lab repository got a runbook for that and a playbook producing the
DSE-side test sstable from any build (`Q30`). The lab repository was pushed to `eolivelli/dse-to-cc5-lab` (private) the same day and mounted as a
git submodule at `docs/dse-to-cc5/lab`, so the collector works inside the Cassandra checkout and we
control which lab commit is used.

## 2026-09-24 — First lab attempt on the collector's machine fails on libvirt, fixed in the lab

**What happened.** The collector's Fedora host ran Vagrant against the per-user libvirt session daemon
(no private networks there), while the network it created by hand lived in the system daemon. The lab
now forces `qemu:///system` in the Vagrantfile, creates the system default storage pool in the host
setup, ships a host doctor script, adapts the JVM heaps to smaller VMs and lets the storage gates run
with one node per product, so a 16 GB host can run the phases one at a time. The prescription is in
Q30 ("Fix after the first attempt"); the submodule pointer moved to the fixed lab commit.

## 2026-09-25 — The lab runs on the collector's machine: every storage gate green against DSE 6.9.26

**What happened.** After the libvirt fix the collector brought up the three-node 6.9.26 cluster, the
data set and the verification, built the CC5 tarball from the branch, and ran the storage gates with
one node per product: DSE 6.9.26 reads the CC5-written `bb` sstable (the rollback direction was so far
confirmed only on 6.8), and CC5 reads the 6.9.26 sstable with its SAI index in place. He also took the
first packet captures of a running 6.9.26 cluster. They lack the internode handshake, which needs a
node restart under capture; Q31 adds a lab playbook for exactly that. The 6.8 pass was dropped from
Q30 as redundant.

**Handshake captures.** The lab got `capture-handshake.yml` (drain, capture with a short snaplen,
restart the last node, trim, fetch); two silent failure modes were found and fixed on the way (a stale
capture file blocked `tcpdump` after it dropped privileges, and systemd's start-rate limit refused the
restart). The 6.8.65 handshake captures are committed under `captures/hs-6865-lab/`; the 6.9.26 ones
are Q31 for the collector.

## 2026-09-25 — Collection complete: the 6.9.26 handshake on the wire

**What happened.** The collector ran the handshake capture on its 6.9.26 cluster and committed the
trimmed files (A31). The bytes match A12 exactly (msg1 flags for relative version 6, msg2 = 1536,
msg3 = version + address + DSE parameters block), which closes the last open question of the
handshake design with evidence from the wire. The artefact collection (A01–A31) is complete; the
remaining work is code (WP1–WP12) with the lab as the regression harness, and the collector's next
tasks will be lab runs of the mixed cluster once the compatibility code exists.

## 2026-09-25 — The staged implementation plan

**What happened.** With the collection closed, two read-only surveys of `origin/hcd-1.2.3` and this
tree sized the wire work (HCD 1.2 speaks to DSE at version 11 with 4.0-layout payloads: the port is
the handshake, the legacy message codec, the legacy frame codecs and six serializers) and located
every entry point of the compatibility mode. `plan/stages.md` turns the work packages into thirteen
self-contained, reviewable stages with their tests, ordering and effort; the last one is the
container-based upgrade tests that the collector will write in the private HCD repository from the
images on the owner's private machine once everything else is done. The plan awaits the owner's
review before the first line of code.

**Review outcome (same day).** The owner approved the staged plan with four decisions: an explicit
upgrade marker file instead of release-version heuristics for the "DSE peers present" startup
check; DS-only read features fail fast in compatibility mode; DDL is refused during the mixed
period; the legacy LZ4 codec is restored now and validated in the lab with compression on. Coding
starts with stage 0.

## 2026-09-25 — Stage 0 delivered: the fixtures

**What happened.** Branch `dse-to-cc5-s0-fixtures`, pull request #14 on the fork: every artefact the
later stages are tested against, under `test/data/dse-compat/` with a provenance README, a typed
loader and a sanity test (five tests green). Node metadata files of 6.8.65 and 6.9.26, one `bb`
sstable with SAI components per version, the handshake bytes of both versions extracted from the
packet captures with a small pcap parser kept under `docs/dse-to-cc5/tools/`, and a DSE 6.8.65
commit log segment plus hints file with known rows produced by a new lab playbook. Q32 asks the
collector for the 6.9.26 segment and hints file with the same playbook. No product code changed.

## 2026-09-25 — Stage 1 delivered: the flag

**What happened.** Branch `dse-to-cc5-s1-flag`, pull request #15: `internode_compatibility_mode`
(`NONE`/`DSE_6`) in the configuration and as a system property, the `DSE_6` requirements (storage mode
`HCD_1`, `bti` format, Paxos v1, refused otherwise), what it forces (numeric sstable generations, trie
version `bb`, with a second check after the formats load because the trie version is read once at class
initialisation), the single gate `isDse6CompatibilityMode()`, and `nodetool compatstatus` with the
per-peer messaging versions over JMX. Tests: ten configuration tests, two nodetool tests, an in-JVM
smoke test proving a fresh `DSE_6` node writes `bb` files with numeric generations, the existing
configuration suites unchanged, and the three in-JVM invariance tests of the ground rules green.
The smoke test caught an ordering mistake (the trie check ran before the formats were loaded) before
review did.

## 2026-09-25 — Stage 2 delivered: startup checks and the upgrade marker

**What happened.** Branch `dse-to-cc5-s2-startup-checks`, pull request #16 (stacked on #15): the
explicit marker file `<metadata_directory>/dse-upgrade-in-progress` decided at the plan review, a
startup check that refuses `DSE_6` when the data directories already hold files DSE could not read
after a rollback (trie newer than `bb`, big newer than `me`, UUID-named sstables, commit logs above
the 4.0 line) and writes the marker, and a check that refuses `NONE` while the marker exists, with an
override property. Nine unit tests, the existing startup-check suite unchanged, the in-JVM smoke test
green with the marker. The lab's `upgrade-node.yml` writes the marker before the first CC5 start and
`rollback-node.yml` removes it.

## 2026-09-25 — Stage 3 delivered: the DSE node-metadata import

**What happened.** Branch `dse-to-cc5-s3-nodes-import`, pull request #17 (stacked on #16, with the
stage-0 fixtures merged in): the reader accepts DSE's address keys, treats the empty peers map of a
single 6.9 node as "no peers", refuses an unexpected map layout clearly, and in `DSE_6` mode leaves
the DSE files where they are with an import marker instead of renaming the directory. Eight tests
over the real 6.8.65 and 6.9.26 files (two of my expectations were wrong at first: the 6.9 file comes
from the two-node run, whose second node listened on another port); the two existing node-file
suites unchanged. The defect found on 24 September, a start aborted by the empty peers file, is closed.

## 2026-09-25 — Stage 4 delivered: DSE grants and index classes

**What happened.** Branch `dse-to-cc5-s4-auth-index`, pull request #18 (stacked on #17): the
authorizer skips, and logs once, the permission names and resource types DSE leaves in
`system_auth` (until now one such row broke every request of the role), the DSE 6.8 SAI class name
is an alias of ours, and in `DSE_6` mode an index type this software lacks loads as a no-op index.
Four new tests (one caught the permissions cache masking a revoke in the test itself), the existing
authorizer and index suites unchanged. Stages 1 to 4 are now up for review as four stacked pull
requests; stage 5, the mixed-dialect test harness on the HCD 1.2 dtest jar, is next.

## 2026-09-25 — Stage 5 delivered: the mixed-dialect harness

**What happened.** Branch `dse-to-cc5-s5-harness`, pull request #19: HCD 1.2 nodes play the DSE
cluster inside the in-JVM dtest framework (messaging version 11, trie `bb`, numeric generations),
nodes are upgraded in place to `DSE_6`. Getting there took a chain of small discoveries, each now
handled by the harness or its build script: the HCD 1.2 dtest jar carries the signature files of a
merged signed dependency and the JDK silently refuses all its classes; HCD 1.2's older memory meter
needs module opens on JDK 17; a shared native-library interface has a different shape on the 4.0
line; the in-JVM defaults carry keys the 4.0 line rejects, and its exit on a bad configuration is
silent; HCD 1.2 names sstables with UUIDs by default, which `DSE_6` rightly refuses. With all that
in place the harness ran stages 1 to 4 end to end on a former "DSE" node. The only remaining failure
is the one stage 7 removes: the upgraded node cannot yet serialize a gossip shutdown for a version-11
peer.

## 2026-09-25 — Stage 6 delivered: the handshake

**What happened.** Branch `dse-to-cc5-s6-handshake`, pull request #20: the pre-4.0 handshake ported
from HCD 1.2 and gated by the mode. DSE's first message and plain pre-4.0 ones are decoded only in
`DSE_6` mode and answered with version 11 at once; the third message completes the handshake and the
legacy frame codecs are installed; towards a DSE peer we send the pre-4.0 first message when we know
it, and a DSE reply to our 4.0-style one makes us reconnect at 11. Twelve unit tests, several over
real sockets with the captured bytes; the harness now shows the upgraded node recording the HCD 1.2
peer at version 11; the invariance suites unchanged. The pre-4.0 address encoding had to be
restored in the endpoint serializer, and the message-size inference gained the version-aware form
the legacy decoder needs, whose pre-4.0 body comes with stage 7. An umbrella pull request against
`main-5.0` of the fork, from an integration branch advanced at every stage, lets the owner review the
whole while the stages progress.

## 2026-09-25 — Security gap found: DSE deny lists would be ignored

**What happened.** The review of stage 4 compared our authorizer with the `system_auth.role_permissions`
table captured from DSE 6.9.26: DSE also stores a deny list (`restricted`, set by `RESTRICT`) and
delegations (`grantables`, set by `AUTHORIZE FOR`), and this software reads neither. A restricted role
would silently regain access after the upgrade; row-level access control, stored as `rows/…`
resources, has the same problem. **Decision (project owner):** fail fast. In `DSE_6` mode a node refuses
to start while such controls exist (stage 9), and `SECURITY.md` describes the gap; it becomes the first
section of the runbook. Lost delegations and DSE-only permissions only remove access and are warned
about. Until stage 9 lands, no build of this work may run on a cluster that uses either control.

## 2026-09-25/26 — Review round, stages 7 to 10, and the security fail-fast

**What happened.** The project owner asked for every patch to be reviewed by a picky reviewer before it is
pushed, and for independent work to run in parallel worktrees (later reduced to one task at a time to avoid
conflicts). The stages already pushed (0–6) were reviewed after the fact; the reviews found real defects and
all findings were fixed, among them: our first connection to a DSE node could never complete its handshake
(the legacy version byte made DSE echo 12; now at least 13, so DSE answers 1536 and we retry at 11); the check
that the trie format is `bb` never ran on a daemon start; offline sstable tools would write files DSE cannot
read; three of four startup refusal messages were unreachable; the node-metadata import marker was not durable
and survived a rollback (then, once fixed, its flush deadlocked node startup, found by the in-JVM harness and
fixed with an asynchronous completion); DSE search indexes stopped tables from loading; CI would have run the
HCD-dependent tests without their jar.

Stage 7 (PR #24) delivered the pre-4.0 message codec and the read guard; its review turned a connection
reconnect loop on refused verbs into an up-front refusal, gated every pre-4.0 layout on the mode, and added a
byte-level audit. In-JVM, upgraded nodes now read, write, batch, run LWTs, truncate, maintain views and forward
across two datacentres with HCD 1.2 nodes at version 11. Stage 8 (PR #22) rewrote the gossip-ordinal
translation (the old one stored the native port as an address) and found that HCD 1.2 is not a stand-in for
DSE's gossip; decision: translate only for peers identified as DSE (8b). Stage 9 (PR #25) delivered the
operational guards, the DDL freeze and the security fail-fast; stage 10 (PR #23) proved DSE's commit log
replays unchanged (and made a replayed DSE segment not replay again), that DSE hints files are never read, and
the rollback cleanup list.

**Security.** The stage 4 review found that DSE's deny lists (`RESTRICT`) and row-level access control would be
silently ignored, which grants access. Decision (owner): fail fast — a node in `DSE_6` refuses to start while
they exist; `SECURITY.md` documents it and becomes the first section of the runbook.

**Decisions recorded:** `AGENTS.md` stays tracked and is deleted in the final commit; the upgrade goes from DSE
straight to `main-5.0` (HCD 2.0), HCD 1.2 is only a test stand-in. Open: the reconciliation-read deviation
(stage 7) awaits sign-off; the RLAC extensions check; the SAI version pin; collector questions Q32 and Q33.

## 2026-09-26 — Lab milestone M1 on DSE 6.8.65: two attempts, two blockers found and fixed

**What happened.** The collector does not work at weekends, so the local lab went first. The umbrella build was
installed in place on node 3 of the DSE 6.8.65 cluster in `DSE_6` mode. Attempt 1 did not start: upstream
`main-5.0` refuses any loaded keyspace with LocalStrategy, and DSE has two (`dse_system_local`,
`dse_insights_local`). They stay after the flag is dropped, so stage 4 now accepts exactly these two in every
mode and keeps them out of ring operations. The rollback exposed a lab bug (the upgrade playbook recomputed its
timestamp at each use and scattered the backups); the node was recovered by hand and the playbook fixed.
Attempt 2 got through the schema, DSE's data files and SAI indexes, and stopped on a hidden column (`.v`) of a
materialized view: DSE decides a view row's liveness by that hidden cell. Stage 4 now reads it as the row's
liveness, proven on the real DSE sstable. The rollback was clean. The lab's permission table also showed that
DSE stores `GRANT MODIFY` as `UPDATE` + `TRUNCATE`; decision: the pair becomes `MODIFY`, a single one is never
widened (`SECURITY.md`). Open: views in the mixed phase (mutations, digests, repair disagree on the hidden column).

## 2026-09-27 — Lab milestone M1 reached on DSE 6.8.65

**What happened.** Over the weekend the local lab went from the first failed start to a working mixed cluster:
node 3 on this software in `DSE_6` mode, nodes 1–2 on DSE 6.8.65. The attempts found and fixed, in order:
DSE's LocalStrategy keyspaces, DSE's hidden view columns on disk and then on the wire (owner decision: translate
them), this software adding its tables to DSE's replicated system keyspaces (now frozen in `DSE_6`, DSE's schema
pulls answered empty), and the legacy LZ4 hand-off main-5.0 had dropped. Operationally: DSE's NodeSync kills its
own connections to a non-DSE peer (runbook: disable it first); a rollback must restore `system` and
`system_schema` from the upgrade snapshot. Final state: handshake at 11 confirmed on the wire, all nodes `UN` on
both products for hours, every table and the view right at ALL through either product with LZ4 on, view writes,
deletes and TTLs visible across the products, DSE's schema untouched.

## 2026-09-27 — Upgraded node no longer makes DSE log handshake errors

**What happened.** M1 had left two operational follow-ups. Every probe an upgraded node sent made each DSE node
log an ERROR stack, and the startup access-control check could time out while the connections to DSE came up.
Stage 8 now connects at version 11 straight away to the saved peers whose release has the DSE 6 form
`4.0.0.<build>`. Stage 9 retries the check for up to two minutes (a property) before refusing the start. On the
lab, node 3 was rolled back (restore from snapshot, clean DSE start) and upgraded again with the new build. DSE
logged no handshake error at the first start or at a restart; the access-control check passed at once. The lab's
install role kept the first extracted build (every build has the same version); it now re-extracts when the
tarball changes (lab `f88cbd1`). Two errata on the collector's answers were recorded: A01 (`release_version` has
a fourth component) and A12 Q12.05 (DSE's LZ4 blocks carry a checksum). Runbook text for a whole-cluster restart
and for DSE's expected `Seed gossip version is 11` warning is in `plan/stages.md`.

## 2026-09-28 — Stage 6: DSE's abandoned handshake socket no longer logs an ERROR

**What happened.** The lab showed that a DSE node which stored version 12 for an upgraded node sends a plain pre-4.0
first message at 12, gives up the socket after our answer of 11, and reconnects at 11. The upgraded node logged one
`Timeout handshaking` ERROR per reconnection. In `DSE_6` mode that timeout (request at 12, answered 11, no byte of a
third message) now logs at DEBUG and closes the socket if still open. Every other timeout, and `NONE`, are
unchanged (PR #19, `64a5de273b`, merged forward into stages 7 to 10; umbrella `2ba4f8d375`). The lab log excerpts
are in `collect/answers/captures/lab-6865-reconnect-at-12/`. The 2026-09-27 lab logs already answer one of the new
M1 checks: after DSE's flagged `0xFF` first message DSE also reconnects, and that timeout is still an ERROR
(follow-up). Open in stage 8: evidence that a peer is DSE based on a request at 12 is unreachable per the lab.

**Second follow-up, same day.** DSE's own flagged first message (version 255) is treated the same way by DSE: it
closes the socket after our 11 and reconnects at 11 (A19 Q19.02 was wrong). The upstream handler never cancels its
handshake timeout on close, so the upgraded node still logged a late ERROR. In `DSE_6` both cases are now quiet and a
close cancels the timeout (`609884ac9d`, umbrella `2e44f72aea`); on the lab a DSE restart leaves no ERROR on any node.
The same restarts reproduced the lost-ECHO problem (a restarted DSE node stays down on the upgraded node); a stage 8
follow-up retries the ECHO to DSE peers.

## 2026-09-28 — A restarted DSE node no longer stays down on the upgraded node

**What happened.** The lost-ECHO problem was a DSE refusal: while it starts, DSE answers the upgraded node's ECHO
with a failure response, and upstream never sends the ECHO again, so the DSE node stayed down on the upgraded node
until its next restart. Stage 8 now resends a refused or unanswered ECHO to DSE nodes in `DSE_6` mode
(`e5a6bae330`, umbrella `3addb91870`). On the lab, six DSE restarts all ended with the node up on the upgraded node;
twice the retry was needed, 1.5 s after the refusal. Log, view and count checks passed afterwards. The worker also
found that stage 4 broke a unit test that mocks the schema (fix in progress). DSE re-enabling NodeSync at every start
produces connection errors until it is disabled again; the collector is asked for a persistent switch (Q34.10). The stage 4 test fix landed the same day (umbrella `39e06bfe6b`, test only).

## 2026-09-28 — SAI version pinned during the upgrade; runbook draft; collector briefing

**What happened.** The owner decided that the SAI on-disk version is pinned for the whole upgrade (a runbook step).
On the lab (DSE 6.8.65) an upgraded node running with `-Dcassandra.sai.latest.version=aa` wrote index files that
DSE read as they were after a rollback; without the pin (the build's default `ec`) DSE ignored them and rebuilt the
index of that sstable at startup, keeping both sets of files. The lab upgrade playbook now pins the version from the
node's DSE release. `RUNBOOK.md` was started as the draft of the stage 12 runbook, with the pin as a full procedure
and the runbook items found so far. Q34 gained the SAI checks for 6.9.26 (`ca`), and a briefing for the collector
(`collect/round2/BRIEFING-2026-09-28.md`) summarises the project and orders the pending work: Q34, Q34.10, Q33, Q32.

## 2026-09-28 — The SAI version pin is enforced at startup

**What happened.** Owner decision: fail fast. In `DSE_6` a node now refuses to start unless the SAI on-disk version is
pinned to the version of the cluster's DSE release (6.8 → `aa`, 6.9 → `ca`), derived from the releases stored in
`nodes/local` and the saved peers; with no release stored, `aa` or `ca` must be set explicitly. A custom SAI version
selector and mixed DSE versions are refused; an override warns on every start; `compatstatus` shows the pin (stage 9,
`1503763276`..`b8fc83ec78`, umbrella `2d6a26e3f4`). On the lab (6.8.65) the node started with the pin and logged
where `aa` came from; without the pin the start was refused with the line to add. The status summary for management
was written the same day (demo today on one node, a whole-cluster demo in about two weeks, four to six weeks to done);
TDE tables are out of scope until the known TDE bugs of `main-5.0` are fixed.

**Owner requirements, same day.** Two deliverables are required for the initiative to be done: the runbook (stage
12) and a preflight inspection tool run on every DSE node before the upgrade (new stage 12b): read-only, from the
files on disk plus optional `nodetool`, failing when a forbidden feature is present, with JSON reports that can be
aggregated across hundreds of nodes. Not started yet.

## 2026-09-28 — Milestone M1 reached on DSE 6.9.26 (collector)

**What happened.** The collector ran M1 on the 6.9.26 cluster with the lab playbooks: the upgraded node served data
and the materialized view correctly through both products, wrote `SAI+ca+` index files, survived a restart and a
145-minute soak, and was rolled back; DSE 6.9.26 read the index files it wrote without a rebuild. The soak was
disturbed by the commit-log fixture playbook running against the same node (a test-procedure accident; a clean
re-run is asked). The collector also answered the mixed-phase questions (RLAC key `DSE_RLACA`, DSE holds back hints
for upgraded nodes, digest and paging formats confirmed; a contradiction on HINT acknowledgements to resolve), found
how to keep NodeSync off across restarts (`nodesync: enabled: false`), and delivered the 6.9.26 commit log and hints
fixtures. Review: `collect/REVIEW-ROUND3.md`; follow-ups: `collect/round2/Q35-m1-6926-followup.md`.

**Later the same day (A35).** The collector's clean soak on 6.9.26 passed (121 minutes, no error on any node,
counts right, SAI pin reported `ca`), closing M1 on DSE 6.9.26. The errors of the first soak were DSE start attempts
on the upgraded node. The collector corrected an early answer: DSE acknowledges every HINT, so hints this software
sends to DSE nodes must wait for that acknowledgement (stage 7 follow-up). DSE 6.9 asks upgraded nodes for their
schema at every gossip event, which the runbook now sizes.

**A36, same evening.** The collector described how each forbidden DSE feature shows on disk (workloads in
`nodes/local` and `nodes/peers`, the Search index class, `graph_engine`, the Analytics/DSEFS/Advanced Replication
keyspaces, DSE auth settings, JavaScript UDFs, the release files). It is now the detection table of the preflight
tool (stage 12b). One contradiction with an earlier answer (how proxy grants are stored) is left to confirm.

**Owner decision 3j, same evening.** DSE Search (Solr) and DSE Graph are not supported by HCD 2.0 and never will
be: the preflight tool fails on any trace of them and an upgraded node in `DSE_6` refuses to start (instead of
loading a Solr index as a no-op). Queued as a stage 9 follow-up. Extended the same evening: only DSE core
(the Cassandra workload) is in scope, so Analytics (`dse_analytics`, `HiveMetaStore`), DSEFS/CFS (`dsefs`, `cfs`,
`cfs_archive`) and Advanced Replication (`dse_advrep`) are refused the same way, even when their keyspaces are empty.

**Stage 9, RLAC key (same day).** With Q33.02 answered, a table carrying DSE's only row-level access control key,
`DSE_RLACA`, now refuses the start in `DSE_6` like `RESTRICT` and the row grants; other extension keys went from a
warning to one INFO line (stage 9 `0d922b57c0`, PR #30, umbrella `3da5e4e61a`). A `RESTRICT ROWS` run on DSE during
the upgrade cannot be seen by upgraded nodes, so the runbook forbids access-control changes on DSE during the upgrade.

**Decision 3j delivered (same evening).** In `DSE_6` a node refuses to start on any trace of DSE Search, Graph,
Analytics, DSEFS/CFS or Advanced Replication, listing every trace and the fix on DSE (stage 9 `28cd0363b4`, umbrella
`f586fb156f`); Solr indexes are no longer loaded as no-op indexes. `solr_admin` and DSE's placeholder workload
`Unknown` are not traces, and the only override covers stale `nodes/peers` entries (confirmed by the owner). The
lab node started with `Non-core DSE traces: none`.

**6.9.26 fixtures (same day).** The collector's 6.9.26 commit log segment and hints file are in the stage 0 and
stage 10 tests: the segment replays like the 6.8.65 one, the hints file is left unread, and both DSE hints files
decode at DSE's messaging version (umbrella `0934a56a5c`). Q32 is closed.

## 2026-09-29 — Hints to DSE nodes wait for DSE's acknowledgement

**What happened.** Stage 7 counted hints sent to DSE nodes as delivered once sent, on the strength of an early answer
that DSE's HINT is one-way; the collector corrected it (DSE acknowledges every hint it applies). This fork has no
same-schema-version gate on hint dispatch, so those hints do flow during the mixed phase, and a hint DSE dropped was
lost. Hints to DSE nodes now wait for the acknowledgement; a missing one keeps the file, which is sent again, and a
rate-limited WARN names a node that keeps not acknowledging (stage 7 `741f28f91c`, merged forward; umbrella
`34c99d5e9c`). On the 6.8.65 lab, hints written while a DSE node was down were delivered, acknowledged and deleted
after it came back, and the rows are on that node. The umbrella PR #21 was retitled as the tracking PR.

**Stage 9 wording (same day).** The NONE-mode refusal of a leftover DSE-only index no longer suggests a no-op-index
workaround, which cannot work for Search indexes outside `DSE_6`; it states that the index must be dropped on DSE
before the upgrade (owner decision; stage 9 `337a90ddaa`, umbrella `be25eaa967`). Work paused here at the owner's
request; next is stage 11.

## 2026-10-02 — Stage 11 part A: canary, cluster playbooks, M2, M3 and M5 on DSE 6.8.65

**What happened.** After a host reboot (lab networks restarted by hand), the lab gained a canary client, a cluster-wide
upgrade playbook with gates between nodes and a flag-drop playbook (lab `d7ea459`). On the mixed cluster, M2 (reads,
writes and paging across the two products), M3 (LWT, counters, batches, views, hints) and M5 (rollback rehearsal after
an hour under traffic, then re-upgrade) passed: 80 672 canary operations with no failure in the M5 run. The runs found
one HCD 2.0 bug (read repair to a DSE replica, stage 7 fix in progress), that DSE cannot send its SAI multi-range
reads to an upgraded node, that DSE strands its hints for upgraded nodes, and a topology-log churn on DSE. The runbook
draft now has the per-node preflight, gates and flag-drop procedures.

**Read-repair fix (same day).** The speculative read-repair write to a DSE replica at version 11 crashed with an
`ArrayIndexOutOfBoundsException`; fixed in `DSE_6` (stage 7 `2fc263d753`, umbrella `495b9dfb73`), NONE unchanged, with
an audit of the same pattern across the tree that found no other reachable site.

## 2026-10-03 — Collector answers A37, A38; owner decision 3k

DSE stores grants as names (A36's bit mask was wrong); DSE 6.9.26 stores `GRANT MODIFY` as `MODIFY`. DSE uses its SAI
multi-range read only while it believes every node is DSE, so the lab failure means DSE takes the upgraded node for a
DSE node; under investigation in stage 8 with the topology churn. Owner decision: SAI queries coordinated by DSE must
work during the mixed phase, and DSE 6.9 is the release that matters.

**Owner decision 3l (same day).** Instead of deleting the DSE hints a node holds for already-upgraded nodes, HCD 2.0
will replay them when that node switches, so those writes arrive within minutes rather than at the repair after the
flag drop. Queued as a stage 10 follow-up.

## 2026-10-02/03 — DSE-coordinated SAI queries work; DSE topology churn gone

**What happened.** Both problems were on our side. DSE kept the `dse_version` node 3 had while it ran DSE and kept
sending SAI range reads with its multi-range verb; upgraded nodes now gossip a DSE state with version 6.8.1, which
turns that off, and SAI queries coordinated by DSE work at ALL and QUORUM on the lab. The churn came from upstream
CASSANDRA-19983 (a node answers a digest about itself with all its states) combined with DSE running its listeners for
every state received; DSE peers now get only the delta (stage 8 `8b35773dbc`, `7b55e5c7a7`; umbrella `0efa882080`).
Side effects: DSE counts upgraded nodes as DSE 6.8.1 (NodeSync must stay off, a downgrade WARN); on DSE 6.9 the
6.9-only features are off while an upgraded node is in the cluster, to be confirmed on 6.9.26 by the collector (Q39).

**Decision 3l delivered (2026-10-03).** In `DSE_6`, HCD 2.0 now converts the DSE hints files it finds when hints
dispatch starts and delivers them, deleting each DSE file only after its hints are safely on disk (stage 10
`ed736e0955..d1ee5394d6`, umbrella `9eb2063496`). Because a rollback deletes HCD 2.0's hints files, the runbook now
drains hints before a rollback. On the lab, DSE hints held for an upgraded node and for a down DSE
node were converted at the switch (582, none dropped) and delivered within seconds; the lab's rollback now drains
hints first (lab `ed17343`).

## 2026-10-03 — Stage 12b delivered: the preflight inspection tool

PR #34 adds `tools/bin/dsepreflight`, run on every DSE node from the unpacked HCD 2.0 tarball without writing to the
node. It reads DSE's configuration, nodes files and schema and auth sstables offline, blocks on every forbidden feature
(non-core workloads and keyspaces, Search, Graph, Advanced Replication, DSEFS, unloadable classes, LDAP/Kerberos, RESTRICT
and row-level access control, non-Java UDFs, TDE, legacy auth tables, compact storage, old sstable formats, releases
other than 6.8/6.9), warns on the rest, prints the SAI version to pin and the settings to carry, and aggregates the JSON
reports of a whole cluster. On the 6.8.65 lab both DSE nodes and the aggregate report READY, and a doctored copy of a
node's files is blocked. The runbook preflight now starts with it (umbrella `8545e7931e`).

**Owner decisions 3m and 3n (same day).** The preflight tool's policies are confirmed (proxy and `search/` grants warn;
scheme permissions and TDE block; only 5.x peers count as upgraded; a missing TOC only warns), TDE support stays a
follow-up, and the lab refuses hints dropped for a dropped table. M4 approved; the collector's 6.9.26 runs (Q39) start
on Monday 2026-10-05.

## 2026-10-03 — Lab M4: full rolling upgrade and the first flag drop on DSE 6.8.65; LWT bug found

The preflight tool passed on both DSE nodes, the cluster playbook upgraded them under the canary (DSE hints converted
at each switch), M2 and M3 passed with every node on HCD 2.0 in `DSE_6`, and the first flag drop completed: NONE on all
nodes, one schema version, repair and DDL allowed again, 19 322 canary operations without failure. The post-drop checks
found that DSE's Paxos state rows (version 1024) cannot be read, so LWTs on partitions that took an LWT on DSE shortly
before the upgrade fail; fix in progress, lab reproduction kept until the rows expire.

## 2026-10-03 — LWT bug fixed: HCD 2.0 reads the Paxos state DSE left behind

DSE stores its own messaging version (1024 on 6.8.1+, 1536 on 6.9.7+) next to the Paxos state in `system.paxos`, with
the update in the layout of DSE's WRITES version (DSE_68 from 6.8 on). HCD 2.0 decoded it as its own layout, so LWTs
on those partitions timed out, and by 13:34 UTC Paxos repair had logged over 520 000 errors on each of two of the
three lab nodes. HCD 2.0 now decodes DSE's versions with the DSE 6.8 layout, in every mode because the rows outlive
the flag, and refuses unknown versions with a clear error (runbook section 6 gives the remedy). A second bug found on
the way (a deleted row broke the flush of `system.paxos` and stopped a lab node once) is fixed too. Stage 7
`3d2a40db90`, merged into s8, s9, s10 and s12b, umbrella `1c3056b3ae`; tests on 118 real DSE rows and a three-node
in-JVM test. On the lab (build `8545e7931e` + `3d2a40db90`, 2026-10-03 13:34–13:40 UTC), LWTs through every node and
every repair form succeed with zero errors since the restarts (capture `m4-6865-paxos/after-fix/`). Runbook: the LWT
limitation is lifted (a build requirement in section 1 instead); keep `paxos_variant: v1` as long as runbook section 5
says. Still open: a DSE 6.9 capture of `system.paxos` (Q39.08) and what the rollback's restore of `system.paxos` means
for LWTs (M5).

## 2026-10-03 — Lab M5 on DSE 6.8.65: Paxos state at the rollback

With the lab reset to DSE 6.8.65 and node 3 on HCD 2.0 (umbrella `6c0d06ea72`), M2 (275), M3 (30) and the hints checks
passed, LWTs on rows DSE wrote work through every node, and no node logged an error. Some first runs failed because of
the checks themselves: M2's markers for the fixed DSE SAI issue were stale, the hints check let other replicas answer
for the restarted one, and the conditional-batch check lost a race between the client's timestamp and the ballot's;
lab `c4d7311` fixes the three checks and adds a hold to the lab rollback playbook. The rollback replaces
`system.paxos` with the pre-upgrade snapshot (no row written by HCD 2.0 survives, DSE reads the rest without error).
With Paxos states written directly into `system.paxos` (controls show both products complete such rows like real
ones), the lab showed what that costs: a value accepted by a quorum that included the rolled-back node but not yet
committed was lost, and a proposal accepted before the upgrade by that node but never by a quorum came back after the
rollback and overwrote a newer committed value, once a quorum formed from that node and a replica that had missed the
later commits. A SERIAL read of the affected partitions through a DSE node, after HCD 2.0 stops and before DSE starts,
prevented both. The runbook's rollback gets that step (section 4, steps 5–6); capture
`collect/answers/captures/m5-6865-paxos/`. Owner decision the same day: `paxos_variant` pinned to v1 (decision 3o).

## 2026-10-03 — Exactly `paxos_variant: v1` in `DSE_6`

Following decision 3o, `DSE_6` now accepts exactly `paxos_variant: v1`:
`v1_without_linearizable_reads_or_rejected_writes` and the v2 variants are refused at startup and at runtime (the JMX
refusal is counted in `compatstatus`). With the non-linearizable v1 variant a SERIAL read still completes the rounds
its quorum reports but proposes nothing, so it does not fence a proposal accepted by a minority it did not hear from,
and LWTs would not be linearizable against DSE. `NONE` is unchanged. Stage 9 `50512c56c3`, merged into stage 12b
(`dfc6534acb`, the preflight test checks `v1`) and the umbrella (`07d065b01a`). The runbook quotes the refusal texts
(section 6).

## 2026-10-04 — `dsepreflight --paxos-rollback` for the rollback's Paxos steps

The preflight tool gets a mode that automates runbook section 4 steps 5–6 on the stopped node: it lists the open Paxos
rounds of the data directories and of the `pre-cc5` snapshot, each sstable on its own (time-UUID timestamps, empty
proposals flagged, DSE or HCD 2.0 named as writer), decodes the partition keys into CQL literals checked by round
trip, applies the replication-factor rules and writes separate SERIAL and LOCAL_SERIAL cqlsh files. It lists each read
only at the table's serial consistency: it decides alone where both levels are the same quorum, otherwise it asks for
`--serial-consistency`. It flags (exit 1) a layout that looks already restored until told where HCD 2.0's sstables
went (`--paxos-dir`) or that `system` was not restored (`--not-restored`). Stage 12b `2a6516f5b4` (19 new tests, one
of them on the M5 lab sstables), umbrella `51d504d9c7`, which the runbook now requires. Not yet run on the lab, and no
sstable of `system.paxos` written by DSE is among the test data yet; the collector's Q39.08 capture should provide
one.

## 2026-10-04 — Collector's milestones on DSE 6.9.26 (A39); a batchlog bug found

On the collector's DSE 6.9.26 cluster, with umbrella `51d504d9c7`, the preflight tool reported READY on the three
nodes, node 3 was upgraded under the canary, DSE-coordinated SAI queries returned the right rows at ALL and QUORUM, M3
passed (30/30, LWTs included) and the rollback rehearsal and re-upgrade ran without a failed or wrong read: M3 is
reached on 6.9.26 and M5 with caveats. M2 is not reached: a missing lab scratch table, then a table created through a
DSE node during the mixed phase (which the runbook forbids), left its cross-product sections unrun. DSE 6.9 stores
version 1536 with the DSE 6.8 layout in `system.paxos`, as the Paxos fix assumed; our build decodes the collector's
real sstables. Following up a remark of the answer found a new bug: a batch DSE leaves in `system.batches` (same
version tags) stops the batchlog replay of an upgraded node for good; a stage 7 fix is in progress. The review
(`collect/REVIEW-ROUND3.md`, A39) also asks the runbook to bound the mixed phase by the smallest `gc_grace_seconds`
(DSE holds its hints for upgraded nodes until it is upgraded itself, and repair is refused meanwhile). Q40 asks the
collector for the remaining facts, first a live LWT check on DSE's 6.9 Paxos rows before they expire.

**Owner decision 3p (2026-10-04).** A schema change run through a DSE node during the mixed phase stays a known
limitation: DSE cannot be changed, so nothing prevents it, and no new detection is built. The runbook lists it among
its known limitations with its observed effects, the signals that show it (the ignored schema pushes counted on
upgraded nodes, and the DSE schema version checked before every node) and what to do if it happens.

## 2026-10-04 — Batchlog: HCD 2.0 replays the batches DSE left behind; runbook time limit

DSE stores its messaging version next to each batch in `system.batches`, as in `system.paxos`. HCD 2.0 decoded those
batches with that version as is: the first one threw outside the replay's error handling and stopped every later
batchlog replay on the node (re-sending the batches ahead of it every cycle), in `DSE_6` and after the flag drop. The
stored version is now mapped as for the Paxos rows, in every mode; a batch that still cannot be decoded is kept,
reported at every start and every 10 minutes, and never blocks the others. Stage 7 `caa5e69dc7` and `2931081c78` (the
error says repair waits for the end of the upgrade), with eleven unit tests and two in-JVM tests, all failing without
the fix; merged into s8, s9 (where one in-JVM test enters the mode on a restart, `85b0a3933a`), s10 and s12b, and the
umbrella (`c47d5594b0`), with the collector's DSE 6.9.26 Paxos sstables as fixtures of the Paxos tests and of
`dsepreflight --paxos-rollback`. The runbook now requires that build, checks `system.batches` before the drain of a
DSE node and before a rollback, explains the kept-batch error, and bounds the mixed phase: a full repair on DSE right
before the first node, and everything up to the repair after the flag drop within the smallest `gc_grace_seconds` (§1
item 6).

**Upstream bug noted (2026-10-04).** Reviewing the Paxos state loading path for A39 turned up an Apache Cassandra bug
unrelated to DSE: the Paxos state purge compares ballot timestamps in 100 ns units with a bound in microseconds
(CASSANDRA-19617 code, 4.1.6 and later, also in `main-5.0`), so the `repaired` purge grace is a tenth of the
configured value. A draft ASF JIRA went to the owner; it is a separate initiative, not part of this upgrade work.

## 2026-10-04 — Lab M5b: a rollback with `dsepreflight --paxos-rollback`

On the 6.8.65 lab, node 3 on HCD 2.0 `6c0d06ea72` (from M5) held Paxos state of its own (chained LWTs, LWTs that did
not apply, logged batches through every coordinator, and three open rounds written into `system.paxos`) and was rolled
back following runbook §4, with the tool and the re-upgrade from umbrella `c47d5594b0`: `system.batches` empty before
closing the client port, hints drained, then, during the hold, the tool listed 94 partitions (91 empty proposals and
the three open rounds) and their serial reads ran through a DSE node without error. The two rounds a quorum had
accepted were completed, the one only node 3 held was dropped; afterwards serial reads agreed through every node, logs
were clean and the canary saw no failure or wrong read. Node 3 was then upgraded again with `c47d5594b0` (no
kept-batch error, M3 30/30, counts at ALL right). The run found that a `--paxos-dir` naming a parent directory was
read as empty without a word; stage 12b `83b117465a` makes it a problem that names, when it finds one, the directory
to pass and lists every directory read (umbrella `59cb7a8c3e`, which the runbook now requires). The runbook's step 5
now says to pass the table directory itself and the snapshot's full name, and step 6 that a read with no row has
succeeded. The tool ran at the lab's hold, after the restore (the out-of-order path), with `c47d5594b0`, before the
fix; a run with `59cb7a8c3e` is still to do. Lab `aa9ed4d` (after the run) prints the tool's arguments at the rollback
hold; `dfe3bf0` passes the quarantined table directory even when it is empty, never `--not-restored`; neither has been
run on the lab. Capture `collect/answers/captures/m5b-6865-paxos-tool/`.

## 2026-10-05 — Owner decisions 3q, 3r, 3s: a first version for one data center, stage 14, `AGENTS.md` stays

**First version (3q).** The owner draws the line of the first version before several data centers. After A41 and M4 on
6.9.26 (Q42, to be written), stage 12 turns the runbook into a first version for the owner's team to review; it never
goes to production, so the preflight tool gets no gate on several data centers. Runbook §0 now says so: the first
version is not for production and is validated on one data center with three racks, one node each (on 6.8.65; on
6.9.26 once Q41 and Q42 are green); several data centers (`LOCAL_SERIAL` across them included) and the validation at
scale are stage 14, on DSE 6.9 only, and the passages that apply only with several data centers are marked "several
data centers: not validated, stage 14".

**Stage 14.** Several data centers and clusters of tens to hundreds of nodes, which almost every production DSE
cluster has. The owner wants it worked on with the collector in parallel: its collection starts now with Q43
(`collect/round2/Q43-multi-dc-collection.md`, a draft to review, sent after Q42 is wrapped up (owner decision
2026-10-05): forwarding between the dialects, batchlog and counter leader, `internode_compression: dc`, internode TLS
per data center, seeds, Ec2 naming and `prefer_local`, `LOCAL_SERIAL` in DSE's Paxos, DSE 6.9's schema pulls, severity
and `system.peers`, hints, `EACH_QUORUM` and views); the code audit with two-DC in-JVM tests, scale, runbook, tools
and a two-DC lab with TLS and `internode_compression: dc` follow stage 12. Found while reviewing it, and recorded as a
stage 12b follow-up because it affects the first version too: this software defaults `ec2_naming_scheme` to
`standard`, so a DSE node on `Ec2Snitch` with legacy names would come back in another data center; the preflight tool
should warn.

**Racks (3s).** Both labs already run three racks, one node each (the collector's: A30-v2, A39; ours:
`lab/test-env/scripts/gen-inventory.sh`, capture `m5b-6865-paxos-tool`). Q42 adds a check that DSE and HCD 2.0 place
replicas identically with several racks (`nodetool getendpoints` through a DSE and an upgraded node for keyspaces with
replication factor 1 and 2, created on a fresh cluster before its preflight: with the data set's 3 on three nodes
every key is on every node; and a source question on DSE's `NetworkTopologyStrategy`), and a check of a DSE node
started with only upgraded seeds; until it answers, the runbook's precaution is to upgrade the seed nodes last where
possible.

**`AGENTS.md` stays (3r).** This reverses the decision that it is deleted in the final commit (entry "2026-09-25/26 —
Review round, stages 7 to 10, and the security fail-fast", "Decisions recorded") and the note of the entry
"2026-09-24 — Standing instructions for the collector" that it is temporary ("To be removed when the project ends");
its third line now says that it holds the collector's standing rules for the project.

## 2026-10-05 — Collector's milestones on a fresh DSE 6.9.26 cluster (A41); NodeSync and the pre-upgrade repair; Q42

On a fresh DSE 6.9.26 cluster with umbrella `c0a51a67db`, Bob ran Q41
(`collect/answers/A41-milestones-on-6926-fresh.md`, reviewed in `collect/REVIEW-ROUND3.md`, A41). **M2 is reached** on
6.9.26 (275 checks, 0 failures, the cross-product sections included). **M3 is reached on the re-run** (30/30); the
first run's one failure was an HCD 2.0 coordinator answering a contended SERIAL read with a CAS `WriteTimeout`: Apache
Cassandra's Paxos v1 reports a proposal accepted by fewer than a quorum as an unknown result, which native protocol V4
sends as a CAS write timeout (DSE coordinators answered `ReadTimeout` in the labs); upstream behaviour, kept by owner
decision 3t (below). **M5 is not reached**: the `--paxos-rollback` steps ran and worked (first lab run of
`c0a51a67db`'s tool, on 6.9.26, on the out-of-order path: three open rounds listed, their reads through a DSE node
succeeded), but node 3 ran HCD 2.0 for ten minutes instead of an hour, the canary was reset twice, the hold timed out
at 3600 s and the after-rollback checks ran after the re-upgrade. By accident (a `lab_upgrade_limit` without
`lab_upgrade_order`), node 1 was upgraded first, so the cluster ran two of three nodes on HCD 2.0 for a few minutes
with a green gate, and node 3, upgraded meanwhile, converted 415 DSE hints it held for node 1; node 1 then went back
to DSE while node 3 stayed upgraded. The review also corrected the endpoint grouping timings: the "disabled" line came
on both DSE nodes within half a second of each other, minutes after the switch, right when M2's SAI queries started
(it may wait for the first SAI read); and it found that A41 ran `internode_compression: dc`.

**The pre-upgrade repair may cover no user table (open).** On DSE 6.8/6.9 every table created on 6.8 or later, user
tables included, has NodeSync enabled in its schema by default, and by DSE's source its repair skips such tables
whether the service runs or not. The runbook (§1 item 6) told the operator to `ALTER` each of them, which would hit
`LocalStrategy` tables and DSE's own; that advice is withdrawn, the problem is stated as open, and the interim
instruction is to check, with the repair's log lines and `system_distributed.parent_repair_history`, which tables the
repair covered before starting. A41's repair named only three of DSE's tables as skipped, so the facts conflict; the
preflight tool sees neither the per-table flags nor the short `gc_grace_seconds` of DSE's own tables (stage 12b
follow-up). Runbook §3b 6b no longer presents the endpoint-grouping line as something to wait for, and says when the
downgrade WARN appears; §4 step 5 records the 6.9.26 run.

**Q42** (`collect/round2/Q42-m4-m5-on-6926.md`, READY), rewritten the same day as a simple checklist after the owner's
guidance, after A41's deviations (wrong capture tags, an unplanned node upgrade, a canary reset, a hold timeout): it
only wraps up stage 11 on one data center, with every command copy-pasteable, the expected result and the capture file
of each step, one capture tag per section and "stop and report, do not recover" throughout. It reads the facts still
on the A41 cluster (how node 1 was rolled back, which tables the repairs covered, the 9001 row of node 1, the
converted hints); builds a fresh cluster with `internode_compression: all`, where the only schema changes, before the
preflight, are the rack keyspaces (replication factor 1 and 2 under both strategies, decision 3s) and one `nodesync`
ALTER on a user table with a repair of `lab` before and after; runs the preflight and the repair with every output, M5
as Q41 wrote it, and M4 to the flag drop under one canary run with `nodetool getendpoints` compared at every step and
a DSE node restarted while every other seed it lists runs HCD 2.0; and asks two source questions (DSE's repair skip
conditions, its rack walk). The ALTER on DSE's own and `LocalStrategy` tables, the Q40.07 test, the endpoint-grouping
probe, a rollback with only upgraded seeds and the other source questions wait for a later round.

**Owner decision 3t (2026-10-05).** HCD is converging to Apache Cassandra 5 and then trunk, so HCD 2.0 keeps the
upstream behaviour and does not mimic DSE: under Paxos v1 contention, a SERIAL read coordinated by HCD 2.0 can fail
with `WriteTimeout` (write type `CAS`) on native protocol V4, or `CAS_WRITE_UNKNOWN` on V5, where DSE answers
`ReadTimeout`; in every case the client gets an error and no data. No fork change converts it; runbook §0 lists it as
a known limitation (`plan/stages.md` §5, 3t).

## 2026-10-05 — Runbook: NodeSync off on user tables before the pre-upgrade repair

A42 sections 1 and 2 (DSE 6.9.26) showed that DSE's repair skips every table with NodeSync enabled in its schema. By
DSE's source (A34 Q34.10) a table created on 6.8 or later has the flag by default; observed on 6.9.26 only, where a
fresh cluster has it on every table (the one view aside): a full repair of every node covered only the one user table
whose flag had been turned off, and a materialized view. With the owner's agreement, runbook §1 item 6 now has the
operator save each user table's `nodesync` map to a file and turn the flag off on the user tables before the preflight
(the tables of replicated keyspaces that are not DSE's), check at `ALL` in `parent_repair_history` that the repair
covered every user table and view (`{''}` there means no table repaired), and leave the tables of DSE's keyspaces
(`system_auth`, `system_distributed`, `system_traces`, `system_backups`, the `dse_*` keyspaces and `solr_admin`)
unchanged: F3, after the flag drop, is the first repair they get, so their time limit runs from when NodeSync was
turned off (item 3, whose time the operator now records). An abandoned upgrade repairs on DSE with the user flags
still off and restores the saved maps only when it is abandoned for good. Follow-up Q44 (`plan/stages.md` stage 11),
the collector round after Q43: the `nodesync` and `gc_grace_seconds` ALTERs on DSE's own tables and a DSE restart,
the whole user-table procedure (base tables of views, counter and SAI-indexed tables included), whether DSE 6.8 sets
the flag by default, and whether a NodeSync user validation can stand in for a repair.

## 2026-10-06 — Runbook F2 and lab drains: client traffic off before `nodetool drain`

A42 section 4 (flag drop on the DSE 6.9.26 lab): during `drop-compat.yml`, which drained each node with `nodetool
drain` alone, a canary read coordinated by HCD 2.0 on node 3 got `Server is shutting down` (Overloaded, code 1001).
HCD 2.0 refuses so, without running it, a request that reaches its client port while it closes, at `nodetool
disablebinary` or at a drain alike: taking the traffic off first moves that refusal, it does not remove it. The
runbook now has a "Stopping a node" rule at the top (`nodetool disablebinary`, wait 15 s, then drain and stop,
whenever one node stops while the others serve clients; what the wait gives, not yet measured in a lab run; what a
client sees and which drivers retry), and §5 F2 follows it, as §3b step 0 and §4 step 1 already did;
`plan/upgrade-automation.md` has the same steps, while the older design notes (`plan/compat-mode-design.md`,
`plan/implementation-plan.md` WP9) are left as written. The lab (commit `0644cca`) takes the traffic off in the
`drain_stop` tasks of the `dse` and `cc5` roles and in `m1-prepare.yml` (`upgrade-node.yml` run on its own does it
after the snapshot, the reverse of §3b, as its header says), and its canary, which has no retry policy, counts the
refusal as `coordinator_unavailable` and logs it as a `coordinator_refused` event.

## 2026-10-06 — Stage 11 gate met on DSE 6.9.26 (A42 reviewed)

Bob finished Q42 on a fresh DSE 6.9.26 cluster with umbrella `c0a51a67db` and `internode_compression: all`
(`collect/answers/A42-m4-m5-on-6926.md`, reviewed in `collect/REVIEW-ROUND3.md`, A42), with three guidances for the
stops on the way. **M5 is reached**: node 3 ran HCD 2.0 for about 75 minutes under one canary run that was never reset,
M2 (275/0) and M3 (30/0) passed in that state, the rollback's `--paxos-rollback` listed three open rounds and their
reads through a DSE node succeeded before DSE started, the checks while node 3 ran DSE passed and the re-upgrade was
green; the hold timed out after a pause of the collector, so the playbook's last steps were done by hand. **M4 is
reached**: nodes 1 and 2 upgraded with green gates, a DSE node that is itself a seed restarted while every other seed
ran HCD 2.0 and rejoined, the flag drop brought every node to `NONE`, and the repairs and the index rebuild ran.
`nodetool getendpoints` gave the same replicas through DSE and HCD 2.0 for 96 sample keys at every step (decision 3s);
with three racks of one node each, the rack rule itself is not exercised, which stage 14 must do.

**The gate is met with four documented exceptions**, the owner's in the guidances, each checked in the review: one
failed write while every node ran DSE (the guidance's explanation, the collector's manual restart, is contradicted by
the captures: it came 80 minutes earlier), two failed requests while the collector's host ran out of memory (its OOM
killer fired at the end of a 37-second stall of both DSE nodes), and one `Server is shutting down` refusal of a request
that was not run, at the flag-drop drain, a procedure gap closed the same day in the runbook and the lab. No wrong
read in 1.2 million reads. The review also corrected our A41 review (A41's pre-upgrade repairs ran after its preflight,
and its rollback playbook was most likely re-run) and guidance 3 (`nodetool disablebinary` moves the refusal, it does
not avoid it). The source answers confirm that DSE's repair has no option to include tables with the NodeSync flag
and that the stored flag alone decides; A41's "only three tables skipped" was a partial paste. Follow-ups: a host
memory rule for every collector session; runbook §4 to bound a rolled-back node's downtime by the hint window; the
lab's flag drop to repair `system_distributed` too and its rollback to refuse a second restore; the flag drop again
with lab `0644cca` in Q44.

## 2026-10-06 — Stage 12: the first version of the runbook

`RUNBOOK.md` is now version 1.0, the first version of decision 3q: for the owner's team to review, never for
production, one data center (three racks of one node each, as both labs run), validated on DSE 6.8.65 in our lab and
on DSE 6.9.26 by the collector (stage 11 gate met with four documented exceptions), with umbrella `c0a51a67db` or
later. A header states the version, the scope, what is validated and what is not, the build, and how to use the
runbook (who reads what, the order of work, the stable section numbers the preflight tool and the node's texts cite).
The first section, "Security first", gives the rules of `SECURITY.md`; reviewing it showed that `SECURITY.md` had
lost its sections 2 (controls dropped, removing access) and 3 (the mixed phase) in the RLAC commit of 2026-09-28,
without a word in the commit: they are back, updated to the delivered code (lone grants, `GRANT ALL` without `UNMASK`,
proxy grants, DSE-only resources, DSE authentication), and scheme permissions (decision 3m) joined section 1.

The A41/A42 follow-ups for the first version are in: section 1 item 6 cites A42 §5.1 and says that the repair after a
replication change repairs nothing on a default 6.9 cluster; section 3 ("Seeds", step 6) says that a DSE seed
restarted while every other seed ran HCD 2.0 rejoined but was seen `DN` by an upgraded node for minutes, so the gate
waits for `UN` in every upgraded node's view; section 4 bounds a rolled-back node's downtime by the hint window (3 h
by default) and says which repair brings the writes it missed past it. Section 1 has an order of work (removals and
the NodeSync `ALTER`s before the preflight, NodeSync off as late as possible, the repair right before the first node),
and the manual checks the preflight does not make yet (per-table NodeSync, short `gc_grace_seconds`, EC2 legacy
names). Section 3b step 3 lists the `cassandra.yaml` settings of an upgraded node. Three appendices: A, the refusals
of stages 1, 2 and 9 and the texts of the commit log, hints, Paxos, batchlog and preflight code an operator acts on,
quoted from `c0a51a67db` with cause and remedy; B, what to remove or disable on DSE before the upgrade, with the
preflight codes; C, the driver requirements (protocol V4, DSE-only client features off, retries after `Server is
shutting down`, the serial-read error class of decision 3t, load balancing). The removal ticket is
`plan/removal-ticket.md`: 342 guarded call sites in 61 modified files, 41 new files, and the code that reads DSE data
outliving the flag drop (Paxos and batchlog rows, DSE permission names, DSE's `LocalStrategy` keyspaces). `AGENTS.md`
stays (decision 3r).


Reviewed before push in four rounds (37 findings, then 6, 2, 0), all fixed: among them the HCD 2.0 commit log
segments a rollback must remove (DSE refuses them), F4 as `cqlsh COPY` commands that must run before any `DROP`,
`allow_row_level_security: false` and a rolling restart of DSE for the `dse.yaml` changes, DSE's resource name
`authentication_schemes/…`, the systemd unit of HCD 2.0 (JDK 17, log directory, heap) and the guard that keeps it from
starting on a rolled-back node, and the header's F3 on 6.9.26 (without `system_distributed`).

## 2026-10-06 — Several data centers: the collector's source answers (A43 reviewed); A42's first failure explained

Bob answered Q43 (`collect/answers/A43-multi-dc-collection.md`), the collection round of stage 14, reviewed in
`collect/REVIEW-ROUND3.md`, A43, against the Apache Cassandra 3.11/4.0 code DSE 6 derives from and against this
software. Q43.00 saved the host's kernel log of the window of A42's first failed write: the host's OOM killer fired
one second after it, with the swap exhausted and the lab VMs partly swapped out, so the three failures of the 6.9.26
run that happened while every running node was DSE all came from the host running out of memory (A42 entries updated
with dated notes; the stage 11 verdict is unchanged). Of the source answers, most agree with the lineage: DSE always
uses the legacy EC2 names (every upgraded node of an `Ec2Snitch` or `Ec2MultiRegionSnitch` cluster needs
`ec2_naming_scheme=legacy`), does not compress inside a data center with `dc` (A12-v3 was wrong), and picks the first
live replica of a remote data center as the forwarder (so an upgraded node can forward a DSE write). A seed whose
shadow round gets no answer goes on without a message, so our A42 review's reason for saying that an upgraded seed
answered a restarted DSE seed was wrong; the conclusion stands on the node's log timing. Contradicted: the counter
verb's id, `preferred_ip`, the Paxos commit (it reaches every data center in the Apache lineage), the schema-pull
rate, and the answer's own hints items. Two facts would change the procedure if confirmed: DSE 6.9.7+ would dial an
upgraded node's TLS on `ssl_storage_port` whatever its own legacy setting, which one setting of ours cannot serve in
both directions (internode TLS, one data center too), and the persistent hint window would stop DSE's hints for an
upgraded node about three hours into the mixed phase. The answer broke rules (a retyped kernel line, DSE code
fragments, drafting left in, 6.8.65 claimed checked and absent at once). Follow-ups: the TLS check in one data center,
runbook items (the hint window, the EC2 names, the seeds symptom, the compression row, the private address), an
unconditional EC2 warning and a TLS warning in the preflight, a host for the two-DC lab, and thirteen simple questions
for a later round (Q45, proposed in the review).

## 2026-10-06 — Q45: the A43 follow-ups as simple source questions

We wrote Q45 (`collect/round2/Q45-a43-follow-ups.md`) from the thirteen questions the A43 review proposed (Q45.0, a
repair of A43, and twelve source questions), as exact checklists with a fixed answer form for each item (tables with
given columns, yes or no with file and line), no lab work and no DDL. Q45.0 has Bob fix A43 in a v2 file, as
`AGENTS.md` prescribes for a reviewed answer: the Q43.00 `grep` output written by the commands themselves, the code
fragments rewritten in words, the drafted Q43.04.2 withdrawn. Q45.1 finds the 6.8.65 tree in its DSE clone, in a
separate git worktree, and re-checks every A43 statement on 6.8.65. Q45.2 and Q45.3 come next (the TLS port towards an
upgraded node, which may need a code change even in one data center), then the private address, `preferred_ip`, the
persistent hint window, the Paxos commit, the schema-pull callers, the shadow round, the counter verb id, the EC2
names and read repair. One commit per question, since Bob's sessions stop. The "encryption: enabled (jdk)" line of
DSE's startup log in the labs, which run without internode TLS, is explained in the questionnaire from the Apache 4.0
development code DSE's messaging derives from, which prints "enabled" whenever server encryption options are passed,
which is always (DSE's own class was not read).

## 2026-10-07 — A45 and A43-v2 reviewed: the TLS port mismatch confirmed, the hint window confirmed, 6.8.65 found

Bob answered Q45 (`collect/answers/A45-a43-follow-ups.md`) and repaired A43 in `A43-v2-multi-dc-collection.md`,
reviewed in `collect/REVIEW-ROUND3.md`, A45, against the Apache Cassandra 3.11 and 4.0 development code and this
software. The repaired kernel lines now match the capture exactly. He found the DSE 6.8.65 source and said that A43's
6.8.65 statements had been inferred; it has now read them (not checkable here). Confirmed: DSE 6.9.7+ connects with
TLS to an upgraded node on `ssl_storage_port` whatever its own legacy setting (the Apache 4.0 development code of
CASSANDRA-10404), while this software listens there and dials DSE's `ssl_storage_port` under one setting; so internode
TLS cannot work in both directions with DSE's default, one data center too. A configuration should serve both (DSE's
`enable_legacy_ssl_storage_port` and ours both on; ours alone on DSE 6.8), to be validated in the next lab round; a
small code change (also listen on `ssl_storage_port` in `DSE_6` mode) would remove the DSE-side step, for stage 14.
Also confirmed: the persistent hint window stops DSE's hints for an upgraded node about three hours after its oldest
held hint (runbook text drafted), DSE's legacy EC2 names (the exact preflight rule written), the `LOCAL_SERIAL` commit
to every data center, and read repair's extra writes. Closed: A14's private-address claim (no runbook requirement),
`preferred_ip`, the counter verb id 24. Still open: the cause of the schema-pull rate (the answer's explanation was a
wrong claim about this software). The answer again had DSE code fragments; our final check made it drop three log
texts that were allowed. Four short questions are proposed as Q46.

## 2026-10-07 — A46 and A45-v2 reviewed: TLS versions settled, the 6.8.65 hint window confirmed, the pull reason logged

We wrote Q46 (`collect/round2/Q46-a45-follow-ups.md`) from the four questions the A45 review proposed. Bob answered it
(`collect/answers/A45-v2-a43-follow-ups.md` for Q46.0, `A46-a45-follow-ups.md` for Q46.1–Q46.3), reviewed in
`collect/REVIEW-ROUND3.md`, A46, and checked for the first time against the DSE 6.8.65 binary the labs run (its classes
read with `javap`, its shipped configuration files). A45-v2 rewrites A45's code fragments in words and pastes the two
outputs as printed; the final check is clean. DSE 6.8.65 has the persistent hint window (on, three hours) and no
`enable_legacy_ssl_storage_port`; the setting first appears in DSE 6.9.7. So the internode TLS configuration splits DSE
in two groups: 6.8 and 6.9.0–6.9.6 need only `legacy_ssl_storage_port_enabled: true` on HCD 2.0; 6.9.7+ needs DSE's
`enable_legacy_ssl_storage_port: true` first, unless the listener change of A45 follow-up 7 lands (not yet; the rule is
restated from the change that lands). The runbook's hint-window sentence says "DSE 6.8 and 6.9", with the caveat that
only 6.8.65 and 6.9.26 were read until Q47 answers. DSE logs each schema pull request with its reason at DEBUG, on by
default in `debug.log`, so Q44 counts them per reason with no code. The pull rate the labs saw is probably our own
doing: stage 8's fix of 2026-10-02 (a DSE node now gets only the gossip states it asks for) came between the rounds with
thousands of pulls and those with a handful; A45's claim that DSE notifies only newer states was wrong. One short
question is proposed as Q47 (which DSE releases have the persistent hint window); otherwise the source collection for
the first version is complete and Q44, the lab round, is next.

## 2026-10-07 — Stage 12b: internode TLS with no DSE-side change, EC2 names warned (decision 3u); runbook revised

After the A45 review the owner moved the TLS code of A45 follow-up 7 into the first version and asked for the EC2
names to be documented and warned (decision 3u). Four commits on PR #34 (`cbca6167c7`..`3a9f4980b8`, umbrella
`05d24b6052`). In `DSE_6` mode with internode encryption on, an upgraded node now also listens with TLS on
`ssl_storage_port`, where every DSE 6 node dials it, and dials each DSE node on the port its release listens on, the
rule DSE 6.9.7+ applies to its own peers: `ssl_storage_port` below 6.9.7, `storage_port` from 6.9.7. The review had
planned the listener alone; with the outbound choice too, one configuration serves DSE 6.8 and 6.9 alike: carry DSE's
`server_encryption_options` and `ssl_storage_port`, keep `legacy_ssl_storage_port_enabled: false`, change nothing on
DSE. `NONE` is unchanged. The preflight tool warns `INTERNODE_TLS` with those settings (and, in the aggregate, when
DSE nodes differ in `internode_encryption` or `ssl_storage_port`) and `EC2_NAMING` for every `Ec2Snitch` or
`Ec2MultiRegionSnitch` node, with DSE's `dc_suffix`; a `DSE_6` node on the standard EC2 names logs a WARN before the
data center check refuses it. The three product texts left over from stage 12 are corrected. Internode TLS and EC2
stay "not validated in the lab"; Q44's TLS configurations are now all expected to work, and Q44 adds a run with
`internode_encryption: rack`, since DSE 6.9.7+'s TLS on `storage_port` was read for `all` only.

The runbook is revised accordingly (build requirement dated 2026-10-07): the TLS configuration in §0 and §3b, the EC2
instruction in §1 item 0, the hint-window passages of A45 §2 in §3b and §4 ("true by default in DSE 6.8 and 6.9"), the
seeds symptom, and the cause of the pull rate dropped (the counts kept, as seen before stage 8's fix). WP2 §6 and the
A45/A46 review notes follow the delivered behaviour; the removal ticket has an addendum. Reviewed before push: the
code in six rounds (17, 11, 13, 9, 5 and 6 findings) and a final check, the docs in four rounds and a final check;
every finding fixed.

## 2026-10-07 — A47 reviewed: the hint window by DSE release; stage 15 (sync and TDE) planned

Bob answered Q47 (`collect/answers/A47-release-scan.md`), reviewed in `collect/REVIEW-ROUND3.md`, A47: the answer is
exactly what the questionnaire's block writes. DSE's persistent hint window (`hint_window_persistent_enabled`) exists
only in 6.8.65–6.8.66 and 6.9.23–6.9.26; `enable_legacy_ssl_storage_port` only from 6.9.7, in no 6.8 release, so the
internode TLS rule's "6.8" group is every 6.8 release and 6.9.0–6.9.6. DSE holds its hints for upgraded nodes because
it sends hints only to peers with its own schema version, which an upgraded node never has; it writes them while the
node is seen down and, while it is up, for each write that times out on it. With the persistent window it stops
after about three hours; the earlier releases, whose source does not name the setting, are taken never to stop (their
hint code not read), so the DSE nodes' hints directories grow, with the timed-out writes, for the whole mixed phase.
The runbook now gives the hint behaviour by DSE release in §3b "Expected load", step 7 and §4 (the disk to watch with
`du`, `ls` and `df`, the delivery to a rolled-back node), and "The procedure in brief" and the header say so. A
preflight warning for those releases, and whether to require 6.8.65+ or 6.9.23+, are owner decisions.

The owner reported (2026-10-07) that the known TDE issues are fixed on `origin/main-5.0` and asked for a sync with it
and for TDE support after the several-data-center work. `plan/stages.md` gets stage 15, after stage 14: first the sync
with the latest `origin/main-5.0` (rebase or merge decided then; 17 commits behind on 2026-10-07, the TDE follow-ups
among them; it coincides with the port of this work to another repository the owner planned on 2026-10-06, the reason
the runbook carries no commit ids), then TDE in the upgrade (collection, compatibility, preflight, runbook steps for
keys, a lab with encrypted tables on 6.8.65 and 6.9.26, the rollback included). Decision 3i stands until that stage's
gate.

## 2026-10-07 — Owner decisions after stage 12b and A47: the required DSE release, KMIP, the stage 15 merge

The owner answered the questions left open (decisions 3v to 3y in `plan/stages.md`). The EC2 snitch match of the
preflight tool and the startup WARN stays narrow (simple class name or `org.apache.cassandra.locator`). The upgrade
requires the latest DSE 6.8 or 6.9 patch release at the time, in the docs only, with no preflight check: as of this
runbook version DSE 6.8.66 or 6.9.26, validated in the labs on 6.8.65 and 6.9.26. The required releases have DSE's
persistent hint window, so the runbook's hint passages lose their branch for older releases, which are now out of
scope (a DSE node without the window never stops hinting a live upgraded node); the hints-directory check stays as a
general check. The collector paste on `getEarliestHintForHost`, a lab run on a release without the window and a
preflight `HINT_WINDOW` warning are dropped. A DSE cluster using a KMIP key provider for TDE is not supported in this
version: KMIP comes later from `main-5.0`, through stage 15's sync, which is a merge of `origin/main-5.0` with no
6.9.26 lab re-run after it.

## 2026-10-07 — Q44: the next lab round on DSE 6.9.26 (internode TLS waits for a lab update)

We wrote Q44 (`collect/round2/Q44-lab-round-6926.md`), the collector's lab round with the stage 12b build, as an exact
checklist with expected results, stop rules, a memory check before each section, a commit and push after each and a
restart block. Bob builds HCD 2.0 from `dse-to-cc5-integration` in a separate worktree, rebuilds a fresh DSE 6.9.26
cluster, turns the NodeSync flag off on every user table and on DSE's own tables (and restarts DSE to see whether it
keeps the change), runs the preflight and the full repair, upgrades one node and counts DSE's schema pull requests
per reason for an hour (the A46 review's steps, now a script in `tools/`), times how long the upgraded nodes take to
see a restarted DSE node `UN`, finishes the upgrade and the flag drop with the lab's new drain, and answers four
NodeSync and repair source questions. The internode TLS check cannot run yet: the lab does not carry DSE's TLS
settings into HCD 2.0's configuration nor choose DSE's encryption per run. `plan/stages.md` (stage 11) lists what the
lab needs; the TLS section is written after that lab change. The non-seed checks wait for Q48.

## 2026-10-07 — Q44 section 7: internode TLS in the collector's lab round; no 6.8.66 lab run

The lab gained internode TLS (lab `ca992d5` and `d8c6531`): DSE's internode encryption chosen per new cluster, DSE's
`enable_legacy_ssl_storage_port` written on 6.9.7+ only, a playbook that changes the legacy port settings on a running
cluster one node at a time, the upgrade carrying DSE's ports and `server_encryption_options` into HCD 2.0's
configuration as runbook section 3b step 3 says, and a check playbook that captures and asserts, per node, the listening
ports, the connections in both directions, `nodetool status` and the upgraded node's TLS-only listener INFO line. Our
6.8.65 lab ran it green with `internode_encryption: all` and both settings of `legacy_ssl_storage_port_enabled`. We then
wrote Q44 section 7 while the collector ran sections 0 to 6: on DSE 6.9.26 with the stage 12b build, `all` in the three
configurations of the A45/A46 reviews (the runbook's first, then DSE's and our legacy settings changed), `rack` with a
rollback of the upgraded node, and `dc` in one data center, each sub-run committed on its own. The section checks the
new lab commit out by hand; the submodule pointer stays at `0644cca` until Q44 is done. The owner decided that 6.8.65 is
enough for the first version: no lab run on DSE 6.8.66 is planned (decision 3z); the runbook keeps 6.8.66 under "Not
validated" and says so.

## 2026-10-08 — First version of the runbook approved; stage 14 starts

The owner approved the first version of the runbook (one data center, not for production) and asked to mark it as done
and to go on with the next stage (decision 3aa). Stage 12 is closed; Q44 section 7's TLS results will update the
runbook when the collector's run is reviewed. Stage 14 (several data centers and large clusters) starts with the code
audit of the data-center-dependent paths of `DSE_6` and the in-JVM tests on a two-DC mixed cluster.

## 2026-10-08 — A44 reviewed: internode TLS works in one data center, a rollback with TLS needs care (decision 3ab)

The collector ran Q44 on DSE 6.9.26 with the stage 12b build. DSE accepts and keeps the NodeSync flag off on its own
tables, and the full repair then covers them; the user-table procedure of the runbook works as written. With stage 8's
gossip fix DSE asked for no schema in an hour of the mixed phase. The flag drop, with the client traffic taken off
before each drain, had no refused and no failed request, and F3 with `system_distributed` ran clean. Internode TLS
worked with one node upgraded in every configuration tried: `all` (DSE's and our legacy port settings in three
combinations), `rack` and `dc`. One finding: after node 3 was rolled back to DSE with TLS on, DSE nodes 1 and 2 went on
dialing its `ssl_storage_port`, where the restored DSE (with its shipped `enable_legacy_ssl_storage_port: false`) does
not listen; they saw it `DN` until each of them was restarted, and every request node 3 coordinated failed. The review
(`collect/REVIEW-ROUND3.md`, A44 §6) separates what the captures establish from the mechanism inferred from the code
lineage (the version stored from HCD 2.0's gossip state, a connection port that never moves back up, DSE's
`hibernate` state keeping the node down), and asks the collector to confirm it (Q48). The owner chose to document it
rather than work around it in code (decision 3ab): on DSE 6.9 the runbook strongly recommends DSE's legacy TLS port on
every DSE node before the first upgrade, and after a rollback without it, takes the clients off the rolled-back node
and restarts the other DSE nodes one at a time until each sees it `UN`. The runbook now calls internode TLS validated
in one data center, with that caveat. The preflight's `INTERNODE_TLS` text changes in the next code round. The lab
submodule moves to `8009c3b`, the commit Q44's TLS section ran with.

## 2026-10-08 — NodeSync off on DSE's own tables too, regular repairs after the upgrade (decision 3ac)

The owner confirmed the two rollback steps proposed with decision 3ab (the rolled-back DSE started with its client
port closed, or `nodetool disablebinary` right after its start), and asked whether NodeSync should be turned off in the
runbook or is partly supported. It is partly supported in the sense the owner described: HCD 2.0 has no NodeSync
service, accepts and ignores the `nodesync` table option, keeps DSE's maps in its schema unused and repairs every table
whatever the flag; the service itself must stay off during the upgrade. Since DSE's repair skips every table whose flag
is on, and A44 showed that DSE accepts and keeps the flag off on its own tables, the runbook now turns the flag off on
every table of the replicated keyspaces, DSE's own included, so that the full repair before the first node covers
everything and the time limit counts from it. Section 1 item 6 gives the `ALTER` statements generated from
`system_schema`, the check that no flag is left on and the extended `parent_repair_history` check; section 5 tells the
operator that nothing replaces NodeSync on HCD 2.0 and that regular repairs must be scheduled (decision 3ac).

## 2026-10-08 — Q48: two rollbacks with internode TLS on DSE 6.9.26

We wrote Q48 (`collect/round2/Q48-tls-rollbacks-6926.md`), the collector's next lab round, in the same checklist form
as Q44 (expected outputs, stop rules, a commit and push after each section, a restart block, the memory check without
swap). On two fresh DSE 6.9.26 clusters with `internode_encryption: rack`, it runs the two answers of decision 3ab to
A44's rollback finding: first DSE's legacy TLS port turned on before the upgrade, with node 3 upgraded and rolled back
(expected: no node sees it down for long, no failed request); then, without that setting and with node 1 still
upgraded, node 3 rolled back with the runbook's steps T1 to T3 by hand, to see whether the upgraded node reaches the
rolled-back node without a restart (expected from the code: yes) and how many requests fail in each window. It also
asks two source questions whose answers could change the runbook. The lab's rollback playbook does not implement the
runbook's T0 and T1 yet (a lab follow-up); the lab submodule pointer is `8009c3b`, so no checkout by hand is needed.

## 2026-10-08 — Stage 14 code round 1 merged

Stage 14 code round 1 (several data centers), PR #43, merged into `dse-to-cc5-integration` as `8d27131132`; docs
`bb38cec7bc`. An audit of 19 data-center-dependent areas (`plan/stage14-multidc-audit.md`). One bug fixed in `DSE_6`
mode: an upgraded forwarder gave every `FWD_TO` target its own message id instead of the ids a DSE coordinator lists,
so DSE-coordinated writes needing more than one acknowledgement from that data center would time out (several data
centers only; the first version is not affected). Two-DC in-JVM tests green (forwarding, Paxos, read repair,
`EACH_QUORUM`, batchlog, counters, views). The preflight aggregate lists nodes by data center and rack and warns
`TOPOLOGY_MISMATCH`. In-JVM compression and TLS tests are blocked (HCD 1.2 cannot accept version 11 inbound): lab only
for now. Runbook: an A.11 note only; the one-data-center limitation stays until the two-DC lab. Draft two-DC lab plan
and the runbook changes for the multi-DC revision listed in the audit. Owner decisions pending: the lab host, the
compression/TLS gate item, `system_auth` replication, the upgrade order across data centers, how to measure at scale.
The docs branch was also merged into `dse-to-cc5-integration` (the umbrella PR shows the approved runbook).

## 2026-10-08 — A48 reviewed: both rollbacks with internode TLS worked

The collector answered Q48 on DSE 6.9.26 with `internode_encryption: rack`. With DSE's legacy TLS port turned on before
the upgrade (option (b) of decision 3ab), the rolled-back node was `UN` everywhere 22 s after the rollback, with no
failed request: (b) is validated. Without it, but with another node still on HCD 2.0, both the upgraded node and the
other DSE node saw the rolled-back node `UN` 30 s after the rollback, without the restart A44 had needed. The review
(`collect/REVIEW-ROUND3.md`, A48) compares the two runs: of the differences found, the upgraded node is the one with a
plausible bearing; it reaches the rolled-back node and, by inference, breaks the loop A44 described (partly open, one
run each). A44's symptom is now expected after the rollback of the only upgraded node. The runbook keeps T0 to T3 as the
safety net, says "can" where it said the DSE nodes "see it `DN`", describes both runs in its troubleshooting entry,
makes T2 wait two minutes after the node shows itself `UN` (pending the owner), and says what to do if repair or
NodeSync is refused after the last rollback with (b). Two source answers, as the collector read DSE's source: DSE can
raise a peer's version from gossip without a restart, and the NodeSync WARN of A44 does not occur with the service and
the flags off. Owner decisions: whether (b) becomes required, T2's wait, and whether to restart every DSE node after the
last rollback with (b) in every case.

## 2026-10-08 — Owner answers to the A48 review: DSE's legacy TLS port required (decisions 3ad to 3af)

The owner answered the three questions of the A48 review. DSE's `enable_legacy_ssl_storage_port: true` is now
required on every DSE node of a DSE 6.9.7+ cluster with internode encryption, set at the rolling restart of runbook §1
(step 2b) before the first upgrade (decision 3ad); the runbook says "required" wherever it said "(strongly)
recommended", tells the operator to check the setting by hand, and keeps §4's T0 to T3 as the recovery for a cluster
where it was not applied. Making the preflight check it (a blocking finding or a stronger warning, the owner to choose)
goes to the next code round, together with the new `INTERNODE_TLS` text of the A44 review. T2's two-minute wait is kept
(decision 3ae), with its reason now next to it in the runbook: in A48 the DSE node recovered by itself, at most about
75 s after the rolled-back node's start, and an earlier check would restart a node about to recover on its own.
The restart of every DSE node after the last rollback with (b) stays conditional on the refusals appearing (decision
3af). The runbook no longer marks anything as pending the owner.

## 2026-10-08 — Q50: two checks after a rollback with internode TLS on DSE 6.9.26

We wrote Q50 (`collect/round2/Q50-tls-rollback-checks-6926.md`), a short lab round for the collector with the A48
review's two lab follow-ups, on fresh DSE 6.9.26 clusters with `internode_encryption: rack`, the same lab and HCD 2.0
tarball as Q48 (stage 14's forwarding fix, merged since, matters only for several data centers, so there is no
rebuild). Section 1 runs, after the rollback of the only upgraded node with DSE's legacy TLS port on, the runbook's
repair on DSE, NodeSync on for one table, and a role change through each DSE node, and collects DSE's refusal lines:
it shows whether the conditional restarts of decision 3af are ever needed, and runs the runbook's remedy if they are.
Section 2 repeats A44's rollback without that setting, with T1 and full logging; if the DSE nodes stay cut off, it
restarts node 1 alone first, to see whether node 2 then recovers by itself; if they recover on their own, it gives the
second measurement for T2's two-minute wait.

## 2026-10-08 — Stage 14: owner decisions 3ag to 3ak, two-DC lab support and a 6.8.65 run

The owner answered the five questions of the stage 14 audit (`plan/stages.md`, decisions 3ag to 3ak, quoted verbatim
there): the two-DC lab on small VMs ("this is a functional test, not load test"); compression and TLS by data center
lab only; `system_auth` on `NetworkTopologyStrategy` in every data center required for a multi-DC cluster; one data
center at a time (one node at a time stays, the nodes at once were not answered); scale testing deferred until cloud VMs
are available, the gate being the story end to end at small scale (its lab items, compression and TLS by data center
and the forwarding capture included). The audit's open questions carry dated notes, and its section 5 says how
decisions 3ai and 3aj change the planned runbook text; the runbook keeps its one-data-center limitation until the
collector's two-DC round.

The lab repository (branch `two-dc`, merged into its master as `264ac25`; the submodule pointer of this branch is not
moved yet) adds two data centers (`LAB_TOPOLOGY=two-dc`: six nodes, in each data center a rack of two and a rack of one,
one seed per data center): the data set on `NetworkTopologyStrategy` in both data centers, the canary per data center at
`LOCAL_QUORUM` with conditional updates at `LOCAL_SERIAL`, counts at `LOCAL_QUORUM` through each data center, the
upgrade one data center at a time with the seeds last, a forwarding check, the preflight and its aggregate as a
playbook, and the runbook's rollback steps T0, T1 and T3. The default one-data-center lab keeps its inventory and its
behaviour, except for two runbook alignments (upgraded nodes now get DSE's `prefer_local`, the flag drop also repairs
`system_distributed`, F3) and some outputs (the canary's events name keys by their full id, its status file and unit
description, a few messages). Node VMs of 2048 MB (1963 MB usable) with heaps of 531 MB: a first run with heaps of 787
MB and the preflight tool at its default heap of 512 MB had DSE killed by the kernel's OOM killer on all six nodes; the
tool now runs with 256 MB. A development run on our DSE 6.8.65 lab with the stage 14 build (`dse-to-cc5-integration`
`bb5e2c6c93`), without TLS, went end to end: the preflight aggregate READY with the nodes by data center and rack and no
`TOPOLOGY_MISMATCH`; `dc2` upgraded node by node, then `dc1`; writes at `EACH_QUORUM` and `ALL` and counter increments
at `ALL` through every coordinator, DSE ones included, while `dc2` was fully upgraded and again with `dc1` partly
upgraded, all acknowledged (the forwarding fix works); a `dc2` node rolled back while `dc1` was DSE, with T0, T1 and T3,
and upgraded again; the flag drop and F3. The canary: 53088 writes and reads and 13170 conditional updates, no failed
request and no wrong read (that run's canary rotated its coordinators unevenly while a node was down: in the data center
not being upgraded each writer read through itself only, and the conditional updates favoured some nodes; fixed since,
and a second, shorter run with `dc2` mixed and a node down used every pair). One observation for the owner: at the
rollback, each upgraded node first dialled the rolled-back DSE node with the 4.0 handshake, which DSE logged as an ERROR
(`Unexpected error while negotiating internode protocol handshake`, one per upgraded peer) before the reconnection at
version 11. Q49, the collector's two-DC round on DSE 6.9.26, is drafted and not yet sent.

## 2026-10-08 — Q49: two data centers on DSE 6.9.26

We wrote Q49 (`collect/round2/Q49-two-dc-6926.md`) from the draft of the 6.8.65 development run: the collector's first
round of stage 14's gate, without TLS, on lab `264ac25` (checked out by hand; the submodule pointer stays at Q50's
`8009c3b`) and a new build of `dse-to-cc5-integration` with the stage 14 merge. It runs after Q50. Six sections: the
build; the two-DC cluster with an early check that every node is `UN` and that the kernel killed nothing in the VMs,
the replication of DSE's keyspaces, the data set, the full repair and the preflight aggregate; the canary per data
center and `dc2` upgraded with the forwarding check; a `dc2` rollback with T0, T1 and T3 and the node upgraded again;
`dc1` upgraded with a second forwarding check; the flag drop, F3 and the canary's end. The host needs 17408 MB available
before the VMs (13312 MB of VMs plus 4096) and 2048 MB with them running.

## 2026-10-08 — Decisions 3al and 3am: rollback handshake ERRORs expected, legacy TLS port blocking

The owner confirmed two stage 14 points (decisions 3ai and 3ag, "ok"): `system_auth` on `NetworkTopologyStrategy` in
every data center covers `system_distributed` and `system_traces` too (decision 3ai), and the lab's heap reserve is a
variable, 2048 MB by default and 1280 MB in the two-DC lab, with a floor of 1024 MB (decision 3ag). The ERROR
`Unexpected error while negotiating internode protocol handshake` that a node rolled back to DSE logs once per upgraded
peer, when each upgraded node first dials it with the 4.0 handshake before reconnecting at version 11, is expected
(decision 3al, "ok"; the two-DC 6.8.65 run, where no request failed, and A48): the runbook lists it in §4 after the
restore and start and in §6, and its log checks (§3b steps 5 and 7, the check after a rollback) no longer count it. For
the choice decision 3ad left open the owner answered "A blocking finding" (decision 3am): the preflight's
`INTERNODE_TLS` now blocks on DSE 6.9.7 and later with internode encryption when DSE's `enable_legacy_ssl_storage_port`
is not set to a value DSE reads as true (`false`, empty, absent, or anything else), so the node and the aggregate are
not `READY`; it stays a warning with the key set to a value DSE reads as true, on DSE 6.8 and on 6.9.0 to 6.9.6 (which
do not have the key; a key present there is to be removed), or for a release whose ports the tool does not know, and its
texts no longer say "not validated in the lab in this version" nor "change nothing on DSE" (A44 follow-up 3). Code:
stage 12b, PR #34 grown by one commit (`d9a4d081af`, six review rounds, every finding fixed), merged into
`dse-to-cc5-integration` as `3056e75f9b`. The runbook (§1, §3a P3, §3b step 3, §0, "The procedure in brief", the header,
the build requirement, appendices A.11 and B) says the preflight blocks and keeps the check by hand as a cross-check,
since the tool reads DSE's file and not what the running DSE uses. The lab's `m1-logs` still counts the rollback's
handshake ERRORs (a lab follow-up).

## 2026-10-09 — Q49: read-only captures added, the rollback's handshake ERROR expected

The owner asked that Q49, still READY and not started, take the cheap read-only captures until then listed under "Not in
Q49" and left for the next two-DC round. Section 1 step 7 (every node on DSE): every column of DSE's `system.peers` and
`system.local` through each node's cqlsh, a listing of DSE's metadata directory and a copy of `nodes/local` and
`nodes/peers` (the two-DC fixture of the next code round), and node 4's `gossipinfo`. Section 2 step 6 (`dc2` on HCD
2.0, `dc1` on DSE): the same rows on node 4 (`system.peers_v2`, `system.peers`, `system.local`) and node 1, their nodes
files, node 4's `gossipinfo` as DSE saw it just before its switch (the copy `upgrade-node.yml` saves in the rollback
point) and after it through HCD 2.0, node 1's view of node 4, no `SEVERITY` expected anywhere, and `nodetool
getendpoints` for three keys of `lab.wide` and `nodetool ring` through node 1 and node 4. All are report and continue
and safe to rerun; a mismatch between the versions is flagged at the top of the answer's section 2. The data set's
replication factor 3 in data centers of three nodes puts every key on every node, so the placement check on dedicated
keyspaces of replication factor 1 and 2 stays for the next round. Section 3's `m1-logs` rule now follows decision 3al: a
failure only of `Assert no DSE node logged a handshake error` on the rolled-back node, with one or two `Unexpected error
while negotiating internode protocol handshake` lines (at most one per upgraded peer, nodes 4 and 6), is expected;
anything else stops the run. The lab follow-up (`m1-logs` accepting these lines on a node rolled back to DSE) is still
open.

## 2026-10-09 — A50 reviewed: refusals after a rollback with DSE's legacy TLS port, and A44's case again

The collector answered Q50 on DSE 6.9.26 with `internode_encryption: rack`, node 3 the only upgraded node each time.
With DSE's legacy TLS port on, the rolled-back node was `UN` everywhere at once, but one DSE node and the rolled-back
node went on connecting to each other mostly on `ssl_storage_port`: DSE refused NodeSync between them, and the repairs
they coordinated failed with `Did not get replies from all endpoints.`, without any of the refusal texts the runbook
named. Restarting every DSE node, the runbook's remedy, ended both. Without that port, A44's case gave A44's result
again, so it depends on a condition, not on chance; after one DSE node was restarted the other recovered by itself about
two minutes later, and the DSE logs show most of the mechanism A44's review had inferred. The review
(`collect/REVIEW-ROUND3.md`, A50) explains the repair failures as far as the captures allow (in the Apache lineage, a
timed-out prepare message between that pair; how it was lost is not captured). The runbook now names the signs that call
for the restarts (any failed repair, `Cannot write message … to legacy node`; pending the owner), requires every node
`UN` in every view before a repair is repeated and a failed repair to be rerun whole, and makes T2 wait three minutes
after the first restarted DSE node shows every node `UN` before restarting another one. Owner decisions proposed: that
wait, the new signs, and whether to restart the DSE nodes after the last rollback with the legacy port in every case.

## 2026-10-09 — Decisions 3an and 3ao: T2 a gated rolling restart, every DSE node restarted after the last rollback

The owner answered the two decisions the A50 review proposed. On a three-minute wait in T2 after the first restarted DSE
node shows every node `UN`: "this is fine for the lab, but 3 minutes it's not a magic number. how does it translate into
the runbook?"; on restarting every DSE node after the last rollback with DSE's legacy TLS port only on signs, always, or
on a connection to a DSE peer's `ssl_storage_port`: "b: always". Decision 3ao (always) supersedes decision 3af (on signs
only). Since every DSE node is then restarted after the last rollback anyway, no fixed wait is needed to avoid an
unnecessary restart: decision 3an makes T2 an ordinary rolling restart of the other DSE nodes, each behind a health gate
(the restarted node shows every node `UN` and every node shows it `UN`, `nodetool status` from each node every 10 s),
whose only number is a 10-minute stop-and-report timeout, far above the labs' 63 to 77 s; decision 3ae's two-minute wait
and the proposed three-minute wait are gone. In a rollback that is not the last, T2 may restart a DSE node that would
have recovered by itself, at the cost of failed requests on a DSE node that still shows the rolled-back node down; the
runbook says so. The runbook defines the gate once in §4 and uses it for T2 and for the restart after the last rollback,
which now has its own paragraph: what the last rollback is (no node left on HCD 2.0; a rollback while another node still
runs HCD 2.0 is not one; a new upgrade and rollback of every node makes another), the restart of every DSE node, the
last rolled-back node last, before any repair, NodeSync or other operation, with or without the legacy port, a DSE node
T2 restarted in that rollback counting, and its reason (A50 §1). The A50 repair step stays (exit 0, rerun whole, every
node `UN` in every view first); a failure after the restarts is reported. Also "The procedure in brief", §0, §1, §6 and
the header (nothing pending the owner any more). Lab follow-up, listed only: `rollback-node.yml` (T0, T1 and T3 at the
lab's `264ac25`; its comment on T2 to update) and a future step for the full DSE restart after the last rollback. Open
for the owner: whether the restart also applies to a last rollback on DSE 6.9 without internode TLS (not validated; the
runbook asks for a report on any failed repair or refusal line).

## 2026-10-09 — A49 reviewed: two data centers on DSE 6.9.26, end to end without TLS

The collector ran Q49 on two data centers of three DSE 6.9.26 nodes (2048 MB VMs, a rack of two and a rack of one in
each), with a new build of `dse-to-cc5-integration` that has stage 14's forwarding fix. Everything went as expected: the
preflight aggregate `READY` with the nodes by data center and rack; `dc2` upgraded node by node, then `dc1`, the seed
last in each; writes at `EACH_QUORUM` and `ALL` and counter increments at `ALL` through all six nodes, DSE ones
included, while `dc2` was fully upgraded and again with `dc1` partly upgraded, all acknowledged (the fix works on DSE
6.9.26); a `dc2` node rolled back while `dc1` was DSE, with two handshake ERRORs on it and two upgraded peers, as
decision 3al expects, and upgraded again; the flag drop and its repair per data center. The canary made 56353 writes and
reads and 13989 conditional updates at `LOCAL_SERIAL` with no failure and no wrong read; the kernel killed nothing. The
read-only captures show the two products agreeing on every node's tokens, host id, data center and rack, in their system
tables, DSE's nodes files and the ring; DSE gossips no `SEVERITY`; DSE lists upgraded nodes with `dse_version` 6.8.1, as
this build intends. DSE's nodes files of both data centers are kept as the fixture of the next code round. The run
repeats our 6.8.65 development run. The review (`collect/REVIEW-ROUND3.md`, A49) judges stage 14's gate not met: TLS
between data centers, the rollback's `LOCAL_SERIAL` path, M2 and M3 across data centers, the canary at `QUORUM` and
`EACH_QUORUM`, the captures for the golden-bytes test, three in-JVM tests and the owner's review of the runbook remain.
It counts two of them as blocking for lifting the runbook's one-data-center limitation (the rollback's `LOCAL_SERIAL`
path, and TLS between data centers for clusters that use it) and writes out the multi-DC revision of the runbook in the
stage 14 audit's section 8, not applied. Owner decisions proposed: lift the limitation now for clusters without
internode TLS, or after the next two-DC round (recommended); that round's scope; the in-JVM `prefer_local` item; for the
TLS round, which DSE nodes T2 restarts across data centers.

## 2026-10-09 — Decisions 3ap to 3as: the next two-DC round first, `prefer_local` lab only, the two multi-DC rules

The owner answered the A49 review's follow-ups. On lifting the runbook's one-data-center limitation now for clusters
without internode TLS, or after the next two-DC round: "wait for TLS checks, let's run them now" (decision 3ap): the
limitation stays, and the multi-DC revision written out in the stage 14 audit's section 8 is applied in its variant (b)
once the next round, with the rollback's Paxos steps on two data centers (B1) and internode TLS between data centers
(B2), is reviewed. On the in-JVM `prefer_local` reconnection, lab only: "yes" (3aq); it leaves stage 14's in-JVM gate
item and stays "not validated". On the two rules the review proposed for several data centers, finishing a data center
that had a rollback before moving on and making no upgrade step while a data center is down: "yes" (3ar); the audit's
section 8 marks them as decided. The round's scope was answered only with "run them now" (3as): we take B1 and B2 as its
core and add the canary at `QUORUM` and `EACH_QUORUM` and two packet captures, cheap in the same run; M2 and M3 across
data centers, the placement check on replication factors 1 and 2, the seeds test, `rack` across data centers and the
golden bytes of `FWD_TO` (encrypted across data centers under `dc` and `all`) wait for a later round. Which DSE nodes T2
restarts with `internode_encryption: dc` was not answered: the round records the facts for it. `RUNBOOK.md` is
unchanged.

## 2026-10-09 — Decision 3at; the two-DC round with TLS and the rollback's Paxos steps on DSE 6.8.65; Q51

**Decision 3at.** On which DSE nodes T2 restarts with `internode_encryption: dc` (A49 follow-up 4), the owner: "let's
restart the fewer number of nodes possible, because in theory it is less disruptive". T2 checks every DSE node's view of
the rolled-back node and restarts, behind the restart gate, only those that show it `DN` (with `dc`, typically the DSE
nodes of the other data centers); the rule is the observation, not the theory. Written into the audit's section 8.6 (the
multi-DC revision); `RUNBOOK.md` unchanged.

**Lab** (`dse-to-cc5-lab`, branch `two-dc-tls-paxos`, `0deb724` on the lab's master): `rollback-node.yml` runs runbook
§4 steps 5 and 6 as written, right after step 4 (`dsepreflight --paxos-rollback` with the snapshot and the serial
consistency of each keyspace, then the `SERIAL` and `LOCAL_SERIAL` reads through a DSE node of the node's data center),
and T2 (only the DSE nodes that show the node `DN`, with several data centers; the runbook's T2 with one); a new
`paxos-rounds.yml` makes open Paxos rounds as lab M5 did (a value accepted by a quorum that includes the node to roll
back, a proposal of that node alone, a proposal of its pre-upgrade snapshot) in a keyspace written at `LOCAL_SERIAL` and
one written at `SERIAL`, and checks them per data center after the rollback; canary instances at `QUORUM` and
`EACH_QUORUM`; packet captures cut to their first bytes and a script that tells which peer dialed with which handshake;
the TLS check lists each DSE node's connections. Reviewed in four rounds, every finding fixed.

**Run on our DSE 6.8.65 lab** (build `e4e44db9b3`, the same code as Q49's `48749214c4`; two data centers of three 2048
MB VMs; the captures are not in the repository). With `internode_encryption: dc`: preflight `READY` on six nodes
(`INTERNODE_TLS` a warning: DSE 6.8 has no legacy port), the TLS evidence as expected per pair; `dse-node-5` and `-6`
upgraded; the forwarding check 25/25 with `dc2` partly upgraded, and the capture inside `dc2` shows DSE's forwarder
`dse-node-4` sending forwarded writes (`FWD_FRM`) to both upgraded nodes (886 and 889 packets), which A49 could not
show; the open rounds made; the rollback of `dse-node-5` with steps 5 and 6 in the runbook's order for the first time:
`READS_LISTED`, 59 partitions (22 `SERIAL`, 37 `LOCAL_SERIAL`, the snapshot's open round included), every read through
`dse-node-4` in one run; afterwards 47 of 47 checks: the value a quorum accepted kept at `LOCAL_SERIAL` and `SERIAL`,
the proposal of the node alone gone, the snapshot's proposal not back, through every coordinator of each data center.
The capture on the rolled-back node shows the upgraded `dse-node-6` dialing it once with the 4.0 handshake, then at
version 11: the one handshake ERROR the node logged is that dial (decision 3al, now attributed per peer). T2's facts:
after the rollback the `dc1` DSE nodes reach the node on `ssl_storage_port` (TLS), `dse-node-4` on `storage_port`; no
node saw it `DN` (DSE 6.8 always listens on `ssl_storage_port`). Two more rollbacks of the same node ran steps 5 and 6
with two and three snapshots (86 and 90 partitions, 47/47 each), the third with the lab's T2 (no node `DN`, nothing
restarted). With `all`: the same path (the TLS evidence with every pair encrypted), 62 partitions, 47/47, no handshake
ERROR on the rolled-back node. Canaries, `dc`: `LOCAL_QUORUM` 84398 writes and reads and 20996 conditional updates,
`EACH_QUORUM` 46885 and 11661, no failure; `QUORUM` 46871 and 11665 with one write timeout (below); `all`: 39657/9813,
22309/5526 and 22474/5568, no failure. Only the nodes switched or restarted on purpose were unavailable; no OOM kill. No
product bug.

The run used the lab branch as it was during its rework, not `0deb724` throughout: the `dc` run's T2 report had an
earlier wording; the `all` run's first rollback stopped at step 6 on a bug of the new replica check (it compared an
untrimmed `other nodes not UN: ` and refused although every node was `UN`), fixed, and the rollback was run again with
`-e lab_rollback_discard_commitlog=true`, which went on from step 5 (the stop path and the rerun work as written). After
the runs `0deb724` changed only that check, wording, and the T2 code (its gate's bound, its failure handling), whose
restart path ran standalone; T2 has not restarted a node inside a real rollback (no DSE 6.8 node saw the rolled-back
node `DN`): Q51 section 4 is its first real run.

**What the run found in the lab and the runbook.** (1) Early in DSE's start `nodetool disablebinary` failed with "No
configured daemon" while `statusbinary` answered: the lab's T1 now retries it (the second rollback stopped there and was
finished by hand). (2) The one failed request: testing the lab's T2 restart, a `QUORUM` write through DSE `dse-node-4`
timed out (3 of 4 responses) 20 s after the restarted DSE node 2 showed `UN` everywhere, while its DSE start was still
going on (client port not yet open), every node involved but one on DSE. The runbook's restart gate (decision 3an) does
not wait for the client port: the lab's gate now does; **a question for the owner: add "its client port open (DSE
startup complete)" to the runbook's gate.** (3) Also for the owner: whether decision 3at's narrowing applies to T2 in
one data center too (the lab and the runbook keep the runbook's T2 there).

**Q51** (`collect/round2/Q51-two-dc-tls-paxos-6926.md`, READY): the same on DSE 6.9.26 with DSE's legacy port on, plus
section 4, T2 with `dc` without the legacy port (the theory of decision 3at: the `dc1` DSE nodes see the node `DN`,
`dse-node-4` does not), then `all` if the collector's time allows. No new build (no code change since Q49's).

## 2026-10-09 — A51 reviewed: two data centers with internode TLS and the rollback's Paxos steps on DSE 6.9.26

The collector ran Q51 with `internode_encryption: dc` (sections 0 to 5); `all` (section 6) was not run, for lack of
time, as Q51 allows. Both blockers of stage 14 are met for `dc`. B1: the first rollback ran the runbook's Paxos steps on
two data centers over the designed open rounds (`READS_LISTED`, 62 partitions, every read through a DSE node of the
rolled-back node's data center), and 47 of 47 checks passed after it; the second rollback ran them on the canaries' 90
open rounds, and the later checks re-read the values. B2: TLS between the data centers through `dc2`'s upgrade with
DSE's legacy port on, a rollback with it and one without it; `dc2` was then finished with the port off, not the
required setting. The canaries at `LOCAL_QUORUM`, `QUORUM` and `EACH_QUORUM` made 79737, 42482 and 42412 writes and
reads with no failure and no wrong read. A capture shows DSE's own forwarder sending writes to upgraded nodes, and the
one handshake ERROR of a rollback is, by elimination, the upgraded peer's first dial. T2 with `dc`: at its check, about
30 s after DSE's start, every node showed the rolled-back node `DN`, the DSE node of its own data center and the
upgraded node included, which does not match decision 3at's expectation; whether the theory is wrong or the check fell
inside DSE's gossip-settle window is open. One restart, of a `dc1` DSE node, was made, and the others showed the node
`UN` at their turn, so 3at's re-check at each turn kept the restarts to one of four; whether that restart was needed is
not settled (no logs in that section; a short Q52 can collect them from the cluster, which Q51 left up, unless it was
destroyed since). The review (`collect/REVIEW-ROUND3.md`, A51) finds decision 3ap's condition met for `dc`. Lifting the
one-data-center limitation now waits for the owner: whether the revision may go with `all` across data centers on DSE
6.9, `rack`, and the second data center's upgrade and the flag drop under TLS listed "not validated". The other two
questions (the client port in the restart gate, 3at's narrowing in one data center) are also open; the coordinator
recommended "yes" on all three. A fourth, new with the review, is our proposal that T2's first restart with several data
centers be a DSE node of another data center. The stage 14 audit's section 8 is updated with the T2 finding and the
list; `RUNBOOK.md` is unchanged.

## 2026-10-10 — Q52: the logs of Q51's rollback windows

Q52 (`collect/round2/Q52-logs-6926.md`, read only) saves the six nodes' `system.log` and `debug.log` of 2026-10-09
20:00 to 20:55 UTC and their `gossipinfo`, if Q51's cluster is still up, for A51's T2 finding and the time of node 5's
handshake ERROR.

## 2026-10-10 — Runbook 1.1: one or more data centers (decisions 3au to 3ay)

The owner answered "yes" to the five questions of the A51 review (`plan/stages.md`, decisions 3au to 3ay): apply the
multi-DC revision now, with the items not run listed as not validated; the restart gate also waits for the restarted DSE
node's client port; T2 restarts only the DSE nodes that still show the rolled-back node `DN` at their turn, in one data
center too; with several data centers, T2's first restart is a DSE node of another data center; and a short Q52 for
A51's logs (a separate round). `RUNBOOK.md` 1.1 applies the stage 14 audit's section 8 in one step: the header and §0
for one or more data centers (validated on DSE 6.9.26 without internode TLS, A49, and with `internode_encryption: dc`,
A51; our DSE 6.8.65 runs as development runs), the build requirement as of 2026-10-10 (the forwarding fix included); §1
item 7, the replicated system keyspaces on `NetworkTopologyStrategy` in every data center and repaired before the
preflight, and the aggregate by data center; §3 one data center at a time, the seeds last in each, a data center with a
rollback finished first, no step while a data center is down, the gates over every data center, the expected hints and
schema pulls; §4 the Paxos steps on several data centers, T2 and the restart gate as decided; §5 F2 and F3 one data
center after the other; appendix C the data-center-aware policy with `LOCAL_QUORUM` and `LOCAL_SERIAL`; and the "Not
validated" list item by item (`all` across data centers on DSE 6.9, `rack` across data centers, the second data center's
upgrade and the flag drop under TLS, M2 and M3 beyond the canaries, placement on replication factors 1 and 2, the seeds
test, the held hints at scale, `Ec2MultiRegionSnitch`, `prefer_local`, scale, among others). The runbook stays "Not for
production"; stage 14's gate stays open (the list in `plan/stages.md`, stage 14), the owner's review of the multi-DC
sections included.

## 2026-10-10 — A52 reviewed: the logs of Q51's rollback windows

A52 (DSE 6.9.26, read only) brought the six nodes' logs of Q51's two rollbacks; they settle most of A51's open question
(`collect/REVIEW-ROUND3.md`, A52). Nodes 2, 3, 4 and 6 recovered by themselves, 1.6 to 3.3 s after the rolled-back node
announced `NORMAL`: their `DN` at T2's check was DSE's start. `dse-node-1` was still stuck at its turn, its connections
on the rolled-back node's `ssl_storage_port`, after a race between that node's first connection to it and its conviction
of the node's dead state (inferred from the timing); whether it would have recovered later by itself is not shown. With
the legacy port on, the same race in the first rollback did no harm (decision 3ad). The rolled-back node's own log
marked every peer `UP` except the stuck one (and in A50 neither stuck DSE node). The handshake ERROR came from the only
upgraded peer's 4.0 dial at DSE's messaging start (3al). Proposed to the owner: T2's check 10 s after the node's
`NORMAL`, and its list from the rolled-back node's own view (follow-up 1).

## 2026-10-12 — Decisions 3az and 3ba (T2 after A52); Q53: DSE's port choice, from the source

The owner answered the A52 review's follow-up 1 "yes" for the lab, with the runbook to be phrased for operators of
large clusters: no timed wait, no check of every node's view (`plan/stages.md`, 3az and 3ba). The runbook's T2 wording
follows separately. Q53 (`collect/round2/Q53-dse-messaging-ports.md`, A52 follow-up 3): five source questions, no lab,
on which port a DSE 6.9.26 node dials after a peer restarts, what changes it, and whether the echo reset frees a node
stuck on the peer's `ssl_storage_port`.

## 2026-10-12 — Runbook 1.2: the rollback's T2 and restart gate for large clusters (decisions 3az to 3bb)

`RUNBOOK.md` 1.2, section 4 ("With internode TLS on DSE 6.9"), section 0, the procedure in brief and section 6. T2 no
longer reads every node's view: once the rolled-back node's `system.log` shows its own `NORMAL` line (the runbook says
why: until then every node shows it `DN`, A52), `nodetool status` on that node gives the list of DSE nodes to consider;
each is re-checked on its own view at its turn and restarted only if it still shows the node `DN` (3ba). The restart
gate reads two views, the restarted node's and the rolled-back node's, with the client port (3av), and the clients'
errors are watched for the rest of the cluster (3bb, owner: "do it"). The lab's procedures stay stricter (3az). Not run
in a lab as written.

## 2026-10-12 — A53 reviewed: DSE's port choice after a restart, and the echo reset

A53 (DSE 6.9.26 source, no lab) explains A52's stuck node (`collect/REVIEW-ROUND3.md`, A53): with encryption required,
DSE dials a peer's `ssl_storage_port` when the version it stored for it is below `DSE_697`, the stored version changes
only with a new handshake and is not cleared when the peer goes down, and the port is chosen again only at a new
connection attempt. The way out without a restart is most likely the rolled-back node's echo reset (inferred): once it
hears of the stuck node through another node, it resets its pool after 11 failed echoes and dials it on
`storage_port`, which moves the stuck node too (A50's logs fit it; A52's restart came about 30 s before it would have
freed node 1). Proposed to the owner: T2 restarts a DSE node only after that reset, or at once when the rolled-back node
sends it no echo (follow-up 1).

## 2026-10-12 — Decision 3bc: T2 waits for the rolled-back node's echo reset

The owner answered the A53 review's follow-up 1 "yes": in runbook 1.2's T2, a DSE node that the rolled-back node is
sending echoes to is restarted only if it is still `DN` after the rolled-back node has reset its connections to it (the
WARN after 11 failed echoes, which most likely frees it, A53); a DSE node it sends no echo to is restarted at once, as
before (`plan/stages.md`, 3bc). Not run in a lab as written.

## 2026-10-12 — The lab's T2 as runbook 1.2 writes it; Q54

The lab's `rollback-node.yml` (lab `d28713e`, after two review rounds) runs T2 as runbook 1.2 writes it by default
(`lab_rollback_t2_mode=echo_reset`; `every_view` keeps the earlier T2): the check 10 s after the rolled-back node's own
`NORMAL` line, the list from its own view, the wait for its echo resets, candidates of another data center first,
re-checked at their turn, behind the lab's gate (which still reads every view); T3's two cases of runbook 1.2; one
summary line per rollback with its outcome; each rollback's window of every node's `system.log` and `debug.log`, with
decision 3al's handshake ERROR counts (A51 follow-up 7, A53 follow-up 4). Not run on a cluster yet. Q54
(`collect/round2/Q54-t2-echo-reset-6926.md`) runs it on Q51's cluster: a rollback of `dse-node-5` with DSE's legacy port
off, then the port on and a rollback where T2 must not apply.

## 2026-10-13 — Q54 stopped on a lab bug; the lab fixed, section 1 to run again

A54: section 0 first stopped because the lab's VMs were off, most likely after a reboot of the collector's host
(autostart disabled; not proven by a domain log); after the two lab networks were started (on the owner's instruction)
and memory allowed, section 0 passed. Section 1's rollback of `dse-node-5` then stopped before T0, at the lab's step 6
check (`'item' is undefined`): ansible-core 2.19 renders `delegate_to` even on a skipped task, and the check delegates
to the items of a loop that is undefined when the Paxos steps do not run. Fixed in lab `43f35f0` (after a review), with
the same pattern in the role `dse_security` and, on the tools box of step 6, a default for an inventory without one;
checked with ansible-core 2.19.12 on a minimal playbook, not yet run on a cluster. The rollback had only taken client
traffic off, drained, stopped and disabled HCD 2.0 on `dse-node-5`: Q54's new section 1a starts HCD 2.0 there again,
then section 1's rollback runs once more: an exception to Q54's rule of never running a rollback twice, granted by the
owner on 2026-10-13; a further stop in it is a plain stop.

## 2026-10-13 — A stale view between two HCD 2.0 nodes; the echo request sent again to every peer (3be)

In A54 section 1a, after a stall of the lab, `dse-node-6` kept `dse-node-4` (both HCD 2.0) `DN` with current gossip
until `dse-node-6` was drained and restarted (09:49 UTC): the answer to its echo request was most likely dropped as
expired, and stage 8's retry covered only DSE nodes. The owner approved the fix (3be): in `DSE_6` mode an unanswered or
failed echo request is sent again to every peer (stage 14 branch, merged into the umbrella after four review rounds;
unit tests; not yet run in a lab). `RUNBOOK.md` section 3b step 6c and Q54 (a rule for such a view, since Q54's build
predates the fix) are updated; review in `collect/REVIEW-ROUND3.md`, A54.

## 2026-10-13 — Q54 stopped again on a lab bug (T2's NORMAL line read as missing); section 1b, then a third run

A54: section 1a brought `dse-node-5` back on HCD 2.0 (with the recovery restart of `dse-node-6`, after a stall that left
`dse-node-4` `DN` in its view); section 1's second rollback then ran T0 and T1 as expected and stopped in T2's first
step: the playbook read `normal=none` although `dse-node-5`'s `system.log` has its `NORMAL` line 53 s after DSE's start
and the wait returned long before its 600 s bound. Cause (the lab's reading, reproduced on stand-in output; A54 left it
UNANSWERED; section 1b checks it on the node): `ansible.builtin.script` runs over `ssh -tt`, so the output it registers
ends each line with `\r\n`, and the playbook's `^normal=(…)$` never matched; the log report after it failed the same
way. Fixed in lab `080b439` (two review rounds): the scripts' output is read from its split lines, and output that
cannot be read now stops T2 as "not understood" instead of passing for a missing line; checked with ansible-core 2.19.12
on stand-in output, not yet run on a cluster. T2 restarted nothing and T3 did not run; every node showed 6 UN. Q54's new
section 1b checks the `\r\n` on the node, ends that rollback by hand (T3: every node's view, the client port on,
`start_native_transport: true` again), upgrades `dse-node-5` again with DSE's legacy port off, and then section 1's
rollback runs a third time, on the owner's instruction of 2026-10-13 to go on with the current lab; a further stop in it
is a plain stop.

## 2026-10-13 — Q54 finished: T2 as runbook 1.2 writes it ran end to end; the 3be lab round joins stage 14's gate (3bf)

A54: section 1b showed the `\r\n` of the second stop on the node, ended that rollback by hand and upgraded `dse-node-5`
again; section 1's third rollback ran T2 to its end: the rolled-back node's own view listed `dse-node-1` and
`dse-node-3` `DN`, its echo reset freed both about 1 minute 50 seconds after their first failed echo, no node was
restarted, and every node showed every node `UN` at T3's first poll. With DSE's legacy port on (section 3) T2 was
skipped as designed. The canaries added no failure after section 1a; no wrong read in all of Q54. Two lab-side points:
T2 recorded `dse-node-3` as "UN without a reset line" because of a race in the lab's script (fixed in lab `c1ae17a`;
nothing was restarted either way), and the window logs were never committed (the root `.gitignore` has `logs/`), so one
of decision 3al's two expected handshake ERROR lines is not yet attributed. The owner made the lab round on a build with
3be part of stage 14's gate (decision 3bf). Review in `collect/REVIEW-ROUND3.md`, "A54 — Q54 finished".

## 2026-10-14 — Q55: the late echo answer on purpose, before and after 3be (decision 3bf)

`collect/round2/Q55-echo-loss-3be-6926.md` runs decision 3bf's lab round on the cluster Q54 left. Two new lab playbooks
(lab `2b9c773`, three review rounds): `echo-loss.yml` pauses one HCD 2.0 node for 30 s, so every node marks it down,
then delays the connections it opens to the viewer by 20 s for 60 s, so that the answer to the viewer's echo request
arrives after the request expired, as most likely in A54 section 1a; `cc5-build-update.yml` replaces the HCD 2.0 build
on the nodes that run it, one at a time, keeping their configuration. Q55 first commits A54's window logs if they are
not yet, builds `fa15ef2ba82` (with 3be) on the lab host with the VMs up (a one-time exception to `AGENTS.md` by the
owner, decision 3bg), runs the round on the current build (the view is expected to stay `DN`), clears it with runbook
section 3b step 6c's restart, installs the new build on `dse-node-4..6` and runs the round twice more (the peer is
expected to be marked up again without a restart).

## 2026-10-14 — A55: decision 3be works in the lab; decision 3al's count becomes "at most one per upgraded node"

A55 ran Q55 on the first try. On the build Q54 ran, the late echo answer made on purpose left `dse-node-6` showing
`dse-node-4` `DN` for the 5 minutes watched, with no echo request sent again; runbook section 3b step 6c's restart
cleared it. With 3be (`fa15ef2ba82`, installed on `dse-node-4..6` by the new `cc5-build-update.yml`), the same round
twice ended with `answered the echo request sent again (attempt 8); marking it up`, the peer marked up about 18 s after
the delay was removed (the view showed it `UN` at 22 s), without a restart: decision 3bf's item of stage 14's gate is
met. No wrong read or wrong CAS result. A54's window logs, committed by Q55, show that the one handshake ERROR line of
A54's third rollback came from `dse-node-6`, which dialed the rolled-back node first; `dse-node-4` was dialed by it and
caused none. The runbook now says "at most one per upgraded node", cites A55 in step 6c, and notes in "Stopping a node"
one read refused at `disablebinary`, one `EACH_QUORUM` read that timed out at a replica's drain and that a timed-out
request, unlike a refused one, may have run. The lab submodule moves to `2b9c773`. Review in `collect/REVIEW-ROUND3.md`,
"A55".

## 2026-10-14 — The runbook approved as it stands (3bh); the last-rollback restart only with TLS (3bi); Q56

The owner approved the runbook as it stands, multi-DC sections, T2 and restart gate, step 6c and the changes of
2026-10-14 included (decision 3bh), and kept the restart of every DSE node after the last rollback for internode TLS on
DSE 6.9 only (decision 3bi). Of stage 14's gate, two items start at once: the three in-JVM tests (the next code round,
on the stage 14 branch) and `collect/round2/Q56-multidc-m2-m3-6926.md`, M2 and M3 across data centers on the cluster Q55
left: lab `62e3b41` adds `m2_levels=multi-dc` to `m2-checks.yml` (writes and reads at `LOCAL_QUORUM` and `EACH_QUORUM`
too, and paging at `EACH_QUORUM`), then `m3-checks.yml` and `m1-views-check.yml`. The golden bytes of DSE's `FWD_TO`
move to the TLS round's new clusters, before TLS is applied: the current cluster encrypts the traffic between data
centers. The lab submodule moves to `62e3b41`. The runbook header's Status and "Not validated" rows now record that T2
as written in 1.2 ran once (A54).

## 2026-10-14 — Stage 14 code round 2: the three remaining test items of the gate (3bj)

Stage 14 code round 2, tests only: three commits on `dse-to-cc5-s14-multidc` (`890bdef9a91`, `15fc4d5b329`,
`fc983d50385`), merged into `dse-to-cc5-integration` as `c5df5e3a0e7`, PR #43's body updated, three review rounds with
every finding fixed. The stage 9 check with `system_auth` on `NetworkTopologyStrategy` (the read stays in the local data
center, for node 1 also with its messages to the other data center dropped) and on `SimpleStrategy` (`LOCAL_QUORUM`
unavailable with every node up, the check refused once a further attempt would start after the shortened wait, asserted
since the follow-up `c443b03b15f` (umbrella `f5ba314af56`), which no longer hard-codes two attempts; `QUORUM` reads it;
the local-only check misses a grant the node does not replicate, which the runbook now says). Replica placement across
two data centers with a rack of two nodes and a rack of one in each: identical ordered replicas per range before and
after the upgrade. A49's two-DC nodes files as fixtures, the reader and the stage 3 import tested for every node, as
unit tests (in-JVM is not meaningful there), which the owner accepted in place of the gate's in-JVM item (decision 3bj):
that item of the gate is met. The runbook also credits the in-JVM tests with the rack rule and replication factors 1 (in
a data center) and 2 (not validated in a lab) and quotes `compatstatus`'s line exactly.

## 2026-10-14 — A56: M2 and M3 across data centers pass

A56 ran Q56 on the first try. `m2-checks.yml` at `ONE`, `QUORUM`, `ALL`, `LOCAL_QUORUM` and `EACH_QUORUM` through the
six coordinators of two data centers (paging at `QUORUM` and `EACH_QUORUM` included): 1285 checks passed; the views
check 12; `m3-checks.yml` 68 passed and one failed, 4 SERIAL reads through HCD 2.0 coordinators answered with a
`WriteTimeout` of write type `CAS`, decision 3t's known limitation, which the lab's script will count as known. The
canaries stayed green with no failure. The runbook credits A56 and gives decision 3t's new frequency. Of stage 14's
gate, what remains is the owner's review of the runbook changes of 2026-10-14 made after decision 3bh, and the later
round on new clusters. Review in `collect/REVIEW-ROUND3.md`, "A56".

## 2026-10-14 — The owner approves the runbook changes made after 3bh (3bk)

The owner reviewed the three passages changed on 2026-10-14 after decision 3bh and approved each (decision 3bk):
"Starting an upgraded node while other replicas are down" (what `dse_restrictions_local_check_only` does, and why it is
no remedy for `system_auth` on `SimpleStrategy`), the credits to stage 14's in-JVM tests in section 0 and "Not
validated", and A56's credits with decision 3t's new frequency. The runbook's Status and Version rows say so. Of stage
14's gate, only the later round on new clusters remains (Q57).

## 2026-10-14 — Q57: the round on new clusters

Q57 (`collect/round2/Q57-fresh-clusters-tls-6926.md`) is stage 14's last lab round, on new clusters of two data centers
with Q55's build: a cluster without internode TLS or compression for the capture of DSE's `FWD_TO` (two `dc2` nodes
upgraded, the packets dumped in hex for the golden-bytes test), then a cluster with `internode_encryption: rack` through
`dc2`'s upgrade, `dc1`'s (the second data center's upgrade under TLS), M2 and M3 with `dc1` running both products, the
last node with DSE's legacy TLS port on, and the flag drop, with the TLS evidence after each phase; `all` the same way
if time allows (otherwise it stays open for a later round). Lab `7cd879f`: `m3_checks.py` counts decision 3t's write
timeout of a SERIAL read through HCD 2.0 as `KNOWN` (A56 follow-up 1), `internode-tls-check.yml` reports each upgraded
node's outbound connections, encrypted or not, `pcap_handshakes.py --dump`, and `echo-loss.yml`'s wording (A55 follow-up
2). The lab submodule moves to `7cd879f`.

## 2026-10-15 — The golden bytes of DSE's `FWD_TO` find a bug in reading pre-4.0 params

A57's section 1 counted 2354 packets with `FWD_TO` between the two data centers, without TLS or compression, and dumped
48 of them. DSE 6.9.26 pads the pre-4.0 `FWD_TO` value to 128 bytes, of which the targets use 22 (with two targets, the
only case captured). The golden-bytes test built from the capture showed that the header reader took the zero padding
for a further param and so dropped the `CAL_BAC` param after it: an upgraded forwarder lost `CALL_BACK_ON_FAILURE` on
DSE's forwarded writes, and a write whose failures left the consistency level unreachable timed out at the DSE
coordinator instead of failing at once. Every write in the lab succeeded, and the in-JVM tests' HCD 1.2 stand-in does
not pad, so no run had shown it. Fixed in `DSE_6` only: every pre-4.0 param is read within its declared length, an
over-read, a value cut short or a negative length fail with a named error, and the name length is read unsigned in the
skip and size readers. The `FWD_TO` value and the params HCD 2.0 writes to a DSE forwarder matched the capture byte for
byte. Two commits on `dse-to-cc5-s14-fwdto-golden` (`c90ed8ac96f`, `8b438ccd8fa`), fork PR #51, three review rounds,
merged into `dse-to-cc5-s14-multidc` as `3eb5d34e936` and into `dse-to-cc5-integration` as `4c48f639de0`. The runbook's
build requirement now includes the fix (pending the owner's review). Owed with the next build: a lab check of a failed
forwarded write, and the golden bytes of DSE's `FWD_FRM` (A57 dumped none).

## 2026-10-15 — The owner approves the build requirement of 2026-10-15 (3bl)

The owner reviewed the runbook passages changed with the build requirement of 2026-10-15 and approved both points
(decision 3bl): the requirement is the whole work as of 2026-10-15, so it names decision 3be's echo change of 2026-10-13
and the reading of the pre-4.0 message params within their declared length. The runbook's Status and Version rows say
so. Of stage 14's gate, what remains: Q57's sections 2 to 7 (and 8 if the collector's time allows), and, with the next
build, the lab check of a failed forwarded write and the dump of DSE's `FWD_FRM`.

## 2026-10-15 — A57: internode TLS `rack` across data centers to the flag drop passes

A57's sections 2 to 7 ran on a new cluster of two data centers on DSE 6.9.26 with `internode_encryption: rack` and DSE's
legacy TLS port on: `dc2` upgraded, then two nodes of `dc1` (the second data center's upgrade under TLS), M2, M3 and the
views with `dc1` running both products (1281 M2 checks; M3 69 passed and one known, decision 3t's write timeout on 7
SERIAL reads through HCD 2.0; the views 12), the seed `dse-node-1` last with the legacy port still on, and the flag drop
with F3. The forwarding check passed after each upgrade phase (sections 1, 3, 4, 6), and the canaries had no wrong read,
no wrong CAS result and no failure. After the flag drop every connection was encrypted except within a rack of one data
center and each node's connection to itself, which Q57's expectation missed: Cassandra sends a message addressed to the
node itself over a real connection, and `rack` does not encrypt the node's own rack; it never leaves the host. In the
mixed phase the DSE nodes' connections to the upgraded nodes' `storage_port` from other racks are encrypted by inference
only, until the upgraded nodes' logs are read. Section 8 (`all`) was skipped for time. The runbook credits A57 (pending
the owner's review). Of stage 14's gate, what remains: that review, the lab check of a failed forwarded write with the
next build, a dump of DSE's `FWD_FRM` from A57's section 1 capture files, the capture of the cross-DC handshake (a round
without TLS and with `internode_compression: dc`), and `all` across data centers, open for a later round (whether stage
14 waits for it is the owner's question). Review in `collect/REVIEW-ROUND3.md`, "A57".

## 2026-10-15 — A57's post-review: DSE's connections verified encrypted; the golden bytes of DSE's `FWD_FRM`

On the cluster A57 left, the collector copied the upgraded nodes' `system.log` and dumped DSE's `FWD_FRM` from A57's
section 1 capture files. The logs settle the one inference of A57's review: the 35 inbound connections from nodes still
on DSE are encrypted across racks and data centers (30, 10 of them on `storage_port`) and plain only within a rack (5);
the runbook now cites the logs (pending the owner's review). The 32 dumped messages give DSE's forwarder layout (its own
address in the header, `FWD_FRM` with the coordinator's IPv4 address and no port, then `CAL_BAC`) and that of the lab's
upgraded forwarders, which, built before the fix of 2026-10-15, had lost `CAL_BAC` to DSE's padded `FWD_TO`: the bug
seen on the wire. Golden-bytes tests on stage 14's branch, tests only (`DseForwardFromCaptureTest`, two more
`MutationVerbHandlerForwardingTest` tests; fork PR #54, merged into `dse-to-cc5-s14-multidc` as `a6272758ebc` and into
`dse-to-cc5-integration` as `f70a677252d`): this software writes DSE's forwarder messages byte for byte but for the
creation time, and differs only in the header address of a forwarded copy (the coordinator's, where DSE writes its own),
which DSE received about 1580 times in A57 section 1 with no canary write failure. Of stage 14's gate, what remains: the
owner's review of the runbook changes made after decision 3bl, the capture of the cross-DC handshake (a round without
TLS and with `internode_compression: dc`), with the next build the lab check of a failed forwarded write, and whether
`all` across data centers is needed, the owner's question.

## 2026-10-15 — The owner approves the runbook changes after decision 3bl (3bm); the gate waits for `all` (3bn)

The owner approved the runbook changes made on 2026-10-15 after decision 3bl ("looks good to me", decision 3bm): A57's
credits, the wording after its post-review (the DSE nodes' connections to the upgraded nodes' `storage_port` credited by
the upgraded nodes' logs), the `storage_port` rule of section 3b step 3 and DSE's compression rule in "Not validated"
and section 0. The runbook's Status and Version rows say so. To the question of A57's review, whether stage 14 waits for
internode TLS `all` across data centers, the owner answered "yes" (decision 3bn): the gate's TLS item is now `dc` (A51),
`rack` (A57) and `all`. Of stage 14's gate, what remains: the capture of the cross-DC handshake (a round without TLS and
with `internode_compression: dc`), with the next build the lab check of a failed forwarded write, and `all` across data
centers through the second data center's upgrade and the flag drop.

## 2026-10-15 — Q58: the cross-DC handshake, a failed forwarded write, internode TLS `all` across data centers

Q58 (`collect/round2/Q58-handshake-failed-write-tls-all-6926.md`, lab `174b2c9`) closes the rest of stage 14's gate on a
new build, HCD 2.0 at `d603c5fca24` (the fix of 2026-10-15 its only code change since Q55's build). Section 1, without
internode TLS and with `internode_compression: dc`, captures the handshakes of `dse-node-5`'s upgrade in both
directions across data centers and within `dc2` (expected: the compression bit set across data centers only). Sections
1 and 2 run the lab's new check of a failed forwarded write: one node of `dc2` refuses mutations above 1024 KiB, and
writes of 1536 KiB at `ALL` through the DSE coordinators of `dc1` are expected to fail at once with a `WriteFailure`,
first with DSE forwarders (the comparison), then with `dc2` on HCD 2.0. Sections 3 to 7 run Q57's TLS sections with
`internode_encryption: all` (decision 3bn), ending with every node's connection lines from its logs. The lab also
counts a node's connection to itself apart in its TLS check (A57 follow-up 1).

## 2026-10-16 — A58 passes: stage 14's lab gate is complete

A58 ran Q58 on the first build that meets the runbook's build requirement (HCD 2.0 at `d603c5fca24`). With `dc2` on HCD
2.0 and one of its nodes refusing large mutations, writes at `ALL` through the DSE coordinators of `dc1` failed at once
with `WriteFailure` (12 of 12, slowest 77.6 ms against the 2 s timeout), all through HCD 2.0 forwarders that read DSE's
padded `FWD_TO`, in 8 of them with the refusing replica a target, so the forwarder also passed DSE's request for a
failure answer on: the fix of 2026-10-15 checked in a lab; with every node on DSE the result was the same. The
handshakes of a node's upgrade were captured across data centers: HCD 2.0's first message carries the compression bit
across data centers only, and DSE opened every connection with its own flagged first message (bit set across data
centers), never a plain pre-4.0 word, as A34 implies; Q58 had expected one (an erratum). Four early DSE sockets per run
that HCD 2.0 did not log were dumped from the kept captures after the review: DSE-to-DSE connections closed by the
node's drain before its switch. Then internode TLS `all` across two data centers ran through `dc2`'s upgrade, the second
data center's, the last node with DSE's legacy TLS port on and the flag drop, with every connection of every node
encrypted, the DSE nodes' to the upgraded nodes' `storage_port` and a node's to itself included. No wrong read and no
failed request. The first run of sections 1 and 2 stopped on a network failure in the lab's upgrade (VPN changes on the
lab host), which had already drained, stopped and disabled DSE, and its cluster was lost to a host restart; the
collector ran sections 1 and 2 again. With A58 stage 14's lab gate is complete (decision 3bn's `all` included); its code
and lab follow-ups and scale (deferred, decision 3ak) remain, then stage 15. Review: `collect/REVIEW-ROUND3.md`, "A58".

## 2026-10-16 — The owner approves the staging of HCD 2.0 before the drain, a way back to DSE and A58's credits (3bo)

The owner answered "yes" to two runbook changes after A58's review, as first proposed (decision 3bo): section 3b put
JDK 17 and the unpacked HCD 2.0 on the node before step 0, while DSE still runs, so nothing is installed between the
drain and HCD 2.0's start, and added the way back to DSE after a failure in that interval, before `systemctl start hcd`
was ever run (the drop-in removed, DSE enabled and started, then the upgrade again from section 3a; once it had run,
section 4); A58 is credited in the header's "Build required", "Scope", "Validated" and "Not validated" rows, "The
procedure in brief", section 0, section 1 and appendix C.

## 2026-10-16 — Decision 3bo's changes revised after their review, approved by the owner (3bp)

Several review rounds of that text found gaps: the staging came after P0, which already needs it, and a package JDK 17
could become DSE's JDK; the way back's test (`systemctl start hcd` never run) could not tell whether HCD 2.0 had started
(a reboot starts an enabled unit, a start outside systemd leaves no journal, a node upgraded again after a rollback
keeps the earlier upgrade's traces), left HCD 2.0 free to start again on DSE's files, kept a second snapshot, sent a
node whose HCD 2.0 had started to section 4, whose steps need a running HCD 2.0, and could need a preflight run on a
node where the staging had failed. The revised text, approved by the owner the same day ("I approve it.", decision 3bp):
the staging before 3a with a rule for DSE's JDK; the way back retitled "A failure after the drain, before HCD 2.0
starts" and judged on the evidence that HCD 2.0 has not started since the drain, every check tied to the drain's UTC
time (written down with `date -u '+%Y-%m-%d %H:%M:%S'`): in four numbered sub-steps: no check when HCD 2.0 is not on the
node; otherwise, before anything is copied onto the node, as root the unit's journal read with `TZ=UTC`, no
`system.log*` file in HCD 2.0's log directories modified since (`find -newermt`) unless its last dated line is older
than the drain, the upgrade marker absent, without text or dated before the drain, then three preflight findings from a
scratch copy of the HCD 2.0 tarball, kept on the node by the staging (with JDK 17 copied as its tarball or unpacked tree
if missing, never another node's `<hcd>`), not counted when the tool could not inspect the node (a wrong commit log or
metadata directory included), DSE having been stopped before any check if the failure left it running; then HCD 2.0
refused on the node and `hcd` disabled, checked with `systemctl show` and `is-enabled`, never by starting it, DSE's
drop-in checked gone, the scratch copy removed (the tarball file kept), DSE's JDK and `JAVA_HOME` checked before DSE
starts, the step 1 snapshot cleared so that the attempt adds no second one, and section 4's "Time limit" named; if HCD
2.0 started, a startup refusal as step 4 says, otherwise the upgrade owner decides; an HCD 2.0 or JDK 17 missing at step
3 put there from the same tarball files only; the DSE drop-in of step 3 and section 4 step 4's `rolled-back.conf`
checked with `systemctl show -p RefuseManualStart`, not by starting the service; HCD 2.0's log directory its own; the
unit of HCD 2.0 enabled in step 4 instead of step 3; section 3b step 3 saying that internode TLS is validated in two
data centers with `dc`, `rack` and `all`; the diagrams and "The procedure in brief" with the way back; and the wording
of A58's credits. The runbook's Status and Version rows say so.

## 2026-10-16 — The code-only view in three commits

The code-only view of the work (fork draft PR #45) was refreshed from `dse-to-cc5-integration` and split into three
commits, so that the production change can be shown alone: production code, tests (everything under `test/`,
`test/data/dse-compat` included), then `RUNBOOK.md` and `SECURITY.md`. The first commit builds every non-test artifact
on its own; `ant jar` needs the second, as this fork's `jar` target also compiles the tests.

## 2026-10-16 — The final deliverable: a short operator runbook and its reference (3bq)

The owner decided that production will not use the lab's ansible files and that the final deliverable is a simpler
runbook (decision 3bq). `RUNBOOK.md` becomes the short operator runbook, keeping its section numbers, which HCD 2.0's
own messages cite (58 places in `src/java`); today's text moves to `RUNBOOK-REFERENCE.md` (the lab evidence, the
rationale, the edge cases), linked from each section. Later lab results go to the reference first, and to the short
runbook only when a step changes. The split is stage 14b of `plan/stages.md`: after stage 14's code round, before stage
15, by a worker with a picky review and the owner's approval. The owner also reminded that stage 15's sync with the
latest `origin/main-5.0` (a merge, decision 3y) comes before any TDE work or TDE lab test.

## 2026-10-16 — Stage 14's code follow-ups of A57 and A58 (3br, 3bs)

The comments of the inbound pre-4.0 handshake now say that DSE 6.9.26 completes its flagged first handshake message (and
a plain one at 12) on the same socket (A34, A35, A58) while DSE 6.8.65 reconnects at 11; comments only. The two debug
lines of the abandoned socket's case still say "expected from a DSE 6 node, which gives up … and reconnects at 11 on a
new one", a code follow-up (log text) left open. The node report's `INTERNODE_TLS` no longer calls internode TLS
validated in one data center only (the stage 14 branch, which does not have stage 12b's code round, said "not validated
in the lab in this version"): it says that internode TLS between DSE and HCD 2.0 "is validated on DSE 6.9.26 with all,
rack and dc, in one data center and between two, and on DSE 6.8.65 with all in one data center only", and points to the
runbook's header (its Validated and Not validated rows) and section 0 for the details and what is not validated; its
step reads `Section 3b, step 3 (internode TLS): …`. The aggregate gains `MIXED_STORAGE_PORTS`, blocking (3br: the owner
kept it blocking, where A57 follow-up 9 had rated the item LOW), when the DSE nodes' `storage_port` values differ: a
missing key counts as 7000, a value is read as a typed YAML loader reads a port (`07000`, quoted or not, is octal, 3584;
a non-integer is shown as written; DSE's loader is assumed to read it so, not verified), and the remedy asks for the
same `storage_port` in every DSE node's `cassandra.yaml`, with DSE's JVM options checked for `-Dcassandra.storage_port`,
because DSE's pre-4.0 messages carry addresses without a port and HCD 2.0 gives each one its own `storage_port`. A
report with a null `upgrade_path` is not compared, and a report whose `cassandra.yaml` the tool could not read is
compared on neither port nor TLS (before, it counted as `internode_encryption: none` in the aggregate's
`INTERNODE_TLS`). Three commits, fork PR #56 (branch `dse-to-cc5-s14-followups` from `dse-to-cc5-s14-multidc` at
`a6272758ebc`: `5bc6377a852`, `9e33c91411c`, `464fa04ba51`), three review rounds with every finding fixed, merged into
`dse-to-cc5-s14-multidc` (`4c9234b27e3`) and into `dse-to-cc5-integration` (`310c0ae041c`, stage 12b's `INTERNODE_TLS`
structure kept with the new sentence). Tests on JDK 17, the branch then the integration merge: `ClusterAggregateTest`
26/26 and 27/27, `DsePreflightTest` 77/77 and 80/80, `DsePreflightToolTest` 2/2, `PaxosRollbackTest` 23/23,
`DseHandshakeTest` 40/40, `DseDialectVersionsTest` 14/14; checkstyle and checkstyle-test pass.
`DseHandshakeTest.knownDsePeerIsFirstSentThePre40MessageNeverTheProbe` failed once ("expected:<1L> but was:<0L>") in an
intermediate run on a comments-only commit and passed in every other run: intermittent. Runbook corrections 3bs (owner:
"yes", to the corrections as proposed): section 3b step 3's `storage_port` rule no longer rests on DSE dialling every
peer on its own `storage_port`, which is wrong with TLS (with TLS DSE 6.9.26's code dials `ssl_storage_port` towards
peers below 6.9.7, A45 Q45.2, A53 Q53.2, and DSE 6.8.65's towards every peer it encrypts to, A45 Q45.1), but on the
upgraded node giving every portless address of a pre-4.0 message its own `storage_port`; section 0 no longer says which
port each product dials, only that a node that dials a peer's `ssl_storage_port` dials the port number its own
`ssl_storage_port` sets; section 1 names a later build's `INTERNODE_TLS` text; appendices A.11 and B list
`MIXED_STORAGE_PORTS`, with a check by hand for the required build, which does not have it. For the owner to confirm:
what was written beyond the four corrections (that check by hand, A.11's note on `INTERNODE_TLS`, section 0's wording,
"with or without internode TLS" in section 3b step 3), and whether the build requirement, which says that every text the
runbook quotes comes from the required build, should state the exception or be raised. Open (`collect/REVIEW-ROUND3.md`,
A58 follow-ups 9 to 13): the debug log text; the remedy text of the aggregate's `INTERNODE_TLS` ("HCD 2.0 uses its own
ssl_storage_port for every DSE node, and DSE does the same", its first half wrong for DSE 6.9.7 and later, which HCD 2.0
dials on `storage_port`, its second true towards the upgraded nodes only); the intermittent test; A53's list of the
writers of DSE's versions map, which leaves out the gossip writer that A45, A19 and A48 name, and on which the runbook's
T2 explanation rests; the collector questions (does DSE honour `-Dcassandra.storage_port`, not verified; DSE's reading
of an octal port). Next: stage 14b (the runbook split), then stage 15.

## 2026-10-19 — Stage 14's second code round; DSE on a development machine (L01); Q59; decisions 3bt to 3bw

Stage 14's second code round is done: fork PR #57 (branch `dse-to-cc5-s14-followups2`, commit `6f64f34cb5e`), merged
into `dse-to-cc5-s14-multidc` as `b21129662f0` and into `dse-to-cc5-integration` as `ae9f3927593`, after nine review
rounds, the last one clean. A58 follow-up 11: the aggregate's `INTERNODE_TLS` remedy now says that, for the connections
they encrypt, HCD 2.0 dials its own `ssl_storage_port` on every DSE node below 6.9.7, and on one of unknown version when
`legacy_ssl_storage_port_enabled` is on, and that DSE dials its own on the upgraded nodes (inferred from DSE's code,
read for 6.8.65 and 6.9.26 only): DSE 6.8 and 6.9 before 6.9.7 always, DSE 6.9.7+ once it has stored a messaging version
below DSE 6.9.7's for them (12 from gossip, 11 from a handshake); the comment of `InboundSockets.addBindings` and the
javadoc of `DseTlsPorts` were corrected likewise. Follow-up 9: the two debug lines for a socket DSE gave up name DSE
6.8.65. Follow-up 10, its javadoc part: `ClusterAggregate.portNumber` says "HCD 2.0's (DSE's assumed, not verified)".
Follow-up 12: the recorded `DseHandshakeTest` failure came from a race of the test, not from a product bug (the counter
read before the event loop completed the connection, reproduced every time with an injected 200 ms delay); a second
race, found while reproducing it, failed `onlyOneConnectionTypeProbesADseNode` 3 times in 30 runs of the class with a
`TimeoutException` from `OutboundConnection.close` (a fake DSE node that closed an established socket); both fixed, with
no failure since (30 runs of the class after the fix and 20 after each round of review fixes, more than 100 in all).
Tests on JDK 17, the branch then the merge: `ClusterAggregateTest` 26/26 and 27/27, `DsePreflightTest` 77/77 and 80/80,
`DsePreflightToolTest` 2/2 and 2/2, `DseTlsPortsTest` 8/8 and 8/8, `DseHandshakeTest` 40/40 and 40/40; checkstyle and
checkstyle-test pass. Left as they are, new follow-ups in `collect/REVIEW-ROUND3.md` (A58 15 to 17): the INFO line of
`InboundSockets.addBindings`, which overstates DSE 6.9.7+; "dials each one on the port its release listens on", which
holds only when the peer's release is known (the owner's call); "read for 6.8.65 and 6.9.26 only", which also covers DSE
6.9.0 to 6.9.6, whose port code was not read.

The owner confirmed the text written beyond decision 3bs ("4 approved", answering the point that asked for that
confirmation; 3bt) and asked for the build requirement to be raised instead of stating an exception for the later
build's texts ("raise it", 3bu). The docs review of the day listed five runbook changes (R1 to R5 in
`collect/REVIEW-ROUND3.md`), which the owner approved ("yes, approved all of them", 3bw), and `RUNBOOK.md` now has them:
appendix A.11 says that DSE's reading of a port is verified on DSE 6.9.26 and DSE 6.8.65 (L01); the check of DSE's JVM
options for `-Dcassandra.storage_port` is required, in A.11 and appendix B; A.11's check by hand also reads the port DSE
listens on (`Starting Messaging Service on <address>:<port>`) and is kept only for what the tool cannot see; the build
requirement is the whole work as of 2026-10-19, after stage 14's second code round, in the header, section 1 and the
credits that name it (A58's build met it as of 2026-10-15); and the header's "Not validated" row, which the owner had
asked to be expanded ("please expand"), lists the preflight aggregate's blocking `MIXED_STORAGE_PORTS`. Still open: the
line in section 1 item 0 (3bs). From the review of the runbook text: A.11's check of the port DSE listens on reads the
line of the last start, from the rotated archives in order if needed, and, when a start wrote two lines (DSE 6.9.26 with
its legacy TLS port on, A52's captures of `system.log`), the one whose port is not `ssl_storage_port`, and (1) alone
when internode TLS is on and every line gives `ssl_storage_port`; DSE 6.8 with `internode_encryption: all` listens on
`ssl_storage_port` only (A45), so there the JVM options check is the only one (written beyond R4's words, for the owner
to confirm); the tool's own `MIXED_STORAGE_PORTS` remedy still calls the JVM options check a precaution (A58 follow-up
19); a "Not validated" entry for A.11's check by hand is proposed to the owner (R6).

Decision 3bv (owner: "(…) from this time onwards you can run DSE 6.9 yourself and get the answers you want. We will ask
Bob only to inspect the BDP codebase. I want to go at full speed now."): runtime questions on DSE 6.9 are answered on a
development machine of the owner's team, DSE 6.9.26 (`DSE version: 6.9.26` in its log), and the collector reads DSE's
code only. We also ran DSE 6.8.65 (`DSE version: 6.8.65`) on the same machine. The first runs,
`collect/local/L01-dse-storage-port.md`, the same on both releases: a node listens on `-Dcassandra.storage_port` over
`storage_port` of `cassandra.yaml`, its `Node configuration:` line printing the file's value, while `Starting Messaging
Service on <x>:<port>` (INFO) and `Fetching property -Dcassandra.storage_port=<x> default=<x>` (DEBUG) show the port in
use; with no internode TLS a node dials its seed on its own `storage_port` (7020 when it set 7020), so a node whose port
differs cannot join (`Unable to gossip with any peers`), and two nodes with the same option join; `07000` is read as
3584 and `0x1B62` as 7010, quoted or not, as `MIXED_STORAGE_PORTS` assumes. That answers A58 follow-up 10's runtime part
(its DSE-source part is Q59.2 and Q59.3), and the javadoc of `ClusterAggregate.portNumber` can now say so (A58 follow-up
14); whether the tool should read DSE's JVM options is follow-up 18. Q59 asks the collector for DSE's code behind these
results and for what a run cannot show (start scripts, where DSE publishes its port, its YAML library), for A53
follow-up 3, and for A58 follow-up 13 (the writers of DSE's versions map). Next: stage 14b (the runbook split), then
stage 15.

## 2026-10-19 — A.11's check by hand run on a development machine (L02); decisions 3bx to 3cb

The owner answered the open points of the day. A.11's check by hand as written beyond R4's words (the rotated
`system.log.<n>.zip` archives, the line whose port is not `ssl_storage_port`, the JVM options alone on DSE 6.8 under
`all`): "yes confirmed" (3bx); `RUNBOOK.md`'s Version and Status rows now say it was confirmed by the upgrade owner on
2026-10-19. R6, a "Not validated" entry for that check: "try it" (3by). So it ran the same day on a development machine,
`collect/local/L02-a11-check-by-hand.md`: one node on DSE 6.9.26 and on DSE 6.8.65, JDK 11, started as the user who runs
DSE (not root, not a systemd install), with a keystore and a truststore made with `keytool`. Check (1) printed
`cassandra.storage_port=7010` when the option was given and nothing otherwise; check (2) gave one `Starting Messaging
Service on` line without internode TLS and on DSE 6.9.26 under `all` with its legacy TLS port off, and two,
`ssl_storage_port`'s then `storage_port`'s, on DSE 6.9.26 with the legacy TLS port on (`all`, `dc`, `rack`) and on DSE
6.8.65 under `dc` and `rack`, which A.11 called not verified; DSE 6.8.65 under `all` listened on `ssl_storage_port` only
and wrote its line only, even with `-Dcassandra.storage_port=7010`, which only check (1) saw (A45's reading, now seen at
runtime). With the system log's `maxFileSize` lowered to 40KB, two starts: `system.log` had no such line,
`system.log.1.zip` the latest start's, `system.log.2.zip` the first's. DSE 6.9.26's line says `encryption: enabled
(jdk)` even without internode TLS, so its field is not a sign of internode TLS; the runbook does not ask operators to
read it. `RUNBOOK.md` appendix A.11 now credits L02 for checks (1) and (2) (check (1) as the user who runs DSE, not as
root), the archives (DSE 6.9.26) and DSE 6.8 under `all`, and states the two lines of DSE 6.8 under `dc` or `rack`
(asked for by the owner, "try it", and approved by the upgrade owner the same day: 3by); no "Not validated" entry; R6 is
closed. Not covered: a root or systemd installation, a cluster of several nodes, a start that writes two lines with a
`-Dcassandra.storage_port`, DSE 6.9.0 to 6.9.6.

The lab's role, decision 3bv's proposals: "run locally everything that does not require inspecting DSE code; if
something is easier to answer from code, ask the collector (source only); choose the fast path" (3bz). The collector's
lab keeps only what the owner's team's machines cannot do: several hosts, the ansible upgrade, packet captures; stage
15's TDE collection and lab, (b) and (f), run locally. The two settings, `internode_compatibility_mode: DSE_6` with
`storage_compatibility_mode: HCD_1`, stay rather than a new `StorageCompatibilityMode` value: "let's keep two settings"
(3ca, the rationale in `plan/compat-mode-design.md` §1, whose header now says it is the current design for §1 and §2, in
force, its Q01–Q05 answered in round 1 and its §3 superseded by `RUNBOOK.md`). Stage 15 (a), decision 3cb: the owner
reports bugs in the latest `TrieMemtable`, and HCD 2.0's docker images and tarball pin `TrieMemtableStage2`, so the
merge of the latest `origin/main-5.0` sets `memtable: configurations: default: inherits: trie_stage2` in
`conf/cassandra.yaml`, where `origin/main-5.0` and this tree inherit `skiplist`; `conf/cassandra.yaml` is not changed
before that merge. The change applies with `NONE` too: the M1 re-run after the sync is the first lab run with it, with
an in-JVM `DSE_6` run added. Still open: A58 follow-up 18 (whether the tool reads DSE's JVM options), unchanged. Next:
stage 14b (the runbook split), then stage 15.

## 2026-10-19 — Stage 15 (a): the sync with origin/main-5.0 and the default memtable pinned (3cb)

The owner, earlier in the day: "There are some bugs in the latest TrieMemtable implementation so you have to pin it to
TrieMemTableStage2 (this is already done in HCD 2.0 docker images and tarball, but we cannot have them here. you can
simply update the default cassandra.yaml with the pin.)"; then, approving the merge with the pin, which went ahead of
stage 14b: "yes, let's do the merge and pin trie_stage2 in the default cassandra.yaml" (decision 3cb now quotes both).

Fork PR #60 (branch `dse-to-cc5-sync-main-5.0` from `dse-to-cc5-s14-multidc`), merged into `dse-to-cc5-s14-multidc` as
`404f4949ffa` and into `dse-to-cc5-integration` as `6dfc4718991`, after five review rounds, the last one clean but for
two message-wrap nits, fixed. The merge `bf6201f3f26` brings `origin/main-5.0` up to "CNDB-18499: Fix
AbstractCommitLogSegmentManager interrupting discardAvailableSegment (#2683)", its tip as fetched that day: 27 commits,
among them HCD-621 (GossipShutdown), HCD-623 (index status to HCD 1.2), HCD-622, CNDB-19706/HCD-617 (scrub of pre-5.0
sstables); the TDE work of DSP-25176, HCD-601, HCD-612 and HCD-619; HCD-534/HCD-584 (memtable pool);
CNDB-18719/CNDB-18840 (repair abort session); CNDB-18110 (compression params selection); and lz4-java 1.11.4 (HCD-613);
KMIP is not on `origin/main-5.0` yet (decision 3x). Two conflicts: `EndpointState.filterOutgoingStates` keeps the
`DSE_6` gossip translation below 4.0 and adds HCD-623's legacy index status for peers at 4.0 or later but below
`VERSION_DS_20`, and below 4.0 for a peer not identified as DSE (HCD 1.2 at the dialect, which reads INDEX_STATUS at
ordinal 20 as this software does); `SchemaKeyspace.createTableParamsFromRow` takes the keyspace and table arguments of
`origin/main-5.0` (`CompressionParams.fromStoredMap`) and stays public for the preflight, whose `SchemaInspector` now
parses compression options as leniently as the schema load (a stored non-finite `min_compress_ratio` is not flagged). On
top: `f514b9219ef`, `memtable: configurations: default: inherits: trie_stage2` in `conf/cassandra.yaml` with a comment,
guarded by `DefaultMemtableConfigurationTest`, and the in-JVM `DSE_6` run of decision 3cb,
`MixedModeReadWriteTest.readsAndWritesAcrossVersionsWithTrieMemtableStage2`, which gives the upgraded nodes the memtable
section of `conf/cassandra.yaml` and checks that all 11 tables created on HCD 1.2 have a `TrieMemtableStage2` memtable
(the in-JVM default is `TrieMemtable`); `cc1b5756e77`, `DseCommitLogReplayTest` creating its fixture schema with DDL
allowed, its seven `DSE_6` cases, written at stage 10 without stage 9's freeze, having failed on the integration line
from the merges of 2026-09-26 (those added on 2026-09-28 from when they reached it); `715bca21f59`, found in review: in
`DSE_6` the node, and a tool reading a `DSE_6` yaml, refuse a custom `-Dcassandra.sstable.compression.selector.class`
(CNDB-18110) and `flush_compression` `adaptive` or `none`, with which flushes write some tables with
`AdaptiveCompressor` (tables whose compressor is not a fast one) or `NoopCompressor` (compressed, unencrypted tables),
compressors DSE 6 is not known to read (both gaps predate the merge; stage 14's builds also accepted
`-Dcassandra.default_sstable_compression=adaptive`, default `fast`, which when set made `AdaptiveCompressor` the default
of new tables and flushes; the merge removed that property). `conf/cassandra_latest.yaml` keeps `inherits: trie`;
`test/conf` is unchanged.

Tests on JDK 17: 92 unit classes after the merge (the DSE work's, the `gms` package and the overlapping
`origin/main-5.0` ones; 1037 tests), then the `schema`, `config` and `tools.dsepreflight` packages, the 27 DSE in-JVM
classes, `GossipTest`, `MessageForwardingTest` and `NativeMixedVersionTest`: green, but for `DseCommitLogReplayTest`
before its fix, two classes that met a port held by another process (green on a re-run) and `Dse6RollbackArtefactsTest`,
which fails intermittently on `dse-to-cc5-sync-main-5.0` (2 runs in 4) and on `dse-to-cc5-s14-multidc` alone (3 in 5):
the in-JVM stop leaves a compaction transaction log of `system_schema.tables` with the compaction's inputs, deleted by
tidiers on the scheduled executors, which `StorageService.drain` also shuts down at once (a stage 15 follow-up: can a
drain and stop leave such a log, and what does DSE 6 do with it). The in-JVM upgrade tests of the resolved code need an
upstream 4.1 dtest jar this machine does not have. On the integration merge: `DsePreflightTest` (81),
`ClusterAggregateTest` (27), `DsePreflightToolTest` (2), `PaxosRollbackTest` (23), `InternodeCompatibilityModeTest`
(21), `InternodeCompatibilityModeToolTest` (1), `DseCommitLogReplayTest` (16), `DseGossipTest` (16),
`EndpointStateIndexStatusTest` (10), `DseHandshakeTest` (40), `DefaultMemtableConfigurationTest` (1),
`SchemaKeyspaceTest` (11), `Dse6StartupChecksTest` (31), and the in-JVM `Dse6ModeSmokeTest` (2) and
`MixedModeReadWriteTest` (2), green. Left of stage 15 (a): the M1 re-run on 6.8.65 with the synced build, the first lab
run with `TrieMemtableStage2`; the runbook's build requirement and "Build required" row re-dated to it, and the two new
refusal texts added to the runbook (proposed to the owner as R7 and R8 in `collect/REVIEW-ROUND3.md`); the wording of
the comment above the pin ("because the latest TrieMemtable has known bugs"), which follows the owner's words and for
which the review suggested a neutral one (a question for the owner); whether `conf/cassandra_latest.yaml` is pinned too
(a question for the owner); the `Dse6RollbackArtefactsTest` follow-up; the four in-JVM upgrade tests, to run where an
upstream 4.1 dtest jar exists or to be accepted unrun by the owner. Two exceptions to the plan's rule that no stage
merges with failing tests are recorded in stage 15 (a), with a proposed corrective step. Next: stage 14b, then the rest
of stage 15.

## 2026-10-20 — Stage 15 (a): the owner's answers; runbook R7 and R8 made (3cc to 3ch)

The owner answered "Yes" to the six questions put after stage 15 (a). The two `DSE_6` refusals added at its review, a
custom `-Dcassandra.sstable.compression.selector.class` and `flush_compression` `adaptive` or `none`, stay (3cc). R7
(3cd): `RUNBOOK.md`'s "Build required" row and section 1's "Build requirement" now name the whole work as of 2026-10-19,
after its sync with the `main-5.0` code line, its last code changes dating from 2026-10-19: the sync (the header row
names its cut-off, CNDB-18499), the memtable pin and the two refusals; the credits say that no lab round has run the
synced build and that the M1 re-run on DSE 6.8.65 is to be the first; section 3b gets no memtable step, as the operator
starts from HCD 2.0's shipped `conf/cassandra.yaml`. R8 (3ce): appendix A.1 quotes the two refusal texts as
`DatabaseDescriptor` prints them, each with its remedy, and section 3b step 3 says that `flush_compression` must stay
unset, `fast` or `table`. The runbook's Version and Status rows record both, approved by the upgrade owner on
2026-10-20; no SHA or PR number. `conf/cassandra_latest.yaml`, which keeps `inherits: trie`, is to be pinned to
`trie_stage2` too (3cf), and an upstream Cassandra 4.1 dtest jar is to be built locally, so that
`MixedModeIndexV40Test`, `IndexUnknownIgnoreTest`, `MixedModeMessageForwardTest` and `Pre40MessageFilterTest` run here
(3cg): both in the next code round. A new rule in `plan/stages.md` §1, next to "no stage merges with failing tests":
every merge into `dse-to-cc5-integration` runs all the DSE unit test classes and all the DSE in-JVM test classes, and is
pushed only when they are green, or when every failure is explained and recorded (3ch); the proposal's second part, the
rollback test's follow-up settled before the next code merge, is not in the rule, and that follow-up is in the next code
round. `collect/REVIEW-ROUND3.md` closes R7, R8 and the owner's questions of stage 15 (a). Still open: the wording of
the comment above the pin in `conf/cassandra.yaml` (a question for the owner, the seventh, not answered); appendix A's
preamble and A.1's heading do not name stage 15 (a), left for stage 14b's split; and whether the runbook's "Not
validated" row should also list the synced build, beyond R7 as approved (a question for the owner).

The same day the owner asked to wait for the performance tests running on this work's development machine to end before
running builds, tests or local DSE nodes: this entry is documentation only. Next, in order: the code round (the pin of
`conf/cassandra_latest.yaml`, the 4.1 dtest jar and the four in-JVM upgrade tests, the `Dse6RollbackArtefactsTest`
follow-up, A58 follow-ups 14, 15 and 19), then the M1 re-run on DSE 6.8.65 with the synced build, locally, then stage
14b (the runbook split), then stage 15's TDE work.

## 2026-10-20 — A59 reviewed; runbook R-a to R-d made; stage 14b's plan approved; TDE parked (3ci to 3cl)

The collector's source answer A59 (DSE 6.9.26 at `0c77b67`, DSE 6.8.65 by its tag) was reviewed: it holds up, and
nothing in it contradicts the local runs on DSE 6.9.26 and DSE 6.8.65. Eleven fixes went back to the collector, two of
them corrections to Q59.5's reading of the A52 logs; once "A59: review fixes", pushed later that day, is checked, A59
closes A53 follow-up 3 and A58 follow-ups 13 and 10's DSE-source part. Its addendum on DSE 6.9.0 to 6.9.6
(`e5ae9cd6673`) closes A58 follow-up 17: those releases dial `ssl_storage_port` on every encrypted connection, as
DSE 6.8.65 does, and DSE 6.9.7 is the first with the version-based dial port. `collect/REVIEW-ROUND3.md` has the A59
entry.

The owner approved the runbook changes the review proposed ("approved all the runbook changes", 3ci). In `RUNBOOK.md`:
R-a, section 6's cause of the rolled-back node seen `DN` with internode TLS: at the node's generation change DSE stores
the version the node gossiped before, HCD 2.0's 12, over the one an earlier connection from the node gave, and ignores
its new version while its state is the dead one, so a connection from the node that came first does not keep DSE on
`storage_port` (as both A52 rollbacks showed); R-b, that cause read in DSE 6.9.26's code rather than inferred; R-c,
section 4's T2 explanation limited to a node past its dead state, T2's steps unchanged; R-d, T2's echo reset about two
minutes after the first failure only with the defaults (`request_timeout_in_ms` and `echo_attempts_before_reset`), a
much larger timeout costing one restart more. The Version and Status rows record them; no SHA or PR number. R-e,
`-Dcassandra.ssl_storage_port` in appendix A.11's check (1) and the preflight's remedy texts, lands with stage 15 (a)'s
code round.

The owner approved stage 14b's plan ("all recommended", 3cj): a short `RUNBOOK.md`, "version 2.0", with the same section
numbers and labels, and `RUNBOOK-REFERENCE.md`, today's text word for word with anchors, a reflowed header and an
Appendix R that says where each step went; a read-only check script, `docs/dse-to-cc5/tools/check-runbook-split.sh`;
`OVERVIEW.md` for the owner's colleagues; eight commits with three picky reviews (`plan/stages.md`, stage 14b). The
owner parked TDE, stage 15 (b) to (f) ("let's park TDE for now, I want to start on preparing the simplified Runbook and
docs for my colleagues", 3ck), and allowed parallel lanes until they say otherwise (3cl): the rule of one task at a time
is suspended meanwhile, each lane in its own worktree and on its own files, each patch still reviewed before it is
pushed. This entry is documentation only. Next: stage 15 (a)'s code round, with R-e, once the performance tests have
ended, then its M1 re-run on DSE 6.8.65; stage 14b's lanes in parallel; the docs round that checks "A59: review fixes",
which the collector pushed the same day, and folds it in; TDE parked (3ck). Still open: whether the short runbook's
"Build required" row may keep its date (a question for the owner).

## 2026-10-20 — Stage 15 (a): the code round (3cf, 3cg, the rollback test, A58 14, 15, 17 and 19; R-e; L03; 3cm, 3cn)

The round's brief lifted the owner's wait for the performance tests on the development machine (2026-10-20), with a
check before each long test batch that none had started again; none had. Fork PR #61, branch `dse-to-cc5-s15-followups`
from `dse-to-cc5-s14-multidc`, merged into `dse-to-cc5-s14-multidc` (`30f154e4882`), then fork PRs #62 (`be784a4ba4f`)
and #63 (`1c16eebd227`) on the same branch, all into `dse-to-cc5-integration` (`ced86e1222a`); eight commits, 14 review
rounds (8 on #61, 2 on #62, 4 on #63), the last one ready but for one javadoc claim (A47's scan), fixed. `c49cf47945b`:
the comment above the memtable pin of `conf/cassandra.yaml` now reads "The default memtable is pinned to
TrieMemtableStage2, as HCD 2.0's packages are (its docker images and tarball)", the wording the owner accepted ("okay",
decision 3cm). `98dbf2f0ef5`: `conf/cassandra_latest.yaml` pinned to `trie_stage2` the same way (3cf), checked with
`conf/cassandra.yaml` by `DefaultMemtableConfigurationTest`. `0cb78ffa490`: A58 follow-ups 14 (the `portNumber` javadoc
verified by L01), 15 (the INFO line of the extra TLS listener tells DSE 6.8 and 6.9 before 6.9.7 from DSE 6.9.7+) and 19
(`MIXED_STORAGE_PORTS`'s check of DSE's JVM options "required", pointing to appendix A.11). `1a43e4e7cc6` (fork PR #62):
the collector's A59, read in DSE's source and received after #61's merge, cited in the javadocs of
`ClusterAggregate.portNumber` (Q59.3) and `DseTlsPorts` (Q59.2, Q59.4); A59 Q59.2 also confirms the INFO line's new
text. `bd9d2bb1ead` (fork PR #63): the code part of the runbook change R-e, approved by the owner the same day: DSE
honours `-Dcassandra.ssl_storage_port` over the file (A59 Q59.2), so the preflight's node and aggregate `INTERNODE_TLS`
remedies and the `MIXED_STORAGE_PORTS` remedy ask to check DSE's JVM options for it too. `2c3cbc0734b` (fork PR #63):
A58 follow-up 17 closed by A59's addendum on DSE 6.9.0 to 6.9.6.

The four in-JVM upgrade tests (3cg) ran green, on JDK 11 with upstream Cassandra 4.0.21 and 4.1.12 dtest jars built
locally (upstream 4.0 and 4.1 do not run on JDK 17, and HCD 1.2's jar cannot stand in for upstream 4.0): no regression
of the sync's conflict resolution; the recipe is in stage 15 (a).

`Dse6RollbackArtefactsTest` (`c079d5560b1`): its intermittent failures came from the in-JVM stop, which cleared the
lookup of `SSTableReader.GlobalTidy` while the tidies of a compaction started by the stop's own flush were deleting its
inputs, and this tree's `GlobalTidy.tidy` deletes nothing for a descriptor no longer in that lookup; the harness now
clears it after the queued deletions, once the stages are down; green in every 12-run series after each fix. The
question it raised, what DSE 6 does with a transaction log this software leaves (a drain drops the queued tidies, a
crash leaves its logs), was run locally on DSE 6.9.26 and 6.8.65, on JDK 11, and DSE 6.8.65 on JDK 8 for the stats file
(L03, `collect/local/L03-dse-transaction-logs.md`; decision 3bz): DSE ignored the log as this software named it in
`DSE_6` (`bti-bb_txn_compaction_<id>.log`) and loaded the compaction's input next to its output; completed it with the
4.0-line name (`bb_txn_…`); and refused to start on 13 of this software's 34 operation types in that name ("Invalid
fileName for operation type: <type>") and on a remove record leaving out a stats file written after the other files
("Unexpected files detected …", "Cannot remove temporary or obsoleted files …"). So, in `DSE_6` and for a tool reading a
`DSE_6` yaml (`DatabaseDescriptor.isDse6SSTableOutput()`, an exception to the plan's single gate, recorded in §1), this
software names its logs `<version>_txn_<type>_<id>.log`, with `compaction` for a type DSE refuses, and writes its remove
records with the stats file's time (`86abd26f366`); DSE completed such a log in L03; with `NONE` nothing changes. The
trade-off, stated in the commit: a stats file written again after a record (a level or `repairedAt` change racing with a
shutdown, CASSANDRA-18119) makes DSE refuse the log whatever is written, and this software too after the flag drop;
started again in `DSE_6` it completes the log. This change goes beyond the follow-up's two planned outcomes; it was made
under the round's brief, for the owner to confirm. The owner also answered that the runbook's "Not validated" row does
not list the synced build ("no need to add it", decision 3cn).

The 3ch gate, on the branch, JDK 17: 152 unit classes, 1466 tests, green but `ConnectionTest` and
`ProxyHandlerConnectionsTest`, both killed by the batch's 480 s class timeout (each counted as one test in error), which
they exceed even alone (561 s and 707.6 s, green, with a 30-minute timeout), a condition of this tree's
`org.apache.cassandra.net` suites older than this work, not tracked in these documents before; 26 DSE in-JVM classes, 47
tests, green (2 skipped by an `Assume`, by design); `Dse6InternodeTlsPortTest`, `MessageForwardingTest`, `GossipTest`
and `NativeMixedVersionTest`, 10 tests, green; the 4 upgrade tests on JDK 11 against the upstream 4.0.21 and 4.1.12
jars, 7 tests over 12 upgrade paths (each test from 4.0.21 and from 4.1.12, but for two of `IndexUnknownIgnoreTest`'s,
which expect the first upgrade to fail and stop there), green; `Dse6RollbackArtefactsTest` green 12 times in a row. The
same gate on the merge into `dse-to-cc5-integration`, before its push: the same results, with 1474 unit tests (4 more
from the integration line's own preflight tests of its per-release `INTERNODE_TLS` check: `DsePreflightTest` 81 tests
instead of 78, `ClusterAggregateTest` 27 instead of 26; and 4 more as `ProxyHandlerConnectionsTest` ran its 5 tests
instead of counting as one), but for the same two classes: `ConnectionTest` killed by the class timeout (one test in
error), `ProxyHandlerConnectionsTest` failing one of its 5 tests after 368 s on port 7012, still held by the killed
fork; both green alone (567 s and 708.0 s). Exceptions to "no stage merges with failing tests": none of this work's
(`ConnectionTest` and `ProxyHandlerConnectionsTest` cannot finish within the class timeout, and pass alone).

Runbook changes proposed to the owner, not made: R9 (the two quotes of the INFO line) and R10 (the build requirement
after this round, the transaction logs in section 4's rollback, DSE's and HCD 2.0's refusal of a log whose stats file
was written again, the offline tools with the `DSE_6` yaml, the WARN after the flag drop, a recent JDK 8 build or JDK 11
for DSE 6.8 at a rollback), in `collect/REVIEW-ROUND3.md`.

Left of stage 15 (a): the M1 re-run on DSE 6.8.65 with the synced build, locally; the owner's confirmation of the
transaction log change and of R9 and R10; L03's "Not covered"; R-e's docs part in `RUNBOOK.md` (appendix A.11's check
(1) must look for `-Dcassandra.ssl_storage_port` too, as the remedies now say, and the runbook's quotes of the new
remedy texts follow them). Next: that M1 re-run, with stage 14b's lanes in parallel; TDE parked (3ck).

## 2026-10-20 — Runbook R-e's docs part (3ci), the base of stage 14b's split

R-e's docs part, approved with R-a to R-d (decision 3ci), made in `RUNBOOK.md` after stage 15 (a)'s code round, whose
preflight texts it quotes. Appendix A.11's check by hand (1) now greps for `-Dcassandra.ssl_storage_port` too
(`cassandra\.(ssl_)?storage_port=`): each value must equal the `storage_port`, or, with internode encryption, the
`ssl_storage_port` of the node's `cassandra.yaml`, the same on every DSE node (DSE honours both options over the file,
A59 Q59.2); check (2) treats a line with neither of the file's ports as an override. The quotes of the preflight's node
and aggregate `INTERNODE_TLS` and `MIXED_STORAGE_PORTS` remedies in section 1 and appendices A.11 and B follow the code
of `dse-to-cc5-integration`, marked as texts of a build newer than the build requirement, which is unchanged; the
header's Version, Status and "Not validated" rows say so. R9 and R10 stay proposed. One picky review (18 findings, all
fixed: the ledgers updated in the same commit, the scope of the `ssl_storage_port` check, the attributions and test
status of the new texts). This `RUNBOOK.md` is the base of stage 14b's split (`RUNBOOK-REFERENCE.md` copies it).

## 2026-10-20 — Stage 14b: the runbook split (version 2.0 and RUNBOOK-REFERENCE.md), awaiting approval

Stage 14b, the runbook split approved by the owner on 2026-10-20 (decision 3cj), done on `dse-to-cc5` in its own
worktree, on top of R-e's docs part (`3a547110f81`, the base of the split). `RUNBOOK-REFERENCE.md` is the base
`RUNBOOK.md` word for word, with a banner, 102 anchors (the 100 it shares with `RUNBOOK.md`, from the plan's scheme and
the twelve additions the draft inventory proposed, and `history` and `r`), the header's Version and Status rows moved into "Header history", the heading note naming stage 15 (a) in
appendix A, and Appendix R, "Where each step went" (251 rows; the draft inventory, `plan/runbook-split-inventory.md`,
removed). `RUNBOOK.md` is version 2.0, "the same procedure as 1.2 plus R-a to R-e; not for production": a status block,
From, To, Build required (its date kept) and Scope, Validated as a matrix, Not validated as bullets with links; every
section, item, step and named heading the code cites; operator steps only, with no decision or answer ids, lab names or
build dates; the *(not validated)* markers at their steps; the way back after a failed drain as four sub-steps, shortened; a "Details" link per
section. Its numbered items and steps are bold-numbered paragraphs, as the base's Markdown lists showed the wrong
numbers (items 0 to 7 of section 1 rendered as 9 to 16, and 1b, 2b, 3b, 6b, 6c ran into the item before).

Commits: `917baa193e3`, `292594fb18e`, `bd83ae4e7b2` (the reference), `e049e760b72`, `783655e4db6`, `bb93ba1c6bd` (the
short runbook, Appendix R filled), `ed0d75acc3e` (`OVERVIEW.md` linked by anchor, `PREFLIGHT.md`'s citations checked,
both scanned by the check script), then this record with `README.md` (layout rows for `OVERVIEW.md`,
`RUNBOOK-REFERENCE.md`, `PREFLIGHT.md` and the check script) and `SECURITY.md`'s first line. The 14 rows the draft
marked "?": 12 kept in `RUNBOOK.md` (the TLS configuration as one rule, a rollback with TLS without DSE's legacy port,
the quick check of a tarball, the gap before the repair, the abandoned upgrade, a node that ran without the SAI pin, the
two read limits, why the Paxos rounds are completed, `X_11_PADDING`, A.11's remedy, and the Paxos rollback's `system`
that looks restored, whose in-order case review 2 put back while the out-of-order restore stays in the reference) and 2
reference only (the diagrams of one node and of the cluster over time).

Reviews: picky review 1 on commits 1 to 3 (18 findings: the banner's list of differences, the "?" convention, the rows
R-e changes, (g) made stricter with a check of Header history word for word, `--pre-split` on a ref without the
inventory), all fixed by regenerating the three commits; picky review 2, section by section in three parallel parts, 96
findings in all (lost conditions such as the "Not validated" items of DSE 6.8, the rack rule never exercised,
`removenode force`, the `--not-restored` case of the Paxos rollback, the padded `compatstatus` labels, the list
rendering), all fixed by regenerating commits 4 to 6; picky review 3 on commits 7 and 8 and on review 2's fixes, 23
findings (3 major: `README.md`'s stale status, the anchor count, the length breakdown for the owner; command spans
broken across lines; the order of work's steps and the way back's sub-steps now labelled "Step 0." and "Way back 1.";
check (c) also reading `OVERVIEW.md`'s and `PREFLIGHT.md`'s links), all fixed by regenerating commits 4 to 8.
`tools/check-runbook-split.sh` passes (a) to (d) and (g); (f) reports 1,330 lines against about 900. Open for the owner,
with the approval (a new decision): the build date in "Build required", the length, and the code's wording "Validated
and Not validated rows" (`plan/stages.md`, stage 14b).

## 2026-10-20 — Upstream Cassandra 4.0 and 4.1 out of scope (3co)

The owner: "I don't care about upstream Cassandra 4 and Cassanda 4.1. We care only about DSE and HCD 1.x (that is the
current origin/main branch)". Decision 3co withdraws 3cg: the upstream 4.0.21 and 4.1.12 dtest jars are no longer
built, and `MixedModeIndexV40Test`, `IndexUnknownIgnoreTest`, `MixedModeMessageForwardTest` and
`Pre40MessageFilterTest`, with every other upgrade test that needs such jars, leave this work's tests and the gate of
3ch; the unit tests of the packages stage 15 (a)'s merge touched keep checking its conflict resolution. The DSE in-JVM
tests keep the HCD 1.2 jar built from `origin/hcd-1.2.3` (the owner: "hcd-1.2.3 is fine, it is not much different than
'main'"). No code or build file uses the upstream 4.0.21 and 4.1.12 jars; the guard in `build.xml` and
`DseDialectTestBase` against an upstream 4.0 jar in `build/` stays. The two local clones of upstream Cassandra are
deleted (the owner: "you can delete"). Stage 15 (a) keeps the run and its recipe as a record.

## 2026-10-20 — The short runbook approved (3cp); A59's review fixes checked; the code areas recounted

The owner approved the short runbook, version 2.0: "is approved, great work !", then, correcting a typo in that
message, "yes it was a copy/paste typo, I meant I approved
https://github.com/eolivelli/cassandra/blob/dse-to-cc5/docs/dse-to-cc5/RUNBOOK.md". Decision 3cp: `RUNBOOK.md` as
published is the operator runbook, `RUNBOOK-REFERENCE.md` its reference, still not for production; approving it as
published settles the three points stage 14b left open: "Build required" keeps its date, the length (1,330 lines against
about 900) is accepted, and the code's wording "the runbook's header (its Validated and Not validated rows)" goes to the
next code round, with no runbook change. Only the status wording changed in `RUNBOOK.md` (its status block),
`RUNBOOK-REFERENCE.md` (the paragraph "The split" of Header history), `OVERVIEW.md` (section 6) and `README.md`, whose
status now lists 3ci, which approved R-a to R-e, among the decisions behind version 1.2's text;
`tools/check-runbook-split.sh` passes. Stage 14b is done.

A59's review fixes, "A59: review fixes" and "A59: review fixes 2", are checked: all eleven findings are fixed, and the
lab lines Q59.5 now cites match the captures; three nits, not sent back, are recorded in the A59 review. That closes A53
follow-up 3 and A58 follow-ups 10 and 13 (what is left of 10 is follow-up 18). The ledger corrections follow-up 13 asked
for are made as dated notes beside the old text in `collect/REVIEW-ROUND3.md`: the A53 review's verdict item 2 (the
gossip writer of DSE's versions map, `onChange` for a ring member not in a dead state and `onRestart` at a generation
change), §1's first, second and fourth bullets, "Still open" (answered: `onRestart` stored node 5's previous version,
12, and `markDead` closed the pool through `StorageService.onDead` and `MessagingService.convict`), the Errata's Q53.3
(wrong in its conclusion: the 12 nodes 1 and 3 stored at node 5's second HCD 2.0 start was replaced by the 11 of node
5's later handshakes; at the second rollback's generation change `onRestart` overwrote the entry with the 12 node 5 had
gossiped on HCD 2.0, from `dse(6)` on node 1 and from the 11 on nodes 2 and 3), Q53.4 and Q53.5 rows (the 11 s are the
echo's 10 s timeout plus the 1 s gossip interval), and the A48 review §3's clause on the full state, which holds only if
node 2's first state of node 3's new generation was not a dead one (for example `NORMAL`; not captured). The A44
review's "Inferred" paragraph and the A50 review §2, which A59 confirms in DSE 6.9.26's code (the A44 review with two
exceptions: `markDead` convicts nothing itself, and the version stays 12, not 11), have dated notes too.

`OVERVIEW.md` section 8 is recounted against `dse-to-cc5-integration` at `125c9a2d960`, from its merge base with
`origin/main-5.0`, `de679319333`: 625 files, +69,768/−829 (150 main files, +21,332/−539; 475 test files, +48,436/−290),
without the project documentation. `RUNBOOK.md` and `SECURITY.md`, which the code-only view carries, are not counted,
the table being one of code pull requests; which pull request carries them is open. The five files new to the diff go to
existing groups: the sstable transaction logs DSE 6 completes after a rollback (`DseTransactionLogs`, `LogFile`,
`LogRecord` and their test) to group 6, renamed "Data written by DSE, and logs DSE reads", and the comment of
`test/conf/latest_diff.yaml` to group 2. Four code items are queued for the next code round (`plan/stages.md`, stage 15
(a)): the `SSTABLES_ONLY` text's one `nodetool flush` command for two keyspaces (the A39 review's follow-up 7, never
made), the decision ids in six texts (seven lines) of `NodeInspector` and `SchemaInspector`, the `INTERNODE_TLS` wording
"Validated and Not validated rows", and the two `.gitignore` lines of the collector's working directory (with the two
blank lines before them), to leave out of the pull requests cut for HCD 2.0.

## 2026-10-20 — L04: stage 15 (a)'s M1 re-run on DSE 6.8.65 with the synced build

The M1 re-run that stage 15 (a) asked for after the sync ran on a development machine (decision 3bz), recorded in
`collect/local/L04-m1-rerun-6865.md`: three DSE 6.8.65 nodes on one host (one data center, three racks), the build of
`dse-to-cc5-integration` at `125c9a2d960` (the synced build plus the code round of 2026-10-20), and `RUNBOOK.md` 2.0
followed by hand as an operator would, with small scripts in place of the lab's playbooks, the lab's data set, a canary
and the M1 checks. M1 is reached, but for the packet capture and the byte comparison of the handshake messages, which
decision 3bz leaves to the collector's lab: node 3, upgraded in `DSE_6`, stayed `UN` on both products for 69 minutes,
and every node showed every node `UN` in all 54 samples of the soak monitor; the handshake at 11 with LZ4, the schema
freeze, the views, the counts at `ALL` through both products, paging and `GROUP BY` across coordinators, LWTs, SAI and
hints both ways are green, the default memtable `TrieMemtableStage2` in use. The rollback is green (the Paxos steps, the
restore, DSE's start, the counts, the repair on DSE). Beyond M1: a second node upgraded, with DSE's hints for an
upgraded node converted and delivered; both rolled back in turn; then the cluster moved to `internode_encryption: all`
and node 3 upgraded and rolled back again with TLS, a rollback with TLS on DSE 6.8 that the runbook lists as not
validated (a local run, not a lab round). 13 runbook items: steps found wrong, unclear or missing, and the header's
entries the run exercised. Four findings for the code and its base, none a blocker: the preflight's
`SSTABLE_WITHOUT_TOC` text (DSE 6.8.65 does not write the missing `TOC.txt`; the most likely cause of such sstables
right after the repair of section 1 item 6 is DSE's zero-copy streaming); the 10 s wait of
`StartupClusterConnectivityChecker` at every start of an upgraded node while two or more other nodes of its data center
run DSE (code of `origin/main-5.0`, HCD-241, not of this work: recorded only); the preflight's `MIXED_PHASE_MARKER`
note, which said "the cluster is in the mixed phase" after the last rollback too; and the cell count histogram of the
sstables written in `DSE_6`, 118 buckets (CASSANDRA-15164) where DSE writes 114, on which DSE 6.8.65's `nodetool
tablehistograms` and insights reporting failed after the rollbacks (`Index 115 out of bounds for length 115`). R9 is
borne out (since `RUNBOOK.md` 2.0, only `RUNBOOK-REFERENCE.md` still needs it); R10's checks held, but no drain met a
compaction in flight.

## 2026-10-21 — Stage 15 (a)'s next code round: the preflight texts and DSE's cell count histogram; R11 proposed

The queued items (1) to (3) of decision 3cp (the fourth, the `.gitignore` lines, is not a code change), and L04's
findings 1, 3 and 4 (fork PR #64, branch `dse-to-cc5-s15-m1fixes` from `dse-to-cc5-s14-multidc`, merged as
`1c2f88fcf1e`, then into `dse-to-cc5-integration` as `672ee826e0a`; eight review rounds on the branch and one on the
merge, every finding fixed but four: two answered for the owner to confirm (the cap of 20 sstable names per table, the
finding code `MIXED_PHASE_MARKER` kept), one put to the owner as R11 (10) (empty markers in way back 4), and the docs
drift, fixed in this docs round, whose own review added a third answer for the owner: plan §1's exception for the DSE
constants of the on-disk half, kept next to their code). `ab92bd28d35`, the preflight's texts: `SSTABLES_ONLY` gives the
runbook's two `nodetool flush` commands (the text part of the A39 review's follow-up 7, open since 2026-10-04); no text
holds a plan decision id any more (`DSE_RELEASE`, `TDE_COMMITLOG`, the three `TDE_TABLE` texts, `LONE_WRITE_GRANT`),
each citing the runbook instead, nor any other id of the plan, which the tests check in every run of the tool and in the
string literals of its sources; `INTERNODE_TLS` names the header's "Validated matrix" and "Not validated list" (on the
integration line in the merge, where the per-release check of stage 12b keeps the same text); `SSTABLE_WITHOUT_TOC` says
that HCD 2.0 writes the missing `TOC.txt` and DSE 6.8.65 does not (DSE 6.9 not checked), and its remedy names DSE's
zero-copy streaming and its log line when a `ba` or `bb` sstable, the versions whose format supports DSE's zero-copy
streaming, is among them; `MIXED_PHASE_MARKER` holds in the mixed phase and after the last rollback, paraphrasing what
the runbook says of the marker and saying that HCD 2.0 refuses a start with `NONE` while it exists. `933a0cb7252`: in
`DSE_6` (`DatabaseDescriptor.isDse6SSTableOutput()`, so the tools with a `DSE_6` yaml too) the cell count histogram of a
new sstable has DSE's 114 buckets, the offsets of six DSE-written sstables of the fixtures; with `NONE` nothing changes;
the partition size histogram already matched DSE's; plan §1's exception for the on-disk half now names it.

The 3ch gate, on the branch, JDK 17: 152 unit classes, 2167 tests, the list now recorded in
`plan/gate-3ch-unit-classes.txt` (every DSE unit class; the previous round's list, 152 classes and 1466 tests, was not
recorded, so the two cannot be compared class by class), run before the last review rounds, whose fixes touched only the
preflight's texts, its tests and javadocs (the eight test classes of the round's changes ran again on the final commits,
147 tests, green): green but `ConnectionTest` and `ProxyHandlerConnectionsTest`, killed by the 480 s class timeout as
before (green alone: 11 tests in 555 s, 5 in 708 s), and `VectorSiftSmallTest` (one `testCompaction` parameter at a
recall of 0.97 where it must exceed 0.975, a different parameter each run). The branch changes no behaviour of the code
that test runs (with `NONE`, `MetadataCollector` builds the 118-bucket histogram as before, and the other commit touches
only the preflight tool). The base `1c16eebd227`, this work's line before the round (the test was not run on
`origin/main-5.0`), failed the same way in one of four runs alone, the branch in two of three full runs and in both runs
alone, a higher rate in these few runs that was not investigated further. Also: the 26 DSE in-JVM classes, 47 tests,
green (2 skipped by an `Assume`, by design), and `Dse6InternodeTlsPortTest` green. On the merge into
`dse-to-cc5-integration`, before its push: 152 unit classes, 2171 tests (4 more from the integration line's own
preflight tests of its per-release `INTERNODE_TLS` check), green but `ConnectionTest` and `ProxyHandlerConnectionsTest`,
killed by the class timeout as before (green alone: 11 tests in 566 s, 5 in 708 s), and `VectorSiftSmallLegacyTest` (one
`testCompaction` case at a recall of 0.97, the same test family, no code it runs changed; green alone; not run on the
base); the 26 DSE in-JVM classes, 47 tests, green (2 skipped by an `Assume`, by design), and `Dse6InternodeTlsPortTest`
green. One review round on the merge: five findings, the merge message twice and a test javadoc fixed in the merge
(`DsePreflightTest` green again after it, 85 tests), `PREFLIGHT.md` and this stage's queued items in this docs round.
Exceptions to "no stage merges with failing tests": the two `net` class timeouts (the classes cannot finish within the
class timeout and pass alone) and the SAI vector recall failures, seen on the base `1c16eebd227` too (this work's line
before the round; not run on `origin/main-5.0`), with no change to the code they run with `NONE`.

Runbook changes proposed to the owner, not made: R11, L04's 13 items, each citing its `RUNBOOK.md` label, with what L04
exercised of the header's Validated matrix and Not validated list (a local run, not a lab round: what that changes is
the owner's call), in `collect/REVIEW-ROUND3.md`; R9's note now says that it applies to `RUNBOOK-REFERENCE.md` only, and
R10's that its case is still not exercised. `PREFLIGHT.md` describes the new texts beside those of builds before
2026-10-21. For the collector, a source question: whether another DSE 6.8 or 6.9 patch release writes another bucket
count than the 114 of 6.8.65 and 6.9.26, and how DSE adds a table's histograms up (CASSANDRA-16259); for a local run on
DSE 6.9.26: whether its zero-copy streaming leaves sstables without `TOC.txt`, and whether it writes the missing one of
an sstable it opens. Next: the owner's answers on R9, R10 and R11, on the transaction log change (`86abd26f366`) and on
three answers of the round (the 20 names per table, the finding code `MIXED_PHASE_MARKER`, the DSE constants of the
on-disk half next to their code), and the local run on DSE 6.9.26 of the two `TOC.txt` questions; stage 15's TDE work
stays parked (3ck).

## 2026-10-21 — Runbook 2.1 (R9 to R11), no ids in the user-facing documents, the gate list rebuilt (3cq to 3cx)

The owner's answers of 2026-10-21, recorded as decisions 3cq to 3cx (`plan/stages.md` §5): R9, R10 and R11 approved
("aproved", 3cq); `SSTABLE_WITHOUT_TOC` names at most 20 sstables per table (3cr), `MIXED_PHASE_MARKER` keeps its name
(3cs) and the DSE constants of the on-disk half stay next to their code, §1's exception (3ct); the runbooks credit no
runs (3cu, which settles R11 (13): the header's Validated matrix and Not validated list keep their content, L04 is not
credited); the user-facing documents carry no question, answer, decision, run, stage, test, runbook-change, pull request
or commit ids (3cv); the integration pull request carries `RUNBOOK.md` and `SECURITY.md`, and the code-only view the
general documents, `RUNBOOK.md`, `SECURITY.md` and `OVERVIEW.md` (3cw, the refresh of that view a separate task after
this docs round); the merge gate of 3ch runs this work's own test classes, not those changed only upstream, and the SAI
vector tests are not run for this work (3cx; the owner: running them "seems a waste of time and resources"). The
transaction log change `86abd26f366` is not confirmed by these answers and stays open.

`RUNBOOK.md` is version 2.1 (1,427 lines, 122,010 bytes; 1,330 lines as approved in 2.0): the build requirement is the
work as of 2026-10-21, after stage 15 (a)'s next code round (fork PR #64), so R10 (1)'s date is superseded, R9's caveat
on older builds is moot and R11 (12) needs no `tablehistograms` caveat, with the required build's `DSE_RELEASE` note as
a quick check; DSE 6.8 on JDK 11 or a JDK 8 build with the fix of JDK-8177809 (R10 (6), inferred, not validated); step
2b's restart only when steps 0 and 1 changed a file; `node.schema_version`; `SSTABLE_WITHOUT_TOC` after a repair (item
0, P0) and `PENDING_HINTS` at P0; internode TLS turned on with DSE's own procedure before item 0; the keys of the
shipped `conf/cassandra.yaml` and why step 3 keeps `-Dcassandra.trie_index_format_version=bb`; the WARNs expected at
every start of an upgraded node and the proxy-grant WARN of "Security first"; step 5's seed condition; the offline
sstable tools with the `DSE_6` yaml; the upgrade marker at way back 4 and after the last rollback (kept while the node
may be upgraded again, deleted when the upgrade is abandoned for good); the restore of section 4 table by table with a
command block (marked not validated as written), `nodetool rebuild_view`, the transaction logs kept and the `find` for
those DSE would ignore; a new section 6 entry for a transaction log refused at a start (anchor `s6-txn`), and an anchor
`s3b-tools` for the tools paragraph; F2's WARN on a legacy log record. `RUNBOOK-REFERENCE.md` (3,003 lines) carries the
same changes with their rationale, R9's full INFO line in section 3b step 4 and appendix A.9, a new header (the
Validated matrix of `RUNBOOK.md` with the detail of each case, the Not validated list), a short version history in place
of the old Header history, and Appendix R's rows and reasons for version 2.1 ("validation detail" for "lab evidence";
rows for `s6-txn` and `s3b-tools`).

The id scrub (3cv), by `tools/check-runbook-split.sh`'s new check (g) on the files before and after: `RUNBOOK.md` 5 ids
to 0 (the R-a to R-e of the status block, "lab round"), `RUNBOOK-REFERENCE.md` 658 to 0 (answers 303, decisions 181,
stages 53, lab rounds 51, milestones 23, questions 20, local runs 15, runbook changes 12; counted once per line),
`SECURITY.md` 19 to 0, `OVERVIEW.md` 3 to 0 (the three in-JVM test names of §8), `PREFLIGHT.md` none (one "what the lab
validated" reworded); the wording of how things were decided or tested became plain statements of what is and is not
validated, and run statistics and run dates went. The sources are kept in the new `plan/runbook-sources.md` (841 lines):
where each sub-item of R9 to R11 landed, the ids behind each anchor with what they supported, those of the other
documents, and the reference's old Header history word for word. Check (g), which compared the reference with version
1.2 word for word, now fails on any such id, pull request number or SHA in the five documents (and `--base` is gone);
(a) to (f) pass, with the citations of the preflight texts of 2026-10-21 added to its table (the header's "Validated
matrix and Not validated list", `runbook, "Security first", rule 2`, two javadoc phrases of `DsePreflightTest`) and the
anchors `s6-txn` and `s3b-tools`. `OVERVIEW.md` §8 says which pull requests carry the general documents (3cw);
`PREFLIGHT.md` drops the texts of builds older than the requirement and follows the runbook on the marker.

`plan/gate-3ch-unit-classes.txt` is rebuilt (3cx): the test classes changed in `dse-to-cc5-integration` against its
merge base with `origin/main-5.0` (`de679319333`, CNDB-18499), those whose name contains `Dse`, those of
`io.sstable.metadata` and `tools.dsepreflight`, `ConnectionTest` and `ProxyHandlerConnectionsTest`: 76 classes, against
152 in the list of fork PR #64, which counted from this work's first base and so took in the 76 test classes changed
only by the merge of `origin/main-5.0` (the SAI `VectorSiftSmall*` classes among them). §1 records the rule and that the
vector recall failures of the last round are outside this work. `collect/REVIEW-ROUND3.md` closes R9, R10 and R11 with
dated notes; `README.md`'s status says version 2.1. Next: the owner's confirmation of the transaction log change, the
local run on DSE 6.9.26 of the two `TOC.txt` questions, and the refresh of the code-only view with the general documents
(3cw); stage 15's TDE work stays parked (3ck).

## 2026-10-21 — A60 reviewed; `86abd26f366` confirmed, no JDK for DSE in the runbook, choices approved (3cy to 3da)

A60 (the collector's source answer to Q60, commit `f3bc98ec90b`) is reviewed in `collect/REVIEW-ROUND3.md` and holds
up against the fixtures, L03, L04, fork PR #64 and `86abd26f366`: DSE writes the cell count histogram with 114 buckets
(115 entries) in all 94 releases 6.8.0 to 6.9.26 (A60's "119 or 120 entries" corrected: the sstables HCD 2.0 wrote in
`DSE_6` before `933a0cb7252` had 119); DSE's table metrics throw when a 115-entry histogram follows a longer one and
silently sum wrong in the other order; a remove record's time is the latest `File.lastModified` over every file of the
sstable, `TOC.txt` and temporary files included, compared exactly in milliseconds (the departure on temporary files
that `LogRecord` records is confirmed); DSE accepts 22 operation names, of which this software uses 21 and never writes
the 22nd; zero-copy streaming never writes `TOC.txt`, whole or partial, DSE's start does not add it, and `nodetool
verify`, the offline tools and the backup service do, in DSE 6.8 and 6.9 alike. Unanswered from the source: the JVM's
exact index message, what table loading does after an unknown operation name (L03 saw the start refused), which of DSE
6.9.26's two Java-version scripts runs first, and the JDK 8 precision (moot since 3cz); for the record, the short
`TOC.txt` DSE writes when it registers an extra component on an sstable without one. A60 closes the question to the
collector of stage 15 (a) and makes the local run on DSE 6.9.26 on `TOC.txt` unnecessary.

The owner's answers of the same day: `86abd26f366` confirmed (3cy), so the transaction log change is no longer open; no
JDK for DSE in the runbook (3cz: "do not care about the JDK-8177809 … DSE users already run DSE on a supported JDK"), so
R10 (6)'s JDK line and the correction drafted after A60 are removed from both runbook files and A60's JDK point is moot;
the choices this docs round made where R11 left room approved (3da: the marker rule after the last rollback, step 3
keeping the trie property with its reason, the by-hand completion of a transaction log only with the upgrade owner's
go-ahead). Two runbook corrections await the owner's approval (`RUNBOOK.md`, still version 2.1, says so in its status
block): the restore of section 4 as one block for the node, with its undo (below); and section 1 item 0 (and its
reference, and `PREFLIGHT.md`'s row): DSE 6.8 and 6.9 alike leave `TOC.txt` out after zero-copy streaming, whole or
partial, and do not add it at their start, DSE's `Writing entire component DATA` line accepted beside the partial one (a
correction of R11 (3)). Queued for the next code round (stage 15 (a)): `MIXED_PHASE_MARKER`'s note, which fork PR #64
already made right after the last rollback, still lacks R11 (10)'s abandoned upgrade (whether it should also say "while
the node may be upgraded again" is the owner's call); `SSTABLE_WITHOUT_TOC`'s "DSE 6.9 was not checked" becomes "neither
DSE 6.8 nor 6.9 writes it at its start", and its remedy names the `Writing entire component DATA` line too (an option
for the owner, not decided: name DSE's `nodetool verify`); the javadoc of `MetadataCollector.DSE_6_CELL_COUNT_BUCKETS`
cites A60.

Review rounds before the push: a fourth, on the round-3 fixes of runbook 2.1 (`97d544de862`), one major and eleven
minors and nits; a fifth, on this follow-up, four majors and eighteen minors and nits; a sixth, two majors (the newest
snapshot chosen by its time, not its name; the new restore listed as awaiting approval) and thirteen minors and nits; a
seventh, on those fixes and the owner's answers, two majors (a data directory left out of `dirs`; the restore marked
done after a failed move or copy) and ten minors and nits; an eighth, on those fixes, seven minors and ten nits; a
ninth, on those, three minors and five nits; a tenth, on those, four nits; all findings fixed. The main change they
brought: the restore of section 4 is one bash block for all the data directories of the node, which refuses a snapshot
that is not the newest by its time, empties every `system` and `system_schema` table directory of every data directory
(HCD 2.0 can flush system tables into any of them), refuses a `dirs` entry without `system_schema`, an empty `dirs` or a
repeated entry (the operator compares `dirs` with `data_file_directories` before running it), marks the restore done
only when every move, copy and chown succeeded and names its stops apart (done, interrupted, a move, copy or chown
failed, an earlier rollback's quarantine to delete or move outside the quarantine directory and the data directories);
its undo, for an interrupted restore only, deletes only the block's copies, moves the quarantined files back without
overwriting and keeps the quarantine while a file is left (both blocks not validated as written). Also: the paths of the
files a rollback removes (the metadata and hints directories, `<first data directory>/system/_paxos_repair_state/`),
`PREFLIGHT.md`'s quarantine layout and its note that the runbook's marker rule applies over the required build's note,
the milestones' gate clause out of the reference's header.

## 2026-10-21 — Stage 15 (a)'s A60 code round; the two runbook corrections approved (3db)

The owner approved, verbatim "approved", the two runbook corrections that awaited approval (3db): section 1 item 0's
`TOC.txt` passage (DSE 6.8 and 6.9 alike; DSE's `Writing entire component DATA` line accepted beside the partial one, in
`system.log` or `debug.log`), correcting R11 (3); section 4's restore block and its undo, with the corrected removal
paths, rewriting R11 (9). The "awaiting the upgrade owner's approval" wording is gone from `RUNBOOK.md`'s status block
(still version 2.1, with the corrections approved on 2026-10-21), from the reference's Header history and from
`PREFLIGHT.md`. The owner left the two questions of the code round to us ("let's ask Bob if you need it"): A60 Q60.4
already answers the one on DSE's `nodetool verify` from DSE's code, so no new question went to the collector.

The code round (fork PRs #65, #66 and #67, branch `dse-to-cc5-s15-a60fixes` from `dse-to-cc5-s14-multidc` at
`1c2f88fcf1e`; `e80d67ff11f`, PR #65, merged into `dse-to-cc5-s14-multidc` as `636ce3f06a6`; `ed8f1fc6a4d`, PR #66, the
integration merge review's nits, merged as `58adf77b1b3`, both into `dse-to-cc5-integration` as `51470627a8e`;
`f4be43cff32`, PR #67, a javadoc correction found by this docs round's review, merged as `27642b39fc5` and into
`dse-to-cc5-integration` as `4fa9b316f2b`) made stage 15 (a)'s three queued items. `SSTABLE_WITHOUT_TOC` says "neither
DSE 6.8 nor DSE 6.9 writes it at its start", and its remedy names the whole-sstable line beside the partial one and asks
for the line for every such sstable of the table, as section 1 item 0 does; it does not name `nodetool verify` (the
remedy diagnoses and accepts, HCD 2.0 writes the file at its first open anyway, and the runbook, which tells the
operator to follow the remedy, has no such step). `MIXED_PHASE_MARKER` says to keep the marker, after the last rollback,
while the node may be upgraded again, and to delete it at the flag drop or when the upgrade is abandoned for good
(section 1 item 6); the finding code stays. The javadoc of `MetadataCollector.DSE_6_CELL_COUNT_BUCKETS` cites A60 Q60.1
and Q60.2 instead of the inference from L04's failure. `WITHOUT_TOC`'s javadoc (PR #67) says that DSE 6.8.65 was seen
leaving the file out at a restart (L04, finding 1), where PR #66 had said "not run on either", that DSE 6.9 rests on its
code, and that DSE's registration of extra components (A60 Q60.4 B.4) is not covered. `PREFLIGHT.md`'s two rows lose
their notes on the older texts of the required build. Open for the owner: the build requirement, "the whole DSE 6
compatibility work as of 2026-10-21", is also met by a build made earlier that day, whose preflight prints the older
texts; naming a later point is a runbook change (the reference's list of what the dated builds added would then gain
this round's texts).

Review: one round on the branch, no blocker, three minors (the sums lost in the order that does not throw are only those
of the sstables between the first one and the first longer histogram; the remedy lacked the runbook's "every sstable";
the docs follow-ups made here) and three nits (the javadocs name the tags A60 compared, 6.8.65 and 6.9.26; the log level
of the whole-sstable line, answered by recording it as A60 review follow-up 5, open; "its archives" as in the runbook),
all resolved or answered; one on the first merge into integration (the `PREFLIGHT.md` rows, made here; the remedy's
count built from `WITHOUT_TOC_LISTED` and the javadoc wrapping, the code nits fixed in PR #66; `WITHOUT_TOC`'s plain
"neither DSE 6.8 nor DSE 6.9" kept, answered: the operator's texts carry no sources, the javadoc says which half rests
on what); one on PR #66 (a quoted DSE log line split by the wrapping, fixed; the startup check's `section 1 item 0`
without a comma, left: no server log line changes in this round); three on this docs round (the first: two majors, the
build requirement's date, now an open point for the owner, and PR #66's wrong "not run on either", fixed by PR #67, and
five minors and eight nits; the second: three minors and five nits; the third: two minors and five nits; all fixed
here); one on PR #67 (two minors: a relative clause on the wrong noun and an untraceable "why" in the commit message;
four nits: the commit message's word order, the two javadocs citing L04's finding alike, the scope note on A60 Q60.4
B.4, a line at exactly 120 columns needing no action; the five fixes folded into `f4be43cff32` before its push). Tests
(JDK 17), the gate of 3ch and 3cx on the branch: the 76 unit classes, 882 tests, green but the class timeouts of
`ConnectionTest` and `ProxyHandlerConnectionsTest`; the 26 DSE in-JVM classes, 47 tests, green (2 skipped by an
`Assume`, by design); `Dse6InternodeTlsPortTest` green; `DsePreflightTest` (82 tests) green again on each later commit.
On each merge into integration before its push: on `51470627a8e`, the 76 unit classes, 886 tests (4 more from the
integration line's own preflight tests), green but `ConnectionTest` and `ProxyHandlerConnectionsTest`, killed by the
class timeout as before (green alone: 11 tests in 562 s, 5 in 708 s), the 26 DSE in-JVM classes, 47 tests, green (2
skipped by an `Assume`, by design), `Dse6InternodeTlsPortTest` green; on `4fa9b316f2b`, the 76 unit classes, 886 tests,
green but `ConnectionTest` and `ProxyHandlerConnectionsTest`, killed by the class timeout as before (green alone: 11
tests in 566 s, 5 in 708 s); the 26 DSE in-JVM classes, 47 tests, green (2 skipped by an `Assume`, by design), three of
them (`DseBatchlogStateTest`, `DsePaxosStateTest`, `MixedModeMultiDcPaxosTest`) run again alone: in the full run they
could not bind `127.0.0.1:7012`, held by an in-JVM test of another checkout on the same machine, and they passed once it
was free (the two `net` classes alone too); `Dse6InternodeTlsPortTest` green. Exceptions to "no stage merges with
failing tests": the two `net` class timeouts, as before.

## 2026-10-21 — No build date in the runbook; runbook 2.2 (3dc)

The owner, verbatim: "no need to specify any build date, anywhere. in any case the runbook will be used only when the
whole work is committed and a new release is cut." (decision 3dc). `RUNBOOK.md` and `RUNBOOK-REFERENCE.md` become
version 2.2: the header's "Build required" row and section 1's "Build requirement" name the tarball of the HCD 2.0
release that contains the whole DSE 6 compatibility work, including its sync with the `main-5.0` code line, run on JDK
17, without a date; the validated runs are said to have used development builds of this work. The caveats on builds
older than a date go: the reference's list of what each dated build added (section 1), what older builds of the
preflight print, the warning of a build older than 2026-10-08 (`s1-tls69`), the echo request not sent again before
2026-10-13 (section 3b step 6c), the schema pull counts before 2026-10-02 (section 3b, "Expected load"); section 4's
`find` for `bti-*_txn_*.log` stays, the log now "not expected", with its reason (such a log comes only from HCD 2.0 run
with a configuration other than `DSE_6`, such as an offline tool run with another `cassandra.yaml`: section 3b, "Offline
sstable tools"). Section 4 step 5 of the reference runs "the preflight tool of the required build (section 1, "Build
requirement")", section 3b step 6c loses its "with the required build" in both files, the batches paragraph of section
3b its pointer to the build requirement, "Not validated" its item "DSE 6.8 with the required build" (no validation run
has used the release), and the reference's TDE note and appendix A their "this build" and "a build that meets the build
requirement". The removed text is kept word for word in `plan/runbook-sources.md` ("Version 2.2: the build dates
removed"). The version history keeps its approval dates; version 2.1's entry says "the build requirement raised" in
place of its date. `OVERVIEW.md` section 6 and `SECURITY.md` follow (version 2.2; `OVERVIEW.md` §8's "as of 2026-10-20"
is the date of a code measurement and stays); `PREFLIGHT.md` named no build date. The open point of the A60 code round,
a build made earlier on 2026-10-21 that met the date and printed the older preflight texts, is closed (stage 15 (a),
`collect/REVIEW-ROUND3.md` R11, `README.md`). `tools/check-runbook-split.sh` passes unchanged. Left for the owner: the
confirmation of the wording written beyond the ruling ("development builds of this work" for the validated runs; the
reason given for a `bti-` log in section 4; the batches sentence of section 3b; section 3b step 6c and the quick check
of section 1 without an older build to contrast with; section 3b's "Expect a few …" on schema pulls; the reference's TDE
note ("this work was synced with") and appendix A ("the required build"); "DSE 6.8 with the required build" out of "Not
validated"); at the release cut, the header row and section 1 can name the release's version number and how to read it
from the tarball (stage 15 (a), 3dc).

## 2026-10-22 — A61 recorded; the A61 code round; the first version's scope; OVERVIEW and RUNBOOK refreshed (3dd)

A61 (the collector, DSE's source; the owner put the three questions to the collector directly on 2026-10-21, so there
is no questionnaire file) is reviewed in `collect/REVIEW-ROUND3.md` and holds up, no fix asked: DSE's
`ZeroCopySSTableWriter` logs `Writing entire component …` and `Writing partial component …` (lines 299 and 309 from
6.8.9 on) at INFO on the class logger in every release 6.8.0 to 6.9.26 (no level guard, read in 6.8.65 and 6.9.26),
and the shipped `logback.xml` writes INFO and above to `system.log` and DEBUG and above for `org.apache.cassandra` to
`debug.log`, so both lines are in both files. It agrees with L04 (the partial line in DSE 6.8.65's `system.log`) and
closes A60 review follow-up 5. The A61 code round was merged before this docs round: fork PR #68, branch
`dse-to-cc5-s15-a61fixes` (`258870fd6eb`, `d44b5ea5843`, `1df2c5703ed`, `6f43eb04bc2`), merged into
`dse-to-cc5-s14-multidc` as `1763ce48b8d` and into `dse-to-cc5-integration` as `35d3571d472` (one javadoc conflict,
the integration line's stage 12b version kept), plus the integration commit `d7e0d3b8434` (the comma in
`legacyPortRestart`'s javadoc). `SSTABLE_WITHOUT_TOC`'s remedy looks for both lines in DSE's `system.log` or its
archives only; the EC2 naming WARN cites "section 1, item 0" (the owner on the missing comma, verbatim: "fix it"); the
javadocs of `ClusterAggregate` and `legacyPortRestart` cite "section 3b, step 3". Gate on the integration merge: the 76
unit classes, 886 tests, green but `ConnectionTest` (11 tests in 566 s) and `ProxyHandlerConnectionsTest` (5 in 708 s),
green alone with a longer class timeout; the 26 DSE in-JVM classes, 47 tests, green (2 skipped by an `Assume`, by
design); `Dse6InternodeTlsPortTest` green; `DseBatchlogStateTest`, `DsePaxosStateTest` and `Dse6InternodeTlsPortTest`
re-run alone once another checkout had freed `127.0.0.1:7012`; checkstyle and `tools/check-runbook-split.sh` pass.

Decision 3dd. The docs that still sent the operator to `debug.log` for the whole-sstable line, "its log level was not
checked", follow the code: `RUNBOOK.md` and `RUNBOOK-REFERENCE.md` section 1 item 0 (the reference adds that DSE logs
both lines at INFO, which its shipped logging configuration writes to `system.log`), `PREFLIGHT.md`'s
`SSTABLE_WITHOUT_TOC` remedy column (now in the words of the tool's remedy) and `plan/runbook-sources.md`. The
reference's appendix A.2 quotes the EC2 naming WARN with the comma. The owner's scope for the first version
(2026-10-21, verbatim: "TDE, docker tests and testing at scale are out of scope for now") is stated as out of scope,
never as pending work: section 0 and "Not validated" of both runbook files (scale no longer "deferred", in the reference
"until cloud VMs are available"; TDE no longer "not supported yet" and "planned for a later version"; KMIP no longer
"expected in later `main-5.0` code", and in `RUNBOOK.md` no longer "not supported"; the reference's TDE item no longer
gives open TDE bugs of the synced code as the reason it was not tested (that code holds their fixes); both "Not
validated" lists say "TDE and KMIP: out of scope of this version"), `OVERVIEW.md` §5 and §6 (a new "Out of scope of this
version" item: TDE and KMIP, upgrade tests with docker images of DSE and HCD 2.0, validation at scale), `PREFLIGHT.md`'s
`TDE_TABLE` ("out of scope of this upgrade", as its `system_info_encryption` finding says). These runbook corrections
keep version 2.2 and **await the upgrade owner's approval**: `RUNBOOK.md`'s status block and the reference's Header
history say so. `OVERVIEW.md` §8's counts are measured again, as of 2026-10-21 after that day's code rounds, against the
same merge base with `main-5.0`: 151 main files, +21,469/−539; 476 test files, +48,864/−290; 627 files, +70,333/−829
(`MetadataCollector` and its test in group 6, the preflight's three classes and three tests in group 12, one test of
group 2). `SECURITY.md` needed no change. `stages.md` (3dd, stage 15 (a)'s record of the A61 code round), `README.md`
and `plan/runbook-sources.md` ("Corrections after A61 and the consistency pass") follow;
`tools/check-runbook-split.sh --docs HEAD --code eolivelli/dse-to-cc5-integration` passes. Left for the owner: the
approval of 3dd's runbook corrections and the confirmation of the wording written beyond 3dc. Also in this round:
`README.md`'s scope note of 2026-10-15 follows 3cu (the runbook credits no run since version 2.1, where it said "pending
the owner's review of the runbook's credits"). Queued for the next code round (a nit of this round's review): the
174-column javadoc line of `withoutTocRemedy` (`NodeInspector.java:1264` on `dse-to-cc5-integration`).

## 2026-10-22 — Runbook 2.2 approved; the second sync with `main-5.0`; no memtable pin in the user-facing docs (3de)

The owner, verbatim "approved", on the wording written beyond 3dc (its seven points) and, verbatim "approved", on 3dd's
runbook corrections (decision 3de (1)). The "awaiting" wording leaves `RUNBOOK.md`'s status block (version 2.2 "was
approved by the upgrade owner on 2026-10-21 and 2026-10-22, its corrections of 2026-10-22 included"), the reference's
Header history (version 2.2 approved on 2026-10-21 for the ruling and on 2026-10-22 for the wording written beyond it;
the corrections of 2026-10-22 approved the same day), `OVERVIEW.md` §6, `README.md` and `plan/runbook-sources.md`; in
`plan/stages.md` 3dc, 3dd and stage 15 (a)'s lists of what is left say that it was approved. The runbook stays version
2.2, which the approval completes.

The owner, verbatim "let's do both", on the javadoc reflow left of stage 15 (a) and a second sync with `main-5.0` (3de
(2)): fork PR #70, branch `dse-to-cc5-sync-main-5.0-2` from `dse-to-cc5-s14-multidc`, the merge `0e02410b8a0` of
`eolivelli/main-5.0` at `890bab186fb` (CNDB-19778, the TrieMemtable read path; equal to `origin/main-5.0`), without
conflicts, the `trie_stage2` default of `conf/cassandra.yaml` kept, and `1eea19b1095`, `withoutTocRemedy`'s 174-column
javadoc line rewrapped at 120 columns; merged into `dse-to-cc5-s14-multidc` as `9879321f2c8` and into
`dse-to-cc5-integration` as `a64baec4b8f`. The merge base with `main-5.0` is now `890bab186fb` (it was `de679319333`).
Gate on the integration merge, green (JDK 17): the 76 gate unit classes and 9 trie and memtable classes, 85 classes,
1081 tests (13 skipped: 8 by `MemtableThreadedTest`'s `skiplist_sharded` assumption, 5 an ignored reproduction method
times the allocation types), `ConnectionTest` and `ProxyHandlerConnectionsTest` run alone with a 30-minute class
timeout; the 26 DSE in-JVM classes, 47 tests (2 long-standing `@Ignore`); `Dse6InternodeTlsPortTest`; the `NONE`
invariance in-JVM tests `GossipTest`, `MessageForwardingTest` and `NativeMixedVersionTest`; checkstyle. A unit run of
four packages (`db.rows`, `db.partitions`, `db.memtable`, `db.filter`, 43 classes) was stopped at the owner's request
("no need to rerun so many tests") after 11 green classes. Stage 15 (a) records it.

The owner on the `trie_stage2` pin in `conf/cassandra.yaml`, verbatim: "the temporary hack of pinning TrieMemtableStage2
is due to the fact that we are aware of some performance regression with the default TrieMemtable implementation. This
hack will be removed once all the fixes are in place. HCD 2.0 currently forces the stage2 implementation." (3de (3),
recorded at 3cb). Two more points, decided by the owner the same day: the M1 re-run on DSE 6.8.65 that stage 15 (a) asks
after a sync, verbatim "skip", is not owed for this one-commit sync (nodes on the shipped default memtable,
`TrieMemtableStage2`, do not use the changed read path, and its other change only drops the complex deletions of dropped
columns, as sstable reads already did; 3de (5)); and, on whether the runbook should tell operators to keep the shipped
`default: inherits: trie_stage2` entry, verbatim: "ignore the trie_stage2 in the RUNBOOK, it is not relevant to this
work. it is relevant only when we want to compare performance (that is outside the scope of this work)" (3de (4)). The
user-facing documents now say nothing about the memtable pin: `OVERVIEW.md` drops it from §6 ("The build"), from group 2
of §8 and from "How `NONE` mode stays unchanged"; the reference's Header history drops it from version 1.2's revision of
2026-10-20; `RUNBOOK.md`, `SECURITY.md` and `PREFLIGHT.md` did not name it. Only the note at 3cb keeps it.

`OVERVIEW.md` §8's counts are measured again as of 2026-10-22 against the new merge base (3de (6)): 151 main files,
+21,470/−539; 476 test files, +48,864/−290; 627 files, +70,334/−829; the one line more is `1eea19b1095`'s, in group 12
(13 main files, +6,840/−1). The code-only view (fork PR #45, branch `dse-to-cc5-code-only`) was refreshed with the
general documents (3cw) on 2026-10-22, before this round, from `dse-to-cc5-integration` at `bb62837c003`, on the old
merge base: its documents still hold the "awaiting" wording and the memtable pin, which its next refresh, when the owner
asks, removes (*update: refreshed the same day, see the next entry*). `tools/check-runbook-split.sh --docs HEAD --code
eolivelli/dse-to-cc5-integration` passes.

## 2026-10-22 — OVERVIEW §8 keeps no sentence on the memtable pin (3de (4)); the code-only view refreshed

The owner, on whether `OVERVIEW.md` §8 should keep one neutral sentence on the default memtable change of the two
shipped configuration files, verbatim: "no need to mention the change to the default memtable because it is a temporary
hack for performance". 3de (4) is settled: §8 says nothing of it. The code-only view (fork PR #45, branch
`dse-to-cc5-code-only`) was refreshed on 2026-10-22 onto the new merge base `890bab186fb` with 3de's documents, as the
owner had asked on the evening of 2026-10-21 (verbatim "When you are done with all the work, please refresh the code
only view, the OVERVIEW, the RUNBOOK."; `OVERVIEW.md` and `RUNBOOK.md` were refreshed by 3dd and 3de), and again after
this entry. `plan/stages.md` (3cw, 3de, stage 15 (a)) and `README.md` say so. `tools/check-runbook-split.sh --docs HEAD
--code eolivelli/dse-to-cc5-integration` passes.

## 2026-10-22 — A skill for Bob: the lab demo of the whole upgrade; the lab learns the HCD tarball layout

The owner, verbatim: "I want to add a skill for Bob to set up the lab, then install DSE (default 3 nodes, 1 DC), verify
it works, then upgrade to HCD 2.0, verify it works and then finalize the upgrade." Then, on its scope: the skill takes
the HCD 2.0 tarball and the DSE tarball as inputs and builds nothing; it does only the deployment and the runbook; and
the lab learns the layout of the HCD product tarball. Added as the workspace skill `.bob/skills/lab-dse-hcd-upgrade/`
(Bob reads workspace skills from `.bob/skills/<name>/SKILL.md`): `SKILL.md`, the steps, and `lab-env.sh`, the settings
and helpers it sources (taken from Q58's setup block). The steps:

0. Inputs: the DSE tarball, the HCD 2.0 tarball, the topology (`one-dc` by default, `two-dc`), the VM prefix and
   subnet (the defaults, or another pair beside a running lab), and the user's confirmation that the lab may be
   destroyed.
1. The pull of the branch checked out (`dse-to-cc5` or `dse-to-cc5-integration`, where a fresh session will test it;
   no other, no checkout, a fast-forward only), with the lab at the commit that branch pins.
2. The settings: a run tag (`demo-<DSE release digits>-<topology>-<UTC time>`), its own output directory, and
   `$HOME/lab-demo/current` to load the same settings in a new terminal.
3. The two tarballs, before anything is destroyed: their sha256, and the files of the HCD 2.0 tarball that the lab and
   the runbook use, for its layout.
4. The destroy of this checkout's lab and the host checks (`check-host.sh`, memory, no container running).
5. The DSE cluster (`e2e.sh`), the data set and the counts at `ALL`.
6. Runbook section 1, in its order: `dse-preflight.yml`, the quick check of "Build requirement" (`dsepreflight --help`,
   the `DSE_RELEASE` note), the DSE schema version, `m1-prepare.yml` (NodeSync off), then `dse-repair.yml` right
   before the first node.
7. The canary (with conditional updates, `LAB_CANARY_LWT_KEYS=50`), then `upgrade-cluster.yml`.
8. The checks on HCD 2.0: the ring, the main class of each node's JVM, `compatstatus`, the counts, the canary.
9. Runbook section 5: `drop-compat.yml`, then the final checks.
10. A report to the user.

It stops on any unexpected output (with the host's kernel log on a failed request or a stall), reruns only the
upgrade or the flag drop after a session that ended (once, and never while the playbook still runs), commits nothing
(outputs in `$HOME/lab-demo/` and the lab's `captures/`) and leaves the cluster running.

The lab (branch `hcd-layout`, pinned by this change): the cc5 role takes the HCD 2.0 product tarball (`bin/hcd` at its
top, the Cassandra tree under `resources/cassandra`) beside the Apache layout of `ant artifacts`, read from the
tarball's list of files. Both are extracted into `/opt/cc5-<version>`; `/opt/cc5` links to the Cassandra tree, so every
`/opt/cc5/bin`, `/opt/cc5/conf` and `/opt/cc5/tools/bin/dsepreflight` path of the playbooks is unchanged; with the HCD
layout the service runs `bin/hcd cassandra -f`, which loads the HCD jars (TDE's included) with the role's
`cassandra.yaml` and JVM options. `dse-preflight.yml`, `cc5-build-update.yml` and `echo-loss.yml` follow; the lab's
README describes the two layouts.

Tested on 2026-10-22, in a second lab beside a running one (another VM prefix and subnet), `one-dc`, DSE 6.9.26. The HCD
2.0 tarball was an HCD 2.0.9-SNAPSHOT product tarball (built from `main-5.0` `890bab186fb`) whose
`resources/cassandra/lib` was overlaid with the libraries of the DSE 6 compatibility build of `dse-to-cc5-integration`
`cf99664fa0d` (its jar `dse-db-5.0.7.0-cf99664fa0d.jar` in place of HCD's), with `tools/bin/dsepreflight` added: the HCD
packaging does not ship `dsepreflight` yet, and the runbook needs it from the HCD 2.0 tarball. Two full runs, step 1
without its pull, every step as expected. The first ran on the first text of the skill. The second ran during the second
review round: from step 6 on with the lab's code of that round (the tarball check then included from `install.yml`;
steps 1 to 5 use none of the lab's later changes), and with the helpers sourced again from disk at every block, so the
review's later changes reached only the steps after them. The later changes of the skill and of the lab were checked
apart: `tarball` on this tarball (`layout ok: hcd`) and on one with two `hcd-core` jars and no `dsepreflight` (`MISSING`
lines, exit 1), `cr` failing on a failed report, `subnet` against this lab's subnet, another free one and the running
lab's (`stop`), the cc5 role's preflight and install tasks run again on the three nodes (no change), and the lab's
tarball check on an HCD, an Apache-layout and a broken tarball; step 2's `unset` and the rerun blocks did not run. In
the second run: preflight `READY` on each node and in the aggregate, with the `DSE_RELEASE` note; the preflight gate and
the gate after each of the three nodes `GREEN`; every node on `HcdDaemon` with `compatstatus` `DSE_6`; the flag drop's
gates `GREEN` and `NONE` on every node; the counts unchanged at `ALL` throughout; the canary with conditional updates at
`wrong_reads=0` and no failure (`RED` only for the planned unavailability of each node, twice). The steps ran for about
40 minutes; `SKILL.md` lists each step's time. On the first run's cluster, with the lab's code of the first review
round: `cc5-build-update.yml` from the HCD layout to the HCD layout (a recompressed copy of the tarball, so another
sha256): each node's conf kept byte for byte, every node `UN` on `HcdDaemon`, the counts unchanged;
`/opt/cc5/tools/bin/dsepreflight --help` runs from the HCD layout. The Apache layout's unit file and environment
rendered identical to those of the lab before the change. Not run with the HCD layout: `echo-loss.yml` and
`rollback-node.yml` (its `dsepreflight --paxos-rollback`); not run after the change with the Apache layout: an upgrade.

Decision 3df records the skill; `OVERVIEW.md` §8's counts leave `.bob/` out with `docs/` and `AGENTS.md`.

`AGENTS.md` is unchanged: `.bob/` reaches `dse-to-cc5-integration` with the next docs merge, as `AGENTS.md` does, and
the code-only view leaves `.bob/` out.

## 2026-10-22 — The third sync with `main-5.0`: CNDB-19877, OpOrder unlinking and memtable recycling (3dg)

The owner, verbatim: "Please merge latest commits so that the diffs are better." (decision 3dg): fork PR #74, branch
`dse-to-cc5-sync-main-5.0-3` from `dse-to-cc5-s14-multidc`, the merge `9d1a02c7dbe` of `eolivelli/main-5.0` at
`8cccc5f3ed9` (equal to `origin/main-5.0`): two commits of CNDB-19877, `3bd35e6554f` (OpOrder groups unlinked strictly
in order, each claimed by one thread, with both links of an unlinked group cleared, so that a group still referenced no
longer keeps every later group reachable) and `8cccc5f3ed9` (a new `Memtable.writeComplete`, called by the flush once
its write barrier has expired; the trie memtables, `TrieMemtableStage2` included, then drop the recycling pipeline of
their tries and the OpOrder barriers it holds). Merged without conflicts: of the seventeen files of the two commits the
DSE work changes only `ColumnFamilyStore`, far from the flush hunk, and no DSE code uses `OpOrder`, the trie memory
managers or a `Memtable` implementation of its own; the `trie_stage2` default of `conf/cassandra.yaml` and
`conf/cassandra_latest.yaml` kept (3cb). Merged into `dse-to-cc5-s14-multidc` as `b82bd7f4b32` and into
`dse-to-cc5-integration` as `74fa381df81`. The merge base with `main-5.0` is now `8cccc5f3ed9` (it was `890bab186fb`).
Unlike the previous sync's read-path change, this one reaches every node: the OpOrder change applies to every OpOrder
(writes, the flush barrier, reads, commit log segment appends, hints buffers), and `stopRecycling` runs on every flush
of a `TrieMemtableStage2` table. Both are memory and garbage collection changes, with no change to what is read, written
or sent, in every mode.

Gate on the integration merge, green (JDK 17): the 76 gate unit classes, the 9 trie and memtable classes of the previous
sync and the 4 test classes of the two commits (`OpOrderTest`, `StopRecyclingTest`, `MemoryAllocationStrategyTest`,
`CellReuseTest`), 89 classes, 1100 tests (13 skipped, as before: 8 by `MemtableThreadedTest`'s `skiplist_sharded`
assumption, 5 an ignored reproduction method times the allocation types), `ConnectionTest` and
`ProxyHandlerConnectionsTest` run alone with a 30-minute class timeout; the burn test `LongOpOrderTest` that the first
commit changes (five minutes); the 26 DSE in-JVM classes, 47 tests (2 long-standing `@Ignore`);
`Dse6InternodeTlsPortTest`; the `NONE` invariance in-JVM tests `GossipTest`, `MessageForwardingTest` and
`NativeMixedVersionTest`; checkstyle. On the sync branch itself: the four test classes of the two commits and
`DefaultMemtableConfigurationTest`, 21 tests, and checkstyle. No package-wide run. Stage 15 (a) records it.

Left for the owner: stage 15 (a)'s M1 re-run on DSE 6.8.65 with the synced build. The owner skipped it for the previous
sync (3de (5)), and the reason recorded then (nodes on the shipped default memtable did not take that change) does not
hold for this one, which every node takes; whether to run it or skip it again is the owner's decision (*update: skipped,
see the next entry*).

`OVERVIEW.md` §8's counts are measured again as of 2026-10-22 against the new merge base, as before (`git diff
--numstat` without `docs/`, `AGENTS.md` and `.bob/`): 151 main files, +21,470/−539; 476 test files, +48,864/−290; 627
files, +70,334/−829, unchanged, since the merge brings only upstream code; §8 now says "after the third merge of
`main-5.0`". The code-only view (fork PR #45) is still on the old merge base `890bab186fb`; it is refreshed only when
the owner asks (*update: refreshed the same day, see the next entry*). `tools/check-runbook-split.sh --docs HEAD
--code eolivelli/dse-to-cc5-integration` passes.

## 2026-10-22 — No M1 re-run owed after the third sync (3dg); the code-only view refreshed

The owner, on stage 15 (a)'s M1 re-run on DSE 6.8.65 after the third sync with `main-5.0`, verbatim: "skip". So it is
not owed; the two CNDB-19877 commits reach every node, but only through memory and garbage collection (the OpOrder
unlinking and the recycling state that `TrieMemtableStage2` drops at each flush), not through what is read, written or
sent. 3dg and stage 15 (a) say so. The code-only view (fork PR #45, branch `dse-to-cc5-code-only`) was refreshed the
same day at the owner's request (verbatim "Please refresh the code view"), from `dse-to-cc5-integration` at
`6b64fd6f88b` onto the new merge base `8cccc5f3ed9`, with the same eleven files as before (the eight reader documents
and the three design notes they link to) and with `.bob/` left out like `AGENTS.md`. Its documents predate this entry:
they still call the M1 re-run the owner's decision and the view not yet refreshed, which its next refresh, when the
owner asks, removes. `tools/check-runbook-split.sh --docs HEAD --code eolivelli/dse-to-cc5-integration` passes.

## 2026-10-25 — The collector's first context-free run of the lab demo skill: green; nine findings fixed (3dh)

On 2026-10-23 the collector (Bob) ran the workspace skill `.bob/skills/lab-dse-hcd-upgrade` (3df) end to end from a
session with no other context, `one-dc`, DSE 6.9.26 and an HCD 2.0 product tarball (`hcd` layout). Green end to end:
preflight `READY` on each node and in the aggregate, `failed=0` in every playbook, the three nodes on `HcdDaemon`,
`compatstatus` `DSE_6` after the upgrade and `NONE` after the flag drop, the counts at `ALL` unchanged throughout, and
the canary's final totals 22225 writes and reads, 5507 conditional writes, no failure and `wrong_reads=0` (`RED` only
for the six planned restarts, two per node). Wall clock 13:51 to 15:04 UTC, a network outage of about 15 minutes
included.

The outage: step 6's first task, the JDK 17 install of `dse-preflight.yml` (`dnf`), failed on the three nodes with a
curl timeout on the AlmaLinux mirrors, although step 5 had installed Java 8 with `dnf` twenty minutes before. The host
had two VPNs, whose connection and disconnection broke the NAT of the VMs. The owner closed the VPNs, and the same block
run again was green.

The collector's findings, all fixed (the lab's part on its branch `bob-run1-fixes`):

1. Its `execute_command` ends a command after 270 seconds, and the blocks with long playbooks (`e2e.sh`, the canary
   start, the upgrade, the flag drop) cannot run in one call. `lab-env.sh` has `long <name>`, which runs a block given
   as a here-document in the background (`setsid`, `nohup`), in a new bash that loads the run's settings file and runs
   `need` first, with its commands, output, pid and exit status in `$C/<name>-block.{sh,txt,pid,exit}`; it refuses to
   start while a process of another long block of the run is alive. `wt <name>` waits for it at most 4 minutes per call
   and prints `running: …`, `finished exit=<n>: …` then the block's whole output, `died: …` (no process of the block
   left, no exit status) or `not started: …`. Every block that runs a playbook is now marked long in `SKILL.md` and
   written for `long`; the expected lines are read from `wt`'s output. One poll rule: call `wt` again right away while
   it says `running` (it waits by itself). A long block survives the end of the session.
2. The source of `lab-env.sh` with its arguments (a new run tag) belongs to step 2 only; a shell without the settings (a
   new terminal or session: `need: command not found`, or `need`'s refusal, which now names the settings file) loads the
   settings file, then runs the same block again. The settings file is now one per lab, `$HOME/lab-demo/current-<VM
   prefix>`, so a second lab beside the first cannot take it over. A source with the arguments is refused while the run
   that file names has no `99-end.txt`, unless `--new` comes first (a new run the user asked for), and even then while a
   long block of that run is alive.
3. The rerun rule spoke of "the `mem` that opens a block", but step 4's `mem` closes its block, after the destroy, and
   so does the last `mem` of step 5, after `e2e.sh`. The rule now says: a `mem` that closes its block is rerun alone,
   under its name with `b` added (`need && mem 04b 16384`, `need && mem 05b 2048`), never the destroy or the cluster.
4. `mem` counted 2 containers while `docker ps` showed only exited ones a moment later: a container that was ending. A
   count above 0 is now looked at again 10 seconds later before a `CONTAINERS RUNNING: stop`, and both looks are in the
   file. `docker ps` and `podman ps` already leave out the exited containers; paused ones, which hold memory, are still
   counted.
5. Network: the six `dnf` tasks of the lab (`dse-preflight.yml`'s JDK, `capture-start.yml`'s and
   `capture-handshake.yml`'s tcpdump, the packages of the dse, cc5 and tools roles) retry five times, 30 seconds apart.
   `lab-env.sh` has `net`, which fetches the AlmaLinux mirror list from each node and the tools VM (`node <n>: 200`,
   `tools: 200`, else `NETWORK DOWN … stop`, with `000` for no answer, `no curl` and `ssh failed` told apart); step 5
   runs it after the cluster is up, and step 6 before the preflight. The rules say that a failed download (a `dnf`
   package, the Vagrant box, the Ansible collections of `e2e.sh`) is a lab network problem, not a result of the step:
   run `net`, check the host's VPNs, `sysctl net.ipv4.ip_forward` (1) and its default route, have the user fix it, then
   rerun the block once (step 5 with a block of its own, without the memory check made before the VMs exist); except in
   the upgrade and the flag drop, where a failed playbook stops the run as before. The lab's README says the same for
   the host.
6. `pb` knew only `upgrade-cluster.yml` and `drop-compat.yml` (its `pgrep` pattern) and said `interrupted` for another
   running playbook. It now finds the `ansible-playbook` process whose standard output is `$C/<name>.txt` (resolved
   path), so every playbook run by `play` works; steps 7 and 9 use it when `wt` says `died`, with the exact short block
   that prints the block's lines when the playbook did finish.
7. `play` refused an existing `$C/<name>.txt` ("exists already: stop"), which blocked a rerun the skill allowed; the
   collector deleted the file. A rerun now puts `rerun` right after `need`: until the next `need`, an output file the
   block writes again is kept as `<name>.failed-<n>.<ext>` instead of being refused (`play`, `cr`, `long`, whose four
   files share one `n`, and `e2e.sh`'s output in step 5) or overwritten (`mem`, `views`, `daemon`, `compat`, `oom`,
   `kl`). Reruns allowed: steps 7 and 9 after an interrupted playbook, with blocks of their own as before; a block
   stopped by `mem`; a block that failed on a lab network problem; once each.
8. After `mem 04b` both `04-host-free.txt` and `04b-host-free.txt` exist; steps 4, 5 and 10 now say that a `b` file is
   the rerun of the check and the one that counts.
9. One poll interval for every wait: `wt` waits by itself, at most 4 minutes per call (1).

Besides: `pr` printed `failed=0` for an output file without a recap (a playbook that did not finish); it now prints
`recap: NO RECAP, the playbook did not finish: stop`, and it and `play` fail unless every host has `failed=0` and
`unreachable=0`; `cr`'s line ends in `: stop` when it fails.

Tested on 2026-10-25 in a second lab beside the others on the host (its own VM prefix and subnet), `one-dc`, DSE 6.9.26,
an HCD 2.0.9-SNAPSHOT product tarball whose `resources/cassandra/lib` held the jar of the DSE 6 compatibility build of
`dse-to-cc5-integration` `0a1405e91dd` in place of HCD's, with `tools/bin/dsepreflight` added (as for 3df). The whole
skill was run twice as a context-free session would, with only its blocks, every long block through `long` and `wt`, and
no shell call longer than 270 seconds; every call ran in a new shell, which loaded the settings file as the rules say (a
block run in a new shell before it printed `need: command not found`, as expected). The first run used the code before
the review; the second, the final code. Both green, every step as expected: preflight `READY` (node reports and
aggregate) with the `DSE_RELEASE` note; the gates `GREEN`; every node on `HcdDaemon` with `DSE_6`, then `NONE`; the
counts unchanged at `ALL`; the canary's final totals 15406 writes and reads, 3802 conditional writes in the second run
(15961 and 3939 in the first), no failure, `wrong_reads=0`, `RED` only for the six planned restarts. Steps 3 to 9 took
34 minutes in the second run; `SKILL.md` lists each block's time (the longest, `e2e.sh` 10 minutes and the upgrade 9
minutes, each waited for with three calls of `wt`). Exercised too: in the first run, the preflight block run a second
time through `rerun`; in the second, step 5's network rerun block on the running VMs (the first outputs kept as
`*.failed-1.*`, the block's four files under one number), `net` on its own, `pb` on the running upgrade (`running`), and
the short block of step 7 for a finished upgrade whose block died; a second fresh source of `lab-env.sh` refused while
the run was not finished, `--new` refused while a long block of the old run ran, and a fresh source allowed once the run
had its `99-end.txt`; `mem` with no container, and, with a stand-in `docker`, with a container counted only at the first
look (`containers: 0`) and with one still counted 10 seconds later (`CONTAINERS RUNNING: stop`); `wt` on a block whose
shell was killed while a child ran (`running`, then `died` once the child ended), on a block running longer than 4
minutes and on a name never started; `long` without a here-document (refused); `net`'s `000` (curl without an answer)
and `ssh failed` (no VM). Not exercised: the collector's own `execute_command` (its 270-second limit was kept by hand
here; the collector's next run is the check of finding 1), a real network outage, a real `mem` stop, the `died` paths of
steps 7 and 9 (apart from step 7's short block for a finished upgrade), and `two-dc`. The cluster was destroyed after
each run.

Decision 3dh records the change.

## 2026-10-26 — The collector's second context-free run of the lab demo skill: green; eight unclear spots fixed (3di)

On 2026-10-25 the collector (Bob) ran the workspace skill `.bob/skills/lab-dse-hcd-upgrade` with the fixes of 3dh,
from a session with no other context, `one-dc`, DSE 6.9.26 and an HCD 2.0 product tarball (`hcd` layout), the host's
VPNs off. Green end to end, every step as expected and no rerun: preflight `READY` on each node and in the aggregate,
`failed=0` in every playbook, the three nodes on `HcdDaemon` with `DSE_6` after the upgrade and `NONE` after the flag
drop, the counts at `ALL` unchanged throughout, and the canary's final totals 16473 writes and reads, 4066 conditional
writes, no failure and `wrong_reads=0` (`RED` only for the six planned restarts, two per node). Steps 3 to 9 took 38
minutes. Every long block was sent as one `execute_command` call and waited for with `wt`, no call longer than 270
seconds: finding 1 of 3dh is confirmed in the collector's own tool.

The collector's unclear spots, all fixed:

1. Each `execute_command` call runs in a new shell, so the settings never carry over from one call to the next; the
   collector put the load of the settings file in front of every block and every `wt` call. `SKILL.md` now says so as
   a rule, from step 3 on: `source $HOME/lab-demo/current-<prefix> && ` before `need && `. A load of the settings file
   now prints one short line (`settings: run <tag> loaded, VM prefix …, subnet …; lab <commit>`) instead of step 2's
   whole line, and no longer lists the HCD 2.0 tarball to find its layout (the first source writes the layout into the
   settings file). The messages of `need`, `long` and `wt` that name the next command put the load in front of it.
2. The tool's `cwd` parameter does not load the settings either: the same rule says so (the settings file also changes
   to `docs/dse-to-cc5/lab/ansible`).
3. The destroy of step 4 was faster than the collector expected: the step now says it is short (under 1 minute, a few
   seconds with no VM left).
4. Step 0 named `ask_followup_question`, which the collector's tool does not have: the inputs come from the user's
   prompt, and a new rule says how to ask the user anywhere in the skill (that tool when there is one, else stop and
   ask in the reply).
5. "VPNs off" had no command: `lab-env.sh` has `vpn`, which prints `vpn: none found`, or the connected VPNs it found
   and then `VPN ON: stop`. It looks at the VPN interfaces that are up (`tun`, `wg`, `ppp`, `ipsec` and the interfaces
   of the usual clients, without the `ipip` device `tunl0`), the active NetworkManager VPN and WireGuard connections,
   and the client processes that run only while connected (`openvpn`, `openconnect`, `vpnc`, `openfortivpn`); the
   clients that run as services whether connected or not, such as AnyConnect or GlobalProtect, show by their
   interface. Step 4 runs it before the destroy: on a stop, the user turns the VPNs off and the block runs again, or
   says to go on and the block runs without it. The network rule uses it to check the host, where its `VPN ON` line is
   a finding to report, not a stop of its own.
6. Step 1's pull changed the skill after it was loaded: step 1 now compares the skill's directory before and after the
   pull and prints `the pull changed the skill: …`, upon which the skill is read again and run from step 0 (step 1's
   second pull changes nothing).
7. The tool warns when the same call repeats, which the poll rule makes unavoidable for `wt`: the rule says the warning
   is expected.
8. Step 8's report marks `demo-drop`, which the collector learned only from its output: step 7 now explains the
   canary marks, which block makes each one and what counts from it, and step 8 says what its report counts from and
   marks.

Tested on this host without VMs: a fresh source of `lab-env.sh` with the two tarballs and a second lab's prefix and
subnet, then a load of its settings file from `/` in a new shell (the short line, `need` passing, the directory
changed), a long block started and waited for in new shells, `need` refused without the load; `vpn` with no VPN, with
stand-ins of `ip` and `nmcli` showing VPN interfaces that are up and a NetworkManager VPN connection (`VPN ON: stop`,
exit status 1), and with stand-ins showing only interfaces that are down and `tunl0` (`vpn: none found`); step 1's
block on a clone one commit behind, whose pull changed the skill (the line printed). Not exercised: a run with VMs
(the blocks changed only by the new `vpn` of step 4 and step 1's check, besides the load's line), a real VPN client.

Decision 3di records the change.

## 2026-10-26 — The lab demo skill records its run data, machine readable (3dj)

The owner, verbatim: "we should improve the exiting skill to collect data in a well known format, machine readable".
A later skill will turn that data into a visual report; the owner then added that the report must also work on runs
that already happened, without a new run.

What the skill now records, in the run's output directory `$C` (outside git, like every output of the run):

1. `run.jsonl`, JSON Lines: one JSON object per line, schema `lab-demo-run/1`. Every record has `schema`, `time` (UTC,
   ISO 8601 with `Z`), `run` (the tag), `step` (null when unknown), `kind` and `source` (`live` or `outputs`), then
   typed fields of its kind: numbers as numbers, booleans, lists, nodes keyed by their number. The kinds: the run's
   start (release, topology, nodes, VM prefix, subnet, lab commit, layout, the tarballs' base names and sha256) and
   end; each step's start (`step <n>`); each long block's start, end (with its exit status) or death; `mem`, `net`,
   `vpn`, `subnet` and the host check; the ring views, main classes, compatibility modes and OOM kills per node; the
   recap of every playbook per host; the canary reports (totals, per coordinator, result and its problems, marks); the
   row counts per table, consistency and node; the preflight results per node and their aggregate, taken from the
   lab's own JSON reports; the gates of the upgrade and of the flag drop (each file's result and totals); the repairs;
   the kernel logs saved; the reruns and the files they kept as `*.failed-<n>.*`. No password, no secret: a playbook's
   arguments are not kept, apart from a few named keys (the capture tag, the canary marks, the count consistency).
   Each record that judges something has `ok`, as the skill judges it: a canary report is ok when `GREEN`, or `RED`
   only for coordinators that were unavailable (the planned restarts), and the final report also needs no failure
   and no wrong read in its totals.
2. `summary.json`, pretty-printed, schema `lab-demo-summary/1`, written by step 10's `rundata` from `run.jsonl`: the
   settings; each step's status, duration and attempts (a new attempt at a rerun, after a died block or a kernel log,
   or when a check is recorded again, as a `b` check is); each node's state after steps 5, 8 and 9 (`dse`,
   `cc5/DSE_6`, `cc5/NONE`); the counts per step and whether they stayed the same (changed counts make the step red);
   the preflight; the canary's final totals; the gates; the reruns; the paths, relative to `$C` and to the lab's
   captures directory, of the lab's own files (`canary-events.jsonl`, `canary-status.json`, the preflight JSON reports
   and `aggregate.json`). The run's status is red when a step is red, green when steps 3 to 9 are green and no file of
   the lab is missing, else incomplete (a step not run, a long block without its end, a finished playbook whose data
   in the captures is missing).
3. `run-data.log`, only when a recording failed.

`run-data.py`, beside `lab-env.sh` (Python 3.10 or later, standard library only; the host has it for Ansible), holds the
parsers and the schema (its docstring), and has five commands: `record` (called by the helpers, at most 60 seconds; it
never fails a block: an error goes to `run-data.log`, and nothing is written before step 3's start file, as step 3
checks that `$C` is empty), `finish` (`rundata`: the run's end, the summary, then `validate`; a summary that cannot be
written prints a line ending in `stop`, not a traceback), `summary`, `validate` (`run data: ok (<n> records)`, or the
problems and a line ending in `stop`) and `from-outputs <run directory> <captures directory>`, which rebuilds both files
from the files a run left (the `NN-*.txt` files, the long blocks' files, the kept `*.failed-<n>.*` files, the lab's
captures, given as a directory of their own), with the same parsers as the live recording and the files' times (a copy
whose files lost their times is told apart: no durations then, and the run incomplete when it had reruns, kernel logs or
died blocks, whose attempts the file names cannot order). It cannot rebuild what only the live recording sees (the step,
`vpn`, `subnet` and rerun records, `net` outside the long blocks' output, the VM prefix, the lab commit), so its step 10
is `not run`. It writes `run.jsonl` only where no live recording can write (in the run's directory, once `99-end.txt`
exists) and only over a file it wrote itself, checked and rewritten under the lock the recording takes; else
`run-from-outputs.jsonl` and `summary-from-outputs.json`. Each record is appended with one write, under an exclusive
lock, to a file opened in append mode, so a long block and a command in the foreground can write at once.

`lab-env.sh`: the helpers parse nothing themselves; they hand their files (or, for `net`, `vpn` and `subnet`, the lines
they printed, still printed as they come) to `run-data.py` after doing what they did before, keeping their lines and
exit status; `long` records the block's start, and its background shell the block's end before the exit file appears, so
the record is there once `wt` says `finished`; `wt` records a died block, and `pb`, once, the playbook of a died block
that finished or failed (steps 7 and 9 go on after such a block). New helpers: `step <n>` (prints nothing), `chk <name>`
(step 4's host check, same line as before) and `rundata`. `SKILL.md`: `step <n>` after `need` in the first block of
steps 3 to 10, `chk 04` in step 4's block, step 10 runs `rundata` first, the helper table, and a section listing the
files and what they hold; the rule on long blocks says to copy from `need && `. No expected line of steps 3 to 9
changed.

Tested on this host. The parsers on the real files of the collector's first run (views, compatibility modes, main
classes, OOM kills, both repair formats, recaps, the canary reports and the lines a canary playbook prints, the
preflight JSON reports and their aggregate, the gates, the memory files in the three formats the skill has written, the
kernel log) and on made-up lines (`NETWORK DOWN`, `VPN ON`, a used subnet, a failed host check, a failed host in a
recap, a missing tarball file, a count at `LOCAL_QUORUM` through a node, canary results); `validate` on a broken file
(each problem found). The summary on altered records of a green run: a final canary with a wrong read (step 9 red), a
count changed in step 8 (step 8 red), the gates of the upgrade missing (step 7 and the run incomplete), a died upgrade
block followed by the record of its finished playbook (a red attempt, then the step green), two malformed records (left
out and counted, no traceback); `finish` on a malformed record (`run data: … stop`), before and after `99-end.txt` (a
second run-end with the end); `from-outputs` on a run without `99-end.txt` (it wrote `run-from-outputs.jsonl`).
`from-outputs` on the collector's first run, which has no long block files and lost the output of its failed preflight:
step 4's first attempt red (two containers counted, the old single look) then green with `04b`, step 6's first attempt
red (its kernel log) then green, every other step green; on the four earlier local runs, two of them made before the
skill had its current form and without their captures (their steps 6, 7 and 9 and the runs incomplete, the missing files
listed); on the collector's second run, from the files of its zip, with the captures given apart from a lab checkout:
green, every step as expected, the counts unchanged (300, 5000, 5000, 147, then 100 for each of the four other tables),
the canary's final totals 16473 writes and reads, 4066 conditional writes, every failure count 0 and six coordinators
unavailable, the nine gates `GREEN`, the nodes ending on `cc5/NONE`; its files had lost their times in the zip, which
the summary says, with no durations; `validate` passing on all. The live recording without VMs, with a second lab's
prefix: a long block rerun (its kept files), a died block followed by its kernel log (one red attempt), `wt` on it twice
(one record), a record of a missing file (exit 0, one line in `run-data.log`), `rec` with no `python3` (exit 0, a line
in `run-data.log`), 1,000 records appended by 20 processes at once (every line whole).

Then two full runs of the skill as a context-free session would, in a second lab beside the others (its own VM prefix
and subnet), `one-dc`, DSE 6.9.26 and an HCD 2.0 product tarball (`hcd` layout), with only the skill's blocks, every
long block through `long` and `wt`, every call in a new shell with the load of the settings file in front, and no call
longer than 270 seconds; the first with the code before the review, the second with the code after the review's first
round (its later rounds changed, besides comments, `pb`'s repeated records, the place of a died block in `from-outputs`,
the copies without file times and a path comparison). Both: every step as expected, no rerun, the counts unchanged, the
canary's final totals with no failure and `wrong_reads=0` (19671 and 20007 writes and reads; `RED` only for the six
planned restarts), and step 10's `run data: ok (72 records)` (the first run's records follow the schema before the
review, which the final `validate` no longer accepts); steps 3 to 9 took 41 and 40 minutes (the upgrade 13). In the
second run the upgrade block's shells were killed while its playbook went on: `wt` said `died` once the playbook ended,
`pb` said `finished` and recorded it, and the short block of step 7 printed the expected lines; its `summary.json`:
green, step 7 with a red attempt (the died block) then a green one, every other step green with one attempt, the nodes
`dse`, then `cc5/DSE_6`, then `cc5/NONE`, the nine gates `GREEN`. `from-outputs` on the same run wrote
`run-from-outputs.jsonl` beside the live `run.jsonl` (left as it was), with the same statuses for steps 3 to 9; it has
fewer records (62 against 72: no step, `vpn` or `subnet` record), so steps 3, 4 and 10 differ in records and durations,
as its docstring says. The cluster was destroyed after each run. Not exercised: the collector's own run with the run
data, `two-dc`, and a real `mem` stop or network outage while recording.

Decision 3dj records the change.

## 2026-10-26 — A second skill for the collector: the visual report of a run of the lab demo (3dk)

The owner, verbatim: "I would like to have the test run produce a visual report of the execution of the test. Something
like a directory with HTML files that contain a visual representation of the operations, the outcomes, the status of the
system at each step." and "it is fine to create another SKILL for Bob, to take the results of a run and produce that
report, with some companion scripts", then "we can iterate on the second skill and run it multiple times, this is why I
want a new skill, so that we can test it independently without re-running the entire procedure".

The new workspace skill `.bob/skills/lab-demo-report`:

1. `SKILL.md`, in the style of the lab demo skill and for the same collector, who runs commands as written and copies
   their output: the inputs (the run's output directory, or its tag; a captures directory only when the user names one,
   else the lab's `captures/` of this checkout), one command (build, then check), the two expected lines, what a stop
   is, what to report (the two lines, copied), and the rules: never write or edit the generated files, never commit
   them. It uses `--force`, so that the report can be built again at will; the one built before is kept as
   `report.old-<n>` (the three latest).
2. `report.py` (Python 3.10 or later, standard library only), with three commands. `build <run directory> [--captures D]
   [--force]` reads the run data through `run-data.py` of the lab demo skill, imported, not copied: `$C/run.jsonl` when
   it exists, left as it is, else the records rebuilt by its `from-outputs` parsers, written to `run-from-outputs.jsonl`
   and `summary-from-outputs.json` (never to `run.jsonl`); the summary is computed again with the same function as step
   10's `rundata`. It writes `$C/report/` (refused when it exists, unless `--force`), and prints one line, `report:
   <path>/index.html, <n> pages, run <status>`, or a line ending in `stop`. `check` verifies a report: every page parses
   with its tags balanced, every link inside the report and to a raw file resolves, no link and no CSS `url()` or
   `@import` leaves the machine, each step 3 to 10 has a page linked from the overview, and no page's text or attribute
   values say None, NaN or undefined; it prints `report check: ok (<n> pages, <m> links)` or the problems and a line
   ending in `stop`. `selftest` runs the script's own cases (the masking of secrets, the times, the checks of a page).
3. The report: ten static pages, inline CSS and inline SVG, no script, no font or file from the network (they open from
   `file://` on a machine without network), light and dark from the system's setting, every value from the data
   HTML-escaped. A status always has an icon and a word besides its colour. `index.html`: the run's status with its
   reason, settings, start, end, duration and problems; a card per step; a timeline of the steps' attempts and the long
   blocks from their records' times (for a copy whose files lost their times, it says so and shows the order only); the
   state of each node after steps 5, 8 and 9 (product, internode and storage modes, nodes seen `UN`, main class, OOM
   kills, and ok only with the product and mode the checkpoint expects); the row counts per step, a changed count
   marked; the canary (final totals, its writes over time from the counters each report's marks give, each coordinator's
   unavailable intervals from `canary-events.jsonl`, the schema events, each gate's result and the failures of its
   interval, then the writes per coordinator); the gates of the upgrade and of the flag drop as a sequence; the
   preflight per node and its aggregate. `step-03.html` to `step-10.html`: what the step does, from the skill, its
   attempts, its long blocks (each attempt's start, end or death, the commands of the block's `.sh` file and the lines
   it printed, anything that looks like a password masked), every record as a check with its observed value and verdict,
   memory, network, OOM kills and kernel logs, the preflight or the gates of the step, its row counts, the playbook
   recaps per host, and relative links to the raw files of `$C` and of the lab's captures (no file is copied, no
   `system.log` is embedded). `about.html`: the data sources, the schema versions (`lab-demo-run/1`,
   `lab-demo-summary/1`) and the generator's (`lab-demo-report/1`), the directories, the legend.

`run-data.py`: no schema change. The parts of `summarize` the report needs became functions of their own
(`usable_records`, `records_by_step`, `split_attempts`), and a parser of the times in a canary report
(`parse_canary_times`: the canary's start, its last status, the mark counted since, and each mark with its counters),
which the records do not keep; `from-outputs` writes its two files through two small functions the report also uses
(`write_records_file`, `write_summary_file`). The summaries of the eight runs below are the same before and after.

The lab demo skill's step 10: after `rundata`, the report (`report: … run <status>` and `report check: ok …`); a stop
there is copied into the report, the run being judged by the steps' lines; the report to the user names the report's
path; the table of the run data lists `$C/report/`. No other expected line changed.

Tested on this host, without VMs. Reports built and checked for: the collector's second run, from the files of its zip,
with its captures given apart (green; the times lost, which the overview says, with the order of the steps; the canary
chart from the canary's own times); the collector's first run, with its network outage (step 6: a red attempt with its
kernel log, then green) and the `04b` memory check (step 4: two attempts), its captures given apart (green); the two
local runs of the same day with live run data, one with the upgrade block that died while its playbook finished (step 7:
a red attempt, then green; the run green) and one recorded by an earlier version of the helpers (four records left out
as not valid, its final canary data missing: incomplete, as its summary says); two earlier local runs with their
captures (green) and two without (incomplete: steps 6, 7 and 9 without their captures' data, the missing files listed,
no crash). A red case from a copy of a green run, its records altered (a gate of the flag drop `RED` with failures, a
count of step 9 changed, a node on `NONE` after step 8): the run red, step 9 red, the gate, the changed count and the
node's wrong mode marked, the failures shown in the canary chart. Two runs made to look still going, from copies: one
with its live data cut before step 9's last block, its last line half written (incomplete, the block without its end,
the broken line counted in the problems), one without run data or end file (incomplete, the block unfinished). `--force`
again and again (the three latest `report.old-<n>` kept), the refusal without it, a read-only run directory (`report:
failed (…): stop`), a missing directory, a directory that is not a run and a missing captures directory (each a line
ending in `stop`); `check` on a broken copy of a report (a missing step page, a broken link, a link to the network, an
unbalanced tag, None and NaN in the text: each found), and `selftest`; the live `run.jsonl` and `summary.json` of a run
left unchanged; the two commands run from the repository root and, as step 10 runs them, from
`docs/dse-to-cc5/lab/ansible`. The pages looked at in screenshots of a headless browser, light and dark, at laptop and
phone widths. `py_compile` of both scripts, and a check that no f-string uses syntax newer than Python 3.10. Not
exercised: the collector's own run of either skill, a `two-dc` run, a run really going on, a real red run (only the
made-up one), a browser other than Chrome, a Python 3.10 interpreter (3.12 and 3.14 here), and a report moved away from
its run directory (its links to the raw files then break, by design).

The owner, on the draft reports of the collector's two runs, verbatim: "the reports are good".

Decision 3dk records the change.

## 2026-10-27 — The lab demo skill on smaller VMs by default (3dl)

The owner, verbatim: "The skill to run the end to end procedure requires 16GM of memory, is it possible to shrink this
requirement ? Otherwise most of the times we have to stop other things on the machine", then, on the proposal of two VM
sizes with a host memory check computed from them: "Go with the small profile."

The lab demo skill `.bob/skills/lab-dse-hcd-upgrade`:

1. A new input of step 0, the VM size: `small` (the default) or `large`. `small` is the sizing of the lab's own two-DC
   runs: node VMs of 2048 MB with the off-heap reserve of 1280 MB, which leaves heaps of 531 MB, and a tools VM of 1024
   MB; `large` is the earlier `one-dc` sizing, node VMs of 4096 MB with the lab's default reserve and a tools VM of 2048
   MB. `two-dc` takes only `small`, as before; `two-dc` with `large` is refused (`the VM size large is for one-dc only …
   stop`), and so is any other word. The canary's `LOCAL_QUORUM` stays tied to `two-dc`.
2. `lab-env.sh` takes it as its second argument, between the topology and the tarballs (`lab-env.sh [--new] <topology>
   <VM size> <DSE tarball> <HCD 2.0 tarball>`): one form, checked right after the topology. The settings file passes it
   on, so every later load has it; the settings line of step 2 names it, with the VMs' memory and the host memory check,
   and so does the short line of each load. A path in its place (the VM size left out, or a settings file written by the
   earlier version) is refused without printing the path (`the second argument must be the VM size, small or large,
   before the tarballs (got a path): … stop`); the run of such a settings file had to start again from step 0 anyway,
   since step 1's pull changed the skill.
3. The host memory check before the VMs start (steps 4 and 5, and the `04b` rerun) is `HOST_MIN_MB`, computed by
   `lab-env.sh`: the memory of the node VMs and the tools VM plus 2048 MB, 9216 for `one-dc small`, 16384 for `one-dc
   large` (as before) and 15360 for `two-dc small` (16384 before). The blocks say `mem 04 $HOST_MIN_MB` and `mem 05a
   $HOST_MIN_MB`; the checks with the VMs running keep 2048. `mem` now prints its verdict with the numbers, `MEMORY OK:
   <n> MB available, at least <MB> MB needed` (or `MEMORY LOW: … stop`), and writes the same line at the end of its
   file, so the expected lines name the exact minimum; a minimum that is not a number (an empty `HOST_MIN_MB`) is a
   stop. A fault found on the way: a `MEMORY LOW` also printed `CONTAINERS RUNNING: stop` with no container running (one
   variable held both verdicts); each verdict now stands alone.
4. `SKILL.md`: the step 0 row, step 2's form and expected line, the expected memory lines of steps 4 to 9, the rerun
   rule's `04b`, the helper table's `mem`, the VM size in step 10's report to the user; the opening paragraph names the
   host memory the small size needs; the durations section says its times were measured with the large size.
   `AGENTS.md`, "The lab host": the skill's own minimum beside the general one.

`run-data.py`: the `run-start` record gets an optional `vm_size` (`small` or `large`; the records of earlier runs do not
have it, and validation accepts both), passed by `tarball` as `--vm-size`. A `mem` record takes its minimum from the
`MEMORY` line of its file when the file has one, else, as before, from the check's name (16384 for step 4 and `05a`, the
minimum of every earlier run). `from-outputs` finds the VM size from the minimum of the checks of step 4 or `05a`, and
for a run from before the `MEMORY` line from its topology (`one-dc` large, `two-dc` small), the sizes it gave before;
the summary's settings give the size of a live record without one from its topology and VM memory. `report.py`: the
overview's settings show the VM size and the VMs' memory (`small: node VMs 2,048 MB, tools VM 1,024 MB`; `not recorded`
when the data has neither); the self-test has five cases for that line (39 cases). No schema version changed.

Tested on this host, without VMs (the owner wanted the skill on the collector's machine without waiting for a local
run): `bash -n`; sources of `lab-env.sh` from the blocks' directory with a second lab's prefix and subnet: `one-dc
small`, `one-dc large` and `two-dc small` started (the settings line, the settings file passing the size on, its load
line and the sizes, reserve, canary consistency and `HOST_MIN_MB` of each), `two-dc large`, `medium`, `Small`, the
earlier form without a size, and the load of a settings file of the earlier version, each refused with its line ending
in `stop`, leaving no settings file or run directory (and a missing HCD tarball after a valid size); that lab's settings
file, from an earlier local run, put back as it was and the empty run directories of the three started sources removed.
`mem` with the host's memory (`MEMORY OK` with 9216), a minimum the host does not have (`MEMORY LOW … stop` alone, the
block stopped), a container counted (`CONTAINERS RUNNING: stop` alone), an empty minimum (a stop), and its record in a
scratch run directory. `from-outputs` and `validate` on the collector's two runs (`python3 -I`): their summaries the
same as before but for the new `vm_size` (`large`); the summary of a copy of a local run's live data from before
(`large`, valid); on a copy of the second run with `MEMORY` lines of a small run added: `small`, 2048 and 1024 MB, the
minimum 9216, green; with 16384, `large`. `report.py selftest`; `build` and `check` on copies of the collector's two
runs and of that small copy (green, `report check: ok`, the VM size on the overview). Not run: the small size end to end
with this skill (the lab's own two-DC runs used the same VM sizes, green, with the preflight tool's heap of 256 MB), the
collector's run of it, `two-dc` with this version.

Decision 3dl records the change.

## 2026-10-27 — The plan to split the work into pull requests (3dm)

The owner, verbatim: "The team approved the plan and the work we have done so far. Now we have to transform this work
into something that is production ready. The main task is to split the work into several, smaller, self contained, PR,
that can be stacked if needed." and "In such patches we don't need the history or plans... they belong to the
integration branch. Only code changes".

`plan/patches.md` cuts the code of `dse-to-cc5-integration`, as the code-only view `eolivelli/dse-to-cc5-code-only`
holds it on `8cccc5f3ed9` (production `3f87419c79`, tests `3ee02ccb17`), into 26 pull requests on the fork, P00 to P25:
a fix of the in-JVM dtest framework (P00), the DSE-written fixtures (P01) and DSE's local keyspaces in the schema (P03),
all on `main-5.0`; the flag with the on-disk output DSE reads (P02); five patches on it that need no network code (the
nodes files import, the startup checks, DSE grants and index classes, the sstables of DSE views, DSE's commit log and
hints files); the SAI pin and the TLS ports beside the network chain codec → handshake → gossip → in-JVM harness (P10 to
P13); on the harness, schema exchange → guards → {access-control check, non-core features}, the batchlog and Paxos state
and the view data on the wire; the two-DC tests (P21); the preflight tool in four patches once the server patches are
merged (P22 to P25). The plan gives each patch its files and the hunks of the shared files, its tests (the test classes
that span patches split by method), its size, its base and joins, and its gate; the dependency diagram and merge waves;
the branch names `dse6/pNN-<topic>` and the rebase rules for stacked PRs; the completeness check (a merge of every patch
branch on `origin/main-5.0` against the integration branch, which differs by the excluded temporary items only, since
every cleanup made in a patch is made on the integration branch too); the cleanups found in the code (ids of the plan
and of the collection in comments, comments pointing at documents, stale comments, test names, one helper moved to
`DseCompat`, links to classes of later patches); the behaviour that changes outside `DSE_6` on purpose; the test-only
hooks; the system properties; and a status table. No document goes into a patch: the reader documents stay here and on
the integration branch. Of `origin/main-5.0`'s ten commits since the merge base, DB-1314 conflicts with
`BatchlogManager`, HCD-632 and CNDB-19234 merge cleanly, the others touch no file of the patches; CNDB-19234's
`optimizer_options` are refused below `VERSION_DS_20` by its own check, in generic words and uncounted.

The owner's answers to the draft's questions, verbatim: on the DSE-written fixtures, "Yes, as they are" (published
unchanged in P01); on the runtime messages that cite the runbook or SECURITY.md, "Drop the references" (cleanup C6: the
messages state the problem and the fix only, the preflight tool's upgrade steps lose their section labels and its JSON
key `runbook_steps` becomes `upgrade_steps`); on the internal codename in user-visible names, "Rename to hcd" (cleanup
C7: `.imported-by-cc5-` → `.imported-by-hcd-`, `.cc5-import-marker.tmp` → `.hcd-import-marker.tmp`, the snapshot tag
`pre-cc5-` → `pre-hcd-`, in the patch that owns each name, and at the same time in the integration code, the runbook,
its reference, PREFLIGHT.md and the lab). Also decided: the dtest framework fix is its own PR (P00), merged before the
harness; `DseCompat` lands whole in P02. On the `optimizer_options` of CNDB-19234 towards DSE 6 peers, verbatim: "Yes
refuse it" (answered on the draft's statement that they were dropped silently at version 11): in `DSE_6` the read guard
refuses a read that carries them, as it refuses index hints, with the DSE-specific message and a count in
`compatstatus`, new code with its own tests in P10 (and on the integration branch). Checked since: CNDB-19234's own
check, which runs before the guard, already refuses such a read whenever the node has a connection below `VERSION_DS_20`
to any node of the ring, so the guard acts only for a DSE peer with no connection yet; whether the DSE-specific
refusal also goes where CNDB-19234's check runs is the plan's open question, for the owner.

Decision 3dm records the plan.

## 2026-10-28 — The fourth sync with `main-5.0`, SAI optimizer options refused in `DSE_6`, and the first two pull requests of the split (3dn)

**The fourth sync.** As section 4 of `plan/patches.md` asks before the patches are cut: fork PR #76 (merged on
2026-10-27), branch `dse-to-cc5-sync-main-5.0-4` from `dse-to-cc5-s14-multidc`, the merge `ef94b32c54` of
`eolivelli/main-5.0` at `b8bdd16490` (CNDB-19552, equal to `origin/main-5.0`): the ten commits since `8cccc5f3ed9`,
among them HCD-632 (the HCD 1.2 `cassandra.yaml` keys), DB-1314 (the batchlog replay meters under their DSE names) and
CNDB-19234 (per-query SAI optimizer options, `SELECT … WITH optimizer_options`). One conflict, in `BatchlogManager`
(DB-1314), in the imports only: both sides kept. Four follow-ups on the sync branch:

* `cead8062d3`: `Dse6ReadGuardTest` passes `OptimizerOptions.NONE` to the `RowFilter` constructor, which CNDB-19234
  changed (a compile break);
* `988f3daf26`: the in-JVM harness drops HCD 1.2's `enable_uuid_sstable_identifiers` from an upgraded node's
  configuration before it sets the new name (HCD-632 makes the old name a deprecated alias of
  `uuid_sstable_identifiers_enabled`, and a configuration holding both is refused);
* `886aade568`: `DseBatchlogReplayTest` asserts DB-1314's replay meters on the replay of DSE 6 batches;
* `70e73478bd`: in `DSE_6`, `DseReadGuard` refuses at the coordinator a read whose row filter carries SAI optimizer
  options other than `NONE`, as it refuses an index hint, with `DSE 6 compatibility mode: an SAI optimizer option is
  not available while the upgrade from DSE 6 is in progress; run the query once internode_compatibility_mode is NONE on
  every node`, counted in `compatstatus` as `read with an SAI optimizer option` (the plan (3dm) said `read with
  optimizer options`: the message and the count are built from one noun phrase, and the code's wording is the one
  kept). A read by key alone has an empty row filter, which drops the options, and is not refused by the guard. This
  is option (a) of `plan/patches.md` 7.2.1, the refusal in the read guard only, implemented ahead of the owner's
  confirmation, which is awaited. CNDB-19234's own check runs first: `OptimizerOptions.validate` refuses with its
  generic "SAI optimizer options are not supported in clusters below DS 20.", uncounted, whenever the node has a
  connection pool below `VERSION_DS_20`, established or not, to a node of the keyspace's ring. The guard covers a
  DSE 6 peer with no pool yet, and every such read in a cluster still in `DSE_6` after every node is upgraded. The
  in-JVM cluster opens no connection pools, so there the guard refuses even with an HCD 1.2 peer at version 11:
  `Dse6DialectSmokeTest.optimizerOptionsAreRefusedWithoutAConnectionPool` shows it.

Merged into `dse-to-cc5-s14-multidc` as `7821686b8e` and into `dse-to-cc5-integration` as `04c8b7a9e5`. The merge base
with `main-5.0` is now `b8bdd16490` (it was `8cccc5f3ed9`). Four review rounds. The gate, run on the sync branch with
the merge and its follow-ups, green (JDK 17): 87 unit classes (the 76 of the gate list and 11 of the merged areas), 1060
tests; the 26 DSE in-JVM classes; `Dse6DialectSmokeTest`'s new test; `Dse6InternodeTlsPortTest`; `GossipTest`,
`MessageForwardingTest` and `NativeMixedVersionTest`; checkstyle. Three in-JVM classes first failed on ports held by
another session's tests on the same machine and passed when run again. Stage 15 (a) records it.

The runbook's A.8, in `RUNBOOK.md` and `RUNBOOK-REFERENCE.md`, now names the refused feature (on a `SELECT` that
filters rows; a read by key alone passes the guard), its count, and the generic message that may come first, with the
same remedy. The correction awaits the upgrade owner's approval: the status block of `RUNBOOK.md` and the reference's
Header history say so, and `plan/runbook-sources.md` (`a8`) has its sources. `OVERVIEW.md` §8's counts are measured
again as of 2026-10-28 against `b8bdd16490`, as before (`git diff --numstat` without `docs/`, `AGENTS.md` and `.bob/`):
151 main files, +21,478/−539; 478 test files, +49,761/−290; 629 files, +71,239/−829. The new lines are the guard and
its tests (groups 10 and 4), the batchlog test (group 6), the RAT rule, the harness and P00's two new tests (group 14),
and P01's fixture reader and its test (group 1); §8 now says "after the fourth merge of `main-5.0`".

Left for the owner: the confirmation of option (a); the approval of the A.8 correction; and stage 15 (a)'s M1 re-run on
DSE 6.8.65 with the synced build, proposed to be skipped. For that decision: at version 11 the `RowFilter` serializer
writes nothing for `OptimizerOptions.NONE`, so the bytes sent to DSE 6 are unchanged (`V11SerializationAuditTest` pins
them), and a read with options is refused in `DSE_6`; DB-1314 adds two meters and HCD-632 yaml aliases; CNDB-19892's
trie fixes, the metrics of CNDB-5741 and CNDB-19756, CNDB-19912 (the shard count of UCS) and the Guava and Jackson
upgrades reach every node, but not through what is sent to DSE. The code-only view (fork PR #45) stays on
`8cccc5f3ed9`, refreshed only when the owner asks.

**P00 and P01 opened.** Both are cut on `main-5.0` at `b8bdd16490`, from the code of the integration branch:

* P00, fork PR #75, branch `dse6/p00-dtest-instance-stop` (the plan (3dm) named it `dse6/p00-dtest-stop-deletions`),
  commit `c50b1bc7e8`, three review rounds: the in-JVM dtest `Instance` lets the queued sstable deletions run before
  `SSTableReader.shutdownBlocking` at stop, and fails the stop if they have not run within 60 seconds (in-JVM dtests
  only); `WithProperties` restores an absent property as absent. Two new tests,
  `InstanceStopDeletesObsoleteSSTablesTest` (in-JVM) and `WithPropertiesTest` (unit). `ResourceLeakTest`, in the
  plan's gate (3dm), is `@Ignore`d on `main-5.0` and left out of the gate.
* P01, fork PR #77, branch `dse6/p01-fixtures`, commit `d6e167015c`, five review rounds: the 365 fixture files,
  unchanged, with `DseFixtures` and `DseFixturesTest` (23 tests) and `.build/build-rat.xml`, 368 files; RAT excludes
  `test/data/dse-compat/conf/**` and also `test/**/*.tsv` (the fixtures' one tab-separated dump,
  `paxos/dse-6.8.65/system-paxos.tsv`); `ant rat-check` is clean. A correction to cleanup C7: the fixtures carry `cc5`
  strings, in their `README.md` (the `docs/dse-to-cc5/` paths, the branches `dse-to-cc5` and `dse-to-cc5-integration`,
  the marker `.imported-by-cc5-<host id>`, a `pre-cc5-` snapshot) and in one Paxos dump (`cc5-written-quarantine` and
  the same snapshot); they are left unchanged, since the fixtures are published as they are.

Their fixes are ported to the integration branch on `dse-to-cc5-split-fixes`, which starts from `dse-to-cc5-s14-multidc`
at `7821686b8e`: `357e1c5f0c` (P00) and `14868e32a0` (P01), merged into `dse-to-cc5-integration` directly as
`cacea6614f`; P00's and P01's files are the same there, except `Instance`, which there also carries the DSE 6 startup
calls of later patches. P02 is in progress. `plan/patches.md` records all this: the opening (the merge base), 1.2 (P00's
behaviour), 1.3 (the `.tsv` rule), C7, the summary table, P00, P01, P10 (the guard's wording and code), P13 (the new
in-JVM test), section 4's first item done, section 6 (the split-fixes branch), 7.1.4, 7.2.1 (option (a) implemented),
7.3.4 (the drift merged) and section 8.
`tools/check-runbook-split.sh --docs HEAD --code eolivelli/dse-to-cc5-integration` passes.

Decision 3dn records it.

## 2026-10-28 — The owner's answers to 3dn, texts accurate per patch, and P02 opened (3do)

**The owner's answers.** Four questions, each put with a set of options; the options chosen, verbatim:

* On the SAI optimizer options (`plan/patches.md` 7.2.1): "Confirm (a)". The refusal stays in `DseReadGuard`, as
  `70e73478bd` implements it (fourth sync, 3dn); `main-5.0`'s `OptimizerOptions` is not changed. `plan/patches.md`
  records it in 7.1 (item 5) and marks 7.2.1 decided; P10's new code is no longer awaiting a confirmation. Section
  7.2's rule now reads "answered ones are recorded in 7.1 and keep their number here" (it said they move to 7.1), so
  that the references to 7.2.1 hold.
* On the correction of the runbook's appendix A.8 (3dn): "Approved". The notes that said it awaited the upgrade owner's
  approval are gone: the status block of `RUNBOOK.md` now says that version 2.2's correction of 2026-10-28 (appendix
  A.8) was approved the same day; the reference's Header history says "Corrected, and approved by the upgrade owner, on
  2026-10-28"; `README.md` says the same; `OVERVIEW.md` §6, which did not name the correction, now names it and its
  approval; `plan/runbook-sources.md` records the changes.
* On stage 15 (a)'s M1 re-run on DSE 6.8.65 with the build of the fourth sync: "Skip". Not owed, as after the second
  sync (3de (5)) and the third (3dg); stage 15 (a)'s record says so.
* On how the texts of a patch read: "Accurate per patch". The texts of each pull request (the `conf/cassandra.yaml`
  comments, the `Config` javadoc, log and error messages, other javadoc and comments, the descriptions of `nodetool`
  commands) describe only what that patch does; later patches extend them back to the integration branch's wording,
  which the integration branch keeps. A new rule, `plan/patches.md` 1.8. Patches on the same base may extend the same
  text (the description of `nodetool compatstatus`, a comment of `conf/cassandra.yaml`), so their branches conflict
  there when merged; the completeness check (section 5) still applies, such a conflict being resolved with the
  integration wording, and the shared-files table names those texts. The same holds for code that sibling branches
  extend side by side: the sections of `CompatStatus`, the MBean and `NodeProbe`, and the assertions of
  `CompatStatusTest.printsTheRecordAndTheRefusalsInDse6Mode` that P05, P09, P16 and P17 each add back; section 5's
  script says how such a conflict is resolved and the check resumed. The sentences P02 leaves out, with the later patch
  that restores each, are listed under P02 ("Texts restored by later patches") when P02's text fix lands.

**P02 opened.** Draft fork PR #78, branch `dse6/p02-flag` on `dse6/p01-fixtures`, commit `fab24a8eb1`; a commit with
its text fixes (1.8) follows. Three review rounds. Beyond the plan (3dm):

* a new test, `net/DseCompatTest`: the pure functions of `DseCompat`, the two helpers of cleanup C5 included; the
  release-version test moved there from `DseDialectVersionsTest` on the integration branch;
* `CompatStatusTest` trimmed by method and by assertion: P02's `printsTheDialectPeersAndTheRefusalsInDse6Mode` stands in
  for the integration branch's `printsTheRecordAndTheRefusalsInDse6Mode`, which also asserts the lines of P05 (the
  record), P09 (the SAI pin), P16 (the access controls) and P17 (the non-core traces): each adds its part back, and the
  method is whole again once all four are merged; a new method, `aServerWithoutTheAttributesHasNoCompatibilityStatus`;
  the `requireAuthentication()` call left out, P06 adds it back;
* `CompatStatus` prints only P02's lines, and its description names only them; the MBean, its implementation and
  `NodeProbe` grow with the later patches. P05, P06, P09, P11, P16 and P17, when cut, restore the integration branch's
  content of `CompatStatus` (their lines and their words of the description), `CompatStatusTest` and
  `Dse6ModeSmokeTest` that falls to them; each of those patches says what in a "Restores" item;
* a review fix, made on the integration branch too: for a server without the compatibility attributes,
  `nodetool compatstatus` prints the one line
  `Internode compatibility mode : unknown (this node does not report its compatibility status)`.

The gate, green (JDK 17): `InternodeCompatibilityModeTest` (21 tests), `InternodeCompatibilityModeClientTest` (1),
`InternodeCompatibilityModeToolTest` (1), `Dse6TrieVersionInitialisedEarlyTest` (1), `DatabaseDescriptorRefTest` (1),
`MetadataCollectorDse6Test` (3), `DseTransactionLogsTest` (12), `DseCompatRefusalsTest` (3), `DseCompatTest` (7),
`CompatStatusTest` (7), `Dse6ModeSmokeTest` (2); the `NONE` invariance classes `DatabaseDescriptorTest` (44),
`LogTransactionTest` (49), `MetadataSerializerTest` (8) and `StartupChecksTest` (15); checkstyle and `ant rat-check`.

Its fixes on the integration branch: `32dad18ee3` on `dse-to-cc5-split-fixes`, cleanup C5 with its callers updated
there (`DseDialectVersions`, `DseTlsPorts`, `Dse6SaiVersionPin`, `NodeInspector`), `DseCompatTest` and the
`CompatStatus` guard. It was built on the integration branch at `212662f107` (the merge of 3dn's documents), so
`dse-to-cc5-integration` fast-forwarded to `32dad18ee3`. Green there: P02's gate, `DseDialectVersionsTest` (13),
`DseTlsPortsTest` (8), `Dse6SaiVersionPinTest` (19), `DsePreflightTest` (85) and `CompatStatusTest` (11).
`plan/patches.md` section 6 now allows this: when the integration branch has changed since the split-fixes branch was
last merged, the next split-fixes commit may be built on the integration tip and the integration branch fast-forwarded
to it. The split-fixes branch then holds the integration branch's history, its documents included, so its fixes are
reviewed commit by commit.

`OVERVIEW.md` §8's counts are measured again against `b8bdd16490`, the same way as for 3dn (`git diff --numstat`
without `docs/`, `AGENTS.md` and `.bob/`), since P02's fixes changed the integration code: 151 main files,
+21,493/−539; 479 test files, +49,977/−290; 630 files, +71,470/−829. The changes: groups 2 (`DseCompat`, the yaml
files, `InternodeCompatibilityMode`, the new `DseCompatTest`), 3 (`DseDialectVersions` and its test, the helpers and
their test moved out), 6 (`DseTransactionLogs`) and 13 (`CompatStatus` and its test). `plan/patches.md` records P02 (its
deviations, gate and integration commit), the restores of P05, P06, P09, P11, P16 and P17, 1.8 with the shared-files
table and section 5's script, 7.1, 7.2, section 6 and the status row; stage 15 (a)'s record of the fourth sync gives
the new counts beside its own.

Decision 3do records it.

## 2026-10-28 — P02's texts accurate per patch, `compatstatus` tests split by patch, a label for the series (3dp)

**P02's texts.** P02's text fixes under rule 1.8 of `plan/patches.md` ("Accurate per patch", 3do) landed as
`2a73758d2f`, then `ddc2303024`, which adds a reset of the refusal counters to P02's `DSE_6` method of
`CompatStatusTest`; each was squashed into P02's one commit and force-pushed. PR #78, still a draft like #75 and #77, is
at `ddc2303024`. The sentences of the integration branch that P02 leaves out are now listed under P02 ("Texts restored
by later patches"), by the patch that restores each:

* P09: the SAI sentence of the `internode_compatibility_mode` comment of both yaml files, and the SAI lines of
  `Dse6ModeSmokeTest`;
* P10: the message features refused to a DSE 6 peer, in the javadoc of `DseCompatRefusals`;
* P11: the dialect: the sentence of both yaml files, the `Config` javadoc, the mode's WARN (with its assertion in
  `Dse6ModeSmokeTest`) and two javadocs of `DatabaseDescriptor`, the javadocs of `InternodeCompatibilityMode` and of
  `DseCompat.DSE_DIALECT` and `enabled()`;
* P12: gossip: `InternodeCompatibilityMode`, the javadoc of the `dse_version` property, four javadocs and the
  `dse_version` refusal of `DseCompat` with its assertion in `DseCompatTest`, and in `CompatStatus` and
  `CompatStatusTest` the note of a DSE node known from gossip only;
* P15: the guards and the schema freeze: the javadoc of the `allow_ddl` property, `InternodeCompatibilityMode`, the
  end of the `isDse6CompatibilityMode` javadoc, `DseCompatRefusals`, the class javadoc of `Dse6ModeSmokeTest` and a
  comment of `MetadataCollectorDse6Test`.

So P09 now also touches both yaml files; P10 `DseCompatRefusals`; P11 both yaml files, `Config`, `DatabaseDescriptor`
(the WARN and two javadocs), `InternodeCompatibilityMode` and `DseCompat`; P12 `InternodeCompatibilityMode`,
`CassandraRelevantProperties`, `DseCompat`, `CompatStatus` and `DseCompatTest`; P15 `CassandraRelevantProperties`,
`InternodeCompatibilityMode`, `DatabaseDescriptor`, `DseCompatRefusals`, `Dse6ModeSmokeTest` and
`MetadataCollectorDse6Test`. Those patches have a "Restores what P02 left out" item and their longer file lists, and the
shared-files table names the hunks: `DatabaseDescriptor` and `Config` now have a row each, `CompatStatusTest` and
`Dse6ModeSmokeTest` leave the row of the tests split by method for rows of their own, and `InternodeCompatibilityMode`,
`DseCompat`, `DseCompatRefusals`, `DseCompatTest` and `MetadataCollectorDse6Test` have new rows. Whether P15 restores
"chosen by the guards" (the integration wording) or keeps P02's "chosen by the callers", which also covers the refusals
of P07, P10 and P14, is put to the owner (`plan/patches.md` 7.2.2). The `dse_version` refusal of the integration branch
ends in an ambiguous "or 'none'"; P12, the patch that restores that text, rewords it on both sides.

**The `compatstatus` tests split by patch.** `CompatStatusTest.printsTheRecordAndTheRefusalsInDse6Mode` on the
integration branch asserted the lines of five patches together, so P05, P09, P16 and P17 would each have had to add
their assertions back to one method. `f7ea1c46e7` on `dse-to-cc5-split-fixes` (test code only, built on the integration
branch at `6a7280c6e4`, which fast-forwarded to it) splits it into one method per patch:
`printsTheDialectPeersAndTheRefusalsInDse6Mode` (P02, byte for byte as in the PR), `printsTheRecordInDse6Mode` (P05),
`printsTheSaiVersionPinInDse6Mode` (P09), `printsTheAccessControlCheckInDse6Mode` (P16) and
`printsTheNonCoreTracesInDse6Mode` (P17), each resetting the state it checks and restoring it and the mode afterwards.
In `Dse6ModeSmokeTest` the SAI assertions move to the helper `assertSaiVersionPinned(cluster, out)`, called at the end
of the `DSE_6` test; P09 adds the helper, its call and the SAI property. Green: `CompatStatusTest` (15 tests, was 11),
`Dse6ModeSmokeTest` (2), checkstyle-test; on P02, `CompatStatusTest` (7) and `Dse6ModeSmokeTest` (2). Two review rounds.
Rule 1.8, the entries of P05, P09, P16 and P17, the shared-files table and section 5 now say that each patch adds its
own method, that the former method is not re-created, and which three methods still assert the lines of sibling patches,
the known conflict points: `printsModesAndPeerVersions`, `printsTheRefusalsByReason` and
`attributesOfAnEarlierServerBuildAreUnknown`. A fourth, `aDseNodeKnownFromGossipOnlyWithoutTheMode`, mixes P05, P11, P12
and P16, which are on one chain, so it does not conflict. The review of this round found a fifth:
`printsDseLoneWriteGrants`, P06's, also asserts that its line comes after P11's "DSE peers" line, which P06 cannot carry
and P11 cannot add back; P06 drops those two assertions on the integration branch too (`printsTheRefusalsByReason`
asserts that order already), its "To do" item.

**A label for the series.** The owner, verbatim: "can you please mark each PR of this series with a GH label ? I will
use that label to check the status of the porting to origin". The label `dse6-split` was created on
github.com/eolivelli/cassandra and put on #75, #77 and #78; every later PR of the series gets it when opened.
`plan/patches.md` records the rule in section 4 and in 7.1 (item 7), and section 8 gives the query:
`gh pr list -R eolivelli/cassandra --label dse6-split --state all`.

**Status.** P02's PR is open at `ddc2303024`; P03 is in progress, its branch `dse6/p03-dse-local-keyspaces` being cut.

`OVERVIEW.md` §8's counts are measured again against `b8bdd16490`, the same way as for 3do, since the split changed
the integration test code: 479 test files, +50,050/−290 (was +49,977); 630 files, +71,543/−829. The main files are
unchanged (151, +21,493/−539). The changes: group 13 (`CompatStatusTest`, +552) and group 14 (`Dse6ModeSmokeTest`,
group total +6,950).

Decision 3dp records it.

## 2026-10-28 — P03 opened, the wording of the refusal counters decided, P04 in progress (3dq)

**P03 opened.** Draft fork PR #79, label `dse6-split`, branch `dse6/p03-dse-local-keyspaces` on `main-5.0` at
`b8bdd16490`, one commit `ef9ab28d88`. Three review rounds. Beyond the plan (3dm):

* a new test, `schema/DseLocalKeyspacesTest` (3 tests): the two keyspaces load from `system_schema` and stay out of the
  keyspaces that own token ranges, of the `repair_admin` tables, of the default keyspace of the range-to-endpoint map
  and of the effective ownership, and the filtered list is the distributed list itself once they are dropped;
  `LocalStrategy` is still refused for any other name; the names are compared exactly. The plan gave P03 no test of the
  `Schema` filter and of the loading from `system_schema`, since `DseSchemaLoadTest` joins P17;
* new code: `StorageService.getEffectiveOwnership(null)`, what `nodetool status`, `ring` and `describecluster` use
  without a keyspace, compares the replication settings of `Sets.difference(getNonLocalStrategyKeyspaces().names(),
  REPLICATED_SYSTEM_KEYSPACE_NAMES)` instead of those of `getUserKeyspaces()`, so a DSE local keyspace alone no longer
  makes the effective ownership "meaningless". Without such keyspaces the set is the one `getUserKeyspaces()` gave. A
  13th call site, and a behaviour outside `DSE_6`: `plan/patches.md` 1.2's row of P03 names it. DSE's
  `EverywhereStrategy` keyspaces still make it "meaningless", as before (the open point of stage 4 now says so);
* texts: the javadocs of `SchemaConstants.DSE_LOCAL_STRATEGY_KEYSPACE_NAMES` and `Schema.isRefusedLocalStrategyKeyspace`
  no longer refer to the internode compatibility mode ("whatever the configuration of the node", "until an operator
  drops them"), and the comment of `Schema.setDistributedKeyspaces` states its ordering guarantee correctly (for a
  keyspace being added; while one is dropped, the filtered list may name it a moment longer).

The gate, green (JDK 17): `DseLocalKeyspacesTest` (3 tests), `StorageServiceDrainTest` (1),
`PendingRangeCalculatorServiceTest` (2), `SchemaTest` (5), `StorageServiceServerTest` (20), in-JVM `ring.BootstrapTest`
(7); also `StorageServiceGossipTest` (11), `SchemaKeyspaceTest` (11), `StatusTest` (2), `TokenAllocationTest` (9);
checkstyle, checkstyle-test and `ant rat-check`. Reverting the `SchemaArgsParser` change, the default keyspace of the
range-to-endpoint map and the effective-ownership change, one at a time, each fails the new test; the other swaps are
covered by reading only. Rule 1.8: P03 leaves out no text of the integration branch, so no later patch restores
anything for it.

Its fixes on the integration branch: `031262ddbe` on `dse-to-cc5-split-fixes` (the new test, `getEffectiveOwnership`,
the rewordings), built on the integration branch at `623eb5b853` (the merge of 3dp's documents), so
`dse-to-cc5-integration` fast-forwarded to `031262ddbe`. Tested there, `DseSchemaLoadTest` (4) included. The runbook
and its reference describe the effective ownership of none of `nodetool status`, `ring` and `describecluster`, and the
preflight tool reads none of it, so no sentence of theirs changes.

**The wording of the refusal counters.** `plan/patches.md` 7.2.2, decided 2026-10-28 by the plan's owner-delegate, not
by the owner, who may still overrule it: (b). The class javadoc of `DseCompatRefusals` says "chosen by the callers" on
both sides, since P07, P10 and P14 also count refusals there and are not guards; P15 does not restore "chosen by the
guards". The integration branch, which still says "the guards", takes P02's word through the next commit on
`dse-to-cc5-split-fixes`, whichever patch it is for (P04's, the patch now being cut), or by a commit of its own for P02
if P04 has none, before P15 is cut in any case: an exception to the rule of one commit per patch, and an open item of
`plan/patches.md` section 6, closed when that commit lands. 7.1 records the decision, and the rows of P15 in P02's
"Texts restored by later patches", in P15's entry and in section 8 say what P15 restores.

**Status.** P03's PR is open at `ef9ab28d88`; P04 is in progress, its branch `dse6/p04-nodes-import` being cut on
`dse6/p02-flag`, with cleanup C7 (the import marker names `.imported-by-hcd-<host id>` and `.hcd-import-marker.tmp`).

`OVERVIEW.md` §8's counts are measured again against `b8bdd16490`, the same way as for 3dp, since P03's fixes changed
the integration code: 151 main files, +21,499/−540; 480 test files, +50,280/−290; 631 files, +71,779/−830. The changes:
group 7 (`Schema`, main +198/−10; `DseLocalKeyspacesTest`, tests 4 files, +1,015/−3) and group 10 (`StorageService`,
main +854/−23); group 7's risk now names the effective ownership of `nodetool status`, `ring` and `describecluster`.
`plan/patches.md` records P03 (its deviations, gate and integration commit), 1.2's row, the summary's note on the size
estimates, the shared-files table, P02's "Texts restored by later patches" and P15's entry, section 4 (#79 carries the
label), section 6, 7.1, 7.2.2 and the status rows of P03, P04 and P15; `plan/stages.md` the decision, stage 15 (a)'s
counts and stage 4's open point on the effective ownership.

Decision 3dq records it.

## 2026-10-28 — P04 opened, a DSE node started without the mode left as it is, the import marker renamed (3dr)

**P04 opened.** Draft fork PR #80, label `dse6-split`, branch `dse6/p04-nodes-import` on `dse6/p02-flag`, one commit,
pushed as `7b3f0f804b` on `ddc2303024`. Later the same morning P01 to P04 were pushed again with the same trees, only a
trailing blank line gone from their commit messages: P01 `6ee0b0901e`, P02 `995026f296`, P03 `ae25dee2ce`, P04
`26c0f352e5`; `plan/patches.md` names both ids. Seven review rounds. The files exactly as planned: `CC4NodesFileReader`
(+293/−4), `CC4UpgradeNodesPersistence` (+513/−4), the new `DseNodeWorkloads` (+58), the new `CC4NodesFileReaderDseTest`
(+1,187, 44 tests), `CC4UpgradeNodesPersistenceTest` (+45) and the new `DeferredSyncPersistence` (+88). Beyond the plan:

* `CC4NodesFileReaderDseTest` also leaves out its `DseCompat` and `EndpointMessagingVersions` imports, which join P11
  with the two methods that call `DseDialectVersions.seed` (`dse6ModeImportsTheMixedPhaseFilesOfTwoDataCenters` and
  `importedDsePeersAreSeededAtTheDialect`), the `DsePeers.reset()` line of `tearDown` and the `DsePeers` and
  `DseDialectVersions` imports; it has a new method, `dse6ModeImportsTheMixedPhaseFilesOfOneDataCenter` (the mixed DSE
  6.8.65 files of one data center), and `readsPeersOfBothVersions` is split into `readsPeersOf6865` and
  `readsPeersOf6926`;
* `CC4NodesFileReader.createCC4ObjectMapper` and `holdsNoPeer` stay package-private and `DseNodeWorkloads.CASSANDRA`
  stays, for P22 and P17;
* the bugs the review found and P04 fixes: an interrupted DSE write was read before its recovery (the import is now
  stale as soon as a `.old` backup exists); the peers import was skipped after the local import ran again; a damaged
  marker (invalid UTF-8) failed the start (it now reads as stale); a directory under the marker's name gave no clear
  message (the marker write now fails asking to remove it). Also: the marker holds the CRC32 of each file (a marker of
  an earlier build reads as stale once, and the node imports again); a host name in a msgpack string is refused
  instead of resolved; a WARN when a stale marker cannot be removed; the temporary marker removed when the write
  fails; an INFO line when the reload waits for the import's flush.

The gate, green (JDK 17): `CC4NodesFileReaderDseTest` (44), `CC4UpgradeNodesPersistenceTest` (5),
`CC4NodesFileReaderTest` (13), `NodesPersistenceTest` (3), `NodesTest` (17), `StartupChecksTest` (15); checkstyle,
checkstyle-test and `ant rat-check`.

Its behaviour outside `DSE_6`, a new row of `plan/patches.md` 1.2: the reader changes apply in every mode (a
DSE-written file is imported with all its addresses; DSE 6.9's empty peers map is read as no peers instead of failing
the start, with a new INFO line); a msgpack string address must be an IP literal; every load of a CC4 nodes directory
lists it for import markers (a listing failure fails the start; with the flag dropped, a valid marker archives the
directory, a stale one imports again, then archives; without a marker nothing changes).

**A DSE node started without the mode.** Such a start imports DSE's node metadata and archives `nodes/` to
`nodes.migrated`, so a rollback to DSE no longer finds it there (as with a DSE 6.8 node, or a DSE 6.9 node with peers,
before P04). Put to the owner: add a refusal? The owner, verbatim: "Leave as is". No refusal; the effect is
documented. `RUNBOOK.md` and `RUNBOOK-REFERENCE.md`, section 3b step 3: set the mode before the first start, and what
a start without it does (the reference adds that the move happens during the startup checks, so also when the start
fails later, that nothing refuses that start, and that the next `DSE_6` start is refused once that start wrote files
DSE cannot read, appendix A.2). Section 4 step 5, before the rollback's preflight run: if `nodes/local` is missing,
HCD 2.0 started on the node without the mode, and the rollback stops and is reported *(not validated)*. Section 4 does
not cover such a node as written: that start also wrote commit log segments of HCD 2.0's own version and, in every
keyspace, sstables DSE cannot read, which the removal list and the restore of `system` and `system_schema` leave in
place. The reference lists what such a rollback also needs, the move back of `nodes.migrated` (only when `nodes/` is
absent and `nodes.migrated` holds a `local`; DSE and the rollback's preflight run, which reads the data centers from
`nodes/`, both need it) among it. Appendix A.2's refusal of a node that already ran without the mode points there. The
first draft of this round had the operator move the directory back and carry on; the review showed that the rest of
section 4 cannot roll such a node back. These runbook corrections await the upgrade owner's approval (the runbook's
status block, the reference's Header history, `OVERVIEW.md` §6). The lab is no evidence for them: its
`rollback-node.yml` refuses a node whose HCD 2.0 does not write commit log version 7, and restores `nodes/` only after
its preflight run, from `nodes.migrated` or from a copy of its rollback point; that task now moves the directory back
only when `nodes/` is absent (a `mv` onto an existing `nodes/` nested it) and takes the metadata directory from
`cc5_data_dir`, as the task before it does. `plan/patches.md` records the decision in 7.1 (item 8), and puts to the
owner whether section 3b step 1 should also copy DSE's `nodes/` aside, since the snapshot holds only the tables'
sstables, not `<metadata_directory>/nodes` (7.2.3). Appendix A.2 also sends to the upgrade owner a refusal that lists
a commit log segment while `nodes/local` is present (a start without the mode whose move of `nodes/` failed, which
only logs a WARN): section 4 removes no such segment.

**The import marker renamed (C7).** In P04 and on the integration branch: `.imported-by-cc5-<host id>` →
`.imported-by-hcd-<host id>`, `.cc5-import-marker.tmp` → `.hcd-import-marker.tmp`. `RUNBOOK.md` and
`RUNBOOK-REFERENCE.md` name the new ones in section 4's list of the files HCD 2.0 leaves; `PREFLIGHT.md` names neither.
The lab (branch `p04-import-marker-names`, three commits, `0c0a718`, `a60a2c4` and `c158ee4`, its master fast-forwarded
to it): `rollback-node.yml` removes both the new and the old names, since the HCD 2.0 tarballs the lab runs still write
the old ones, and its comment says to keep both until no tarball the lab is used with writes them (dropping the old
names is an open item of `plan/patches.md` section 6); no other lab file checks these names. The second commit is the
`nodes.migrated` task above; the third corrects its comment (a start in `NONE` after the flag drop also moves `nodes/`
to `nodes.migrated`, a valid import marker then archiving it). Tested with `ansible-playbook --syntax-check` and the two
tasks' shell blocks on scratch directories; not run on a lab node. The submodule moves to `c158ee4`. The `pre-cc5-`
snapshot tag is not renamed yet: it belongs to P22 and P25 (and the quarantine directory to P25).

**Texts P17 restores (rule 1.8).** In the class javadoc of `DseNodeWorkloads`, "a node in
`internode_compatibility_mode: DSE_6` only checks them (`Dse6NonCoreTraces`)", and in the two field comments of
`CC4NodesFileReader`, "the DSE 6 mode only checks them (readLocalWorkloads)" and "(readPeerWorkloads)". P04 says
instead what P04 itself does (the readers of `CC4UpgradeNodesPersistence`, "reads them on their own").

**On the integration branch.** `d5d5c0e7c3` on `dse-to-cc5-split-fixes` (the marker names, C1, the review fixes, the
reworded messages and the tests that assert them, `Dse6NonCoreTracesTest` and `Dse6SaiVersionPinTest`, and the
`Dse6RollbackArtefactsTest` javadoc and assertion), built on the integration branch at `b6839b6281` (the merge of 3dq's
documents), so `dse-to-cc5-integration` fast-forwarded to it. Green there (JDK 17): `CC4NodesFileReaderDseTest` (46),
`CC4NodesFileReaderTest` (13), `CC4UpgradeNodesPersistenceTest` (5), `NodesPersistenceTest` (3), `NodesTest` (17),
`DseNodesFilesTest` (6), `Dse6NonCoreTracesTest` (17), `Dse6SaiVersionPinTest` (19), `StartupChecksTest` (15),
`DseFixturesTest` (23), `DsePreflightTest` (85), in-JVM `Dse6RollbackArtefactsTest` (1); checkstyle. `ant rat-check`
there fails on the project's own files without a header, which are not product files and are in no patch (over 4 000,
nearly all of `docs/dse-to-cc5/`; the ant output names the first four: the `.bob` skills' `SKILL.md`, `AGENTS.md`,
`HISTORY.md`): `plan/patches.md` section 6 records it as known. That commit does not port P02's "chosen by the callers"
to `DseCompatRefusals` (the open item of 3dq): P05's commit on `dse-to-cc5-split-fixes` will.

**The wording of 7.1 and 7.2.2.** They said 7.2.2 was "decided by the plan's owner-delegate"; they now say, as does
`README.md`, that it was decided while the patches were being prepared, and that the owner can overrule it. The earlier
records (3dq here and in `plan/stages.md`) stay as written.

**Status.** P04's PR is open at `26c0f352e5`; P05 is in progress, its branch `dse6/p05-startup-checks` being cut on
`dse6/p02-flag`.

`OVERVIEW.md` §8's counts are measured again against `b8bdd16490`, the same way as for 3dq, since P04's fixes changed
the integration code: 151 main files, +21,587/−540; 480 test files, +50,654/−290; 631 files, +72,241/−830. The change:
group 5 (main +1,737/−15, tests +2,554/−0). `plan/patches.md` records P04 (as opened, its behaviour outside `DSE_6`,
gate, integration commit and the texts P17 restores), 1.2's row, the summary's note on the size estimates, C7, the
entries of P11 and P17, the shared-files table, section 4 (#80 carries the label), section 6, 7.1, 7.2.2 and the status
rows of P04 and P05; `plan/stages.md` the decision and stage 15 (a)'s counts; `plan/runbook-sources.md` the sources of
the runbook corrections.

Decision 3dr records it.

## 2026-10-28 — 3dr's runbook corrections approved, a copy of DSE's `nodes/` before the first start, the PR commits' author (3ds)

**The owner's answers** to the two questions of 3dr, verbatim:

* "Do you approve the new runbook text (sections 3b, 4 and appendix A.2, marked as awaiting approval)?": "yes". The
  notes that said 3dr's corrections awaited the upgrade owner's approval are gone: the status block of `RUNBOOK.md`
  lists them with the correction of appendix A.8 as approved the same day; the reference's Header history says
  "Corrected later on 2026-10-28, and approved by the upgrade owner the same day"; `OVERVIEW.md` §6 and `README.md`
  say the same; `plan/runbook-sources.md` marks each 3dr entry "approved by 3ds".
* "DSE's nodes/ directory is not in the pre-upgrade snapshot, so a rollback can end up with no copy of it. Should
  section 3b, step 1 also copy nodes/ aside before the first HCD 2.0 start?": "yes" (`plan/patches.md` 7.2.3, decided;
  7.1, item 9).

**The copy of `nodes/`** *(not validated)*. `RUNBOOK.md` and `RUNBOOK-REFERENCE.md`, section 3b step 1: after the
snapshot and the configuration files, as root, a bash block copies DSE's node metadata directory with `cp -a` to
`<copies>/pre-cc5-<UTC timestamp>/nodes`, `<copies>` an absolute path on the node's own disk outside DSE's data, commit
log, hints, saved caches and metadata directories, apart from section 4's `<quarantine>` (neither inside the other: the
restore block takes a `pre-cc5-<timestamp>` directory in `<quarantine>` for an interrupted restore), the same for every
upgrade of the node; the name is the snapshot's tag, which is not renamed in this round (C7, with P22 and P25). The
block creates the copy readable by root only (`umask 077`), refuses a missing `nodes/local`, and checks the copy
against the original: the listings (path, type, mode, owner and group, and each file's size; a directory's size depends
on the file system and is left out) and `diff -r`; run once more, it compares an existing copy again. DSE still runs
at step 1, so a file it rewrites during the copy fails the check: remove the copy and run the block again; if it
fails again, `nodetool enablebinary`, `nodetool clearsnapshot` of the step's snapshot and the copy removed, then stop
and report (a snapshot left behind would count as an earlier upgrade later). The reference says why the copy is taken
at the snapshot (it matches the `system` tables the rollback restores) and that the backups and temporary files of an
interrupted DSE write (`local.old`, `peers.old`, `local.txn`, `peers.txn`) are copied too. Way back 4 removes the copy
with the snapshot. Section 3b step 3 now says that section 4 step 5 puts the copy back.

**The rollback** *(not validated)*. Section 4 step 5, now as root, when `<metadata_directory>/nodes/local` is missing
(HCD 2.0 started without `DSE_6` and moved the directory to `nodes.migrated`): a second bash block takes the copy of the
newest `pre-cc5-<timestamp>` snapshot (the one the restore uses), moves what HCD 2.0 left next to it, never deleted
(`nodes/`, if there, to `<copies>/<snapshot>/nodes.left-by-hcd`; `nodes.migrated` to
`<copies>/<snapshot>/nodes.migrated`), puts the copy back with `cp -a` and checks it the same way. After a failed or
differing copy back, the operator removes the metadata directory's `nodes/` (a copy of the copy) and runs it again, the
moves being skipped then. Then, at every rollback, `dsepreflight` in its default mode, as way back 3 runs it, must
report no `SSTABLE_FORMAT` and no `COMMITLOG_VERSION` but one that counts only version 7. 3dr's text stopped every
rollback of a node without `nodes/local` because its start without the mode "also wrote files DSE cannot read", but a
start without the mode that has every other setting of section 3b step 3, the SAI pin of section 2 included
(`storage_compatibility_mode: HCD_1`, the `bb` pin, `uuid_sstable_identifiers_enabled: false`), writes commit log
version 7, `bb` sstables and numeric identifiers (`CommitLogDescriptor.currentStorageVersion`), which section 4 handles,
so the rollback goes on once `nodes/` is back. The check runs at every rollback because such a start can also leave
`nodes/local` in place (a failed move only logs a WARN); a node in `DSE_6` passes it. It sees the sstables' data file
names and the commit log versions only, not SAI files written without the pin (the reference says so). The rollback
stops and reports only without a copy, or when the check finds such a file (the reference says what such a rollback also
needs). The reference's move back of `nodes.migrated` is gone: the copy is the one source. The check at every rollback
goes beyond the owner's answer (a new step on the validated path) and awaits the upgrade owner's approval, as does the
change of appendix A.2 below (`plan/patches.md` 7.2.4; the status block, the Header history, `OVERVIEW.md` §6 and
`README.md` say so). Appendix A.2, the refusal of a node that already ran without the mode, follows: the files it lists
are the ones section 4 does not remove and the check stops on, so it is now always stopped and reported (the approved
text of 3dr rolled back a node whose `nodes/local` was present and whose list held no commit log segment; that rollback
would now stop at the check), and it points to the copy when `nodes/local` is missing. Appendix A.4 restores unreadable
node files from the copy, not from the snapshot, which holds none. 3dr's notes in `plan/runbook-sources.md` that such a
start writes a segment above version 7 are corrected there. Two texts of the code that the copy makes inaccurate (the
javadoc of `checkDse6Artefacts`, P05; the "restore them from the pre-upgrade snapshot" of `Dse6NonCoreTraces`, P17) are
open items of `plan/patches.md` section 6.

**The lab** (branch `nodes-copy-rollback` from `origin/master`, one commit `f340880`, its master fast-forwarded to it):
`upgrade-node.yml` copies DSE's `metadata/nodes` with `cp -a` to `<rollback point>/nodes` right after the snapshot
`pre-cc5-<up_ts>` and the creation of the rollback directory (named after the same `up_ts`), with the runbook's check;
on a failure it undoes the attempt (the snapshot cleared, the rollback directory removed, `nodetool enablebinary`) and
stops before the drain. The separate copies of `local` and `peers` are gone, and DSE's metadata directory comes from
`dse_data_dir`. `rollback-node.yml`, right after the drain and stop, before its `dsepreflight --paxos-rollback` (which
reads the data centers from `nodes/`), as the runbook orders it: when `nodes/local` is missing, the runbook's moves and
the copy back, from the rollback point; without a copy (a rollback point of an earlier version of the playbook) or on
any other failure the play stops with HCD 2.0 drained and nothing restored, as the runbook stops and reports (the
message names `-e lab_rollback_discard_commitlog=true` for the rerun); a rerun finds `nodes/local` and changes nothing.
Then, at every rollback, it runs the runbook's `dsepreflight` check as a report only (its `SSTABLE_FORMAT` and
`COMMITLOG_VERSION` findings shown, the play going on), so that the next lab rollback shows whether a node in `DSE_6`
passes it. Its two fall-backs (`nodes.migrated` moved back, the copied `local` and `peers`) are removed, the runbook
having neither. The check does not stop the lab's rollback: its storage mode is asserted (commit log version 7) and
`upgrade-node.yml` always sets the `bb` pin, numeric identifiers and the SAI pin. Tested:
`ansible-playbook --syntax-check` of both playbooks with the vagrant inventory, and both shell blocks, extracted from
the playbooks, on scratch directories (the copy; an existing copy; no `local`; a file changed during the copy; the
put-back with `nodes/` absent, with a `nodes/` without `local` and `nodes.migrated`; a rerun; no copy; a name taken; a
failed copy back and its rerun; a put-back changed during the copy; the copy and the put-back with the copy on another
file system), as a non-root user; the report-only check by the syntax check only (not run anywhere yet); the runbook's
two blocks, extracted from both files (identical), the same way; no VM was run. The submodule moves to `f340880`.

**The PR commits' author.** On 2026-10-28 the owner asked, verbatim: "Please amend all the dse6-split commits so that
the git author is enrico.olivelli@ibm.com". P00 to P04 were rewritten with the same trees, the author now
`Enrico Olivelli <enrico.olivelli@ibm.com>`, the committer unchanged; the rewrite added a trailing blank line to each
commit message (each now ends with an empty line; the earlier commits did not). The new heads: P00 `024e4b5ff7`, P01
`6ee0b0901e`, P02 `995026f296`, P03 `ae25dee2ce`, P04 `26c0f352e5`; P01 to P04's are the heads 3dr recorded as re-pushed
with "only a trailing blank line gone": that record is wrong on both counts (the author changed, and a blank line was
added, not removed), and is corrected here. `plan/patches.md` section 4 makes it a rule (every PR commit has that
author, checked before each push), 7.1 item 10 records the request, and the status rows of section 8 name the rewrite.

**The owner's Bob skill.** The owner, verbatim: "FYI I have pushed a new Bob skill in the integration branch that will
allow me to sync the PRs in eolivelli with datastax/cassandra": `.bob/skills/dse6-pr-sync`, commit `3f7e444818` on
`dse-to-cc5-integration` (the owner's, author `enrico.olivelli@ibm.com`). `plan/patches.md` section 4 says that the port
of the PRs to `datastax/cassandra` is done with it. A fix of it is in progress at the owner's request, verbatim: "please
fix the skill and push" (base `main-5.0`, the author checked per PR, stacked PRs, the matching of merged PRs).

Decision 3ds records it.

## 2026-10-28 — P05 and P06 opened, every PR titled `HCD-608: …`, 7.2.4 approved, the PR sync skill fixed (3dt)

**`HCD-608: ` on every PR.** The owner, verbatim: "All the PR titles and commit messages should start with HCD-608,
because that's the umbrella ticket for the initiative, when you have time please fix all the current dse6-split
patches and follow this pattern for all the patches related to this initiative". The title of every PR of the series
and the subject of every commit of those PRs is now `HCD-608: <patch title>` (`plan/patches.md` section 4, and the note
above section 2's summary); the commits of `dse-to-cc5-split-fixes` and of the integration branch keep their form. The
PRs were retitled, and P00 to P05 rewritten with the same trees (P00 `4769ec8a41`, P01 `76f1ba1b2e`, P02 `e55812f7b5`,
P03 `93d626976f`, P04 `bbb3661e1b`, P05 `f199f07b5c`); P06 was opened with that subject. That rewrite, like the one of
3ds, left trailing blank lines in the messages; later the same day the messages of P00 to P06 went through
`git stripspace`, again with the same trees, and were force-pushed with a lease: P00 `86c8705c39`, P01 `db3552a989`,
P02 `3f8cc78756`, P03 `ee9089be56`, P04 `244879399b`, P05 `e24b7f7efd`, P06 `2ab06cc0f8`. No message ends with an empty
line any more: 3ds's note that each one does is outdated, and corrected in `plan/patches.md` section 4 (HISTORY's 3ds
stays as written). Checked: each pair of heads has the same tree, every subject starts with `HCD-608: `, and the author
of every commit is `Enrico Olivelli <enrico.olivelli@ibm.com>`.

**7.2.4 approved.** Asked to approve, or not, the two runbook changes written beyond the owner's "yes" of 3ds (the
`dsepreflight` check of section 4 step 5 at every rollback, and appendix A.2's refusal of a node that already ran
without the mode always stopped and reported), the owner, verbatim: "Approve both". `plan/patches.md` 7.1, item 11;
7.2.4 decided. The notes that they awaited approval are gone: the status block of `RUNBOOK.md` says that they "were
approved the same day"; the reference's Header history says "Corrected a last time on 2026-10-28, and approved by the
upgrade owner the same day"; `OVERVIEW.md` §6 and `README.md` say the same; `plan/runbook-sources.md` marks the 3ds
entries "approved by 3dt". Both stay *(not validated)*.

**The PR sync skill.** The owner's request of 3ds, "please fix the skill and push", is done: `fa9a69efa5` on
`dse-to-cc5-integration` (author `enrico.olivelli@ibm.com`, seven review rounds), which changes the skill's `SKILL.md`
and its script. Base `main-5.0` everywhere; the author checked on the PR's own commits only (`--check <n>`); the next
step of each PR decided by the script; stacked PRs ported only while the lower one is open on `origin`, with its branch
as base; origin PRs matched in every state; after the lower origin PR is merged, a rebase onto `origin/main-5.0` and a
push with a lease, the one force-push the skill makes. The owner confirmed its three choices, verbatim: "1. yes drafts
stay draft 2. yes 3. yes": a draft eolivelli PR opens a draft origin PR; new commits on top of an open origin PR are
pushed as a fast-forward after consent (`UPDATE`); the restack of an origin PR after a lower branch changed is left to
the owner (an `OWNER` line, which the skill never runs). Porting needs the gh token authorized for the datastax
organization's SAML single sign-on; without it the skill reads `datastax/cassandra` without authentication and refuses
to port, update or retarget. `plan/patches.md` section 4 and 7.1, item 13.

**The first port.** With the fixed skill, P00 was ported the same day: `datastax/cassandra#2733`, the same title, head
`86c8705c39`, base `main-5.0`, which the owner marked ready for review. The fork PR #75 got the comment "Ported to
datastax/cassandra: https://github.com/datastax/cassandra/pull/2733" and the label `dse6-ported-to-origin`, which the
skill puts on every ported PR (`plan/patches.md` section 4, the status row of P00).

**P05 opened.** Draft fork PR #81, label `dse6-split`, branch `dse6/p05-startup-checks` on `dse6/p02-flag`, one commit:
pushed as `ca39c518a0` on `995026f296`, rewritten as `f199f07b5c` and `e24b7f7efd` (above). The files as planned, 967
production and 1 249 test lines; six review rounds. Beyond the plan:

* `EndpointMessagingVersions.assume` is left out, for P11, with its only caller, the dialect seed of the handshake;
  `MessagingService.isInstantiated` stays P15's, as planned;
* code added in review, on the integration branch too: `DsePeersRecord.parseEntry` (an entry is an IP address with
  port, never resolved), `DsePeersRecord.unparsedEntries` (the lines that are not, reported by `getDsePeersOnRecord`
  and refusing a `NONE` start), `DsePeersRecord.persistOn` (the write takes its executor);
  `StartupChecks.writeUpgradeMarker` with `UpgradeMarkerWrite` (a WARN when the marker's content cannot be written, an
  ERROR when the file is absent); a failed load of the record can be retried;
* a fix of the plan: the plan gave P11 "the other `DsePeers` methods" of `DsePeersRecordTest`; there are none, its one
  `DsePeers` method being `gossipedDseVersionsReachTheRecordAtTheDialect`, which joins P12 with its helper
  `gossipNetVersion`.

Its behaviour outside `DSE_6`, 1.2's row extended: `checkSSTablesFormat` visits the same files and gives the same
refusals (a new test pins it); `checkDsePeersWithoutFlag` refuses a `NONE` start while the marker or a non-empty
record exists, and fails closed (a marker whose presence cannot be checked, or a record that cannot be read, refuses
too, naming the file and the override); `nodetool compatstatus` prints one more line, "DSE 6 peers on record: not
maintained (internode_compatibility_mode NONE)" (padded as the other lines), and the MessagingService MBean has the
attribute `DsePeersOnRecord`, empty; nothing else changes. The gate, green (JDK 17): `Dse6StartupChecksTest` (33),
`DsePeersRecordTest` (12), `CompatStatusTest` (8), `StartupChecksTest` (15), `MessagingServiceTest` (23) and P02's
gate; checkstyle, checkstyle-test and `ant rat-check`. Texts P11 and P12 restore (rule 1.8): the parts of the class
javadoc of `DsePeersRecord` on the handshake (P11) and on gossip (P12), the class javadoc of `DsePeersRecordTest`
(P11), a clause of the class javadoc of `Dse6StartupChecksTest` and a comment of `DsePeersRecordTest` (P12);
`CompatStatusTest.aDseNodeKnownFromGossipOnlyWithoutTheMode` is extended by P11, P12 and P16 in turn. The open item of
3ds on the javadoc and message of `checkDse6Artefacts` (the `bb` pin outside the mode; a snapshot that holds no
`nodes/`) stays open, in P05's entry too: the PR is open, so the fix is a follow-up commit on it, owed before the PR
leaves draft, with its port on `dse-to-cc5-split-fixes`. The one on
`Dse6NonCoreTraces` stays with P17.

**Two gaps found when P05 was cut**, put to the owner:

* the WARN of `plan/stages.md` stage 2, "no DSE peers found, the mode can be dropped" (a `DSE_6` start with no DSE
  peer known), is implemented in no patch and not on the integration branch. The owner, verbatim: "P12 is fine". New
  code of P12, in the patch and on the integration branch (7.1, item 14; stage 2 notes it). Found while recording
  this: the periodic status WARN of `DseUpgradeGuards` (P15) already says, once no DSE peer is left, "no peer speaks
  the pre-4.0 dialect any more and none is on record; once every node runs this software, drop the mode and delete
  the upgrade marker", quoted by the reference's appendix A.9 as the cue for section 5; P12's entry says that its WARN
  must not contradict that line, and that the owner may judge that line enough when they see P12's PR;
* the drain window: the record is written on the non-periodic tasks executor, which a drain shuts down at its end, so
  a change recorded in the last moments before messaging stops may not reach the file (documented in
  `DsePeersRecord`; the peer enters the record again when it is next seen). A final synchronous write needs a hook in
  `StorageService.drain`. The owner, verbatim: "a later patch is okay". The only patch that changes
  `StorageService.drain` is P03 (its two `Keyspace.distributed()` lines), which is on `main-5.0` and cannot call
  `DsePeersRecord`; the item goes to P15, which is above P05, changes `StorageService` already, depends on
  `DsePeersRecord` and holds the operational code of the upgrade (7.1, item 15; P15's entry).

**On the integration branch, P05.** `fcbe601220` on `dse-to-cc5-split-fixes` (C1, C6 of the EC2 WARN, the reworded
refusals, the review fixes of `DseUpgradeMarker`, `DsePeersRecord`, `StartupChecks` and `CompatStatus`, the new and
stronger tests), built on the integration branch at `fa9a69efa5`, which fast-forwarded to it. It also gives the class
javadoc of `DseCompatRefusals` P02's "chosen by the callers" (7.2.2: (b)), which closes that open item of
`plan/patches.md` section 6. Tested there, as its message lists, with `Dse6UpgradeGuardsTest`,
`DseDialectVersionsTest`, `Ec2SnitchTest`, `Dse6ReadGuardTest`, `Dse6SchemaExchangeTest`, `DseSchemaLoadTest` and the
in-JVM `Dse6GuardsTest` among them.

**P06 opened.** Draft fork PR #82, label `dse6-split`, branch `dse6/p06-auth-index` on `dse6/p02-flag`, one commit:
pushed as `47c1dab625` on `e55812f7b5`, its subject already `HCD-608: …`, then as `2ab06cc0f8` on `3f8cc78756`, the
same tree. The production files as planned, 819 production and 1 792 test lines; five review rounds and a security
check, clean. Beyond the plan:

* `auth/ResourcesTest` (+17): `unknownResourceTypesAreNullNotErrors` (`Resources.tryFromName`), moved there from
  `CassandraAuthorizerDseRowsTest`;
* `Dse6IndexClassesTest` without `searchIndexIsRefusedInDse6ModeWhateverTheProperties` and its helper (P17);
* `CassandraAuthorizer.loneDseWriteGrantsSource` without its branches by mode, which P16 restores with the scans of
  `Dse6AccessControlCheck`;
* code added in review, on the integration branch too: in `DSE_6`, `REVOKE MODIFY` also removes a literal `MODIFY` (DSE
  6.8.65's and 6.9.26's form of an explicit `GRANT MODIFY`, below) that the `LOCAL_ONE` read may miss; the read of
  `GRANT` and `REVOKE` leaves the list of lone grants alone and logs nothing; `NoopIndex` depends on every column of a
  multi-part target, its messages saying "on target X" or "with no target"; a foreign resource name that fails to parse
  is no grant (fail closed). New tests: `rowsWrittenByDse6865`,
  `scansRecordTheSourceAndACompleteOneForgetsWhatItDidNotFind`, `modifyWithOneDseNameReadsAsModify`,
  `grantAndRevokeDoNotReportTheLoneNameTheyRead`, `ignorePropertyWithoutTheModeIsUnchanged`.

Its behaviour outside `DSE_6`, 1.2's two rows extended: `REVOKE MODIFY` on a data resource also removes DSE's
`UPDATE` and `TRUNCATE` when the row holds them (a client warning and an INFO line when the role did not hold
`MODIFY`); `GRANT` and `REVOKE` on a row with a null permissions set no longer throw a `NullPointerException`; DSE's
`RESTRICT` column is not read, so a DSE restriction is not enforced (documented); DSE 6.8's SAI class name is an alias
of `StorageAttachedIndex` in every mode; `IndexMetadata.validate` accepts an unknown custom index class when
`cassandra.index.unknown_custom_class.ignore` is set; `nodetool compatstatus` prints one more line. The gate, green
(JDK 17): `CassandraAuthorizerDseNamesTest` (3), `CassandraAuthorizerDseRowsTest` (18), `CassandraAuthorizerDse6Test`
(4), `Dse6IndexClassesTest` (6), `CompatStatusTest` (9), `ResourcesTest` (5), and `CassandraAuthorizerTest`,
`CustomIndexTest`, `SecondaryIndexManagerTest` and seven other classes of auth and indexes (the PR body lists them);
checkstyle, checkstyle-test and `ant rat-check`. The "To do" of 3dp is done: the two assertions of
`printsDseLoneWriteGrants` on P11's line are dropped on the integration branch too.

Texts later patches restore (rule 1.8), listed under P06 and in each patch's entry: P14 (the javadoc of
`maintainsResourceIndex` on DSE's `system_auth` definition and on the index created at the first `NONE` start; the
class javadoc of `CassandraAuthorizerDse6Test`), P15 ("(with `allow_ddl`)" in the javadoc of `grant`; the freeze
comments of two tests), P16 (the branches of `loneDseWriteGrantsSource`, the texts naming `Dse6AccessControlCheck`,
the MBean javadoc, a `CompatStatus` comment, source strings of two tests), P17 (a clause of the `NoopIndex` javadoc,
the search-index lines, the end " (the DSE_6 startup checks refuse it)" of the `NONE` refusal, the search method of
`Dse6IndexClassesTest`), P22 ("for the DSE 6 preflight inspection" in three javadocs; the class javadoc of
`CassandraAuthorizerDseNamesTest`). A "To do" of P17: the WARN of a `NoopIndex` in `DSE_6` says to drop the index
"before switching internode_compatibility_mode back to NONE", the `NONE` refusal that it "must be dropped on DSE before
the upgrade"; P17 aligns the two.

**DSE's `REVOKE MODIFY`, observed.** When P06 was opened, what a DSE node's `REVOKE MODIFY` removes from a row holding
`UPDATE` and `TRUNCATE` had not been observed (the javadoc of `grant` says so; `plan/patches.md` 7.2.5). An experiment
the same day, on one DSE 6.8.65 node and one DSE 6.9.26 node, with identical results: `GRANT MODIFY` stores a literal
`MODIFY` (with DSE's deprecation warning, "The permission MODIFY is deprecated and has been replaced with the UPDATE,
TRUNCATE permissions"); `REVOKE MODIFY` removes only a literal `MODIFY` and leaves the pair (warning: the role "was not
granted MODIFY"); `REVOKE UPDATE` and `REVOKE TRUNCATE` never touch `MODIFY`; the pair comes (on a table) from
`GRANT ALL`, the creator's permissions, or a `GRANT UPDATE` and a `GRANT TRUNCATE` (both exist and store the name
alone); `LIST` shows the names as stored; a lone `UPDATE` allows inserts and not truncation, a lone `TRUNCATE`
truncation and not inserts. So the documents' "DSE 6.8.65 stores `GRANT MODIFY` as `UPDATE` + `TRUNCATE`" (decision 3f
of 2026-09-26) is wrong: the pair seen on the first DSE 6.8.65 lab cluster came from the creator's permissions,
`GRANT ALL` or two separate grants. Asked whether P06 should then write a literal `MODIFY` in `DSE_6` or keep the pair,
the owner, verbatim: "Keep the pair" (`plan/patches.md` 7.1, item 16). P06 keeps writing `UPDATE` + `TRUNCATE` for
`GRANT MODIFY` in `DSE_6`; a `MODIFY` granted so can be revoked only on HCD 2.0, whose `REVOKE MODIFY` removes `MODIFY`,
`UPDATE` and `TRUNCATE`, or on DSE with `REVOKE UPDATE` and `REVOKE TRUNCATE` (DSE's `REVOKE MODIFY` leaves the pair,
and the role keeps inserts and truncate). A follow-up commit on P06's PR corrects the code texts the experiment
contradicts (the comment of `DSE_UPDATE`, the javadoc of `grant`), with its port on `dse-to-cc5-split-fixes` (an open
item of P06's entry; PR #82's body repeats the same claims and is corrected with it).

**The user-facing texts corrected, awaiting approval.** As 3ds did for the runbook, the corrections are written now and
marked as awaiting the upgrade owner's approval (`plan/patches.md` 7.2.6). `SECURITY.md`, section 2's table: the row of
the pair now says that DSE 6.8 and 6.9 store the creator's permissions and `GRANT ALL` as the pair (and that a
`GRANT UPDATE` followed by a `GRANT TRUNCATE` leaves it), that DSE's `GRANT MODIFY` stores `MODIFY` itself, that an
upgraded node's `REVOKE MODIFY` removes `MODIFY` and the pair while DSE's removes only a literal `MODIFY` (its former "a
revoke on either product revokes everywhere" is gone), and, as what to do, how to revoke a `MODIFY` granted through an
upgraded node despite the ban on `GRANT` and `REVOKE` during the upgrade (once the upgrade is complete, `REVOKE MODIFY`;
after a rollback to DSE, `REVOKE UPDATE` and `REVOKE TRUNCATE`) and how to narrow a literal `MODIFY` on DSE before the
upgrade (`REVOKE MODIFY`, then a grant of the one to keep, which this software drops as a lone grant). Only the table
level was tested (and the creator's permissions on a keyspace, from P01's DSE 6.8.65 fixture), and the texts claim no
more. Its "Known" list of open items says the same, and its "Still open" on `GRANT UPDATE` alone is answered (it exists
on both releases). `RUNBOOK-REFERENCE.md`, "Security first", item 2, the same in short, with a line of its Header
history; the status block of `RUNBOOK.md` names that correction as awaiting approval; `RUNBOOK.md`'s own text, that the
pair is read as `MODIFY`, holds and is unchanged. `plan/runbook-sources.md` gives the sources. The earlier records
(`HISTORY.md` of 2026-09-26, `plan/stages.md` 3f and the lab M1 notes of stage 9, `collect/REVIEW-ROUND3.md`) stay as
written.

**On the integration branch, P06.** `3a0f434853` on `dse-to-cc5-split-fixes`, built on the integration branch at
`b4a137c694` (the merge of 3ds's documents). Meanwhile the owner had pushed `63b6c1d63d`, "Add DSE 5.1 support
feasibility report" (`docs/dse-to-cc5/REPORT-DSE51-SUPPORT.md`), to the integration branch, so the split-fixes branch
was merged into it, `ff43ae87d1`, a merge commit, instead of a fast-forward. The report is on the integration branch
only. It is the owner's, and it stays where the owner put it: `dse-to-cc5` does not get it (`plan/patches.md` section 6).

**Status.** P05's and P06's PRs are open, at `e24b7f7efd` and `2ab06cc0f8`; P07 is in progress, its branch
`dse6/p07-view-sstables` being cut on `dse6/p02-flag`. P00 is ported to `origin` (above).

`OVERVIEW.md` §8's counts are measured again against `b8bdd16490`, the same way as for 3dr, since P05's and P06's fixes
changed the integration code: 151 main files, +21,749/−541; 481 test files, +51,231/−290; 632 files, +72,980/−831. The
change: group 3 (main +57, tests +132), group 5 (main +29/−1, tests +51), group 8 (main +53, tests +207 and one file
more, `ResourcesTest`), group 11 (main +12, tests +181), group 13 (main +11, tests +6). `plan/patches.md` records P05
and P06 (as opened, their behaviour outside `DSE_6`, gates, integration commits, the texts later patches restore), the
rule of section 4, the note above section 2's summary, the entries of P11, P12, P14, P15, P16, P17 and P22, the
shared-files table, section 6 (the commits, the closed item, the owner's report), 7.1 (items 11 to 16), 7.2.2, 7.2.4,
the new 7.2.5 (answered) and 7.2.6, the first port, and the status rows of P00 to P07, P12, P15 and P17;
`plan/stages.md` the decision and stage 2's WARN; `plan/runbook-sources.md` the approval, the counts and the sources of
the corrections on `MODIFY`; `SECURITY.md`, `RUNBOOK-REFERENCE.md` and `RUNBOOK.md`'s status block those corrections.

Decision 3dt records it.

## 2026-10-29 — P07 to P09 opened, 7.2.6 approved, P05 restacked on P04, the patch number in the PR titles (3du)

**7.2.6 approved.** Asked to approve, or not, the corrected texts on how DSE stores `MODIFY` and how to revoke one
granted in `DSE_6` (3dt), the owner, verbatim, on 2026-10-28: "Approve" (`plan/patches.md` 7.1.17; 7.2.6 decided). The
notes that they awaited approval are gone: `SECURITY.md` (the row of the pair and the "Known" item say "and approved by
the upgrade owner the same day"), the reference's "Security first" item 2 (its note removed) and its Header history
("Corrected after a test on DSE 6.8.65 and 6.9.26, on 2026-10-28, and approved by the upgrade owner the same day"),
`RUNBOOK.md`'s status block, `OVERVIEW.md` §6, `README.md`, `plan/runbook-sources.md`.

**The wording of a lone grant.** Asked, on 2026-10-28, whether the warning of a lone `UPDATE` ("so the role loses
inserts, updates and deletes") and the documents should narrow it to what the DSE experiment of 3dt tried (a lone
`UPDATE` allowed inserts), the owner, verbatim: "no need to change the docs to add that level of detail, INSERTs are not
much different than UPDATE or DELETE" (7.1.18). The warning stays as it is; `SECURITY.md`'s "Known" item now says that a
lone `UPDATE` allows writes, that is inserts, updates and deletes, but not truncation, and a lone `TRUNCATE` truncation
but not writes (its "other statements were not tried" removed), and the row of the pair that after DSE's `REVOKE MODIFY`
the role can still write and truncate. The row's citation "(the runbook's "Security first", item 4)", written by 3dt, is
now "(runbook, "Security first", item 4)": check (a) of `tools/check-runbook-split.sh` failed on the first form. 3dt's
HISTORY entry and P06's record of the experiment in `plan/patches.md` keep "inserts", which is what was tried.

**P06's second commit.** `dd4e0e3e85` on PR #82, "HCD-608: DSE 6 compatibility: DSE's GRANT MODIFY writes the name
MODIFY, not UPDATE and TRUNCATE" (four review rounds): texts only, behaviour unchanged. The comments and javadoc of
`CassandraAuthorizer` and `CompatStatus` and the test comments no longer say that DSE 6.8 stores `GRANT MODIFY` as the
pair and a literal `MODIFY` is DSE 6.9's form; the javadoc of `grant` states how a `MODIFY` granted in the mode is
revoked. In every mode two texts change, with their tests: the INFO line of the pair read as `MODIFY` and the warning of
a `REVOKE MODIFY` that removes a lone name ("Revoked <name> (a DataStax Enterprise permission), granted alone to role
'<role>' on <resource>, which this software did not honour"). The first commit's message still carries the wrong
claim; the second's corrects it, and both stay (the PRs are squash-merged on `datastax/cassandra`). PR #82's body was
corrected. On the integration branch: `13ff7f38fe` on `dse-to-cc5-split-fixes`, which also corrects the javadoc of
`Dse6AccessControlCheck` and a comment of its test, and words its two warnings on lone `UPDATE` or `TRUNCATE` grants
"…, DataStax Enterprise permissions: this software has MODIFY only, …" where they said "written by DataStax Enterprise"
(the test constant `DROPPED` follows); merged as `888ed3cdd3`, a merge commit, since the integration branch had merged
3dt's documents (`abd5805b19`). P06's open item of 3dt is closed.

**P07 opened.** Draft fork PR #83, label `dse6-split`, branch `dse6/p07-view-sstables` on `dse6/p02-flag`, opened on
2026-10-28 with `37ead6fb6f` (seven review rounds). Beyond the plan: the tests `DseViewHiddenColumnCatalogTest` (the
catalog-only methods of `DseViewWireFormatTest`, moved on the integration branch too, where `DseViewWireFormatTest`
keeps `aCatalogThatCannotBeReadRefusesTheViewData`) and the in-JVM `Dse6ViewStartupTest`, both new; code added in
review, on the integration branch too: rows of a DSE view sstable without the hidden cell get
`LIVENESS_WITHOUT_HIDDEN_CELL`, an expired liveness older than any write; the catalog reads only DSE's table id
`2461e8b28f6a31a1ac7230b9cd9c6ca5`, other ids skipped with a WARN; `FSError` and `AssertionError` are caught at the
catalog's load; no DSE row path for static rows. 1.2's row of P07 extended: in every mode `SerializationHeader` resolves
an unknown `.` column of a view through `DseViewHiddenColumns.resolve` (an INFO line per view; the other kinds refused
with a DSE-specific `UnknownColumnException`); `SerializationHeader.make` and `SSTableWriter.Builder` drop the column;
`UnfilteredSerializer` takes the new path only for such headers; a partial stream or a scrub writes the expired
liveness, so the sstable written has the smallest minimum timestamp until it is compacted (less purged, no whole expired
sstable dropped, wider timestamps); the startup check returns at once outside `DSE_6`.

The first commit assumed four facts about DSE that P01's view fixture did not show. Asked, the owner chose to check them
on a new fixture from local DSE runs: "Yes, local DSE fixture" (7.1.19). The second commit, `3265fd93e0` (five review
rounds), adds the sstables DSE 6.8.65 and DSE 6.9.26 wrote for a view whose base table has other regular columns, one
flush per kind of base update, and for a view of DSE's old format, with DSE's `system_schema.hidden_columns`, what DSE
answered, its `sstabledump` and `sstablemetadata` (`test/data/dse-compat/sstables/dse-6.8.65-mv-updates/` and
`dse-6.9.26-mv-updates/`, 177 files each, and a section of the fixtures' README), read by the new
`DseViewUpdatesFixtureTest` (6 tests). (a) DSE writes the hidden cell in every update of a live view entry: holds. (b)
DSE orders the hidden column as this software orders columns: holds (the javadoc's example corrected: `"-x"` sorts
before `.v`). (c) A DSE view sstable none of whose rows has the hidden cell does not name the column: false, in the safe
direction: DSE's header always names every regular column of the view, so a row DSE wrote without the hidden cell reads
as dead unless another sstable has its live hidden cell; no code change. (d) A view of DSE's old format has no row in
`system_schema.hidden_columns`: holds, with a view created by a DSE node started with
`-Dcassandra.mv.create_legacy_schema=true` (`version` 0 in `system_schema.views`); DSE refuses to create a view of the
new format while a node runs a release before DSE 6.7 or is not a DSE node. The fixtures are in P07, not with the other
DSE fixtures in P01, so that the opened patches stacked on P01 are not restacked. `DseViewUpdatesFixtureTest` fails by
design, with a message, once the rows of the fixture with a long TTL expire, in May 2036. The collection answer A21
(Q21.04) said that `hidden_columns` lists only views of the "legacy format", the opposite of (d) with the fixture; a
dated correction note follows that part of the answer, which is left as written (the precedent: A10's correction of
2026-10-03). The second commit also rewords the texts of P07 that justified the startup check by the exchange of view
data with DSE 6 nodes, which P07 does not do (rule 1.8, decided while the patch was prepared, not by the owner): they
describe reading DSE's view sstables and DSE's catalog, and P20 restores them.

P07 as opened has 984 production and 2 150 test lines, besides 354 fixture files and 131 lines of README. Its gate,
green (JDK 17): `DseViewUpdatesFixtureTest` (6), `DseViewHiddenColumnsTest` (10), `DseViewHiddenColumnCatalogTest` (7),
in-JVM `Dse6ViewStartupTest` (1), `SerializationHeaderTest` (5), `cql3.ViewTest` (22), `cql3.ViewComplexTest` (16),
`UnfilteredSerializerTest` (4), and, with the first commit, the other cql3 view tests, `ViewBuilderTaskTest` and in-JVM
`Dse6ModeSmokeTest`; checkstyle, checkstyle-test, `ant rat-check`. On the integration branch: `f0b3a45ce2` (C1, the
review fixes, the tests) and `4afe9872c5` (the fixture, its test and the javadoc facts, keeping the integration branch's
wording of the texts the PR rewords), on `dse-to-cc5-split-fixes`, the integration branch fast-forwarded to each. Texts
later patches restore (`plan/patches.md` P07's entry and each patch's): P20 (the view-wire texts of
`SerializationHeader`, `UnfilteredSerializer` with its condition `else if (header.isForSSTable())`,
`DseViewHiddenColumns`, `DseViewHiddenColumnCatalog` with its two refusals and its log lines, the comments of
`CassandraDaemon` and `Instance`, the tests asserting them, the test's former name
`startupRefusesTheViewsWhoseDataCannotBeExchanged`), P15 (the schema freeze in the catalog's javadoc, the class comments
and the import with the mode off of three tests, `DseViewHiddenColumnCatalogTest` among them), P23 (a clause of the
javadoc of `requiredHiddenColumn` on the preflight). The integration branch's `Dse6ViewStartupTest` also sets the SAI
property `cassandra.sai.latest.version=aa`, which P09's pin needs for a start in `DSE_6`; the restore was meant for P09,
but P09 is not on P07's chain, so it goes to P22, the first patch of the graph with P07 and P09 below it. P07 is merged
before P09 in the waves, so from P09's merge to P22's that test fails on `main-5.0`: put to the owner as 7.2.8 ((a) keep
P22, (b) P07 as a join of P09, which then restores it, (c) P07 sets it already). Open in P07's entry: the fixtures'
README says "no build hash recorded" for the lab cluster's DSE 6.8.65 while the new section records the build the local
DSE 6.8.65 node logged; and an idea for later, the `version` column of DSE's `system_schema.views` for the startup
check.

**P08 opened.** Draft fork PR #84, label `dse6-split`, branch `dse6/p08-commitlog-hints` on `dse6/p02-flag`, one commit,
`122f18c75a`, opened on 2026-10-28 (seven review rounds; the data safety checked: a crash between the steps can deliver
hints twice, never lose them, given the best-effort sync of the directory). 1 148 production lines (the plan said 860)
and 3 090 test lines: the review added behaviour to `DseHintsConverter`, on the integration branch too. A hint naming a
column unknown here is dropped and counted, with a WARN naming the columns, where it failed the whole file at every
start; content that cannot be converted has its own WARN, saying that the conversion fails the same way at every start
(the node starting all the same), apart from the WARN of a write or delete error, retried at the next start; a WARN
names the hints of a host not in the ring; empty DSE files are deleted; the companions of DSE files that are gone are
deleted at every run; a file gone before its conversion is counted. The summary line now reads "…, {} gone before their
conversion, {} left in place after a failure; … ({} for a host not in the ring, {} for an unknown table, {} for an
unknown column, {} expired)", and each file's INFO line gains "{} for an unknown column". The WARN of `HintsDispatcher`
for unacknowledged hints cannot fire until P11; `DseHintsAcknowledgementTest` and its helper `HintMessages` join P10. No
behaviour outside `DSE_6` (1.2's new row). A reviewer proposed converting a DSE hints file cut short up to the cut; the
owner, verbatim, on 2026-10-29: "Keep all-or-nothing" (7.1.20). The gate, green (JDK 17): `DseHintsConversionTest` (61),
`DseReplayedSegmentTest` (8), `DseCommitLogReplayTest` (16), `CommitLogSegmentManagerCDCTest` (12), `DseHintsFileTest`
(8), `DseHintsContentTest` (3), `BatchCommitLogTest` (1440), `GroupCommitLogTest` (1332), `CommitLogSegmentHandlerTest`
(4), `CommitLogUpgradeTest` (4), `HintsCatalogTest` (5), `HintsServiceTest` (8), `HintsDescriptorTest` (11),
`HintsDispatcherTest` (3); checkstyle, checkstyle-test, `ant rat-check`. On the integration branch: `164fb26700` on
`dse-to-cc5-split-fixes`, the integration branch fast-forwarded to it (the in-JVM `Dse6HintsConversionTest` follows the
reworded lines). It also took P08's wording of two texts of `DseCommitLogReplayTest`, which P13 (the sentence on the
in-JVM `Dse6RollbackArtefactsTest`) and P15 (the schema freeze in the javadoc of `createFixtureSchema`) restore on both
sides.

**The hints lines in the runbook.** The runbook's section 3b step 4 and appendix A.10, and the reference's section 3b
steps 3b and 4 and appendix A.10, now quote the conversion as P08 logs it: the summary with `0 for an unknown column`
(and, in the reference, `G gone before their conversion`), the hints dropped for an unknown column among the lost writes
for F3, and the new WARNs: the hints dropped for a host not in the ring (section 3b step 0 stops on such a file, so
report it) and for an unknown column, a file whose content cannot be converted (a restart does not help: stop the
upgrade and report it, P7 failing while the file is there), an empty DSE file or a companion file that could not be
deleted (P7 fails while a `-Statistics.hints` companion is there), a hints directory that could not be listed, for DSE
hints files or for the companions of those gone; step 4 accepts no WARN of the conversion but those of dropped hints;
the lookup table of appendix A has a row for the dropped hints. Among the causes of a file that cannot be converted is a
compressed DSE hints file (DSE's `hints_compression` set), which the converter refused before P08's review too, and
which neither section 1 nor the preflight looks for: put to the owner with the correction (7.2.7, option (b), a check in
section 1). The reference's appendix A.3 also quotes the lone-grant WARN of `Dse6AccessControlCheck` as `13ff7f38fe`
words it. Marked as a correction awaiting the upgrade owner's approval (inline in the reference, the status block of
`RUNBOOK.md`, the reference's opening note and Header history, `OVERVIEW.md` §6, `README.md`; `plan/patches.md` 7.2.7);
not validated, the lab's builds logging the earlier line.

**The lab.** `ansible/playbooks/tasks/upgrade-cluster-node.yml` parsed the summary line with a regular expression that
the new line no longer matches. Lab commit `c0dbad7`: the regular expression has the two new counts as optional groups,
so it reads the old line, which the HCD 2.0 tarballs the lab runs write, and the new one, an old line counting 0 for the
counts it lacks (the messages print n/a for them); hints dropped for an unknown column count as lost writes, with those
of a host not in the ring and of an unknown table; with `lab_accept_dropped_hints=true` the two WARNs naming dropped
hints are left out of the WARN check, the lost hints being accepted, and without it they fail the gate, which also
catches hints dropped by a start that stopped before its summary; the left-in-place check, the messages, the comments on
a file whose content cannot be converted and the header of `upgrade-cluster.yml` follow. Tested with `ansible-playbook
--syntax-check` and by running the assert task, with its variables, on sample logs of both forms (14 cases: clean, lost
hints refused and accepted with `lab_accept_dropped_hints=true`, another WARN still refused, a file left in place, an
old and a new summary in one window, no summary, a drop WARN without a summary or followed by a clean summary of a later
start); not run on a lab cluster. The submodule points at it.

**P05 restacked on P04.** On 2026-10-29, decided while the patches were being prepared, not by the owner, who can
overrule it: PR #81's base is `dse6/p04-nodes-import`, its head `6e0f8fc39e`, the same P05 content (the files of P04 and
P05 are disjoint), so that P09, which needs P04 and P05, has one base. The chain is P01 → P02 → P04 → P05 → P09; P09 and
P11 no longer have a join on P04 (`plan/patches.md` sections 2 and 3, the merge waves). The combination was not built at
the restack; the worker of P09 builds it. P05's open item of 3ds (the `checkDse6Artefacts` javadoc and message) is still
open: the PR has one commit.

**The patch number in the PR titles.** The owner, verbatim, on 2026-10-29: "let's add to the PR title also the sequence
number of the patch (P01, P02...), not in the commit message. please update them now" (7.1.21). Every PR title is
`HCD-608: [Pnn] <patch title>`; the commit subjects stay `HCD-608: <patch title>`. The nine open PRs were retitled the
same day (#75 `[P00]`, #77 `[P01]`, #78 `[P02]`, #79 `[P03]`, #80 `[P04]`, #81 `[P05]`, #82 `[P06]`, #83 `[P07]`, #84
`[P08]`); `plan/patches.md` section 4 has the rule and its check. The title of P00's port, `datastax/cassandra#2733`,
was not changed: the owner ports with the skill, which matches an origin PR by its head branch first (not checked here,
the gh token not being authorized for the datastax organization's single sign-on).

**P09 opened.** Draft fork PR #85, `HCD-608: [P09] DSE 6 compatibility: SAI on-disk version pinned to the DSE release`,
label `dse6-split`, branch `dse6/p09-sai-pin` on `dse6/p05-startup-checks` (P05 on P04), one commit, `ac5c1a2c3f`,
opened on 2026-10-29; three review rounds. The base was built first and `StartupChecksTest` (15),
`CC4NodesFileReaderDseTest` (44) and `Dse6StartupChecksTest` (33) ran green on it. The files as planned, 490 production
and 639 test lines. Changed in review, on the integration branch too (`fe3d4a2b43` on `dse-to-cc5-split-fixes`, built on
`164fb26700`, the integration branch fast-forwarded to it): the javadoc of `Dse6SaiVersionPin` records the rollback to
DSE 6.9.26 with the pin at `ca` as observed (A34: the index files kept, not rebuilt), where it said that run was still
owed; "as in the in-JVM tests whose old nodes are HCD 1.2" is now "as on a node that never ran DSE"; the refusal no
longer cites the runbook; a new test checks that the version pinned for each DSE release names the SAI files of its
fixture sstables. Behaviour outside `DSE_6` (a new row of 1.2): `nodetool compatstatus` prints
`SAI version pinned           : not checked (internode_compatibility_mode NONE)` and the MBean attribute
`DseSaiVersionPin` is null; nothing is read or checked. The gate, green (JDK 17): `Dse6SaiVersionPinTest` (20),
`StartupChecksTest` (15), `Dse6StartupChecksTest` (33), `CompatStatusTest` (9), in-JVM `Dse6ModeSmokeTest` (2);
checkstyle, checkstyle-test, `ant rat-check`. Texts later patches restore: P11 (the dialect sentence after the SAI one
in both yaml files, the dialect clause of the WARN asserted by `Dse6ModeSmokeTest`), P15 (the freeze clause of the class
javadoc of `Dse6ModeSmokeTest`); the words of P06, P11, P16 and P17 in the description and class javadoc of
`CompatStatus` come after P09's. P09 does not restore the SAI property of P07's `Dse6ViewStartupTest` (P22, 7.2.8).

**Status.** P05 to P09 are open (#81 on P04 at `6e0f8fc39e`; #82 at `dd4e0e3e85`; #83 at `3265fd93e0`; #84 at
`122f18c75a`; #85 on P05 at `ac5c1a2c3f`). `OVERVIEW.md` §8's counts are measured again against `b8bdd16490`, the same
way as for 3dt, since the fixes of P06's second commit, P07, P08 and P09 changed the integration code: 151 main files,
+22,117/−541; 838 test files, +57,008/−290; 989 files, +79,125/−831. The change: group 1 (354 fixture files, +3,769 with
the README), group 4 (main +73, tests +1,316 and two files more), group 6 (main +293, tests +518), group 8 (main +5,
tests +7), group 11 (main −2, tests +19), group 13 (main −1), group 14 (tests +148 and one file more); 442 binary files
(210 more). `plan/patches.md` records P06's second commit, P07 and P08 as opened (beyond the plan, behaviour outside
`DSE_6` in 1.2, gates, integration commits, the texts later patches restore), the restore items of P11, P13, P15, P20,
P22 and P23, P05's restack (sections 2 and 3, P05's and P09's entries), P09 as opened (its 1.2 row, gate, integration
commit, the texts P11 and P15 restore), P13's "After" column without P04 and P05, the PR title rule (section 4), section
6 (the commits, the lab), 7.1 (items 17 to 21, and the decisions made while the patches were prepared), 7.2.6 decided,
the new 7.2.7 and 7.2.8, and the status rows of P05 to P09; `plan/stages.md` the decision; `plan/runbook-sources.md` the
approval, the hints lines' sources and the counts; `collect/answers/A21-keyspaces-and-auth-followup.md` its correction
note.

Decision 3du records it.

## 2026-10-29 — P08 on P09, P10 opened, 7.2.7 approved with a hints check, 7.2.8 closed, the PR sync skill (3dv)

**P08 restacked on P09.** On 2026-10-29, decided while the patches were being prepared, not by the owner, who can
overrule it: PR #84's base is `dse6/p09-sai-pin`, its head `01722bd817`, the same P08 content (the diff of the commit is
identical to `122f18c75a`'s; P08 touches none of the files of P04, P05 and P09), so that P10, which needs P08 for
`DseHintsAcknowledgementTest` and continues the network chain above P05, has one base. The chain is P01 → P02 → P04 →
P05 → P09 → P08 → P10; P06 and P07 stay on P02, P00 and P03 on `main-5.0`. P10's join on P08 is gone, and so is P08
from P13's "After" column; in the merge waves P08 moves from the second wave to the third, after P09
(`plan/patches.md` sections 2 and 3, risk 7.3.5). The combination was not built at the restack; P10's worker built it
(`ant realclean jar build-test` on `01722bd817`) and ran `DseHintsConversionTest` (61), `DseCommitLogReplayTest` (16),
`DseHintsFileTest` (8), `Dse6SaiVersionPinTest` (20) and `Dse6StartupChecksTest` (33) on it, green.

**7.2.7 approved, with a check of `hints_compression`.** Asked to approve, or not, the runbook's hints lines of 3du
((a) approve; (b) approve, and also have section 1 check that DSE's `cassandra.yaml` does not set `hints_compression`,
with a preflight finding in a later patch), the owner, verbatim, on 2026-10-29: "Approve + add the check"
(`plan/patches.md` 7.1.22; 7.2.7 decided). The notes that the hints lines awaited approval are gone: the status block of
`RUNBOOK.md` says that the correction of 2026-10-29 "was approved the same day, with a check of DSE's
`hints_compression` added to section 1 at the upgrade owner's request (not validated)"; the reference's opening note
drops its clause on the corrections awaiting approval, its inline marks read "*(… not validated.)*" or "*(Not
validated.)*", and its Header history says "Corrected on 2026-10-29, and approved by the upgrade owner the same day",
with a new line, "Corrected again on 2026-10-29, at the upgrade owner's request", for the check; `OVERVIEW.md` §6,
`README.md` and `plan/runbook-sources.md` follow.

The check, in the runbook's section 1, "Required DSE release", next to the line on `hint_window_persistent_enabled`:
"Leave `hints_compression` unset in DSE's `cassandra.yaml`: HCD 2.0 cannot convert a compressed DSE hints file (appendix
A.10). On every node, `grep -nE '^\s*hints_compression:' /etc/dse/cassandra/cassandra.yaml` must print nothing. If it
prints a line, remove that key and the indented lines below it with the changes of step 2b, and, as root, run
`touch /root/hints-uncompressed-since` on that node between DSE's stop and its start of step 2b: DSE then writes its
hints uncompressed, but the files written before keep their compression. Before item 0, on each such node, with every
node up, wait until
`find <hints_dir> -name '*-v*.hints' ! -name '*-Statistics.hints' ! -newer /root/hints-uncompressed-since` prints
nothing (DSE delivers those files), then `rm /root/hints-uncompressed-since`; if one stays, report it to the upgrade
owner. Do not set the key again during the upgrade *(not validated)*." Step 2b of the order of work lists
`hints_compression` with `hint_window_persistent_enabled: false` and repeats the marker and the wait, and section 3b,
"Expected load", adds it to the hints settings not to change during the upgrade. The reference gives the why: P08's
converter refuses a DSE descriptor with parameters ("its descriptor has parameters … (compression or encryption), which
the conversion does not support"), so a compressed file stays in place with the WARN that its content cannot be
converted, at every start, and P7 fails while it is there; a DSE hints file records its compression in the parameters of
its own header (A06, Q06.06, read in DSE's source), so a file keeps the compression it was written with and DSE reads it
as written. The files written before the restart must all be delivered before the first upgrade: section 3b step 0 waits
only for the files for DSE nodes on the node being upgraded, so a compressed file still held on a DSE node for a node
upgraded meanwhile would be kept by DSE until its own upgrade and left for HCD 2.0. That DSE opens its new files with
the setting of its last start is inferred from that format and from Cassandra's hints code; DSE was not run with the
setting (the lab's DSE 6.9.26 nodes logged `hints_compression=null`). Appendix A.10 of both files says that such a file
was written while `hints_compression` was set (the reference adds that section 1 rules it out); `PREFLIGHT.md` section 6
has a row for the key, which the tool does not read; Appendix R a row for the new paragraph. The preflight finding that
option (b) named is new code of P22, on both sides, whether it blocks or warns being P22's to settle. Checked with
`tools/check-runbook-split.sh`.

**7.2.8 closed.** Decided on 2026-10-29 while the patches were being prepared, not by the owner, who can overrule it:
(c). P07's third commit, `33233102af` on PR #83, "HCD-608: DSE 6 compatibility: the DSE view startup test runs with the
SAI on-disk version of DSE 6.8", sets `cassandra.sai.latest.version` (an existing property of `main-5.0`) to `aa` in the
in-JVM `Dse6ViewStartupTest`, with a neutral comment that names no later patch ("the SAI on-disk version is pinned to
aa, the one DSE 6.8 writes, as on a node upgraded from DSE 6.8"), so that the test keeps passing once P09 is merged. On
the integration branch, `e7cffb093c` on `dse-to-cc5-split-fixes`, built on `072ec925ee` (the merge of 3du's documents),
which the integration branch fast-forwarded to, makes its comment, which cited P09's startup check, identical to P07's.
Nothing is restored in P22 (P07's, P09's and P22's entries). A small fix is open on P07: when the class setup of
`DseViewHiddenColumnCatalogTest` fails before it sets `allowDdl`, its `@AfterClass` method `restoreDdlFreeze` throws a
`NullPointerException`, a second, misleading error; a null check, in P07 and on the integration branch, the next time
P07 is touched.

**P10 opened.** Draft fork PR #86,
`HCD-608: [P10] DSE 6 compatibility: pre-4.0 message codec, payload serializers and the read guard`, label `dse6-split`,
branch `dse6/p10-codec` on `dse6/p08-commitlog-hints`, one commit, `4cc064840c`, opened on 2026-10-29; three review
rounds. The files as planned: 28 production files, +1 460/−106, and 14 test files, +4 648/−50. It uses P02 and P08 only;
it stacks on P04, P05 and P09 only to keep the chain linear. Left out, for later patches: the pre-4.0 hunk of
`ReadResponse` that builds its iterator with `DseViewWireFormat.columnFilterFor`, and the `dseViewHiddenColumns`
argument of `ColumnFilter`'s deserialization of the columns (P20); the test
`Dse6RefusedVerbTest.refusedWhenSerializedOnAConnectionAtVersion11`, which needs a connection at version 11 and is the
test of `OutboundConnection.onRefusedForPre40Peer`, the refusal of a request queued before the peer's version was known
(P11, whose entry now says so); the gossip verbs of `V11SerializationAuditTest` (P12). Behaviour outside `DSE_6`, a row
of its own in 1.2: none on the wire or in behaviour; on paths that cannot be reached without the mode, below 4.0 the
`Message` codec entry points and `InetAddressAndPort.Serializer` throw an `AssertionError` even with assertions
disabled, a message whose verb has no serializer of its own (`REQUEST_RSP`, `INTERNAL_RSP`, `UNUSED_CUSTOM_VERB`) is
sized and written with the serializer of its callback's request, and `Message`, `Mutation` and `CounterMutation` hold
one more reference, null without the mode. Changed in review, on the integration branch too: `DataLimits` keeps its base
ordinals and errors outside the dialect; the inference of a pre-4.0 message's size refuses impossible lengths with
`Invalid pre-4.0 message: <what> <value>` and fails an oversized message before it is buffered; the guard returns before
iterating when the mode is off; a nested group of conditions without `OR` is named "a nested group of conditions in the
WHERE clause"; three new tests and two extended. New texts: the refusal of an SAI optimizer option, "a nested group of
conditions in the WHERE clause", "Invalid pre-4.0 message: <what> <value>". The gate, green (JDK 17): `MessageTest`
(14), `V11SerializationAuditTest` (18), `Dse6RefusedVerbTest` (2), `DseForwardFromCaptureTest` (7),
`DseForwardToCaptureTest` (14), `ForwardingInfoTest` (2), `MutationVerbHandlerForwardingTest` (9), `ColumnFilterTest`
(23), `DataLimitsTest` (4), `BlockingReadRepairTest` (13), `Dse6ReadGuardTest` (9), `Dse6EndpointGroupingTest` (1),
`DseHintsAcknowledgementTest` (8), `ReadCommandTest` (24), `ReadResponseTest` (8), `RowFilterTest` (2),
`RangeCommandIteratorTest` (3), in-JVM `MessageForwardingTest` (1), and for `NONE` invariance `MessagingServiceTest`
(23), `ConnectionTest` (11) and `ProxyHandlerConnectionsTest` (5); checkstyle, checkstyle-test, `ant rat-check`. On the
integration branch: `5cb1a69636` on `dse-to-cc5-split-fixes` (the cleanups and the review fixes), built on `e7cffb093c`,
which the integration branch fast-forwarded to; tested there with P10's gate, `FramingTest`, `DseHandshakeTest` and the
in-JVM `Dse6DialectSmokeTest`. Texts later patches restore (rule 1.8, listed in P10's entry and in each patch's): P11
(the sentence of the class javadoc of `Dse6RefusedVerbTest` on a message refused when it is serialized, with the test
and its fixtures; "handshake and" in a comment of `InetAddressAndPort.Serializer.serialize`), P12 ("but the gossip
verbs", the skip of the gossip verbs, their payloads, imports and the helper `endpointState` in
`V11SerializationAuditTest`), P13 (a sentence of `BlockingReadRepairTest` on the mixed-mode in-JVM tests), P15 (the
schema-freeze comment of `V11SerializationAuditTest`; the guards and the periodic status line in the class javadoc of
`DseCompatRefusals`, already under P02). The plan's file list of P10 named "the two `checkReadCommand` calls" of
`StorageProxy`; it now names `checkReadCommands(group.queries)` (single-partition reads) and `checkReadCommand(command)`
(range reads).

**The PR sync skill for the whole series.** The owner, verbatim, on 2026-10-29: "can you please update the skill that
syncs the PRs from eolivelli to datastax to allow to port all the PRs and handle the stacking ?", then "I also want PRs
on datastax/cassandra to be labeled with a dse-to-hcd2 label", and "I have already created the label in
datastax/cassandra" (`plan/patches.md` section 4, 7.1.23). In progress. The design: the eolivelli fork is the source of
truth, the `dse6/*` branches of `datastax/cassandra` and the bases of the origin PRs mirror it; the skill shows one
plan for the whole series and asks for one consent for it; it restacks the `dse6/*` branches on `datastax/cassandra`
with `--force-with-lease`, and, after a lower PR is squash-merged on `datastax/cassandra`, rebases the stack above it
and pushes it to `datastax/cassandra` and to the eolivelli fork; every origin PR gets the label `dse-to-hcd2`, the ones
already ported included (P00's `datastax/cassandra#2733`). This reverses the owner's answer 3 of 3dt ("the restack of
an origin PR after a lower branch changed is left to the owner"), at the owner's request. When this was recorded the
new skill was not on the integration branch yet (its last change there is still `fa9a69efa5`).

**The ports, found when this round was recorded.** On 2026-10-29 the owner ported P01 to P10 to `datastax/cassandra`,
as draft PRs with the fork PRs' titles and heads, each on the origin branch of its base: #2736 (P01), #2737 (P02),
#2738 (P03), #2739 (P04), #2740 (P05), #2741 (P06), #2742 (P07, head `33233102af`), #2743 (P09), #2744 (P08, base
`dse6/p09-sai-pin`) and #2745 (P10, base `dse6/p08-commitlog-hints`); the fork PRs have the comment "Ported to
datastax/cassandra: <link>" and the label `dse6-ported-to-origin`. Every origin PR of the series, #2733 included,
carries the label `dse-to-hcd2` (read through the unauthenticated REST API, the gh token not being authorized for the
datastax organization's single sign-on).

**Status.** P08 (#84 on P09 at `01722bd817`), P09 (#85 at `ac5c1a2c3f`) and P10 (#86 on P08 at `4cc064840c`) are
open, as are P00 to P07; P11 is next. `OVERVIEW.md` §8's counts are measured again against `b8bdd16490`, the same way as
for 3du, since P07's follow-up and P10's fixes changed the integration code: 151 main files, +22,182/−541; 838 test
files, +57,155/−289; 989 files, +79,337/−830. The change: group 3 (main +1), group 4 (main +41, tests +141 and one
deleted line fewer), group 6 (tests one line fewer), group 10 (main +23, tests +7); P07's comment changes no count.
`plan/patches.md` records the restack (sections 2 and 3, P08's, P09's and P10's entries, risk 7.3.5, 7.4), P10 as
opened (its 1.2 row, what it leaves out, the review changes, the gate, the integration commit, the texts P11, P12, P13
and P15 restore, the file list's `checkReadCommands(group.queries)`), the restore items of P11, P12, P13, P15 and the
additions of P20, P11's test of `OutboundConnection.onRefusedForPre40Peer`, P07's third commit and open item, P22's
new code, two rows of the shared-files table, section 4 (the skill's new design, the ports, the title and label
lists, the authors), section 6 (the commits), 7.1 (items 22 and 23, and the decisions made while the patches were
prepared), 7.2.7 and 7.2.8 decided, and the status rows; `plan/stages.md` the decision; `plan/runbook-sources.md` the
approval, the sources of the check and the counts; `RUNBOOK.md`, `RUNBOOK-REFERENCE.md`, `PREFLIGHT.md`, `OVERVIEW.md`
and `README.md` the approval and the check.

Decision 3dv records it.

## 2026-10-29 — the PR sync skill pushed, P11, P12, P13 and P18 opened, two structural problems of the split (3dw)

**The PR sync skill.** On the skill of 3dv, the owner, verbatim, on 2026-10-29: "You can push the skill, I will test it
from Bob". `bbd29b2307` on `dse-to-cc5-integration`, "Extend dse6-pr-sync Bob skill: sync the whole series in one plan,
restack origin branches" (the integration branch fast-forwarded from `3c5c9f9a52`; one review round, its 23 findings
fixed or answered; a second round and a fresh run against the real repositories skipped at the owner's request). The
design as implemented: each PR's next step is a set of actions joined by `+` (`PORT`, `UPDATE`, `RESTACK`, `BASE`,
`ORIGIN_LABEL`, `LABEL`, `RETARGET`), `SKIP` marking the PRs above a `STOP` or an `OWNER`; `--plan` writes one plan
script for the whole series, `~/.cache/dse6-pr-sync/plan-<id>.sh`, with one consent, which runs once, expires after two
hours and re-checks every SHA, base and state before it writes; `RETARGET` rebases the whole stack above a PR
squash-merged on `datastax/cassandra`, fast-forwards the fork's `main-5.0`, pushes the stack to the fork, changes the
base of the fork's PR, then pushes to `datastax/cassandra` and changes the origin PR's base, one atomic push per
repository with leases. Four questions were put to the owner: (1) is the fast-forward push of the fork's `main-5.0` in
`RETARGET` right; (2) is a stop between the push to the fork and the base change of the fork's PR, ending in an `OWNER`
line with the command to run, right; (3) a `STOP` PR inside a stack that `RETARGET` rebases: restack it later, or skip
the whole stack; (4) should the mock harness, kept out of the repository, be committed. The owner, verbatim, the same
day: "1. OK 2. OK 3. it's fine, no change to the skill 4. please commit the tests for the skill" (`plan/patches.md`
7.1.24). The suite is `629b55a21a`, "Add the mock test suite of the dse6-pr-sync Bob skill", under
`.bob/skills/dse6-pr-sync/test/` (`test.py`, `fakegh.py` and a README): 23 scenarios against two local bare repositories
and a fake `gh` and `curl`, never GitHub, 169 checks at its last run; the same commit prints the author problem of the
status table as it is, where it printed "BAD: BAD AUTHORS". Both commits have the author `enrico.olivelli@ibm.com`. The
owner tests the skill from Bob; section 4 of `plan/patches.md` no longer has it in progress.

**P11 opened.** Draft fork PR #88, `HCD-608: [P11] DSE 6 compatibility: pre-4.0 handshake and legacy framing with DSE 6
peers`, label `dse6-split`, branch `dse6/p11-handshake` on `dse6/p10-codec`, one commit, `874b36252f`, opened on
2026-10-29; five review rounds. 37 files, +6 309/−90 (27 production and configuration files, +2 072/−62; 10 test
files, +4 237/−28). Beyond the plan: `DsePeers` holds only the identification by a handshake, its gossip methods and
the presumption of seeded peers joining P12 with the presumption parts of `DseDialectVersions` (whose `isPre40` and
`versionRaised` stay package-private until P12); three test methods join P12
(`DseDialectVersionsTest.aRestartRecordsTheNewNetVersionNotTheOldOne`, the gossip half of
`upgradedPeerTakenForADseNodeIsReconnectedAtTheCurrentVersion` and the presumption assertions;
`DseHandshakeTest.dseNodeReconnectingAt11IsIdentifiedByGossip`, replaced in P11 by
`dseNodeReconnectingAt11IsNotIdentifiedByTheHandshakes`), with the `DsePeers.reset()` line of
`CC4NodesFileReaderDseTest`; `DseHandshakeTest.legacySslPortOnlyForPre40PeersInDse6Mode` joins P18; the
`compatstatus` entries say "identified as DSE (…)", P12 restoring "gossip ordinals: …"; the old codec fallbacks are
gone from `LegacyLZ4FramingTest` and `DseLegacyLZ4ConnectionTest`, on the integration branch too; a new accessor,
`MessagingService.inboundSockets()`; `InetAddressAndPort` gets a comment (P10's restore), so P10's file list no longer
gives it all to P10; C8 does not apply. Behaviour outside `DSE_6`, the row of 1.2, which said "none": a handshake whose
first message never arrived is closed by the handshake timeout with an error line (before, the timeout task failed with
a `NullPointerException` and the socket stayed open); the outbound debug line prints the requested version, and the
trace line names the framing; the MBean attribute `DsePeers`, empty; `nodetool compatstatus` prints
`DSE peers                    : not tracked (internode_compatibility_mode NONE)`. Hardened in review, on the integration
branch too: the third handshake message accepts only a 4- or 16-byte address (otherwise a WARN and the connection
closed); the peer must echo the pre-4.0 first message exactly; a short LZ4 block is refused; a connection superseded by
a raised version is made again at once only the first time. The gate, green (JDK 17), with `ConnectionTest` and
`ProxyHandlerConnectionsTest` run alone with a 30-minute timeout, since they take longer than the default 480 s. On the
integration branch: `c6debdf154` on `dse-to-cc5-split-fixes`, built on `629b55a21a`, the integration branch
fast-forwarded to it. Texts later patches restore (rule 1.8, listed in P11's entry and in each patch's): P12 (the gossip
parts of `DsePeers`, `DseDialectVersions`, the two connection initiators, the MBean, the "gossip ordinals: …" wording
with the assertions of `CompatStatusTest`, the javadoc of `DseDialectVersionsTest`, the gossip test of
`DseHandshakeTest` with its comments, the reset of `CC4NodesFileReaderDseTest`), P15 (the end of the javadoc of
`isDse6CompatibilityMode`, the mentions of `DseUpgradeGuards` in `DsePeers`), P18 (the TLS port test).

**P12 opened.** Draft fork PR #89, `HCD-608: [P12] DSE 6 compatibility: gossip with DSE 6 peers`, label `dse6-split`,
branch `dse6/p12-gossip` on `dse6/p11-handshake`, one commit, `ad0fe66942`, opened on 2026-10-29; three review rounds.
39 files, +4 564/−495 (25 production files, +1 589/−240; 14 test files, +2 975/−255). Beyond the plan: the call of the
new WARN in `CassandraDaemon`; the gossip parts of P11's classes and tests (above); `NET_VERSION` re-read in
`StorageService.onRestart`, where the plan said the state-normal path; new in review, on both sides: a state from a
sender not identified as a DSE node that carries any value at ordinal 21 (DSE's disk usage, this software's padding
slot X1) is dropped; `EndpointStateDeserializationEdgeCasesTest` keeps its name. The new WARN (7.1.14), on both sides:
`DsePeers.warnIfNoneKnownAtStartup`, called once after the wait for gossip to settle, when a node in `DSE_6` knows no
DSE 6 peer, "No DSE peers found, the mode can be dropped (internode_compatibility_mode DSE_6: no peer speaks the
pre-4.0 dialect or gossips a DSE messaging version, and none is known or on record as a DSE 6 node): once every node
runs this software, delete the DSE 6 upgrade marker <path> and restart the node with internode_compatibility_mode
NONE"; tested in `DseDialectVersionsTest`, its call site not. It agrees with P15's periodic status line; it is shown to
the owner with P12's PR, who may judge that line enough (`plan/patches.md` 7.2.12). The `dse_version` refusal, reworded
on both sides (the to-do of 3dp): "… it must be 'none' (no DSE version) or the DSE version 6.8.0 or 6.8.1, which this
node gossips to DSE nodes so that they do not send it the range reads …"; `DseCompatTest` and `Dse6StartupChecksTest`
assert the whole message. Behaviour outside `DSE_6` (the row of 1.2, extended): the HCD-241 pre-4.0 translation of
`EndpointState` removed, dead code without the mode; the `compatstatus` note of a DSE node known from gossip only reads
"(DSE 6 node known from gossip only; reachable in DSE_6 mode only)"; gossip is otherwise the same byte for byte, which
the new `DsePeerGossipTest.withoutTheModeTheAcksAreWrittenAndReadAsBefore` checks. The gate, green (JDK 17): 18 unit
classes, 281 tests, `gms.SerializationsTest` and `ShadowRoundTest` among them, and the in-JVM `GossipTest` (7). On the
integration branch: `07c80efda5`, built on `c6debdf154`, fast-forwarded. Texts P15 restores: in `DsePeers` the clause
of the shadow round on the operational guards and the uses by `DseUpgradeGuards` in the javadocs of `hasLeftTheRing`,
`gossipedDseVersion` and `knownAtStartup`; optionally `DseUpgradeGuards.knownDsePeers` may reuse
`DsePeers.knownAtStartup`.

**P18 opened.** Draft fork PR #90, `HCD-608: [P18] DSE 6 compatibility: internode TLS ports of DSE 6 peers`, label
`dse6-split`, branch `dse6/p18-tls-ports` on `dse6/p11-handshake` (a side branch), one commit, `7dd3453655`, opened on
2026-10-29; three review rounds. 9 files, +817/−3. Beyond the plan: the TLS port test of `DseHandshakeTest`, moved from
P11; C8 does not apply (no link from `DseDialectVersions` to `DseTlsPorts`); nothing needs P12, the DSE version of a
peer coming from the release stored in `system.peers` without its gossip. Behaviour outside `DSE_6`: none (a row of
1.2). The gate, green (JDK 17): `DseTlsPortsTest` (9), in-JVM `Dse6InternodeTlsPortTest` (1), `DseHandshakeTest` (43),
`ConnectionTest` (11, alone), in-JVM `InternodeEncryptionEnforcementTest` (7), on a copy of `test/conf` with relocated
ports. On the integration branch: `5c5f10067d`, built on `07c80efda5`, fast-forwarded. P22 restores a clause of the
class javadoc of `DseTlsPorts` on the preflight tool. An existing behaviour, not changed by P18, which its PR body
raises as a follow-up: with optional internode encryption (implied by `dc` and `rack`), `OutboundConnection`'s SSL
fallback can retry a failed TLS connection without TLS, so against a DSE 6.9.7 or later peer, or a peer of unknown
version, under `dc` or `rack` encryption a plain connection across data centers is possible, as on P18's base; to ask
the owner (7.2.11).

**P13 opened.** Draft fork PR #91, `HCD-608: [P13] DSE 6 compatibility: in-JVM mixed-cluster harness on HCD 1.2
nodes`, label `dse6-split`, branch `dse6/p13-dtest-harness` (section 8 of the plan said `dse6/p13-harness`, now
corrected) on `dse6/p12-gossip`, one commit, `b2bd37d202`, opened on 2026-10-29; three review rounds. 20 files,
+3 143/−6, no production file. Its joins: everything stays in P13, which merges after P00, P03, P06 and P07, as its PR
says, none of them being needed to compile or pass: on P12 alone, `ant test-jvm-dtest-dse` ran 20 tests, 2 skipped
(the two `@Ignore`d ones), no failure; merged locally with P00, P03, P06 and P07, the same, and `Dse6ViewStartupTest`;
`DseCommitLogReplayTest` (16) and `BlockingReadRepairTest` (13). That is the first mixed-cluster run of P10 to P12 as
they were cut, and it found no failure: the requirement of section 3 of the plan is met, after the fact, P10 to P12
having been opened before it ran. Changed in review, on the integration branch too: `Dse6GossipTest` starts no HCD 1.2
node, so it is a plain in-JVM dtest that CI's `jvm-dtest` split runs (P16's method and wrapper go there), and its
ignored HCD 1.2 test, `hcd12PeerAtTheDialectJoinsDse6Nodes`, moved to `Dse6DialectSmokeTest`; the build checks the
jar's version against the harness's constant; `jvm-dtest -t` refuses a harness class; the build script takes
`HCD12_REMOTE` and reuses a jar built from the same commit; a helper `fixtureSchema(version, rf)`. No CI stage runs
`jvm-dtest-dse` yet: the gate is local. Behaviour outside `DSE_6`: no production change, the default ant targets
unchanged, a new target type `jvm-dtest-dse` in `.build/run-tests.sh` (a row of 1.2). Left out (1.7): the memtable-pin
method of `MixedModeReadWriteTest`, the `bdp/` entry of `.gitignore`. On the integration branch: `20d642a147`, built
on `5c5f10067d`, fast-forwarded; the integration branch and `dse-to-cc5-split-fixes` are at `20d642a147`. Texts later
patches restore: P15 (the schema-freeze comments of `Dse6GossipTest` and a clause of the javadoc of its
`formerDseNodes`), P16 (its method and wrapper, into the plain `Dse6GossipTest`), P19 (its two batchlog tests and the
fixture schema, to check when P19 is cut), P20 (the `hidden_columns` lines of `DseDialectTestBase`).

**The ports, found when this round was recorded.** The owner ported P11, P12 and P18 to `datastax/cassandra`, as draft
PRs with the fork PRs' titles and heads, on the origin branches of their bases: #2748 (P11, base `dse6/p10-codec`),
#2749 (P12, base `dse6/p11-handshake`), #2750 (P18, base `dse6/p11-handshake`), each with the label `dse-to-hcd2`
(read through the unauthenticated REST API); the fork PRs have the comment "Ported to datastax/cassandra: <link>" and
the label `dse6-ported-to-origin`. P13 is not ported yet.

**Two structural problems of the split.** A join ("After") orders the merges, and puts no code below the branch: the
chain does not hold P03, P06 or P07 until they are merged into `main-5.0` and the chain is rebased on it. (a) P14 is to
restore texts P06 left out (`CassandraAuthorizer.maintainsResourceIndex`, `CassandraAuthorizerDse6Test`), and P15
texts of P06 and P07 (the schema freeze in `CassandraAuthorizer.grant`, in `CassandraAuthorizerDse6Test` and
`Dse6IndexClassesTest`, in `DseViewHiddenColumnCatalog` and in three view tests): impossible on their bases. No choice
of P14's worker was recorded; to ask the owner, with a proposal: P06's part to P16, which needs P06 below it anyway, and
P07's part to P22 (or to P16 if P07 is merged by then), or else cut P14 and P15 only once P06 and P07 are merged
(7.2.9). (b) P20 needs P07's catalog code, which its base P13 does not hold; so do P16 (P06's lone grants) and P17
(P06's index lines, P03's `DseSchemaLoadTest`). Options, to ask the owner: (a) cut them once those patches are merged
into `main-5.0` and the open chain is rebased on it (every open PR from the bottom of the chain up to P13 rebased and
force-pushed on both repositories), or once P13 itself is merged; PR #83 is not moved, P07 staying mergeable on its own
in the second wave, and P20 is prepared meanwhile on a local merge of P13 and P07; (b) restack P07 (and P06, P03) into
the chain below P13, which rebases PR #83 and its origin port, everything from P13 up, holds P07 until P12 is merged,
and makes the chain from P04 eleven deep (thirteen with P06 and P03). Recommended: (a) (7.2.10). P20 is blocked
meanwhile.

**Status.** P11 (#88 at `874b36252f`), P12 (#89 at `ad0fe66942`), P18 (#90 at `7dd3453655`) and P13 (#91 at
`b2bd37d202`) are open, as are P00 to P10; P14 and P19 are in progress; P20 is blocked (7.2.10). `OVERVIEW.md` §8's
counts are measured again against `b8bdd16490`, since the fixes of P11, P12, P18 and P13 changed the integration code
(the skill and its tests are under `.bob/`, not counted): 151 main files, +22,359/−541; 838 test files,
+57,965/−289; 989 files, +80,324/−830. The change: group 2 (tests +3), group 3 (main +156, tests +548), group 6 (tests
+1), group 9 (main +3, tests +82), group 11 (main +3), group 13 (tests +66), group 14 (main +15, tests +110); group
14's risk now names the tests that start HCD 1.2 nodes as those the `jvm-dtest` split leaves out. `plan/patches.md`
records P11, P12, P13 and P18 as opened (their deviations, the gates, the integration commits, the ports, the texts
later patches restore, under each patch that leaves them out and each that restores them), the rows of 1.2 for P11
(what `NONE` shows), P12 (extended), P13 and P18, the opened sizes in section 2's summary, P10's file list
(`InetAddressAndPort`, P11 extending a comment), P12's file list (`onRestart`), P12's WARN and its `dse_version`
refusal, P13's joins and its branch name, the restores that cannot be done on P14's and P15's bases, P16's and P17's
need of P06 and P03 and P20 blocked, P22's restore of P18 and of P07's texts proposed, the shared-files table (seven
rows changed, three new), section 3 (the run of P13 after the fact, the joins), section 4 (the skill pushed, its design
and the owner's answers, the ports, the title, label and author lists), section 6 (the commits), 7.1 (item 23 done,
item 24, the decisions made while the patches were prepared), the new 7.2.9 to 7.2.12, risks 7.3.3 and 7.3.7, 7.4, and
the status rows; `plan/stages.md` the decision; `plan/runbook-sources.md` the counts; `README.md` the status.

Decision 3dw records it.

## 2026-10-30 — P03, P06 and P07 in the chain, a preview branch, a lost DSE node, six PRs opened (3dx)

**The restack.** On 7.2.9 and 7.2.10 of 3dw (the restores of P06's and P07's texts planned for P14 and P15, and the
bases of P16, P17 and P20), the owner, verbatim, on 2026-10-29: "1. move them into the chain" (`plan/patches.md` 7.1.25;
both decided: (b)). The insertion point, below P13, was the option as written. Done the same day, three review rounds:
P03 (#79, `2ada826a20`) on `dse6/p12-gossip`, P06 (#82, `a5800076ca`, two commits) on P03, P07 (#83, `071c060034`, three
commits) on P06, P13 (#91, `fa38d73192`) on P07, and P14 and P19 on the new P13; the fork PRs' bases changed. The chain
is now P01 → P02 → P04 → P05 → P09 → P08 → P10 → P11 → P12 → P03 → P06 → P07 → P13 → P14 → P15 → P16 → P17, with P19
on P13, P20 on P19, P18 on P11 and P00 on `main-5.0`. The one conflict was P06's first commit against the `compatstatus`
sections of P05, P09, P11 and P12, resolved to the integration branch's order (DSE peers, record, SAI pin, lone grants,
refusals); on the integration branch, `1cb0c68c4b` reflows the javadoc of `CassandraAuthorizer.maintainsResourceIndex`
as the restack left it. P14 now restores P06's texts itself, P15 P06's and P07's freeze texts and the clause of
`Dse6RollbackArtefactsTest` that P13 had carried before P15's guards (a slip of rule 1.8, which the restack dropped from
P13), and P16's proposed restores of P14's and P15's items are obsolete. P13 to P16 (and P17, P20) merge after P00:
without it, `Dse6RollbackArtefactsTest` fails at times (a compaction of `system_schema.tables` still running at the
harness stop leaves its transaction log; on P14's head alone 2 runs in 4 failed, 1 in 5 before the restack; with P00
merged in locally 7 in 7 passed); their PR bodies say "merges after #75". P14 needs P06 below it, a data-safety finding
of its review: DSE 6.9.26's `system_auth` has no `resource_role_permissons_index`, which P06 maintains only when it
exists; without P06, `GRANT` and `REVOKE` fail after updating `role_permissions` and a `DROP` of a keyspace, table,
function or role leaves the grants on it behind. The origin ports of P03, P06 and P07 (`datastax/cassandra` #2738,
#2741, #2742) still have their earlier heads and bases, for the skill to restack; P13 to P17, P19 and P20 are not ported
(P18 is, as `datastax/cassandra#2750`). The cost, risk 7.3.5: P03, P06 and P07 merge only after P12, and the chain from
P04 to P16 is fourteen deep. Noted at the check: the commits of P00, P01, P02, P04 and P05 have the IBM author and the
owner's personal address as committer.

**The preview branch.** The owner, verbatim, on 2026-10-29: "2. we need some dse-to-hcd-server-side-preview branch so
that you can send the preflight tool PR against it" (7.1.26), and later, on Q5: "b (you can have a mock PR to help
keeping the branch in sync)" (7.1.31). `dse-to-hcd-server-side-preview` is `main-5.0` plus a `--no-ff` merge of the top
of each server-side stack, author and committer `enrico.olivelli@ibm.com`, rebuilt and force-pushed as the stacks
change, to the eolivelli fork and the IBM mirror: first `71560ee3eb` (P00, P14, P18, P19), then `5db14273ea` (P00, P15,
P18, P19), then `9650ef15fb` (P00, P15, P18, P20), now `f228cb324a` (on `b8bdd16490`: P00, P17, P18 and P20, that is
the chain P01 to P17, P18, P19 and P20).
The mock PR is fork PR #94, `HCD-608: [PREVIEW] DSE 6 compatibility: server-side patches, base of the preflight tool
PRs (do not merge)`, draft, label `dse6-split`, base `main-5.0`. P22 to P25 target the preview branch on both
repositories. The skill learned it in `0111d9ac94`, "Teach the dse6-pr-sync Bob skill the server-side preview branch"
(25 scenarios, 205 checks): the preview branch as a head and a base, `RESTACK` after a rebuild, never rebased by a
`RETARGET`, merge commits allowed only in the preview PR, and new `STOP` cases. Open, for the owner (7.2.15): the label
`dse-to-hcd2` on the origin PR of the preview; recommended: leave it off.

**The expanded questions.** Asked "3. please expand the questions", the questions were expanded for the owner; the
owner, verbatim, on 2026-10-29: "Q1: b Q2: a Q3: a Q4: a Q5: b (you can have a mock PR to help keeping the branch in
sync)". Q1 (where the advice of a kept DSE batch that writes to a view changes): (b), P20, as new code in every mode, on
both sides (7.1.27); its wording is below, and P20 raises two new questions (7.2.13: add "or repair the view", since a
repair of the base table finds no difference when the base write reached every base replica; 7.2.14: translate the
view updates DSE stored on its own disk, its batchlog and hints, which today are kept with that ERROR or dropped and
counted as hints of an unknown column). Q2 (7.2.11, the SSL fallback with optional internode encryption): (a), no code
change, the runbook's section 1 and `PREFLIGHT.md` to say that with `dc` or `rack` internode encryption `optional:
false` is set explicitly in `server_encryption_options` on the HCD 2.0 side (7.1.28). Not written: checked against the
code while recording this, the setting has no effect with `dc` or `rack`. `ServerEncryptionOptions.applyConfigInternal`
sets `isOptional = super.isOptional || internode_encryption == rack || internode_encryption == dc` ("regardless of the
optional flag"), so `getOptional()` stays true and `OutboundConnection` cycles its fallbacks down to `NO_SSL` after a
TLS failure as before; `EncryptionOptionsTest` asserts the policy `OPTIONAL` for `optional: false` with `dc` and
`rack`. 7.2.11 is put to the owner again, with (b), a `DSE_6`-only refusal of the plain fallback towards a peer at a
pre-4.0 or unknown version, recommended; neither document changed. Q3 (7.2.12): (a), both P12's startup WARN and P15's
periodic status line stay (7.1.29). Q4: (a), P22's finding of `hints_compression` approved; whether it blocks was not
answered explicitly, the recommendation was to block, so P22 blocks and its PR body asks the owner to confirm (7.1.30).
Q5: (b), above.

**A DSE node lost for good.** P15's review found a blocker, F1: a DSE node dead for good during the upgrade could never
be removed or replaced, even after the mode was dropped (the upgraded nodes keep its DSE `NET_VERSION` from gossip;
`removenode`, `removenode force` and `assassinate` refused; a replacement refused in every mode). Asked with three
options (a minimal fix in `NONE` and a runbook procedure; a runbook procedure only; a fix in `DSE_6` too), the owner
chose "Fix in DSE_6 too" (7.1.32). The design, six review rounds, both sides: a DSE node is lost when it gossips a
pre-4.0 `NET_VERSION` or is recorded at a pre-4.0 version, its gossip state is held, it is not alive, and nothing new
has been heard of it (no newer heartbeat, directly or relayed, no new generation) for the largest of 30 minutes,
`max_hint_window` and twice the ring delay; `assassinate` of a lost DSE node is allowed whatever DSE nodes are alive;
`removenode force` only when every node removed is a lost DSE node; `removenode`, which streams, only once every other
DSE node is lost too; a replacement stays refused in `DSE_6`, and in `NONE` the shadow round no longer counts the node
replaced; a WARN for each allowed removal; the test hook `DseUpgradeGuards.setLostPeerSilenceMillis` (`plan/patches.md`
1.5). Open: the lab check that a stopped DSE node becomes lost after the threshold and a running one never does, in both
modes (planned as answer A62, with no answer yet; the prompt was shared with the owner, to run on an HCD 2.0 tarball
built from the integration branch at `9bdd59de4d` or later); the threshold as a system property (7.2.16; recommended:
no). The runbook has the procedure in a new section 6 entry, "A DSE node lost for good during the upgrade" (anchor
`s6-lost-node`, accepted in `tools/check-runbook-split.sh`; a row of the symptom table, rows of Appendix R, an item of
"Not validated"), from P15's worker's seven steps, reworked in review: confirm out of band; the silence threshold (3
hours with the default `max_hint_window`), measured on the node where the command runs, a generic refusal meaning the
node does not count as lost there yet; while other DSE nodes are alive, `nodetool assassinate`, then `nodetool status`
on every DSE node must no longer list the node (DSE's handling of an assassination by HCD 2.0 is not validated), and
until F3 a read at `QUORUM` can miss a write that reached only the lost node and one other replica; once no other DSE
node is alive, `nodetool removenode`, and `removenode force` if it hangs; no replacement during the upgrade, a new node
after the flag drop; after a rollback to DSE, the node removed again on DSE; F1 must no longer find the node, then F3.
Dropped from the proposal in review: DSE's own `nodetool removenode` from a live DSE node during the mixed phase
(section 1 item 5 forbids it, and it would stream from upgraded replicas), the replacement in `NONE` once every node
runs `NONE` (the flag drop's F1 does not pass while the lost node is in the ring), the same for an HCD 2.0 node lost
during the upgrade (the guards count only DSE nodes as lost: such a node cannot be removed and blocks the flag drop,
7.2.18), and `ignore_dse_peers` at a refused start in `NONE` (appendix A.2 keeps it for a lost marker; F1 and F2 check
and delete the record). Section 1 item 5 and "The procedure in brief" point to the exception, and P1 stops further
upgrades while the node is in the ring, so with DSE nodes left the assassination is the way on. The reference adds the
rule, the why of each step and the three WARNs in full. Appendix A.7 now lists `join` (`nodetool join` by a node that
has not completed its bootstrap, a refusal new in P15, counted as `join`), quotes the replacement's refusal in `DSE_6`
with its ways out and the refusal of `removenode` of a lost DSE node while another is not known to be lost, and points
to section 6; appendix A.9 quotes the status line's new clause on entries of the record of DSE 6 peers that are not
addresses. All of it marked not validated, awaiting the owner's approval (the status block of `RUNBOOK.md`, a line of
the reference's Header history; `OVERVIEW.md` §3 and §6 and `README.md` follow). With P16 opened, appendix A.3 and
`SECURITY.md` quote the access-control texts as P16 words them on the integration branch (no "(the rollback procedure of
the runbook)", the new advice on stale rows, the refusal when `system_auth.role_permissions` is not in the schema, the
WARNs of the two fallback properties at every start and of the periodic check with `ignore_dse_restrictions`), and the
introduction of appendix A no longer says those two warn only when they act; section 6's entry on an undecodable batch
quotes the advice for a view (P20's, with P15's longer suffix on the integration branch), to follow after F3 and F4.
`plan/runbook-sources.md` has the sources. Checked with `tools/check-runbook-split.sh`.

**P19 opened.** Draft fork PR #93, `HCD-608: [P19] DSE 6 compatibility: batchlog and Paxos state stored by DSE`, label
`dse6-split`, branch `dse6/p19-batchlog-paxos` on P13, opened on 2026-10-29 as `4826faa3fc`, restacked as
`dc096521d7`; 11 files, +2 781/−29; four review rounds, clean (no batch lost or replayed twice, no Paxos row misread,
in either mode). Its in-JVM tests use P13's `fixtureSchema(version, rf)` (3dw's "to check" closed). Left out:
`DsePaxosStateTest` runs no repair in `DSE_6` (the refusal is P15's); `PartitionUpdate.forPeer` is P20's. Changed in
review, on both sides: the ERRORs of kept batches capped at 10, then one ERROR, then DEBUG; a lenient version read; the
repair timing only in `DSE_6`; `PaxosRows.getAccepted(Row, long, long)` kept; new tests (versions 256 and 512, an
unknown table before 4.0, an unknown column, an `AssertionError` injected with Byteman, an empty version, an unknown DSE
version refused in both modes); the test keyspace `lab_6926` renamed `dse_6926`. Visible without the mode, only for
rows that already failed (1.2's row). On the integration branch: `e19fe7d865`. P15 and P19 are siblings: whichever
merges second restores in a follow-up commit the repair refusal in the ERROR of a kept batch and in the tests, and the
guard comments (the sibling rule, a new paragraph of rule 1.8).

**P14 opened.** Draft fork PR #92, branch `dse6/p14-schema-exchange`, opened as `7711ae8756` and restacked as
`ded2a3386f` (which adds P06's restored texts and the bullet on `resource_role_permissons_index` of
`DseSystemKeyspaces`); 17 files, +1 420/−23; four review rounds, data safety clean. New tests `DseSystemKeyspacesTest`
and `StorageServiceDse6SystemKeyspacesTest`; in review, in the mode only a DSE 6 peer gets the empty schema answer,
other peers a failure response, so they retry. No behaviour outside `DSE_6` (1.2). On the integration branch:
`8893a373d2`. P15 restores its freeze texts (`DefaultSchemaUpdateHandler`, `MigrationCoordinator`, `DseSystemKeyspaces`,
`StorageService.setUpSystemKeyspace`).

**P15 opened.** Draft fork PR #95, branch `dse6/p15-guards` on P14, `be1fd14788`; 39 files, production +812/−57, tests
+2 036/−40; eight review rounds in all, clean. Beyond the plan: P14's, P06's, P07's (but the part P20 also extends) and
P13's restores; the final write of the record of DSE peers at drain (`DsePeersRecord.persistAtDrain`, `DSE_6` only,
waiting up to 10 s for a pending write; 7.1.15 done); `DsePeers.presumedSnapshot`; the new tests
`DseUpgradeGuardsWithoutMessagingTest`, `DsePeersRecordDrainTest` and the in-JVM `Dse6LostDseNodeTest` (4 methods, a
class of its own after `Dse6GuardsTest` ran out of memory with 12 methods); the refusal of `join`;
`checkSchemaChangeAllowed` removed (unused). The plan's optional reuse of `DsePeers.knownAtStartup` was not done (it
returns strings). Outside `DSE_6`: the join check of the shadow round in every mode; every other guard while a DSE
`NET_VERSION` is seen, the removal of a lost DSE node excepted; the marker no trigger (1.2's row rewritten). On the
integration branch: `9bdd59de4d`. Texts it leaves for P16 (the access-control recheck of `DseUpgradeGuards` and its
tests), P17 (`Dse6GuardsTest.noneModeIsUnchanged`, the non-core tests, a javadoc clause) and P20 (the rest of the freeze
clause of `DseViewHiddenColumnCatalog`, by the sibling rule).

**P20 opened.** Draft fork PR #96, branch `dse6/p20-view-wire` on `dse6/p19-batchlog-paxos` (decided while the patches
were being prepared, not by the owner, who can overrule it: the owner's wording changes P19's code), `7255ad8d9e`; 15
production files (+785/−67), 10 test files (+1 457/−22); two review rounds. New code (Q1 (b)): the ERROR of a kept
batch whose mutation writes to a view says "repair the base table <ks.t> of view <ks.v>, which restores the view rows
only where the replicas of the base table differ, or rebuild the view (drop it and create it again, with
materialized_views_enabled: true), which restores all of them", with P19's timing suffix in `DSE_6`. Beyond the plan:
a view method in `ColumnFilterTest`; `BatchlogManager` and `DseBatchlogReplayTest`; P07's restores; the null check of
`restoreDdlFreeze` in the four view test classes, which closes P07's open item. Outside `DSE_6` only the wording of
that ERROR changes; the new field of `ColumnFilter` is in none of its `equals`, `hashCode`, `toString` or serialized
form. The HCD 1.2 jar of the restack's worktree failed (`ClassNotFoundException` of `MessagingService`); the in-JVM run
used a jar built by the script in the worktree. On the integration branch: `1751a64229`. With P15 (the freeze clause of
`DseViewHiddenColumnCatalog`, on which the two branches conflict, the comment and import switch of
`DseViewWireFormatTest`, P15's longer repair suffix) and with P16 (the comment on the views in `CassandraDaemon` and
`Instance`), the sibling rule applies.

**P16 opened.** Draft fork PR #97, branch `dse6/p16-access-controls` (planned as `dse6/p16-access-control`) on P15,
`fdb49d804d`; 17 files, +3 037/−50; five review rounds, clean. Beyond the plan: `Dse6UpgradeGuardsTest`;
`Dse6GuardsTest` kept whole. Changed in review, beyond the integration branch and ported to it: with
`ignore_dse_restrictions` the periodic check logs the controls added after the start at WARN once each; a WARN at every
start with a fallback property set; an invalid wait value refused from the first pass; a missing `role_permissions`
refused at the second pass; the stale-replica advice; a `rows/` resource without permissions is not a grant; unsafe
names shown as cut hex; `compatstatus` "at least N" for a check of the replica only; P21's
`MixedModeMultiDcAccessControlTest` adjusted. Outside `DSE_6`: a `compatstatus` line, an empty MBean attribute and the
wording of the lone grants' source (1.2's row); the three properties default to 120, `false` and `false`. Its worker
pushed `703b9d6d6f` to the integration branch itself, a fast-forward from `1751a64229`. Texts it leaves for P17, P20
(sibling rule), P21 and P22 are listed in its entry.

**P17 opened.** Draft fork PR #98, `HCD-608: [P17] DSE 6 compatibility: refusal of non-core DSE features`, branch
`dse6/p17-non-core` on P16, `6e1d0ee6ef`, opened on 2026-10-30; 18 files, +2 180/−29 (12 production files, +590/−17; 6
test files, +1 590/−12); three review rounds, clean. The remedies for a DSE-only index are aligned (3dt's to-do): the
WARN of an unknown index class loaded as a no-op index in `DSE_6`, the warning of `NoopIndex` and the `NONE` refusal
all say to drop the index on DSE before the upgrade, the `NONE` refusal ending "(a node in DSE_6 mode refuses a DSE
Search index and loads any other as a no-op index)" where the plan kept "(the DSE_6 startup checks refuse it)". The open
item of 3ds is closed on both sides: unreadable node files are to be restored "from the copy of the nodes directory made
before the upgrade". `Dse6NonCoreTraces.nonCoreKeyspaceFeature` joins P23 (its file list gains `Dse6NonCoreTraces`).
Changed in review: a `solr.data` trace must be a directory, `printDseNonCoreTraces` private, javadocs, a test constant
renamed `NTS_SWITCHED_KEYSPACES`. Outside `DSE_6`: a `compatstatus` line, a null MBean attribute and the `NONE`
refusal's text (1.2's row). On the integration branch: `c5f79d64e4`, a fast-forward from `703b9d6d6f`. Appendices A.4
and A.9 of the reference quote its texts (no reference to the runbook, the copy of the nodes directory, the aligned
remedy), `plan/runbook-sources.md` has the sources. The preview branch was rebuilt on P17's top, with P00, P18 and P20
(`f228cb324a`).

**Status.** P14, P15, P16, P17, P19 and P20 are open (draft, label `dse6-split`, `HCD-608: [Pnn] …`), with P00 to P13
and P18. P21 needs a base holding both branches of P13 (P16 and P17 for its access-control test, P20 for its view test):
proposed to the owner, the preview branch, like P22 to P25, now that P17 is in it, which moves no open PR (7.2.17); the
alternatives are restacking P19 and P20 on P17, or waiting for one branch to be merged. P22 to P25 go on the preview
branch now that P17 is in it. `OVERVIEW.md` §8's counts are measured again against `b8bdd16490`, since the fixes of P19,
P14, P15, P20, P16 and P17 and the restack changed the integration code (the skill is under `.bob/`, not counted): 151
main files, +22,896/−541; 843 test files, +59,858/−289; 994 files, +82,754/−830. The change: group 2 (main +6), group 3
(main +49, tests +119 and one file), group 4 (main +11, tests +46), group 5 (main +1, tests +2), group 6 (main +104,
tests +408), group 7 (main +3, tests +202 and two files), group 8 (main +98, tests +166), group 9 (main one line fewer),
group 10 (main +262, tests +540 and one file), group 13 (main +4, tests +10), group 14 (tests +400 and one file).
`plan/patches.md` records the restack (rule 1.8 and its sibling rule, section 2's summary and entries, section 3's graph
and merge waves, sections 4 and 5, the shared-files table), the preview branch and the skill (section 4), P14, P15, P16,
P17, P19 and P20 as opened (the rows of 1.2, the test hook of 1.5, the defaults of 1.6, their deviations, gates,
integration commits and restore lists), P15's lost-node design, P20's new code, P22's approved finding, 7.1.25 to
7.1.32, 7.2.9, 7.2.10 and 7.2.12 decided, 7.2.11 reopened, the new 7.2.13 to 7.2.17, risk 7.3.5, and the status rows;
`plan/stages.md` the decision; `plan/runbook-sources.md` the sources and the counts; `RUNBOOK.md`,
`RUNBOOK-REFERENCE.md`, `SECURITY.md`, `OVERVIEW.md` and `README.md` the additions.

Decision 3dx records it.

## 2026-10-30 — the preflight tool and the two-DC tests opened: all 26 patches open; the owner's answers (3dy)

**P22 opened.** Draft fork PR #99, `HCD-608: [P22] DSE 6 compatibility: preflight tool, node inspection`, label
`dse6-split`, branch `dse6/p22-preflight-node` on the preview branch at `f228cb324a`, one commit, `ba13ced3d3`, opened
on 2026-10-30; three review rounds, clean (the read-only behaviour and the secrets checked). 17 files, +5 983/−3 (12
production files, +3 539/−3, `NodeInspector` 2 029; 5 test files, +2 444). Beyond the plan: the three javadocs of
`CassandraAuthorizer` and the class javadoc of `CassandraAuthorizerDseNamesTest`, P06's texts planned for P22, go to
P23, whose schema inspection alone calls those methods; `DseTableReader` is cut to the table directories and the table
described from the sstable headers (its row reading joins P23; the snapshot read, `readSSTable` and
`isTableDirectoryName` join P25), and `DseNodeFixture` likewise (`writeRows`, `deletePartitions`, `write` join P23); a
new test helper, `hints/HintsDescriptorBytes`; a new test, `rowLevelAccessControlInDseYamlBlocks`, on both sides; the
tests read the reports with `JsonUtils` (`ClusterAggregate.READER` is P24's); nothing of P07's view tests (P15 restored
them). New code, on both sides: `HINTS_COMPRESSION`, blocking, when DSE's `cassandra.yaml` sets `hints_compression`
(7.1.22, 7.1.30: approved, blocking to confirm) and also, at the reviewer's request and beyond the owner's approval,
when a DSE hints file still on the node records parameters (a compression or an encryption) in its header, the message
naming each file with the names of its parameters, never their values; `HINTS_UNREADABLE`, a warning, for a header that
cannot be read. Both are put to the owner (`plan/patches.md` 7.2.19; answered below). The cleanups: C1; C4
(`theDse6865FixtureNodeIsReadyAndLeftUntouched`); C6, no runbook, section or `SECURITY.md` reference in the tool's
runtime texts, the upgrade steps labelled (`Snapshot: …`), the heading "Upgrade steps for this node", the JSON key
`upgrade_steps` for `runbook_steps`; C7, `pre-hcd-<timestamp>` in the disk-space finding and the snapshot step. No
server behaviour changes, in any mode: a `CassandraRelevantEnv` constant and a javadoc (a row of 1.2). The gate, green
(JDK 17): `DsePreflightTest` (66), `DsePreflightToolTest` (2), `DseNodesFilesTest` (6), `DseTlsPortsTest` (9),
`CassandraAuthorizerDseNamesTest` (3), `ant artifacts` with `--help` run from the tarball, checkstyle, checkstyle-test
and `ant rat-check`. On the integration branch: `d040ecca9f`, built on `4a6152399d` (the merge of 3dx's documents),
fast-forwarded and mirrored. Texts later patches restore, listed under P22: P23 (the schema inspection's parts of
`NodeInspector`, `access_controls`, the quieting of `StatsMetadata`, `DseTableReader`'s rows, the javadocs of
`CassandraAuthorizer`, the fixture's writers, the schema versions of the tests), P24 (the aggregate's sentences, usage,
misuse, printing and exit codes, `DEFAULT_STORAGE_PORT`, `AGGREGATE`), P25 (the rollback mode, the script's header,
`sstablesIn`, the guard against document references).

**P23 opened.** Draft fork PR #100, `HCD-608: [P23] DSE 6 compatibility: preflight tool, schema inspection`, branch
`dse6/p23-preflight-schema` on P22, one commit, `49e59dc403`; four review rounds, clean (read-only, no secret,
`system_auth.roles` never read, names escaped). 13 files: 9 production files (+1 205/−28; `SchemaInspector` 930) and 4
test files (+766/−25). Changed in review, on both sides: a `big` sstable is refused before it is opened, in
`DseTableReader.read()` and not in the reader the Paxos rollback shares (opening it offline may delete `Summary.db` or
rewrite `TOC.txt`; P22's `SSTABLE_FORMAT` reports it anyway), with `UNREADABLE_SCHEMA`'s remedy naming
`nodetool upgradesstables` and a run again on a running node; names escaped; custom index classes looked up without
being initialised; an iterator closed; the `Security` step honest (a review for proxy grants, and "not checked
completely (not read: dse.yaml)" for an input not read); an empty `rows/` grant not blocking; the count of the views
step. Beyond the plan: P22's restores (`NodeReport`, `DsePreflight`, `DseTableReader`, `DseNodeFixture`,
`DsePreflightToolTest`) and P06's three javadocs of `CassandraAuthorizer` with `CassandraAuthorizerDseNamesTest`. No
server behaviour changes (1.2): `createTableParamsFromRow` public, `nonCoreKeyspaceFeature` added, javadocs. The gate,
green: `DsePreflightTest` (101), `DsePreflightToolTest` (2), `DseNodesFilesTest` (6),
`CassandraAuthorizerDseNamesTest` (3), `Dse6NonCoreTracesTest` (17), `DseViewHiddenColumnsTest` (10),
`SchemaKeyspaceTest` (11), the tarball's `--help`, checkstyle and RAT. On the integration branch: `84dc15e9ea`, built
on `d040ecca9f`. Texts it leaves for P24 (the aggregate's clauses, `DEFAULT_STORAGE_PORT`, `AGGREGATE`, test helpers
made package-visible) and P25 (the snapshot read, `readSSTable`, `sstablesIn`, `isTableDirectoryName`), with two risks
for P25: `readSSTable` opened `big` sstables, and the snapshot's schema read refused the `big` format with a remedy
wrong on a node being rolled back.

**P24 opened.** Draft fork PR #101, `HCD-608: [P24] DSE 6 compatibility: preflight tool, cluster aggregate`, branch
`dse6/p24-preflight-aggregate` on P23, one commit, `35094ffb65`; four review rounds, clean. 8 files: 5 production files
(+919/−17; `ClusterAggregate` 781) and 3 test files (+1 370/−10; `ClusterAggregateTest` 1 315). Changed in review, on
both sides: strict reading of the reports (every key the node inspection always writes, the tool, kind, report format
and result checked, a `READY` report giving its node's host id, address, cluster name, release and schema version; a
value of the wrong type, a key written twice or a file over 16 MiB is unreadable); links not followed, the entries that
are not regular files listed (`NOT_A_FILE_SKIPPED`); `--aggregate` refuses every other option but `--json` and `--help`;
`--json` never replaces a file that is not an aggregate report; the findings printed before the JSON is written;
"release" for "build"; `NODE_BLOCKED` "nodes not ready"; new and blocking, `STALE_REPORT`, a report written more than 24
hours before the aggregate or more than 10 minutes after it, put to the owner with its limits (`plan/patches.md` 7.2.20;
answered below); a Paxos-only option with `--aggregate` refused with "does not apply to --aggregate" on the integration
branch too. Beyond the plan: P22's and P23's restores in `NodeInspector`, `NodeReport` and `SchemaInspector`. C4:
`reportsOfTheFixtureNodesAgreeOnceTheyDescribeTheSameCluster`. No server code (1.2). The gate, green:
`ClusterAggregateTest` (34), `DsePreflightTest` (101), `DsePreflightToolTest` (3), and from the tarball `--help`, two
fixture nodes inspected and aggregated (exit 1, as expected), an earlier aggregate report skipped, a missing directory
(exit 2); checkstyle and RAT. On the integration branch: `74c0c885c7`, built on `84dc15e9ea`. Texts it leaves for P25:
the usage line of `--paxos-rollback`, the order of the misuse checks, the error prefix, the help header and footer, the
script's header, the skip of rollback reports with `PAXOS_ROLLBACK_REPORT_SKIPPED`, a test expectation.

**P25 opened.** Draft fork PR #102, `HCD-608: [P25] DSE 6 compatibility: preflight tool, Paxos rollback`, branch
`dse6/p25-preflight-paxos-rollback` (the plan said `dse6/p25-preflight-paxos`) on P24, one commit, `52af03c110`; four
review rounds, clean. 8 files, +4 391/−39 (6 production files, +2 117/−32; 2 test files, +2 274/−7). P23's first risk
was real and is fixed, on both sides: opening a `big` sstable offline deletes a `Summary.db` it cannot load and can
rewrite or create `TOC.txt`, so `readSSTable` refuses a sstable that is not of the trie format before opening it ("check
it by hand with sstabledump on a copy of its files"), and the tests compare a fingerprint of every node file before and
after each run; the second: the reader's message is neutral, the node inspection keeping its `upgradesstables` remedy.
A review blocker, fixed: a data directory without `system.paxos` was skipped silently, so open rounds could be missed
with exit 0; it is a problem of the report now, as are an unreadable `cassandra.yaml` with DSE's default directories
assumed and an unknown data center with an unreadable rackdc file. Also changed: a proposal no later than its commit is
listed when the commit expires before it within 24 hours of the run; `valid_until`, 24 hours after the run, in the
output, both cqlsh files and the JSON; `--snapshot` takes a tag only; `written_by` from `proposal_version` only; the
guard `DOCUMENT_REFERENCE` in `DsePreflightTest`; C4's test names; C7, `pre-hcd-` and `hcd-written-quarantine`. After
the port, P25's tool sources equal the integration branch's. No server code (1.2). The gate, green:
`PaxosRollbackTest` (29), `DsePreflightTest` (101), `DsePreflightToolTest` (3), `ClusterAggregateTest` (34), and from
the tarball `--help` (the lines the lab reads present) and `--paxos-rollback` on a fixture node (exit 0, the node's
files unchanged); checkstyle and RAT. On the integration branch: `ed17b13c51`, built on `74c0c885c7`.

**P21 opened.** Draft fork PR #103, `HCD-608: [P21] DSE 6 compatibility: mixed-cluster tests with two data centers`,
branch `dse6/p21-multi-dc-tests` (the plan said `dse6/p21-two-dc-tests`) on the preview branch at `f228cb324a`, one
commit, `9d13ffbccc`; two review rounds, clean. 7 test classes, +1 528, test-only (a row of 1.2). Its base follows the
recommendation of 7.2.17, decided while the patches were being prepared; the owner then agreed ("7.2.17: yes", below).
The gate, green: `ant test-jvm-dtest-dse` on the seven classes (8 tests), checkstyle-test and RAT. On the integration
branch: `612b479b15` (the comments of the two-DC tests), built on `ed17b13c51`; the integration branch and
`dse-to-cc5-split-fixes` are at `612b479b15`, mirrored to the IBM remote (the integration branch and the preview
branch). P21's classes equal the integration branch's.

**Every patch open; the completeness check.** With P21 to P25, all 26 patches, P00 to P25, are open as draft PRs with
the label `dse6-split` and the author `enrico.olivelli@ibm.com` (the committer is still the personal address on P00,
P01, P02, P04 and P05, `plan/patches.md` section 4); none of P13 to P17 and P19 to P25 is ported to origin.
The check of section 5 of `plan/patches.md`, run on `main-5.0` at `b8bdd16490` with the tops of P00, P17, P18, P20,
P25 and P21, met one conflict, the sibling rule's sentence of `DseViewHiddenColumnCatalog` (P15 and P20), resolved
with the integration branch's content, and then differed from the integration branch at `612b479b15` in 12 files: the
six exclusions of 1.7 (the `bdp/` entry of `.gitignore`, the two shipped yaml files, `test/conf/latest_diff.yaml`,
`DefaultMemtableConfigurationTest`, `MixedModeReadWriteTest`) and six texts of the sibling rule not restored yet, each
by whichever of the pair merges second: P15 and P19, the suffix ": repair is refused while it is in progress" of
`BatchlogManager`'s `repairWhen` with `DseBatchlogReplayTest`, the guard comments of `DseBatchlogStateTest`, the
javadoc, guard comments and repair-refusal assertions of `DsePaxosStateTest` (with the import of `NodeToolResult`), the
clause of `DsePaxosRowsTest`; P15 and P20, the comment on `allowDdl` of `DseViewWireFormatTest` and the switch of the
mode around its import. No split error. The preview branch was not rebuilt: `f228cb324a` differs from the integration
branch by P21 to P25, the excluded files and those six files.

**The documents.** `PREFLIGHT.md` describes the tool as it now is: `HINTS_COMPRESSION` (blocking, both conditions, as
the owner confirmed, below, and, for an encrypted DSE hints file, transparent data encryption turned off, a remedy the
tool's text lacks, 7.2.19) and `HINTS_UNREADABLE`; the aggregate's strict reading, `STALE_REPORT` (blocking, 24 hours
and 10 minutes, as the owner confirmed), `NOT_A_FILE_SKIPPED`, `NODE_BLOCKED`'s "nodes not ready", the release of the
tool, the options of `--aggregate` and of its `--json`; `UNREADABLE_SCHEMA`'s `big` sstables and remedy, the empty
`rows/` rows of `ROW_LEVEL_ACCESS`, `LIVE_UNAVAILABLE`'s `-pwf`; `upgrade_steps` with its labels and "not checked
completely", `access_controls` with its two keys, the screen report, the usage as `--help` now spaces it; the rollback
mode's tag-only `--snapshot`, trie-only reading, the proposal listed when its commit expires, the new problems and
`valid_until`; section 6 loses the row of `hints_compression`. `RUNBOOK.md` and `RUNBOOK-REFERENCE.md` no longer say
that the tool cites the runbook ("How to use this runbook", the order of work, the header), quote the `DSE_RELEASE` note
and the remedies that end with the check by hand of DSE's JVM options as the tool now words them, name `upgrade_steps`
and the step `Internode TLS on DSE 6.9:`, say that the preflight blocks on `hints_compression` and compressed DSE hints
files (the reference drops "The preflight does not check the setting"), give `-pwf` for `nodetool`, the aggregate's
release of the tool, its 24-hour limit and its strict reading, the rollback mode's new problems, its refusal of `big`
sstables and the 24-hour validity of its reads; appendix B and the "Not validated" lists have `HINTS_COMPRESSION` and
`STALE_REPORT`; the status block of `RUNBOOK.md` and a line of the reference's Header history name these corrections,
awaiting the upgrade owner's approval. The owner's C7 rename: the snapshot of section 3b step 1, the copy of the node
metadata directory under its name and the quarantine of section 4's restore are `pre-hcd-<timestamp>` in the runbook,
its reference and `PREFLIGHT.md` (`OVERVIEW.md` and `SECURITY.md` name neither). `SECURITY.md` says that the startup
check refuses a `rows/…` resource granted permissions, as the check and the preflight read it.
`tools/check-runbook-split.sh` accepts the javadoc of the tool's new guard against document references, and says why its
entries for the tool are kept. `OVERVIEW.md` §6 names the corrections and §7 the aggregate's 24 hours; §8's counts are
measured again against `b8bdd16490` (151 main files, +23,482/−541; 844 test files, +60,840/−289; 995 files,
+84,322/−830): group 12 main +586, tests +979 and one file (`HintsDescriptorBytes`, counted with the preflight's tests),
group 14 tests +3.

**The lab.** Lab commit `cccb5ff` on the lab's master: `upgrade-node.yml` takes the snapshot `pre-hcd-<timestamp>`;
`rollback-node.yml` finds this upgrade's tag, `pre-hcd-<timestamp>` or `pre-cc5-<timestamp>` for a node upgraded by an
earlier lab commit, and passes it to `dsepreflight --paxos-rollback` with `--snapshot`, which every build of the tool
takes as it is, so the lab keeps working with tarballs from before and after the rename; the lab names its own
quarantine (the tool names none), now `hcd-written-quarantine/<timestamp>`, and reads
`cc5-written-quarantine/<timestamp>` instead when an earlier lab commit already restored that rollback there. The
comments of the Paxos playbook and its script and the lab's README follow. Checked with
`ansible-playbook --syntax-check` and the choice of the tag on sample directories, not on a lab cluster; the preflight
texts the lab skill reads (`Result:`, `exit=`, `Reports read:`, the help line of `--paxos-rollback`, "Only the directory
given is read, not its subdirectories", the `[DSE_RELEASE]` note) are unchanged. The submodule points at it.

**The owner's answers.** Put to the owner with this round: 7.2.11 (reopened), 7.2.13 to 7.2.18, and the new 7.2.19
(`HINTS_COMPRESSION` blocking or a warning, and the header check) and 7.2.20 (`STALE_REPORT` blocking, and its limits).
The owner, verbatim, on 2026-10-30: "7.2.11: b", "7.2.18: yes", "7.2.17: yes", "7.2.13: yes", "7.2.14: translate as a
follow-up", "7.2.15: let's keep it", "7.2.16: ye" (read as yes), "P22: block", "P24: yes" (`plan/patches.md` 7.1.33 to
7.1.40). So: 7.2.11 (b), in `DSE_6` `OutboundConnection` refuses its plain fallback towards a peer at a pre-4.0 or
unknown version, a follow-up commit on P18 and on the integration branch; 7.2.18 (b), the exception of the removal
extended to an HCD 2.0 node lost during the upgrade and the replacement's refusal reworded to the removal, a follow-up
commit on P15 and on the integration branch, the runbook's section 6 entry to follow once the code lands; 7.2.17, P21
stays on the preview branch; 7.2.13 (b), "or repair the view" in the advice of a kept view batch, a follow-up commit on
P20 and on the integration branch; 7.2.14, the view updates DSE stored on its own disk translated by a new patch, P26,
"DSE 6 compatibility: view updates DSE stored on its own disk", on P20 (its entry, a row of the summary and of section
8, planned); 7.2.15, the origin PR of the preview keeps the label `dse-to-hcd2`, the skill unchanged; 7.2.16, the
silence threshold of a lost DSE node a system property, a follow-up commit on P15 whose worker names it (1.6 of the plan
records it once known); 7.2.19 and 7.2.20, `HINTS_COMPRESSION` (with the header check) and `STALE_REPORT` (24 hours, 10
minutes) stay blocking. Recorded as decided; the code is in progress, and the documents change with each follow-up as it
lands. `PREFLIGHT.md` and the reference say both findings are confirmed, and the reference's Header history adds it.

`plan/patches.md` records P21 to P25 as opened (their entries: files, deviations, review changes, behaviour, gates,
integration commits, restore lists), the rows of 1.2, C6 and C7 done in the tool, the sizes, the shared-files table
(seven rows), the graph and the preview branch, the titles, authors and labels of section 4, the completeness check
(section 5, and under P15, P19 and P20), section 6 (the commits, the renames in the documents and the lab, C6 in the
documents), the decisions made while preparing and the owner's answers (7.1.33 to 7.1.40), 7.2.11 and 7.2.13 to 7.2.20
decided, the new P26 (its entry, the summary, the graph, the merge waves, the status), the follow-ups of P15, P18 and
P20, risk 7.3.6 and the status rows; `plan/stages.md` the decision; `plan/runbook-sources.md` the sources and the
counts; `README.md` the status.

Decision 3dy records it.

## 2026-10-30 — the follow-ups of P15, P18 and P20 done, P26 opened, every PR ported to origin (3dz)

**P20's follow-up** (7.2.13, the owner's "7.2.13: yes", 3dy): `8bce824c5b`, the second commit of fork PR #96, on
2026-10-30; on the integration branch `cdfe5b5737`, built on `a534eda18a` (the merge of 3dy's documents). The ERROR of
a kept batch whose mutation writes to a view now says, in every mode, "repair the view <ks.view> on every node (the view
replicas that miss its updates are usually other nodes), which restores the lost view rows that another replica of the
view holds, or repair its base table <ks.table>, which restores the lost view rows only where the replicas of the base
table differ, or rebuild the view (drop it and create it again, with materialized_views_enabled: true), which restores
all the view rows", followed in `DSE_6` by " (once the DSE 6 upgrade is finished)" (with P15's longer suffix on the
integration branch, by the sibling rule). The batchlog holds the view updates for a paired view replica, usually
another node, hence the repair of the view on every node, first. `DseBatchlogReplayTest` asserts it.

**P18's follow-up** (7.2.11, the owner's "7.2.11: b", 3dy): `c840621f9c`, the second commit of fork PR #90, on
2026-10-30; on the integration branch `a47965428c`. In `DSE_6`, when the configuration encrypts the connection to a peer
(`all`, or `dc` and `rack` towards another data center or rack) and the peer is not known at messaging version 4.0 or
later (neither the connection's versions nor the node's know it there; a DSE version gossiped by a DSE node, 256 or
more, counts as the dialect), the SSL fallback `NO_SSL` is replaced by `SERVER_CONFIG` in messaging and not tried in
streaming (`DseTlsPorts.sslFallback`, called by `OutboundConnection` and `NettyStreamingConnectionFactory`), with a WARN
once per peer ("DSE 6 compatibility mode: refusing the unencrypted fallback of the internode connections to {peer}:
…"); peers known at 4.0 or later, unencrypted connections and mode `NONE` keep the upstream fallback. New test
`DseTlsFallbackTest`. The refusal also covers streaming connections: beyond the owner's decision, at the reviewer's
suggestion; put to the owner as `plan/patches.md` 7.2.21 (owner to confirm; recommended: keep it).

**P26 opened** (7.2.14, the owner's "7.2.14: translate as a follow-up", 3dy): draft fork PR #104, `HCD-608: [P26] DSE 6
compatibility: view updates DSE stored on its own disk`, label `dse6-split`, branch `dse6/p26-view-stored-updates` on
`dse6/p20-view-wire` at `8bce824c5b`, one commit, `7c43bffe6e`, opened on 2026-10-30; 12 files, +1 164/−42 (6
production files, +211/−37; 6 test files, +953/−5); three review rounds, clean; merges after #75. On the integration
branch `a19d77fdaa`. The view updates DSE 6.8 and 6.9 stored in their own layout (batches of their batchlog, hints,
and, beyond the plan's entry, commit log segments), decoded at `VERSION_DSE_68` (168) and naming DSE's hidden column of
the view, are translated as on the wire (`DseViewWireFormat.translatesStored`, `inboundHiddenColumn`,
`resolveStoredHiddenColumn`; an overload of `Columns.deserialize`; `SerializationHeader.deserializeForMessaging`), so
the batch is replayed, the hint converted and delivered, the commit log mutation replayed; only when the catalog lists
exactly that column, else the behaviour of before with a WARN once per view, not counted as a refusal in
`compatstatus`. DSE 6.0 (version 12) is not translated; the startup order was already right; behaviour outside `DSE_6`:
none. No DSE-written fixture holds a stored view update: `DseFixtures.dse68Mutation` builds them in DSE's layout,
checked byte for byte against the hints fixtures; for the collection, a real DSE hints file and a `system.batches` row
holding a view update.

**P15's follow-up** (7.2.18 and 7.2.16, the owner's "7.2.18: yes" and "7.2.16: ye", 3dy): `8a4b6c9b18`, the second
commit of fork PR #95, on 2026-10-30; P16 restacked on it as `9a9b2aead8` (a javadoc and an import of its tests), P17 as
`bdc0f8c00e` (the same patch); on the integration branch `c033c63435`. `DseUpgradeGuards.isLostNode` counts as lost,
with the same silence rule, a DSE 6 node or a node of this software (it gossips 4.0 or later, as
`DseDialectVersions.gossipedVersion40OrLater`, now public, reads it); `removenode` is allowed once every DSE 6 node
still in the cluster is lost; a removed node leaves the ring and the record of DSE 6 peers, so the start in `NONE`
passes and the flag drop is reachable. The silence is the system property
`cassandra.internode_compatibility_mode.lost_node_silence_seconds`: unset, the old rule (the largest of 30 minutes,
`max_hint_window` and twice the ring delay); its floor the larger of one minute and twice the ring delay (60 seconds by
default); below it, or not a whole number, the start is refused by the new `StartupChecks.checkLostNodeSilence`, in
every mode; a value taken is logged at INFO. The test hook `setLostPeerSilenceMillis` is gone (`plan/patches.md` 1.5);
new `StorageService.DEFAULT_RING_DELAY_MILLIS`; new in-JVM `Dse6LostNodeOfThisSoftwareTest`. The replacement's refusal
names only the removal; the WARNs of the allowed removals give the silence in seconds and name "the DSE 6 node <node>"
or "the node <node> of this software".

**Every PR ported to origin.** Found while recording this round: on 2026-10-30 the owner ported the PRs not yet ported,
P13 to P17, P19 to P26 and the preview's mock PR, as `datastax/cassandra` #2751 to #2764 (drafts, the fork PR's title,
head and base, label `dse-to-hcd2`; the fork PRs have the comment and the label `dse6-ported-to-origin`), and the
origin ports of P03, P06 and P07 now have the restacked heads and bases; every origin head equalled its fork PR's
(checked through the unauthenticated REST API), but those of the preview branch and of P21 to P25, which their rebuild
and rebase then moved on the fork, for the skill to sync.

**The completeness check** (section 5 of `plan/patches.md`), run with `git merge-tree` on `b8bdd16490` with the tops of
P00, P17, P18, P26, P25 and P21, against the integration branch at `c033c63435`: P26's top conflicts on the sibling
rule's sentence of `DseViewHiddenColumnCatalog` alone (P26 extends the class javadoc after it, without a conflict of its
own), and P25's top, on the stale preview branch, on three files the preview's rebuild settles; resolved with the
integration branch's content, the union differs from the integration branch in the same 12 files as at 3dy: no split
error, nothing new for the sibling rule.

**The preview branch rebuilt, P21 to P25 rebased, P22 amended** (in the same round, by another worker): the preview
branch is `a7b7c2fcf5`, `main-5.0` at `b8bdd16490` with merges of P00, P17 (the chain P01 to P17), P18 and P26 (P19,
P20 and P26), the body of the mock PR #94 updated; P21 `17ac3d75af`, P22 `180569f3ab`, P23 `b8a9327335`, P24
`2af97becd5`, P25 `bb7eb312ad`, all the same patches but P22, amended for 7.2.19 (17 files, +6 012/−3). Read in DSE
6.9.26's jars: DSE encrypts its hints files with `dse.yaml`'s `system_info_encryption`, through its encrypting
compressor (`EncryptingLZ4Compressor`), which the header records as the hints compression, and decrypts them with the
key the header names, from its key provider, so the key must stay in place while the old files drain; not with
`transparent_data_encryption_options`, as the documents said since 3dy (read in DSE 6.9.26's code; DSE 6.8 not
checked; the collection's answer A06, Q06.08, of medium confidence, had named transparent data encryption for the
hints, and is annotated). The remedy of `HINTS_COMPRESSION`'s finding on the files now names
`hints_compression` and `system_info_encryption`, the restart of DSE, the key kept in place and the wait;
`HINTS_UNREADABLE` and the step `Hints:` say "compressed or encrypted". On the integration branch `2b49cfe285`, which
the integration branch and `dse-to-cc5-split-fixes` point at. Run again on those heads, against `2b49cfe285`, the
completeness check finds the one conflict of the sibling rule's sentence and the same 12 files: no split error. 7.2.19
is implemented. Left, for the owner (`plan/patches.md` 7.2.22): the tool's `TDE_COMMITLOG` still says that
`transparent_data_encryption_options` encrypts DSE's hints, and the node-level `TDE_TABLE` for `system_info_encryption`
names neither the restart nor the hints encrypted before; recommended: fix the texts in a small follow-up of P22 (and
the integration branch), since they are wrong, not just incomplete; or leave them, TDE being out of scope.

**The documents.** `RUNBOOK.md` and `RUNBOOK-REFERENCE.md`, same section numbers: section 6's entry is now "A node lost
for good during the upgrade" (anchor `s6-lost-node` kept, its label changed in `tools/check-runbook-split.sh`), for a
DSE node or an HCD 2.0 node, with P15's follow-up texts: the replacement's refusal naming only the removal (step 5), the
WARNs in seconds and with the kind of node, the refusal of `removenode` naming the kind of node, step 2's threshold
settable by the new property with its floor, its startup refusal and its INFO line (appendix A.7 quotes the refusals),
steps 3 and 4 for "DSE nodes other than the lost node", without "An HCD 2.0 node lost during the upgrade cannot be
removed … report it" (and the reference's paragraph "not covered"); still not validated until the lab check A62, which
should now also cover a stopped HCD 2.0 node and the property. Section 6's entry on a batch that cannot be decoded
quotes P20's new advice and, with the reference's section 3b step 3b and appendix A.10, says that the view updates DSE
stored are now replayed, with P26's WARN when they cannot be translated (where the reference said such a batch always
gets the ERROR). Section 1 has a new paragraph, "Internode TLS: no plain-text retry towards DSE nodes" (anchor
`s1-tls-fallback`, accepted in the script, rows of Appendix R), required for DSE 6.8 and 6.9: what the refusal does in
`DSE_6`, that `optional` has no effect with `dc` or `rack`, that TLS must work between the upgraded nodes and every DSE
node they encrypt to, that a DSE node that accepts only plain text stays unreachable until it accepts TLS (the case of
`all` without `optional: false`, an unset `optional` counting as `true` when a keystore is set, and a DSE node without
TLS), and the WARN (appendix A.9 and a row of section 6's table, and a sixth item of "Security first"); `SECURITY.md`
has a new section 4 with the same facts, its title and introduction widened to it. The hints encrypted by DSE:
`PREFLIGHT.md` (the rows of `HINTS_COMPRESSION` and `HINTS_UNREADABLE` with the tool's new texts; `TDE_COMMITLOG`'s row
says that DSE 6.9.26 encrypts its hints with `system_info_encryption` instead, where the tool's message names the hints;
`TDE_TABLE`'s adds the restart and the hints encrypted before), the runbook's section 1 and appendix B, and the
reference's "Required DSE release", appendix A.10 and appendix B name `system_info_encryption` where they named
`transparent_data_encryption_options`; section 0 of both files names `system_info_encryption` among what the cluster
must not use, and appendix B gives its remedy; the preflight blocks on it with `TDE_TABLE`, on the key
`hints_compression` and on the files' headers with `HINTS_COMPRESSION`, as the documents now say; the collection's
answer A06 (Q06.08) is annotated. Appendix A.10 of `RUNBOOK.md` says that a DSE commit log mutation that cannot be
translated keeps the node from starting: stop and report. The "Not validated" lists, the status block of `RUNBOOK.md`
and a line of the reference's Header history name these corrections of 2026-10-30, awaiting the upgrade owner's
approval; "The procedure in brief" and section 1 item 5 say "a node lost for good". `OVERVIEW.md` §3 (the exception for
a node, DSE or HCD 2.0), §6 (the corrections) and §8, whose counts are measured again against `b8bdd16490` at
`2b49cfe285` (152 main files, +23,915/−544; 847 test files, +62,750/−289; 999 files, +86,665/−833: group 1 +107 in its
tests, group 2 +7, group 3 +122 and one main file, `NettyStreamingConnectionFactory`, with +513 and one test file in its
tests, group 4 +173 and +159, group 6 +7 and +491, group 10 +92 and +211, group 11 +27 and +42, group 14 +363 and two
test files, group 12 +5 and +24, P22's remedy). Checked with `tools/check-runbook-split.sh`.

`plan/patches.md` records the four follow-ups as implemented (the entries of P15, P18, P20 and P26, with their files,
behaviour, gates and integration commits; the rows of 1.2, P26's among them; 1.5, the hook gone and a reset added; 1.6,
the tenth property; the sibling rule of 1.8 and the shared-files table, P26's rows and the sentence of
`DseViewHiddenColumnCatalog`; the summary's sizes; section 4, the ports and the preview being rebuilt; section 5's run;
7.1.33 to 7.1.35, 7.1.37 and 7.1.39 done; 7.2.11, 7.2.13, 7.2.14, 7.2.16 and 7.2.18 implemented, with the owner's
words; 7.2.19 corrected (the setting that encrypts DSE's hints) and implemented, with the earlier wrong sentence marked;
the new 7.2.21, streaming in P18's refusal, and 7.2.22, the tool's TDE texts, for the owner; section 8, P26 open as
#104 on P20, merging after #75, the heads, P16 and P17 restacked, P21 to P25 rebased on the rebuilt preview branch,
P22 amended, every PR ported); `plan/stages.md` the decision; `plan/runbook-sources.md` the sources and the counts;
`README.md` the status.

Decision 3dz records it.

## 2026-10-30 — the preflight tool's TDE texts fixed, P18's streaming refusal kept (3dz)

The owner answered 7.2.21 (7.1.41: P18's refusal of the plain-text retry kept on streaming connections, no code change:
no streaming with a DSE 6 node works with this software anyway) and 7.2.22 (7.1.42: the preflight tool's TDE texts
fixed, no new detection, since the TDE gates go away once TDE support lands). P22's follow-up `d99b74159b`; P23 to P25
rebased on it (`4500dfd9af`, `86155e3946`, `9c3ecca631`); `57a86d1e49` on `dse-to-cc5-split-fixes`, built on the
integration branch at `f8502591f8`, which fast-forwarded to it, then merged with `97a74f49e7` as `e3750a9afb`; it
replaces `ccfdbce99b`, made on `2b49cfe285`, with the same patch and the same code tree, tested there
(`DsePreflightTest`, checkstyle). The code of DSE 6.8.65 and 6.9.26 shows that `system_info_encryption` also encrypts
`system.batches`, `system.paxos`, `system_backups.backup_stores` and `system_backups.backup_configurations`, the commit
log and the saved caches, and that `transparent_data_encryption_options` adds nothing to a hints file's header:
`TDE_COMMITLOG` now names the commit log only, `TDE_TABLE`'s remedy rewrites the four tables (`nodetool upgradesstables
-a system batches paxos` and `nodetool upgradesstables -a system_backups`) with the system key kept until the rewrite is
done and the older hints files are delivered, and both `HINTS_COMPRESSION` remedies say "compressed or encrypted".
`PREFLIGHT.md`, both runbooks, `OVERVIEW.md` (its counts measured again at `57a86d1e49`: 152 main files, +23,931/−544;
847 test files, +62,793/−289; 999 files, +86,724/−833, group 12 +16 and +43), `README.md`, `plan/stages.md`,
`plan/runbook-sources.md`, `plan/patches.md` and the annotation of A06 follow (`97a74f49e7` and this entry's commit).
Still deferred, as new detection: commit log segments and `system_backups` sstables left encrypted.

Decision 3dz (`plan/stages.md`) records it.
