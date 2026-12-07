# Implementation plan: single-hop in-place upgrade DSE 6.9 → CC5

Branch: `dse-to-cc5` (from `main-5.0`). Written 2026-09-23. This is the plan of record; update it as
questionnaire answers arrive (`collect/answers/`). Every work package (WP) lists the answers it
depends on.

## 0. Goal and non-negotiables

* A cluster running DSE 6.9 (latest patch) is upgraded **node by node** to this code line. At every
  moment the cluster serves reads and writes at the consistency levels the application already uses.
* No intermediate product (HCD 1.2) is installed. No data is copied to a new cluster.
* Any upgraded node can be **rolled back** to DSE 6.9 (binary swap after drain) as long as the
  cluster is still in the compatibility mode; after the mode is dropped, rollback is by snapshot only.
* Compatibility is enabled by a configuration flag (`plan/compat-mode-design.md`). When every node
  runs CC5 the flag is removed with one more rolling restart, and the code paths it enabled become
  dead code that can be deleted in a later release.
* No DSE code enters this repository. Facts come from `collect/answers/` and from a lab with DSE
  binaries.
* The result includes an automated procedure that performs and verifies the upgrade on real
  hosts (`plan/upgrade-automation.md`), not only tests.

## 1. Strategy in one paragraph

DSE 6.9 talks to non-DSE peers in the **Cassandra 3.0.14 internode dialect** (messaging version 11).
HCD 1.2 (`origin/hcd-1.2.3` in this repository, Cassandra 4.0 line) interoperates with DSE 6.8/6.9
exactly that way and is a supported upgrade source for CC5. `main-5.0` deleted the pre-4.0 dialect.
We therefore **port the pre-4.0 dialect from `origin/hcd-1.2.3` back into `main-5.0`, behind a flag**,
adapt it to the 5.0 serializers (extended deletion times, DS-specific message extensions, Paxos v2),
add DSE-aware rules for gossip, schema agreement and storage, and validate against real DSE 6.9
binaries. DSE source is only needed for what cannot be observed from the outside: retry logic,
refusal rules, digest algorithms, and the exact deviations of DSE's OSS serializers.
Fallback if Q02.01 says DSE 6.9's `OSS_40` dialect is real and complete: negotiate `VERSION_40`
instead and skip most of WP2–WP4. Do not count on it.

## 2. Work packages

### WP0 — Facts and lab (blocks everything)

Scope:
1. Collector answers `Q01`–`Q05` (blocking), then `Q06`–`Q11`.
2. Lab: three DSE 6.9 nodes from tarballs (Q11.01–Q11.02), plus one HCD 1.2 node built from
   `origin/hcd-1.2.3` as the **known-good reference peer**. Capture DSE↔DSE and DSE↔HCD 1.2
   traffic (`tcpdump` on the storage port) and keep the captures as golden data for WP2–WP4 tests.
3. Data set generator: `cassandra-stress` profiles plus hand-written CQL covering every type
   (collections, frozen and non-frozen UDTs, tuples, counters, static columns, TTL, tombstones of
   every kind, wide partitions, `COMPACT STORAGE` converted tables), SAI indexes, MVs, Paxos rows,
   batches, hints in flight. Reused by every test level.

Deliverables: `collect/answers/*`, captures, a `lab/` directory with scripts to bring the lab up
(see `plan/upgrade-automation.md`, lab mode).

### WP1 — Compatibility mode flag and lifecycle

Scope: the `internode_compatibility_mode: DSE_6` setting (design in `plan/compat-mode-design.md`):
config plumbing, startup validations, JMX/`nodetool` visibility, the rules for entering and leaving
the mode, and the "refuse to start without the flag when DSE peers are known" safety net.

Touch points: `config/Config.java`, `config/DatabaseDescriptor.java`, `conf/cassandra.yaml`,
`service/StartupChecks.java`, `db/SystemKeyspace.java` (peers' release versions),
`tools/nodetool/*` (a `compatstatus` command), `utils/StorageCompatibilityMode.java` (forced `HCD_1`).

Depends on: Q01.04, Q04.11 (how to recognise a DSE peer in `system.peers` and gossip).

### WP2 — Internode handshake and framing (pre-4.0)

Scope: re-add, gated by the flag, the pre-4.0 3-message handshake and the DSE detection, ported from
`origin/hcd-1.2.3`:
* `net/HandshakeProtocol.java`: `Initiate` pre-4.0 encoding/decoding, `Accept.respondPre40`,
  `ConfirmOutboundPre40`, the "≥ 256 means DSE, answer 3014" rule.
* `net/InboundConnectionInitiator.java`: pre-4.0 paths (`confirmPre40`, DSE first-attempt refusal
  and retry acceptance), `net/OutboundConnectionInitiator.java`: pre-4.0 negotiation and result codes,
  `ClosedOutboundConnectionException` logging from HCD-136.
* `net/AcceptVersions.java`: the `dse` field; `MessagingService.minimum_version` lowered to
  `VERSION_30` only when the flag is on (keep `accept_messaging` construction lazy so tools and the
  non-flag path are unchanged).
* `net/InboundConnectionSettings.java` / `OutboundConnectionSettings.java`: legacy (unframed,
  uncompressed, optional-TLS) settings for pre-4.0 peers; SSL port selection (Q01.09, Q02.08).
* `net/StartupClusterConnectivityChecker.java`: already skips DSE; verify with raw version 11.

Depends on: Q02.* (all), Q01.05, Q01.09. Acceptance: a CC5 node and a DSE 6.9 node establish
small/large/gossip connections both ways; `nodetool gossipinfo` on DSE shows the CC5 node; captures
of the handshake match the DSE↔HCD 1.2 golden captures byte for byte except addresses/timestamps.

### WP3 — Message header, verbs, parameters (pre-4.0)

Scope: port `Message.java` pre-4.0 codec (`serializePre40`/`deserializePre40`/`extractHeaderPre40`,
params encoding, failure responses) and `Verb.toPre40Verb()` plus the reverse mapping of OSS verb ids
on inbound; `ForwardingInfo`, `InetAddressAndPort`, `RequestFailureReason` pre-4.0 branches. Decide,
per verb, one of: `MAPPED` (has an OSS id), `NEVER_SENT_TO_DSE` (coordinator must not pick a DSE
replica for it, or must fail fast), `TRANSLATED` (e.g. Paxos v2 verbs → v1 flow).

Depends on: Q02.12, Q02.13, Q03.01–Q03.05. Acceptance: unit tests round-trip every mapped verb header
against golden bytes from the captures; `MixedModeMessageForwardTest`-style in-JVM test passes with
the pre-4.0 dialect (see WP10).

### WP4 — Payload serializers at messaging version 11

Scope, by traffic class, in this order (each is a milestone of its own):
1. **Gossip**: `EndpointState`/`VersionedValue`/digests already have pre-4.0 branches on `main-5.0`
   (HCD-241); verify `GossipDigestSyn` cluster id/partitioner values (Q04.09) and `Echo`.
2. **Writes**: `Mutation`, `PartitionUpdate`, `UnfilteredRowIteratorSerializer`, `SerializationHeader`,
   `CounterMutation`; never emit extended (year-2106) deletion times to a v11 peer (in `HCD_1` mode
   they are never produced; add an assertion); the DSE `maxTimestamp` long only at `VERSION_DSE_68`
   (Q03.06 says whether v11 carries it).
3. **Reads**: `ReadCommand` family, `ColumnFilter` (the "select * on system tables" bug from HCD-136,
   Q03.07), `DataLimits` DSE ordinals (already present), `RowFilter`, `ClusteringIndexFilter`,
   `PagingState`, `ReadResponse` (no repaired-data digest at v11), digest computation identical to
   DSE's (Q03.08). DS-only extensions (ANN options, index hints, `MultiRangeReadCommand`) must be
   rejected or degraded before choosing a DSE replica.
4. **LWT**: Paxos v1 messages at v11; require exactly `paxos_variant: v1` while the flag is on; refuse
   any other variant at startup and at runtime in compat mode (Q03.09, Q10.07; decision 3o).
5. **Hints, batchlog**: `HintMessage` at v11, re-serialization of stored hints for v11 peers,
   `Batch` at v11 (Q03.10, Q03.11, Q07.05, Q07.06).
6. **Schema**: see WP6.
7. **Operations**: truncate, snapshot, replication-finished, echo, shutdown (Q03.15).
8. **Never**: streaming and repair to DSE peers are refused with a clear error (WP7 ensures the
   operations are blocked before they start).

Touch points: `db/Mutation.java`, `db/partitions/PartitionUpdate.java`, `db/rows/*Serializer*.java`,
`db/SerializationHeader.java`, `db/ReadCommand.java`, `db/SinglePartitionReadCommand.java`,
`db/PartitionRangeReadCommand.java`, `db/filter/*.java`, `db/ReadResponse.java`,
`service/pager/PagingState.java`, `service/paxos/*`, `hints/HintMessage.java`, `batchlog/Batch.java`,
`dht/AbstractBounds.java`, `db/DeletionTime.java` (`supportsExtendedDeletionTime` false for v11).

Depends on: Q03.06–Q03.16. Acceptance: golden-byte unit tests per serializer; mixed-cluster lab
tests for reads/writes/LWT/hints/batches at every consistency level with a DSE coordinator and with
a CC5 coordinator; zero read-repair storms (digest equality) measured over a long run.

### WP5 — Gossip and membership rules

Scope:
* Publish what DSE expects: `RELEASE_VERSION` as `5.0.x` (Q04.04 decides whether DSE tolerates it;
  if not, publish the value DSE tolerates only while the flag is on and record the real version in
  another state), `NET_VERSION` value (Q01.06, Q04.06), address states with and without ports
  (Q04.07), no `DSE_GOSSIP_STATE` unless Q04.03 shows DSE needs a minimal one (then emit a minimal,
  documented JSON with `workload: Cassandra`, `active: true`, version fields).
* Read DSE states: ignore `DSE_GOSSIP_STATE`, map `NET_VERSION ≥ 168` → 3014 for pre-handshake needs,
  `SSTABLE_VERSIONS` parsing of DSE strings.
* Version-based feature gates: `Gossiper.hasMajorVersion3OrUnknownNodes()`,
  `isUpgradingFromVersionLowerThan(...)` must return "upgrading" while DSE peers exist so that
  `system_distributed`/tracing new columns, Paxos v2, SAI/sstable version bumps and any
  5.0-only behaviour stay off.
* `system.peers`/`peers_v2` rows for DSE peers: keep `dse_version`/`workload` columns readable by
  drivers if Q08.04 says drivers need them (a `system.peers` column addition in compat mode).

Touch points: `gms/Gossiper.java`, `gms/EndpointState.java`, `gms/VersionedValue.java`,
`service/StorageService.java` (`updateNetVersion`, peer info), `db/SystemKeyspace.java`.

Depends on: Q04.*, Q01.04, Q01.06, Q10.01, Q10.04. Acceptance: `nodetool status` on both sides shows
all nodes `UN` for hours; restarting either kind of node is detected as the same node; no
`ArrayIndexOutOfBounds`/parse errors in either log.

### WP6 — Schema agreement and schema exchange

Scope:
* Compute the **same schema version UUID** as DSE for the same schema (Q05.03): a compat-mode digest
  that hashes exactly the tables/rows/columns DSE hashes, ignoring 5.0-only columns; publish it in
  gossip while DSE peers exist. Without this, both sides see permanent disagreement.
* Never push 5.0-shaped schema mutations to DSE peers; answer DSE pull requests with a
  **filtered** mutation set containing only DSE-known columns (Q05.01, Q05.02).
* Never pull schema from DSE peers (our on-disk schema is the source of truth for an in-place
  node); keep `MigrationCoordinator.shouldPullFromEndpoint` refusing them and make sure that does not
  cause endless pull attempts or "schema disagreement" alarms in our own tooling.
* Load DSE schema artefacts: `nodesync` and other DSE table params/extensions kept opaque
  (Q05.05), DSE keyspaces with `EverywhereStrategy`, DSE custom index classes turned into no-op
  indexes automatically in compat mode (instead of the `-Dcassandra.index.unknown_custom_class.ignore`
  property), DSE custom types (`DateRangeType`, geo types) already ported, scripted UDFs marked broken.
* DDL freeze: in compat mode, refuse DDL statements on CC5 nodes with a clear message (operators
  run DDL on DSE nodes only, or not at all) unless a system property overrides.

Touch points: `schema/SchemaKeyspace.java` (digest, `convertSchemaToMutations` filtered variant),
`schema/MigrationCoordinator.java`, `schema/SchemaPullVerbHandler.java`, `schema/SchemaPushVerbHandler.java`,
`schema/TableParams.java`/`TableAttributes.java`, `index/SecondaryIndexManager.java`,
`cql3/statements/schema/*` (DDL guard).

Depends on: Q05.*, Q03.12. Acceptance: fresh DSE 6.9 three-node cluster + data set; upgrade one node;
`nodetool describecluster` on every node shows one schema version; DSE logs show no pull attempts
towards the CC5 node failing; CC5 loads every DSE keyspace.

### WP7 — Storage compatibility and operational blocks

Scope:
* Force `storage_compatibility_mode: HCD_1` while the flag is on; force `sstable.selected_format: bti`
  with version `cc` only if Q06.02 confirms DSE 6.9 reads `cc` correctly, otherwise add a writer
  for `bb` (bigger work: `BtiFormat` would need a `bb`-compatible writer variant) or accept that
  rollback requires `nodetool upgradesstables` not to have been run and CC5-written data to be
  re-streamed after rollback. Decide after Q06.02/Q06.12.
* Big format tables: DSE reads ≤ `me`, CC5 writes `nb`. Preflight requires all tables to be
  trie/bti before the upgrade, or accepts loss of rollback for big-format tables.
* Commit log at `VERSION_40` is unreadable by DSE: rollback procedure always drains first; CC5
  startup in compat mode refuses if DSE commit log segments (`680`) are present un-replayed?  No:
  CC5 must **replay DSE commit logs** on first start after an unclean stop (Q06.05). Verify the
  existing `CommitLogDescriptor` mapping `680 → VERSION_DSE_68` and the `Mutation` deserializer at
  `VERSION_DSE_68` cover it; add tests with a real DSE segment (there is one under
  `test/data/udt/dse/commitlog/`, add a 6.9 one).
* Hints files written by DSE (Q06.06): readable or discarded with a warning; hints for DSE peers
  written by CC5 delivered at v11.
* TDE: map `dse.yaml` key provider settings to this tree's `Encryptor` configuration (Q06.08);
  refuse to start in compat mode if a TDE table's key cannot be resolved.
* Block in compat mode: bootstrap/replace/decommission/removenode/rebuild/repair/`upgradesstables`
  (the last one until the flag is dropped), NodeSync-related tables writes, `nodetool import`.
* Config translation rules for `cassandra.yaml` + `dse.yaml` → CC5 `cassandra.yaml` (Q09.*), used by
  the automation and documented for manual use.

Touch points: `utils/StorageCompatibilityMode.java`, `io/sstable/format/bti/BtiFormat.java`,
`db/commitlog/*`, `hints/*`, `service/StorageService.java` (operation guards), `io/compress/Encryptor.java`.

Depends on: Q06.*, Q07.02, Q09.*. Acceptance: rollback rehearsal (WP9) passes; a DSE node's
unclean-stop commit log replays on CC5 with data verified row by row.

### WP8 — Startup and runtime safety checks

Scope (all in `service/StartupChecks.java` and `MessagingService`/`Gossiper` runtime checks):
* Refuse to start **without** the flag when `system.peers` or gossip shows any DSE peer.
* Refuse to start **with** the flag when the data directory contains 5.0-only artefacts
  (`oa`/`da` sstables, `VERSION_50` commit logs) or `storage_compatibility_mode` is not `HCD_1`.
* Refuse to drop the flag (at restart) while any DSE peer is still in gossip.
* Warn loudly, periodically, while in compat mode; expose `internode_compatibility_mode`,
  per-peer messaging version and "DSE peers seen" over JMX and `nodetool compatstatus`.
* Refuse any `paxos_variant` other than `v1` (decision 3o), SAI version bumps, `UPGRADING`/`NONE` storage modes while in compat mode.

Depends on: WP1, Q01.04. Acceptance: unit tests for each check; documented error texts.

### WP9 — Rollback

Scope: the per-node rollback procedure and its code support: `nodetool drain` on CC5, stop, restore
`cassandra.yaml`/`dse.yaml`, start DSE 6.9; DSE must accept the node (Q06.12). Code support: CC5 in
compat mode writes nothing DSE refuses at startup, or the automation deletes/relocates it
(commit log segments after drain are empty; hints files at `VERSION_40` moved aside; saved caches
deleted). `SystemKeyspace.snapshotOnVersionChange` already snapshots system tables on first CC5 start;
document how to restore them if DSE refuses the rewritten `system.local`.

Depends on: Q06.12, WP7. Acceptance: rollback rehearsal in the lab after 1 h of mixed traffic,
including a schema change made on a DSE node while mixed; the rolled-back node serves reads/writes,
`nodetool status` consistent, no data loss measured by the canary.

### WP10 — Testing

Levels, cheapest first:
1. **Unit, golden bytes**: every pre-4.0 serializer tested against bytes extracted from the lab
   captures (WP0), stored under `test/data/dse-6.9/wire/`. Also DSE commit log/hints/sstable fixtures.
2. **In-JVM dtests without DSE**: HCD-136 kept `-Dds.current_messaging_version=11` on the 4.0 line,
   which makes an HCD 1.2 node speak **exactly the 3.0.14 dialect**. Build the `origin/hcd-1.2.3`
   dtest jar, add an upgrade edge "HCD 1.2 forced to v11 → CURRENT" in
   `test/distributed/org/apache/cassandra/distributed/upgrade/UpgradeTestBase.java`, and run the
   existing `MixedMode*` upgrade tests through it. This exercises WP2–WP4 continuously in CI with
   no DSE artefact. It does not exercise DSE's refusal rules, gossip JSON or schema digest (WP5/WP6).
3. **Lab with DSE binaries** (`ccm` or containers): the real thing, driven by the automation tool in
   lab mode: fresh DSE 6.9 cluster → data set → canary traffic → rolling upgrade → post checks →
   rollback rehearsal → flag removal → `upgradesstables` → `NONE` mode. Needs the DSE tarball in a
   private artifact store; runs nightly, not per PR.
4. **Long soak**: 24 h mixed cluster with the canary, watching dropped messages, read repair counts,
   schema version flaps, hint backlog, GC.

### WP11 — Upgrade automation

Requirements in `plan/upgrade-automation.md`. Implemented after WP2–WP6 work in the lab, because the
lab scripts of WP0 are its first incarnation.

### WP12 — Documentation and removal plan

Operator runbook (preflight checklist, per-node steps, rollback, flag removal), the list of DSE
features that must be removed before the upgrade (Search, Graph, Analytics, DSEFS, Advanced
Replication, tiered storage, LDAP/Kerberos auth, scripted UDFs, continuous paging clients), driver
requirements (protocol v4 pinned, Q08.03), and a ticket to delete the compat code paths one release
after the last supported DSE source version.

## 3. Sequencing and milestones

| Milestone | Definition of done | Needs |
|---|---|---|
| M0 | Answers to Q01–Q05 received; lab up with DSE 6.9 ×3 + HCD 1.2 ×1; captures stored | WP0 |
| M1 | CC5 node joins the DSE ring: handshake both ways, `UN` on both sides, stable for 1 h | WP1, WP2, WP3, WP5 (gossip part) |
| M2 | Reads and writes at ONE/QUORUM/ALL with either side coordinating; digests agree; paging works | WP4 (1–3) |
| M3 | LWT, counters, hints, batches, MVs work mixed; schema version agrees; DDL guard in place | WP4 (4–7), WP6 |
| M4 | Full rolling upgrade of the lab cluster under canary traffic with zero failed requests; flag dropped; storage modes advanced | WP7, WP8 |
| M5 | Rollback rehearsal passes | WP9 |
| M6 | In-JVM dtests (v11-forced HCD 1.2) and lab suite green in CI | WP10 |
| M7 | Automation tool performs M4+M5 end to end on VMs (not `ccm`) | WP11 |
| M8 | Runbook published; removal ticket filed | WP12 |

Rough sizes (engineering weeks, one engineer, excluding waiting for answers): WP0 2, WP1 1, WP2 2,
WP3 2, WP4 6, WP5 2, WP6 3, WP7 3, WP8 1, WP9 1, WP10 4, WP11 4, WP12 1. Total ≈ 32 weeks of effort;
much of WP4/WP10/WP11 can run in parallel once M1 is reached.

## 4. Risks and unknowns

| # | Risk | Impact | Mitigation / decision point |
|---|---|---|---|
| R1 | DSE refuses to coordinate with a peer lacking `DSE_GOSSIP_STATE` or with an unknown release version (Q04.03, Q04.04, Q10.04) | Zero-downtime impossible without faking DSE identity | Emit a minimal `DSE_GOSSIP_STATE`/tolerated version only in compat mode; if DSE needs more than that, escalate: the single hop may not be zero-downtime |
| R2 | Schema digest cannot be reproduced (Q05.03) | Permanent schema disagreement, drivers refuse DDL, DSE keeps pulling | Freeze DDL cluster-wide during upgrade; make DSE's pull requests get a filtered answer; tolerate disagreement in our tooling |
| R3 | Read digest mismatch between DSE and CC5 for identical data (Q03.08) | Read-repair storm, latency | Golden tests on digests; if unavoidable, disable digest reads towards DSE replicas (always data reads) in compat mode |
| R4 | DSE 6.9 cannot read bti `cc` (Q06.02) | Rollback loses CC5-written sstables | `bb` writer variant, or rollback = restream from other replicas after rollback (documented) |
| R5 | DSE's OSS serializer deviates from Apache 3.0.14 in ways HCD 1.2 never hit (Q03.*) | Silent data corruption on the wire | Golden captures from DSE↔HCD 1.2; fuzz mixed reads/writes with row-by-row verification |
| R6 | 5.0 serializers have DS-only extensions (ANN, index hints, multi-range) that reach a DSE replica | Request failure | Replica selection excludes DSE peers for those request types in compat mode; fail fast with a clear error |
| R7 | TDE key material handling differs (Q06.08) | Encrypted tables unreadable after swap | Preflight verifies every TDE key resolves with CC5's `Encryptor` on a copy before the swap |
| R8 | DSE features in use that CC5 has no counterpart for (Search, Graph, Analytics, DSEFS, LDAP) | Application breaks after upgrade | Preflight refuses to upgrade until they are removed; documented |
| R9 | Drivers negotiate `DSE_V2` on the control connection and fail on CC5 nodes (Q08.03) | Client outage | Pin protocol v4 before the upgrade; preflight checks client protocol versions via `system_views.clients` on DSE if available |
| R10 | The effort estimate is wrong by 2× | Schedule | Milestone M1 is the go/no-go review point |

## 5. Decision log

* 2026-09-22: feasibility study recommended the two-hop path (DSE → HCD 1.2 → CC5). Superseded by the
  decision to build the single hop with a removable compatibility flag.
* 2026-09-23: chosen dialect is Cassandra 3.0.14 (v11), ported from `origin/hcd-1.2.3`; `VERSION_40`
  only if Q02.01 proves DSE 6.9's `OSS_40` is complete.
* 2026-09-23: rollback is a requirement; rollback of unflushed data is out of scope (drain first).
* 2026-09-23: DDL during the mixed period is frozen by the CC5 nodes themselves (guard), not only by
  documentation.

## 6. Update after round 1 of collection (2026-09-24)

Source: `collect/answers/A01–A11`, reviewed in `collect/REVIEW-ROUND1.md`. Only facts rated
CONFIRMED or PLAUSIBLE there are used; each carries its answer id. Open points are in
`collect/round2/`.

### 6.1 Facts that are now settled enough to design on

| Fact | Source | Effect on plan |
|---|---|---|
| DSE 6.9 talks to non-DSE peers in the pre-4.0 raw-stream dialect; its `OSS_40` entry keeps the same framing and 3-message handshake (no CRC frames) | A02.01, A02.07 | Dialect stays 11. The `OSS_40` fallback of §1 is dropped. |
| DSE's first handshake message carries `0xFF` in the version byte and its relative version (4 = 6.8.1+, 5 = 6.9.0–6.9.6, 6 = 6.9.7+) in the byte HCD 1.2 reads as `acceptVersions.max` | A01.05, HCD 1.2 decoder | WP2: accept any relative version ≥ 1, not only 4. Lab reference HCD 1.2 node needs `-Dcassandra.dse.messaging.version=6`. |
| OSS verb ids equal Apache 3.11 ordinals; unmappable verbs throw on the DSE side before sending; REPAIR group version is `null` at 11 | A03.02, A03.14 | WP3/WP7: repair impossible while mixed; enforce. `MULTI_RANGE_READ`, `AUTH`, `NODESYNC`, `BACKUP`, `CHANGE_FORWARDING` never cross. |
| Gossip ordinals 15–21 are DSE port/schema-compat/disk states; our ordinals 15–20 collide | A04.01, HCD-241 code | WP5 builds on `EndpointState.filterOutgoingState/filterIncomingStates` already on `main-5.0`. |
| A peer without `DSE_GOSSIP_STATE` is treated as an OSS node; reads/writes are not gated; NodeSync refuses to start; `VersionDependentFeature`s stay off *(superseded 2026-10-02: DSE counts an upgraded node as a DSE node, its stored `dse_version` then the 6.8.1 we gossip; NodeSync must be disabled by the operator; features gated above 6.8.1 are off)* | A04.03, A07.04, A10.02, A10.04 | R1 downgraded from "fatal" to "verify `maybeBelongsInCluster`" (`Q14.03`). |
| DSE pulls schema only from peers whose `SCHEMA_COMPATIBILITY_VERSION` (ordinal 20) equals its own; incompatible pushes are ignored | A05.04 | WP6: we do not publish ordinal 20 → DSE never pulls from us and ignores our pushes; we never pull from DSE (release major differs). Digest equality becomes optional (`Q15.01/02`). |
| Hints for a CC5 peer are re-serialized by DSE at `HintsVersion.OSS_30` at delivery time; unknown peer version defers delivery | A07.05 | WP4 item 5 unchanged; confirms hints flow after upgrade. |
| Commit log: DSE writes version 680 and refuses unknown versions at replay; CC5 in `HCD_1` writes 7 | A06.05 | WP9: rollback deletes CC5 commit logs after a clean drain. CC5 must replay 680 segments (already mapped). |
| Hints files of unknown version are ignored with a WARN by DSE | A06.06 | WP9: nothing to do; document lost hints. |
| Trie `cc` passes DSE's startup check; big `nb`/`oa` and trie `da` do not | A06.01 | WP7: `HCD_1` + bti `cc` is the only rollback-compatible output, pending the `StatsMetadata` matrix (`Q16.02`). |
| Streaming to a peer below `DSE_68` is refused by DSE; CC5 never streams to DSE | A07.01 | WP7: bootstrap/decommission/rebuild/repair blocked in code while any DSE peer exists. |
| Native protocol: DSE_V1/V2 rejected by us; drivers must pin V4; PLAIN SASL identical | A08.01–A08.05 | WP12 runbook. |
| `DseSimpleSnitch` yields DC `Cassandra`, rack `rack1` for a plain node | A09.04 | WP11 config generator. |
| DSE (6.8 lineage) keeps node identity in `nodes/local`, `nodes/peers` msgpack files; `system.local`/`peers` are virtual | HCD 1.2 code, A04.11 | New WP7 item: migrate DSE 6.9 `nodes/` files at first CC5 start (extend `CC4NodesFileReader`), and define what DSE sees on rollback (`Q17`). |

### 6.2 Work-package changes

* **WP2**: DSE detection = `requestMessagingVersion == 255 && min == 0 && 1 ≤ max ≤ 255`; reply
  sequence exactly as HCD 1.2 (answer 10 to the DSE-flagged attempt, 11 on the pre-4.0 retry), to be
  explained by `Q12.02` before we simplify it. Add LZ4 block-stream support for pre-4.0 peers when
  `internode_compression` applies (`Q12.05`); lab runs with `none` first.
* **WP3**: keep HCD 1.2's `toPre40Verb` mapping to id 37 for unsendable verbs only if `Q13.01`
  confirms DSE ignores 37–41; otherwise fail fast on our side.
* **WP4**: the "identical to Apache 3.0.14" assumption is withdrawn. Every serializer at 11 is
  validated against DSE's enum/flag tables from `Q13` and against lab captures. Known deviation:
  `DataLimits.Kind` ordinals (already handled in our `DataLimits`).
* **WP5**: start from HCD-241's translation; add: never publish ordinal 20 (`INDEX_STATUS`) or 18
  (`SSTABLE_VERSIONS`) to pre-4.0 peers (already dropped), map 19→21 (already), decide the `NET_VERSION`
  value after `Q14.09`, decide whether to publish a minimal `DSE_GOSSIP_STATE` after `Q14.03/Q14.05`.
  Because DSE relays what it stored, the same rules must hold for states that reach a CC5 node via a
  DSE node (`filterIncomingStates` already translates 15/17/21 back).
* **WP6**: primary strategy is *no schema traffic across the dialect* (ordinal 20 absent, release
  major mismatch) plus a DDL guard on CC5 nodes. Digest equality is pursued only if `Q15.02` shows
  DSE-only cells are absent or stable and `Q15.01` gives a byte-level spec. Our tooling
  (`nodetool describecluster`, automation health checks) must accept exactly two schema versions
  during the mixed period: one shared by all DSE nodes, one by all CC5 nodes.
* **WP7**: add "DSE node metadata files" (read at first start; verify `CC4NodesFileReader` against
  a DSE 6.9 fixture; for rollback, document that DSE restarts from its stale `nodes/` files and
  re-learns peers from gossip). Add the `StatsMetadata`-for-`cc` diff (`Q16.02/03`) as a gate before
  choosing `cc` as the compat-mode sstable version. TDE: keep `Encryptor`; map DSE class names once
  `Q16.05` arrives.
* **WP9**: rollback procedure = drain → stop → delete commit log segments → restore config → start
  DSE. Hints written by CC5 are lost (DSE ignores them), which is acceptable after a drain because
  hints only exist for down peers; the runbook says so.
* **WP10**: add DSE's own tests as an executable spec once `Q18` names fixtures; if
  `AbstractSerializationsTester` golden files for `OSS_30/3014` exist in the DSE tree, ask the
  collector to export the **fixture bytes** (data, not code).

### 6.3 Risk table changes

| # | Change |
|---|---|
| R1 | Split: R1a "ACK/ECHO dropped without `DSE_GOSSIP_STATE`" (open, `Q14.03`); R1b "reads/writes gated on DSE identity" → retired (A10.04). |
| R2 | Reframed: schema disagreement is expected and tolerated; new sub-risk "DSE logs/retries pulls every N seconds towards an incompatible peer" (`Q14.04`). |
| R3 | Unchanged; `Q13.06` gives the digest feed. |
| R4 | Narrowed: `cc` is readable by DSE if the `StatsMetadata` layout and byte-comparable encoding match (`Q16.01–03`). |
| R5 | Confirmed as real by the `DataLimits` precedent; mitigated by `Q13` tables + captures. |
| new R11 | DSE node metadata files: CC5 may fail to import DSE 6.9 `nodes/` files (unknown fields) → node starts with no host id/tokens. Gate: fixture test before M1. |
| new R12 | LZ4 internode compression towards DSE with `internode_compression: dc/all` in multi-DC clusters: our pre-4.0 path must implement DSE's exact block framing. Mitigation: preflight can set `none` on DSE (rolling restart) if the framing is not reproduced in time. |

### 6.4 Update after A12/A14 (2026-09-24)

* R1a retired: gossip works without `DSE_GOSSIP_STATE` (A14 Q14.03).
* WP2 outbound: a 4.0-style Initiate is closed by DSE without a reply (A12 Q12.03); the outbound side
  must already know the peer is DSE. Source of that knowledge: gossip `NET_VERSION ≥ 256` mapped to 11
  in `updateNetVersion` (compat mode), or the inbound handshake. HCD 1.2's `≥ 256` reply branch is kept
  only if `Q19.01` shows a case where DSE does reply with its own version.
* WP2 inbound: try "answer 11 at once" instead of HCD 1.2's 10-then-11 dance (`Q19.02`). *Lab, 2026-09-28:*
  DSE gives up the socket after our 11 and reconnects at 11 on a new one; no msg3 on the first socket
  (`collect/answers/captures/lab-6865-flagged-255/`).
* WP2: legacy LZ4 frame decoder for pre-4.0 peers exists on HCD 1.2 (`FrameDecoderLegacyLZ4`); port it.
* WP5: value of `NET_VERSION` we publish is the last open gossip decision (`compat-mode-design.md` §7).
* WP6: DSE's repeated "incompatible peer" schema logging during the whole mixed period must be
  documented for operators (`Q19.05`).

### 6.5 Update after A13 part 1 (2026-09-24)

* WP3: never emit OSS verb ids 36–41 to a DSE peer (DSE asserts on them); replace HCD 1.2's
  `toPre40Verb → PING_REQ(37)` trick by a fail-fast on our side for unmappable verbs.
* WP4: at version 11 DSE uses its `OSS_30` serializers for WRITES/LWT/HINTS/OPERATIONS/GOSSIP/SCHEMA and
  `ReadVersion.OSS_3014` for reads. Confirmed deviations from Apache 3.0.14 so far: `DataLimits.Kind`
  ordinals (already remapped in our `DataLimits`), no bytes-limit field, `Operator` codes > 14 and
  `RowFilter` kinds ≥ 100 must never be sent, and the `ColumnFilter` 3.0.14 branches must be restored
  from `origin/hcd-1.2.3` (`main-5.0` dropped them).
* Parts 2+ of A13 (WRITES/LWT/HINTS/OPERATIONS layouts, type names, read digest) still pending.

### 6.6 Update after A13 part 2 (2026-09-24)

* WP4: WRITES/LWT/HINTS/OPERATIONS/GOSSIP/SCHEMA at 11 are DSE's `OSS_30` serializers. Verified
  layouts: hint, batch, paxos, truncate (3-field response at OSS), snapshot. The row/cell wire
  format answer was wrong (digest feed instead of serializer); re-asked as `Q20`. Until answered,
  rely on `origin/hcd-1.2.3`'s serializers, which are in production against DSE 6.8/6.9.
* WP4: type names in headers/schema are the same class names on both sides (`DateRangeType`,
  `PointType`, `LineStringType`, `PolygonType`, `VectorType` exist here).
* WP4/R3: read digest feed at 11 matches Apache 3.0 except DSE's "hidden column ldt" rule (MV-internal
  columns only); verify in the lab through read-repair counters.
* WP2/WP3: keep messages to DSE peers under 64 KB on the small connection (`LARGE_MESSAGE_THRESHOLD`
  on DSE) or route larger ones to the large connection as today.

### 6.7 Update after A15 (2026-09-24)

* WP6 (primary): unchanged — no schema traffic across the dialect. New hard requirement: the
  automation watches the DSE-side schema version during the whole mixed period and aborts the
  upgrade step (and alarms) if it changes, because a DDL run on a DSE node never reaches CC5 nodes
  (A15 Q15.08) and CC5 nodes never pull.
* WP6 (stretch, now concrete): digest equality is possible if, in `DSE_6` mode, CC5 computes the
  digest with DSE's table order (columns, hidden_columns, triggers, types, functions, aggregates,
  indexes, vertex_labels, edge_labels, tables, views, keyspaces; dropped_columns skipped) and
  DSE-shaped schema table metadata (a `TablesDse`/`ViewsDse` variant like `TablesLegacy`), reading the
  rows as DSE wrote them. Pending `Q21.04` (`hidden_columns`, graph tables) and a lab comparison of
  `nodetool describecluster` on both sides. Not on the critical path.
* WP7: `CassandraAuthorizer`/`Resources.fromName` must tolerate DSE-only resource strings and
  permission names in `system_auth` rows (they surface on `LIST ALL PERMISSIONS`, `DROP ROLE`,
  revoke-all). Exact strings from `Q21.03`. `roles.credentials` column (if real) is opaque to us.
* WP7: the physical home of DSE node identity (`nodes/` files vs `dse_system.local/peers`) is
  unresolved between A15.06 and A04.11 → `Q21.02` / `Q17`.

### 6.8 Update after A16 (2026-09-24)

* R4 (rollback of `cc` sstables): the `StatsMetadata` field order DSE reads for `cc` equals what our
  writer emits in `HCD_1` mode. Remaining unknowns are sub-structure encodings and the trie
  byte-comparable encoding (`Q22.03/05`); the decisive check is a lab test at M0: CC5 writes `cc`,
  DSE 6.9 `sstablemetadata`/`sstabledump` and a DSE start must read every row.
* WP7 TDE: same `Encryptor` class name and option keys; add an alias for
  `com.datastax.bdp.cassandra.crypto.LocalFileSystemKeyProviderFactory` → our
  `org.apache.cassandra.crypto.LocalFileSystemKeyProviderFactory`; no KMIP support here → preflight
  refuses clusters with KMIP-managed keys; compare commit-log/hints `EncryptionContext` parameter
  names.
* WP7 SAI: alias `com.datastax.bdp.index.StorageAttachedIndex` (indexes created on DSE 6.8) to our
  `StorageAttachedIndex`.
* WP7/WP11 preflight: run `nodetool upgradesstables` on DSE first so no big-format `me` files remain
  (DSE converts them to trie `bb`; CC5 would otherwise rewrite them as `nb`, unreadable on rollback).
* Tuple frozen-ness in `cc` headers: DSE and our reader disagree on the rule (`Q22.01`); impact
  limited to non-frozen tuples, which DSE schemas cannot contain; verify nested UDT/tuple columns in
  the lab data set.

### 6.9 Update after A17 (2026-09-24)

* WP7 (node identity import): extend `CC4NodesFileReader` to the DSE field names
  (`native_transport_address` + `native_transport_port`, `storage_port`, …; ignore `dse_version`,
  `graph`, `server_id`, `workloads`, `last_nodesync_checkpoint_time`). Test fixture available now:
  `origin/hcd-1.2.3:test/data/legacy-metadata/dse-6.8/nodes/{local,peers}` (release version
  `4.0.0.6855`, 256 tokens, two peers); a 6.9 fixture requested (`Q23.04`) or produced in the lab.
* WP9 (rollback): in `DSE_6` mode the importer must **not** move `nodes/` to `nodes.migrated`
  (today's `CC4UpgradeNodesPersistence` does); it leaves the directory untouched and writes a marker
  (e.g. `nodes/.imported-by-cc5-<host id>`) to stay idempotent. The rollback procedure verifies
  `nodes/local` is present before starting DSE, and restores `nodes.migrated` if a non-compat build
  ever moved it. When the flag is dropped, the normal archive behaviour applies.
* R11 stays open until the fixture test passes; it is no longer "unknown format" but "known
  field-name differences".
* Runbook: after a rollback, DSE restarts from its pre-upgrade `nodes/local` (stale schema version
  and gossip generation are recomputed; truncations done on CC5 are unknown to DSE).

### 6.10 Update after A18 (2026-09-24)

* WP0 lab: DSE has no golden bytes for the OSS dialect and no server-side test reading `c*` sstables
  with numeric generations; both are produced by our lab (captures at M0, `cc` read test at M0).
* WP0 lab binaries: released DSE 6.9.25 tarball first; the Cassandra-only DDAC build from
  `:dse-db:distTar` only if `Q24.01` shows it carries the DSE gossip/version classes.
* WP11/WP12: rollback restores the backed-up `cassandra.yaml`/`dse.yaml` (DSE rejects unknown
  `cassandra.yaml` keys); `cqlsh --protocol-version 4` during the mixed period.
* A14.03 vs A18.03: DSE's ACK/ACK2/ECHO handlers do run the cross-cluster check, but a peer without
  `DSE_GOSSIP_STATE` passes it (tested in DSE's `CrossClusterNodesTest`). Decision unchanged.

### 6.11 Update after A23 (2026-09-24)

* WP7 importer: DSE `nodes/` files use the same msgpack encodings our `CC4NodesFileReader` already
  decodes (tokens, UUIDs, versions, truncation records); the work is limited to the DSE field names
  and plain `InetAddress` fields. Test with the DSE 6.8 fixture now, a lab-generated 6.9 fixture at M0.
* WP11 config generator: copy `metadata_directory` from the DSE `cassandra.yaml` (no default in DSE).
* Note: A22 was rejected because it described our own tree; the sstable flag questions are re-asked.

### 6.12 Update after A21 (2026-09-24)

* WP7 auth (now mandatory, exact strings known): in `DSE_6` mode and after, `CassandraAuthorizer`
  and `Resources.fromName` must tolerate DSE-only content in `system_auth`:
  resource prefixes `rows/`, `rpc/`, `authentication_schemes/`, `any_work_pool_in_any_dc/`,
  `any_submission_in_any_workpool_in_any_dc/`, `search/` (skip the row, log once), and permission
  names `UPDATE`, `TRUNCATE`, `BACKUP`, `READ`, `WRITE`, `PROXY.EXECUTE`, `PROXY.LOGIN`, `SEARCH.*`
  (ignore the name, keep the others). Without this, one DSE-only grant makes every request of that
  role fail with an authorization error on CC5. Preflight lists roles holding such grants; the
  runbook says DSE-only grants are dropped on CC5 (they have no meaning there).
* WP6 stretch (digest equality): include `hidden_columns` rows when materialized views exist. *(Moot since decision 3fv,
  2026-12-04: materialized views are not supported.)*
* Keyspace replication of DSE keyspaces is known (A21.01); all strategies exist here. `dse_system`
  is forced to `EverywhereStrategy` by DSE at startup: CC5 must not "fix" it while mixed.
* Node identity storage: A21.02 contradicts A17 (physical vs virtual `system.local`); `Q25` settles
  it before WP7's importer is written. Design unchanged meanwhile (`nodes/` files are authoritative).

### 6.13 Update after A24 (2026-09-24)

* WP0 lab: two tiers of DSE binaries. Tier 1 (M1/M2): a DDAC build from `:dse-db:distTar` is
  sufficient for handshake, gossip, reads/writes, LWT, hints, schema and `nodes/` import tests (same
  messaging and gossip layers as DSE). Tier 2 (M4+, runbook rehearsal, config translation, snitch,
  TDE key providers): the released DSE 6.9.25 tarball. Both are obtained by the user (account or
  build access); the collector cannot supply binaries.

### 6.14 Update after A20, A22-v2, A23-v2, A25 (2026-09-24)

* WP4 (writes): the mutation/row/cell/marker wire format at version 11 is Apache 3.0's, no DSE-only
  flags (A20). HCD 1.2's pre-4.0 serializers are the implementation; lab captures confirm at M0.
* **WP7 / R4 (rollback of sstables), decision changed:** DSE reads every trie index with its `DSE6`
  byte-comparable encoding regardless of the file version (A22-v2 Q22.03), so a `cc` file written by
  CC5 (encoded with `OSS41`) is unsafe to hand back to DSE. In `DSE_6` mode CC5 therefore writes
  **trie `bb`**, DSE's own current version: `cassandra.trie_index_format_version=bb` (our `BtiFormat`
  supports it: `LEGACY` encoding, implicit frozen tuples, DSE-only stats fields emitted as
  absent/empty), `sstable.selected_format: bti`, `storage_compatibility_mode: HCD_1`. The startup
  checks refuse `DSE_6` with any other trie version. When the flag is dropped, the version moves to
  `cc` (HCD 1.2 compatible) or `da` per the existing storage-mode sequence. Gate at M0: a `bb`
  sstable written by CC5 (all data types, SAI index, partition deletions, wide rows) is opened,
  scrubbed and fully read by DSE 6.9 (`sstablescrub`, `sstabledump`, then a node start).
* R4 residual: `bb`'s DSE-only fields we cannot compute (NodeSync info written as `Long.MAX_VALUE`,
  empty max-column-value-lengths, no zero-copy metadata) must be accepted by DSE's reader; the same
  M0 test covers it.
* WP7 importer / WP9 rollback: confirmed on the `nodes/` files (A25).
* Open with the collector: only `Q26` (a directory listing to settle the SAI citations).

### 6.15 Lab result: rollback gate R4 passed on DSE 6.8 (2026-09-24)

Experiment (lab, phase L2 cluster): a CC5 node started with
`-Dcassandra.trie_index_format_version=bb` and `uuid_sstable_identifiers_enabled: false` wrote a
table with all tricky cases (int/text/bigint, list, map, frozen and non-frozen UDT, frozen tuple,
static column, partition tombstone, cell tombstone, range tombstone, empty value, empty clustering
key). The resulting `bb-1-bti-*` sstable was placed under the same table on a DSE 6.8.65 node:
`sstablemetadata` and `sstabledump` read every field and all 202 partitions; `nodetool import`
loaded it live; `SELECT count(*)` returned 201 on both products; the tricky rows read identically;
`nodetool verify -e` passed. Conclusion: **compat mode writes trie `bb` with numeric sstable
generations**, and DSE reads the result. The lab automates it as
`playbooks/rollback-format-check.yml` (green end to end on 2026-09-24: 201 rows, tricky rows identical,
`sstabledump` 202 partitions, `nodetool verify` clean); repeated by the collector against its 6.9.26 build on 2026-09-25 with the same result (A30), so the
rollback direction is confirmed for both DSE lines.

Two facts learned from CC5's own startup checks, both to be written into the `DSE_6` mode rules:
* with current trie version `bb`, CC5 refuses to start on a data directory containing `c*` files
  ("Detected unreadable sstables"), which is the guard "the node already ran without the flag";
* `uuid_sstable_identifiers_enabled` cannot be turned off once UUID-named files exist, so compat
  mode must set it from the first CC5 start on DSE data (which only has numeric generations).

### 6.16 Node metadata files: reader probe on real DSE files (2026-09-24)

Executed, not read: main-5.0's `CC4NodesFileReader` was fed the 6.9.26 files from A27 and the
6.8.65 files from the lab (`collect/answers/captures/dse-6.8.65-lab/`) through a throwaway unit
test.

| Input | Result |
|---|---|
| 6.9.26 `nodes/local` (single node) | host id, DC `Cassandra`, rack, release `4.0.0.6926`, schema version, 8 tokens, cluster name, `COMPLETED`, partitioner all correct; **broadcast, listen and native transport addresses null** (DSE keys are `broadcast_address`, `listen_address`, `native_transport_address` + `native_transport_port`, `rpc_address`, not the `*_and_port` keys the reader knows). |
| 6.9.26 `nodes/peers` (empty, bytes `80`) | **abort**: "Failed to read CC4 peers metadata … aborting upgrade" (expects an array, got a map). As the code stands, a CC5 build started on this node would not come up. |
| 6.8.65 `nodes/local` (lab, three nodes) | same as above, addresses null. |
| 6.8.65 `nodes/peers` (array of two 20-key maps) | both peers read with correct host id, DC, rack, release, 8 tokens; `peer` becomes address + the **configured storage port**; `preferred_ip` nil → null; native address null. |

Consequences for WP7 (`DSE_6` mode importer):
* map the DSE keys: `native_transport_address`+`native_transport_port` → native, `broadcast_address`
  and `listen_address` + `storage_port` → broadcast/listen, `peer` + `storage_port` → peer address;
  tolerate an **empty map** as "no peers" and, if `Q28.01` shows 6.9 writes a map keyed by address,
  accept both layouts;
* never rename `nodes/` while the flag is on (§6.9); write the idempotence marker instead;
* the committed msgpack captures become unit-test fixtures for the importer (both versions, plus the
  two-node 6.9 file from `Q28.01` and the `truncated_at` case from `Q28.03`);
* R11 is confirmed as a real defect, no longer a risk: today's code aborts on a real DSE 6.9 node.

Also confirmed by A27: `NET_VERSION` gossips `1536`; `SCHEMA_COMPATIBILITY_VERSION` gossips `2`
(we still do not publish it); `DseSimpleSnitch` names the DC after the workload (`Cassandra`), so the
generated CC5 `cassandra-rackdc.properties` must carry `dc=Cassandra`, `rack=rack1` in that case
(A09.04); DSE's `cassandra.yaml` rejects `start_rpc` and deprecates `rpc_address`.

Update after A28 (same day): a 6.9.26 `nodes/peers` file with a peer is an array like 6.8's, and our
reader decoded it, plus a `truncated_at` record written by 6.9.26 (string UUID key, `[ms, segment,
position]`). The WP7 work is therefore exactly: DSE address keys, the empty-map case, and not renaming
`nodes/`. Fixtures: `captures/dse-6.9.26-0c77b67/node{1,2}-nodes-{local,peers}.msgpack`,
`node1-nodes-local-after-truncate.msgpack`, `nodes-peers.msgpack` (empty map), and the 6.8.65 lab
files. DSE writes `local` in place (no `.old`/`.txn`).

### 6.17 Read-direction gate: CC5 reads a DSE 6.9.26 sstable with its SAI index (2026-09-24)

The `t` sstable written by DSE 6.9.26 (A29: trie `bb`, numeric generation, 18 components including
the `SAI+ca+…` files of index `t_v_sai`; 100 partitions, one partition, one cell and one range
deleted, static column, UDTs, tuple, list, map) was loaded into the lab's three-node CC5 cluster in
two ways, both automated in the lab repository:

| Variant | Playbook | Result |
|---|---|---|
| hot: `nodetool import` from a staging directory on every node | `playbooks/read-dse-sstable-check.yml` | data read on all nodes (count 197 at `ALL`; tombstones, static row, UDT/tuple/collection values correct); the importer moved only the data components, left the `ca` files behind and **rebuilt** the index in CC5's `ec` version ("building secondary indexes" is part of import). |
| cold: nodes stopped, the whole set copied into the table directory, nodes restarted (the in-place upgrade situation) | `playbooks/read-dse-sstable-cold-check.yml` | data read on all nodes, **SAI queries answered from DSE's `ca` files in place** (`WHERE v = 'val50'` → one row, no build logged, no `ec` files created), on the node running with trie version `bb` and on the two running with `cc`. |

| cold, same table written by the lab's **DSE 6.8.65** (`playbooks/dse-write-t-sstable.yml`: SAI components in the old `SAI_<…>` naming of the `aa` version) | `read-dse-sstable-cold-check.yml -e lab_read_ks=test_ks3` | same result: count 197, SAI query served from the `aa` files in place, no rebuild, on all three nodes. |

Consequences: WP7's SAI part is confirmed at the file level for both index versions DSE ships
(`aa` from 6.8, `ca` from 6.9): no rebuild at upgrade time. The import path is not the upgrade path
and must not be used by the automation for SAI-indexed tables.
