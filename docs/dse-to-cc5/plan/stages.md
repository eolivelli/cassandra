# Implementation and test plan, by stage

Status: reviewed and approved 2026-09-25 (decisions in §5); stage 0 may start. It turns the work packages of
`implementation-plan.md` (WP1–WP12, as amended in §6) into **self-contained, human-reviewable
units**: one pull request per stage against branch `dse-to-cc5` on `eolivelli/cassandra`, each with
its own tests, each leaving the product in a shippable state (with `internode_compatibility_mode:
NONE` the behaviour and the bytes on the wire and on disk stay identical to today). Every fact used
here is backed by a reviewed answer (`A01`–`A31`), a lab result (§6.15–6.17) or a code anchor read
in this tree or on `origin/hcd-1.2.3` (called H below; this tree is M).

## 0. What the code surveys changed in the picture

Two read-only surveys of H and M (2026-09-25) settle the size of the wire work:

* H talks to DSE at messaging version 11 with **4.0-layout payloads**. The pre-4.0 code that H
  keeps and M dropped (commit `4bbfd64fcd`, "Lift MessagingService.minimum_version to 40") is:
  the 3-message handshake (`HandshakeProtocol`, `InboundConnectionInitiator`,
  `OutboundConnectionInitiator`, ≈ 250 lines), the legacy message header and parameter codec
  (`Message.java` ≈ 330 lines, `ParamType` aliases, `LegacyFlag`, `Verb.toPre40Verb`), the unframed
  and block-LZ4 frame codecs (`FrameDecoderLegacy`, `FrameDecoderLegacyLZ4`, `FrameEncoderLegacy`,
  `FrameEncoderLegacyLZ4`, `LegacyLZ4Constants`, ≈ 750 lines), and six serializers with a real
  3.0 branch: `InetAddressAndPort` (no port), `RequestFailureReason` (ushort code), `ForwardingInfo`
  (int counts), `ColumnFilter` (3.0.14 fetch-all rule), `ReadResponse` (no repaired-data digest),
  `PagingState` (clustering at 3.0 layout). `CompressionParams` matters only for streaming, which
  is never done with DSE.
* Everything else H removed from upstream 4.0 (gossip digests, Paxos, hints, batchlog, schema)
  already had no 3.0 branch: those payloads are identical at 11 and 12. What M added since 4.0 is
  guarded by `>= VERSION_50` or `DS_*` versions, so version 11 selects the 4.0 layout by
  construction. The residual risk is `assert version >= VERSION_40` statements sprinkled in M's
  serializers; stage 7 finds them mechanically.
* M already has: the DSE gossip ordinal translation for peers at version < 12
  (`gms/EndpointState.java:535-646`, HCD-241); `DataLimits.Kind` DSE ordinals; commit-log version
  680 → `VERSION_DSE_68` mapping and mutation deserialization at 168; `CC4NodesFileReader` for the
  msgpack node files; the SAI on-disk versions `aa` and `ca`; `BtiFormat` support for writing `bb`
  (property `cassandra.trie_index_format_version`, no yaml option); schema pull/push refusal for
  peers whose raw messaging version differs from ours (`MigrationCoordinator.java:356-406, 777`);
  repair `PrepareMessage` refusal for other versions; streaming floor at 40.
* M has gaps confirmed by execution: the node-file reader aborts on an empty-map peers file and
  drops DSE address keys (§6.16); `CassandraAuthorizer` throws on DSE permission names and
  resource prefixes (`auth/CassandraAuthorizer.java:292, 480-543`, `auth/Resources.java:67-78`);
  there is no alias for `com.datastax.bdp.index.StorageAttachedIndex`; `EndpointStateSerializer`
  has no bounds guard on incoming ordinals (`gms/EndpointState.java:515`).

## 1. Ground rules for every stage

* One branch per stage, `dse-to-cc5-s<N>-<name>`, one PR into `dse-to-cc5`, squash-merged with a
  message that names the stage and the answers it relies on. No stage merges with failing tests.
  *Since 2026-10-20 (decision 3ch):* every merge into `dse-to-cc5-integration` runs all the DSE
  unit test classes and all the DSE in-JVM test classes, and is pushed only when they are green,
  or when every failure is explained and recorded in this plan (decision 3ch, amended by 3ea); a failure so recorded
  is an exception to the rule above, and is named as one there. The upgrade tests
  that need upstream Cassandra 4.0 or 4.1 dtest jars (the four of decision 3cg among them) are
  not part of this gate, nor of any other test run of this work (decision 3co). *Since 2026-10-21 (decision 3cx):*
  the gate's unit test classes are those of `plan/gate-3ch-unit-classes.txt`: the test classes this work changed in
  `dse-to-cc5-integration` against its merge base with `origin/main-5.0`, those whose name contains `Dse`, those of
  `io.sstable.metadata` and `tools.dsepreflight`, `ConnectionTest` and `ProxyHandlerConnectionsTest` (76 classes on
  2026-10-21). Test classes changed only upstream, by a merge of `origin/main-5.0`, are not part of the gate; DSE has
  no vector support, so the SAI vector tests are not run for this work (*decision 3fd: DSE 6.9 has vector columns and
  indexes, but ANN workloads are out of scope of the upgrade, so these tests stay out of the gate*). The recall
  failures of `VectorSiftSmallTest` and `VectorSiftSmallLegacyTest` in stage 15 (a)'s next code round are outside this
  work, with no further runs (the owner: running vector tests "seems a waste of time and resources").
* *Since 2026-10-21 (decisions 3cu and 3cv):* the five user-facing documents, `RUNBOOK.md`, `RUNBOOK-REFERENCE.md`,
  `SECURITY.md`, `OVERVIEW.md` and `PREFLIGHT.md`, name no question, answer, decision, local run, lab round or
  milestone, stage, test class, runbook change, pull request or commit of this work, and credit no run; they state
  what to do, why it is safe and what is or is not validated. `plan/runbook-sources.md` keeps the sources of each part
  (a change to these documents adds its sources there), and `tools/check-runbook-split.sh` (check (g)) keeps the ids
  out. The plan, the collection files, `README.md` and the code's comments keep their ids.
* **`NONE` invariance**: every stage runs the existing unit tests of the packages it touches with
  the default configuration and must not change them; stages that touch `net/` also run
  `test-jvm-dtest-some` for `MessageForwardingTest`, `GossipTest`, `NativeMixedVersionTest`.
* Every guarded entry point calls one static, `DatabaseDescriptor.isDse6CompatibilityMode()`; DSE constants live in
  `net/DseCompat.java` with a comment naming the answer id (A12, A19, …). *Exception (2026-10-20, stage 15 (a)'s code
  round):* the on-disk half of the mode, which offline tools reading a `DSE_6` yaml share while
  `isDse6CompatibilityMode()` is false for them, is gated by `DatabaseDescriptor.isDse6SSTableOutput()` where a
  configuration setting cannot carry it (the transaction logs, `DseTransactionLogs`; since 2026-10-21 also the cell
  count histogram of the stats component, `MetadataCollector`). Since 2026-10-21 (stage 15 (a)'s next code round,
  confirmed by the owner the same day: decision 3ct), the DSE constants of that on-disk half stay next to the code they
  shape: `DseTransactionLogs`' operation types and `MetadataCollector.DSE_6_CELL_COUNT_BUCKETS`, as other DSE constants
  outside `DseCompat` already do (`StartupChecks.DSE_6_MAX_BIG_VERSION`, `NodeInspector.DSE_6_MAX_BIG_VERSION`); their
  comments name their source (an answer, the fixtures or a local run).
* Ported code keeps H's structure and names so that `git diff origin/hcd-1.2.3 -- <file>` stays
  readable; deliberate deviations from H are listed in the PR description (there are three:
  answer 11 directly instead of 10-then-11, fail fast instead of `PING_REQ` for unmappable verbs,
  no `nodes.migrated` in compat mode).
* New files carry the IBM header. Fixture files under `test/data/dse-compat/` are binary artefacts
  from the collection and the lab, each with a `README` naming its origin (answer id or lab
  playbook and DSE version).
* JDK 17 for this tree; JDK 11 to build the H dtest jar (stage 5).
* *Since 2026-10-20 (decision 3cl), until the owner says otherwise:* independent work may
  run in parallel workers, each in its own worktree and on its own files; the rule of one task
  at a time (adopted after the review round of 2026-09-25/26) is suspended
  meanwhile. Every patch still has its picky review before it is pushed.
* *Since 2026-11-14 (branch rename):* on both repositories, `datastax/cassandra` and `eolivelli/cassandra`, the branch
  `main-5.0` (HCD 2.0) is named `main`, and the former `main` (HCD 1.2, the 4.0 line) is named `main-4.0`; GitHub
  retargeted the open pull requests. Entries written before that date keep the names of their time: their `main-5.0`
  (`origin/main-5.0`, `eolivelli/main-5.0`) is today's `main`, and their `main` is today's `main-4.0`. The PR sync
  skill `.bob/skills/dse6-pr-sync` follows the new names, and stops if a branch `main-5.0` appears again.
* *Since 2026-11-18 (decision 3ew, the branch layout of the series):* the patches target the feature branch
  `HCD-608-dse-to-hcd2-feat`, cut from `main`, into which the reviewed patches are merged on `datastax/cassandra` and
  which is merged into `main` at the very end; `HCD-608-integration` (the former code-only view) holds every patch for
  end-to-end tests and is never merged; only those two branches have pull requests against `main` (but P00's fork PR
  #75, merged on `datastax/cassandra` and left open on the fork). The branches of this project (`dse-to-cc5`,
  `dse-to-cc5-integration`, `dse-to-cc5-split-fixes`, every `dse-to-cc5*`) stay on `eolivelli/cassandra` only. Entries
  written before that date say `main` for the base of the series.
* *Since 2026-11-18 (decision 3ex):* the default-memtable pin (`trie_stage2`, decision 3cb) is removed from the code;
  `conf/cassandra.yaml` and `conf/cassandra_latest.yaml` have `main`'s default memtable again. The lab sets
  `TrieMemtableStage2` for its HCD 2.0 nodes in its own node configuration (the cc5 role's `cc5_memtable_default`), so
  lab runs should behave as before (rendered and checked locally; not run on the lab's VMs yet). Entries written before that date describe the pin as it was.

## 2. The stages

Effort is in engineer-days on this machine, excluding review. "Gate" is what must be true to merge.

### Stage 0 — Fixtures and the invariance harness (2 days, no product code)

Content:
* `test/data/dse-compat/`: node files (`nodes/local`, `nodes/peers`, empty map, after-truncate)
  for 6.8.65 and 6.9.26; the `bb` sstables of the collection table with SAI `aa` (6.8) and `ca`
  (6.9) components; the handshake bytes extracted from `captures/hs-6865-lab/` and
  `captures/hs-6926/` as small hex files (msg1/msg2/msg3 per direction); a DSE **commit log
  segment** (680) and a DSE **hints file** produced by the lab with the collection data set
  (new lab playbook `dse-fetch-commitlog-hints.yml`, run on the 6.8 cluster here and by the
  collector on 6.9.26).
* `test/unit/org/apache/cassandra/dsecompat/DseFixtures.java`: loaders for the above.
* A `README` in the fixture directory with the provenance of every file.

Tests: none new; the loaders are exercised by later stages.
Gate: fixtures committed, provenance documented, repository size increase below 10 MB.

### Stage 1 — The flag (2 days) — WP1

Content:
* `config/InternodeCompatibilityMode { NONE, DSE_6 }`; `Config.internode_compatibility_mode`;
  `DatabaseDescriptor.getInternodeCompatibilityMode()/setInternodeCompatibilityMode()/
  isDse6CompatibilityMode()`; system-property override `cassandra.internode_compatibility_mode`
  (`CassandraRelevantProperties`); documentation block in `conf/cassandra.yaml` next to
  `storage_compatibility_mode` (`conf/cassandra.yaml:2325-2350`).
* `DatabaseDescriptor.applyCompatibilityMode()` (`DatabaseDescriptor.java:1715`) extended: in
  `DSE_6`, require `storage_compatibility_mode: HCD_1`, `sstable.selected_format: bti`,
  `uuid_sstable_identifiers_enabled: false`, `paxos_variant: v1`; set the BTI current version to
  `bb` unless the property is set to something else, in which case refuse (`BtiFormat.java:313`
  reads the property once; add a setter used only here and by tests). Refusals are
  `ConfigurationException`s with the exact text that the runbook will quote.
* `nodetool compatstatus` (new command) and JMX attributes on `MessagingServiceMBean`:
  mode, storage mode, BTI version, per-peer raw messaging version, and a "DSE peers seen" count
  (the last two are filled by stages 6 and 8; here they print what exists).

Tests: `InternodeCompatibilityModeTest` (config loading, each refusal text, property override,
`NONE` leaves every derived setting untouched); `DatabaseDescriptorRefTest` still passes; nodetool
command test.
Gate: `NONE` invariance suite; a node started with `DSE_6` on a fresh directory writes `bb-1-…`
files with numeric generations (checked by `SSTableWriterTestBase`-style unit test).
*Superseded (2026-12-02, decision 3fq, P09's rework): no `internode_compatibility_mode` and no property override;
`storage_compatibility_mode: DSE_6_8` or `DSE_6_9` turns the mode on, `compatstatus` prints the storage mode, and the
MBean attribute `InternodeCompatibilityMode` is removed.*

### Stage 2 — Startup checks (2 days) — WP8 part 1

Content (`service/StartupChecks.java`, new `StartupCheckType` entries):
* `checkDse6Artefacts`: with `DSE_6`, refuse if any data directory holds a BTI file of version
  `c*`/`d*`, a big-format `nb`/`oa` file, a UUID-named sstable, or a commit-log segment of
  version ≥ 8; message: "cannot enter DSE_6 compatibility mode: the node already ran without it".
  Reuses the walker of `checkSSTablesFormat` (`StartupChecks.java:549-661`).
* `checkDsePeersWithoutFlag`: with `NONE`, refuse if the **explicit marker**
  `<metadata_directory>/dse-upgrade-in-progress` exists. The marker is written by the upgrade
  automation before the first CC5 start of a node (and by the node itself on its first `DSE_6`
  start, so a manual upgrade is covered too) and removed by the automation's `drop-compat` step,
  which runs only after `compatstatus` reports no peer at version 11 on any node. The message
  names the marker and the flag; override property
  `cassandra.internode_compatibility_mode.ignore_dse_peers` for a lost marker. No release-version
  heuristics (decision 2026-09-25). *Scoped exception (2026-09-28):* the SAI version pin check (stage 9) reads the
  stored `4.0.0.<build>` releases only to choose which SAI version must be pinned, never to decide the mode.
  *Superseded (2026-12-02, decision 3fq): no pin, no check, and nothing reads the stored releases for the SAI version.*
* With `DSE_6` and no DSE peer known: `WARN` "no DSE peers found, the mode can be dropped". *Not implemented by this
  stage, nor anywhere since (found when P05 was cut, decision 3dt); the owner: "P12 is fine", so the gossip patch of
  the split adds it (`plan/patches.md` 7.1.14).*

Tests: unit tests per check with temporary directories and a stubbed `Nodes`/peers table.
Gate: `NONE` invariance; error texts frozen in the runbook draft (stage 12).

### Stage 3 — DSE node-metadata import (2 days) — WP7 node identity, WP9

Content (`nodes/CC4NodesFileReader.java`, `nodes/CC4UpgradeNodesPersistence.java`):
* Accept DSE keys: `native_transport_address` + `native_transport_port`, `broadcast_address` and
  `listen_address` (+ `storage_port`), `rpc_address`, `peer` + `storage_port`, nil `preferred_ip`;
  keep the CC4 `*_and_port` keys (A17, A23, A25, A28, §6.16).
* Accept an empty msgpack map as "no peers" (6.9.26 single node writes `80`, A27).
* In `DSE_6` mode never rename `nodes/` to `nodes.migrated`; write `nodes/.imported-by-cc5-<host id>`
  and skip the import when the marker matches (rollback keeps DSE's files intact, A25, §6.9).
  With `NONE`, today's archive behaviour is unchanged.
* Truncation records: already correct (verified 2026-09-24), covered by a fixture test.

Tests: `CC4NodesFileReaderDseTest` over every fixture of stage 0 (identity, tokens, DC/rack,
addresses, ports, truncation record, empty map, marker idempotence, `NONE` archive unchanged).
Gate: the probe that aborted on 2026-09-24 passes on all fixtures.

### Stage 4 — Auth and index-class tolerance (2 days) — WP7 auth, WP6 index part

Content:
* `auth/CassandraAuthorizer.java`: unknown permission names in `role_permissions` rows are skipped
  and logged once per name; unknown resource prefixes skip the row and log once
  (`Resources.fromName` gets a `tryFromName`); applies in every mode (harmless with `NONE`, and the
  rows survive the flag drop). Exact strings from A21: prefixes `rows/`, `rpc/`,
  `authentication_schemes/`, `any_work_pool_in_any_dc/`, `any_submission_in_any_workpool_in_any_dc/`,
  `search/`; names `UPDATE`, `TRUNCATE`, `BACKUP`, `READ`, `WRITE`, `PROXY.EXECUTE`, `PROXY.LOGIN`,
  `SEARCH.*`. `LIST ALL PERMISSIONS` shows what we keep.
* `schema/IndexMetadata.java:74-85`: alias `com.datastax.bdp.index.StorageAttachedIndex` →
  `org.apache.cassandra.index.sai.StorageAttachedIndex` (A16.06). In `DSE_6` mode an unknown
  custom index class loads as `NoopIndex` with a `WARN` (today only with
  `cassandra.index.unknown_custom_class.ignore`; `SecondaryIndexManager.java:975-996`).
  *Superseded (2026-12-01, decision 3fn): no `NoopIndex` in any DSE mode; an index class this software cannot load is
  refused at startup in `DSE_6` (P17) and `DSE_5_1` (P33), and without the mode by `SecondaryIndexManager`, as
  upstream.*
* `schema/Schema.java`, `SchemaConstants.java` (found by lab milestone M1: the first DSE 6.8.65 node
  upgraded in place did not start, `AssertionError: LocalStrategy should not be used` from
  `Schema.mergeAndUpdateVersion`): the distributed schema accepts `LocalStrategy` for DSE's two local
  keyspaces, `dse_system_local` and `dse_insights_local` (A21.01), in every mode since they stay after the
  flag drop; any other keyspace with `LocalStrategy` is still refused. `Schema.getNonLocalStrategyKeyspaces()`
  (HCD 1.2's filter, at HCD's call sites) keeps them out of bootstrap, rebuild, decommission, move, removenode,
  pending ranges, size estimates, key sampling and the `nodetool` repair/cleanup defaults; beyond HCD, also out
  of Paxos repair on topology change (HCD has none; not unit-tested). Drain still flushes them. DDL:
  `ALTER TABLE` works on their tables, `ALTER KEYSPACE` is refused (it keeps `LocalStrategy`, reserved to
  internal use in CQL). DSE's table options (`nodesync`, `'99PERCENTILE'`, `'BLOCKING'`) already load.
  Open, not changed here: every DSE keyspace counts as a user keyspace (`Schema.getUserKeyspaces()`), so the
  startup table-settings check warns about DSE's STCS tables and the keyspace and table guardrails count them;
  `nodetool status` without a keyspace refuses effective ownership ("Non-system keyspaces don't have the same
  replication settings") because of DSE's `EverywhereStrategy` keyspaces, as in HCD 1.2, where DSE reports it (A27
  capture `nodetool-status.txt`; until decision 3dq its `LocalStrategy` keyspaces counted there too); and the
  timestamps DSE writes its `system_schema` rows with are not collected (they decide whether this software's
  fixed-timestamp updates of `system_auth`, `system_traces` and `system_distributed` win on disk).

Tests: `CassandraAuthorizerDseRowsTest` (rows written with the A21 strings; authorization of the
same role still works for the standard grants; cache warm-up does not throw);
`IndexMetadataAliasTest`; `SecondaryIndexManager` unknown-class test in both modes;
`DseSchemaLoadTest` (DSE 6.9.26's whole schema, fixture `schema/dse-6.9.26/describe-schema.txt`, loaded
as `system_schema` rows through `Schema.loadFromDisk` in both modes; user keyspaces with `LocalStrategy`
still refused); `StorageServiceDrainTest` (drain counts and flushes a `dse_system_local` table).
Gate: `NONE` invariance; `auth` and `index` unit packages green.

### Stage 5 — The mixed-dialect test harness (3 days) — WP10 level 2

Content (no product code):
* Build the H dtest jar once with JDK 11 (`ant dtest-jar` on a worktree of `origin/hcd-1.2.3`),
  store it as `build/dtest-4.0.11.0.jar` (kept out of git; a script `test/bin/build-hcd12-dtest-jar.sh`
  rebuilds it).
* `test/distributed/.../upgrade/UpgradeTestBase.java`: new version edge `HCD_1_2_V11 → CURRENT`
  where the old instances run with `-Dds.current_messaging_version=11`
  (`CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION` on H) and the new instances with
  `internode_compatibility_mode: DSE_6`. H at 11 sends the plain pre-4.0 Initiate (not the
  DSE-flagged one), so it exercises inbound row 2 and outbound path 1 of the handshake design and
  every payload at 11.
* `DseDialectTestBase`: helpers to start "old" and "new" instances, set the mode per instance,
  count messages per verb and version, and read `nodetool compatstatus` through JMX.

Tests: a smoke test that boots one H(v11) and one CURRENT(DSE_6) instance and stops them; it is
expected to **fail** until stage 6 lands (marked `@Ignore` with the stage number).
Gate: the jar builds reproducibly; the base class compiles; CI target `test-jvm-dtest-dse` exists
in `build.xml` (filter `**/dsecompat/*Test.java`).

### Stage 6 — Handshake and legacy framing (5 days) — WP2

Content (ported from H, guarded by the mode, per `wp2-handshake-design.md`):
* `net/DseCompat.java`: constants (`DSE_VERSION_BYTE`, relative range, `DSE_HANDSHAKE_MIN = 256`,
  `DSE_DIALECT = VERSION_3014`, `NET_VERSION_PUBLISHED = 12`).
* `net/HandshakeProtocol.java`: legacy `Initiate` encode/decode (H:129-184), `Accept.respondPre40`
  and the `≥ 256 → 3014` rule in `Accept.maybeDecode` (H:274-298), `ConfirmOutboundPre40`
  (H:333-415). In `NONE` the decoders keep returning `null` for pre-4.0 bytes as today
  (`HandshakeProtocol.java:154,161,257`).
* `net/InboundConnectionInitiator.java`: the DSE-flagged and pre-4.0 branches (H:236-405), answering
  **11** directly (A19), rejecting streaming from pre-4.0 peers, installing the legacy pipeline
  (H:486-500); `versions.set(from, 11)`.
* `net/OutboundConnectionInitiator.java`: `requestMessagingVersion` (H:89-125), the legacy `Accept`
  branch with `Result.retry(11)` on a 4-byte reply ≥ 256 (H:309-352), the legacy encoders.
* `net/FrameDecoderLegacy.java`, `FrameDecoderLegacyLZ4.java`, `FrameEncoderLegacy.java`,
  `FrameEncoderLegacyLZ4.java`, `LegacyLZ4Constants.java`: restored from H unchanged now
  (decision 2026-09-25), with H's unit tests; they keep their original ASF header since they are
  restored files, not new work. The lab then runs a mixed cluster with `internode_compression: all`
  on both products (stage 8, second run) to validate the LZ4 path against DSE.
* `net/OutboundConnectionSettings.java`: `maybeWithSecurePort` (H:527-541) only if the legacy SSL
  port is enabled (design §6); `OutboundConnections.java` large-message sizing with the legacy
  header length (H:59).
* `net/StartupClusterConnectivityChecker.java:214`: also skip PING for peers stored at 11.

Tests:
* Unit `DseHandshakeTest`: msg1 bytes of 6.8 and 6.9 (fixtures) decode to the DSE-flagged case;
  our msg2 is `00 00 00 0B`; msg3 with the captured layout (version, 1-byte-length address) parses;
  a 4-byte `00 00 06 00` reply to our 4.0 Initiate yields `retry(11)`; a `CA 55 2D FA 04 00 FF 00`
  first message from a 6.8 peer is accepted the same way; with `NONE`, all of these are rejected
  exactly as today (`HandshakeTest` unchanged).
* Unit `LegacyFramingTest`: round trip through the legacy and legacy-LZ4 codecs (H's tests ported).
* In-JVM (stage 5 harness): H(v11) ↔ CURRENT(DSE_6) gossip connection established both ways, both
  nodes `UN`, `compatstatus` shows the peer at 11. Only possible once stage 7 lands for the payloads;
  until then the test asserts the handshake completion event only.
Gate: unit tests green; in-JVM handshake test green after stage 7; `NONE` invariance including
`MessageForwardingTest`.

### Stage 7 — Legacy message codec and the serializer audit (6 days) — WP3, WP4

Content:
* `net/Message.java`: `serializePre40`/`deserializePre40`/`extractHeaderPre40`/params codec/
  failure responses (H:717-768, 934-1145, 1193-1290, 1325-1410), size caches for 30/3014;
  `net/ParamType.java` legacy aliases (H:49-120); `net/LegacyFlag.java` (H); `net/Verb.java`
  `toPre40Verb()` (H:345-355) **without** the `PING_REQ` fallback: a verb with no OSS id addressed
  to a peer at 11 throws `UnsupportedOperationException` before sending (A13: DSE asserts on ids
  36–41) and increments a `compatstatus` counter; `net/ForwardingInfo.java` (H:87-129);
  `exceptions/RequestFailureReason.java` (H:125-138); `locator/InetAddressAndPort.java` serializer
  without port for version < 12 (H:301-458).
* The six 3.0-layout serializers: `db/filter/ColumnFilter.java` (H:984-1106, A13 "select *" rule),
  `db/ReadResponse.java` (H:306-362), `service/pager/PagingState.java` (H:415-427);
  `DataLimits` unchanged (already DSE-aware).
* **Audit**: `V11SerializationAuditTest` builds one representative payload for every `Verb` that
  has an OSS id and serializes/deserializes it at version 11; every `assert version >= VERSION_40`
  it trips is either relaxed to `>= VERSION_30` (layout identical at 11 and 12, the common case,
  with the reason in a comment) or turned into a fail-fast (layout differs, verb must never go to
  DSE). The PR description lists every assertion touched.
* Never-send guards (A13): `Operator` codes > 14 and `RowFilter` kinds ≥ 100 (index hints, ANN,
  geo and similar DS-only expressions), `MultiRangeReadCommand`, DS-only `ReadCommand` flags:
  in `DSE_6` mode such requests **fail fast** with a clear `InvalidRequestException` at the
  coordinator, whichever replicas would be chosen (decision 2026-09-25: applications are not
  expected to adopt new features during an upgrade, and a silent replica exclusion would hide the
  mistake). The refusal is counted in `compatstatus`.
* `db/DeletionTime`: assert that extended (post-2106) deletion times are never serialized at 11
  (impossible under `HCD_1`, kept as a guard).
* `system.batches` (found reviewing A39, fixed 2026-10-04, `caa5e69dc7` and `2931081c78`): the version column is
  mapped with `DseCompat.storedDecodingVersion` in every mode, as for `system.paxos` (DSE 6.8+ to `VERSION_DSE_68`,
  6.0/6.0.3 to `VERSION_40`). A batch that cannot be decoded is kept, logged at ERROR once per start and listed by a
  WARN every 10 minutes, never dropped and never blocking the cycle. Not gated: in NONE it changes only rows that used
  to wedge the replay and rows tagged below `VERSION_40` or 256 and above; this software's own batches keep the drop
  on IOException. Tests: `DseBatchlogReplayTest`, `DseBatchlogStateTest`, `MixedModeDseBatchlogTest`,
  `BatchlogManagerInterceptorTest.testBatchAwaitingInterceptorThatNoLongerDecodes`. Open: DSE's source for the version
  and layout (Q40.09) and a capture of a DSE batch row (Q40.04); DSE's view updates naming a hidden column, kept
  rather than translated.

Tests:
* Unit: H's `MessageSerializationTest`/`MessageTest` pre-40 cases ported; golden header bytes for
  `GOSSIP_DIGEST_SYN`, `MUTATION_REQ`, `READ_REQ`, `PAXOS_*` extracted from the stage-8 lab capture
  once available (until then, H-vs-M cross-serialization in the in-JVM harness is the oracle);
  `V11SerializationAuditTest`; never-send guard tests.
* In-JVM: `MixedModeReadWriteTest`, `MixedModeBatchTest`, `MixedModePaxosV1Test`, `MixedModeHintsTest`
  (hints from CURRENT to H at 11, with and without H's acknowledgements; the reverse direction is `@Ignore`d: H, like
  DSE, dispatches hints only to peers with its own schema version), `MixedModeTruncateTest`, all with H(v11) ↔
  CURRENT(DSE_6), with either side coordinating, at ONE/QUORUM/ALL, with paging, UDTs, tuples,
  collections, static columns, counters, MVs, tombstones of every kind (the lab data-set schema).
Gate: all of the above green; `NONE` invariance including the full `net` and `db` unit packages
and the existing `upgrade` in-JVM tests.

### Stage 8 — Gossip in `DSE_6` mode and the first mixed lab run (3 days + lab) — WP5, M1

Content:
* `gms/VersionedValue.networkVersion()`: publish `12` in `DSE_6` (design §4; `StorageService.java:1260,
  951`, `Gossiper.java:2588`).
* `service/StorageService.updateNetVersion` (`:2957`): in `DSE_6`, map values ≥ 256 to 11 before
  storing; ignore unparsable values with a `WARN` instead of an `AssertionError`.
* `gms/EndpointState.java:515`: bounds guard for incoming ordinals (drop with a `WARN`); the HCD-241
  translation already applies to peers stored at 11 (verified with the A14 ordinal table, and
  A27's `gossipinfo` values as the expected outputs).
* `system.peers`/`peers_v2` rows for DSE peers keep `release_version 4.0.0.<build>`; a `dse_version`
  is not needed by drivers (A08).
* `compatstatus`: "DSE peers seen" from the stored versions.

Tests:
* Unit: `VersionedValue`/`updateNetVersion` in both modes; `EndpointStateSerializer` with DSE
  ordinals from A14 (round trip against the values in `captures/dse-6.9.26-0c77b67/nodetool-gossipinfo.txt`).
* In-JVM: three CURRENT(DSE_6) nodes gossip `12` and still negotiate 110 with each other (schema
  agreement after a restart, no pre-4.0 connections between CC5 nodes); H(v11) node joins them.
* **Lab, milestone M1** (my 6.8.65 cluster first, then the collector's 6.9.26 cluster): build the
  tarball from the stage branch, `upgrade-node.yml -e target=dse-node-3.lab -e lab_compat_mode=DSE_6`,
  expect `UN` on both products for one hour, `capture-handshake.yml` around the CC5 node's restart
  and a byte comparison of msg1/msg2/msg3 with the design table, and the M1 checks of
  wp2-handshake-design.md §8; `verify.yml` green with the
  mixed cluster (`lab_count_consistency=ONE` from a DSE coordinator and from the CC5 coordinator).
  The capture also yields the golden v11 header bytes for stage 7's unit tests (back-filled).
Gate: M1 reached on 6.8.65 here; on 6.9.26 by the collector (Q34, procedure written 2026-09-28).

Follow-up 8b (decision 2026-09-25, after stage 8): the DSE gossip-ordinal translation applies only to
peers identified as DSE (DSE-flagged first handshake message, or a gossiped `NET_VERSION` of 256 or
more), recorded per peer. Other peers at version 11, such as HCD 1.2 in the in-JVM harness, keep the
4.0 ordinals, so the harness remains a stand-in for everything except DSE's gossip itself (lab M1).
Done right after stage 7 is merged, before the stage 7 mixed-mode tests are merged forward.

Status and deviations (stage 8 and follow-up 8b, merged on stage 7):
* `compatstatus` lists the DSE peers from their gossiped `NET_VERSION`, not from the stored versions
  (a stored 11 cannot tell a DSE node from HCD 1.2 at the dialect), and the peers identified by a handshake,
  with the ordinals gossip uses with each.
* The HCD-241 translation did not "already apply": it garbled DSE's port states. It is replaced by
  `gms.DseGossipStates`, applied only to peers identified as DSE nodes (`net.DsePeers`: DSE-flagged or
  12-requesting first handshake message, a DSE version in a handshake answer, a gossiped `NET_VERSION` of 256
  or more); HCD 1.2 and any other peer at the dialect keep this software's ordinals (8b).
* The in-JVM case "H(v11) node joins them" (`Dse6GossipTest.hcd12PeerAtTheDialectJoinsDse6Nodes`) stays in the
  tree, ignored: HCD 1.2 forced to version 11 refuses inbound pre-4.0 connections requesting 11, so a cluster of
  HCD 1.2 nodes with gossip over real sockets never forms. The gate relies on lab milestone M1 instead, which
  covers the mixed membership with real DSE nodes.
* Lab milestone M1, the gate, is still pending.

### Stage 9 — Operational guards and the DDL freeze (3 days) — WP7 blocks, WP8 part 2

Content:
* `service/StorageService.java`: in `DSE_6`, or while any peer is stored at 11, refuse
  bootstrap/replace/decommission/removenode/rebuild/move/`upgradesstables`/`import`/repair
  (`repair` also through `RepairMessage`/`PrepareMessage`, which already refuse other versions,
  now with a clear message); refuse the `NONE` restart while a peer is stored at 11 (stage 2's
  check gains the gossip source).
* `paxos_variant` (`DatabaseDescriptor.checkPaxosVariantAllowed`, called by `Paxos.setPaxosVariant`, and
  `StorageProxy.setPaxosVariant`): in `DSE_6` exactly `v1` at startup and at runtime; in `NONE` with DSE peers a
  runtime change to a v2 variant is refused (decision 3o).
* DDL freeze (decision 2026-09-25: refuse, not warn): `cql3/statements/schema/*`
  (`AlterSchemaStatement` base) refuse in `DSE_6` with "schema changes are frozen during the DSE 6
  upgrade; run them after the flag is dropped", unless
  `cassandra.internode_compatibility_mode.allow_ddl=true` (A15: DDL on DSE never reaches CC5).
* **Security fail-fast (decision 2026-09-25, see `../SECURITY.md`):** in `DSE_6` mode the node refuses
  to start while `system_auth.role_permissions` has a non-empty `restricted` set (DSE `RESTRICT`) or a
  `rows/…` resource, or a table carries row-level access control settings: ignoring them would grant
  access. The refusal lists roles and resources; an override property exists, logged at `WARN` on
  every start. `grantables` (AUTHORIZE FOR) only removes access: one `WARN`.
* Periodic `WARN` every 10 minutes with the peer list; `compatstatus` completed (refused-request
  counters).

Tests: unit per guard; in-JVM: each refused operation returns the documented error; DDL refused
and allowed by property; `NONE` invariance.
Gate: green; error texts in the runbook draft.

### Stage 10 — Rollback and on-disk fixtures (2 days) — WP7 disk, WP9

Content:
* `DseCommitLogReplayTest`: CC5 in `HCD_1`/`DSE_6` replays the fixture segment of version 680
  (6.8 now, 6.9.26 when the collector's segment arrives) and the rows match the data set
  (`CommitLogDescriptor.java:251-266` mapping, `PartitionUpdate` at 168).
* `DseHintsFileTest`: what CC5 does with a DSE hints file in `hints/` (expected: version unknown →
  skip with `WARN`, or read if the format is 3.0's; the test documents the actual behaviour and the
  runbook follows it).
* Rollback cleanup list confirmed by tests on a data directory produced by an in-JVM `DSE_6`
  node: only `CommitLog-7-*.log` and hints of version 2 are CC5-only artefacts; `nodes/` untouched;
  sstables `bb` with numeric ids. `rollback-node.yml` stays as written.
* DSE's Paxos state in `system.paxos` (found at M4, fixed on stage 7): the rows DSE wrote carry its
  messaging version (1024 on 6.8.1+, 1536 on 6.9.7+) and the update at DSE's WRITES version DSE_68;
  `PaxosRows` decodes them in every mode until they expire with the TTL DSE gave them from the tables'
  `gc_grace_seconds` (fixture `paxos/dse-6.8.65`). A node that ran this software without the fix took
  the empty proposals this software's serial reads left on DSE replicas for uncommitted ones; with the
  fix their Paxos repair finds them committed. Runbook facts:
  - Paxos repair only completes a round whose ballot carries a serial consistency in its last digit
    (tenths of a microsecond). This software writes it there; DSE writes 0: every ballot of a DSE
    coordinator in the fixture ends in 0, the ones ending in 2 come from the node already upgraded at
    M3 (`DsePaxosRowsTest.ballotFlagsOfTheFixture`). So Paxos repair skips a proposal a DSE coordinator
    got accepted but not committed, and only the next lightweight transaction of the partition
    completes it. Under `paxos_variant: v2` a Paxos repair makes such a proposal obsolete, the prepare
    ignores it: the round is lost. Keep
    `paxos_variant: v1` (required by `DSE_6` anyway) until `gc_grace_seconds` after the last DSE node
    was upgraded, when DSE's rows have expired (`DsePaxosStateTest` asserts both outcomes).
  - A row of a DSE version this software does not know fails the lightweight transactions of its
    partition with `Cannot decode system.paxos…`, and its Paxos repair too when its ballot carries a
    serial consistency, until its TTL expires or a superuser deletes it, connected to each replica in
    turn (the table is local): read `writetime` of its `in_progress_ballot`, `in_progress_read_ballot`,
    `proposal_ballot`, `proposal_version` and `most_recent_commit_at`, then `DELETE FROM system.paxos
    USING TIMESTAMP <largest + 1> WHERE row_key = <key> AND cf_id = <table id>`, one row per
    statement, never a range of `cf_id` (a range deletion is not supported and not tested); then,
    after the flag drop, a Paxos-only repair of the table (`nodetool repair --paxos-only <keyspace>
    <table>`); in `DSE_6` repair is refused and the next serial read or CAS of the partition completes
    the round (runbook section 6). Without the
    same fix a deleted row failed the next flush of `system.paxos` (a `NullPointerException` in
    `PaxosKeyState`), which stopped a node at its next start on the lab.
  - Every failed load of Paxos state also logs a suppressed `AssertionError` from `PaxosState.close`
    (a double close in `PaxosState.maybeLoad`, not specific to DSE rows).

  Checked at M5 (lab 6.8.65, 2026-10-03, umbrella `6c0d06ea72`, lab `c4d7311`; capture
  `collect/answers/captures/m5-6865-paxos/`): the rollback's restore replaces `system.paxos` completely (no version-12
  row survives; DSE logs no error). It costs LWT safety, shown with Paxos states written directly into `system.paxos`
  (controls in the capture show both products complete such rows like real ones): a value accepted by a quorum that
  included the rolled-back node, not committed, was lost; a proposal accepted before the upgrade by that node but
  never by a quorum (so in the snapshot) came back after the rollback and overwrote a newer committed value, through a
  quorum of that node and a replica that had missed the later commits. A SERIAL read of those partitions through a DSE
  node, after HCD 2.0 stopped and before DSE started, prevented both; runbook section 4 steps 5–6. The lab held after
  the restore and read HCD 2.0's sstables from the quarantine directory and the snapshot's from the restored copy;
  with HCD 2.0 stopped the order does not matter. Lost promises were not tested: a round lasts at most the CAS
  contention and write timeouts, and the node is down for minutes. Helper delivered: `dsepreflight --paxos-rollback`
  (stage 12b `2a6516f5b4`, fix `83b117465a`, umbrella `59cb7a8c3e`), run on the lab at M5b with umbrella `c47d5594b0`,
  before the fix, and only on the out-of-order path (after the restore, with `--paxos-dir`; 2026-10-04: 94 partitions,
  step 6 through a DSE coordinator completed the rounds a quorum accepted; capture `m5b-6865-paxos-tool`). Open: a lab
  run with `59cb7a8c3e`, on the in-order path (before the restore) and with the parent-directory layouts it now
  reports; a rollback of a node with several data directories (only one quarantined `system/paxos-<id>` usually holds
  sstables); whether this software's in-memory Paxos cache hides a `DELETE FROM system.paxos` (runbook section 6) for
  a partition already loaded; an HCD 2.0 coordinator for the reads; several data centers (`LOCAL_SERIAL`); M5 again on
  DSE 6.9.26 (stage 11 gate) with the 6.9 Paxos capture (Q39.08): A41 ran the tool there with `c0a51a67db`
  (out-of-order path, `READS_LISTED`, reads through a DSE node succeeded), but the milestone was not reached; Q42
  repeats it. A total replication factor of 1, or a local one of 1 for tables written at `LOCAL_SERIAL`, cannot be
  protected: the rolled-back node is the whole quorum.

Tests: the two fixture tests plus a directory-content assertion test; `DsePaxosRowsTest` and the
in-JVM `DsePaxosStateTest` for the Paxos state.
Gate: green; the lab rollback rehearsal (stage 11) uses exactly this list.

### Stage 11 — Lab milestones M2–M5 and the automation (5 days + lab time) — WP10 level 3, WP11

Content (lab repository, submodule pointer moves with each step):
* `canary` role: a small client on the tools box writing and reading the data set continuously at
  QUORUM, reporting failed requests, read-repair counters and schema-version changes on both sides
  (the A15 hard requirement: abort if the DSE-side schema version changes).
* `upgrade-cluster.yml`: preflight (feature list, `upgradesstables` on DSE so no `me` files
  remain, drivers pinned to v4, NodeSync off, repairs finished, snapshots), then `upgrade-node.yml`
  per node with the canary green between nodes; `drop-compat.yml` (rolling restart with `NONE`,
  refused while a DSE peer is still stored); `rollback-node.yml` rehearsal after one hour mixed.
* `verify.yml` extension for the mixed cluster (two schema versions expected, one per product).
* Runs: M2 (reads/writes/paging mixed), M3 (LWT v1, counters, hints, batches, MVs), M4 (full
  rolling upgrade under canary, flag dropped, `NONE`), M5 (rollback rehearsal). First on the
  6.8.65 cluster here, then by the collector on 6.9.26 (A33), with the packet captures compared
  to the stage-8 ones.
Gate: M4 and M5 green on 6.9.26 with zero failed canary requests. On 6.9.26, M2, M3 and M5 are Q41 and M4 is Q42
(`collect/round2/Q42-m4-m5-on-6926.md`, READY 2026-10-05), the last collector round for this stage's gate (the runbook
follow-ups of §1 item 6 go to Q44, below); Q42 also carries the rack and seed checks the first version needs
(stage 12).
*Status on 6.9.26 (A41, reviewed 2026-10-05, `collect/REVIEW-ROUND3.md`):* M2 reached; M3 reached on the re-run (the
first run's one failure was an HCD 2.0 coordinator answering a contended SERIAL read with a CAS `WriteTimeout`:
Apache Cassandra behaviour of Paxos v1 on native protocol V4, not a fault of the upgrade; kept by decision 3t, runbook
§0); M5 not reached (the `--paxos-rollback` steps worked, but node 3 ran HCD 2.0 for ten minutes instead of an hour,
the canary was reset twice and the after-rollback checks ran after the re-upgrade): Q42 repeats it; M4 pending, Q42.
*Update (2026-10-05, A42 sections 1 and 2, preliminary):* DSE 6.9.26's repair skips every table with NodeSync
enabled in its schema, and on a fresh cluster every table has it; runbook §1 item 6 now has the operator turn the flag
off on the user tables before the preflight, check `parent_repair_history` after the repair and leave the tables of
DSE's keyspaces unchanged until F3 (`collect/REVIEW-ROUND3.md`, update of A41 §1). Q42's M5 stopped on a deviation
before node 3's upgrade (A42 section 3, canary RED from a drain and restart), resumed by
`collect/round2/Q42-guidance-1-section-3.md` (the one write failure accepted, gate moved with `canary_mark`); M5 and
M4 pending.
*Status on 6.9.26 (A42, reviewed 2026-10-06, `collect/REVIEW-ROUND3.md`): gate met with four documented
exceptions.* M2 and M3 reached (A41; again in A42 with `internode_compression: all`: 275/0, 30/0). M5 reached with
exceptions: node 3 on HCD 2.0 for about 75 minutes under one canary run, `--paxos-rollback` READS_LISTED and its reads
through a DSE node before DSE started, the after-rollback checks while node 3 ran DSE, re-upgrade green; the hold timed
out (collector's pause) and the playbook's last steps were done by hand (`Q42-guidance-2-hold-timeout.md`); still the
out-of-order path only (stage 10). M4 reached with one exception: every node upgraded with a GREEN gate after each, a
DSE seed restarted with every other seed on HCD 2.0 rejoined, identical replica placement through DSE and HCD 2.0 at
every step (decision 3s, for three racks of one node), flag drop to `NONE`, F3 and F4, 1.2 M canary writes and reads
with no wrong read. The canary's four failed requests are accepted by the owner (guidances 1–3) and examined in the
review: one while every node ran DSE (cause not established; not the manual recovery guidance 1 assumed), two while
the collector's host ran out of memory (its OOM killer at 06:47 UTC on 2026-10-06, nodes 1 and 2 on DSE), and one
`Server is shutting down` refusal, of a request that was not run, at the flag-drop drain (runbook "Stopping a node"
and §5 F2, lab `0644cca`, which counts such a refusal as an unavailable coordinator). Open items that do not reopen the
gate: the collector's host-memory rule, runbook §4's bound on a rolled-back node's downtime (`max_hint_window`), the
lab's F3 without `system_distributed`, a guard in `rollback-node.yml` against a second restore, the flag drop again
with `0644cca` (Q44), the rack rule on a topology where it matters (stage 14).
*Update (2026-10-06, A43 Q43.00):* the failure while every node ran DSE is explained: the host's kernel log shows its
OOM killer at 16:11:08 UTC on 2026-10-05, swap exhausted, one second after the failure (16:11:07); three of the four
failures came from the host running out of memory (`collect/REVIEW-ROUND3.md`, A43 §1).
*Follow-up (Q44, the collector round after Q43, which goes first by the owner's decision of 2026-10-05):* the
`nodesync` and `gc_grace_seconds` ALTERs on DSE's own tables (`system_auth`, `system_distributed`, `system_traces`,
`system_backups`, `dse_*`, `solr_admin`) and a DSE restart to see whether DSE keeps them; the whole user-table
procedure of runbook §1 item 6 (ALTER on every user table, the base table of a view, a counter table and an
SAI-indexed table included, then the full repair and `parent_repair_history`), with a view's flag read; whether DSE
6.8 sets the flag by default on new tables; whether a NodeSync user validation (`nodesync validation submit`, before
the service is turned off) can stand in for a repair of DSE's tables; how to tell whether NodeSync was keeping up
before it was turned off; which consistency level DSE writes `parent_repair_history` at.
From the A42 review: the flag drop again with lab `0644cca` (the refusals at `disablebinary`, zero failed requests),
and how long an upgraded node takes to see a restarted DSE node `UN`.
*From the A43 review (2026-10-06):* internode TLS in one data center on 6.9.26 (`internode_encryption: all`, DSE's
default `enable_legacy_ssl_storage_port: false`, one node upgraded, each setting of `legacy_ssl_storage_port_enabled`),
for Q44 or the next lab round (`collect/REVIEW-ROUND3.md`, A43 follow-up 1).
*Update (2026-10-07, A45 review):* the TLS check becomes three configurations on 6.9.26 (both legacy settings
`false`; DSE's `false` and ours `true`; both `true` after a rolling restart of the DSE nodes), expected to fail in one
direction each in the first two and to work in the third (`collect/REVIEW-ROUND3.md`, A45 §1), with a development run
on 6.8.65 (ours `true`, expected to work; ours `false`, expected to fail); and DSE's schema pulls counted per reason
once Q46.3 gives the log line.
*Update (2026-10-07, A46 review):* the pull-reason step: on each DSE node, for an hour of the mixed phase, check that
`nodetool getlogginglevels` shows `org.apache.cassandra` at DEBUG (DSE's default; otherwise `nodetool setlogginglevel`
for `org.apache.cassandra.schema.MigrationManager` and `.PullRequestScheduler`), count in `debug.log` the DEBUG lines
`Schema <x> pull from <x> has been requested due to <x>` per hour, peer and reason (`gossip schema version change`,
`endpoint joined`, `endpoint alive`), then the dropped, scheduled and sent pulls, against the upgraded node's
`compatstatus` count; no code needed. Expected: few requests, since stage 8's gossip fix (`collect/REVIEW-ROUND3.md`,
A46 §3, with the commands).
*Update (2026-10-07, stage 12b TLS fix, decision 3u):* with a build that has the fix (`cbca6167c7`, umbrella
`05d24b6052`), the TLS check expects the three configurations on 6.9.26 to **work** in both directions, and the first,
both legacy settings `false` (no DSE restart), is the one the runbook prescribes; capture, besides the logs and
`nodetool status` on both sides, `ss -tn` showing the DSE nodes connected to the upgraded node's `ssl_storage_port`
and the upgraded node connected to the DSE nodes' `storage_port`, and, in the runs with ours `false` (the first
configuration and its `rack` repeat), the upgraded node's INFO `also listening for TLS-only internode connections on
…`. Repeat the first configuration with `internode_encryption: rack` (every pair crosses racks in the lab), since DSE
6.9.7+'s TLS on `storage_port` was read for `all` only. On the 6.8.65 lab, ours `false` and ours `true` are both
expected to work, with the upgraded node connected to DSE's `ssl_storage_port` (capture `ss -tn` in both runs, ours
`false` and ours `true`, and the INFO line in the run with ours `false`: that run is the one where the outbound port
chosen by release matters). Expected in the upgraded node's log at most a few refused or failed connections to a DSE
node in the first seconds (a DSE node whose version it did not know yet); write down whether any appear. A
configuration that fails is a defect of the fix (`collect/REVIEW-ROUND3.md`, A46, the dated note of §1).
*Update (2026-10-07, A47 review):* both labs run DSE releases with the persistent hint window (6.8.65, 6.9.26); if
the owner keeps the earlier releases in scope (A47 follow-up 2), a run on one of them with a slowed upgraded node, to
see the DSE nodes' hints grow and the delivery after a rollback (A47 follow-up 4); and, for the collector's next
round, one paste counting per tag the DSE files that name `getEarliestHintForHost` (A47 follow-up 3).
*Update (2026-10-07, decision 3w):* the owner requires the latest DSE 6.8 or 6.9 patch release, so the earlier
releases are out of scope: both items of the previous update are dropped as unnecessary (no run on a release without
the window, no `getEarliestHintForHost` paste).
*Q44 (READY 2026-10-07 for sections 0–7, `collect/round2/Q44-lab-round-6926.md`; collector, DSE 6.9.26):* from a fresh
6.9.26 cluster built with the lab's rebuild path (Q42 section 1) and an HCD 2.0 tarball built by the collector from
`dse-to-cc5-integration` at or after the stage 12b merge (section 0, in a separate git worktree): the NodeSync flag
turned off on every user table and on every table of DSE's replicated keyspaces (with `gc_grace_seconds` raised on the
five short ones), a DSE rolling restart and the schema compared; the preflight with the new build and the full repair
with what it covered (`parent_repair_history` at `ALL`); node 3 upgraded and an hour's soak with DSE's schema pull
requests counted per hour, peer and reason on the DSE nodes (A46 §3, script `tools/count-schema-pulls.sh`); a DSE
restart (node 2, every other seed upgraded) timed from both upgraded nodes; nodes 1 and 2 upgraded, the flag drop with
lab `0644cca` (refused requests counted, zero failures expected), F3 with `system_distributed`; four source questions
(the flag on new 6.8.66 and 6.8.65 tables, a NodeSync user validation instead of a repair, how to tell whether NodeSync
kept up, the consistency level of the repair history). **Section 7 (internode TLS)**, added on 2026-10-07 while the
collector ran sections 0–6: the lab gaps listed in the earlier version of this entry (internode encryption chosen per
run, DSE's `enable_legacy_ssl_storage_port` for 6.9.7+ only and a way to change it on running nodes, the `cc5` role
rendering `server_encryption_options` and `legacy_ssl_storage_port_enabled`, `upgrade-node.yml` carrying DSE's ports and
TLS settings, `upgrade-cluster.yml` forwarding the new variables) are closed by lab `ca992d5` (encryption per run, the
roles, `tasks/carry-tls.yml`) and `d8c6531` (`internode-tls-apply.yml`, `internode-tls-check.yml`), green on our 6.8.65
lab with `all` and both settings of ours. Section 7 checks `d8c6531` out by hand in the submodule (`8009c3b` since the
update of 2026-10-08: an unset variable keeps DSE 6.9.26's shipped `enable_legacy_ssl_storage_port: false`); the pointer
stayed at `0644cca` while Q44 ran and moved to `8009c3b` once it was done (2026-10-08). On three new 6.9.26 clusters:
`all` in the three configurations, `rack` with a rollback of the upgraded node, and `dc` in one data center (every pair
unencrypted); first runs anywhere of the DSE-side setting change on 6.9.7+, of `rack` and `dc`, and of a rollback with
TLS. **Q48 (later):** a DSE node that is not a seed restarted while every seed it lists runs HCD 2.0, and a rollback in
that state; the lab needs a way to make a node a non-seed (`gen-inventory.sh` makes every node a seed).
*Status (A44, reviewed 2026-10-08, `collect/REVIEW-ROUND3.md`):* Q44 answered in full with the stage 12b build
(`05d24b6052`). DSE accepts and keeps the NodeSync flag off on its own tables (`gc_grace_seconds` refused on
`system_traces` only) and the full repair then covers them; the user-table procedure of runbook §1 item 6 works as
written. No schema pull in an hour of the mixed phase (contradiction A43-7 closed). A restarted DSE node is `UN` on the
upgraded nodes about 20 s after it reports itself `UN`. The flag drop with the client traffic taken off before each
drain: zero refused and zero failed requests; F3 with `system_distributed` green. Internode TLS works in one data center
with one node upgraded: `all` in the three configurations, `rack` and `dc`. **Finding:** after a rollback with TLS on
DSE 6.9.26 (DSE's `enable_legacy_ssl_storage_port: false`, its shipped value) the other DSE nodes kept dialing the
rolled-back node's `ssl_storage_port`, where it no longer listens, saw it `DN` until each was restarted, and every
request it coordinated failed (32502 writes and as many reads); the mechanism is inferred from the lineage (the version
stored from HCD 2.0's state, a connection's port that never moves back up, `hibernate` keeping the node down) and goes
to Q48. Owner decision 3ab: the runbook documents DSE's legacy port on 6.9 (recommended before the first upgrade) and
the restart of the other DSE nodes after a rollback without it; no code. Follow-ups: the preflight's `INTERNODE_TLS`
text (next code round), the flag on DSE's own tables (owner), Q48 (the mechanism, the NodeSync WARN with the service
off).
*Q48 (READY 2026-10-08, `collect/round2/Q48-tls-rollbacks-6926.md`; collector, DSE 6.9.26, lab `8009c3b`, the stage
12b build of Q44):* two rollbacks with `internode_encryption: rack` on fresh clusters. (1) With option (b) of decision
3ab, never run so far: DSE's `enable_legacy_ssl_storage_port: true` written on every DSE node with a rolling restart
before the upgrade, HCD 2.0's `legacy_ssl_storage_port_enabled: false`; node 3 upgraded and rolled back; every node
expected to see it `UN` within minutes, with no failed request. (2) Without (b): node 3 then node 1 upgraded, node 3
rolled back, runbook §4 T1 to T3 by hand (T2: node 2's restart, the only other DSE node); the question is whether the
upgraded node 1 sees node 3 `UN` without a restart (expected from the code: yes, since HCD 2.0 dials DSE 6.9.26 on
`storage_port` whether it reads node 3's new gossip state or its old HCD 2.0 one), with the canary's failures counted
per window and coordinator. Two source questions, the only ones of the A44 review's list that could change the
runbook: the version DSE keeps for a rolled-back node it reaches on `ssl_storage_port` (whether (b) still needs the
restarts), and the NodeSync cancellation WARN (whether it remains with the flag off, decision 3ac); the others explain
the mechanism only and are not asked. Lab follow-up: `rollback-node.yml` implements neither T0 nor T1 (it waits for
the CQL port, so T0 cannot be used with it). The non-seed checks named "Q48 (later)" above move to a later round (the
lab still makes every node a seed).
*Status (A48, reviewed 2026-10-08, `collect/REVIEW-ROUND3.md`):* Q48 answered in full (lab `8009c3b`, build
`05d24b6052`). Option (b) of decision 3ab validated in one run: with DSE's `enable_legacy_ssl_storage_port: true` and
HCD 2.0's `legacy_ssl_storage_port_enabled: false`, every node saw the rolled-back node `UN` 22 s after the rollback's
end, with no failed request. Without (b), with node 1 still upgraded (the first TLS run with two upgraded nodes), node 1
and the DSE node 2 saw the rolled-back node 3 `UN` 30 s after the rollback's end, without a restart; T1 and T3 ran by
hand, T2 had no node to restart; no failed request. Of the candidates compared, the upgraded node at the rollback is the
one difference with a plausible bearing: A44's symptom most likely needs that no node reaches the rolled-back node, as
after the rollback of the only upgraded node (inferred; one run each, chance not excluded; partly open). Source answers
(the collector's reading of DSE's source, plausible): DSE raises a peer's stored version from its gossiped `NET_VERSION`
without a restart; to a peer at 11 or 12 it refuses the verb groups `AUTH`, `NODESYNC`, `BACKUP` and, at 11, `REPAIR`
(contradiction 26 with A38 open); the NodeSync cancellation WARN does not occur with the service or the flag off (A44
follow-up 7 closed). Runbook revised: the header, "The procedure in brief", §0, §1, §4 (T2 waits two minutes after the
node shows itself `UN`, pending the owner; restarts of every DSE node if repair or NodeSync is refused after the last
rollback with (b)) and §6 (the conditions of both runs). Owner decisions: (b) required or strongly recommended; T2's
wait; those restarts in every case. Next collector checks: the repair on DSE after a rollback with (b), and A44's
rollback again with one DSE restart only.
*Update (2026-10-08):* the three owner decisions taken (decisions 3ad to 3af: (b) required, T2's wait kept, the
restarts only when refusals appear).
*Q50 (READY 2026-10-08, `collect/round2/Q50-tls-rollback-checks-6926.md`; collector, DSE 6.9.26, lab `8009c3b`, the
HCD 2.0 tarball of Q44 and Q48):* the A48 review's follow-ups 5 and 6, on fresh `rack` clusters with node 3 the only
upgraded node, then rolled back. (1) With (b): after the rollback, the runbook's repair on DSE, NodeSync turned on for
one table, and a `CREATE ROLE` and a `GRANT` through each DSE node, with DSE's refusal log lines collected; if any
appear, the runbook's remedy (every DSE node restarted, the checks repeated). Settles decision 3af in practice. (2)
Without (b), A44's case again with T1 and full logging (a background poll, `gossipinfo` of node 3 from nodes 1 and 2
at +1, +2 and +5 minutes, the time node 3 first shows itself `UN`); if nodes 1 and 2 still show node 3 `DN` 5 minutes
after the rollback, node 1 alone is restarted and node 2 watched for 10 minutes before its own restart; if only one
still does, that one is watched for 10 minutes, then restarted; if they recover by themselves, the times are the second
measurement for T2's wait (decision 3ae).
*Status (A50, reviewed 2026-10-09, `collect/REVIEW-ROUND3.md`):* Q50 answered in full (lab `8009c3b`, build
`05d24b6052`). (1) With (b), after the rollback of the only upgraded node, every node saw it `UN` 7 s after the
rollback's end, but one DSE node and the rolled-back node still connected to each other mostly on `ssl_storage_port`:
DSE refused NodeSync between them (`Cannot write message READS.NODESYNC … to legacy node`, two segments with the
rolled-back node missing), and the repairs either of them coordinated failed on one keyspace each with `Did not get
replies from all endpoints.` (in the Apache lineage, the prepare phase timing out; the message lost is not shown);
role changes passed. None of the refusal texts the runbook named appeared. Restarting every DSE node ended it (every
connection on `storage_port`, NodeSync clean, five of the six repair runs clean; the sixth, started right after the
last restart, failed on Q50's timing, `Endpoint not alive`, and was not repeated). Runbook §4: the signs of decision
3af corrected (any failed repair, the `Cannot write message` line; pending the owner), P1 on every node before
repeating, a failed repair rerun whole. (2) Without (b), A44's case again gave A44's result (both DSE nodes `DN` 7 min
52 s after the rolled-back node showed itself `UN`): a condition, not chance. Node 1 alone was restarted, and node 2
recovered without a restart 1 min 58 s after node 1 showed every node `UN`: node 1 most likely passed the rolled-back
node's state on (by elimination), and both sides reset their connections after 11 failed echo attempts. The DSE logs
show most of A44's inferred mechanism (the one `storage_port` dial at the rolled-back node's start, its first state
`hibernate`, then `ssl_storage_port` only; the rolled-back node applying no state of the DSE nodes). T2's two-minute
wait kept; T2 now waits three minutes after the restarted DSE node shows every node `UN` before restarting another DSE
node (pending the owner). Owner decisions proposed: that wait; and, after the last rollback with (b), the DSE restarts
in every case or on a connection to a DSE peer's `ssl_storage_port` instead of on the corrected signs (themselves
pending).
*Update (2026-10-09):* both decided (decisions 3an and 3ao): T2 is a rolling restart of the other DSE nodes behind a
health gate with a 10-minute stop-and-report timeout, no fixed wait; after the last rollback with internode TLS on DSE
6.9, every DSE node is restarted that way in every case, before any repair or other operation. Nothing is pending.

### Stage 12 — Runbook, removal ticket, clean-up (2 days) — WP12

Content: operator runbook (the product deliverable, decision 3g: detailed manual procedures, not playbooks) whose
**first section is `SECURITY.md`** (the DSE access controls this software ignores, and the fail-fast checks), then the
preflight checklist, the per-node procedure, rollback, flag drop, error texts of stages 1, 2 and 9, the DSE feature
removal list, driver requirements, the list of guarded call sites for the removal ticket; the log entry (then
`HISTORY.md`) and report (`AGENTS.md` stays, decision 3r).

**First version (decision 3q):** for the owner's team to review, never for production, so no preflight gate on several
data centers; runbook §0 says so. It is validated on one data center with three racks, one node each (both labs):
M1–M5 on 6.8.65 are green, and on 6.9.26 (M1 done, A34/A35) it is validated once M2–M5 are green there (Q41, Q42);
several data centers and validation at scale are stage 14.

**Q42 (READY 2026-10-05, `collect/round2/Q42-m4-m5-on-6926.md`; collector, DSE 6.9.26; the last round for stage 11's
gate), before the first version:** it starts from a fresh 6.9.26 cluster (Q41.08 leaves node 3 on HCD 2.0, where no
DDL is allowed) and creates the keyspaces below on DSE before its own preflight, ahead of M4; M4 (full rolling upgrade
under canary, flag drop); replica placement with several racks: the lab's data set (replication factor 3 on three
nodes) puts every key on every node, so it proves nothing; dedicated keyspaces with replication factor 1 and 2, under
`NetworkTopologyStrategy` (`<dc>: 1`, `<dc>: 2`) and under `SimpleStrategy`, at least 20 sample keys each; `nodetool
getendpoints <keyspace> <table> <key>` through a DSE node and through an upgraded node must give the same replica set
for every key; plus a source question on how DSE's `NetworkTopologyStrategy` places replicas across racks (any
difference from Apache 3.0's rack walk); seeds: a DSE node restarted while every other seed it lists runs HCD 2.0 (the
labs list every node as a seed, so it has never happened). Owner guidance of 2026-10-05: Q42 only wraps up stage 11 on
one data center and stays a simple checklist, so a rollback with only upgraded seeds, a node that is not a seed
itself, the source question on DSE's shadow round with non-DSE seeds (A04 Q04.08 and A14 Q14.10 are only PLAUSIBLE in
the reviews; it is now Q43.05), the `nodesync` ALTER on DSE's own and `LocalStrategy` tables, the Q40.07 test and the
endpoint-grouping probe wait for a later round (Q44 for the ALTER on DSE's replicated tables, stage 11 follow-up;
`LocalStrategy` tables need none); the runbook's seed precaution (§3, "Seeds") stays until then.

Gate: reviewed by the project owner; the first version is then shared with the owner's team for review.

*Delivered, first version (2026-10-06):* `RUNBOOK.md` version 1.0, for one data center, not for production: a header
with the version, the scope, what is validated (6.8.65 in our lab, 6.9.26 by the collector: stage 11 gate met with
four documented exceptions) and what is not, the build it requires (`c0a51a67db` or later) and how to use it; first
section "Security first" (the content of `SECURITY.md`, whose sections 2 and 3, dropped by mistake on 2026-09-28, are
back, updated to the delivered code); "Stopping a node"; sections 0 to 6 with their numbering kept (the preflight tool
cites them; the node's refusals point to "the runbook"), the order of work of section 1, the A41/A42 follow-ups
(section 1 item 6: A42 §5.1 and the repair after a replication change; section 3 "Seeds" and step 6: the restarted DSE
seed seen `DN` by upgraded nodes for minutes; section 4: the downtime of a rolled-back node bounded by the hint
window); appendix A, the refusals of stages 1, 2 and 9 and the texts of the commit log, hints, Paxos, batchlog and
preflight code an operator acts on, checked against `c0a51a67db`, with cause and remedy; appendix B, the DSE features
to remove or disable before the upgrade, with the preflight codes; appendix C, the driver requirements (protocol V4,
retries, the serial-read error class of decision 3t, load balancing). The removal ticket is `plan/removal-ticket.md`
(342 guarded call sites in 61 modified files, 41 new files, the code that reads DSE data outliving the flag drop).
`AGENTS.md` stays (decision 3r). Still open for later versions: the stage 12b warnings (per-table NodeSync flag, short
`gc_grace_seconds`, EC2 legacy names: by hand in section 1 item 0 meanwhile) and its text fixes (`SCHEME_PERMISSIONS`
names `scheme/...` instead of `authentication_schemes/...`), follow-up Q44, stage 14. Not done in this stage, which
changes no product code: the clean-up of the outdated "following stages" texts (startup WARN, `Config` javadoc,
`conf/cassandra.yaml`, `conf/cassandra_latest.yaml`), listed in the removal ticket; and the report, written after the
owner's review of this version. Gate: the owner's review.
*Done (2026-10-08):* the owner approved the first version of the runbook ("the first version of the runbook is good
now, please mark it as done"), decision 3aa. Stage 12 is closed; the TLS results of Q44 section 7 and later revisions
go into the runbook as updates. Next: stage 14.
*Update (2026-10-06, A43 review):* items for the next runbook revision (`collect/REVIEW-ROUND3.md`, A43 follow-ups
1–5 and 9): internode TLS stays excluded, with the reason (the TLS port, pending Q45); the persistent hint window in
§3b "Expected load" and §4; section 1 item 0's EC2 instruction applies to every `Ec2Snitch` cluster; the symptom of a
DSE non-seed with no answering seed in §3b "Seeds"; the compression row of the header; the private address with
`GossipingPropertyFileSnitch` if Q45.4 confirms A14.
*Update (2026-10-07, A45 review):* internode TLS stays excluded, with the reason now confirmed and the configuration
to use once validated (A45 follow-up 1); the two hint-window passages are worded (A45 §2); the seeds symptom is
refined (follow-up 4); the private address needs nothing (A14 was wrong; A43 follow-up 9 closed); §3b's cause of the
pull rate is dropped, the counts kept (follow-up 6).
*Update (2026-10-07, A46 review):* the TLS configuration rule by DSE version: 6.8 and 6.9.0–6.9.6 one group, 6.9.7+
the other (A46 §1); the hint-window sentence says "in DSE 6.8 and 6.9" (6.8.65 confirmed; earlier patch releases in
Q47); §3b's pull counts come from builds before stage 8's gossip fix, to replace once Q44 counts them (A46 follow-ups
1–3).
*Update (2026-10-07, revision with stage 12b's TLS and EC2 code, decision 3u):* `RUNBOOK.md` revised (the build
requirement now dated 2026-10-07): internode TLS stays "not validated in the lab" until Q44, with the configuration of
the build: DSE's `server_encryption_options` and `ssl_storage_port` carried, `legacy_ssl_storage_port_enabled: false`,
nothing changed on DSE, for every DSE version (§0, §1 build requirement, §3b steps 3 and 4, appendices A.9 and A.11);
EC2 snitches in §1 item 0 for every `Ec2Snitch`/`Ec2MultiRegionSnitch` cluster (`ec2_naming_scheme=legacy`, DSE's
`dc_suffix`), with the startup WARN in appendix A.2 and the codes in appendices A.11 and B; the hint-window passages
of A45 §2 in §3b "Expected load" and §4 with "DSE 6.8 and 6.9" (A46 follow-up 2); the cause of the pull rate dropped,
the counts kept as seen before a fix of this software (A45 follow-up 6, A46 follow-up 3); the seeds symptom (A45
follow-up 4). The three product-text fixes listed in the removal ticket (two of them named above) are done (stage 12b
`3a9f4980b8`): the "following stages" texts, `SCHEME_PERMISSIONS` naming `authentication_schemes/...`, the compaction
remedies naming size-tiered or leveled (appendix A.1 quotes the new WARN of the mode); the removal ticket has an
addendum for the stage 12b code after `c0a51a67db`.
*Update (2026-10-07, A47 review):* the persistent hint window exists only in DSE 6.8.65+ and 6.9.23+ (and only with
DSE's `hint_window_persistent_enabled` left true); `RUNBOOK.md` gives the hint behaviour by DSE release: §3b
"Expected load" (with the earlier releases DSE hints the upgraded nodes for the whole mixed phase: the DSE nodes'
hints directories to watch with `du`, `ls` and `df`), step 7's gate, §4 "Time limit" and the delivery to a
rolled-back node at the end of the restore, "The procedure in brief", the header ("Version", "Not validated"); no 6.8
release has `enable_legacy_ssl_storage_port`, so §0's TLS rule covers every 6.8 release; §0's TDE bullet points to
stage 15 and checks views too (`collect/REVIEW-ROUND3.md`, A47 §1, §2). Owner decisions open (A47 follow-up 2): a
preflight warning for the releases without the window (stage 12b if decided), and whether to require DSE 6.8.65+ or
6.9.23+.
*Update (2026-10-07, decisions 3w and 3x):* decided: the runbook requires the latest DSE 6.8 or 6.9 patch release (as
of this version 6.8.66 or 6.9.26), in the docs only, with no preflight warning or check. `RUNBOOK.md`: the header
("From", "Version", "Not validated", "Scope"), "The procedure in brief", §0 (a bullet for the required release, with
why older releases are out of scope; KMIP named unsupported in the TDE bullet), §1 "Required DSE release" with order of
work step 0 and step 2b (`hint_window_persistent_enabled: false` removed at DSE's rolling restart), P3, and the hint
passages of §3b "Expected load", step 7 and §4 written for the persistent window only (the hints-directory check kept
as a general check at each gate and after a rollback).
*Update (2026-10-08, A44 review and decision 3ab):* `RUNBOOK.md` revised after the approval: internode TLS validated in
one data center (DSE 6.9.26, one node upgraded: `all` in three configurations, `rack`, `dc`; DSE 6.8.65: `all`) in the
header and §0, with what stays not validated; §1 "Internode TLS on DSE 6.9" (DSE's `enable_legacy_ssl_storage_port:
true` on every DSE node at the restarts of step 2b, strongly recommended) and step 2b; §3b step 3 and appendix A.11 to
match (the preflight's `INTERNODE_TLS` text still says "change nothing on DSE": A44 follow-up 3); §4, right after DSE
starts on the rolled-back node, the steps for TLS on DSE 6.9 without that setting (its client port kept closed, the
other DSE nodes restarted one at a time until each sees it `UN`, `nodetool enablebinary`); §6 the symptom; the flag drop
with the client traffic off and F3 with `system_distributed` validated on 6.9.26; §3b step 4 the `require_client_auth`
WARN with `rack` and `dc`, step 6 the time a restarted DSE node takes to be `UN` on upgraded nodes, "Expected load" the
counts with the build that has stage 8's gossip fix.
*Update (2026-10-08, decision 3ac):* `RUNBOOK.md` §1 item 6 turns the NodeSync flag off on every table of the
replicated keyspaces, DSE's own included, with generated `ALTER` statements and checks; the time limit counts from the
full repair for every table; §5 "NodeSync after the upgrade" (regular repairs on HCD 2.0); the order of work, "The
procedure in brief", §0, §4 and appendix B to match; T0 and T1 of §4 confirmed by the owner.
*Update (2026-10-08, decisions 3ad to 3af):* `RUNBOOK.md`: DSE's legacy TLS port required with internode TLS on DSE 6.9
(the header, "The procedure in brief", §0, §1 and §3a P3 with a check by hand, §3b step 3, §4 with T0 to T3 as the
recovery when it was not applied, §6, appendix A.11); §4 T2's two-minute wait accepted, with its reason; the DSE
restarts after the last rollback with it only when refusals appear. Nothing in the runbook is pending the owner any
more. Code follow-up for the next round: the preflight's `INTERNODE_TLS` checks the setting (decision 3ad).
*Update (2026-10-08, decisions 3al and 3am):* the code follow-up done: `INTERNODE_TLS` blocks on DSE 6.9.7+ without
DSE's legacy TLS port (decision 3am; stage 12b below, `d9a4d081af`). `RUNBOOK.md`: §1 "Internode TLS on DSE 6.9" says
the preflight blocks and keeps the check by hand as a cross-check (the tool reads DSE's file, not what the running DSE
uses); §3a P3, §3b step 3, §0, "The procedure in brief", the header, the build requirement, appendices A.11 and B to
match. DSE's handshake ERROR lines at a rollback are expected (decision 3al): §4 "What to expect in the logs at DSE's
start", the log checks of §3b steps 5 and 7 and of §4 except them, §6 a row for the line.

### Stage 12b — Preflight inspection tool for DSE nodes (4 to 6 days) — owner requirement 2026-09-28

**Required for the initiative to be done.** A command-line tool the operator runs on **every DSE node** before the
first upgrade (a real cluster can have hundreds of nodes). It inspects the node read-only and reports whether the
node can be upgraded and how; it **fails (non-zero exit) if any forbidden feature is present on disk**.

Content:
* **Where it runs, what it reads.** On the DSE node itself, with DSE running or stopped; reads only files on disk:
  `cassandra.yaml`, `dse.yaml`, the data directories (DSE's `bb` sstables, read with this software's readers,
  which already load DSE's `system_schema` and `system_auth`), `nodes/local` and `nodes/peers`, the hints and commit
  log directories. Optionally calls `nodetool` (status, describecluster, version, gossipinfo, nodesyncservice status,
  tpstats) for the live state. Never writes to the node. Shipped with HCD 2.0 under `tools/bin/` (like
  `sstablemetadata`), runnable from an unpacked tarball without installing HCD 2.0 on the node.
* **Blocking findings (exit code ≠ 0):** DSE Search indexes and search resources; Graph, Analytics/DSEFS,
  Advanced Replication keyspaces or settings; tiered storage or other DSE-only compaction classes; `RESTRICT` rules
  and row-level access control, including tables with the `DSE_RLACA` extension (`SECURITY.md` §1); DSE authentication schemes this software lacks (LDAP, Kerberos,
  proxy login in `dse.yaml`); JavaScript UDFs; materialized views with hidden columns other than `.v`; TDE tables
  (decision 3i); legacy auth tables; compact storage tables; sstables in formats this software does not read
  (`me` etc., `upgradesstables` on DSE first); a DSE release other than 6.8/6.9.
* **Warnings:** lone DSE `UPDATE`/`TRUNCATE` grants (decision 3f), other DSE-only permissions and resources
  (`SECURITY.md` §2), NodeSync enabled, undelivered DSE hints, pending compactions, low disk space for the snapshot; other table extension keys are informational.
* **Upgrade path summary:** DSE release and build, the SAI version to pin (decision 3h), the settings to carry into the
  HCD 2.0 configuration, the runbook steps that apply to this node. *Since decision 3fq (2026-12-02): the
  `storage_compatibility_mode` to set (`DSE_6_8`, `DSE_6_9`) in place of the SAI version to pin, no pin step.*
* **Output for hundreds of nodes:** a human summary plus a JSON report per node, and an aggregate mode that reads
  the per-node reports and checks cluster-wide consistency (one DSE release, one schema version, every node
  reported, no blocking finding anywhere). The runbook's preflight section explains how to run it on every node and
  collect the reports with the operator's own tooling; the lab has a playbook that fans it out for tests.
* **Detection rules (collector, A36, reviewed in `collect/REVIEW-ROUND3.md`):**

  | Feature | Where the tool looks | Result |
  |---|---|---|
  | Workloads | `nodes/local` `workloads`/`graph`/`workload`; every peer in `nodes/peers` | anything but Cassandra (or DSE's placeholder `Unknown`) on any node blocks (decision 3j) |
  | DSE Search | `system_schema.indexes` class `com.datastax.bdp.search.solr.*` (and `com.datastax.bdp.cassandra.index.solr.*`); `solr.data/` in a data directory (or `solr_data_dir` from `dse.yaml`) | blocks (never supported, decision 3j; the node also refuses to start). `solr_admin` is not a trace: DSE core creates it on every node |
  | DSE Graph | `system_schema.keyspaces.graph_engine` not null (`Core`, `Classic`) | blocks (never supported, decision 3j; the node also refuses to start) |
  | Analytics, DSEFS | keyspaces `dse_analytics`, `HiveMetaStore`, `dsefs` (or `dsefs_options.keyspace_name`), `cfs`, `cfs_archive` | blocks even when empty (decision 3j; the node also refuses to start) |
  | Advanced Replication | keyspace `dse_advrep`; `advanced_replication_options.enabled` | blocks even when empty (decision 3j; the node also refuses to start) |
  | Tiered storage, other DSE classes | any compaction/compression/index class in `system_schema` that HCD 2.0 cannot load (e.g. `org.apache.cassandra.db.compaction.TieredCompactionStrategy`); `tiered_storage_options` | blocks |
  | Authentication | `com.datastax.bdp.*` in `authenticator`/`authorizer`/`role_manager` with `ldap` or `kerberos` schemes or `role_management_options.mode: ldap` in `dse.yaml` | blocks; internal scheme only = configuration change, warns |
  | Access controls | `role_permissions` `restricted`, `rows/…` resources, table extension `DSE_RLACA`, `allow_row_level_security` | blocks (`SECURITY.md` §1) |
  | JavaScript UDFs | `system_schema.functions.language` = `JavaScript` (case-insensitive) | blocks |
  | TDE | `compression` class `Encryptor` | blocks (decision 3i) |
  | Release, identity | `nodes/local` `dse_version`, `release_version`; `<dse home>/ds_version.txt`; `cluster_name`, `cassandra-rackdc.properties` | reported; not 6.8/6.9 blocks |
  | NodeSync | `cassandra.yaml` `nodesync.enabled` | warns unless `false` |
  | Continuous paging | no trace on disk | runbook item (driver settings) |

* Tests: unit tests on the DSE fixtures (stage 0, `sstables/dse-6.8.65-mv`, the 6.9.26 files), a fixture per blocking
  finding, lab run on the 6.8.65 cluster (then 6.9.26 by the collector) with a deliberately forbidden feature added
  and removed.
Gate: the tool blocks on every forbidden feature of the list above on fixtures and in the lab, and the runbook's
preflight uses it.

*Delivered* (PR #34, branch `dse-to-cc5-s12b-preflight` on stage 9, `fda54b588f..48ade68bd0`; umbrella `8545e7931e`):
`tools/bin/dsepreflight` (`org.apache.cassandra.tools.dsepreflight`), a read-only client run from the unpacked HCD 2.0
tarball (JDK 17); it reads DSE's yaml files, `ds_version.txt`, the nodes files and the `system_schema` and
`system_auth.role_permissions` sstables offline, blocks on every item above and of the A36 table, warns on the listed
items, prints the upgrade path, writes `--json` reports; `--aggregate` checks cluster-wide consistency; live state
with `--nodetool`. Tests: DsePreflightTest 70, DsePreflightToolTest 2, ClusterAggregateTest 9, DseNodesFilesTest 6,
CassandraAuthorizerDseNamesTest 3 (new fixtures from lab node 2: sstables, nodes files, configuration). Lab 6.8.65
(2026-10-03): READY on both live DSE nodes, aggregate READY; a copy of node 1's files with `solr.data`, a `big`
sstable and LDAP blocks with exit 1. Policies confirmed by the owner: decision 3m. Pending: the 6.9.26 run
(collector), a lab fan-out playbook, a collector question on DSE transaction log names and operation types, and
(2026-10-05, found reviewing stage 14; it affects the first version too) a warning when DSE runs `Ec2Snitch` or
`Ec2MultiRegionSnitch`: this software derives the data center and rack with `ec2_naming_scheme` defaulting to
`standard` (`Ec2Snitch.java:111`), so a DSE node that used the legacy names (`us-east`, `1a`) would come back in
another data center and refuse to start (`StartupChecks.java:1041`, `checkDatacenter`; `Ec2Snitch.validate`,
`Ec2Snitch.java:115-160`, called at `StorageService.java:947`, also refuses the start when the data centers or racks
of the ring have the legacy form); the snitch check (`NodeInspector.java:639-695`) does not look at it. The warning
should name the data center and rack of `nodes/local` and tell to set `ec2_naming_scheme=legacy` in
`cassandra-rackdc.properties` when they are the legacy form; DSE's own naming is asked in Q43.06. *Update (2026-10-06,
A43 review, follow-ups 3 and 1):* DSE has no other naming, so the warning is unconditional for those snitches,
`delegated_snitch` included, and also names `dc_suffix` (*done 2026-10-07, below*); and a warning when DSE's
internode TLS is on (*done 2026-10-07, below*).
*Update (2026-10-07, A45 review, follow-ups 1 and 3):* the exact rules: `EC2_NAMING` whenever the snitch DSE runs
with (`dseSnitch()`) is `Ec2Snitch` or `Ec2MultiRegionSnitch`, and `INTERNODE_TLS` whenever DSE's
`internode_encryption` is not `none`, its fix chosen by DSE version and `enable_legacy_ssl_storage_port`
(`collect/REVIEW-ROUND3.md`, A45 §1 and §3). *Update (2026-10-07, A46 review):* the "6.8" fix covers 6.8 and
6.9.0–6.9.6 by `dse_version` (6.8.65 read; the other 6.8 releases by Q47; *2026-10-07, A47: no 6.8 release names
`enable_legacy_ssl_storage_port`, so the 6.8 rule holds for all of them*); the listener change of A45 follow-up 7 had
not landed on `dse-to-cc5-s12b-preflight` at the review; the rule is restated from the change that lands (A46 §1).
*Delivered (2026-10-07, decision 3u; PR #34, four commits on `dse-to-cc5-s12b-preflight` after `2bc6d3e0e1`, umbrella
`05d24b6052`):*
* `cbca6167c7` **TLS ports** (A45 follow-up 7, moved from stage 14 by the owner): in `DSE_6` mode with
  `internode_encryption` not `none`, the node also binds the TLS-only socket on `ssl_storage_port` when
  `legacy_ssl_storage_port_enabled` is false (not when the two ports are equal), with an INFO line; and it dials a DSE
  node, for an encrypted pre-4.0 connection, on the port its release listens on, as DSE 6.9.7+ dials its own peers:
  `ssl_storage_port` below 6.9.7, `storage_port` from 6.9.7 (the DSE version from the gossiped `NET_VERSION`, else the
  stored release; unknown: the legacy setting, as before). This goes beyond A45 §1 step 3, which kept the outbound
  choice: with it, one configuration serves every DSE version (`false` on both sides, nothing on DSE), where the
  listener change alone still needed `legacy_ssl_storage_port_enabled: true` for DSE 6.8 and 6.9.0–6.9.6 (A46 §1,
  restated in its dated note). New class `DseTlsPorts`; DSE's build number read by one helper
  (`DseDialectVersions.dse6MinorAndPatch`, also used by the SAI pin). Tests: `DseTlsPortsTest` (8), in-JVM
  `Dse6InternodeTlsPortTest` (the inbound socket; the outbound choice waits for Q44, no in-JVM peer dials like DSE).
* `54a35e2a53` **`EC2_NAMING`** whenever the snitch DSE runs with (`endpoint_snitch`, or `delegated_snitch` behind
  `DseDelegateSnitch`) is `Ec2Snitch` or `Ec2MultiRegionSnitch`, by its simple name or in
  `org.apache.cassandra.locator` (A45 §3 said "package prefix ignored"; a class of that name in another package is not
  taken for it, since nothing says how it names data centers; *accepted by the owner, decision 3v*), with DSE's
  `dc_suffix` in the remedy, the settings to
  carry and the runbook steps; and a `DSE_6` startup WARN (`StartupChecks.checkDse6Ec2NamingScheme`, before
  `checkDatacenter`) when an EC2 snitch runs with the standard names: a warning, since `checkDatacenter` and
  `checkRack` already refuse a node whose names changed.
* `410a7d888e` **`INTERNODE_TLS`** whenever DSE's `internode_encryption` is not `none`: not validated in the lab;
  carry the keys of `server_encryption_options` HCD 2.0 accepts (naming the keys it would refuse, such as DSE's
  `keystore_type`, the empty values it would refuse, and relative store paths) and `ssl_storage_port`, keep
  `legacy_ssl_storage_port_enabled: false`, change nothing on DSE; the aggregate warns when DSE nodes differ in
  `internode_encryption` or, with encryption, in `ssl_storage_port`. The per-version fix texts planned in A45
  follow-up 1 are not needed with the code above.
* `3a9f4980b8` the three product-text fixes of stage 12.

Reviewed before push: the code in six rounds (17, 11, 13, 9, 5 and 6 findings) and a final check, the docs in four
rounds and a final check; every finding fixed. Tests: `DsePreflightTest` 77, `ClusterAggregateTest` 10,
`Dse6StartupChecksTest` 31, `DseTlsPortsTest` 8, the in-JVM test, and the messaging, TLS, SAI pin and startup suites
pass (the PR lists them; `Dse6SaiVersionPinTest` gains three assertions for the shared build-number reading,
`Dse6ModeSmokeTest` asserts the new WARN of the mode).
*Delivered (2026-10-08, decision 3am; PR #34, commit `d9a4d081af` on `dse-to-cc5-s12b-preflight`, umbrella
`3056e75f9b`):* `INTERNODE_TLS` is blocking on DSE 6.9.7+ (the release of `nodes/local`, read with
`DseDialectVersions.dse6MinorAndPatch`) with internode encryption on and DSE's `enable_legacy_ssl_storage_port` not set
to a value DSE reads as true (`false`, empty, absent, or anything else); a warning with the key set to a value DSE reads
as true (and a restart check with `ss -tln`), on DSE 6.8, on 6.9.0 to 6.9.6 (both without the key: a key present is to
be removed, A18 Q18.05) and for a release whose ports are not known. The key is read as DSE reads a boolean (`true`,
`yes`, `on`, any case, quoted or not, not trimmed). The remedy of the blocking finding says to change the line or add it
and how the DSE nodes take it (before the first upgrade, or in the mixed phase after reporting to the upgrade owner);
the upgrade path adds a step "Section 1, internode TLS on DSE 6.9". The texts say where internode TLS is validated
instead of "not validated in the lab in this version", and no longer "change nothing on DSE" (A44 follow-up 3). Reviewed
in six rounds (17, 11 and 9 findings, then 2, 3 and 3 nits), every finding fixed. Tests: `DsePreflightTest` 80,
`ClusterAggregateTest` 11 (26 on the integration branch, with stage 14's tests), `DsePreflightToolTest` 2,
`PaxosRollbackTest` 23, checkstyle clean.

Also pending (2026-10-05, from A41's review, §1–§2; its wording waits for Q42's facts): the tool checks only
`nodesync.enabled` in DSE's `cassandra.yaml` and the live service (`NodeInspector.java:402-408,1159-1162,1280` at
`c0a51a67db`), never the per-table flag that makes DSE's repair skip a table, nor `gc_grace_seconds`. It reads
`system_schema` already: a warning listing, per replicated keyspace, the tables with `nodesync = {'enabled': 'true'}`,
and the smallest `gc_grace_seconds` of the replicated tables with every table under one day (0 included), in the node
report and the aggregate, and `runbook_steps` naming runbook §1 item 6.

*Follow-up delivered* (`2a6516f5b4`, umbrella `51d504d9c7`, 2026-10-04): `--paxos-rollback`, the rollback mode of
runbook section 4 steps 5–6 (open Paxos rounds of the data directories and the `pre-cc5` snapshot, decoded keys,
replication-factor rules, SERIAL and LOCAL_SERIAL cqlsh files). Tests: PaxosRollbackTest 19 at delivery (one on the M5
lab sstables), 20 since `c47d5594b0` (a DSE 6.9.26 `system.paxos` fixture), 22 since `83b117465a`. Run on the lab at
M5b (2026-10-04) with umbrella `c47d5594b0`, before the fix below, and only on the out-of-order path (after the
restore); pending: a lab run with `59cb7a8c3e` (the in-order path, the parent-directory layouts, several data
directories). Fix `83b117465a` (umbrella `59cb7a8c3e`): a `--paxos-dir` with no `system.paxos` sstable is a problem
(exit 1) naming, when it finds one, the directory to pass, and every directory read is listed in the report. Pending
tool text: the problem of an empty quarantined `paxos-<id>` says "this problem, alone in the report, needs no other
action", but with several data directories each empty one passed has its own (runbook section 4 step 5 accepts one per
data directory); it should say "with no problem other than this one for each data directory passed".

### Stage 13 — Docker-based upgrade tests in the private HCD repository (collector, after stage 12)

*Update (2026-10-22, decision 3dd):* out of scope of the first version (the owner's scope of 2026-10-21); the stage
stays where it is, not scheduled.

The project owner's private machine holds Docker images of both HCD (Cassandra) and DSE. Once
stages 0–12 are done, the collector codes container-based upgrade tests **in the private HCD
repository**, not here. Our deliverable for that stage is a specification, not code:
* `plan/docker-upgrade-tests-spec.md`: the scenarios in the exact order of the lab (fresh DSE
  cluster with the data set, rolling upgrade with `DSE_6` under canary traffic, flag drop,
  rollback of one node after one hour mixed), the assertions taken from the lab playbooks
  (`verify.yml` counts, `compatstatus` values, the handshake bytes, the two-schema-version rule
  during the mixed period, the rollback cleanup list), the images and configuration knobs the
  tests must take as parameters (DSE image, HCD image built from the branch, `LAB_*`-like sizes),
  and the expected error texts of stages 1, 2 and 9.
* A Q/A round like Q30: the collector reports the test names and their first green run; we review
  the assertions against the specification.
* Order with decision 3q and stage 14: the specification is written for one data center after the first version
  (stage 12), then gets a two-DC scenario (two data centers of three nodes, `internode_compression: dc`, internode
  TLS, `NetworkTopologyStrategy`, canary at `LOCAL_QUORUM`, `QUORUM` and `EACH_QUORUM`, the rollback with
  `LOCAL_SERIAL` reads) once stage 14's lab gate is green; the collector codes the one-DC tests first.
Gate: the container tests reproduce M4 and M5 on the private machine. This stage starts only when
the owner says the rest is done; nothing in stages 0–12 depends on it.

### Stage 14 — Several data centers and large clusters (collection now; 10 to 14 days after stage 12 + lab rounds)

Owner requirement 2026-10-05. Almost every production DSE cluster has several data centers, and the target clusters
have tens to hundreds of nodes. The first version (decision 3q) covers one data center with three racks, one node
each, and is not for production; this stage lifts the data-center limit and validates the procedure at scale. The
owner wants it worked on with the collector in parallel: the collection starts now (Q43, READY 2026-10-06 and sent
now that Q42 is wrapped up, owner decision 2026-10-05; it needs no lab), while stages 11 and 12 finish;
the code, tools, runbook and lab work follow stage 12. DSE 6.9 is the target (decision 3k): several data centers on
DSE 6.8 are out of scope as a gate; our 6.8.65 lab hosts a second data center only where it can, for development runs.

Content:
* **Collection (starts now, a Q/A round like Q30): Q43** (`collect/round2/Q43-multi-dc-collection.md`, READY
  2026-10-06, with a section Q43.00 for the A42 host log), source questions on DSE 6.9 (6.8 where it differs):
  forwarding between DSE's dialect and the pre-4.0 dialect; batchlog endpoints and the choice of the counter leader;
  `internode_compression: dc`; internode TLS per data center; seeds and the shadow round across data centers; the Ec2
  naming scheme and `prefer_local` reconnection; `LOCAL_SERIAL` in DSE's Paxos; DSE 6.9's schema pull scheduling; the
  dynamic snitch's severity and DSE's `system.peers` rows; hints held for upgraded nodes; `EACH_QUORUM` and
  materialized-view pairing; read repair across data centers. Its lab part (the two-DC lab below) comes after
  stage 12. Replica placement with several racks is asked in Q42 (stages 11 and 12).
  *Status (2026-10-06):* Q43 answered (`collect/answers/A43-multi-dc-collection.md`) and reviewed in
  `collect/REVIEW-ROUND3.md`, A43: most answers agree with the Apache 3.11/4.0 lineage; DSE has no `ec2_naming_scheme`
  (always the legacy names) and does not compress inside a data center with `dc`; per the Apache 3.11 lineage its
  Paxos commits reach every data center (to confirm, Q45.7). To confirm in a later round (Q45 proposed in the review):
  the port DSE 6.9.7+ uses for TLS to an upgraded node (`ssl_storage_port`, whatever its own legacy setting: a possible
  code change, one data center too), the persistent hint window, the cause of the schema-pull rate, `preferred_ip`,
  and every 6.8.65 statement. *Q45* (`collect/round2/Q45-a43-follow-ups.md`, READY 2026-10-06): those questions as
  simple checklists, with the fixes of A43 (Q45.0, in an A43-v2 file) and the 6.8.65 source (Q45.1); no lab.
  *Status (2026-10-07):* A45 and A43-v2 reviewed (`collect/REVIEW-ROUND3.md`, A45): DSE 6.9.7+ dials an upgraded
  node's TLS on `ssl_storage_port` whatever its own setting (confirmed; code: also bind the TLS-only socket on
  `ssl_storage_port` in `DSE_6` mode, A45 follow-up 7); the persistent hint window holds; the `LOCAL_SERIAL` commit
  reaches every data center and read repair also writes to replicas it did not read from (in-JVM, follow-up 8); A14's
  private-address claim was wrong; the schema-pull rate stays unexplained (Q46.3, then the lab); the 6.8.65 source
  found and read (UNVERIFIED here). Q46 proposed: four short questions.
  *Status (2026-10-07):* A46 and A45-v2 reviewed (`collect/REVIEW-ROUND3.md`, A46): A45's code fragments rewritten in
  words; 6.8.65 has the persistent hint window (true, three hours) and no `enable_legacy_ssl_storage_port`, checked on
  the 6.8.65 binary; the TLS setting first appears in 6.9.7, so 6.9.0–6.9.6 follow 6.8's rule; DSE logs each schema
  pull request with its reason at DEBUG, on by default, and the pull rate is probably explained by stage 8's gossip fix.
  Q47 proposed: one paste (the releases with the persistent hint window).
  *Status (2026-10-07):* A47 reviewed (`collect/REVIEW-ROUND3.md`, A47): the persistent hint window is in DSE
  6.8.65–6.8.66 and 6.9.23–6.9.26 only; `enable_legacy_ssl_storage_port` in 6.9.7+ only, in no 6.8 release.
* **Code audit** of the paths of `DSE_6` that depend on data centers, with an in-JVM test on a two-DC mixed cluster
  wherever HCD 1.2 can stand in for DSE (as in stage 5), otherwise a lab check (see Tests). `MixedModeForwardingTest`
  (stage 7; two data centers of two nodes, one of each version in each, writes at ALL through every node) already
  covers `FWD_TO`/`FWD_FRM` both ways between HCD 1.2 and upgraded nodes. The audit covers:
  * the forwarding matrix: coordinator {DSE, upgraded} × forwarder {DSE, upgraded} × targets of both kinds in the
    remote data center; a DSE forwarder speaks its own dialect to DSE targets and converts its forwarding flags to the
    `FWD_TO`/`FWD_FRM` params towards upgraded ones (A03 Q03.04, collector's reading, to confirm in Q43.01). There is
    no forwarding fixture in `test/data/dse-compat`: a two-DC packet capture of the `FWD_TO` and `FWD_FRM` params DSE
    writes, and a golden-bytes unit test of `ForwardingInfo`'s pre-4.0 layout (`ForwardingInfo.java:64-130`) from it;
  * counter writes: the coordinator forwards to a leader replica of its local data center (`StorageProxy.java:2092`,
    `findSuitableReplica`), which writes to the other replicas; DSE forwarding a counter write to an upgraded leader
    and back (A07 Q07.08, `A07-streaming-repair-nodesync.md:183`, MEDIUM confidence, not verified);
  * materialized views whose paired view replica is not local; `EACH_QUORUM` reads and writes; `QUORUM` spanning
    data centers; hints DSE holds for upgraded nodes in any data center; read repair across data centers;
  * batchlog endpoints in the local data center (`ReplicaPlans.java:240-256`) when they are DSE nodes or upgraded
    nodes; Paxos at `LOCAL_SERIAL` and `SERIAL` across data centers (in one data center both are the same quorum:
    `PaxosRollback.java:229`, `:1089-1092`);
  * the snitch and the data center and rack imported from DSE's nodes files (stage 3); the dynamic snitch of upgraded
    nodes fed by the severity DSE peers gossip (`SEVERITY`, `DynamicEndpointSnitch.java:240`); the `data_center` and
    `rack` of upgraded nodes in DSE's `system.peers` and of DSE nodes in the upgraded nodes' `system.peers`, which the
    drivers' data-center-aware load balancing reads;
  * the stage 9 startup check of DSE's access controls, which reads at `auth_read_consistency_level` (default
    `LOCAL_QUORUM`, `Dse6AccessControlCheck.java:256`), in each data center; `system_auth` on `SimpleStrategy` in a
    multi-DC cluster (its replicas need not be in the local data center, so `LOCAL_QUORUM` can be unavailable); the
    `dse_restrictions_local_check_only` fallback (runbook §3, "Starting an upgraded node while other replicas are
    down");
  * `internode_compression: dc`, set by the `cassandra.yaml` this software ships (`conf/cassandra.yaml:1747`; code
    default `none`, `Config.java:451`) and, per A01 (`A01-build-and-versions.md:245`), DSE's default (code or shipped
    file: Q43.03.3): this software compresses across data centers, not inside one. Only one data center has been
    validated, with `dc` (this software compresses nothing there) and `all` (the lab's default is `dc`; M1 and the
    collector's rounds run `LAB_INTERNODE_COMPRESSION=all`). The collector's answers contradict each other on DSE's
    same-DC rule (`A12-handshake-exact-bytes.md:148` and `A12-v2-rewrite-unreviewed.md:171`: no compression inside a
    data center; `A12-v3-rewrite-unreviewed.md:199`: DSE compresses inside one too); Q43.03 resolves the
    contradiction. Several data centers with `dc` are validated nowhere yet (risk R12, LZ4 framing,
    `plan/implementation-plan.md:379`): the in-JVM tests, the lab and its captures run `dc` across data centers; the
    two-DC lab round also carries a DSE-to-DSE capture with `dc` in one data center (the A31 method,
    `collect/REVIEW-ROUND3.md:466-470`), which shows whether DSE compresses inside a data center;
  * internode TLS per data center: `internode_encryption: dc`, `rack` and `all`; the encryption requirement of a
    pre-4.0 first message, evaluated by IP address with the default storage port
    (`InboundConnectionInitiator.java:510-519`); outbound TLS on DSE's legacy `ssl_storage_port` with
    `legacy_ssl_storage_port_enabled` (`OutboundConnectionSettings.java:452-459`, `withLegacyPortIfNecessary`); the
    labs run `internode_encryption: none`, so TLS is validated nowhere yet (runbook §0); TLS is on in the two-DC lab;
    *update (2026-10-07, A45):* also the inbound side, DSE 6.9.7+ dialling an upgraded node's `ssl_storage_port`:
    the code change binding the TLS-only socket on `ssl_storage_port` in `DSE_6` mode, with unit tests of the
    bindings (`collect/REVIEW-ROUND3.md`, A45 §1 and follow-up 7); *done in stage 12b (2026-10-07, decision 3u),
    with the outbound port chosen by DSE release; stage 14 keeps the lab with `dc` and `rack` across data centers*;
  * cloud snitches: `Ec2Snitch` and `Ec2MultiRegionSnitch` name data centers with `ec2_naming_scheme`, `standard` by
    default here (`Ec2Snitch.java:111`); if DSE uses the legacy names, an upgraded node gets another data center name
    and refuses to start (Q43.06; the preflight warning is a stage 12b follow-up, it affects the first version too).
    *Update (2026-10-06, A43):* DSE always uses the legacy names. *`EC2_NAMING` and a startup WARN delivered in stage
    12b, 2026-10-07.*
    `Ec2MultiRegionSnitch`, and `GossipingPropertyFileSnitch` (whatever `prefer_local` is), gossip the private address
    (`INTERNAL_ADDRESS_AND_PORT` and `INTERNAL_IP`, `Ec2MultiRegionSnitch.java:89-90`,
    `GossipingPropertyFileSnitch.java:140-143`; a DSE node receives `INTERNAL_IP` at 7 and the port as `STORAGE_PORT`
    at 17, `DseGossipStates.java:479-483`); `Ec2MultiRegionSnitch` always (`Ec2MultiRegionSnitch.java:91`), and
    `GossipingPropertyFileSnitch` with `prefer_local=true`, reconnect to a peer's private address and store it as
    `preferred_ip`, across the dialects in both directions. DSE has no `INTERNAL_ADDRESS_AND_PORT`: it gossips
    `INTERNAL_IP` (7) and `STORAGE_PORT` (17), from which this software builds `INTERNAL_ADDRESS_AND_PORT`
    (`DseGossipStates.java:61-63`, `:578-635`). `ReconnectableSnitchHelper` reconnects on join only from
    `INTERNAL_ADDRESS_AND_PORT` (`onJoin` reads it twice and never reads `INTERNAL_IP`, an upstream slip, lines
    92-96), on a change from either (`INTERNAL_IP` only without the other, lines 110-119), and when a peer comes alive
    only if `INTERNAL_IP` is set (lines 125-128): a DSE peer is reconnected on join when its first state carries both
    `INTERNAL_IP` and `STORAGE_PORT`, otherwise on the change that completes `INTERNAL_ADDRESS_AND_PORT`
    (`DseGossipStates.java:578-635`), never from `INTERNAL_IP` alone (Q43.06.5); whether DSE dials an upgraded node's
    private address whenever it gossips one (A14 Q14.07), which matters in a multi-region cluster, is Q43.06.5 too;
    *update (2026-10-07, A45 Q45.4):* closed: DSE dials the stored `preferred_ip`, which only its reconnection
    helper writes (same data center, `prefer_local` or `Ec2MultiRegionSnitch`); A14 was wrong;
  * seeds per data center: the order of the seeds in the upgrade; a DSE node restarted or rolled back while every seed
    of its data center runs HCD 2.0 (the shadow round; Q42 restarts a DSE node in the one-DC case);
  * racks across data centers: the Q42 placement check (`nodetool getendpoints` through a DSE and an upgraded node) on
    a `NetworkTopologyStrategy` keyspace with replicas in both data centers and three racks in each.
* **Scale**: what grows with the number of nodes in the mixed phase, measured or bounded: DSE 6.9's schema pulls (one
  per gossip event per peer with another schema version: DSE nodes × upgraded nodes, runbook §3 "Expected load"; A35;
  A41 disagrees on de-duplication, Q43.08; *update (2026-10-07, A45):* that cause is unsupported, the three events
  that queue a pull are confirmed and the rate is unexplained: Q46.3, then counted per reason in the lab; *update
  (2026-10-07, A46):* probably our own full-state gossip answers, fixed in stage 8 `8b35773dbc`, counted per reason in
  Q44 and in the two-DC lab (A46 §3); the hints
  DSE holds per upgraded node are bounded by about three hours of its hints for it, the persistent window; *update
  (2026-10-07, A47):* only in DSE 6.8.65+ and 6.9.23+, with earlier releases they are not bounded; *those are out of
  scope, decision 3w*); gossip and
  handshakes with hundreds of peers; the time per node versus the `gc_grace_seconds` deadline (runbook §1 item 6: N
  nodes × minutes per node, plus the repairs); the hints DSE holds for upgraded nodes (it sends hints only to peers
  with its schema version): disk space, DSE's hints size limits, the hint window and TTL against `gc_grace_seconds`,
  worst when a whole data center is upgraded first (every DSE node of the others then keeps every hint it writes for
  that data center until it is upgraded itself); a data center outage during the mixed phase; the gate steps at scale
  (table counts at `ALL` fail while a data center is down, runbook §3b step 7; P7 prints one line per DSE node,
  hundreds on a large cluster); the preflight aggregate over hundreds of reports.
* **Runbook**: the order (one data center at a time, rack by rack, or one node per data center in turn) and how many
  nodes may be upgraded at once; gates per data center; applications at `LOCAL_QUORUM`/`LOCAL_SERIAL`; repairs per
  data center (`-pr` on every node or `-dc`); the rollback in a multi-DC cluster (§4 steps 5–6 at `LOCAL_SERIAL`,
  which neither lab has run); the flag drop and its repair at scale; P2's schema versions per data center; seeds per
  data center; the TLS, compression and snitch settings to carry; every passage marked "several data centers: not
  validated, stage 14" validated or changed.
* **Tools**: `dsepreflight --aggregate` grouped by data center; `--paxos-rollback` at `LOCAL_SERIAL` on a real two-DC
  layout; lab playbooks for two data centers (inventory, `cassandra-rackdc.properties` per data center,
  `NetworkTopologyStrategy` data set, canary at `LOCAL_QUORUM` in each data center and at `QUORUM` and `EACH_QUORUM`,
  `upgrade-cluster.yml` ordering per data center, TLS and `internode_compression: dc`).
* **Lab**: the collector's machine with two data centers of three DSE 6.9.26 nodes (three racks each) and the tools
  box: seven VMs where A30-v2 ran three nodes at 4 GB each, so the lab questionnaire first checks the machine's memory
  and CPUs (memory per VM as it allows); with internode TLS and `internode_compression: dc`; milestones M1–M5 per data
  center and across them (M1 with the cross-DC handshake and gossip, compressed and encrypted), the rollback with the
  `LOCAL_SERIAL` path; captures of the cross-DC handshake and of DSE's `FWD_TO`/`FWD_FRM`; the canary at `QUORUM`,
  `LOCAL_QUORUM` and `EACH_QUORUM`, counters and LWTs at `LOCAL_SERIAL` and `SERIAL` included.

Tests:
* In-JVM, two data centers (HCD 1.2 for DSE): the forwarding matrix (extends `MixedModeForwardingTest`), counter
  writes at `QUORUM` and `LOCAL_QUORUM` with the leader of either version, materialized views with a remote paired
  replica, `EACH_QUORUM` reads and writes, hints for a remote data center, read repair across data centers, batchlog
  endpoints, Paxos at `SERIAL` and `LOCAL_SERIAL`, `internode_compression: dc`, `internode_encryption: dc`, the stage
  9 check with `system_auth` on `SimpleStrategy` and on `NetworkTopologyStrategy`, the data center and rack imported
  from DSE's nodes files with two data centers, `prefer_local` reconnection (`GossipingPropertyFileSnitch`), replica
  placement across data centers and racks.
* Lab only (HCD 1.2 is not a stand-in for DSE's gossip, stage 8): seeds and the shadow round, `SEVERITY` and the
  dynamic snitch, DSE's `system.peers` rows for upgraded nodes, DSE's schema pulls, `Ec2MultiRegionSnitch` (cloud
  only, if the collector can run it).
* Unit: golden bytes of DSE's `FWD_TO`/`FWD_FRM` from the two-DC capture; the preflight's Ec2 naming warning (stage
  12b) and the aggregate grouped by data center; `PaxosRollbackTest` on a two-DC layout.
* Lab: the two-DC 6.9.26 milestones above (collector).

Duration: Q43 is one collector round now (a second if the review needs it); after stage 12, 10 to 14 engineer-days for
the audit, its tests, the tools and the runbook, plus the two-DC lab rounds with the collector.
Gate: the in-JVM two-DC tests green; M1–M5 green on the collector's two-DC 6.9.26 lab (M1 with the cross-DC handshake
and gossip under `internode_compression: dc` and TLS) with zero failed canary requests; the runbook's multi-DC
sections reviewed by the owner. DSE 6.8 with several data centers is not part of the gate (decision 3k).
*Update (2026-10-08, decisions 3ag to 3ak):* the gate is the story end to end at small scale, on the collector's two-DC
DSE 6.9.26 lab (two data centers of three nodes, in each a rack of two and a rack of one, small VMs): M1–M5 per data
center and across them as above, the whole upgrade one data center at a time, a rollback (with the `LOCAL_SERIAL` path)
and the flag drop with its repair, with zero failed canary requests and no wrong read (only the node being switched may
be unavailable); `internode_compression: dc` and internode TLS (`dc`, then `rack`; on DSE 6.9.26 with DSE's
`enable_legacy_ssl_storage_port: true`, decision 3ad, and once without it only to rehearse T0 to T3 as the recovery)
across data centers in the lab, since they are lab only (decision 3ah), with the capture of the cross-DC handshake and
of DSE's `FWD_TO`/`FWD_FRM` that the golden-bytes test needs; the in-JVM two-DC tests green without items 8 and 9 of the
audit (compression and TLS by data center); the multi-DC runbook sections reviewed by the owner. Scale testing (hundreds
of nodes) is deferred until cloud VMs are available (decision 3ak). The first round of the collector (Q49, READY
2026-10-08) runs the upgrade path without TLS; TLS by data center and the captures follow in a later round.
*Update (2026-10-22, decision 3dd):* scale is out of scope of the first version (the owner's scope of 2026-10-21); the
scale part stays where it is, not scheduled.

*Status (2026-10-08), code round 1* (PR #43, branch `dse-to-cc5-s14-multidc`, `9527f65cd4`..`c6d0c48cf1`, merged into
`dse-to-cc5-integration` as `8d27131132`; the audit is `plan/stage14-multidc-audit.md`): the code audit of the
data-center-dependent paths of `DSE_6` is written, nineteen areas with a risk and a verdict each. One bug found and
fixed: an upgraded node forwarding a DSE coordinator's write into its data center (`FWD_TO`) sent every target the
forwarder's message id instead of the id DSE lists for each target, so the targets never answered under the ids DSE
registered for them, however DSE keys its callbacks, and the writes coordinated by DSE that need more than one
acknowledgement from a data center an upgraded node forwards into (`ALL`, `EACH_QUORUM`, some `QUORUM` layouts, counters
with a DSE leader at those levels) would time out; one data center has no forwarding, so the first version is not
affected. In-JVM tests on a two-DC mixed cluster (six nodes, HCD 1.2 for DSE, one data center partly and the other
mostly upgraded), all green: the regression test of the fix; Paxos at `LOCAL_SERIAL` and `SERIAL` with the commit
reaching the other data center and a hinted commit for a dead replica of each version; read repair's additional writes
to uncontacted replicas of the other data center; `EACH_QUORUM` writes and reads; batchlog endpoints and the counter
leader of either version; materialized views. No check of the preflight aggregate assumes one data center; it now lists
the nodes by data center, with each node's rack, and warns `TOPOLOGY_MISMATCH` when the reports record a node with more
than one data center or rack (runbook appendix A.11 gets a dated note); a unit test runs it over three hundred reports.
Of the stage's test list (the audit's section 4 has the table): left for the next code round, the stage 9 check with
`system_auth` on `SimpleStrategy` and `NetworkTopologyStrategy`, replica placement across data centers and racks through
both versions (a layout with a rack of two nodes in each data center), and the text of the preflight's `INTERNODE_TLS`
warning (A44 follow-up 3, not data-center work, outside this round's scope); after the two-DC lab provides a fixture,
the import of DSE's nodes files with two data centers; blocked in-JVM, `internode_compression: dc` and
`internode_encryption: dc`: HCD 1.2 forced to version 11 fails an inbound pre-4.0 connection requesting 11 (an assertion
expecting 10, `InboundConnectionInitiator.java:352-353` of `origin/hcd-1.2.3`; with assertions off it would answer 10,
not 11), so real connections with HCD 1.2 in the cluster do not form
(`Dse6GossipTest.hcd12PeerAtTheDialectJoinsDse6Nodes` is `@Ignore`d for it), and the gate's "in-JVM two-DC tests green"
for these two items needs an owner decision (an HCD 1.2 stand-in that accepts 11, or lab only); lab: `prefer_local`
reconnection (it needs gossip and distinct private and public addresses: the in-JVM tests run without gossip, the
harness gives each node one address, and real connections to HCD 1.2 do not form), DSE's own forwarder code and DSE's
deletions of old view entries in every data center (HCD 1.2 has no such code), and the golden bytes of DSE's
`FWD_TO`/`FWD_FRM` (they need the two-DC capture); with the lab round, the lab playbooks for two data centers; lab only
as planned: seeds and the shadow round, `SEVERITY`, DSE's `system.peers` rows, schema pulls, `Ec2MultiRegionSnitch`;
scale (gossip with hundreds of peers, the aggregate's time over real reports): a synthetic benchmark or a production dry
run. The audit's section 6 drafts the two-DC lab for the owner: two racks per data center, one of two nodes, in place of
the three racks of one node planned above; seven VMs of today's size do not fit the collector's host (smaller or
mid-size VMs, fewer nodes per data center, a second host, cloud VMs, or development runs on our 6.8.65 lab). After the
fix, the pre-4.0 serializer this stage's text cites as `ForwardingInfo.java:64-130` (javadoc from `:64`, code `:69-130`)
is at `:79-145` (javadoc from `:79`, code `:84-145`). The runbook keeps its one-data-center limitation; the audit's
section 5 lists the multi-DC revision. Owner decisions pending: the lab host and topology, the in-JVM gate item for
compression and TLS, `NetworkTopologyStrategy` for `system_auth`, the upgrade order across data centers and the nodes at
once, how to measure at scale.
*Status (A48, 2026-10-08):* of this stage's TLS lab items (A44 follow-up 8), A48 ran internode TLS with two upgraded
nodes (`rack`, one data center) and a rollback while another node stayed upgraded, and a rollback with DSE's legacy TLS
port (stage 11, status A48); TLS through the flag drop, with more than two upgraded nodes and between data centers
remain for the two-DC lab.

*Status (2026-10-08), owner decisions 3ag to 3ak* (answering the audit's section 7): the two-DC lab runs on small VMs (a
functional test, not a load test), with the audit's topology (two data centers of three nodes, in each a rack of two and
a rack of one) in place of the three racks of one node planned above; compression and TLS by data center are lab only;
`system_auth` (with `system_distributed` and `system_traces`) on `NetworkTopologyStrategy` with replicas in every data
center is required for a multi-DC cluster; the upgrade goes one data center at a time, one node at a time (the nodes at
once were not answered), seeds last in each data center; scale testing waits for cloud VMs. The gate is updated above.
Next: the lab support for two data centers (lab branch `two-dc`) with a development run on our DSE 6.8.65 lab, then the
collector's round on DSE 6.9.26 (Q49); the runbook's one-data-center limitation stays until that round. *Update
(2026-10-08):* the lab support is on the lab's master (`264ac25`, from branch `two-dc`; the submodule pointer is not
moved yet), and the 6.8.65 development run with the stage 14 build passed end to end without TLS (preflight aggregate,
`dc2` then `dc1`, the forwarding check through DSE coordinators into an upgraded data center, a `dc2` rollback while
`dc1` was DSE with the runbook's T0, T1 and T3, the flag drop and F3; no failed request, no wrong read); `HISTORY.md`
has the details, and the one observation, the ERROR lines DSE logs when the upgraded nodes first dial a rolled-back node
with the 4.0 handshake. The collector's round Q49 is written (READY, below).
*Q49 (READY 2026-10-08, `collect/round2/Q49-two-dc-6926.md`; collector, DSE 6.9.26, lab `264ac25` checked out by
hand, a new build of `dse-to-cc5-integration` with the stage 14 merge; it runs after Q50):* the gate's upgrade path
without TLS on two data centers of three nodes: the preflight aggregate, the canary at `LOCAL_QUORUM` per data center
with `LOCAL_SERIAL`, `dc2` then `dc1` with the seeds last, the forwarding check with `dc2` upgraded and again with `dc1`
partly upgraded, a `dc2` rollback with T0, T1 and T3 while `dc1` is DSE, the flag drop and F3; the VMs checked for
kernel OOM kills at every section (DSE 6.9.26 has not run on 2048 MB VMs before). Left for the next two-DC round,
with TLS by data center and the captures (Q49 repeats the 6.8.65 development run and keeps the first round short): the
rollback's `LOCAL_SERIAL` path (`dsepreflight --paxos-rollback`, runbook §4 steps 5 and 6), M2 and M3 per data center
and across them, the canary at `QUORUM` and `EACH_QUORUM`, placement through both versions (`getendpoints`), the seeds
test, DSE's `system.peers` rows on both sides, no `SEVERITY` in `gossipinfo`, the schema-pull counts, the
`prefer_local` reconnection, the held hints per node (the audit's test 7: size of the hints directories, time per
node), and DSE's nodes files with two data centers as the fixture of the next code round.
*Update (2026-10-08, decisions 3ag, 3ai and 3al):* the ERROR lines of the 6.8.65 development run's observation accepted
as expected, one per upgraded peer on the rolled-back node (decision 3al; runbook §4 lists them; Q49 still asks to
report them, written before the decision); the lab's heap reserve (decision 3ag) and the reading of `system_auth` on
`NetworkTopologyStrategy` (decision 3ai) confirmed by the owner ("ok").
*Update (2026-10-09, owner):* Q49 now takes the cheap read-only captures: every column of DSE's `system.peers` and
`system.local` and DSE's nodes files before the upgrade (those files, with two data centers, are the fixture of the next
code round), the same on an upgraded `dc2` node and a DSE `dc1` node in the mixed phase, node 4's `gossipinfo` before
and after its switch (no `SEVERITY` expected), and `nodetool getendpoints` and `nodetool ring` through both versions (a
mismatch is flagged, the run goes on). This supersedes, in the Q49 paragraph above, the next round's placement through
both versions, `system.peers` rows on both sides, `SEVERITY` and nodes files; the placement check on dedicated
keyspaces of replication factor 1 and 2 stays for the next round (the data set puts every key on every node, so
`getendpoints` shows only the same nodes and data centers). The rollback's handshake ERROR lines are expected in Q49
too (decision 3al: at most one per upgraded peer, on the rolled-back node only; "Q49 still asks to report them" above
no longer holds).
*Status (A49, 2026-10-09):* the collector's two-DC round on DSE 6.9.26 (Q49; build `48749214c4`, lab `264ac25`),
reviewed in `collect/REVIEW-ROUND3.md`, A49: every section as expected. Preflight aggregate `READY` by data center and
rack; `dc2` then `dc1`, the seed last in each; the forwarding check 25/25 with `dc2` all upgraded and again with `dc1`
partly upgraded (the forwarding fix works on DSE 6.9.26); a `dc2` rollback with T0, T1 and T3 while `dc1` ran DSE, two
handshake ERRORs for two upgraded peers (decision 3al); the flag drop, F3 data center by data center, F4; the canary
56353 writes and reads and 13989 conditional updates at `LOCAL_SERIAL`, no failure, no wrong read; no OOM kill on the
2048 MB VMs. The read-only captures show no mismatch between the versions (tokens, host ids, data centers and racks
agree in `system.peers`, `system.peers_v2`, the nodes files and the ring; `dse_version` 6.8.1 for upgraded nodes by
design; no `SEVERITY`: audit item 13 and the `system.peers` check of item 12 closed). DSE's nodes files with two data
centers, the fixture of the next code round, are in
`collect/answers/captures/q49-6926/1-fresh/07-nodes-{local,peers}-n1..6.msgpack` (all on DSE) and
`2-dc2/06-nodes-{local,peers}-n{1,4}.msgpack` (mixed phase). With our 6.8.65 run, this shows the story end to end
without TLS; **the gate is not met**: open are internode TLS between data centers (`dc`, then `rack`, DSE's legacy port,
a rollback), the rollback's `LOCAL_SERIAL` path (runbook §4 steps 5 and 6), M2 and M3 across data centers, the canary at
`QUORUM` and `EACH_QUORUM`, the captures of the cross-DC handshake and of `FWD_TO`/`FWD_FRM`, three in-JVM items (the
stage 9 check on `SimpleStrategy` and `NetworkTopologyStrategy`, placement across data centers and racks, the import of
two-DC nodes files) and the owner's review of the runbook. Of these, the review counts as blocking for lifting the
runbook's one-data-center limitation the rollback's `LOCAL_SERIAL` path (B1) and, for clusters with internode TLS,
internode TLS between data centers (B2); the others go to its "not validated" list. The multi-DC revision of the runbook
is written out in the audit's section 8, not applied. Owner decisions pending (A49 follow-ups 1 to 4): lift the
limitation now for clusters without internode TLS, or after the next two-DC round has run B1 and B2 (our
recommendation); that round's scope; the in-JVM `prefer_local` item, lab only or in the gate; and, for the TLS round,
which DSE nodes T2 restarts across data centers with `internode_encryption: dc`.
*Update (2026-10-09, decisions 3ap to 3as):* the runbook's one-data-center limitation stays until the next two-DC round
(B1 and B2) is reviewed; the audit's section 8 is then applied in its variant (b) (3ap). The gate's in-JVM item no
longer includes the `prefer_local` reconnection, lab only and "not validated" (3aq). The two rules for several data
centers (a data center with a rolled-back node finished first; no upgrade step while a data center is down) are decided
(3ar). The next round's scope (3as): B1 and B2, `dc` then `all`, with the canary at `QUORUM` and `EACH_QUORUM` and two
captures (the rolled-back node's handshakes at its DSE start; DSE's forwarder inside `dc2`); M2 and M3 across data
centers, the placement check on replication factors 1 and 2, the seeds test, `rack` across data centers and the golden
bytes of `FWD_TO` wait for a later round. Open: which DSE nodes T2 restarts with `dc` (A49 follow-up 4); the round
records the facts. *Update (decision 3at, the same day):* T2 with `dc` restarts only the DSE nodes that show the
rolled-back node `DN`; the round checks it. Questions for the owner from this round's preparation: whether 3at's
narrowing applies to T2 in one data center too; whether the restart gate (3an) should also wait for the restarted DSE
node's client port; whether the multi-DC revision (3ap) may be applied without `rack` and without the flag drop under
internode TLS (decision 3as).
*Q51 (READY 2026-10-09, `collect/round2/Q51-two-dc-tls-paxos-6926.md`; collector, DSE 6.9.26, Q49's build `48749214c4`
(no code change since), lab `0deb724` checked out by hand):* B1 and B2 on two data centers, `internode_encryption: dc`
with DSE's legacy port on: the canary at `LOCAL_QUORUM`, `QUORUM` and `EACH_QUORUM`; open Paxos rounds made as at M5 in
`paxos_local` (`LOCAL_SERIAL`) and `paxos_serial` (`SERIAL`); `dse-node-5` and `dse-node-6` upgraded; the TLS evidence
and the forwarding check with a capture inside `dc2` (DSE's forwarder towards upgraded nodes); the rollback of
`dse-node-5` with steps 5 and 6 before the restore (the reads through `dse-node-4`, DSE in `dc2`) and a capture of its
handshakes; the values per data center after it; then T2 with `dc` (decision 3at): DSE's legacy port off, a second
rollback of `dse-node-5`, and only the DSE nodes that show it `DN` restarted; `dc2` finished; then, if the collector's
time allows, the same with `all` (without T2 and the captures). Our development run on DSE 6.8.65 (2026-10-09,
`HISTORY.md`) ran the same steps except the legacy port, which DSE 6.8 does not have.
*Status (A51, 2026-10-09):* the collector's round Q51 on DSE 6.9.26 (build `48749214c4`, lab `0deb724`), reviewed
in `collect/REVIEW-ROUND3.md`, A51. The `dc` cluster ran sections 0 to 5; section 6 (`all`) was not run (less than 3
hours left, as Q51 allows). **B1 met:** the first rollback of `dse-node-5` ran runbook §4 steps 5 and 6 as written on
the designed open rounds (`READS_LISTED`, 62 partitions; every `SERIAL` and `LOCAL_SERIAL` read through `dse-node-4`,
DSE in `dc2`), and 47 of 47 checks passed after it; the designed cases ran once. The second rollback ran the steps on
the canaries' 90 open rounds, and the later checks re-read the values. **B2 met for `dc`:** TLS between the data
centers through `dc2`'s upgrade with DSE's legacy port on, a rollback with it and one without it (T0 to T3, T2
included); `dc2` was then finished with the port still off, not the required setting. The forwarding check passed 25/25
twice, and a capture shows DSE's own forwarder sending forwarded writes to upgraded nodes of its data center. The
rolled-back node's one handshake ERROR is, by elimination, the upgraded `dse-node-6`'s 4.0 dial (decision 3al). The
canaries made 79737, 42482 and 42412 writes and reads at `LOCAL_QUORUM`, `QUORUM` and `EACH_QUORUM`, with 19836, 10572
and 10552 conditional updates, with no failure and no wrong read. **T2 with `dc` (decision 3at):** at the check, about
30 s after DSE's start, every node showed the rolled-back node `DN`, the DSE node of its own data center and the
upgraded node included, which does not match 3at's expectation. Whether the theory is wrong or the check fell inside
DSE's gossip-settle window is open. One restart (`dse-node-1`, first by the inventory's order) was made; the three
other DSE nodes showed the node `UN` at their turn and were not restarted, and the upgraded node recovered without a
restart. 3at's rule (each node re-checked at its turn) kept the restarts to one of four; whether that one was needed is
not settled (no log capture in that section; follow-up Q52, from the `dc` cluster if it is still up). **Gate:**
decision 3ap's condition (B1 and B2 run and reviewed) is met for `dc`. Lifting the one-data-center limitation (audit
section 8, variant (b), updated with A51's T2 finding and the not-validated list) waits for the owner. The gate as a
whole stays not met: M2 and M3 beyond the canaries, `rack`, the golden bytes of `FWD_TO`, three in-JVM items and the
owner's review. Not validated, for the revision: `all` across data centers on DSE 6.9 (our 6.8.65 run only), `rack`
across data centers, the last node of a data center upgraded with the legacy port on under TLS, the second data center's
upgrade and the flag drop with internode TLS, decision 3ao's restart with several data centers, and the rest of A51
§5's list. The three questions above (the revision with `rack` and the flag drop under TLS not validated, now with
`all` on DSE 6.9 too; the client port in the restart gate; 3at's narrowing in one data center) are still open. The
coordinator recommended "yes" on each; the owner has not answered. One more question from A51, our proposal: T2's
first restart, with several data centers, a DSE node of another data center (audit section 8.6). `RUNBOOK.md`
unchanged.
*Update (2026-10-10, decisions 3au to 3ay; the runbook revision applied):* the owner answered "yes" to the four
questions and to Q52. `RUNBOOK.md` 1.1 covers one or more data centers: the audit's section 8 (variant (b), with A51's
results) applied in one step, with the header's "Not validated" list item by item (3au); the restart gate waits for the
restarted DSE node's client port (3av); T2 restarts only the DSE nodes that still show the rolled-back node `DN` at
their turn, in every topology (3aw), with several data centers a DSE node of another data center first (3ax); Q52, the
logs of A51's T2, is a separate short round (3ay). Of the gate, still open: M2 and M3 across data centers beyond the
canaries (reads beyond single rows and paging at `QUORUM` and `EACH_QUORUM`, logged batches, views), internode TLS
`rack` (and `all` on DSE 6.9) across data centers, the second data center's upgrade and the flag drop under internode
TLS, the golden bytes of DSE's `FWD_TO` (a round without TLS, decision 3as), three in-JVM items (the stage 9 check on
`SimpleStrategy` and `NetworkTopologyStrategy`, placement across data centers and racks, the import of A49's two-DC nodes
files), and the owner's review of the multi-DC sections of runbook 1.1. Not validated in 1.1 besides those: placement on
replication factors 1 and 2, the seeds test, the held hints per node at scale, `Ec2MultiRegionSnitch`, `prefer_local`
(lab only, not yet run), scale (decision 3ak), T2 beyond A51's one run and in one data center, decision 3ao's restart
with several data centers, and section 1 item 7 on a cluster with data (the runbook's header has the full list).
*Update (2026-10-12, A52 and decisions 3az to 3bb; runbook 1.2):* A52's logs settled A51's T2: the other nodes' `DN` at
the check was DSE's start (until the rolled-back node's own `NORMAL`), and the one DSE node restarted was stuck on its
`ssl_storage_port` (inferred race). *A53 (2026-10-12):* DSE's source explains the port choice; the rolled-back node's
echo reset most likely frees such a node about two minutes after it hears of it (inferred), and T2 now waits for it
(3bc). `RUNBOOK.md` 1.2 writes T2 and the restart gate for an operator of a large cluster: T2's list from the
rolled-back node's own view after its `NORMAL` line (3ba), the gate of two views with the clients' errors (3bb), no
timed wait (3az); the lab stays stricter (its T2 change is pending in the lab's playbooks). Of the gate, the owner's
review now covers the multi-DC sections of runbook 1.1 and 1.2's T2 and gate; T2 as written in 1.2 has not run.
*Update (2026-10-13, A54 section 1a; decision 3be):* after a stall of the lab, an HCD 2.0 node kept another HCD 2.0 node
`DN` with current gossip for about four hours (05:40 to 09:49 UTC), until it was restarted: the peer's answer to its
echo request was most likely dropped as expired (A54's reading), and stage 8's retry covered only DSE nodes. In `DSE_6`
mode an unanswered or failed echo request is now sent again to every peer, with the failure-callback flag as HCD 1.2
sets it (`0dbce127ec9` on the stage 14 branch, umbrella `f80707d24de`; unit tests; not yet run in a lab). `NONE` mode is
unchanged. A lab round on a build with 3be (REVIEW-ROUND3, A54, follow-up 1) is part of stage 14's gate (decision 3bf);
until it has run, `RUNBOOK.md` section 3b step 6c gives the restart that clears such a view.
*Update (2026-10-13, A54 finished):* T2 as runbook 1.2 writes it ran end to end once (section 1's third run): the
rolled-back node's own view listed two DSE nodes `DN`, its echo reset freed both about 1 minute 50 seconds after their
first failed echo (as A53 inferred), no node was restarted, every node showed every node `UN` at T3's first poll; with
DSE's legacy port on, T2 was skipped as designed. The canaries added no failure after section 1a. Open from it: the
attribution of one of decision 3al's two expected handshake ERROR lines (the window logs, not yet committed). Decision
3bf's lab round is `collect/round2/Q55-echo-loss-3be-6926.md`: the late echo answer made on purpose (lab
`echo-loss.yml`) on the current build, runbook section 3b step 6c's restart, then the same on a build with 3be installed
by lab `cc5-build-update.yml`.
*Update (2026-10-14, A55; decision 3bf met):* decision 3bf's lab round passed. On the build Q54 ran, an echo answer
delayed past its request's expiry left one HCD 2.0 node showing another `DN` for the 5 minutes watched, with no request
sent again (A54 section 1a's stale view, made on purpose), and runbook section 3b step 6c's restart cleared it. On
`fa15ef2ba82` (3be), installed on `dse-node-4..6` by lab `cc5-build-update.yml`, two such rounds ended with the request
sent again answered (attempt 8) and the peer marked up about 18 s after the delay was removed (the view showed it `UN`
at 22 s), without a restart; no wrong read or wrong CAS result. Runbook 6c now cites it. A54's window logs attribute
decision 3al's handshake ERROR line to the upgraded peer that dialed the rolled-back node first; the other was dialed
first and caused none, and no round showed more than one per upgraded node, so the runbook counts at most one. Of stage
14's gate, the items listed above as still open stay open. Review in `collect/REVIEW-ROUND3.md`, "A55".
*Update (2026-10-14, decisions 3bh and 3bi):* the owner approved the runbook as it stands (3bh; its header's Status and
"Not validated" rows now say that T2 as written in 1.2 ran once, A54) and kept the restart of every DSE node after the
last rollback for internode TLS on DSE 6.9 only (3bi). Of the gate, still open: M2 and M3 across data centers beyond the
canaries (reads beyond single rows and paging at `QUORUM` and `EACH_QUORUM`, logged batches, views; Q56, on the cluster
Q55 left, where each data center runs one product, so `LOCAL_QUORUM` within a data center meets one product only, which
a data center with both products, in the later round on new clusters, covers); the golden bytes of DSE's `FWD_TO` (that
cluster runs `internode_encryption: dc`, so the bytes between data centers are encrypted there: captured in the later
round on new clusters, the last item, before TLS is applied); the three in-JVM items (the stage 9 check on
`SimpleStrategy` and `NetworkTopologyStrategy`, placement across data centers and racks, the import of A49's two-DC
nodes files; the next code round, on the stage 14 branch); internode TLS `rack` (and `all` on DSE 6.9) across data
centers and the second data center's upgrade and the flag drop under internode TLS (a later round on new clusters).
*Update (2026-10-14, code round 2, tests only; decision 3bj):* the gate's three remaining test items are done on the
stage 14 branch (`890bdef9a91`, `15fc4d5b329`, `fc983d50385`; umbrella `c5df5e3a0e7`; PR #43's body updated; three
review rounds), two of them in-JVM. The stage 9 check: on `NetworkTopologyStrategy` the `LOCAL_QUORUM` read stays in the
node's data center (for node 1 also with its messages to the other data center dropped); on `SimpleStrategy` it is
unavailable with every node up and the check refuses once a further attempt would start after the (shortened) wait, with
the documented text (asserted since the follow-up `c443b03b15f`, umbrella `f5ba314af56`: at least two attempts, and the
reported seconds at least the pauses between them, with a 12 s wait so that a slow first attempt does not leave a single
attempt), `QUORUM` reads it, and `dse_restrictions_local_check_only` misses a grant the node does not replicate (the
runbook now says so). Replica placement across two data centers with a rack of two nodes and a rack of one in each: the
same ordered replicas per range before and after the upgrade, the rack rule exercised, writes landing on the computed
replicas; choosing between nodes of a rack already used needs four nodes in a data center and is not covered. A49's
two-DC nodes files as fixtures: the reader and the stage 3 import give every node's data center, rack, host id and
tokens, as unit tests, since in-JVM is not meaningful (the HCD 1.2 stand-ins write no nodes files, the import is local
to the starting node, and the files' peers are foreign addresses there). The gate's in-JVM item (without audit items 8
and 9, 3ah, and `prefer_local`, 3aq: lab only) is met: the two in-JVM items, and the nodes-files item by unit tests,
which the owner accepted in its place (3bj). Still open: M2 and M3 across data centers beyond the canaries (Q56,
reviewed in the next update), and the later round on new clusters (M2 and M3 in a data center with both products, `rack`
and `all` across data centers, the second data center's upgrade and the flag drop under internode TLS, the golden bytes
of DSE's `FWD_TO` before TLS is applied).
*Update (2026-10-14, A56):* M2 and M3 across data centers pass (Q56 on the cluster Q55 left): `m2-checks.yml` with
`m2_levels=multi-dc` 1285 checks at the five levels, paging at `QUORUM` and `EACH_QUORUM` included, the views check 12,
`m3-checks.yml` 68 with one failure, 4 SERIAL reads through HCD 2.0 coordinators answered with a `WriteTimeout` of write
type `CAS`, decision 3t's known limitation; the canaries `GREEN` with no failure throughout. That item of the gate is
met, within the coverage limit above (each data center runs one product). The runbook now credits A56 (the header's
"Validated" and "Not validated" rows, section 0, appendix C) and gives decision 3t's new frequency. Of the gate, what
remains: the owner's review of the runbook changes of 2026-10-14 made after decision 3bh (the access-control paragraph,
the in-JVM credits, A56's credits), and the later round on new clusters: M2 and M3 in a data center with both products,
`rack` and `all` across data centers, the second data center's upgrade and the flag drop under internode TLS, the golden
bytes of DSE's `FWD_TO` before TLS is applied. Review in `collect/REVIEW-ROUND3.md`, "A56".
*Update (2026-10-14, decision 3bk):* the owner approved the runbook changes of 2026-10-14 made after decision 3bh (the
access-control paragraph, the in-JVM credits, A56's credits and decision 3t's frequency); the runbook's Status and
Version rows say so. Of stage 14's gate, only the later round on new clusters remains (Q57,
`collect/round2/Q57-fresh-clusters-tls-6926.md`): M2 and M3 in a data center with both products, `rack` and `all` across
data centers, the second data center's upgrade and the flag drop under internode TLS, the golden bytes of DSE's `FWD_TO`
before TLS is applied.
*Update (2026-10-14, Q57 written):* `collect/round2/Q57-fresh-clusters-tls-6926.md`, lab `7cd879f`, no new build (Q55's,
HCD 2.0 at `fa15ef2ba82`: code round 2 changed tests only). Section 1, a cluster without internode TLS and without
internode compression, two nodes of `dc2` upgraded: whole packets captured on the three `dc2` nodes during the
forwarding check, the packets with `FWD_TO` counted and the first ones dumped in hex (lab `pcap_handshakes.py --dump`),
for the golden-bytes test. Sections 2 to 7, a new cluster with `internode_encryption: rack` and DSE's legacy TLS port
on: `dc2` upgraded, then `dc1`'s two nodes that are not seeds (the second data center's upgrade under TLS), M2, M3 and
the views with `dc1` running both products (`m3_checks.py` now counts decision 3t's write timeout of a SERIAL read
through HCD 2.0 as `KNOWN`), the seed `dse-node-1` last with the legacy port still on, then the flag drop and F3, with
the TLS evidence after each phase and, after the flag drop, each node's outbound connections from its log (lab
`internode-tls-check.yml`'s new line; encrypted except within a rack of one data center). Section 8, if the collector's
time allows, sections 2, 3, 4, 6 and 7 again with `all`; without it, `all` across data centers stays open for a later
round. Lab `7cd879f` also corrects `echo-loss.yml`'s wording (A55 follow-up 2).
*Update (2026-10-15, A57 section 1; `FWD_TO` golden bytes):* the capture worked: 2354 packets with `FWD_TO` counted on
the two upgraded `dc2` nodes and 48 dumped, all in the pre-4.0 layout. DSE's coordinator pads the `FWD_TO` value to 128
bytes (22 used, then zeros; with two targets, the only case captured) and gives each target its own id (the message's
plus 1 and 2); HCD 2.0's coordinator sends 22 bytes and the message's id for every target; both send `CAL_BAC` after it.
The golden-bytes test from those bytes found a bug: the reader took DSE's padding for a further param and dropped
`CAL_BAC`, so an upgraded forwarder lost `CALL_BACK_ON_FAILURE` on DSE's forwarded writes, and a write whose failures
left the consistency level unreachable timed out at the DSE coordinator instead of failing at once. Fixed in `DSE_6`
only (every pre-4.0 param read within its declared length), with the test, on stage 14's branch (fork PR #51) and merged
into the integration branch; details in `plan/stage14-multidc-audit.md`, section 3. The rest of Q57 runs on Q55's build,
without the fix: only a forwarded write whose failures leave the consistency level unreachable behaves differently. The
runbook's build requirement now includes the fix (its date 2026-10-15, a new item in section 1's list; pending the
owner's review). That item of the gate (the golden bytes of DSE's `FWD_TO` before TLS is applied) is met. Of the gate,
what remains: the upgrade owner's review of the runbook's build requirement of 2026-10-15, Q57's sections 2 to 7 (and 8
if the collector's time allows), and, with the next build, a lab check of a write failing behind an HCD 2.0 forwarder
(expected: the DSE coordinator fails the write at once instead of timing out) and a dump of DSE's `FWD_FRM` for its
golden bytes (A57 counted those packets without dumping any).
*Update (2026-10-15, decision 3bl):* the owner approved the runbook's build requirement of 2026-10-15, the whole work as
of that date (decision 3be's echo change of 2026-10-13 and the reading of the pre-4.0 message params within their
declared length); the runbook's Status and Version rows say so. That item of the gate is met. Of stage 14's gate, what
remains: Q57's sections 2 to 7 (and 8 if the collector's time allows), and, with the next build, the lab check of a
write failing behind an HCD 2.0 forwarder and the dump of DSE's `FWD_FRM`.
*Update (2026-10-15, A57):* Q57's sections 2 to 7 pass on DSE 6.9.26 with `internode_encryption: rack` across two data
centers, DSE's legacy TLS port on and HCD 2.0's `legacy_ssl_storage_port_enabled: false`: `dc2` upgraded, then `dc1`'s
two nodes that are not seeds (the second data center's upgrade under TLS), M2, M3 and the views with `dc1` running both
products (`m2-checks.yml` 1281 checks at the multi-dc levels; `m3-checks.yml` 69 passed and one `KNOWN`, decision 3t's
write timeout on 7 SERIAL reads through HCD 2.0; the views 12), the seed `dse-node-1` last with the legacy port still
on, and the flag drop with F3's repairs; the forwarding check 25 of 25 after each upgrade phase (sections 1, 3, 4, 6);
the canaries with no wrong read, no wrong CAS result and no failure, only the nodes switched on purpose unavailable; no
OOM kill. After the flag drop every node listens on `storage_port` only, and its connections are encrypted except to the
node of its rack and data center and to itself: each node's connection to its own address (stock Cassandra sends a
message addressed to the node itself over a real connection, and `rack` does not encrypt the node's own rack) stays on
the host and was missing from Q57's expectation; not a product finding. In the mixed phase the DSE nodes also held
connections to the upgraded nodes' `storage_port` from other racks, encrypted by inference only (A45; a lab follow-up
reads the upgraded nodes' logs on the cluster A57 left, before the lab is next destroyed, the logs rotating: the next
collector prompt copies the HCD 2.0 nodes' `system.log*`, the rotated ones included, into the captures first). Section 8
(`all`) was skipped for time. Those items of the gate are met: internode TLS `rack` across data centers, the second data
center's upgrade, the last node with DSE's legacy TLS port on and the flag drop under TLS, M2 and M3 with a data center
running both products. The runbook credits A57 (the header's "Scope", "Validated" and "Not validated" rows, "The
procedure in brief", section 0, section 1, section 3b step 3, appendix C; pending the owner's review). Of stage 14's
gate, what remains: the owner's review of those runbook changes; with the next build, the lab check of a write failing
behind an HCD 2.0 forwarder; a dump of DSE's `FWD_FRM` for its golden bytes, which needs no new run: A57's section 1
capture files, kept in the lab, hold the packets with `FWD_FRM` that `dse-node-4`, on DSE then, sent to the upgraded
`dse-node-5` and `dse-node-6`; the capture of the cross-DC handshake that the gate's text names, which A51 met only
partly (inside `dc2`, in plain) and A57 does not add to (its section 1 capture, without internode compression, saw no
connection open; sections 2 to 7 encrypt across data centers): a round without TLS and with `internode_compression: dc`
that captures a connection across data centers as it opens; and internode TLS `all` across data centers on DSE 6.9, open
for a later round. The gate's text (the update of 2026-10-08 above) names internode TLS `dc`, then `rack`; the lists of
what remains have carried "`rack` (and `all` on DSE 6.9)" since 2026-10-10, and Q57 ran `all` only if time allowed, so
whether stage 14 closes without it is a question for the owner. Review in `collect/REVIEW-ROUND3.md`, "A57".
*Update (2026-10-15, A57's post-review; `FWD_FRM` golden bytes):* on the cluster A57 left, the collector copied the
upgraded nodes' `system.log` (none had rotated) and dumped DSE's `FWD_FRM` from A57's section 1 capture files. The 35
inbound connections the upgraded nodes logged from nodes still on DSE are encrypted across racks and data centers (30,
10 of them on `storage_port`) and plain only within a rack (5): the inference of the A57 update is verified, and the
runbook now cites the logs (pending the owner's review). The 32 dumped messages show both layouts: DSE's forwarder
writes its own address in the header, then `FWD_FRM` (the coordinator's IPv4 address, no port) and `CAL_BAC`; the
upgraded forwarders of the lab's build, without the fix of 2026-10-15, wrote the coordinator's address and `FWD_FRM`
only, having lost `CAL_BAC` to DSE's padded `FWD_TO`. Tests only, on stage 14's branch (fork PR #54, merged into
`dse-to-cc5-s14-multidc` and `dse-to-cc5-integration`): `DseForwardFromCaptureTest` (7) and two more
`MutationVerbHandlerForwardingTest` tests (the forwarded copy of a captured DSE message carries DSE's exact params; a
target answers the coordinator in `FWD_FRM` under DSE's id); this software writes DSE's forwarder messages byte for byte
but for the creation time, and differs only in the header address of a forwarded copy (the coordinator's, where DSE
writes its own; DSE received about 1580 such copies in A57 section 1 with no canary write failure). That item of the
gate (the golden bytes of DSE's `FWD_FRM`) is met. Of stage 14's gate, what remains: the owner's review of the runbook
changes made after decision 3bl; the capture of the cross-DC handshake (a round without TLS and with
`internode_compression: dc`); with the next build, the lab check of a write failing behind an HCD 2.0 forwarder; and
whether internode TLS `all` across data centers on DSE 6.9 is needed for the gate, the owner's question. Code follow-ups
for the next code round, not gate items: the preflight's `INTERNODE_TLS` text, which still says internode TLS is
validated in one data center only (A57 follow-up 4), and its aggregate comparing `storage_port` across the nodes too
(A57 follow-up 9; the runbook now asks for DSE's `storage_port`, the same on every node, pending the owner's review).
Review in `collect/REVIEW-ROUND3.md`, "A57", its addendum.
*Update (2026-10-15, decisions 3bm and 3bn):* the owner approved the runbook changes made on 2026-10-15 after decision
3bl (A57's credits, the wording after its post-review, the `storage_port` rule of section 3b step 3, DSE's compression
rule in "Not validated" and section 0); the runbook's Status and Version rows say so. That item of the gate is met. The
owner also settled the question of A57's review: the gate waits for internode TLS `all` across data centers on DSE 6.9
(3bn), beside `dc` (A51) and `rack` (A57). Of stage 14's gate, what remains: the capture of the cross-DC handshake (a
round without TLS and with `internode_compression: dc`); with the next build, the lab check of a write failing behind an
HCD 2.0 forwarder; internode TLS `all` across data centers, through the second data center's upgrade and the flag drop.
*Update (2026-10-15, Q58 written):* `collect/round2/Q58-handshake-failed-write-tls-all-6926.md`, lab `174b2c9`, a new
build: HCD 2.0 from `dse-to-cc5-integration` at `d603c5fca24`, whose only code change since Q55's build is the fix of
2026-10-15 (`Message.java`; section 0 checks it). Section 1, a cluster without internode TLS and with
`internode_compression: dc`: whole packets captured on `dse-node-1`, `-4`, `-5` and `-6` from before `dse-node-5`'s
upgrade, so its connections across data centers and within `dc2` open under capture, both directions; expected the
HCD 2.0 pre-4.0 first message with the compression bit (bit 2) set across data centers and clear within one (it dials a
DSE node it identifies by its stored release at version 11 directly, `DseDialectVersions`, with the word `0x00000b05`
to `0x00000b07` across data centers and `0x00000b11` to `0x00000b13` within one, `HandshakeProtocol.Initiate` and
`OutboundConnectionSettings.shouldCompressConnection`); DSE's plain pre-4.0 words with the bit set across data centers,
expected by the 3.0 header layout and to be seen (A51's DSE words, all within one data center, have it clear); DSE's
own first message (`0x0600ff…`) recorded with no expectation on the bit; and the upgraded node's log lines counted by
kind. Sections 1 and 2, the failed forwarded write:
`dse-node-6` alone has a maximum mutation size of 1024 KiB (lab `LAB_MAX_MUTATION_NODE`), and the lab's new
`fwd-failure-check.yml` writes values of 1536 KiB at `ALL` through the DSE coordinators of `dc1`; `dse-node-6` refuses
each, as the forwarder (HCD 2.0 checks the size before forwarding, `MutationVerbHandler.doVerb`) or as a target of the
forwarded copy, and its failure answer (`InboundSink.fail`, to `FWD_FRM`'s address or the sender) reaches the DSE
coordinator only with `CALL_BACK_ON_FAILURE`; at `ALL` one failure leaves the level unreachable, so the expected
answer is a `WriteFailure` before the 2 s write timeout (at `EACH_QUORUM` one refusing replica of three leaves the level
reachable, and when it is the forwarder the other targets never get the write: no deterministic failure). Section 1
runs it with DSE forwarders for comparison, section 2 with `dc2` on HCD 2.0 (the gate's check); the replica's received
bytes per sender tell how many writes it refused as the forwarder and how many as a target. Sections 3 to 7, internode
TLS `all` across data centers (decision 3bn): Q57's sections 2, 3, 4, 6 and 7 with `all`, the TLS evidence after each
phase (the node's connection to itself counted apart, A57 follow-up 1, and encrypted under `all`), the forwarding
check after each upgrade phase, and at the end every node's connection lines from its logs, expected all encrypted.
About 6 hours.
*Update (2026-10-16, A58; decision 3bo):* **stage 14's lab gate is complete.** A58 meets Q58's gate on the first build
that meets the runbook's build requirement (HCD 2.0 at `d603c5fca24`). The failed forwarded write: with `dc2` on HCD
2.0, 12 writes at `ALL` through the DSE coordinators of `dc1` answered `WriteFailure` at once, slowest 77.6 ms against
the 2 s write timeout, all 12 through HCD 2.0 forwarders that read DSE's padded `FWD_TO` (the fix of 2026-10-15: a
refusing node answers only when it has read `CAL_BAC`), in 8 with `dse-node-6` a target, so the forwarder also passed
`CAL_BAC` on, in the other 4 with `dse-node-6` the forwarder; with every node on DSE the same (slowest 134.9 ms). The
cross-DC handshake: HCD 2.0's first message with the compression bit set across data centers and clear within one, as
its code says; DSE opened every connection to the upgraded node with its own first message (`0x0600ff04` across data
centers, bit set; `0x0600ff00` within one), never a plain pre-4.0 word, as A34 implies (DSE 6.9.26 completes its flagged
handshake on the same socket), which Q58 had missed (questionnaire erratum); the post-review showed that the four early
DSE sockets per run with no line in HCD 2.0's log were DSE-to-DSE connections closed by the node's drain before its
switch (DSE's own answer `00000600`, as A31's golden bytes). Internode TLS `all` across data centers: `dc2` upgraded,
then two of `dc1`'s nodes, the last node with DSE's legacy TLS port on, and the flag drop; every connection line of
every node encrypted, the 30 from DSE senders (9 on `storage_port`) and a node's connection to itself included. The
forwarding check passed after each upgrade phase; the canaries had no wrong read and no failure. The first run of
sections 1 and 2 stopped on a network failure (VPN changes on the lab host) in the lab's upgrade, after it had drained,
stopped and disabled DSE, and its cluster was lost to a host restart; sections 1 and 2 ran again. The owner approved the
runbook's two changes after it as first proposed (decision 3bo): JDK 17 and the unpacked HCD 2.0 on the node before the
drain, a way back to DSE after a failure between the drain and HCD 2.0's first start, and A58's credits in the header,
section 0, section 1 and appendix C; their text as revised after review (the staging before 3a, the way back judged on
evidence) was approved by the owner the same day (decision 3bp). Left of stage 14: the code follow-ups (comments on DSE
6.9's flagged handshake in `InboundConnectionInitiator`, the preflight's `INTERNODE_TLS` text, `storage_port` in its
aggregate) and the lab's (`upgrade-node.yml` installs before the drain, with a rescue back to DSE; a mirror check;
`debug.log` copied), with the next rounds; scale stays deferred (decision 3ak). Stage 15 is next. Review in
`collect/REVIEW-ROUND3.md`, "A58".
*Update (2026-10-16, stage 14's code follow-ups; decisions 3br and 3bs):* **stage 14's code round is done** (fork PR
#56, branch `dse-to-cc5-s14-followups` from `dse-to-cc5-s14-multidc` at `a6272758ebc`, three commits: `5bc6377a852`,
`9e33c91411c`, `464fa04ba51`; merged into `dse-to-cc5-s14-multidc` as `4c9234b27e3` and into `dse-to-cc5-integration` as
`310c0ae041c`; three review rounds, every finding fixed). A58 follow-up 1: the comments of the inbound pre-4.0 handshake
(`InboundConnectionInitiator`, `DsePeers`, `DseDialectVersions`, `DseEchoRetries`, the tests of `DseHandshakeTest`) now
say that DSE 6.9.26 completes its flagged first handshake message, and a plain one at 12, on the same socket (A34, A35,
A58), while DSE 6.8.65 reconnects at 11; comments only. The two debug lines of the abandoned socket's case still say
"expected from a DSE 6 node, which gives up … and reconnects at 11 on a new one": a code follow-up (log text) for a
later round (*done 2026-10-19: "expected from a DSE 6.8.65 node", stage 14's second code round*). A57 follow-up 4 and
A58 follow-up 2: the node report's `INTERNODE_TLS` now says that internode TLS between DSE and HCD 2.0 "is validated on
DSE 6.9.26 with all, rack and dc, in one data center and between two, and on DSE 6.8.65 with all in one data center
only", and points to the runbook's header (its Validated and Not validated rows) and section 0 for the details and what
is not validated; on the stage 14 branch its step is now labelled `Section 3b, step 3 (internode TLS): …` (stage 12b's
label, kept by the merge). A57 follow-up 9 and A58 follow-up 3: the aggregate gains `MIXED_STORAGE_PORTS`, blocking
(decision 3br), when the DSE nodes' `storage_port` values differ: a missing key counts as 7000; a value is read as a
typed YAML loader reads a port (`07000`, quoted or not, is octal, 3584; a value that is no integer is shown as written;
HCD 2.0's loader reads it so, DSE's is not verified (*verified on 2026-10-19 on DSE 6.9.26 and
6.8.65, `collect/local/L01-dse-storage-port.md`*)); a report with a null `upgrade_path`, or one whose `cassandra.yaml`
the tool could not read, is not compared, and the second guard now also applies to the aggregate's `INTERNODE_TLS`
comparison (before, such a report counted as `internode_encryption: none`). Its remedy: the same `storage_port` in the
`cassandra.yaml` of every DSE node, with DSE's JVM options checked for `-Dcassandra.storage_port`, because DSE's pre-4.0
messages carry addresses without a port and HCD 2.0 gives each one its own `storage_port`. Whether DSE honours
`-Dcassandra.storage_port` is not verified (a question for a later questionnaire, A58 follow-up 10;
*verified on 2026-10-19: DSE 6.9.26 and 6.8.65 honour it over the file, L01*). Tests on JDK 17 (the stage branch, then
the integration merge): `ClusterAggregateTest` 26/26 and 27/27, `DsePreflightTest` 77/77 and 80/80,
`DsePreflightToolTest` 2/2, `PaxosRollbackTest` 23/23, `DseHandshakeTest` 40/40, `DseDialectVersionsTest` 14/14;
checkstyle and checkstyle-test pass. `DseHandshakeTest.knownDsePeerIsFirstSentThePre40MessageNeverTheProbe` failed once
("expected:<1L> but was:<0L>"), in an intermediate run on a comments-only commit, and passed in every other run:
intermittent, not explained (A58 follow-up 12). The runbook's corrections after it (decision 3bs): section 3b step 3's
`storage_port` rule rests on the upgraded node's port completion alone (with TLS DSE 6.9.26's code dials
`ssl_storage_port` towards peers below 6.9.7, A45 Q45.2, A53 Q53.2, and DSE 6.8.65's towards every peer it encrypts to,
A45 Q45.1), section 1 names a later build's `INTERNODE_TLS` text, appendices A.11 and B list `MIXED_STORAGE_PORTS`. Left
of stage 14: the lab follow-ups (`upgrade-node.yml` installs before the drain, with a rescue back to DSE and a mirror
check; `debug.log` copied), the debug log text above (A58 follow-up 9), the remedy text of the aggregate's
`INTERNODE_TLS` (follow-up 11), the intermittent test (follow-up 12), A53's list of the writers of DSE's versions map,
without the gossip writer A45, A19 and A48 name (follow-up 13), the collector questions of follow-up 10, the owner's
confirmation of the runbook text written beyond decision 3bs's corrections and the owner's choice on the build
requirement's wording (decision 3bs), and scale, deferred (decision 3ak). Next: stage 14b (the runbook split), then
stage 15. Review in `collect/REVIEW-ROUND3.md`, "A57" and "A58".
*Update (2026-10-19, stage 14's second code round; L01 and Q59; decisions 3bt to 3bw):* **stage 14's second code round
is done** (fork PR #57, branch `dse-to-cc5-s14-followups2`, commit `6f64f34cb5e`; merged into `dse-to-cc5-s14-multidc`
as `b21129662f0` and into `dse-to-cc5-integration` as `ae9f3927593`; nine review rounds, the last one clean). A58
follow-up 11: the aggregate's `INTERNODE_TLS` remedy now reads "…for the connections they encrypt, HCD 2.0 dials its own
ssl_storage_port on every DSE node below 6.9.7, and on one of unknown version when legacy_ssl_storage_port_enabled is
on; DSE dials its own on the upgraded nodes (inferred from DSE's code, read for 6.8.65 and 6.9.26 only): DSE 6.8 and 6.9
before 6.9.7 always, DSE 6.9.7+ once it has stored a messaging version below DSE 6.9.7's for them (12 from gossip, 11
from a handshake)", and the comment of `InboundSockets.addBindings` and the javadoc of `DseTlsPorts` say the same.
Follow-up 9: the two debug lines of `InboundConnectionInitiator` for a socket DSE gave up now say "expected from a DSE
6.8.65 node, which gives up … and reconnects at 11 on a new one". Follow-up 10, its javadoc part:
`ClusterAggregate.portNumber` says "HCD 2.0's (DSE's assumed, not verified)"; L01 has since verified DSE's reading, so
the javadoc changes again (follow-up 14). Follow-up 12: the recorded failure came from a race of the test, not from a
product bug: the successful-connection counter was read before the event loop completed the connection (a 200 ms delay
injected before the count reproduced it every time); a second race, found while reproducing it, failed
`onlyOneConnectionTypeProbesADseNode` 3 times in 30 runs of the class with a `TimeoutException` from
`OutboundConnection.close`: the fake DSE node closed an established socket, so the connection reconnected into a socket
that no longer accepted; both fixed, no failure since (30 runs of the class after the fix and 20 after each round of
review fixes, more than 100 in all). Tests on JDK 17 (the branch, then the integration merge): `ClusterAggregateTest`
26/26 and 27/27, `DsePreflightTest` 77/77 and 80/80, `DsePreflightToolTest` 2/2 and 2/2, `DseTlsPortsTest` 8/8 and 8/8,
`DseHandshakeTest` 40/40 and 40/40; checkstyle and checkstyle-test pass. Left as they are, new follow-ups: the INFO line
of `InboundSockets.addBindings` ("DSE 6 nodes connect to this node on ssl_storage_port whenever internode_encryption
(<x>) encrypts the connection"), which overstates DSE 6.9.7+, to change with the tests that assert it, the runbook's
quotes and the lab's checks (follow-up 15); "dials each one on the port its release listens on", which holds only when
the peer's release is known, the owner's call (16); "read for 6.8.65 and 6.9.26 only", which also covers DSE 6.9.0 to
6.9.6, whose port code was not read (17). The same day, L01 (decision 3bv: DSE run on a development machine of the
owner's team; DSE 6.9.26 and, our extension, DSE 6.8.65): both releases listen on `-Dcassandra.storage_port` over
`storage_port` of `cassandra.yaml`, their `Node configuration:` line printing the file's value, and `Starting Messaging
Service on <x>:<port>` (INFO) showing the port in use; a node dials its seed on its own `storage_port`, so a node whose
port differs cannot join (`Unable to gossip with any peers`); `07000` is 3584 and `0x1B62` 7010, quoted or not, as
`MIXED_STORAGE_PORTS` assumes. Q59, source only, asks the collector for the code behind it and for A53 follow-up 3 and
A58 follow-up 13. Decisions: 3bt (the text written beyond 3bs's corrections confirmed), 3bu (the build requirement
raised to the work as of 2026-10-19), 3bv (runtime questions answered on a development machine, the collector reading
DSE's code) and 3bw (the runbook changes R1 to R5 approved and made). Left of stage 14: the lab follow-ups 4 and 5 (as
above), A58 follow-up 10's DSE-source part (Q59.2, Q59.3) and follow-up 13 (Q59), follow-ups 14 to 19, the runbook
follow-up R6 (proposed), the line in section 1 item 0 (decision 3bs), and scale, deferred (decision 3ak). Next: stage
14b (the runbook split), then stage 15.
*Update (2026-10-19, L02; decisions 3bx to 3cb):* **A.11's check by hand is confirmed and was run on a development
machine (L02); R6 is closed.** The owner confirmed A.11's check by hand as written beyond R4's words (decision 3bx) and,
for R6, asked for the check to be tried rather than listed as not validated ("try it", decision 3by): L02 ran it on a
development machine on DSE 6.9.26 and DSE 6.8.65 (checks (1) and (2), the rotated archives, DSE 6.8.65 under `all`
listening on `ssl_storage_port` only, and under `dc` and `rack` writing `ssl_storage_port`'s line then
`storage_port`'s), and A.11 credits it. Decision 3bz settles the lab's role (local runs for whatever does
not need DSE's code, the collector for source questions, the collector's lab for several hosts, the ansible upgrade and
captures); 3ca keeps two settings (`compat-mode-design.md` §1); 3cb sets the default memtable to `trie_stage2` at stage
15's merge. Left of stage 14: as above, without R6. Next: stage 14b, then stage 15.
*Update (2026-10-19, stage 15 (a), decision 3cb):* the owner approved the merge with the pin on 2026-10-19 ("yes, let's
do the merge and pin trie_stage2 in the default cassandra.yaml"), while stage 14b, planned before stage 15, was still to
do: `origin/main-5.0` is merged into the code line and the default memtable of `conf/cassandra.yaml` is `trie_stage2`
(stage 15 (a), "Done"). Next: stage 14b, then what is left of stage 15 (a) (the M1 re-run and the other items listed
there) and stage 15's TDE work, which still follow 14b.
*Update (2026-10-20, decisions 3cc to 3ch):* the owner answered "Yes" to the six questions put after stage 15 (a), and
the runbook changes R7 and R8 are made (stage 15 (a), update of 2026-10-20). Next: stage 15 (a)'s code round, then its
M1 re-run, then stage 14b, then stage 15's TDE work.
*Update (2026-10-20, decisions 3ci to 3cl):* the code round also makes R-e (3ci); stage 14b's lanes run in parallel with
it (3cl); stage 15's TDE work is parked (3ck).
*Update (2026-10-20, later):* stage 15 (a)'s code round is done (stage 15 (a), "Done" of the code round, decisions 3cm
and 3cn): with it A58 follow-ups 14, 15, 17 and 19 and R-e's code part; the runbook changes it calls for, R9 and R10,
are proposed to the owner. Next: stage 15 (a)'s M1 re-run, with stage 14b's lanes in parallel (stage 15's TDE work is
parked, 3ck). *(Done 2026-10-20: L04, stage 15 (a); its code round followed on 2026-10-21.)*
*Update (2026-10-20, the docs round of decision 3cp):* A59's review fixes ("A59: review fixes" and "A59: review fixes
2") are checked, all eleven made (`collect/REVIEW-ROUND3.md`, A59 review), which closes A53 follow-up 3 and A58
follow-ups 10 and 13 (what is left of 10 is follow-up 18); follow-up 17 was closed the same day by A59's addendum. The
ledger corrections follow-up 13 asked for are made as dated notes: the A53 review's verdict item 2, §1's first, second
and fourth bullets, "Still open" and the Errata's Q53.3, Q53.4 and Q53.5 rows, and the A48 review §3's clause on the
full state; the A44 review's "Inferred" paragraph and the A50 review §2, which A59 confirms, have dated notes too. Left
of stage 14: the line in section 1 item 0 (decision 3bs), A58 follow-ups 16 and 18 (the owner's call), the lab
follow-ups 4 and 5 (`upgrade-node.yml` installing before the drain, with a rescue back to DSE and a mirror check;
`debug.log` copied), and scale, deferred (decision 3ak).

### Stage 14b — The runbook split: a short operator runbook and its reference (before stage 15)

*Note (2026-10-19):* stage 15 (a)'s merge and memtable pin went ahead of this stage, as the owner approved them that day
(decision 3cb); the rest of stage 15 still follows it.
*Note (2026-10-20):* stage 15 (a)'s code round and M1 re-run go ahead of this stage too (stage 15 (a), update of
2026-10-20). The split also makes appendix A's preamble ("The refusals of stages 1, 2 and 9") and A.1's heading ("(stage
1)") name stage 15 (a), whose two refusals R8 put in A.1 (`collect/REVIEW-ROUND3.md`, R8).

Decision 3bq (owner, 2026-10-16). Production will not use the lab's ansible files (decision 3g): the final deliverable
is a simpler runbook. `RUNBOOK.md` becomes the short operator runbook and keeps the current section numbers (`0`, `1`,
`3a`, `3b`, `4` and the rest), because HCD 2.0's own messages cite them ("runbook section 0", "section 1", "section 3a",
"section 3b", "section 4": 58 places in `src/java` on 2026-10-16); today's text moves to `RUNBOOK-REFERENCE.md` (the lab
evidence, the rationale, the edge cases), linked from each section of the short runbook. Later lab results go to the
reference first, and to the short runbook only when a step changes.

Timing: after stage 14's code round (the comments on DSE 6.9's flagged handshake in `InboundConnectionInitiator` and
`DsePeers`, the preflight's `INTERNODE_TLS` text, `storage_port` in `ClusterAggregate`), before stage 15. *Update
(2026-10-16):* that code round is done (stage 14's update of that date), with the runbook's corrections after it
(decision 3bs); stage 14b is next. How: as any runbook change, by a worker, with a picky review before it is pushed, and
the owner's approval of the short runbook (a new decision). Its gate: every step of today's runbook is either in the
short runbook or, with its reason, in the reference; every section number HCD 2.0 cites exists in the short runbook with
the same meaning; no SHA or PR number in either file. *Proposed (2026-10-16), for the worker and the owner's approval:*
the gate also checks the other parts of the runbook that HCD 2.0's texts cite, since the node report's `INTERNODE_TLS`
(stage 14's code follow-ups) cites "the runbook's header (its Validated and Not validated rows) and section 0": the
short runbook keeps a header with those two rows, or the text changes. *Settled by decision 3cj (2026-10-20):* the
short runbook's header keeps both rows.

*Plan (approved by the owner on 2026-10-20: decision 3cj).* Before the split, the runbook changes R-a to R-e of the A59
review go into today's `RUNBOOK.md` (decision 3ci; R-e with stage 15 (a)'s code round, whose preflight texts it
quotes); the split starts from that text.
* **`RUNBOOK.md`, the short runbook** (about 900 lines, under 80 KB), "version 2.0", "the same procedure as 1.2 plus
  R-a to R-e; not for production". The same headings, numbers and item, step, P, F and T labels; only what the operator
  does (action, command, expected output, stop condition); no decision or answer ids, lab names or build dates; each
  section ends with a "Details" link to the reference; the *(not validated)* markers stay at their steps. Its header: a
  status block, the From, To, Build required and Scope rows, "Validated" as a matrix (DSE 6.8.65 and 6.9.26, one or two
  data centers, internode TLS none, `dc`, `rack` or `all`, and the milestones) and "Not validated" as about 15 one-line
  bullets linking to their steps. Section 6 and appendix A stay, cut down (A: the texts and their remedies; 6: the
  symptom table and short remedies); the way back after a failed drain stays, about 40 lines, marked not validated. A
  preflight text is quoted by its finding code and a short, stable start, then "do what its remedy says".
* **`RUNBOOK-REFERENCE.md`**, "the text of version 1.2 (with R-a to R-e), kept as the reference": today's text word for
  word, plus a banner, explicit HTML anchors (the same ids in both files), the header's Version and Status rows reflowed
  into a "Header history", the appendix A heading note above applied, and a new Appendix R, "Where each step went": one
  row per numbered item, step or check and per paragraph that tells the operator to do something (about 170), each
  pointing to its place in the short runbook or giving the reason it stays in the reference only.
* **`docs/dse-to-cc5/tools/check-runbook-split.sh`**, read-only (`git show` and `git grep` on a branch given as a
  parameter, no build). It fails when a runbook citation of `src/java` or the test tree does not map to an anchor of the
  short runbook with the same label, when either file holds a SHA or PR number, when a link to the reference or an
  anchor of the short runbook does not resolve in the reference, when an anchor of the reference is missing from
  Appendix R or a row has neither a target nor a reason, and when the reference differs from the base `RUNBOOK.md`
  beyond its anchors, banner, Appendix R, reflowed header and stage 15 (a)'s heading change. It only reports long
  backticked texts of the short runbook not found in `src/java`, and section lengths against their targets (a table in
  the script, about 900 lines in all).
* **`OVERVIEW.md`**, for the owner's colleagues, in Markdown (about 150 to 200 lines): what, why, how the compatibility
  mode works (one page and one mermaid diagram), the phases, the limits, the status, the tools, how to read the rest by
  role, and a glossary; no answer or decision ids, "HCD 2.0" rather than "CC5". `README.md` points to it.

Gate: the check script passes, and the gate of decision 3bq above holds. Commits, in order: (1) the reference copy, with
its banner and anchors; (2) the header reflowed and the heading note; (3) Appendix R's skeleton, then picky review 1;
(4) the short runbook, header to section 2; (5) sections 3 to 6; (6) the appendices, Appendix R filled, the script
passing, then picky review 2, section by section; (7) `OVERVIEW.md`; (8) `README.md`, the `SECURITY.md` line,
`HISTORY.md` and this plan, then picky review 3. Then the owner's approval of the short runbook (a new decision). That
is the order of the split's own commits: the check script and `OVERVIEW.md` may land earlier, in their own lanes
(decision 3cl).
*Open (2026-10-20), a question for the owner, found at the review of this summary:* the plan has no build dates in the
short runbook, while its "Build required" row names the build by a date ("the whole work as of 2026-10-19"); until the
owner answers, that row keeps the date. *Settled 2026-10-20 by decision 3cp: the row keeps its date.*
*Done (2026-10-20), awaiting the owner's approval (the new decision is written only when the owner approves):* first
R-e's docs part (`3a547110f81`, decision 3ci: appendix A.11's check by hand (1) for `-Dcassandra.ssl_storage_port`, the
quotes of the preflight's remedies brought up to stage 15 (a)'s texts; one picky review, 18 findings fixed), the base of
the split; then the split's eight commits as planned, the eighth being this record, commit 7 checking `OVERVIEW.md`
(which already existed) and `PREFLIGHT.md` against the new files: (1) `917baa193e3` the reference copy with its banner
and the 100 anchors it shares with the short runbook; (2) `292594fb18e` the header reflowed into "Header history"
(anchor `history`) and the heading note; (3) `bd83ae4e7b2` Appendix R's skeleton (anchor `r`), the draft inventory
removed, the twelve added anchors accepted in the check script; (4) `e049e760b72`, (5) `783655e4db6` and (6)
`bb93ba1c6bd` the short runbook, version 2.0, and Appendix R filled (the 14 "?" rows resolved: 12 kept in `RUNBOOK.md`,
one of them partly, and 2 reference only); (7) `ed0d75acc3e` `OVERVIEW.md` linked by anchor, `PREFLIGHT.md`'s citations
checked, both scanned by the script; (8) `README.md`, `SECURITY.md`, `HISTORY.md` and this plan. Picky review 1 (commits
1 to 3): 18 findings, all fixed (the commits regenerated); review 2, section by section in three parallel parts (header
to section 2; sections 3 and 4; sections 5 and 6, the appendices and Appendix R): 33, 35 and 28 findings, all fixed,
among them the lists of sections 1, 3b and 4, which Markdown numbered wrongly (now bold-numbered paragraphs), lost "Not
validated" items and conditions, and the Paxos rollback's in-order `--not-restored` case; review 3 (commits 7 and 8, and
review 2's fixes): 23 findings (3 major: stale records in `README.md`, the anchor count and the length breakdown here),
all fixed, commits 4 to 8 regenerated. `tools/check-runbook-split.sh` (base `3a547110f81`) passes (a) to (d) and (g).
`RUNBOOK.md` is 1,330 lines (113,004 bytes), `RUNBOOK-REFERENCE.md` 2,948 lines with 102 anchors.
*Approved by the owner the same day: decision 3cp (below).*
*Open (2026-10-20), questions for the owner, with the approval:* (1) the "Build required" row keeps its build date, as
above; (2) the short runbook is 1,330 lines and 113,004 bytes against the plan's targets of about 900 lines and 81,920
bytes: by the script's (f), section 1 is 225 lines (target 140), 3b 254 (140), 4 170 (140), appendix A 199 (160), the
header 64 (no target), and nine other parts are 1 to 18 lines over; "Not validated" has 18 bullets, several of two or
three lines, against the plan's "about 15 one-line bullets"; review 2 restored conditions the first cut had dropped and
found no part that shrinks much without losing a step or condition; (3) the code prints "the runbook's header (its
Validated and Not validated rows)" while the short header shows them as a matrix and a list, each labelled as the
header's row; a later code round may say "parts" instead.
*Approved (2026-10-20, decision 3cp):* the owner approved `RUNBOOK.md` as published, version 2.0, which settles the
three questions above: (1) "Build required" keeps its date; (2) the length, 1,330 lines and 113,004 bytes as approved,
is accepted; (3) the code's wording goes to the next code round, a queued item (stage 15 (a), "Queued for the next code
round"), with no change to the runbook. The status wording of `RUNBOOK.md` (its status block), `RUNBOOK-REFERENCE.md`
(the paragraph "The split" of Header history), `OVERVIEW.md` (section 6) and `README.md` now says approved;
`tools/check-runbook-split.sh` still passes. Stage 14b is done.

After the simplification round (2026-12-06) the six documents were brought in line with the simplified code
(`plan/patches.md` section 10.3); the split check passes on the documents (its two remaining failures are runbook
mentions in test comments of the code).
*Update (2026-10-21, decision 3cv):* the reference is no longer version 1.2's text word for word: it carries the
approved corrections and no ids, so check (g) of `tools/check-runbook-split.sh` now checks that the five user-facing
documents hold no id of the project (questions, answers, decisions, local runs, milestones, stages, test classes,
runbook changes, lab rounds, pull requests, SHAs); `--base` is gone. Appendix R's reasons say "validation detail" where
they said "lab evidence", and its rows follow version 2.1 (the anchors `s6-txn` and `s3b-tools` added).

### Stage 15 — Sync with `origin/main-5.0`, then TDE in the upgrade (after stage 14; collection, code, lab)

Owner requirement 2026-10-07, verbatim: "we have fixed all the known TDE issues in HCD 2.0, in branch
origin/main-5.0, please add to your task list to rebase (or merge) this work with latest origin/main-5 and add TDE
related support tasks. now there is a hope that TDE will work smoothly during the upgrade. Consider this TDE task after
MultiDC support". So this stage follows stage 14 (several data centers). It lifts decision 3i (encrypted tables out of
scope) once its gate is met; until then runbook §0 and the preflight's `TDE_TABLE` and `TDE_COMMITLOG` stay as they
are.

Owner reminder of 2026-10-16: the sync with the latest `origin/main-5.0` (a merge, as decided on 2026-10-07: decision
3y) comes before any TDE work or TDE lab test; the runbook split of stage 14b comes before this stage. *Note
(2026-10-19):* (a)'s merge and memtable pin went ahead of 14b, approved by the owner that day (decision 3cb); the rest
of this stage still follows 14b. *Note (2026-10-20):* (a)'s code round and M1 re-run go ahead of 14b too (the update
of 2026-10-20 in (a)); (b) to (f) still follow 14b. *Note (2026-10-20, decision 3ck):* (b) to (f), the TDE work, are
parked by the owner until they take them up again; (a) goes on. *Note (2026-10-22, decision 3dd):* TDE is out of
scope of the first version (the owner's scope of 2026-10-21); (b) to (f) stay where they are, not scheduled.

*Note (2026-10-19, decision 3bv):* the collector now reads DSE's source only, and runtime questions are answered on a
development machine of the owner's team (DSE 6.9.26, and DSE 6.8.65 on the same machine). *Decided the same day
(decision 3bz):* (b) and (f) run locally, on the owner's team's machines, on DSE 6.8.65 and DSE 6.9.26; the collector
answers only what is easier to read in DSE's code, in a source questionnaire.

* **(a) Sync with the latest `origin/main-5.0`.** *A merge (decision 3y, 2026-10-07):* `origin/main-5.0` is merged into
  `dse-to-cc5-integration` (and into the stage branches that need it); the stage branches are not rebased. Count the gap
  with `git rev-list --count $(git merge-base eolivelli/dse-to-cc5-integration origin/main-5.0)..origin/main-5.0`: 17
  commits on 2026-10-07, among them the TDE follow-ups HCD-601 and the encryption fixes of DSP-25176. The sync coincides
  with the planned port of this work to another repository (owner, 2026-10-06; for that reason the runbook carries no
  commit ids, and the sync adds none to it). After the sync: the whole `dsecompat` unit and in-JVM suites, the `NONE`
  invariance tests (§1), and an M1 re-run on 6.8.65 with the synced build (not owed for the second sync: decision 3de
  (5); nor for the third: 3dg; nor for the fourth: 3do), before any TDE work; the runbook's build requirement (§1) and
  its header row "Build required" are re-dated to the synced build. The 6.9.26 results (A41, A42) were taken with a
  build before the sync; the collector does not re-run them with the synced build (decision 3y). No lab run on DSE
  6.8.66, the 6.8 release the runbook now requires (decision 3w), is planned: 6.8.65 is enough for the first version
  (decision 3z).
  KMIP comes with the sync once `origin/main-5.0` has it (a separate initiative on its own branch, decision 3x); it is
  not implemented in this project. *Decided 2026-10-19 (decision 3cb):* the merge sets the default memtable in
  `conf/cassandra.yaml` to `TrieMemtableStage2`, which HCD 2.0's docker images and tarball pin (the owner reports bugs
  in the latest `TrieMemtable`): `memtable: configurations: default: inherits: trie_stage2`, where `origin/main-5.0` has
  `inherits: skiplist`. The change applies with `NONE` too; the M1 re-run after the sync is the first lab run with it,
  and an in-JVM `DSE_6` run with it is added to the suites above.
  *Done 2026-10-19 (the merge and the pin; approved by the owner the same day, decision 3cb):* fork PR #60, branch
  `dse-to-cc5-sync-main-5.0` from `dse-to-cc5-s14-multidc`: the merge `bf6201f3f26` of `origin/main-5.0` up to
  "CNDB-18499: Fix AbstractCommitLogSegmentManager interrupting discardAvailableSegment (#2683)", its tip as fetched on
  2026-10-19 (27 commits; KMIP is not on it yet, decision 3x), then three commits: the pin (`f514b9219ef`),
  `DseCommitLogReplayTest` creating its fixture schema with DDL allowed (`cc1b5756e77`) and a compressor guard
  (`715bca21f59`); merged into `dse-to-cc5-s14-multidc` as `404f4949ffa` and into `dse-to-cc5-integration` as
  `6dfc4718991`; five review rounds, the last one clean but for two message-wrap nits, fixed. Two conflicts:
  `EndpointState` keeps the `DSE_6` gossip translation below 4.0 (DSE ordinals to a peer identified as DSE, this
  software's to any other) and adds HCD-623's legacy index status for peers at 4.0 or later but below `VERSION_DS_20`,
  and below 4.0 for a peer not identified as DSE (HCD 1.2 at the dialect); `SchemaKeyspace`'s `createTableParamsFromRow`
  takes `origin/main-5.0`'s keyspace and table arguments (`CompressionParams.fromStoredMap`) and stays public for the
  preflight, whose `SchemaInspector` now checks compression options with the same lenient parse (a stored non-finite
  `min_compress_ratio` is not flagged). The pin is guarded by `DefaultMemtableConfigurationTest`; the in-JVM `DSE_6` run
  is `MixedModeReadWriteTest.readsAndWritesAcrossVersionsWithTrieMemtableStage2`. `DseCommitLogReplayTest`'s seven
  `DSE_6` cases were written at stage 10 without stage 9's schema freeze: the class's `DSE_6` cases failed on the
  integration line from the merges of 2026-09-26, and those added on 2026-09-28 from when they reached it. The
  compressor guard, found in review: in `DSE_6` the node, and a tool reading a `DSE_6` yaml, refuse a custom
  `-Dcassandra.sstable.compression.selector.class` (CNDB-18110) and `flush_compression` `adaptive` or `none`, with which
  flushes write some tables with `AdaptiveCompressor` (tables whose compressor is not a fast one) or `NoopCompressor`
  (compressed, unencrypted tables), compressors DSE 6 is not known to read. Tests on JDK 17: the unit classes the DSE
  work added or changed, the whole `gms` package and the overlapping `origin/main-5.0` ones (92 classes, 1037 tests),
  then the `schema`, `config` and `tools.dsepreflight` packages, the 27 DSE in-JVM classes, `GossipTest`,
  `MessageForwardingTest` and `NativeMixedVersionTest`: green, but for `DseCommitLogReplayTest` before its fix, two
  classes that met a port held by another process (green on a re-run) and `Dse6RollbackArtefactsTest` (below); the
  in-JVM upgrade tests of the resolved code (`MixedModeIndexV40Test`, `IndexUnknownIgnoreTest`,
  `MixedModeMessageForwardTest`, `Pre40MessageFilterTest`) need an upstream 4.1 dtest jar this machine does not have. On
  the integration merge: `DsePreflightTest` (81), `ClusterAggregateTest` (27), `DsePreflightToolTest` (2),
  `PaxosRollbackTest` (23), `InternodeCompatibilityModeTest` (21), `InternodeCompatibilityModeToolTest` (1),
  `DseCommitLogReplayTest` (16), `DseGossipTest` (16), `EndpointStateIndexStatusTest` (10), `DseHandshakeTest` (40),
  `DefaultMemtableConfigurationTest` (1), `SchemaKeyspaceTest` (11), `Dse6StartupChecksTest` (31), and the in-JVM
  `Dse6ModeSmokeTest` (2) and `MixedModeReadWriteTest` (2): green. *Left of (a):* the M1 re-run on 6.8.65 with the
  synced build; the runbook's build requirement (§1) and "Build required" row re-dated to it, and the two refusal texts
  of the compressor guard added to the runbook (runbook changes proposed to the owner as R7 and R8 in
  `collect/REVIEW-ROUND3.md`); the wording of the comment above the pin ("because the latest TrieMemtable has known
  bugs"), which follows the owner's words and for which the review suggested a neutral one (a question for the owner);
  whether `conf/cassandra_latest.yaml`, which keeps `inherits: trie`, should be pinned too (a question for the owner;
  decision 3cb names `conf/cassandra.yaml` only); `Dse6RollbackArtefactsTest`, which fails intermittently, on
  `dse-to-cc5-sync-main-5.0` (2 runs in 4) and on `dse-to-cc5-s14-multidc` alone (3 in 5): the in-JVM stop leaves a
  compaction transaction log of `system_schema.tables` with the compaction's inputs, which tidiers on the scheduled
  executors delete once the readers are released, and `StorageService.drain` also ends by shutting those executors down
  at once; to find out whether a drain and stop can leave such a log, and what DSE 6 does with a log this software
  wrote, then add it to the rollback's delete list or show that only the in-JVM stop leaves it; the four in-JVM upgrade
  tests above, to run where an upstream 4.1 dtest jar exists (one built for the purpose, or CI), or to be accepted unrun
  by the owner. *Exceptions to §1's "no stage merges with failing tests":* `DseCommitLogReplayTest`'s `DSE_6` cases
  failed on the integration line from 2026-09-26 (those added on 2026-09-28 from when they reached it) to this stage,
  unnoticed, and PR #60 merged with `Dse6RollbackArtefactsTest` failing intermittently, pre-existing; proposed, for the
  owner: every merge into `dse-to-cc5-integration` runs the DSE unit classes and the 27 DSE in-JVM classes, and the
  rollback test's follow-up is settled before the next code merge.
  *Update (2026-10-20, decisions 3cc to 3ch):* the owner answered "Yes" to the six questions put after (a) (whether the
  two refusals of the compressor guard stay; R7; R8; `conf/cassandra_latest.yaml`; the four in-JVM upgrade tests; the
  proposed rule for merges into `dse-to-cc5-integration`). The two `DSE_6` refusals of the compressor guard stay (3cc).
  R7, the runbook's build requirement moved to the synced build, and R8, the two refusal texts in appendix A.1 with a
  note in section 3b that `flush_compression` must stay unset, `fast` or `table`, are approved and made in `RUNBOOK.md`
  (3cd, 3ce). `conf/cassandra_latest.yaml` is pinned to `trie_stage2` too, in the next code round (3cf). An upstream
  Cassandra 4.1 dtest jar is built locally, so that the four in-JVM upgrade tests run here, also in the next code round
  (3cg). Every merge into `dse-to-cc5-integration` runs all the DSE unit test classes and all the DSE in-JVM test
  classes, and is pushed only when they are green, or when every failure is explained and recorded (3ch, §1 of this
  plan). Still open: the wording of the comment above the pin (a question for the owner, the seventh, not answered);
  and, found at the review of these docs, whether the runbook's "Not validated" row should also list the synced build,
  which no lab has run before the M1 re-run (beyond R7 as approved, so left as it is: a question for the owner) *(both
  answered the same day: decisions 3cm and 3cn)*. The same day the owner asked to wait for the performance tests running
  on this work's development machine to end before running builds, tests or local DSE nodes. Next, in order: the code
  round (the pin of `conf/cassandra_latest.yaml`, decision 3cf; the 4.1 dtest jar and the four in-JVM upgrade tests,
  3cg; the `Dse6RollbackArtefactsTest` follow-up; A58 follow-ups 14, 15 and 19 of `collect/REVIEW-ROUND3.md`), then the
  M1 re-run on DSE 6.8.65 with the synced build, locally, then stage 14b (the runbook split), then stage 15's TDE work.
  *Update (2026-10-20, decisions 3ci to 3cl):* the code round also makes R-e (decision 3ci: appendix A.11's check (1)
  and the preflight's remedy texts, for `-Dcassandra.ssl_storage_port`) and A59's addendum's change to the
  `INTERNODE_TLS` remedy (`collect/REVIEW-ROUND3.md`, A58 follow-up 17); stage 14b's lanes run in parallel with it
  (3cl); the TDE work, (b) to (f), is parked (3ck).
  *Done 2026-10-20 (the code round; decisions 3cm and 3cn the same day):* the round's brief lifted the owner's wait for
  the performance tests on the development machine (2026-10-20), with a check before each long test batch that none had
  started again; none had. Fork PR #61, branch `dse-to-cc5-s15-followups` from `dse-to-cc5-s14-multidc`, five commits,
  then three more (fork PRs #62 and #63, below), merged into `dse-to-cc5-s14-multidc` as `30f154e4882` and into
  `dse-to-cc5-integration` as `ced86e1222a`; 14 review rounds (8 on #61, 2 on #62, 4 on #63), the last one ready but for
  one javadoc claim (A47's scan), fixed. The comment above the pin in `conf/cassandra.yaml` now reads "The default
  memtable is pinned to TrieMemtableStage2, as HCD 2.0's packages are (its docker images and tarball)" (`c49cf47945b`,
  decision 3cm). `conf/cassandra_latest.yaml` is pinned to `trie_stage2` the same way, with a `trie_stage2`
  configuration added, and `DefaultMemtableConfigurationTest` checks both files (`98dbf2f0ef5`, 3cf);
  `test/conf/latest_diff.yaml` keeps `inherits: trie`, with a comment. A58 follow-ups 14, 15 and 19 (`0cb78ffa490`): the
  `portNumber` javadoc verified (L01), the INFO line of the extra TLS listener naming DSE 6.8 and 6.9 before 6.9.7 and
  DSE 6.9.7+ apart, `MIXED_STORAGE_PORTS`'s check of DSE's JVM options "required"; the runbook's two quotes of the INFO
  line: R9 (proposed, `collect/REVIEW-ROUND3.md`). The four in-JVM upgrade tests (3cg, withdrawn by 3co; kept as a
  record) run green on JDK 11: upstream Cassandra 4.0 and 4.1 do not run on JDK 17 (their jamm fails, "can't get field
  offset on a hidden class"), and HCD 1.2's dtest jar, the only 4.0 one `build/` had, cannot stand in for upstream 4.0
  (`NoSuchMethodError` on the shared `NativeLibraryWrapper.callFsync`); so this tree is built with JDK 11 and the tests
  read upstream 4.0.21 and 4.1.12 dtest jars from a directory of their own (the recipe below): `MixedModeIndexV40Test`
  (1), `IndexUnknownIgnoreTest` (3), `MixedModeMessageForwardTest` (1), `Pre40MessageFilterTest` (2), from 4.0.21 and
  4.1.12 to this build: no regression of the merge's conflict resolution. `Dse6RollbackArtefactsTest`: its failures came
  from the in-JVM stop, which cleared the lookup of `SSTableReader.GlobalTidy` (`SSTableReader.shutdownBlocking`) in the
  step that shut the compactions down, while the tidies of a compaction started by the stop's own flush of the schema
  tables were still deleting its inputs; this tree's `GlobalTidy.tidy` deletes nothing once its descriptor has left the
  lookup, so an input and the committed log stayed. The harness now clears the lookup only once the stages are down and
  the queued deletions have run (`c079d5560b1`); 12 runs in a row green after each of the round's fixes. A drain does
  not clear that lookup, but it ends by dropping the tidies still queued, and a crash leaves its logs: what DSE 6 does
  with a log this software wrote was run locally (L03, `collect/local/L03-dse-transaction-logs.md`, DSE 6.9.26 and
  6.8.65): DSE ignored the log as this software named it (`bti-bb_txn_compaction_<id>.log`), loading the input next to
  the output; completed it with the 4.0-line name (`bb_txn_...`); refused to start on 13 of this software's 34 operation
  types in that name, and on a remove record that leaves out a stats file written after the other files. So in `DSE_6`,
  and for a tool reading a `DSE_6` yaml, this software now names its logs `<version>_txn_<type>_<id>.log`, with
  `compaction` for a type DSE refuses, and its remove records take the stats file into their update time
  (`DseTransactionLogs`, `86abd26f366`); DSE 6.9.26 and 6.8.65 completed such a log in L03 (on JDK 11, and DSE 6.8.65 on
  JDK 8 too); with `NONE` nothing changes. The gate of that on-disk half, `DatabaseDescriptor.isDse6SSTableOutput()`, is
  an exception to §1's single gate, for the tools. After #61's merge, A59 (the collector's reading of DSE's source for
  6.9.26 and 6.8.65) arrived: `1a43e4e7cc6` (fork PR #62, merged into `dse-to-cc5-s14-multidc` as `be784a4ba4f`) cites
  it in two javadocs, that of `ClusterAggregate.portNumber` (SnakeYAML's integer construct, which DSE applies to a
  quoted value too, A59 Q59.3, and the values it reads that the tool does not, `_7000` or `1:6940`, which can only make
  `MIXED_STORAGE_PORTS` block needlessly) and that of `DseTlsPorts` (the TLS levels of DSE 6.9.7+'s sockets, Q59.2; the
  versions map entry kept when a node is marked dead, Q59.4); A59 Q59.2 also confirms the INFO line's new text (with no
  version stored, DSE 6.9.7+ dials `storage_port`). Then two commits for the owner's approval of the runbook change R-e
  and for A59's addendum (fork PR #63, merged as `1c16eebd227`): `bd9d2bb1ead`, DSE honours
  `-Dcassandra.ssl_storage_port` over the file as it does `-Dcassandra.storage_port` (A59 Q59.2), so the preflight's
  node `INTERNODE_TLS` remedy, the aggregate's `INTERNODE_TLS` and `MIXED_STORAGE_PORTS` remedies and
  `ClusterAggregate`'s class comment ask to check DSE's JVM options for it (absent, or the file's `ssl_storage_port`;
  "check it by hand: runbook appendix A.11", which R-e's docs part must extend to that option); `2c3cbc0734b`, A58
  follow-up 17: DSE 6.9.0 to 6.9.6's port code is read (A59's addendum: as DSE 6.8.65, they dial `ssl_storage_port` on
  every encrypted connection; 6.9.7 is the first with the choice by version), so the aggregate's `INTERNODE_TLS` remedy
  says "read in DSE's code for 6.8.65, 6.9.0 to 6.9.6, the port choice of 6.9.7, and 6.9.26; the other releases inferred
  from them". Tests, the gate of decision 3ch, on the branch (JDK 17): 152 unit classes, 1466 tests, green but
  `ConnectionTest` and `ProxyHandlerConnectionsTest`, both killed by the batch's 480 s class timeout (each counted as
  one test in error), which they exceed even alone (561 s and 707.6 s, green, with a 30-minute timeout), a condition of
  this tree's `org.apache.cassandra.net` suites older than this work, not tracked in these documents before; 26 DSE
  in-JVM classes, 47 tests, green (2 skipped by an `Assume`, by design); `Dse6InternodeTlsPortTest`,
  `MessageForwardingTest`, `GossipTest` and `NativeMixedVersionTest`, 10 tests, green; the 4 upgrade tests on JDK 11 (no
  longer part of the gate since 3co) against the upstream 4.0.21 and 4.1.12 jars, 7 tests over 12 upgrade paths (each
  test from 4.0.21 and from 4.1.12, but for two of `IndexUnknownIgnoreTest`'s, which expect the first upgrade to fail
  and stop there), green; `Dse6RollbackArtefactsTest` green 12 times in a row. The same gate on the merge into
  `dse-to-cc5-integration`, before its push: the same results, with 1474 unit tests (4 more from the integration line's
  own preflight tests of its per-release `INTERNODE_TLS` check: `DsePreflightTest` 81 tests instead of 78,
  `ClusterAggregateTest` 27 instead of 26; and 4 more as `ProxyHandlerConnectionsTest` ran its 5 tests instead of
  counting as one), but for the same two classes: `ConnectionTest` killed by the class timeout (one test in error),
  `ProxyHandlerConnectionsTest` failing one of its 5 tests after 368 s on port 7012, still held by the killed fork; both
  green alone (567 s and 708.0 s).
  *4.1 dtest jar recipe (3cg; withdrawn by 3co, kept as a record):* clone `https://github.com/apache/cassandra` at the
  tag `cassandra-4.1.12` (`--depth 1`) into a directory outside every worktree (here `~/dev/cassandra-4.1-dtest`), then,
  with JDK 11, `ant -Duse.jdk11=true -Drat.skip=true dtest-jar`, which writes `build/dtest-4.1.12.jar`; the same at
  `cassandra-4.0.21` (`~/dev/cassandra-4.0-dtest`, `build/dtest-4.0.21.jar`). The in-JVM tests find a version's jar as
  `dtest-<major>.<minor>[.<patch>][.<n>].jar` in `cassandra.test.dtest_jar_path` (default `build`), and take the latest
  of each line; an upstream 4.0 jar must not go into `build/`, where it outranks HCD 1.2's `dtest-4.0.11.0.jar`, which
  the DSE in-JVM tests require: copy both jars into a directory of their own (here `build/upstream-dtest-jars`) with a
  link to this build's `../dtest-5.0.7.0.jar`; build this tree with JDK 11 (`ant clean`, then `ant -Dno-checkstyle=true
  -Drat.skip=true dtest-jar`), and run each test with `ant test-jvm-dtest-some
  -Dtest.name=org.apache.cassandra.distributed.upgrade.<Test>
  -Dtest.jvm.args=-Dcassandra.test.dtest_jar_path=build/upstream-dtest-jars`; then `ant clean` and build with JDK 17
  again. The jars are not committed.
  *Left of (a), as of 2026-10-20:* the M1 re-run on DSE 6.8.65 with the synced build (now with this round's changes),
  locally *(done 2026-10-20, L04, below)*; the owner's confirmation of `86abd26f366`, which goes beyond the follow-up's
  two planned outcomes (the rollback's delete list, or a proof that only the in-JVM stop leaves a log), made under the
  round's brief "fix the test, or the product code if a drain really can leave an unfinished compaction transaction that
  DSE 6 cannot handle"; the runbook changes R9 and R10, proposed (`collect/REVIEW-ROUND3.md`); R-e's docs part in
  `RUNBOOK.md` (appendix A.11's check (1) for `-Dcassandra.ssl_storage_port`, and the runbook's quotes of the new remedy
  texts) *(done 2026-10-20, before stage 14b's split, with the Version and Status rows citing decision 3ci:
  `collect/REVIEW-ROUND3.md`, R-e)*; L03's "Not covered" (a compaction that purged data, a log with records of another
  type than `compaction`, an unfinished log, several data directories (not in this software's unit test either), an
  sstable with a temporary file, DSE 6.8 on an older JDK 8 build, other DSE releases); and the case L03's write-up
  leaves: a stats file written again after a log's record makes DSE refuse the log, and this software too after the flag
  drop (R10 has the remedies).
  *Queued for the next code round (recorded 2026-10-20 with decision 3cp; four items, three of them code; none made
  then):* (1) the preflight's `SSTABLES_ONLY` text, "run nodetool flush system_schema system_auth right before the tool"
  (`NodeInspector`), is one command, which nodetool reads as a keyspace and a table: name the two commands, `nodetool
  flush system_schema` and `nodetool flush system_auth`, as `RUNBOOK.md` section 1 and `PREFLIGHT.md` do, with the two
  assertions of `DsePreflightTest` (the A39 review's follow-up 7, `collect/REVIEW-ROUND3.md`, recorded on 2026-10-04 and
  not made since); (2) decision ids in the texts the preflight prints, which an operator cannot look up: in
  `NodeInspector`, `DSE_RELEASE` ("decision 3k"), `TDE_COMMITLOG` ("decision 3i", "decision 3l") and `TDE_TABLE`
  ("decision 3i"); in `SchemaInspector`, the two `TDE_TABLE` texts, for tables and for views ("decision 3i"), and
  `LONE_WRITE_GRANT` ("decision 3f"); lines 364, 487, 488 and 497 of `NodeInspector` and 374, 615 and 792 of
  `SchemaInspector` on `dse-to-cc5-integration` at the time of writing: cite the runbook section, or say nothing, with
  the tests that assert the texts; (3) the node report's `INTERNODE_TLS` text "the runbook's header (its Validated and
  Not validated rows)" (`NodeInspector` lines 820-821, asserted at `DsePreflightTest` line 90): the short runbook's
  header shows a matrix and a list, each labelled as the header's row, so say "parts" or name them as the header does
  (3cp, point 3); (4) the two lines of the root `.gitignore` for the collector's working directory ("DSE source tree
  (collector workdir -- remove when done)" and `bdp/`), with the two blank lines before them: left out of the pull
  requests cut for HCD 2.0 (`OVERVIEW.md` section 8, group 15), and kept on this work's branches while the collector
  reads DSE's code there. *(1) to (3) done 2026-10-21 (the next code round, below); (4) is not a code change and stays
  as it is.*
  *Queued for the next code round (recorded 2026-10-21 with decision 3cq; done 2026-10-21, the A60 code round, below,
  the two options left to this work by 3db):* (1) the preflight's `MIXED_PHASE_MARKER` note (`NodeInspector`, at the
  `MIXED_PHASE_MARKER` finding, line 1620 on `dse-to-cc5-integration` at the time of writing). Fork PR #64
  (`ab92bd28d35`) already made it right after the last rollback ("a rollback leaves it, in the mixed phase and after
  the last rollback alike; keep it while any node runs HCD 2.0 … and delete it at the flag drop"); what it still
  lacks is R11 (10)'s abandoned upgrade: add "or when the upgrade is abandoned for good (runbook section 1, item 6)"
  after "delete it at the flag drop", with the assertion of `DsePreflightTest` on that text. (Whether it
  should also say "and, after the last rollback, while the node may be upgraded again", as the runbook does, is the
  owner's call: its "keep it while any node runs HCD 2.0" does not say what to do then.) (2) The node report's
  `SSTABLE_WITHOUT_TOC` (`NodeInspector.WITHOUT_TOC`): "DSE 6.8.65 does not, and DSE 6.9 was not checked" becomes
  "neither DSE 6.8 nor 6.9 writes it at its start" (A60 Q60.4: the same code in both), and its remedy
  (`withoutTocRemedy`, text and javadoc) names DSE's `Writing entire component DATA` line too, a whole sstable streamed
  with zero-copy having no `TOC.txt` either, without "on DSE 6.8.65"; (3) the javadoc of
  `MetadataCollector.DSE_6_CELL_COUNT_BUCKETS`, "inferred from that failure … DSE's code was not read", cites A60 Q60.1
  and Q60.2; (1) and (2) each with the test that asserts the text. *Option for the owner, not decided (left to this
  work by 3db, see the A60 code round below):* its remedy could add that DSE's `nodetool verify` of the table writes
  the missing `TOC.txt` (A60 Q60.4), a way to clear the warning that was not run on our side.
  *Done 2026-10-20 (the M1 re-run on DSE 6.8.65 with the synced build, locally; L04,
  `collect/local/L04-m1-rerun-6865.md`):* three DSE 6.8.65 nodes on one host (one data center, three racks), the build
  of `dse-to-cc5-integration` at `125c9a2d960` (the synced build plus the code round of 2026-10-20), `RUNBOOK.md` 2.0
  followed by hand, with the lab's data set, a canary and the M1 checks. M1 is reached but for the capture items that
  decision 3bz leaves to the collector's lab (the packet capture and the byte comparison of the handshake messages):
  node 3, upgraded in `DSE_6`, `UN` on both products for 69 minutes, every node `UN` in every node's view in all 54
  samples of 58 minutes; the handshake at 11 with LZ4, the schema freeze, the views, the counts at `ALL` through both
  products, paging and `GROUP BY` across coordinators, LWTs, SAI and hints both ways green; the rollback green (the
  Paxos steps, the restore, DSE's start, the counts, the repair on DSE); the default memtable `TrieMemtableStage2` in
  use (decision 3cb). Beyond M1: a second node upgraded (DSE's hints for an upgraded node converted and delivered), both
  rolled back, then node 3 upgraded and rolled back with `internode_encryption: all`, a rollback with TLS on DSE 6.8
  that the runbook lists as not validated. Four findings for the code: (1) `SSTABLE_WITHOUT_TOC` said that DSE writes
  the missing `TOC.txt`, which DSE 6.8.65 does not, and its remedy missed the usual cause, DSE's zero-copy streaming in
  the repair of section 1 item 6; (2) an upgraded node waits 10 s at every start while two or more other nodes of its
  data center run DSE (`StartupClusterConnectivityChecker`, code of `origin/main-5.0` from HCD-241, not of this work:
  recorded, no change); (3) the `MIXED_PHASE_MARKER` note said "the cluster is in the mixed phase" after the last
  rollback too; (4) sstables written in `DSE_6` carried a cell count histogram of 118 buckets (CASSANDRA-15164) where
  DSE writes 114, and DSE 6.8.65's `nodetool tablehistograms` and insights reporting failed (`Index 115 out of bounds
  for length 115`) after the rollbacks on tables holding sstables of both kinds. 13 runbook items (section 7), proposed
  to the owner as R11 (`collect/REVIEW-ROUND3.md`), with what the run exercised of the header's Validated matrix and Not
  validated list; R9 borne out (in `RUNBOOK.md` 2.0 both quotes stop at `…`, so R9 applies to `RUNBOOK-REFERENCE.md`
  only); R10's checks held, but no drain met a compaction in flight, so its case is still not exercised.
  *Done 2026-10-21 (the next code round: queued items (1) to (3), L04's findings 1, 3 and 4):* fork PR #64, branch
  `dse-to-cc5-s15-m1fixes` from `dse-to-cc5-s14-multidc` (`1c16eebd227`), two commits, merged into
  `dse-to-cc5-s14-multidc` as `1c2f88fcf1e` and into `dse-to-cc5-integration` as `672ee826e0a`; eight review rounds on
  the branch and one on the merge. `ab92bd28d35`, the preflight's texts: `SSTABLES_ONLY` gives the runbook's two
  commands ("run nodetool flush system_schema && nodetool flush system_auth (two commands, one keyspace each) right
  before the tool (runbook section 1, item 0)"); no plan id in any text (`DSE_RELEASE` `accepted; the runbook requires
  the latest DSE 6.8 or 6.9 patch release, which this tool does not check (runbook section 1, "Required DSE release");
  DSE 6.9 is preferred (runbook appendix B)`, a like note for DSE 6.9, its blocking text "(6.9 preferred)" with a remedy
  asking for the latest patch release, the `TDE_COMMITLOG` and `TDE_TABLE` texts "out of scope of this upgrade (runbook
  section 0)" or "clusters without encrypted tables or views (runbook section 0)", `LONE_WRITE_GRANT`'s remedy citing
  "Security first", rule 2), which the tests check in every run of the tool and in the string literals of its sources;
  `INTERNODE_TLS` "the runbook's header (its Validated matrix and its Not validated list)" (on the integration line, in
  the merge, where its per-release check holds the same text); `SSTABLE_WITHOUT_TOC` "(HCD 2.0 writes the missing one
  when it opens them; DSE 6.8.65 does not, and DSE 6.9 was not checked)", naming such sstables (up to 20 per table), its
  remedy naming DSE's zero-copy streaming and its log line when a `ba` or `bb` sstable, the versions whose format
  supports DSE's zero-copy streaming (A16, A22), is among them; `MIXED_PHASE_MARKER` correct in the mixed phase and
  after the last rollback (a rollback leaves the marker; keep it while any node runs HCD 2.0 and delete it at the flag
  drop, as while it exists HCD 2.0 refuses to start on the node with `NONE`; for an empty marker, if HCD 2.0 has not
  started since the drain, section 3b way back 4; DSE does not read it: what L04 proposes for an abandoned upgrade is
  left to R11 (10)). `933a0cb7252`, finding 4: in `DSE_6` (`isDse6SSTableOutput()`, so the tools with a `DSE_6` yaml
  too) the cell count histogram of a new sstable has DSE's 114 buckets, 115 entries on disk, the same offsets as six
  DSE-written sstables of the fixtures (DSE 6.8.65 and 6.9.26); with `NONE`, 118 as before; the partition size histogram
  already matched DSE's (150 buckets), and no other histogram of the stats component has a fixed bucket count (the
  tombstone drop-time histogram carries its own); sstables an earlier build wrote in `DSE_6` keep 118 buckets until a
  compaction rewrites them (R11 (12)). Tests, the gate of decision 3ch, on the branch (JDK 17): 152 unit classes, 2167
  tests: the list is now recorded, `plan/gate-3ch-unit-classes.txt`, for the next rounds (the test classes changed since
  this work's first base, `bd3b5037454`, and so also those the sync with `origin/main-5.0` changed, the SAI vector tests
  among them; those of `io.sstable.metadata` and `tools.dsepreflight`; the DSE-named ones; `ConnectionTest` and
  `ProxyHandlerConnectionsTest`); it holds every DSE unit class, but the previous round's list (152 classes, 1466 tests)
  was not recorded, so the two cannot be compared class by class; run before the last review rounds, whose fixes touched
  only the preflight's texts, its tests and javadocs (the eight test classes of the round's changes ran again on the
  final commits, 147 tests, green): green but `ConnectionTest` and `ProxyHandlerConnectionsTest`, killed by the 480 s
  class timeout as before (green alone: 11 tests in 555 s, 5 in 708 s), and `VectorSiftSmallTest` (one `testCompaction`
  parameter at a recall of 0.97 where it must exceed 0.975, a different parameter each run). The branch changes no
  behaviour of the code that test runs (with `NONE`, `MetadataCollector` builds the 118-bucket histogram as before, and
  the other commit touches only the preflight tool). The base `1c16eebd227`, this work's line before the round (the test
  was not run on `origin/main-5.0`), failed the same way in one of four runs alone, the branch in two of three full runs
  and in both runs alone, a higher rate in these few runs that was not investigated further. Also: the 26 DSE in-JVM
  classes, 47 tests, green (2 skipped by an `Assume`, by design), and `Dse6InternodeTlsPortTest` green. The same gate on
  the merge into `dse-to-cc5-integration`, before its push: 152 unit classes, 2171 tests (4 more from the integration
  line's own preflight tests of its per-release `INTERNODE_TLS` check), green but `ConnectionTest` and
  `ProxyHandlerConnectionsTest`, killed by the class timeout as before (green alone: 11 tests in 566 s, 5 in 708 s), and
  `VectorSiftSmallLegacyTest` (one `testCompaction` case at a recall of 0.97, the same test family, no code it runs
  changed; green alone; not run on the base); the 26 DSE in-JVM classes, 47 tests, green (2 skipped by an `Assume`, by
  design), and `Dse6InternodeTlsPortTest` green. One review round on the merge: five findings, the merge message twice
  and a test javadoc fixed in the merge (`DsePreflightTest` green again after it, 85 tests), `PREFLIGHT.md` and this
  stage's queued items in this docs round. Exceptions to "no stage merges with failing tests": the two `net` class
  timeouts (the classes cannot finish within the class timeout and pass alone) and the SAI vector recall failures, seen
  on the base `1c16eebd227` too (this work's line before the round; not run on `origin/main-5.0`), with no change to the
  code they run with `NONE`.
  *Left of (a):* the owner's answers on R9, R10 and R11 (and on what L04 changes in the header); three answers of the
  round and its review for the owner to confirm: `SSTABLE_WITHOUT_TOC` names at most 20 sstables per table, the finding
  code `MIXED_PHASE_MARKER` stays although its note now covers the state after the last rollback too, and §1's exception
  for the DSE constants of the on-disk half (a finding of the review of this round's docs); the other two parts of the
  A39 review's follow-up 7 (stage 8's javadoc errata, a runbook note on health 0 in DSE's tools), open since 2026-10-04;
  the owner's confirmation of `86abd26f366` (the transaction logs); L03's "Not covered", and the case its write-up
  leaves (a stats file written again after a log's record, R10 (3)); a question for the collector (DSE's source: whether
  a DSE 6.8 or 6.9 patch release other than 6.8.65 and 6.9.26, whose 114 buckets the fixtures show, writes another
  bucket count, and whether DSE's table metrics add histograms up as the code before CASSANDRA-16259 did); a local run
  on DSE 6.9.26 (decision 3bz): whether its zero-copy streaming leaves sstables without `TOC.txt`, as DSE 6.8.65's does,
  and whether it writes the missing `TOC.txt` of an sstable when it opens it; L04's "Not covered", among them (the
  capture items with the collector's lab, the seed case of section 3b step 5, a package install with systemd, the flag
  drop and a full upgrade, several data centers, `dc` and `rack`, DSE 6.9).
  *Update (2026-10-21, the docs round of decisions 3cq to 3cx):* R9, R10 and R11 are approved and made, `RUNBOOK.md`
  version 2.1 (3cq; R11 (13) settled by 3cu); the three answers of the round are confirmed (3cr, 3cs, 3ct); the
  user-facing documents carry no ids (3cv), with `plan/runbook-sources.md` for the sources and check (g) of
  `tools/check-runbook-split.sh` for the rule; the gate list is rebuilt from this work's own test classes, 76 (3cx).
  Left of (a) now (`86abd26f366` confirmed since, 3cy): the three queued changes (above: `MIXED_PHASE_MARKER`'s
  abandoned upgrade, `SSTABLE_WITHOUT_TOC`'s DSE 6.9 and remedy, the histogram constant's javadoc); the owner's approval
  of the runbook corrections (`TOC.txt`, the restore block of section 4 and its undo) after A60 and the docs review
  rounds of 2026-10-21; the other two parts of the A39 review's follow-up 7; L03's "Not covered" and the case its
  write-up leaves (R10 (3) is in the runbook: section 6, `s6-txn`); L04's "Not covered"; and the refresh of the
  code-only view with the general documents (3cw, a separate task).
  *Update (2026-10-21, A60 reviewed, `collect/REVIEW-ROUND3.md`):* the question for the collector on DSE's cell count
  histogram is answered (114 buckets in every DSE 6.8 and 6.9 release; the wrong sums of the table metrics in the
  order that does not throw), and so, from the source, is the local run on DSE 6.9.26 on `TOC.txt` (zero-copy
  streaming never writes it and DSE's start does not add it, in DSE 6.8 and 6.9 alike), which is no longer needed. The
  runbook's `TOC.txt` passages follow A60, for the owner's approval as a correction of R11 (3); the JDK line drafted
  after A60 was withdrawn by 3cz, which removes any JDK for DSE from the runbook, so A60's JDK point is moot. A60's open
  items: the exact text of the JVM's index error, what table loading does after an
  unknown operation name (L03 saw the start refused), which of DSE 6.9.26's two Java-version scripts runs first, and
  DSE's short `TOC.txt` after an extra component's registration on an sstable without one.
  *Done 2026-10-21 (the A60 code round: the three queued items; decision 3db):* fork PRs #65, #66 and #67, branch
  `dse-to-cc5-s15-a60fixes` from `dse-to-cc5-s14-multidc` (`1c2f88fcf1e`), three commits: `e80d67ff11f` (PR #65, the
  texts, merged into `dse-to-cc5-s14-multidc` as `636ce3f06a6`), `ed8f1fc6a4d` (PR #66, the nits of the integration
  merge's review: the remedy's count from `WITHOUT_TOC_LISTED`, javadoc wrapping; merged as `58adf77b1b3`, then into
  `dse-to-cc5-integration` as `51470627a8e`) and `f4be43cff32` (PR #67, a finding of this docs round's review:
  `WITHOUT_TOC`'s javadoc had said its claim was read in DSE's code and not run, where L04 restarted DSE 6.8.65 and saw
  no `TOC.txt` written; now "seen on DSE 6.8.65 … DSE 6.9 from its code only"; merged as `27642b39fc5`, then into
  `dse-to-cc5-integration` as `4fa9b316f2b`); no integration-only text in either merge. Review rounds: on the branch (no
  blocker; three minors and three nits), on the first integration merge (one minor, the `PREFLIGHT.md` rows of this docs
  round, and three nits), on PR #66's commit (two nits), on PR #67's commit (two minors and four nits), and three on
  this docs round (two majors, five minors and eight nits; three minors and five nits; two minors and five nits); all
  resolved but five: three answered (the startup check's log line `see the DSE 6 upgrade runbook, section 1 item 0`,
  `StartupChecks`, keeps its missing comma, as this round changes no server log line, for the owner; `WITHOUT_TOC`'s
  unqualified "neither", below; the log level of DSE's whole-sstable line, A60 review follow-up 5, below), one needing
  no action (PR #67's review: a line at 120 columns) and the build requirement's date, an open point for the owner
  (below; 3dc). `SSTABLE_WITHOUT_TOC`: "(HCD 2.0 writes the missing one when it opens them; neither DSE 6.8 nor DSE 6.9
  writes it at its start)" (A60 Q60.4: the same code in DSE 6.8.65 and 6.9.26; L04 saw it on DSE 6.8.65); its remedy,
  with a `ba` or `bb` sstable among them, says that DSE's zero-copy streaming "writes an sstable without TOC.txt (DSE
  6.8 and 6.9 alike; a partially streamed one also without Filter.db and Digest.crc32)", accepts the partial line in
  "DSE's system.log or its archives" or, "for an sstable streamed whole, ... Writing entire component DATA to <the
  sstable's Data.db file> in system.log, debug.log or their archives", and asks for it "for every such sstable of the
  table (the finding names the first 20; runbook section 1, item 0 lists them all)", as `RUNBOOK.md` section 1 item 0
  does (the last clause from the review; the count built from `WITHOUT_TOC_LISTED` by PR #66, the printed text
  unchanged). DSE's `nodetool verify` is not named in it (left to this work by 3db): the remedy diagnoses and accepts,
  HCD 2.0 writes the file at its first open anyway, and the runbook, which tells the operator to follow the remedy, has
  no such step, so it would become an action no run validated. `WITHOUT_TOC`'s unqualified "neither DSE 6.8 nor DSE 6.9"
  stays (a nit of the merge's review, answered): DSE 6.8.65 was seen leaving the file out at a restart (L04) and the
  code of both releases read (A60), and the operator's texts carry no sources; the javadoc says which half rests on
  what. `MIXED_PHASE_MARKER`: "keep it while any node runs HCD 2.0 and, after the last rollback, while the node may be
  upgraded again (runbook section 4); delete it at the flag drop (runbook section 5, F2) or when the upgrade is
  abandoned for good (runbook section 1, item 6)", the empty marker's pointer to section 3b's way back 4 as before, the
  finding code kept (3cs). The javadoc of `MetadataCollector.DSE_6_CELL_COUNT_BUCKETS` cites A60 Q60.1 (114 buckets in
  each of the 94 releases DSE 6.8.0 to 6.8.66 and 6.9.0 to 6.9.26, CASSANDRA-15164's 118 in none) and Q60.2
  (`TableMetrics.combineHistograms` has no equal-length check: it fails when a shorter histogram follows a longer one;
  in the other order the counts of the sstables between the first one and the first longer histogram are lost, a
  precision from the review). `DsePreflightTest` asserts the texts word for word (82 tests). Tests, the gate of
  decisions 3ch and 3cx, on the branch (JDK 17): the 76 unit classes of `plan/gate-3ch-unit-classes.txt`, 882 tests,
  green but `ConnectionTest` and `ProxyHandlerConnectionsTest`, killed by the 480 s class timeout as before; the 26 DSE
  in-JVM classes, 47 tests, green (2 skipped by an `Assume`, by design); `Dse6InternodeTlsPortTest` green; run on the
  commit before the review's fixes, which touched only the texts, their test and javadocs (`DsePreflightTest` green
  again on each later commit). The same gate on each merge into `dse-to-cc5-integration` before its push: on
  `51470627a8e`, the 76 unit classes, 886 tests (4 more from the integration line's own preflight tests), green but
  `ConnectionTest` and `ProxyHandlerConnectionsTest`, killed by the class timeout as before (green alone: 11 tests in
  562 s, 5 in 708 s), the 26 DSE in-JVM classes, 47 tests, green (2 skipped by an `Assume`, by design),
  `Dse6InternodeTlsPortTest` green; on `4fa9b316f2b`, the 76 unit classes, 886 tests, green but `ConnectionTest` and
  `ProxyHandlerConnectionsTest`, killed by the class timeout as before (green alone: 11 tests in 566 s, 5 in 708 s); the
  26 DSE in-JVM classes, 47 tests, green (2 skipped by an `Assume`, by design), three of them (`DseBatchlogStateTest`,
  `DsePaxosStateTest`, `MixedModeMultiDcPaxosTest`) run again alone: in the full run they could not bind
  `127.0.0.1:7012`, held by an in-JVM test of another checkout on the same machine, and they passed once it was free
  (the two `net` classes alone too); `Dse6InternodeTlsPortTest` green. Exceptions to "no stage merges with failing
  tests": the two `net` class timeouts, as before. No change with `NONE` (the preflight tool is not the server; the
  other change is a javadoc). The review's nit on the level of DSE's `Writing entire component` line (why the runbook
  and the remedy name `debug.log` too) is an open source point of A60's review (follow-up 5), not a question sent now.
  Open for the owner: the build requirement, "the whole DSE 6 compatibility work as of 2026-10-21", is also met by a
  build made earlier that day, before this round, whose preflight prints the older texts that `PREFLIGHT.md` no longer
  describes; whether the runbook should name a later point is a runbook change, for the owner's approval (then the
  reference's list of what the dated builds added, at section 1's "Build requirement", gains this round's texts too).
  *Settled the same day by decision 3dc: the runbook names no build date; the build required is the HCD 2.0 release
  that contains the whole work (`RUNBOOK.md` version 2.2). Left for the release cut: the release's version number
  in the header row and section 1, with how to read it from the tarball.*
  Left of (a): the owner's confirmation of the wording written beyond 3dc; at the release cut, the release's version
  number in the runbook's header and section 1 (3dc); the other two parts of the A39 review's follow-up 7; L03's "Not
  covered" and the case its write-up leaves; L04's "Not covered"; A60's open items; and the refresh of the code-only
  view with the general documents (3cw, a separate task). *The first and the last of these done on 2026-10-22: the
  confirmation by decision 3de (1), the refresh as 3cw records.*
  *Done 2026-10-21 (the A61 code round, after A61; decision 3dd):* fork PR #68, branch `dse-to-cc5-s15-a61fixes` from
  `dse-to-cc5-s14-multidc`, four commits: `258870fd6eb` (`SSTABLE_WITHOUT_TOC`'s remedy looks for both lines in
  "DSE's system.log or its archives" only: "… Writing partial component DATA to <the sstable's Data.db file> (or, for an
  sstable streamed whole, ... Writing entire component DATA to <the sstable's Data.db file>) for every such sstable of
  the table …", the remedy's javadoc citing A61; the EC2 naming WARN of `StartupChecks` ends "(see the DSE 6 upgrade
  runbook, section 1, item 0)", which closes the missing comma left for the owner by the A60 code round, the owner:
  "fix it"; `ClusterAggregate`'s javadoc cites "section 3b, step 3"), `d44b5ea5843` (`checkInternodeTls`'s javadoc
  cites the runbook's header in the form `check-runbook-split.sh` maps), `1df2c5703ed` (the remedy's javadoc:
  `debug.log` holds DEBUG and above, not everything) and `6f43eb04bc2` (the javadoc: the INFO level read in every
  release 6.8.0 to 6.9.26, the missing guard only in 6.8.65 and 6.9.26); merged into `dse-to-cc5-s14-multidc` as
  `1763ce48b8d` and into `dse-to-cc5-integration` as `35d3571d472`, with one conflict, in `checkInternodeTls`'s javadoc,
  resolved by keeping the integration line's version (stage 12b's blocking `INTERNODE_TLS`, which exists only there), so
  `d44b5ea5843` has no effect on that line; then the integration commit `d7e0d3b8434`, the comma in stage 12b's javadoc
  of `NodeInspector.legacyPortRestart` ("section 3b, step 3"). No server text but the EC2 WARN changes; with `NONE`
  nothing changes (the remedy is a text of the preflight tool, the WARN is logged only in `DSE_6`). Tests on the branch
  (JDK 17): `DsePreflightTest` (82), `Dse6StartupChecksTest` (31), `ClusterAggregateTest` (26) green; checkstyle and
  `checkstyle-test` pass; `check-runbook-split.sh` passes. The gate of decisions 3ch and 3cx on the integration merge
  before its push: the 76 unit classes of `plan/gate-3ch-unit-classes.txt`, 886 tests, green but `ConnectionTest` and
  `ProxyHandlerConnectionsTest`, killed by the 480 s class timeout as before and green alone with a longer class
  timeout (11 tests in 566 s, 5 in 708 s); the 26 DSE in-JVM classes, 47 tests, green (2 skipped by an `Assume`, by
  design); `Dse6InternodeTlsPortTest` green; `DseBatchlogStateTest`, `DsePaxosStateTest` and `Dse6InternodeTlsPortTest`
  run again alone after another checkout on the same machine freed `127.0.0.1:7012`; checkstyle and
  `check-runbook-split.sh` pass. Exceptions to "no stage merges with failing tests": the two `net` class timeouts, as
  before. The docs that still named `debug.log` for the whole-sstable line (`RUNBOOK.md` and its reference section 1
  item 0, `PREFLIGHT.md`, `plan/runbook-sources.md`) follow in the docs round of 3dd, the runbook text for the owner's
  approval. A nit of this docs round's review, for the next code round: the javadoc of `withoutTocRemedy` has a line of
  174 columns (`NodeInspector.java:1264` on `dse-to-cc5-integration`, from `6f43eb04bc2`), to reflow at 120. Left of
  (a): the list above, the owner's approval of 3dd's runbook corrections, and that javadoc reflow. *The owner's
  confirmation of the wording written beyond 3dc and the approval of 3dd's runbook corrections came on 2026-10-22
  (decision 3de (1)).*
  *Done 2026-10-22 (the second sync with `main-5.0` and the javadoc reflow; the owner: "let's do both", decision 3de):*
  fork PR #70, branch `dse-to-cc5-sync-main-5.0-2` from `dse-to-cc5-s14-multidc`: the merge `0e02410b8a0` of
  `eolivelli/main-5.0` at `890bab186fb`, CNDB-19778 (the TrieMemtable read path, one commit; `eolivelli/main-5.0` equal
  to `origin/main-5.0`), without conflicts, `conf/cassandra.yaml` keeping `default: inherits: trie_stage2`; then
  `1eea19b1095`, the 174-column line of `withoutTocRemedy`'s javadoc rewrapped at 120 columns (the nit above); merged
  into `dse-to-cc5-s14-multidc` as `9879321f2c8` and into `dse-to-cc5-integration` as `a64baec4b8f`. The merge base with
  `main-5.0` is now `890bab186fb` (it was `de679319333`). The upstream commit copies memtable rows straight to
  `BTreeRow`s in the cell-level `TrieMemtable`, a read path that nodes on the shipped default memtable,
  `TrieMemtableStage2`, do not use; and `BTreeComplexColumn.filter`, used by every memtable, now drops a complex
  deletion not newer than the drop of its column, as sstable reads already did. With `NONE` nothing of this work changes
  (the merge brings upstream code only; the other commit is a javadoc). The gate of decisions 3ch and 3cx on the
  integration merge before its push, green (JDK 17): the 76 unit classes of `plan/gate-3ch-unit-classes.txt` and 9 trie
  and memtable classes (`BTreeRowTest`, `TrieBackedRowTest`, `TrieMemtablePartitionReadTest`, `ColumnFilterRowTest`,
  `TrieBackedComplexColumnTest`, `MemtableQuickTest`, `MemtableThreadedTest`,
  `TrieBackedPartitionMemtableAccountingTest`, `TrieMemtableConfigTest`), 85 classes, 1081 tests (13 skipped: 8 by
  `MemtableThreadedTest`'s `skiplist_sharded` assumption, 5 an ignored reproduction method times the allocation types),
  `ConnectionTest` and `ProxyHandlerConnectionsTest` run alone with a 30-minute class timeout; the 26 DSE in-JVM
  classes, 47 tests (2 long-standing `@Ignore`); `Dse6InternodeTlsPortTest`; the `NONE` invariance in-JVM tests
  `GossipTest`, `MessageForwardingTest` and `NativeMixedVersionTest`; checkstyle. A unit run of four packages
  (`db.rows`, `db.partitions`, `db.memtable`, `db.filter`, 43 classes) was stopped at the owner's request (verbatim: "no
  need to rerun so many tests") after 11 green classes. No M1 re-run on DSE 6.8.65 for this sync (the owner: "skip",
  decision 3de (5)). Left of (a): at the release cut, the release's version number in the runbook's header and section 1
  (3dc); the other two parts of the A39 review's follow-up 7; L03's "Not covered" and the case its write-up leaves;
  L04's "Not covered"; A60's open items. The code-only view was refreshed onto the new merge base on 2026-10-22, with
  decision 3de's documents (3de (6)).
  *Done 2026-10-22 (the third sync with `main-5.0`; the owner: "Please merge latest commits so that the diffs are
  better.", decision 3dg):* fork PR #74, branch `dse-to-cc5-sync-main-5.0-3` from `dse-to-cc5-s14-multidc`: the merge
  `9d1a02c7dbe` of `eolivelli/main-5.0` at `8cccc5f3ed9`, CNDB-19877 (two commits: the OpOrder unlinking that clears the
  next link of an unlinked group, and `Memtable.writeComplete`, with which the trie memtables drop their recycling state
  once a flush's write barrier has expired; `eolivelli/main-5.0` equal to `origin/main-5.0`), without conflicts,
  `conf/cassandra.yaml` and `conf/cassandra_latest.yaml` keeping `default: inherits: trie_stage2`; merged into
  `dse-to-cc5-s14-multidc` as `b82bd7f4b32` and into `dse-to-cc5-integration` as `74fa381df81`. The merge base with
  `main-5.0` is now `8cccc5f3ed9` (it was `890bab186fb`). Unlike the previous sync's read-path change, this one reaches
  every node: every OpOrder and every flush, and with the shipped default memtable, `TrieMemtableStage2`, the drop of
  the recycling state on every flush; it changes memory and garbage collection only, in every mode. With `NONE` nothing
  of this work changes (the merge brings upstream code only). The gate of decisions 3ch and 3cx on the integration merge
  before its push, green (JDK 17): the 76 unit classes of `plan/gate-3ch-unit-classes.txt`, the 9 trie and memtable
  classes of the second sync and the 4 test classes of CNDB-19877 (`OpOrderTest`, `StopRecyclingTest`,
  `MemoryAllocationStrategyTest`, `CellReuseTest`), 89 classes, 1100 tests (13 skipped, as before), `ConnectionTest` and
  `ProxyHandlerConnectionsTest` run alone with a 30-minute class timeout; the burn test `LongOpOrderTest` (five
  minutes); the 26 DSE in-JVM classes, 47 tests (2 long-standing `@Ignore`); `Dse6InternodeTlsPortTest`; the `NONE`
  invariance in-JVM tests `GossipTest`, `MessageForwardingTest` and `NativeMixedVersionTest`; checkstyle. No
  package-wide run. No M1 re-run on DSE 6.8.65 is owed for this sync (the owner: "skip", 3dg), although the reason
  recorded for skipping it after the second sync (3de (5)) does not hold for this one. The code-only view (fork PR #45)
  was refreshed the same day onto the new merge base, at the owner's request (3dg); its documents predate this note, and
  its next refresh brings it.
  *Done 2026-10-27 (the fourth sync with `main-5.0`, before the patches of `plan/patches.md` are cut, its section 4;
  decision 3dn, recorded 2026-10-28):* fork PR #76, branch `dse-to-cc5-sync-main-5.0-4` from `dse-to-cc5-s14-multidc`:
  the merge `ef94b32c54` of `eolivelli/main-5.0` at `b8bdd16490` (CNDB-19552; ten commits, among them HCD-632, DB-1314
  and CNDB-19234; `eolivelli/main-5.0` equal to `origin/main-5.0`), whose one conflict, in `BatchlogManager`
  (DB-1314), was in the imports only, both kept; then four follow-ups: `cead8062d3` (`Dse6ReadGuardTest` passes
  `OptimizerOptions.NONE` to `RowFilter`, a compile break of CNDB-19234), `988f3daf26` (the in-JVM harness drops HCD
  1.2's `enable_uuid_sstable_identifiers` before setting the new name, HCD-632), `886aade568` (`DseBatchlogReplayTest`
  asserts DB-1314's replay meters on DSE 6 batches) and `70e73478bd` (in `DSE_6` `DseReadGuard` refuses a read that
  carries SAI optimizer options, CNDB-19234: option (a) of `plan/patches.md` 7.2.1, confirmed by the owner, 3do;
  message `DSE 6 compatibility mode: an SAI optimizer option is not available while the upgrade from DSE 6 is in
  progress; run the query once internode_compatibility_mode is NONE on every node`, count `read with an SAI optimizer
  option`). CNDB-19234's own check runs first and refuses with its generic message ("SAI optimizer options are not
  supported in clusters below DS 20.", uncounted) whenever the node has a connection pool below `VERSION_DS_20`; the
  guard covers a DSE 6 peer with no pool yet, and a cluster still in `DSE_6` after every node is upgraded. Merged into
  `dse-to-cc5-s14-multidc` as `7821686b8e` and into `dse-to-cc5-integration` as `04c8b7a9e5`. The merge base with
  `main-5.0` is now `b8bdd16490` (it was `8cccc5f3ed9`). Four review rounds. The gate on the sync branch, with the merge
  and its follow-ups, green (JDK 17): 87 unit classes (the 76 of `plan/gate-3ch-unit-classes.txt` and 11 of the merged
  areas, `ConfigCompatibilityTest`, `YamlConfigurationLoaderTest`, `OptimizerOptionsTest` and `RowFilterTest` among
  them), 1060 tests; the 26 DSE in-JVM classes; `Dse6DialectSmokeTest`'s new test; `Dse6InternodeTlsPortTest`; the
  `NONE` invariance in-JVM tests `GossipTest`, `MessageForwardingTest` and `NativeMixedVersionTest`; checkstyle. Three
  in-JVM classes first failed on ports held by another session's tests and passed when run again. The runbook (A.8,
  both files) names the new refusal, its count, and the generic message that may come first, approved by the upgrade
  owner on 2026-10-28 (3do); `OVERVIEW.md` §8's counts are measured again (151 main files, +21,478/−539; 478 test files,
  +49,761/−290; measured again after P02's fixes, 3do: 151, +21,493/−539; 479, +49,977/−290; and after the split of the
  `compatstatus` tests, 3dp: 479 test files, +50,050/−290; and after P03's fixes, 3dq: 151, +21,499/−540; 480,
  +50,280/−290; and after P04's fixes, 3dr: 151, +21,587/−540; 480, +50,654/−290). No M1 re-run on DSE 6.8.65 is owed
  for this sync (the owner: "Skip", 3do). The facts the owner had for the decision: at version 11 the `RowFilter`
  serializer writes nothing for `OptimizerOptions.NONE`, so the bytes sent to DSE 6 are unchanged
  (`V11SerializationAuditTest` pins them), and a read with options is refused in `DSE_6`; DB-1314 adds two meters,
  HCD-632 yaml aliases; but CNDB-19892's trie fixes, CNDB-5741's and CNDB-19756's metrics, CNDB-19912 (the shard count
  of UCS) and the Guava and Jackson upgrades reach every node, not through what is sent to DSE. The code-only view was
  not refreshed.
* **(b) Collection (runs on the owner's team's machines, decision 3bz; a source questionnaire to the collector, simple
  form like Q46/Q47, only for what is easier to answer from DSE's code):**
  * DSE's TDE layout: system keys and their files (`system_key_directory`: A16 Q16.05 and A17 place it in
    `cassandra.yaml`, A09 Q09.02 in `dse.yaml`: to confirm which file holds it; the key file line, A16 Q16.05 and
    A17); which file holds `transparent_data_encryption_options`, or both, and with what meaning (A16 Q16.05:
    `cassandra.yaml`; A09 Q09.02 lists it in `dse.yaml` for sstable encryption; `TDE_COMMITLOG` reads DSE's
    `cassandra.yaml` only, and must read `dse.yaml` too if the answer says so); the key providers (local file, KMIP:
    `com.datastax.bdp.cassandra.crypto.LocalFileSystemKeyProviderFactory`, `KmipKeyProviderFactory`), the `dse.yaml`
    options (`system_info_encryption`, `kmip_hosts`, `config_encryption_active`), commit log and hints encryption (the
    header parameters `encCipher`, `encKeyAlias`, `encIV`);
  * the compressor class names a DSE 6.8/6.9 schema can hold for an encrypted table: A16 (confirmed in
    `REVIEW-ROUND2.md`) gives `org.apache.cassandra.io.compress.Encryptor`, the class HCD 2.0 also has; whether the
    older names `EncryptingLZ4Compressor`, `EncryptingDeflateCompressor` and `EncryptingSnappyCompressor` can still be
    stored (tables created on older DSE releases) and how DSE maps them to `Encryptor` is not known: to collect, with
    their fully qualified class names (their package is not known here) and the option keys of each;
  * which sstable components and which other files DSE encrypts per format (`bb` data, partition index and
    statistics, A16; SAI index files of an encrypted table; commit log segments; hints files; system tables with
    `system_info_encryption`).
* **(c) Compatibility (code audit and tests in this tree, after the sync):**
  * HCD 2.0 reads DSE-encrypted `bb` sstables in place (data, index and metadata components) and writes encrypted
    `bb` sstables in `DSE_6` mode that DSE reads back after a rollback;
  * HCD 2.0 knows only `Encryptor`: a schema mapping (or a refusal with a clear text) for DSE's `Encrypting*` names if
    the collection finds they can occur; the key provider factory alias from DSE's
    `com.datastax.bdp.cassandra.crypto.LocalFileSystemKeyProviderFactory` to
    `org.apache.cassandra.crypto.LocalFileSystemKeyProviderFactory` (`REVIEW-ROUND2.md`, A16); KMIP: no KMIP
    provider in this tree or in `origin/main-5.0` as of 2026-10-07; *decided (decision 3x): unsupported (runbook §0)
    until the separate initiative lands it on `main-5.0` and the sync brings it; this project does not implement it*;
  * key file and system key compatibility: same line format (`<cipher>:<strength>:<base64>`, A16), the paths HCD 2.0
    reads them from (on `origin/main-5.0` the system key directory comes from the system property
    `cassandra.system_key_directory`, default `/etc/cassandra/conf`, not from `cassandra.yaml`), the key aliases
    stored in sstables, commit log segments and hints files;
  * DSE's encrypted commit log segments replayed at the first start and DSE's encrypted hints files converted
    (decision 3l), with the configuration HCD 2.0 needs for DSE's keys: on `origin/main-5.0` commit log and hints
    encryption use Apache's `transparent_data_encryption_options` with its `JKSKeyProvider`, a different key model
    from DSE's system keys;
  * behaviour in `DSE_6` mode and after the flag drop (whether `NONE` rewrites or keeps DSE's encrypted files as they
    are; `nodetool upgradesstables` on encrypted tables);
  * rollback with encrypted sstables written by HCD 2.0 (DSE must read them with its own key providers), and with
    HCD 2.0's encrypted commit log and hints left behind (removed by runbook §4 today).
* **(d) Preflight (`dsepreflight`, stage 12b):** `TDE_TABLE` and `TDE_COMMITLOG` turn from blocking findings into
  checks: encrypted tables detected and listed, every key they need readable at the path HCD 2.0 expects (as the
  user HCD 2.0 runs as), the key providers supported; a block only for what (c) finds unsupported.
* **(e) Runbook:** the steps for keys (copy or keep the key files, permissions, the `cassandra.yaml` settings HCD 2.0
  needs for them, in the preflight's "Settings to carry"), §0's TDE limitation and the header's scope restated, §4
  with encrypted files.
* **(f) Lab:** encrypted tables (and commit log encryption) on DSE 6.8.65 and DSE 6.9.26, both run locally on the
  owner's team's machines, in its own lab as DSE 6.8.65's M1–M5 ran (decision 3bz), not by the collector: M1–M5 with
  encrypted tables, the rollback included (encrypted sstables written by HCD 2.0 read by DSE), and the flag drop.
  Possible tooling: a separate private repository, `cassandra-tde-testing`, a TDE benchmark project that already
  installs DSE 6.8.65 with encryption.

Duration: the local runs for (b), with a source questionnaire to the collector if needed; 6 to 10 engineer-days for (a)
and (c) to (e), to refine after the sync and the collection, plus the lab rounds.
Gate: the sync green (suites and M1 as in (a)); the TDE tests of (c) green; M1–M5 and the rollback green with
encrypted tables on 6.8.65 and 6.9.26; the owner lifts decision 3i.

## 3. Order, parallelism, total

```
S0 fixtures ──┬── S1 flag ── S2 checks ── S6 handshake ── S7 codec+audit ── S8 gossip+M1 ── S9 guards ──┐
              ├── S3 nodes import  (any time after S0, independent)                                     │
              ├── S4 auth/index    (any time after S0, independent)                                     │
              ├── S5 harness       (needs only S1; must precede S6's in-JVM test)                       │
              └── S10 rollback fixtures (after S1; before S11)                                          │
  ┌─────────────────────────────────────────────────────────────────────────────────────────────────────┘
  ├── S12b preflight tool (after S9; before S12, whose preflight uses it)
  ├── S11 lab M2–M5 (Q41, Q42) ── S12 runbook, first version (one data center) ── S13 Docker tests (collector)
  └── S14 several data centers and scale: Q43 collection now, in parallel; audit, tools, runbook, lab after S12
        └── S15 sync with origin/main-5.0, then TDE in the upgrade (after S14, owner 2026-10-07)
```

Sequential path: S0 → S1 → S2 → S5 → S6 → S7 → S8 → S9 → S11 → S12 ≈ 33 engineer-days on this machine, plus S12b (4 to 6
days, delivered) before S12: that is the first version, for one data center. Then S14 (10 to 14 engineer-days after S12,
plus the two-DC lab rounds) and S13 by the collector in the private repository (the one-DC specification after S12, the
two-DC scenario after S14's gate). Then S15 (owner, 2026-10-07: after S14): the sync with the latest `origin/main-5.0`,
then TDE (6 to 10 engineer-days plus the local TDE runs and lab rounds, decision 3bz, and a source questionnaire to the
collector if needed). S3, S4, S10 (≈ 6 days) interleave while waiting for reviews or the collector's lab runs. Total ≈
50 engineer-days with S12b and S14, ≈ 58 with S15, plus the collector's rounds.
The collector is needed at S0 (6.9.26 commit log and hints fixtures, one playbook run), S8 (M1 on 6.9.26), S11 (M2–M5 on
6.9.26: Q39–Q41, then Q42 with M4 and the replica placement and seed checks the first version needs), S12b (the 6.9.26
run), S14 (Q43 now, the two-DC lab after S12), S15 (a source questionnaire only if needed, decision 3bz: the TDE
collection and lab run locally) and S13; each is a Q/A round like Q30/Q31.

## 4. Test plan summary

| Level | Where | Runs on | Stages |
|---|---|---|---|
| Unit, golden bytes and fixtures | `test/unit/.../dsecompat/`, `net/`, `nodes/`, `auth/`, `schema/`, `db/commitlog/` | every PR, `ant testsome` | 1–4, 6–10 |
| `NONE` invariance | existing unit tests of touched packages + `MessageForwardingTest`, `GossipTest`, `NativeMixedVersionTest`, `upgrade/*` but the tests that need upstream Cassandra 4.0 or 4.1 dtest jars (decision 3co) | every PR | all |
| In-JVM mixed dialect | `test/distributed/.../dsecompat/`, H(v11) dtest jar | every PR touching `net/`, `gms/`, `db/` serializers; CI target `test-jvm-dtest-dse` | 5–9 |
| Lab, 6.8.65 (this machine) | lab repository playbooks (`upgrade-node.yml`, `capture-handshake.yml`, `verify.yml`, canary, rollback) | at M1, M2–M5 | 8, 11 |
| Lab, 6.9.26 (collector) | same playbooks, Q32/Q33 | after each milestone here | 8, 11 |
| Soak | canary for 24 h mixed | once before M4 | 11 |
| Docker upgrade tests | private HCD repository, coded by the collector from our specification | after stage 12 | 13 |
| In-JVM and lab, two data centers | `test/distributed/.../dsecompat/` two-DC tests; the collector's two-DC 6.9.26 lab (Q43, then its lab round) | after stage 12 | 14 |
| Unit, in-JVM and lab, TDE | DSE-encrypted fixtures and `DSE_6` tests after the sync; encrypted tables in the 6.8.65 and 6.9.26 labs, the rollback included | after stage 14 | 15 |

What is deliberately **not** tested: streaming and repair with DSE peers (refused by design),
schema exchange across the dialect (none by design), DSE-only features (removed before the
upgrade). Compression inside one data center is validated with `all` (M1); until stage 14, several data centers
(`internode_compression: dc` across them included), internode TLS and clusters larger than the labs' three nodes are
not; until stage 15, encrypted (TDE) tables are not.

## 5. Decisions taken at review (2026-09-25)

1. DSE-peer detection at startup uses an explicit marker file written by the automation and by
   the first `DSE_6` start, not a release-version heuristic (stage 2).
2. DS-only read features towards a mixed cluster fail fast in `DSE_6` mode; no silent replica
   exclusion (stage 7).
3. DDL is refused in `DSE_6` mode, not merely warned about (stage 9).
3c. (2026-09-26) Filtered/indexed reads above CL ONE are accepted during the mixed phase with DSE 6's own
   pre-CASSANDRA-19018 semantics (runbook note), not refused.
3d. (2026-09-26) The RLAC table-`extensions` check warns until the RLAC keys are known (Q33.02), then refuses on them.
   *Applied 2026-09-28:* the only key is `DSE_RLACA`; it refuses the start; other keys are listed in one INFO line
   (stage 9 `0d922b57c0`, PR #30).
3e. (2026-09-26) Adding or replacing a node is refused while any peer speaks the pre-4.0 dialect (runbook note).
3g. (2026-09-27) The runbook is the product deliverable: production operators do not use the lab playbooks, which
   only automate our tests. Every operational step is written as a detailed manual procedure (exact commands,
   checks before and after, expected output, what to do on a deviation, how to undo), kept in sync with the
   matching lab playbook step. First items: disable NodeSync on every DSE node before the first upgrade; per-node
   upgrade; rollback, including restoring `system` and `system_schema` from the upgrade snapshot; the flag drop;
   rebuilding `system_auth.resource_role_permissons_index` from `role_permissions` after the last NONE restart
   (decision: runbook step, not a startup backfill); the mandatory repair after the flag drop.
   *Superseded (2026-12-01, decision 3fn): each upgraded node fills the reverse index itself at its first start with
   `NONE`; the runbook step is a wait, not a copy.*
3f. (2026-09-26, found in lab M1) DSE stores `GRANT MODIFY` as `UPDATE` + `TRUNCATE`: the pair maps to `MODIFY`; a
   single one is dropped with a warning and listed (startup, `compatstatus`, runbook preflight), never widened.
   Delivered in stage 4 (`403eda0ae7`): data resources only; every mode (DSE's rows outlive the flag, a deliberate
   NONE change for rows holding DSE names, plain rows byte-identical); in `DSE_6` GRANT MODIFY writes DSE's form
   and REVOKE MODIFY removes DSE's names (`SECURITY.md` §2). Lab question: DSE's exact storage on GRANT/REVOKE
   MODIFY for tables, keyspaces and MBeans; `GRANT ALL` in `DSE_6` also writes `UNMASK`/`SELECT_MASKED`, which DSE
   lacks: delivered in stage 9 (in `DSE_6` they are not written, an explicit grant is refused); the lone-grant scan runs
   inside stage 9's `Dse6AccessControlCheck`. *Superseded in part (2026-12-01, decision 3fn): in `DSE_6` a grant of
   `MODIFY` writes the name `MODIFY`; the lone grants are warned about, not listed (no `compatstatus` line).*
3b. (2026-09-25, after the stage 4 review) DSE access controls that would grant access if ignored
   (`RESTRICT`, row-level access control) make the node refuse to start in `DSE_6` mode (stage 9);
   documented in `SECURITY.md` and in the first section of the runbook (stage 12).
3h. (2026-09-28) The SAI on-disk version is pinned for the whole upgrade and enforced: in `DSE_6` a node refuses to
   start unless `-Dcassandra.sai.latest.version` is the version of the cluster's DSE release (6.8 → `aa`,
   6.9 → `ca`), derived from the `4.0.0.<build>` releases in `nodes/local` and the saved peers, or `aa`/`ca` set
   explicitly when no release is stored (stage 9 `Dse6SaiVersionPin`; `RUNBOOK.md` §2). Details confirmed by the
   owner the same day:
   * stored releases of more than one DSE version refuse the start, and so does a known 6.8/6.9 release next to an
     unrecognised DSE 6 release (for example a peer row still at 6.0.12): the upgrade requires one DSE release
     across the cluster, and the check cannot tell which version an unrecognised release writes;
   * three-digit builds map like four-digit ones: `4.0.0.68x` → DSE 6.8 (`aa`), `4.0.0.69x` → DSE 6.9 (`ca`),
     following DSE's release numbering (`4.0.0.678` = 6.7.8); any other build is unrecognised.
   Override `ignore_sai_version_pin` (warns at every start) for one start only, e.g. a stale peer row.
   *Superseded (2026-12-02, decision 3fq, P09's rework): no pin, no startup check, no override property; the storage
   mode `DSE_6_8` or `DSE_6_9` selects `aa` or `ca`, and nothing checks it against the stored DSE releases.*
3j. (2026-09-28) **Only DSE core (the Cassandra workload) is in scope.** DSE Search (Solr), DSE Graph, DSE Analytics
   (Spark, Hive), DSEFS and CFS, and Advanced Replication are not supported by HCD 2.0 and never will be. Any trace of
   them blocks the upgrade twice: the preflight tool fails on it (stage 12b), and a node in `DSE_6` mode refuses to
   start when it finds one (stage 9 follow-up), instead of today's behaviour of loading a Solr index as a no-op index
   with a warning. Traces (A36), even when empty:
   * workloads: anything but `Cassandra` or `Unknown` in the `workloads` of `nodes/local` or any `nodes/peers` entry,
     `graph = true`, or a legacy `workload` other than `Cassandra`/`Unknown` (`Unknown` is DSE's placeholder, which it
     may keep for a peer already upgraded);
   * Search: a `system_schema.indexes` class `com.datastax.bdp.search.solr.*` (and the older
     `com.datastax.bdp.cassandra.index.solr.*`), `solr.data/` in a data directory (not `solr_admin`: DSE core creates it
     on every node, see below);
   * Graph: a keyspace with a non-null `graph_engine`;
   * Analytics and DSEFS: the keyspaces `dse_analytics`, `HiveMetaStore`, `dsefs` (or the name in
     `dsefs_options.keyspace_name`), `cfs`, `cfs_archive`;
   * Advanced Replication: the `dse_advrep` keyspace.
   A name relocated by `dse.yaml` (`dsefs_options.keyspace_name`, `solr_data_dir`, the Advanced Replication directory)
   is seen only by the preflight tool: the node does not read `dse.yaml`.
   DSE core's own keyspaces are not traces and load as today: `dse_system`, `dse_system_local`, `dse_security`,
   `dse_perf`, `dse_leases`, `dse_insights`, `dse_insights_local`, `dse_audit`, and `solr_admin`. (Lab 6.8.65, a
   Cassandra-only cluster that never ran Search or Analytics, has both `solr_admin` and `dse_leases`; so does the
   6.9.26 schema of A27.) The refusal names each trace and what to do on DSE first (drop the search indexes and delete
   the `solr.data` directories, migrate and drop the graph, Analytics, DSEFS/CFS and Advanced Replication keyspaces,
   restart the Search, Analytics and Graph nodes as plain Cassandra nodes while the others are up).
   *Delivered* in stage 9 `28cd0363b4` (`Dse6NonCoreTraces`, umbrella `f586fb156f`): one grouped refusal after the
   schema load; a Solr index class is also refused by the index manager in `DSE_6` (no more no-op loading); override
   `-Dcassandra.internode_compatibility_mode.ignore_dse_peer_workloads=true` covers stale `nodes/peers` entries (or an
   unreadable file) only, warns at every start; `compatstatus` line `Non-core DSE traces`. Lab 6.8.65: `none`, node
   started. *Confirmed by the owner (2026-09-28):* `solr_admin` and DSE's placeholder workload `Unknown`
   are not traces, and the only override covers stale `nodes/peers` entries.
   *Update (2026-11-19, decision 3fd):* ANN workloads and tables with vector columns, which DSE 6.9 alone has, are out
   of scope of the upgrade too (the owner: "we decided to NOT support ANN workloads for upgrades from DSE 6.9 (the only
   version that has the vector indexes) to HCD 2.0"); the preflight blocks on them (`VECTOR_COLUMN`), with no refusal
   at a node's start.
3k. (2026-10-03) **SAI queries coordinated by DSE must work during the mixed phase**, and **DSE 6.9 is the target
   release** (6.8 is not of interest; no DSE 6.9 tarball for our lab: our 6.8.65 cluster is the development lab, and
   every milestone is validated on 6.9.26 by the collector on their lab with our build and playbooks). Per A38, DSE falls back to the plain range read when a live node gossips no DSE version; the
   stage 8 investigation must make DSE see upgraded nodes as non-DSE, or the runbook sets
   `-Ddse.disable_endpoint_group_range_reads=true` on DSE nodes before the first upgrade.
3l. (2026-10-03) **HCD 2.0 replays the DSE hints files it finds when a node switches** (reverses "DSE hints files
   are never read", stage 10): at the first `DSE_6` start of an upgraded node, its DSE hints files (`*-v*.hints`,
   decodable at DSE's messaging version, `DseHintsContentTest`) are converted and dispatched to their targets
   (upgraded nodes and DSE nodes alike), so the writes a node missed while it was down for its switch arrive within
   minutes instead of at the repair after the flag drop. Hints for an endpoint no longer in the ring, for a table that
   no longer exists, or past their TTL are dropped and counted; the DSE files are deleted only after their hints are
   converted (a failure keeps the file and refuses nothing). The lab stops deleting them after the switch.
   *Delivered* in stage 10 `ed736e0955..d1ee5394d6` (`DseHintsConverter`, umbrella `9eb2063496`): at the hints dispatch
   start in `DSE_6`, each DSE file is decoded at the DSE 6.8 layout (both record CRCs checked); live hints for a peer
   in the ring and a known table go into one fsynced `-2.hints` file for the same host, handed to the dispatch after
   the DSE file (the commit point) and its companions are deleted; any failure keeps the DSE file, WARNs and retries at
   the next start (disk errors kept away from the disk failure policy). NONE unchanged; the stage 10 "left in place
   unread" WARN is gone. A file with a corrupt record is kept whole (owner's call; the reviewer suggested converting
   the records before a cut). Tests: `DseHintsConversionTest` (45), in-JVM `Dse6HintsConversionTest` (206 fixture hints
   delivered to the HCD 1.2 peer at 11). Rollback consequence: converted hints pending at a rollback are lost with
   `*-2.hints`, so the runbook drains hints before a rollback. **Lab 6.8.65 (2026-10-03, lab `ed17343`):** DSE node 1
   held hints for upgraded node 3 and for DSE node 2 (down); at its switch it converted both files (582 hints, 0
   dropped, 0 left in place) and delivered them 11 s later, 600 rows through every node at ONE; a rollback of node 1
   refused while hints were pending for a down node, then drained and completed; a further regression converted 880
   hints, 0 dropped. Lab playbooks: `upgrade-cluster.yml` keeps DSE hints files and checks their conversion (refuses
   hints dropped for a host not in the ring or an unknown table unless `-e lab_accept_dropped_hints=true`);
   `rollback-node.yml` drains hints first and refuses unsafe states.
3m. (2026-10-03) **Preflight tool policies** (stage 12b, confirmed by the owner):
   * proxy grants (`PROXY.LOGIN`, `PROXY.EXECUTE`) and `search/…` grants **warn**, they do not block: DSE grants proxy
     rights to the creator of every role automatically, so blocking would block every cluster;
   * `authentication_options.scheme_permissions: true` in `dse.yaml` **blocks**: HCD 2.0 ignores scheme grants, so a
     role DSE keeps out could log in (same reasoning as 3b);
   * transparent data encryption enabled in DSE's `cassandra.yaml` **blocks** (decision 3i); TDE support is a follow-up
     once the TDE work on `main-5.0` is done;
   * a peer counts as already upgraded only when it runs this build's major release (5.x); any other non-DSE release
     blocks (`PEER_RELEASE`);
   * **a table data directory whose sstables lack a `TOC.txt` file is only a warning, not a blocking finding**: the
     tool reads the components it needs without the TOC and never writes one; the operator should check why the TOC
     is missing (an interrupted copy or restore) before upgrading that node.
3n. (2026-10-03) **Lab policy:** `upgrade-cluster.yml` refuses to continue when the converted DSE hints of a node
   include hints dropped for an unknown (dropped) table or for a host not in the ring (`-e lab_accept_dropped_hints=true`
   overrides); expired hints are accepted. In production the same hints are lost writes that a repair of the affected
   tables restores (runbook §3b step 4).
3i. (2026-09-28) Encrypted (TDE) tables are out of scope until the known TDE bugs of `main-5.0` are fixed; the
   upgrade applies to clusters without TDE tables (`RUNBOOK.md` §0).
   *Update (2026-10-07, owner):* the known TDE issues are fixed on `origin/main-5.0`; TDE support becomes stage 15
   (after stage 14), which starts with the sync with `origin/main-5.0`. The decision stands until stage 15's gate.
   *Update (2026-10-20, decision 3ck):* TDE (stage 15 (b) to (f)) is parked; the decision stands.
   *Update (2026-10-22, decision 3dd):* out of scope of the first version (the owner's scope of 2026-10-21); it stays
   where it is, not scheduled.
3o. (2026-10-03) **`paxos_variant` is pinned to v1** (owner): DSE has no Paxos v2, so every upgraded node runs exactly
   `v1` for the whole mixed phase, and after the flag drop until DSE's Paxos state has expired (runbook §5; a rule of
   the runbook, not enforced in `NONE`). `DSE_6` refuses every other variant at startup and at runtime, including
   `v1_without_linearizable_reads_or_rejected_writes` (owner, same day; stage 9 `50512c56c3`): with it a SERIAL read
   still completes the rounds its quorum sees but proposes nothing, so it does not fence a proposal accepted by a
   minority it did not hear from, and LWTs are not linearizable against DSE. Repair is not changed to treat DSE's
   proposals as serial rounds.
3p. (2026-10-04) **A schema change run through a DSE node during the mixed phase is a documented known limitation**
   (owner): DSE cannot be changed, so it is not prevented; no new detection code (no stage 9 watch, no preflight
   baseline option). The existing signals stay and the runbook names them: the `schema push (ignored)` count and WARN
   on upgraded nodes, and P9 against the DSE schema version written down before the first node. Runbook §0, §1 item 5
   and P9 (A39 Q39.03 showed the effects of a `CREATE TABLE` with one upgraded node).
3q. (2026-10-05) **First version for one data center** (owner): stage 12 delivers the runbook and the release
   validated on one data center with three racks, one node each (both labs), on 6.8.65 and, once M2–M5 are green there
   (Q41, Q42), on 6.9.26. The first version is for the owner's team to review and never goes to production, so the
   preflight tool has no gate on several data centers; runbook §0 says so. Stage 14 lifts the data-center limit and
   validates the procedure at scale (tens to hundreds of nodes); its collection with the collector starts now, in
   parallel (Q43; READY 2026-10-06 and sent now that Q42 is wrapped up, owner decision 2026-10-05), its code and lab
   come after stage 12.
3r. (2026-10-05) **`AGENTS.md` stays** (owner), replacing the 2026-09-25 decision to delete it in the final commit;
   its third line now says that it holds the collector's standing rules for the project.
3s. (2026-10-05) **Racks** (owner): both labs already run three racks, one node each (the collector's 6.9.26 lab:
   `nodetool status` in A30-v2 and A39; our 6.8.65 lab: `lab/test-env/scripts/gen-inventory.sh:42-59` and
   `collect/answers/captures/m5b-6865-paxos-tool/m5b-b-hcd-restart.txt:8-10`). Q42 adds a check that DSE and HCD 2.0
   place replicas identically with several racks (`nodetool getendpoints` for at least 20 sample keys of dedicated
   `NetworkTopologyStrategy` and `SimpleStrategy` keyspaces with replication factor 1 and 2, created on a fresh
   cluster before its preflight, through a DSE node and an upgraded node: the data set's replication factor 3 on three
   nodes cannot show a difference; and a source question on DSE's `NetworkTopologyStrategy` placement); stage 14
   repeats it across data centers.
3t. (2026-10-05) **Serial reads under contention keep the upstream answer** (owner): HCD is converging to Apache
   Cassandra 5 and then trunk, so HCD 2.0 keeps the upstream behaviour and does not mimic DSE. Under Paxos v1
   contention, a `SERIAL` read coordinated by HCD 2.0 can fail with `WriteTimeout` (write type `CAS`) on native
   protocol V4, or `CAS_WRITE_UNKNOWN` on V5, where DSE answers `ReadTimeout` (`StorageProxy.java:1126-1127`,
   `:2349-2354`, `ErrorMessage.java:379-381` at `c0a51a67db`; seen at A41's first M3 run). In every case the client
   gets an error and no data. No fork change converts it; runbook §0 lists it among the known limitations. (DSE's
   `ReadTimeout` is what its coordinators answered in the labs; its code for this case has not been read.)
3u. (2026-10-07) **TLS fix in the first version; EC2 legacy naming documented and warned** (owner, after the A45
   review): the code of A45 follow-up 7 moves from stage 14 into stage 12b, so that internode TLS needs no DSE-side
   restart: in `DSE_6` mode an upgraded node with internode encryption also listens with TLS on `ssl_storage_port`
   (every DSE 6 node dials it there) and dials each DSE node on the port its release listens on (`ssl_storage_port`
   below DSE 6.9.7, `storage_port` from 6.9.7), so one configuration serves DSE 6.8 and 6.9 (carry
   `server_encryption_options` and `ssl_storage_port`, `legacy_ssl_storage_port_enabled: false`, nothing on DSE);
   `NONE` stays upstream. Internode TLS stays "not validated in the lab" until Q44. EC2: the runbook tells every
   `Ec2Snitch`/`Ec2MultiRegionSnitch` cluster to set `ec2_naming_scheme=legacy` and carry `dc_suffix`; the preflight
   warns `EC2_NAMING`, and a `DSE_6` node on the standard names logs a WARN at startup (not a refusal: the data center
   and rack checks already refuse it). EC2 is not validated in the lab.
3v. (2026-10-07) **EC2 snitch matching stays narrow** (owner, answering the stage 12b note): `EC2_NAMING` and the
   `DSE_6` startup WARN take a snitch for `Ec2Snitch` or `Ec2MultiRegionSnitch` only by its simple class name or in the
   `org.apache.cassandra.locator` package; a class of the same name in another package is not treated as an EC2 snitch
   (nothing says how it names data centers; runbook §1 item 0 tells the operator to check it). The deviation from A45
   §3 ("package prefix ignored") noted at stage 12b's delivery is accepted; no change.
3w. (2026-10-07) **Required DSE release: the latest 6.8 or 6.9 patch release, in the docs only** (owner, answering
   A47 follow-up 2), verbatim: "require latest DSE version, only in docs. it is already expected that the cluster to be
   upgraded has the latest version of 6.8, 6.9 whatever it will be at that time. mention those version in the docs.
   no need to make a preflight check for the version". `RUNBOOK.md` (header, §0, §1 "Required DSE release", order of
   work step 0, P3) requires the latest DSE 6.8 or 6.9 patch release at the time of the upgrade: as of this version
   DSE 6.8.66 and 6.9.26 (the newest tags of A47); validated in the labs on 6.8.65 and 6.9.26; DSE is upgraded to that
   release first, with DSE's own procedure. No preflight check (no release gate and no `HINT_WINDOW` warning, A47
   follow-up 2(a) dropped). The required releases have the persistent hint window (6.8.65+, 6.9.23+), so the runbook's
   hint text by release collapses to that case, with one note that older releases are out of scope and why (no
   persistent window: a DSE node never stops writing hints for an upgraded node that is up); the hints-directory check
   stays as a general check at each gate of step 7 and after a rollback; `hint_window_persistent_enabled: false` on DSE
   is removed at the DSE rolling restart of §1. Dropped as unnecessary: the collector paste counting
   `getEarliestHintForHost` per tag (A47 follow-up 3) and the lab run on a release without the window (A47 follow-up
   4).
3x. (2026-10-07) **KMIP unsupported for now** (owner), verbatim: "mark it as unsupported for now. the feature will
   come from rebasing on latest origin/main-5.0 when it is supported". A separate initiative adds KMIP to HCD 2.0
   (`main-5.0`) on its own branch; this project gets it through stage 15's sync and does not implement it. Runbook §0
   (and the header's scope): a DSE cluster that uses a KMIP key provider for TDE is not supported in this version
   (TDE as a whole is already out of scope, decision 3i).
   *Update (2026-10-22, decision 3dd):* out of scope of the first version (the owner's scope of 2026-10-21); it stays
   where it is, not scheduled. The user-facing documents say "out of scope of this version" for KMIP.
3y. (2026-10-07) **Stage 15's sync is a merge, with no 6.9.26 lab re-run** (owner), verbatim: "no need to re-run. I
   think that you can merge, because rebasing all the patches will be a pain". Stage 15 (a) merges `origin/main-5.0`
   into `dse-to-cc5-integration` (and into the stage branches that need it) instead of rebasing the stage branches;
   the collector does not re-run M1 or other milestones on 6.9.26 after the sync.
3z. (2026-10-07) **No lab run on DSE 6.8.66 for the first version** (owner, answering stage 15's open question),
   verbatim: "6.8.65 is enough". The runbook requires the latest 6.8 patch release (6.8.66 as of this version,
   decision 3w), and the labs validate the 6.8 line on 6.8.65 only: no 6.8.66 lab run is planned for the first
   version. `RUNBOOK.md` keeps 6.8.66 under "Not validated" and says that no lab run on it is planned.
3aa. (2026-10-08) **First version of the runbook approved** (owner), verbatim: "the first version of the runbook is
good now, please mark it as done, and continue on the next stage". Stage 12 is done; work continues with stage 14
(several data centers and large clusters).
3ab. (2026-10-08) **A rollback with internode TLS on DSE 6.9: documented in the runbook, no code** (owner, answering
   the A44 review's finding), verbatim: "I prefer options b and c, to be documented in the runbook, option a seems a
   hack, that will be hard to maintain in the future". After a rollback with internode TLS on DSE 6.9.26 (DSE's
   `enable_legacy_ssl_storage_port: false`, its shipped value), the other DSE nodes kept dialing the rolled-back node's
   `ssl_storage_port`, where it no longer listens, and saw it `DN` until each of them was restarted
   (`collect/REVIEW-ROUND3.md`, A44 §6). The options:
   (a) *rejected:* a code workaround in HCD 2.0, such as gossiping a distinctive version marker so that DSE notices the
   change at the rollback;
   (b) with internode TLS (`internode_encryption` other than `none`) on DSE 6.9.7+, set `enable_legacy_ssl_storage_port:
   true` (under `server_encryption_options` in DSE's `cassandra.yaml`) on every DSE node, with a rolling restart,
   before the first upgrade; a rolled-back node then also listens on `ssl_storage_port`;
   (c) after a rollback without (b), restart the other DSE nodes one at a time until every node sees the rolled-back
   node `UN`.
   `RUNBOOK.md`: (b) a strongly recommended step of §1 (with the DSE restarts of its order of work, step 2b; HCD 2.0's
   settings unchanged); (c) in §4 when the rolled-back node starts DSE, with its client port kept closed until every
   node sees it `UN` (`start_native_transport: false` for that start where its `cassandra.yaml` has the line, otherwise
   `nodetool disablebinary` right after the start; an addition proposed to the owner with the options: without it,
   every request the node coordinates fails), then `nodetool enablebinary`; the symptom in §6; internode TLS validated
   in one data center in the header and §0. The preflight's `INTERNODE_TLS` text ("not validated", "change nothing on
   DSE") changes in the next code round (A44 follow-up 3). *Update (2026-10-08, decision 3am):* changed; both phrases
   are gone from the tool.
3ac. (2026-10-08) **The rollback's client port confirmed; the NodeSync flag off on every replicated table, DSE's own
   included; regular repairs after the upgrade** (owner, answering the addition proposed with decision 3ab and the A44
   review's follow-up 4), verbatim: on the rollback additions T0 (the rolled-back DSE started with
   `start_native_transport: false`) and T1 (`nodetool disablebinary`), "sounds good"; on NodeSync, "yes, we should write
   in the runbook to turn off NodeSync, if it is not supported. or is it partially supported? in the sense that the new
   HCD code will work, simply ignoring the flag?". The answer: partly, in that sense. HCD 2.0 has no NodeSync service; it
   tolerates the flag and ignores it: `nodesync` is one of the obsolete table options it accepts (`TableAttributes`), a
   `CREATE TABLE` with it warns `The unsupported 'nodesync' table option was ignored.` (`CreateTableStatement`), the
   `nodesync` column of `system_schema.tables` and `views` is kept (`SchemaKeyspace`), so DSE's maps stay in the schema
   unused, `BtiFormat` and `StatsMetadata` read the NodeSync metadata of DSE's sstables, and its repair covers every
   table whatever the flag (F3). The NodeSync service must stay off during the upgrade (DSE cannot send
   `READS.NODESYNC` to an upgraded node, `DseGossipStates`; runbook §1 item 3, unchanged). DSE's repair skips every
   table whose flag is on (runbook §1 item 6), and NodeSync validates only flagged tables, so the flag is turned off on
   DSE too, on the user tables **and** on the tables of DSE's replicated keyspaces (DSE accepted it on all 25 of a fresh
   6.9.26 cluster and kept it across a rolling restart; only raising `gc_grace_seconds` was refused, on
   `system_traces`; A44 §1), so that the full repair before the first node covers every table and the time limit
   counts from that repair for all of them. After the upgrade nothing replaces NodeSync: the operator schedules regular
   repairs on HCD 2.0, whose repair ignores the flag. `RUNBOOK.md`: §1 item 6 (HCD 2.0 and the flag; the `ALTER`
   statements generated from `system_schema` for every flagged table outside the `LocalStrategy` keyspaces, the check
   that no flag is left on, the `parent_repair_history` check at `ALL` extended to DSE's tables, what to do if an
   `ALTER` is refused or does not stick; `gc_grace_seconds` of DSE's tables unchanged), the order of work, "The
   procedure in brief", §0 (an abandoned upgrade), §4 "Time limit", §5 "NodeSync after the upgrade", appendix B; T0 and
   T1 of §4 marked confirmed. The lab's `rollback-node.yml` implements neither T0 nor T1 (a lab follow-up).
   *Update (2026-10-08):* the lab's master (`264ac25`) implements T0, T1 and T3 (`rollback-node.yml -e
   lab_rollback_client_port_closed=true`; T2 stays with the operator); run twice, on DSE 6.8.65 without TLS (the case of
   §4 did not apply, the steps ran as a rehearsal). The runbook's sentence that T0, T1 and T3 were not run changes with
   its multi-DC revision.
3ad. (2026-10-08) **DSE's legacy TLS port required with internode TLS on DSE 6.9.7+** (owner, answering the A48
   review's follow-up 2, put to the owner as "Make (b) required for TLS clusters on DSE 6.9.7+?"), verbatim: "okay".
   Option (b) of decision 3ab becomes required: with `server_encryption_options.internode_encryption` other than `none`
   on DSE 6.9.7+ (6.9.26, the required release), set `enable_legacy_ssl_storage_port: true` on every DSE node, applied
   at the rolling restart of runbook §1's order of work, step 2b, before the first upgrade (A48 §1: with it, every node
   saw the rolled-back node `UN` 22 s after the end of the lab's rollback, with no failed request; without it, the
   rollback of the only upgraded node cut that node off until every other DSE node was restarted, A44 §6).
   `RUNBOOK.md`: "required" where it said "strongly recommended" or "recommended" ("The procedure in brief", §0, §1 and
   appendix A.11), and added to the header, §3b step 3, §4 and §6; a check by hand in §1 and in §3a P3 (the preflight
   does not check the setting); §4's T0 to T3 remain as the recovery when (b) was not applied (internode encryption
   turned on later without the setting, or the step skipped). For the next code round (preflight, `INTERNODE_TLS` in
   `NodeInspector`): on DSE 6.9.7+ with internode encryption on and `enable_legacy_ssl_storage_port` `false` or absent,
   either a blocking finding or a stronger warning that names this decision (the owner decides which); with it, the A44
   review's follow-up 3 (the text "not validated in the lab in this version" and the remedy "change nothing on DSE"
   replaced; the test strings of `DsePreflightTest` follow). *Update (2026-10-08):* the owner chose the blocking
   finding (decision 3am), done in that code round with A44 follow-up 3; the runbook's check by hand stays as a
   cross-check.
3ae. (2026-10-08) **T2's two-minute wait accepted** (owner, answering the A48 review's follow-up 3), verbatim: "it's
   fine, but why?". The answer given then: in A48 the DSE node needed up to about 75 s to learn the rolled-back node's
   real version and move from port 7001 to 7000 (precisely: it showed the node `UN` at the first check, at most 75 s
   after the node's gossip generation, and was later seen dialing 7000; whether gossip or a handshake gave it the
   version is inferred, A48 §3, facts 3 and 4); checking earlier would make the operator restart a DSE node that was
   about to recover on its own, and a restart costs availability; two minutes cover that bound, with margin. It rests on
   one run; the next lab round (Q50 section 2) measures it again. `RUNBOOK.md` §4 T2: the wait without the "pending"
   mark, with this reason next to it.
   *Superseded (2026-10-09, decision 3an):* T2 has no fixed wait any more; it is a rolling restart of the other DSE
   nodes behind a health gate with a stop-and-report timeout. The two-minute wait is gone from the runbook.
3af. (2026-10-08) **The DSE restarts after the last rollback with (b) only when refusals appear** (owner, answering the
   A48 review's follow-up 4), verbatim: "okay". After the last rollback with DSE's legacy TLS port, the runbook restarts
   every DSE node, the rolled-back ones included, one at a time, only if the repair on DSE fails with `Some nodes
   involved in repair are on an incompatible major version` or a DSE node logs `Group <x> does not support messaging
   version <x>`, not in every case (conditional, as runbook §4 already said). `RUNBOOK.md` §4: the "pending" mark
   removed. The next lab round (Q50 section 1) checks whether those refusals appear.
   *Superseded (2026-10-09, decision 3ao):* A50 saw the refusals without those texts; every DSE node is now restarted
   after the last rollback in every case, before any repair or other operation.
3ag. (2026-10-08) **The two-DC lab on small VMs** (owner, answering question 1 of the stage 14 audit's section 7),
   verbatim: "use small VMs, this is a functional test, not load test". Option A of the audit's section 6: the
   collector's host runs the topology of that section, two data centers of three nodes (in each a rack of two nodes and
   a rack of one) and the tools box, on node VMs and a tools box small enough to fit with a margin (A44's captures:
   19084 to 25594 MiB available with the VMs off). The lab (master `264ac25` of the lab repository) sizes them at 2048
   MB per node and 1024 MB for the tools box, about 13 GB in all; the canary stays light. A 2048 MB VM reports 1963 MB
   (`free -m`); the roles' memory assertion (heap plus a reserve for off-heap memory, at most the VM's memory) keeps its
   form, with the reserve, 2048 MB so far, a lab setting lowered to 1280 MB for these VMs: heaps of 531 MB (a first run
   with 1024 MB, heaps of 787 MB, and the preflight tool at its default heap of 512 MB had DSE killed by the kernel's
   OOM killer on all six nodes; the tool now runs with 256 MB). Load and heap sizes close to production are not the aim
   of this lab (decision 3ak).
   *Update (2026-10-08):* the lab's reserve confirmed by the owner, verbatim: "ok". The 2048 MB reserve of the roles'
   memory assertion is a lab variable: unchanged (2048 MB) by default, 1280 MB in the two-DC lab, with a floor of 1024
   MB.
3ah. (2026-10-08) **`internode_compression: dc` and `internode_encryption: dc` across data centers: lab only** (owner,
   answering question 2 of the audit's section 7), verbatim: "lab only". No HCD 1.2 stand-in that accepts version 11
   inbound is built: `Dse6GossipTest.hcd12PeerAtTheDialectJoinsDse6Nodes` stays `@Ignore`d, and stage 14's gate item
   "the in-JVM two-DC tests green" no longer includes items 8 and 9 of the audit (compression and TLS by data center);
   the two-DC lab covers them (`dc` compression across data centers, TLS with `dc` and `rack`).
3ai. (2026-10-08) **`system_auth` on `NetworkTopologyStrategy` with replicas in every data center: required for a
   cluster with several data centers** (owner, answering question 3 of the audit's section 7), verbatim: "required". The
   question named `system_auth`, and `system_distributed` and `system_traces` in parentheses; the answer is taken to
   cover the three. The multi-DC revision of the runbook makes it a precondition before the first node, with the `ALTER
   KEYSPACE` and the repair of those keyspaces on every node that must follow it (an `ALTER` moves no data); the stage 9
   check of DSE's access controls then reads `system_auth` at `LOCAL_QUORUM` from replicas of the node's own data
   center. DSE's own replicated keyspaces (`dse_security`, `dse_leases`, `dse_perf` and the others a cluster has) follow
   DSE's guidance for several data centers; the lab alters them the same way. Not applied to the runbook yet: its
   one-data-center limitation stays until the two-DC lab gate (audit section 5 lists the change). One data center needs
   no change.
   *Update (2026-10-08):* the reading confirmed by the owner, verbatim: "ok". `NetworkTopologyStrategy` with replicas
   in every data center is required for `system_auth`, `system_distributed` and `system_traces` alike, in a cluster
   with several data centers.
3aj. (2026-10-08) **The upgrade order across data centers: one data center at a time** (owner, answering question 4 of
   the audit's section 7), verbatim: "one DC at a time". How many nodes may be upgraded at once was not answered: one
   node at a time, as the runbook does today, stays the rule. Our reading, not part of the answer: inside a data center
   the seeds go last (stage 14), and which data center goes first is the operator's choice; the lab upgrades `dc2`
   first, then `dc1`, so that a rollback of a `dc2` node runs while `dc1` is still DSE, and `upgrade-cluster.yml`
   refuses a plan that would start a data center while another is partly upgraded. Consequence for the hints (audit item
   10): this order is the worst case named there, every DSE node of the data centers still on DSE holding its hints for
   the nodes of the upgraded data center until it is upgraded itself (about three hours of them per node at most, the
   persistent window).
3ak. (2026-10-08) **Scale testing deferred; the stage 14 gate is the story end to end at small scale** (owner, answering
   question 5 of the audit's section 7), verbatim: "we will think later to testing a scale, once the team agrees on the
   design we will have access to cloud VMs, but we have to demonstrate that this story works well end to end at small
   scale". Stage 14's gate becomes the story end to end on two data centers of three nodes (the collector's DSE 6.9.26
   lab, decision 3ag): the lab milestones of the stage, the whole upgrade, a rollback, the flag drop and its repair,
   with zero failed canary requests and no wrong read (only the node being switched may be unavailable), compression and
   TLS by data center in the lab (decision 3ah), plus the in-JVM tests (without items 8 and 9) and the owner's review of
   the multi-DC runbook sections (the gate paragraph of stage 14 has it in full). The scale items of the audit (17,
   gossip and handshakes with hundreds of peers; 19, the time per node against `gc_grace_seconds` on a large cluster;
   the aggregate's time over real reports) wait until cloud VMs are available, after the team agrees on the design; no
   synthetic benchmark is written now. *Update (2026-10-22, decision 3dd):* out of scope of the first version (the
   owner's scope of 2026-10-21); the scale part stays where it is, not scheduled.
3al. (2026-10-08) **DSE's handshake ERROR lines at a rollback: expected** (owner, answering the observation of the
   two-DC development run on DSE 6.8.65, `HISTORY.md` 2026-10-08), verbatim: "ok". At each rollback the rolled-back DSE
   node logs one ERROR `Unexpected error while negotiating internode protocol handshake` (DSE's
   `InboundHandshakeHandler`) per upgraded peer: each upgraded node first dials it with the 4.0 handshake, as it did
   while the node ran HCD 2.0, before it reconnects at version 11 (two-DC run on our DSE 6.8.65 lab, build
   `dse-to-cc5-integration` `bb5e2c6c93`: no request failed; A48 section 2 on DSE 6.9.26, one other node upgraded: one
   such line on the rolled-back node, `handshake_errors=1` in the lab's `m1-logs`, and none in A48 section 1, where no
   node ran HCD 2.0 after the rollback). `RUNBOOK.md`: §4, after the restore and start, "What to expect in the logs at
   DSE's start" lists them as expected (one per upgraded node, on the rolled-back node only); the log checks that ruled
   out every such ERROR (§3b step 5, the gate of step 7, the check after a rollback in §4) now except them; §6 has a
   row for the line. The lab's `m1-logs` still counts them as `handshake_errors` (a lab follow-up: accept them on a node
   rolled back to DSE, one per upgraded peer).
3am. (2026-10-08) **The preflight's `INTERNODE_TLS` blocks a missing DSE legacy TLS port on DSE 6.9.7+** (owner,
   answering the choice decision 3ad left open, "a blocking finding or a stronger warning"), verbatim: "A blocking
   finding". In `dsepreflight`'s node mode, `INTERNODE_TLS` is blocking when DSE's `cassandra.yaml` has
   `server_encryption_options.internode_encryption` other than `none`, the release `nodes/local` records is DSE 6.9.7 or
   later (read with the parser of DSE build numbers the TLS ports and the SAI pin use), and
   `enable_legacy_ssl_storage_port` is not set to a value DSE reads as true (`false`, empty, absent, or anything else);
   the node is then `BLOCKED` (exit 1) and the aggregate is not `READY` (`NODE_BLOCKED` names the node and the code).
   The key is read as DSE reads a boolean (`true`, `yes` or `on`, in any case, quoted or not). It stays a warning with
   the settings to carry when the key is set to a value DSE reads as true (with a check that DSE was restarted since),
   on DSE 6.8 (no key: DSE needs no TLS change), on DSE 6.9.0 to 6.9.6 (no key either: the release predates the key and
   the required 6.9 release, and the key is required after DSE's own upgrade to it) and for a release whose ports the
   tool does not know; on DSE 6.8 and 6.9.0 to 6.9.6, a key present in the file is to be removed, since DSE refuses a
   `cassandra.yaml` key it does not have (A18 Q18.05); no finding with `internode_encryption: none`. The texts no longer
   say "not validated in the lab in this version" (they say where internode TLS is validated: one data center; DSE
   6.9.26 with `all`, `rack` and `dc` and one upgraded node, `rack` with two; DSE 6.8.65 with `all` and one upgraded
   node) nor "change nothing on DSE" (A44 follow-up 3); the blocking remedy starts "set enable_legacy_ssl_storage_port:
   true on every DSE node (required, runbook section 1, "Internode TLS on DSE 6.9")", then says to change the key's line
   or add it and how the DSE nodes that lacked it take it (a restart of each, one at a time, with P1 between them and an
   `ss -tln` check, before the first upgrade, or, in the mixed phase, after reporting to the upgrade owner). The
   aggregate's warning for DSE nodes that differ in their TLS settings is kept. Code: stage 12b,
   `dse-to-cc5-s12b-preflight`, merged into `dse-to-cc5-integration`. `RUNBOOK.md`: §1 "Internode TLS on DSE 6.9" (the
   preflight blocks; the check by hand stays as a cross-check, since the tool reads DSE's file and not what the running
   DSE uses), §3a P3, §3b step 3, §0, "The procedure in brief", the header, the build requirement,
   appendix B (a row for `INTERNODE_TLS`) and appendix A.11 (the finding by release, the texts, and an earlier build's
   warning).
3an. (2026-10-09) **T2: a health-gated rolling restart of the other DSE nodes, with a stop-and-report timeout and no
   fixed wait** (owner, answering the A50 review's follow-up 2, which proposed that T2, after the first DSE node's
   restart, wait three minutes after it shows every node `UN` before restarting any other DSE node that still shows the
   rolled-back node `DN`), verbatim: "this is fine for the lab, but 3 minutes it's not a magic number. how does it
   translate into the runbook?". The answer given then, which the owner's next answer (decision 3ao, "b: always") makes
   the design: with decision 3ao every DSE node is restarted after the last rollback anyway, so no fixed wait is needed
   to avoid an unnecessary restart. T2 (runbook §4, the recovery when DSE's legacy TLS port was not applied) becomes an
   ordinary health-gated rolling restart of the other DSE nodes, one at a time: restart the next DSE node ("Stopping a
   node": drain, restart); wait until it shows every node `UN` (the rolled-back node included) and every other node
   shows it `UN` (`nodetool status` from each node, every 10 s); only then the next node. The only number is a
   stop-and-report timeout per gate, 10 minutes, chosen far above what the labs measured (63 to 77 s from the lab's
   restart command for a restarted DSE node to show every node `UN`, A44 and A50; 3 min 3 s from the first restart
   command until the other DSE node recovered by itself, A50 §2, which is not a condition of the gate), so that a
   healthy cluster never reaches it: a safety bound, not a tuning value; waiting longer is cheap for the rolled-back
   node, since T1 keeps its clients off and the other replicas carry the load (but a DSE node that shows both the
   restarting node and the rolled-back node down fails the requests it coordinates on their shared ranges until the gate
   is met, A50 §2 fact 6: the runbook says so and asks for a report before the 10 minutes if such failures go on).
   Supersedes decision 3ae's two-minute wait and the three-minute wait the A50 review proposed; both are removed from
   the runbook. Our reading of the design, not part of the answer: T2 starts with one check, not a wait, once the
   rolled-back node shows itself `UN` (if every node already shows it `UN`, nothing is restarted), then restarts every
   other DSE node, also one that recovers by its turn (the same rule in every rollback; after the last rollback it would
   be restarted anyway). In a rollback that is not the last, that check can come before a DSE node that would recover by
   itself has done so (A48's recovered within about 75 s of the rolled-back node's DSE start), so T2 may restart DSE
   nodes for nothing there, and each restart can fail requests on a DSE node that still shows the rolled-back node `DN`:
   accepted for one rule without a timing judgement, and written so in the runbook. The 10 minutes are counted from
   `systemctl restart dse`; the runbook's other bounds of §4 (an upgraded node that does not show the rolled-back node
   `UN`; a DSE node still showing it `DN` with the legacy port, which sends the operator to §6) use the same value
   instead of the earlier 5 minutes. The lab questionnaires keep exact timings, for measurement. `RUNBOOK.md`: §4 (the
   restart gate, defined once and used by T2 and by decision 3ao's restart; T2 rewritten; the lab paragraph), "The
   procedure in brief", §0, §6, the header.
   *Update (2026-10-10, decisions 3av and 3aw):* the gate also waits for the restarted DSE node's client port (3av);
   T2 restarts only the DSE nodes that still show the rolled-back node `DN` at their turn, in one data center too (3aw).
3ao. (2026-10-09) **After the last rollback, a health-gated rolling restart of every DSE node, always** (owner,
   answering the A50 review's follow-up 3, which asked whether, after the last rollback with DSE's legacy TLS port,
   every DSE node is restarted (a) only on a sign of refusal, (b) in every case, or (c) when a DSE node has an
   established connection to another DSE node's `ssl_storage_port`), verbatim: "b: always". Supersedes decision 3af
   (restarts only when refusals appear). After the last rollback, the one after which no node runs HCD 2.0 any more,
   with internode TLS on DSE 6.9, every DSE node, the rolled-back nodes included, is restarted one at a time behind
   decision 3an's gate and timeout, before any repair, before NodeSync is turned back on, and before any other
   operation. Reason (A50 §1): with DSE's legacy TLS port, DSE nodes can keep connections on `ssl_storage_port` to the
   rolled-back node, refuse messages to it as if it still ran HCD 2.0 (`Cannot write message READS.NODESYNC … to legacy
   node`), and fail repairs; the restarts cleared all of it. Without the legacy port, T0 to T3 apply first, then this
   restart too. How they combine (our wording, the simpler safe one): every DSE node must restart once after the last
   rolled-back node started DSE; a DSE node that T2 restarted in that rollback counts, so after a T2 that restarted
   every other DSE node only the last rolled-back node is left, and it goes last (as in A50, where it was the only one;
   whether the order matters is not known). The hints check of the runbook's restore may go on during these restarts (a
   DSE node keeps its hints files across a restart: expected, not checked). Scope: internode TLS on DSE 6.9, the case
   asked; the refusals depend on the version DSE stores for a peer and the port is only their visible sign with TLS, so
   the last rollback on DSE 6.9 without internode TLS is listed as not validated (no lab ran the repair on DSE or
   NodeSync after it), and a failure or refusal line after any last rollback is reported (a question for the owner:
   whether the restart should apply there too). A rollback that is not the last (another node still on HCD 2.0) keeps T0
   to T3 where they apply and no full restart; if the remaining upgraded nodes are rolled back later, the full restart
   follows the rollback that leaves no node on HCD 2.0, and after a new upgrade and a new rollback of every node it is
   done again. The repair step of the A50 review stays (every command exits 0, a failed one rerun whole, every node `UN`
   in every view first); a failure or a `Cannot write message <verb> … to legacy node` line after the restarts is
   reported to the upgrade owner. `RUNBOOK.md`: §4 (a paragraph after T3: what the last rollback is, the restart, its
   reason; "Time limit" and the restore point to it), "The procedure in brief", §0 (internode TLS, a schema change on
   DSE), §1 ("Why", item 6's abandoned upgrade), §6, the header. Lab follow-up, listed and not implemented: the lab's
   `rollback-node.yml` (T0, T1 and T3 at its master `264ac25`, T2 with the operator; its header comment still describes
   T2 as the restarts of the DSE nodes that show the node `DN`, to be updated to the restart gate) and a future step for
   the full DSE restart after the last rollback.
3ap. (2026-10-09) **The runbook's one-data-center limitation stays until the two-DC round with TLS and the rollback's
   Paxos steps is reviewed** (owner, answering the A49 review's follow-up 1, which asked whether to lift the limitation
   (a) now, for clusters without internode TLS, with the rollback's `LOCAL_SERIAL` path not validated, or (b) after the
   next two-DC round has run B1, the rollback's `LOCAL_SERIAL` path, and B2, internode TLS between data centers),
   verbatim: "wait for TLS checks, let's run them now". Option (b): `RUNBOOK.md` keeps its limitation (unchanged); the
   multi-DC revision written out in the stage 14 audit's section 8 is applied in its variant (b), in one step, once the
   round (Q51) is answered and reviewed, with what it shows.
   *Update (2026-10-10, decision 3au):* the limitation is lifted: `RUNBOOK.md` 1.1 covers one or more data centers,
   with the items A51 did not run listed as not validated.
3aq. (2026-10-09) **`prefer_local` reconnection: lab only** (owner, answering the A49 review's follow-up 3, "Lab only
   (as for 8 and 9), or kept in the in-JVM gate?", with our recommendation "lab only, listed 'not validated' until a lab
   with two addresses per node runs it"), verbatim: "yes". Stage 14's gate item "the in-JVM two-DC tests green" no
   longer includes the `prefer_local` reconnection (nor, as before, audit items 8 and 9: decision 3ah); it stays in the
   "not validated" list of the runbook's multi-DC revision (audit section 8.8; today's `RUNBOOK.md` does not list it)
   until a lab with two addresses per node runs it (no lab round plans it).
3ar. (2026-10-09) **Two rules for several data centers: a data center with a rolled-back node is finished first; no
   upgrade step while a data center is down** (owner, answering the two rules the A49 review proposed in the audit's
   section 8, "finish a DC that had a rollback before moving on" and "no upgrade step while a DC is down"), verbatim:
   "yes". After a rollback, the data center of the rolled-back node is finished (the node upgraded again, or the data
   center's other upgraded nodes rolled back) before any node of another data center is upgraded. Our reading, not put
   to the owner: the re-upgrade of a node rolled back in a data center already finished is allowed while another data
   center is partly upgraded, and nothing else is upgraded until it is done. No upgrade step is made while a data center
   is down or unreachable (its nodes `DN` in `nodetool status`); wait until every node of every data center is `UN`,
   then check the hints. Both are now decided: the audit's section 8 drops its *(our proposal)* marks on them. The lab's
   `upgrade-cluster.yml` already refuses a plan that starts a data center while another is partly upgraded (decision
   3aj); `RUNBOOK.md` takes the rules with the multi-DC revision (decision 3ap).
3as. (2026-10-09) **The next two-DC round: B1 and B2, with the cheap extras** (owner, answering the A49 review's
   follow-up 2 on the round's scope, verbatim: "run them now", given with decision 3ap; nothing else was answered). Our
   reading, the round's design (Q51; developed on our DSE 6.8.65 lab first): the core is B1, the rollback's Paxos steps
   (runbook §4 steps 5 and 6, as written: `dsepreflight --paxos-rollback` before the restore, the `SERIAL` and
   `LOCAL_SERIAL` reads through a DSE node of the rolled-back node's data center) on two data centers, with open rounds
   made as at M5 in a keyspace written at `LOCAL_SERIAL` and one written at `SERIAL` (a value a quorum accepted, a
   proposal of the rolled-back node alone, and a proposal of its pre-upgrade snapshot), checked per data center after
   the rollback; and B2, internode TLS between data centers, `dc` first, then `all` if the collector's time allows, with
   DSE's legacy TLS port on (decision 3ad) and HCD 2.0's `legacy_ssl_storage_port_enabled: false`. The rollback runs
   while `dc2` is partly upgraded, so that a DSE node of `dc2` coordinates its `LOCAL_SERIAL` reads. Added because they
   are cheap in the same run: the canary at `QUORUM` and at `EACH_QUORUM` (two more canary instances, conditional
   updates at `SERIAL`), a capture on the rolled-back node at its DSE start (which peer dials with which handshake: the
   per-peer attribution of decision 3al's ERROR lines, A49 follow-up 9), and a capture in `dc2` during the forwarding
   check while a DSE node of `dc2` can forward to upgraded ones (DSE's forwarder towards an upgraded target, A49 §5;
   intra-DC traffic is plain under `dc`). Deferred to a later round: M2 and M3 across data centers beyond the canaries,
   the placement check on keyspaces of replication factor 1 and 2, the seeds test, the held hints per DSE node at each
   gate (A49 follow-up 9, the audit's test 7), and the golden bytes of DSE's `FWD_TO` (sent across data centers, so
   encrypted under `dc` and `all`: they need a round without internode TLS). Of B2 as A49 and the stage 14 gate define
   it (`dc`, then `rack`, a rollback, through the flag drop), the round runs `dc` and then `all`, each with a rollback
   (`all` also encrypts inside a data center, so the rolled-back node's own data center is encrypted too, which `dc`
   does not cover), but neither `rack` across data centers nor `dc1`'s upgrade and the flag drop with internode TLS:
   they stay open. Whether decision 3ap's revision may be applied with this partial B2 (those items then listed "not
   validated"), or waits for a round with them, is a question for the owner. The A49 review's follow-up 4 (which DSE
   nodes T2 restarts with `internode_encryption: dc`) was answered the same day: decision 3at.
3at. (2026-10-09) **T2 with `internode_encryption: dc`: restart only the DSE nodes that see the rolled-back node `DN`**
   (owner, answering the A49 review's follow-up 4, "with `internode_encryption: dc`, only the DSE nodes of the other
   data centers encrypt towards a rolled-back node; whether T2 should restart only those"), verbatim: "let's restart the
   fewer number of nodes possible, because in theory it is less disruptive". After a rollback that is not the last, T2
   (runbook §4, the recovery when DSE's legacy TLS port was not applied) checks every DSE node's view of the rolled-back
   node (`nodetool status` on each) once the rolled-back node shows itself `UN`, and restarts, one at a time behind
   decision 3an's restart gate, only the DSE nodes that show it `DN`; each one's view is read again just before its
   turn, and a node that shows it `UN` by then is not restarted (our reading of "the fewer number of nodes possible").
   The rule is the observation, not the theory: in theory, with `dc`, those are the DSE nodes of the other data centers,
   which reach the rolled-back node over TLS, while the DSE nodes of its own data center talk to it in plain on
   `storage_port` and are not affected; the runbook says "typically the DSE nodes of the other data centers" as the
   expectation, and a DSE node of the same data center that shows it `DN` is restarted too (and reported). For several
   data centers this narrows T2 as decision 3an worded it (every other DSE node, also one that recovers by its turn) to
   the nodes seen `DN` at that check. Whether the same narrowing applies to T2 in one data center (the runbook's T2
   today, which restarts every other DSE node once any shows the node `DN`) was not asked: a question for the owner; the
   runbook's one-DC T2 stays as it is. Decision 3ao (every DSE node restarted after the last rollback, with or without
   the legacy port) is unchanged. Q51 checks the theory on DSE 6.9.26: at a `dc` rollback without DSE's legacy port, the
   view of every DSE node per data center, and the restart of only those that show the node `DN` (expected: the `dc1`
   DSE nodes `DN`, the `dc2` DSE node `UN` without a restart; a `dc2` DSE node `DN` is report and continue, and
   restarted too). The lab: `rollback-node.yml -e lab_rollback_t2=true` (with `lab_rollback_client_port_closed=true`)
   does that, with a gate stricter than decision 3an's: it also waits for the restarted node's client port (DSE startup
   complete; the lab run of 2026-10-09 saw a write time out through a DSE coordinator whose forwarder showed `UN` while
   its start went on: a question for the owner, whether the runbook's gate should wait for it too). `RUNBOOK.md`:
   unchanged until the multi-DC revision (audit section 8.6 has the text).
   *Update (2026-10-10, decisions 3aw and 3ax):* extended to every topology (3aw), with a DSE node of another data
   center restarted first when one shows the node `DN` (3ax); `RUNBOOK.md` 1.1 §4 T2 has the rule.
3au. (2026-10-10) **The multi-DC revision applied now, with the items not run listed "not validated"** (owner,
   answering the A51 review's follow-up 1, "Apply the multi-DC revision now, listing `all` across DCs on 6.9, `rack`,
   and the second DC's upgrade and flag drop under TLS as not validated?"), verbatim: "yes". The stage 14 audit's
   section 8, variant (b) with A51's results, is applied to `RUNBOOK.md` in one step: version 1.1, one or more data
   centers, validated on DSE 6.9.26 without internode TLS (A49) and with `internode_encryption: dc` (A51), with our DSE
   6.8.65 runs as development runs (decision 3k); internode TLS `all` across data centers on DSE 6.9, `rack` across data
   centers, the second data center's upgrade and the flag drop under internode TLS, and the rest of A51 §5's list are in
   the header's "Not validated" list, each marked where it applies. The runbook stays "Not for production" (decision
   3q); stage 14's gate item "the multi-DC runbook sections reviewed by the owner" stays open (the owner reviews 1.1).
   Supersedes the limitation kept by decision 3ap.
3av. (2026-10-10) **The restart gate also waits for the restarted DSE node's client port** (owner, answering the A51
   review's follow-up 2, "Should the restart gate also wait for the client port?"), verbatim: "yes". Decision 3an's
   gate gains a third condition: the restarted DSE node's native transport is up (`nodetool statusbinary` on it prints
   `running`, or its `native_transport_port` is listening), so that DSE's start is complete. Reason: the one `QUORUM`
   write timeout of our 6.8.65 run of 2026-10-09, through a DSE coordinator 20 s after a restarted DSE node showed `UN`
   everywhere while its start was still going on (`HISTORY.md` 2026-10-09). The lab's gate already had it (A51's T2
   restart passed it at the first poll). The 10-minute stop-and-report bound covers the whole gate. `RUNBOOK.md` 1.1:
   §4 "The restart gate", "The procedure in brief", section 6.
3aw. (2026-10-10) **Decision 3at's narrowing of T2 applies in one data center too** (owner, answering the A51 review's
   follow-up 3, "Does 3at's narrowing apply in one DC too?"), verbatim: "yes". In every topology, T2 restarts only the
   DSE nodes that showed the rolled-back node `DN` at its check and still show it `DN` when their turn comes (each
   re-checked just before its turn); a DSE node that shows it `UN` by then is not restarted. Supersedes decision 3an's
   "every other DSE node, also one that recovers by its turn" for one data center (3at had already narrowed it for
   several). Decision 3ao (every DSE node restarted after the last rollback) is unchanged. Not run yet in one data
   center (the runbook lists it as not validated). `RUNBOOK.md` 1.1: §4 T2, section 0, section 6.
3ax. (2026-10-10) **T2's first restart, with several data centers, is a DSE node of another data center** (owner,
   answering the A51 review's follow-up 4, "T2's first restart is a DSE node of another DC?"), verbatim: "yes". With
   several data centers, T2's first restart is a DSE node outside the rolled-back node's data center that showed it `DN`
   at the check (our reading: if none did, a DSE node of its own data center that did); then the others are re-checked
   at their turn, as the lab did in A51, where one restart sufficed. An upgraded (HCD 2.0) node is never restarted in
   T2; one that showed the node `DN` must show it `UN` by T3, within 10 minutes, or the operator stops and reports. Our
   reading, with it: the 10 minutes count from the gate of T2's last restart, or from the check when T2 restarted none;
   3at's "and reported" for a DSE node of the rolled-back node's own data center that shows it `DN` is dropped, since
   A51 showed that at the check; T2 writes down every node's view instead, for the upgrade owner. `RUNBOOK.md` 1.1: §4
   T2.
3ay. (2026-10-10) **A short Q52 for A51's logs** (owner, answering the A51 review's follow-up 5, "A short Q52 … the
   logs"), verbatim: "yes". A short collector round, Q52, on the `dc` cluster Q51 left up: each node's `system.log`
   (DSE and HCD 2.0) for the window of A51's second rollback and the first rollback's handshake ERROR, and `nodetool
   gossipinfo` on every node, to tell whether T2's one restart was needed and why `dse-node-4` and `dse-node-6` showed
   the node `DN`. Written separately and already sent (`collect/round2/Q52-logs-6926.md`, `HISTORY.md` 2026-10-10);
   not part of the runbook revision.
3az. (2026-10-12) **T2's check after the rolled-back node's `NORMAL`** (owner, answering the A52 review's follow-up 1
   (a)), verbatim: "in real life with a cluster of 100 nodes it is not materailly possible to "wait 10 s" and then do
   stuff or to do the check you suggest. let's only mention this in the runbook. … it is generally fine to update the
   interenal procedures we use for our lab to reduce the noise (for Bob), so my anser to both is "YES", but we have to
   phrase it correctly for humans executing the runbooks, especially on large clusters." Lab: the T2 check of
   `rollback-node.yml` waits for the rolled-back node's `state jump to NORMAL` line plus 10 s. Runbook: no timed step;
   it says that every node shows the rolled-back node `DN` until it has joined (its own `NORMAL`, A52), so a view taken
   before that tells nothing.
3ba. (2026-10-12) **T2's list from the rolled-back node's own view** (owner, answering the A52 review's follow-up 1
   (b), same answer as 3az, and: "again, for a large cluster, it is very hard to tell the administartor to check all
   the nodes and restart some of them, we have to find a good way of documenting this behavior."). Lab: T2's candidates
   are the DSE nodes the rolled-back node shows `DN`, each re-checked at its turn (3aw, 3ax unchanged). Runbook: the
   procedure is written for an operator of a large cluster, who looks at few nodes (the rolled-back node, and each node
   about to be restarted), not at every node's view; the wording is in `RUNBOOK.md` §4 T2.
3bb. (2026-10-12) **The restart gate reads two views, not every view** (owner, answering our proposal "reduce it to
   the restarted node's own view, the rolled-back node's view of the restarted node, the restarted node's client port,
   and client errors in the cluster's usual monitoring for the rest", verbatim: "do it"). It replaces, in the runbook,
   3an's "every node shows the restarted node `UN`" (polled on every node) with the rolled-back node's view of it; the
   restarted node's own view and its client port (3av) stay; the clients' errors are watched for the rest. The lab's
   gate keeps every view (3az, 3ba: lab procedures may be stricter). Accepted cost: the window of A50, where a node not
   yet showing the restarted node `UN` failed requests and a repair, is no longer waited out on every node; the runbook
   says to start no repair until the gate is met and to look at the coordinators named in any client error.
   `RUNBOOK.md` 1.2: §4, the restart gate.
3bc. (2026-10-12) **T2 restarts only the DSE nodes the rolled-back node's echo reset does not free** (owner, answering
   the A53 review's follow-up 1, verbatim: "Yes"). Of the DSE nodes the rolled-back node shows `DN` after its `NORMAL`
   line: those it sends echoes to (its `debug.log` has `Failed to receive echo reply from /<that node>`) are restart
   candidates only if still `DN` in its view after its WARN `Resetting connection pool to /<that node>, too many failed
   echo attempts: <x>` (or after 10 minutes from the `NORMAL` line, a safety bound); those it sends no echo to are
   candidates at once. Then 3ax's order, the re-check and the gate as before. `RUNBOOK.md` 1.2: §4 T2. Not run in a
   lab: the lab checks it first (A53 follow-up 4).
3bd. (2026-10-12) **The two older timed steps stay** (owner, answering "keep the 15 s wait when stopping a node, and the
   hints check repeated 10 minutes apart, or rephrase both as conditions later?", verbatim: "Keep them"). "Stopping a
   node"'s 15 s between `nodetool disablebinary` and `nodetool drain`, and section 4's hints check (the `ls` line on
   each DSE node, two checks 10 minutes apart), stay as written in `RUNBOOK.md`.
3be. (2026-10-13) **The echo request is sent again to every peer in `DSE_6` mode** (owner, answering "whether to fix
   the echo gap in the fork", verbatim: "fine"). A54 section 1a: one late echo answer between two HCD 2.0 nodes most
   likely left a stale `DN` view until a restart (A54's reading); stage 8's retry now covers every peer, not only DSE
   nodes (stage 14 update of 2026-10-13).
3bf. (2026-10-13) **A lab round on a build with 3be is part of stage 14's gate** (owner, answering "should a lab run on
   a build with the echo fix (3be) be part of stage 14's gate?" by choosing "Gate: yes"). The round reproduces the late
   echo answer between two HCD 2.0 nodes in `DSE_6` mode on purpose and checks that the peer is marked up again
   without a restart (REVIEW-ROUND3, A54, follow-up 1).
3bg. (2026-10-14) **Q55's build runs on the lab host with the VMs up, once** (owner, answering "AGENTS.md forbids
   builds during a lab session ... how should Q55 do the build?" by choosing "Build with VMs up", rather than stopping
   the VMs for it). A one-time exception to `AGENTS.md` ("The lab host"): the canaries are stopped during the build,
   the host must have 8192 MB available before it, and every node's view, the OOM kills and the memory are checked
   right after it (`collect/round2/Q55-echo-loss-3be-6926.md`, section 1).
3bh. (2026-10-14) **The runbook as it stands is approved** (owner, answering "your review of runbook 1.1's multi-DC
   sections, 1.2's T2 and restart gate, step 6c and today's changes", verbatim: "approved, current version is good
   enough"). That item of stage 14's gate is met; the runbook's Status row says so.
3bi. (2026-10-14) **The restart of every DSE node after the last rollback stays for internode TLS on DSE 6.9 only**
   (owner, answering "should every DSE node be restarted after the last rollback on DSE 6.9 without internode TLS too,
   not only with TLS?", verbatim: "only with TLS"). Runbook section 4 is unchanged: without internode TLS, a failed
   repair or a refusal line after the last rollback is reported.
3bj. (2026-10-14) **The import of DSE's nodes files of two data centers is tested by unit tests, in place of the
   gate's in-JVM item** (owner, answering "do you accept these unit tests in place of that gate item?" by choosing
   "Accept unit tests"). In-JVM is not meaningful there (the HCD 1.2 stand-ins write no DSE nodes files, the import is
   local to the starting node, and the files' peers are foreign addresses in an in-JVM cluster); the unit tests read
   A49's real files (stage 14 code round 2).
3bk. (2026-10-14) **The runbook changes of 2026-10-14 made after decision 3bh are approved** (owner, sent a GitHub link
   to each passage, the second also to the header's "Not validated" row, and answering each separately, verbatim: of
   "Starting an upgraded node while other replicas are down", "looks good to me"; of the paragraph with "Not validated
   with several data centers", "looks good to me"; of A56's credits and decision 3t's new frequency, "looks good"). The
   passages: the access-control paragraph of section 3; the credits to the in-JVM tests of stage 14 (the rack rule,
   replication factors 1 and 2) in section 0 and "Not validated"; A56's credits in the header's "Validated" and "Not
   validated" rows, section 0 and appendix C, with decision 3t's new frequency in section 0. That item of stage 14's
   gate is met; the runbook's Status and Version rows say so.
3bl. (2026-10-15) **The runbook's build requirement is the whole work as of 2026-10-15** (owner, sent a GitHub link to
   each passage, answering verbatim "both points approved"). The two points: decision 3be's echo change of 2026-10-13
   named in the requirement, which the runbook until then described (step 6c) without requiring it; and the fix of
   2026-10-15, the pre-4.0 message params read within their declared length, found by the golden bytes of A57's capture.
   The passages: the header's "Build required" (A49 and A51 lack both changes, A56 and A57 only the second),
   "Validated" (A49 and A51 lack both, A56 only the second) and "Not validated" (decision 3be's lab check credited to
   A55) rows; section 1's "Build requirement" with its two new items; the passage on upgraded nodes shown `DN`; the
   rollback's `--paxos-rollback` step; the header's Status and Version rows. That item of stage 14's gate is met; those
   two rows say so.
3bm. (2026-10-15) **The runbook changes of 2026-10-15 made after decision 3bl are approved** (owner, sent a message
   listing the passages, each summarised: A57's credits; the DSE nodes' TLS connections to the upgraded nodes, by the
   upgraded nodes' logs; M2 and M3 with a data center running both products; a node's connection to itself; DSE's
   compression rule; the `storage_port` rule; the note on the preflight's text; what stays not validated; answering
   verbatim "looks good to me"). The changes: A57's credits (the header's "Scope", "Validated" and "Not validated" rows,
   "The procedure in brief", section 0 with a node's connection to itself left plain by `rack` and decision 3t's
   frequency, section 1 with DSE's legacy TLS port and the preflight's text, section 3b step 3, appendix C); the wording
   after A57's post-review (the DSE nodes' connections to the upgraded nodes' `storage_port` from another rack credited
   as encrypted by the upgraded nodes' logs); the `storage_port` rule of section 3b step 3, DSE's, the same on every
   node, with its cross-reference in section 0; DSE's compression rule seen in A57's logs, in "Not validated" and
   section 0. That item of stage 14's gate is met; the runbook's Status and Version rows say so.
3bn. (2026-10-15) **Stage 14's gate waits for internode TLS `all` across data centers on DSE 6.9** (owner, answering
   verbatim "yes" to the question whether stage 14 waits for `all` across data centers). The gate's text (the update of
   2026-10-08) named internode TLS `dc`, then `rack`; the lists of what remains have carried `all` on DSE 6.9 since
   2026-10-10, and Q57 ran it only if time allowed (it did not, A57). The gate's TLS item is now `dc` (met, A51), `rack`
   (met, A57) and `all` across data centers, through the second data center's upgrade and the flag drop.
3bo. (2026-10-16) **HCD 2.0 put on the node before the drain, a way back to DSE before its first start, and A58's
   credits, as first proposed** (owner, answering verbatim "yes" to two runbook changes after A58's review). The changes
   as proposed then: section 3b's "Staging, before step 0" (JDK 17 and the unpacked HCD 2.0 on the node while DSE still
   runs, so nothing is installed between the drain and HCD 2.0's start; step 3 no longer installs them) and "A failure
   between the drain and HCD 2.0's first start" (before `systemctl start hcd` was ever run: the drop-in removed, DSE
   enabled and started, the node `UN` with its client port open, then the upgrade again from section 3a; once it had
   run, section 4 instead), with the diagram of one node and "The procedure in brief"; A58's credits (internode TLS
   `all` across two data centers on DSE 6.9.26 through the second data center's upgrade, the last node with DSE's legacy
   TLS port on and the flag drop; the DSE nodes' connections to the upgraded nodes' `storage_port`, and a node's
   connection to itself, encrypted under `all`; a DSE coordinator's write failing at once behind an upgraded forwarder;
   the first lab round on a build that meets the build requirement) in the header's "Build required", "Scope",
   "Validated" and "Not validated" rows, "The procedure in brief", section 0, section 1 and appendix C. The runbook's
   Status and Version rows say so. The text was revised after its review (3bp).
3bp. (2026-10-16) **Decision 3bo's two changes as revised after their review are approved** (owner, sent the text as it
   stands after eight review rounds, answering verbatim "I approve it."). The staging moved to section 3, before 3a
   ("Staging, before 3a"), with a rule for DSE's JDK (DSE's JDK and `JAVA_HOME` written down first, JDK 17 preferably as
   an unpacked tarball, a distribution package that takes over the `java` alternative set back, the check that DSE still
   gets its JDK). The way back, retitled "A failure after the drain, before HCD 2.0 starts" and written as four numbered
   sub-steps, tied to the drain's UTC time written down at step 2 (`date -u '+%Y-%m-%d %H:%M:%S'`, not DSE's `DRAINED`
   line), so that a node upgraded again after a rollback is judged on this attempt; the checks skipped when HCD 2.0 is
   not on the node at all (no `<hcd>` directory, whole or partial, and no `hcd.service`; a preflight copy such as
   `/tmp/hcd` does not count); otherwise judged, before anything is copied onto the node, on the evidence that HCD 2.0
   has not started since the drain: as root, no start in `TZ=UTC journalctl -u hcd --since "<drain time>"`, a journal
   kept only in memory set aside after a reboot; no `system.log*` file in HCD 2.0's existing log directories modified
   since (`find … -newermt '<drain time> UTC'`), unless its last dated line is older than the drain; the marker
   absent, without text, or dated before the drain; `dsepreflight` on the stopped node without `NODE_RAN_HCD`,
   `COMMITLOG`'s replayed segments (*no such note since 3fp*) and `COMMITLOG_VERSION`, run from a scratch directory
   (the HCD 2.0 tarball file, kept
   on the node by the staging, unpacked into, for example, `/tmp/hcd-check`, and JDK 17 as its tarball or unpacked tree,
   copied from the staging host or another node through the jump host if missing; never another node's `<hcd>`, never
   into `<hcd>` or `CASSANDRA_LOG_DIR`), with its own report file (`/tmp/preflight-wayback-$(hostname).json`), and not
   counted when it could not inspect the node (exit 2, `cannot list the commit log directory`,
   `no commit log directory at …`, `NOT_A_DSE_NODE`, an `INSPECTION_ERROR` or `UNREADABLE_INPUT`). DSE stopped before
   any check if the failure left it running. Then HCD 2.0 refused on the node (`rolled-back.conf` and
   `systemctl disable hcd`, as section 4 step 4, both checked with `systemctl is-enabled` and
   `systemctl show -p RefuseManualStart`, never by starting it); DSE's drop-in checked gone (`RefuseManualStart=no`);
   the scratch copy removed, the tarball file kept; DSE's JDK and `JAVA_HOME` checked before DSE starts and set back if
   needed, the step 1 snapshot cleared so that the attempt adds no second one, section 4's "Time limit" named, and the
   node upgraded again from the staging; if HCD 2.0 started, DSE never starts: a startup refusal as step 4 says,
   otherwise the upgrade owner decides. The unit of HCD 2.0 enabled in step 4 (`systemctl enable --now hcd`) instead of
   step 3, so a reboot cannot start it on an unfinished configuration; step 3 puts a missing HCD 2.0 or JDK 17 there
   from the same tarball files only, gives HCD 2.0 a log directory of its own, and checks the DSE drop-in with
   `systemctl show -p RefuseManualStart dse` instead of starting DSE, as section 4 step 4 now checks `rolled-back.conf`;
   the staging keeps the tarball file on the node until it is upgraded. Section 3b step 3 says that internode TLS is
   validated in two data centers with `dc`, `rack` and `all`. The diagrams and "The procedure in brief" with the way
   back. The wording of A58's credits: all 12 failed writes through HCD 2.0 forwarders that read DSE's padded `FWD_TO`,
   in 8 the refusing replica a target; A57's upgrade steps without M2 and M3; "on DSE 6.9.26". The runbook's Status and
   Version rows say so. The way back is not validated in a lab (the lab's `upgrade-node.yml` gets the same order and
   rescue with its next change).
3bq. (2026-10-16) **The final deliverable is a short operator runbook, with today's text as its reference** (owner).
   Production will not use the lab's ansible files; the final deliverable is a simpler runbook. The layout the owner
   chose: two files, `RUNBOOK.md` the short operator runbook keeping the current section numbers (HCD 2.0's own messages
   cite "runbook section 0", "1", "3a", "3b" and "4", 58 places in `src/java`), and today's text moved to
   `RUNBOOK-REFERENCE.md` (the lab evidence, the rationale, the edge cases), linked from each section; later lab results
   go to the reference first and to the short runbook only when a step changes. The timing the owner chose: after stage
   14's code round, before stage 15 (stage 14b). The owner also reminded that stage 15's sync with the latest
   `origin/main-5.0` (a merge, decision 3y) comes before any TDE work or TDE lab test.
3br. (2026-10-16) **`MIXED_STORAGE_PORTS` stays blocking** (owner, verbatim: "MIXED_STORAGE_PORTS keep it blocking").
   Stage 14's code round added the aggregate finding `MIXED_STORAGE_PORTS`, blocking, when the DSE nodes differ in
   `storage_port`; A57 follow-up 9 had rated the item LOW and asked only for the comparison. Blocking like the other
   cluster-wide mismatches that make the upgrade unsafe (`MIXED_RELEASES`, `SCHEMA_DISAGREEMENT`, `CLUSTER_NAMES`):
   the runbook states the rule as a requirement (section 3b step 3), its breach would show only as write timeouts in
   the mixed phase, and its remedy is a change on DSE before the first upgrade.
3bs. (2026-10-16) **Four runbook corrections after stage 14's code round are approved as proposed** (owner, answering
   "may I make these runbook corrections now" verbatim: "yes", before the text was written and reviewed). Section 3b
   step 3: the reason "as DSE itself requires: DSE dials every peer on its own `storage_port`" removed, since with TLS
   DSE 6.9.26's code dials `ssl_storage_port` towards peers below DSE 6.9.7 (A45 Q45.2, A53 Q53.2) and DSE 6.8.65's
   towards every peer it encrypts to (A45 Q45.1 item 5); the same-port rule rests on the clause already there (an
   upgraded node gives every address of a pre-4.0 message, which carries no port, its own `storage_port`), extended, as
   the correction proposed, with "the coordinator of a forwarded write included", with section 0's internode TLS item
   worded to match. Section 1: after the sentence on the builds as of 2026-10-15, the `INTERNODE_TLS` text of a later
   build. Appendix A.11: `MIXED_STORAGE_PORTS`, blocking, what it means and its remedy. Appendix B: a row for it. The
   runbook's Status and Version rows say so. Written after the approval and not yet seen by the owner (for the owner to
   confirm): in section 3b step 3, "with or without internode TLS" added to the rule; in A.11, that the build the
   runbook requires (as of 2026-10-15) does not compare `storage_port`, with a check by hand of every DSE node's
   `cassandra.yaml` and JVM options in its place, which appendix B's row points to; that the new build no longer
   compares a report whose `cassandra.yaml` could not be read in the aggregate's `INTERNODE_TLS` either; and, in section
   0, the reason for one `ssl_storage_port` reduced to "a node that dials a peer's `ssl_storage_port`, as the two items
   above say, dials the port number its own `ssl_storage_port` sets". Left for the owner: section 1's build requirement
   still says that every text the runbook quotes comes from the required build, while section 1 and A.11 now also
   describe the later build (an exception to state there, or a new build requirement). Section 1 item 0, which lists the
   checks the tool does not make, is not changed either: the check by hand stays in A.11, reached from appendix B's row,
   which item 0 names among what the tool checks; a line in item 0 is the owner's call. Nor is the header's "Not
   validated" row: it does not list `MIXED_STORAGE_PORTS` or the check by hand, both of which never ran in a lab (the
   finding in unit tests only), since A.11 marks them so inline and the required build has neither; a line there is the
   owner's call too.
3bt. (2026-10-19) **The text written beyond decision 3bs's corrections is confirmed** (owner, verbatim: "4 approved",
   answering the point that asked for this confirmation): "with or without internode TLS" in section 3b step 3; A.11's
   check by hand for the required build, which appendix B's row points to; A.11's note that the later build does not
   compare a report whose `cassandra.yaml` could not be read on `storage_port` or in the aggregate's `INTERNODE_TLS`;
   section 0's wording of the reason for one `ssl_storage_port`.
3bu. (2026-10-19) **The build requirement is raised** (owner, verbatim: "raise it", answering 3bs's question: state an
   exception for the later build's texts, or raise the requirement). Its target and text, as proposed and approved with
   decision 3bw: the whole work as of `dse-to-cc5-integration` on 2026-10-19, after stage 14's second code round (the
   aggregate's `INTERNODE_TLS` remedy corrected for DSE 6.9.7 and later, A58 follow-up 11, with follow-ups 9, 10 and
   12); the runbook's "Build required" row and section 1's "Build requirement" name it by date and content, and the
   later build's texts that section 1 and appendix A.11 quoted are now the required build's; A.11's check by hand stays
   for what the tool cannot see, the JVM options and the port DSE listens on. Still open, for the owner: the line in
   section 1 item 0 that decision 3bs left to the owner. The header's "Not validated" row, which the owner asked to be
   expanded ("please expand"), gains the preflight aggregate's blocking `MIXED_STORAGE_PORTS` (decision 3bw).
3bv. (2026-10-19) **Runtime questions on DSE 6.9 are answered on the owner's team's machines; the collector reads DSE's
   code only** (owner, verbatim: "(…) from this time onwards you can run DSE 6.9 yourself and get the answers you want.
   We will ask Bob only to inspect the BDP codebase. I want to go at full speed now."). DSE 6.9.26 (`DSE version:
   6.9.26` in its log) runs on a development machine of the owner's team, one or two nodes on loopback addresses; each
   run is written down under `collect/local/` (`L01` the first), with what it covers and what not. The collector's
   questionnaires from Q59 on are source questions on `bdp/`, with no lab work. *Our extension, not in the owner's
   words:* DSE 6.8.65 (`DSE version: 6.8.65` in its log) was run on the same machine with the same steps (L01).
   *Proposed (decided by the owner on 2026-10-19: decision 3bz):* that DSE 6.8.65's runtime questions are answered the
   same way, on that machine; whether the collector's lab still serves what a development machine cannot run (several
   hosts, the ansible upgrade, captures); and how stage 15's collection (b) and lab (f), which plan the collector's DSE
   installations and a DSE 6.9.26 lab run by the collector, follow this decision (then left for the owner). The runbook
   cites L01 as runs on a development machine, not as the collector's lab (decision 3bw).
3bw. (2026-10-19) **The runbook changes R1 to R5 are approved** (owner, verbatim: "yes, approved all of them";
   `collect/REVIEW-ROUND3.md`, A58, the runbook follow-ups of the docs review of 2026-10-19). In `RUNBOOK.md`: appendix
   A.11's notes that DSE's reading of a port is not verified now say it is verified on DSE 6.9.26 and DSE 6.8.65, citing
   L01 (R1, R2); the check of DSE's JVM options for `-Dcassandra.storage_port` is required, not a precaution, in A.11's
   remedy and appendix B's row, since DSE honours the option over `cassandra.yaml` and its `Node configuration:` line
   prints the file's value (R3); A.11's check by hand also reads the port DSE listens on from the INFO line `Starting
   Messaging Service on <address>:<port>` of DSE's `system.log`, which catches an override set by any means, taken from
   the rotated archives in order when needed, and, when a start wrote two lines (DSE 6.9.26 with its legacy TLS port on,
   A52's captures of `system.log`), the one whose port is not `ssl_storage_port`, and (1) alone when internode TLS is on
   and every line gives `ssl_storage_port` (R4); with DSE 6.8 under `internode_encryption: all`, which listens on
   `ssl_storage_port` only (A45), the JVM options check alone (written beyond R4's words, for the owner to confirm;
   confirmed: decision 3bx); the build requirement is the whole work as of 2026-10-19, after stage 14's second code
   round, in the header's "Build required" row, section 1's "Build requirement" and the credits that name it (A58 ran a
   build that met it as of 2026-10-15), the qualifiers "later than the required build" removed, and A.11's check by hand
   kept for the JVM options and the port in use only, since the required build compares `storage_port` (R5, decision
   3bu); the header's "Not validated" row lists the preflight aggregate's blocking `MIXED_STORAGE_PORTS` (unit tests
   only; no lab run has seen it block). The Version and Status rows say so.
3bx. (2026-10-19) **A.11's check by hand, as written beyond R4's words, is confirmed** (owner, verbatim: "yes
   confirmed", answering the point that asked for this confirmation): check (2)'s reading of the rotated archives
   (`system.log.<n>.zip`, newest first), the comparison of the line whose port is not `ssl_storage_port`, and, on DSE
   6.8 under `internode_encryption: all`, the JVM options check (1) alone. The runbook's Version and Status rows say it
   was confirmed by the upgrade owner on 2026-10-19.
3by. (2026-10-19) **A.11's check by hand is run, not listed as not validated** (owner, verbatim: "try it", answering the
   runbook follow-up R6, a "Not validated" entry for that check). It ran the same day on a development machine,
   `collect/local/L02-a11-check-by-hand.md` (DSE 6.9.26 and DSE 6.8.65, one node, started as the user who runs DSE):
   check (1), as that user rather than as root, check (2), and the rotated archives on DSE 6.9.26, as A.11 writes them;
   DSE 6.8.65 under `all` listening on `ssl_storage_port` only even with a `-Dcassandra.storage_port` that (1) found
   (A45's reading, now seen at runtime); and DSE 6.8.65 under `dc` and `rack` writing two lines at one start,
   `ssl_storage_port`'s then `storage_port`'s, which A.11 called not verified. A.11 credits L02 and states that fact;
   the header's "Not validated" row gains no entry; R6 is closed. These changes record the run the owner asked for ("try
   it") and are approved by the upgrade owner the same day. Not covered by L02: a root or systemd installation, a
   cluster of several nodes, a start that writes two lines with a `-Dcassandra.storage_port`, DSE 6.9.0 to 6.9.6.
3bz. (2026-10-19) **The owner's team runs locally whatever does not need DSE's code; the collector reads DSE's code
   only** (owner, verbatim: "run locally everything that does not require inspecting DSE code; if something is easier to
   answer from code, ask the collector (source only); choose the fast path", answering decision 3bv's proposals). So DSE
   6.9.26 and DSE 6.8.65 runtime questions are answered on the owner's team's machines (L01, L02), and a question easier
   to answer from DSE's code goes to the collector as a source questionnaire, whichever is faster. The collector's lab
   keeps only what the owner's team's machines cannot do: several hosts, the ansible upgrade, packet captures; the
   owner's team's own lab, which ran M1–M5 on DSE 6.8.65, is local and counts as such. Stage 15's TDE collection and
   lab, (b) and (f), run locally, DSE 6.9.26 included (stage 15's text says so). Decision 3bv's proposals are closed.
3ca. (2026-10-19) **Two settings stay: `internode_compatibility_mode: DSE_6` with `storage_compatibility_mode: HCD_1`**
   (owner, verbatim: "let's keep two settings", after the owner asked whether a new `StorageCompatibilityMode` value
   would do instead). The rationale is `plan/compat-mode-design.md` §1's: the storage mode governs what a node writes to
   disk and has its own lifecycle (`HCD_1` → `UPGRADING` → `NONE`), the new mode governs who a node can talk to, and
   `DSE_6` requires `HCD_1`. `plan/compat-mode-design.md` is the current design for §1 and §2, in force, and says so in
   its header (its §3 superseded by `RUNBOOK.md`).
   *Superseded (2026-12-02, decision 3fq, P09's rework): one setting, `storage_compatibility_mode: DSE_6_8` or
   `DSE_6_9`; `internode_compatibility_mode` removed.*
3cb. (2026-10-19) **Stage 15's merge sets the default memtable to `trie_stage2`** (owner), verbatim: "There are some
   bugs in the latest TrieMemtable implementation so you have to pin it to TrieMemTableStage2 (this is already done in
   HCD 2.0 docker images and tarball, but we cannot have them here. you can simply update the default cassandra.yaml
   with the pin.)"; and, approving the merge with the pin the same day: "yes, let's do the merge and pin trie_stage2 in
   the default cassandra.yaml". HCD 2.0's docker images and tarball pin `TrieMemtableStage2`. When the decision was
   taken, this tree defined `trie_stage2` (`class_name: TrieMemtableStage2`) in `conf/cassandra.yaml` but selected
   `skiplist` by default, and so did `origin/main-5.0` (`memtable: configurations: default: inherits: skiplist`). The
   merge of stage 15 (a) sets `default: inherits: trie_stage2` in `conf/cassandra.yaml`; nothing changed before that
   merge. The change is deliberate and product-wide: it applies with `internode_compatibility_mode: NONE` too, not only
   in `DSE_6` mode. Every lab round so far, ours on DSE 6.8.65 and the collector's on DSE 6.9.26, ran a build whose
   `conf/cassandra.yaml` selected `skiplist`, and the unit suites use `test/conf`; so the M1 re-run after the sync is
   the first lab run with `trie_stage2`, and (a) adds an in-JVM `DSE_6` run with it. *Done 2026-10-19 (stage 15 (a)):*
   the pin is in `conf/cassandra.yaml`, guarded by `DefaultMemtableConfigurationTest`; the in-JVM `DSE_6` run is
   `MixedModeReadWriteTest.readsAndWritesAcrossVersionsWithTrieMemtableStage2` (the in-JVM instances do not read
   `test/conf`; with no memtable section they take the code default, `TrieMemtable`, which is also what the unit suites
   get, as `test/conf` defines no `default`; the message of `f514b9219ef` says the in-JVM suites read
   `test/conf/cassandra.yaml`, which they do not).
   *The reason (owner, 2026-10-22, verbatim):* "the temporary hack of pinning TrieMemtableStage2 is due to the fact that
   we are aware of some performance regression with the default TrieMemtable implementation. This hack will be removed
   once all the fixes are in place. HCD 2.0 currently forces the stage2 implementation." The pin stays out of the
   user-facing documents, which say nothing about it (decision 3de (4)).
3cc. (2026-10-20) **`DSE_6` keeps the two refusals of stage 15 (a)'s compressor guard** (owner, verbatim: "Yes",
   answering whether to keep them): in `DSE_6` the node, and a tool reading a `DSE_6` yaml, refuse a custom
   `-Dcassandra.sstable.compression.selector.class` (CNDB-18110) and `flush_compression` `adaptive` or `none`, with
   which flushes write some tables with `AdaptiveCompressor` or `NoopCompressor`, compressors DSE 6 is not known to
   read. Both were added at the review of stage 15 (a) (stage 15 (a), "Done"); their texts go into the runbook with R8
   (decision 3ce).
3cd. (2026-10-20) **The runbook change R7 is approved: the build requirement moves to the synced build** (owner,
   verbatim: "Yes"; `collect/REVIEW-ROUND3.md`, the runbook follow-ups of the review of stage 15 (a)). In `RUNBOOK.md`,
   the header's "Build required" row and section 1's "Build requirement" name the whole work as of 2026-10-19, after its
   sync with the `main-5.0` code line, its last code changes dating from 2026-10-19: the sync (the header row names its
   cut-off, CNDB-18499), the default memtable of `conf/cassandra.yaml` pinned to `TrieMemtableStage2` (decision 3cb) and
   the two refusals of decision 3cc; the credits that name the required build say that no lab round has run the synced
   build, and that the M1 re-run on DSE 6.8.65 is to be the first. No SHA or PR number goes into the runbook. Section 3b
   needs no memtable step: the operator starts from HCD 2.0's shipped `conf/cassandra.yaml` and carries no memtable
   setting from DSE. The Version and Status rows say so.
3ce. (2026-10-20) **The runbook change R8 is approved: the two refusal texts in appendix A.1** (owner, verbatim: "Yes").
   Appendix A.1 quotes, next to the `sstable.selected_format` refusal, the two texts of decision 3cc as the code prints
   them, each with its remedy, and section 3b step 3 says that `flush_compression` must stay unset, `fast` or `table`.
   The Version and Status rows say so.
3cf. (2026-10-20) **`conf/cassandra_latest.yaml` is pinned to `trie_stage2` too** (owner, verbatim: "Yes", answering
   whether that file, which keeps `inherits: trie`, is pinned like `conf/cassandra.yaml`, decision 3cb naming the latter
   only). The change is made in the next code round of stage 15 (a), once the performance tests running on this work's
   development machine have ended (stage 15 (a), update of 2026-10-20); the file is not changed before then.
   *Done 2026-10-20 (stage 15 (a)'s code round, `98dbf2f0ef5`).*
3cg. (2026-10-20) **An upstream Cassandra 4.1 dtest jar is built locally** (owner, verbatim: "Yes"), so that the four
   in-JVM upgrade tests of the code whose conflicts stage 15 (a)'s merge resolved, `MixedModeIndexV40Test`,
   `IndexUnknownIgnoreTest`, `MixedModeMessageForwardTest` and `Pre40MessageFilterTest`, run here rather than in CI or
   not at all. It is built, and the four tests run, in the next code round of stage 15 (a), once the performance tests
   have ended. *Done 2026-10-20 (stage 15 (a)'s code round): upstream 4.0.21 and 4.1.12 dtest jars, the four tests
   green on JDK 11 (upstream 4.0 and 4.1 do not run on JDK 17); the recipe is in stage 15 (a).*
   *Withdrawn 2026-10-20 by 3co: upstream Cassandra 4.0 and 4.1 are out of scope.*
3ch. (2026-10-20) **Every merge into `dse-to-cc5-integration` runs the whole DSE test suites** (owner, verbatim: "Yes",
   answering the corrective step stage 15 (a) proposed after its two exceptions to §1's "no stage merges with failing
   tests"): all the DSE unit test classes and all the DSE in-JVM test classes run on every merge into
   `dse-to-cc5-integration`, and the merge is pushed only when they are green, or when every failure is explained and
   recorded in this plan (and, until 3ea, in `HISTORY.md`) as an exception to the rule that no stage merges with failing
   tests. §1 says so, next to that rule. The proposal's second part, the rollback test's follow-up settled before the
   next code merge, is not part of the rule as the owner stated it: that follow-up is in the next code round (stage 15
   (a), update of 2026-10-20), whose merge into `dse-to-cc5-integration` is then pushed only with
   `Dse6RollbackArtefactsTest` green or its failures explained and recorded. *2026-10-20: stage 15 (a)'s code round ran
   this gate on its branch and again on its merge into `dse-to-cc5-integration` before the push;
   `Dse6RollbackArtefactsTest` was green 12 times in a row after the fix of its root cause (the in-JVM stop's sstable
   deletions), and the two unit classes that cannot finish within the class timeout (killed by it, or, on the merge, one
   failing on the port the killed fork held) were green alone (stage 15 (a)).*
3ci. (2026-10-20) **The runbook changes R-a to R-e of the A59 review are approved** (owner, verbatim: "approved all the
   runbook changes"; `collect/REVIEW-ROUND3.md`, A59 review). They follow DSE 6.9.26's code (A59 Q59.4, Q59.5). R-a:
   section 6's cause of the rolled-back node seen `DN` with internode TLS; at the node's generation change DSE stores
   the version the node gossiped before, HCD 2.0's 12, over the one an earlier connection from the node gave, and
   ignores the node's new version while its state is the dead one, so DSE opens its connections to it again on
   `ssl_storage_port` even when a connection from the node came first (as in both A52 rollbacks); a connection the node
   opens after that moves it to `storage_port`. R-b: that cause is read in DSE 6.9.26's code, no longer inferred from
   the code DSE derives from. R-c: section 4's T2 explanation; the version DSE stored changes only with a new handshake
   once the node has passed its dead state (gossip writes it too, but DSE ignored the version gossiped in the dead state
   and does not receive it again within that generation); T2's steps do not change. R-d: T2's echo reset comes about two
   minutes after the first failure only with the defaults (each of the rolled-back node's attempts takes its
   `request_timeout_in_ms`, 10000 ms, plus the gossip interval, 1 s; the reset after `echo_attempts_before_reset`, 10);
   with a much larger timeout it can come after T2's 10-minute bound, and the cost is one restart more. R-e: appendix
   A.11's check (1) greps for `-Dcassandra.ssl_storage_port` too (`cassandra\.(ssl_)?storage_port=`, each value absent
   or equal to the yaml's), and the preflight's remedy texts say the same. R-a to R-d are made in `RUNBOOK.md` the same
   day, the header's Version and Status rows saying so; R-e lands with stage 15 (a)'s code round, whose final preflight
   texts it quotes.
3cj. (2026-10-20) **Stage 14b's plan is approved** (owner, verbatim: "all recommended", answering its five questions
   with the recommended answers): (1) section 6 and appendix A stay in the short runbook, cut down; (2) no decision or
   answer ids in the short runbook, its "Details" links giving the traceability and the reference keeping every id; (3)
   the short runbook is "version 2.0", "the same procedure as 1.2 plus R-a to R-e; not for production", and the
   reference "the text of version 1.2 (with R-a to R-e), kept as the reference"; (4) the reference is today's text word
   for word, plus anchors, a banner, the header reflowed and Appendix R; (5) the way back after a failed drain stays in
   the short runbook, about 40 lines, marked not validated. The document for the owner's colleagues is Markdown,
   `OVERVIEW.md`. The plan, its gate and its commits: stage 14b. *Points (2), (3) and (4) superseded on 2026-10-21 by
   3cq and 3cv: the reference keeps no ids either, carries the approved corrections since version 1.2, and `RUNBOOK.md`
   is version 2.1.*
3ck. (2026-10-20) **TDE is parked** (owner, verbatim: "let's park TDE for now, I want to start on preparing the
   simplified Runbook and docs for my colleagues"): stage 15 (b) to (f) wait until the owner takes them up again, and
   decision 3i stands meanwhile (runbook §0 and the preflight's `TDE_TABLE` and `TDE_COMMITLOG` unchanged). Stage 14b
   comes before the TDE work; stage 15 (a) is not parked.
   *Update (2026-10-22, decision 3dd):* out of scope of the first version (the owner's scope of 2026-10-21); it stays
   where it is, not scheduled.
3cl. (2026-10-20) **Parallel lanes are allowed until the owner says otherwise** (owner, with the answers to stage
   14b's plan): independent work may run in parallel workers, each in its own worktree and on its own files (that day:
   the runbook changes of 3ci, `OVERVIEW.md`, stage 14b's check script and stage 15 (a)'s code round, its builds and
   tests once the performance tests have ended). The rule of one task at a time, adopted after the review round of
   2026-09-25/26 (`HISTORY.md`), is suspended meanwhile (§1); every patch still has its picky review before it is
   pushed.
3cm. (2026-10-20) **The comment above the memtable pin is neutral** (owner, verbatim: "okay", answering the wording
   "pinned to TrieMemtableStage2, as HCD 2.0's packages are", which the review of stage 15 (a) had suggested in place of
   the owner's own words, which named defects of the latest `TrieMemtable`). Both `conf/cassandra.yaml` and
   `conf/cassandra_latest.yaml` say "The default memtable is pinned to TrieMemtableStage2, as HCD 2.0's packages are
   (its docker images and tarball)". *Done 2026-10-20 (stage 15 (a)'s code round, `c49cf47945b` and `98dbf2f0ef5`).*
3cn. (2026-10-20) **The runbook's "Not validated" row does not list the synced build** (owner, verbatim: "no need to add
   it", answering the question found at the review of the docs of decisions 3cc to 3ch). `RUNBOOK.md` is not changed for
   it; the credits of R7 already say that no lab round has run the synced build.
3co. (2026-10-20) **Upstream Cassandra 4.0 and 4.1 are out of scope** (owner, verbatim: "I don't care about upstream
   Cassandra 4 and Cassanda 4.1. We care only about DSE and HCD 1.x (that is the current origin/main branch)"). This
   withdraws 3cg: the upstream 4.0.21 and 4.1.12 dtest jars are no longer built, and the upgrade tests that need
   upstream Cassandra 4.0 or 4.1 dtest jars, among them the four of 3cg (`MixedModeIndexV40Test`,
   `IndexUnknownIgnoreTest`, `MixedModeMessageForwardTest` and `Pre40MessageFilterTest`), are not part of this work's
   tests or of the gate of 3ch. What they checked for stage 15 (a)'s merge, the resolution of its conflicts, is left to
   the unit tests of the packages it touched, `EndpointStateIndexStatusTest` among them for `EndpointState`'s legacy
   index status (§1: the gate of 3ch and `NONE` invariance); the upgrade paths from upstream 4.0 and 4.1 are an accepted
   gap. The upgrades this work tests are from DSE 6.8 and 6.9. HCD 1.2 is, in this work, the in-JVM stand-in for a DSE
   peer (stage 5), not a step of the upgrade (`README.md`, scope): its jar, `dtest-4.0.11.0.jar`, built from
   `origin/hcd-1.2.3` by `test/bin/build-hcd12-dtest-jar.sh`, stays (the owner: "hcd-1.2.3 is fine, it is not much
   different than 'main'"). The run of 2026-10-20 and its recipe stay in stage 15 (a) as a record.
3cp. (2026-10-20) **The short runbook, version 2.0, is approved** (owner, verbatim: "is approved, great work !", then,
   correcting a typo in the first message, "yes it was a copy/paste typo, I meant I approved
   https://github.com/eolivelli/cassandra/blob/dse-to-cc5/docs/dse-to-cc5/RUNBOOK.md"). `RUNBOOK.md` as published
   (version 2.0, the short operator runbook split by stage 14b) is the operator runbook, with `RUNBOOK-REFERENCE.md`
   (version 1.2's text with R-a to R-e) as its reference; still not for production (3q). Approving the runbook as
   published settles the three points stage 14b left open: (1) the "Build required" row keeps its date ("the whole work
   as of 2026-10-19"); (2) the length, 1,330 lines (113,004 bytes as approved) against the plan's about 900 lines, is
   accepted; (3) the code's wording "the runbook's header (its Validated and Not validated rows)" (`NodeInspector`, the
   node report's `INTERNODE_TLS`, and `DsePreflightTest`) is queued for the next code round, the runbook unchanged
   (stage 15 (a), "Queued for the next code round"). The status wording of `RUNBOOK.md`, `RUNBOOK-REFERENCE.md`,
   `OVERVIEW.md` and `README.md` says it is approved.
3cq. (2026-10-21) **The runbook changes R9, R10 and R11 are approved** (owner, verbatim: "aproved";
   `collect/REVIEW-ROUND3.md`, stage 15 (a)'s code round and L04). Made the same day in `RUNBOOK.md`, which becomes
   version 2.1 (the minor version counts the approved changes after version 2.0), and in `RUNBOOK-REFERENCE.md`;
   `plan/runbook-sources.md` says where each sub-item landed. The choices the items left open, made in that docs round:
   R11 (12) moves the build requirement to the work as of 2026-10-21, after stage 15 (a)'s next code round (fork
   PR #64, merged into `dse-to-cc5-integration` as `672ee826e0a`), so the runbook has no `tablehistograms` caveat, R10
   (1)'s date (the work as of 2026-10-20) is superseded and R9's caveat on builds before 2026-10-20 is dropped; R11 (10)
   keeps the upgrade marker after the last rollback while the node may be upgraded again and deletes it when the upgrade
   is abandoned for good (L04's proposal; the preflight's `MIXED_PHASE_MARKER` note, "keep it while any node runs HCD
   2.0 … delete it at the flag drop", made right after the last rollback by fork PR #64, does not cover an abandoned
   upgrade: a text change queued for the next code round, stage 15 (a)), and at section 3b's way back 4 removes an empty
   marker only when the node never ran HCD 2.0 before (no `pre-cc5-<timestamp>` snapshot older than step 1's, no earlier
   upgrade in the upgrade records); R11 (5) keeps `-Dcassandra.trie_index_format_version=bb` in step 3 and says why
   (`DSE_6` sets the value itself; the line keeps it after the flag drop); R11 (1): no restart at step 2b when steps 0
   and 1 changed no file; R11 (9): the restore table by table with a command block (the method of the lab's
   `rollback-node.yml` and of L04), marked not validated as written; R10 (2) and (3): the completion of a transaction
   log by hand only with the upgrade owner's go-ahead; R10 (6): DSE 6.8 on JDK 11 or on a JDK 8 build with the fix of
   JDK-8177809, in section 1's "Required DSE release", marked inferred from DSE's code, not validated (*removed the same
   day by 3cz*). The change of `86abd26f366` (HCD 2.0's transaction logs in `DSE_6`), on which the transaction logs kept
   at the restore and the `find` for older ones (section 4), the entry `s6-txn` (section 6), F2's WARN on a legacy log
   record and the offline sstable tools paragraph (section 3b) rest, was not part of this approval; the owner
   confirmed it the same day (3cy). The choices this docs round made where the items left room were approved the same
   day too (3da).
3cr. (2026-10-21) **`SSTABLE_WITHOUT_TOC` names at most 20 sstables per table** (owner, verbatim: "sounds good"), as
   stage 15 (a)'s next code round made it (`NodeInspector.WITHOUT_TOC_LISTED`).
3cs. (2026-10-21) **The finding code `MIXED_PHASE_MARKER` keeps its name** (owner, verbatim: "okay"), although its note
   now covers the state after the last rollback too.
3ct. (2026-10-21) **The DSE constants of the on-disk half stay next to their code** (owner, verbatim: "okay"), as §1's
   exception says: `MetadataCollector.DSE_6_CELL_COUNT_BUCKETS` and `DseTransactionLogs`' operation types, not in
   `DseCompat`.
3cu. (2026-10-21) **The runbooks credit no runs** (owner, verbatim: "no need to mention the runs in runbooks, they are
   not useful for the audience of the runbook (the operators that will execute the operations do not care about how they
   have been decided and writtern or tested). please have a look and remove references to specific IDs of tests of
   decisions"). Settles R11 (13): the header does not credit L04, and its Validated matrix and Not validated list keep
   their content; the reference's credits of the lab rounds and local runs become plain statements of what is and is not
   validated.
3cv. (2026-10-21) **The user-facing documents carry no ids** (owner, verbatim: "in user facing docs: RUNBOOK, SECURITY,
   OVERVIEW... let's not reference to question/decision/tests ids. they are not meaniful for the audience"). Applied to
   `RUNBOOK.md`, `RUNBOOK-REFERENCE.md`, `SECURITY.md`, `OVERVIEW.md` and `PREFLIGHT.md` (§1): no question, answer,
   decision, local run, lab round or milestone, stage, test class, runbook change, pull request or commit; section,
   item, step and check labels, anchors and preflight finding codes stay. So the reference does not name decision 3cp
   either; its Header history becomes a short version history, and the old one moves, word for word, to
   `plan/runbook-sources.md`, which maps each section to the decisions, answers and runs behind it. Check (g) of
   `tools/check-runbook-split.sh`, which compared the reference with version 1.2 word for word, now checks that the
   five documents hold no such id. Supersedes points (2), (3) and (4) of 3cj, with 3cq.
3cw. (2026-10-21) **The integration pull request carries `RUNBOOK.md` and `SECURITY.md`, and the code-only view the
   general documents** (owner, verbatim: "these should be in the integration PR, but let's also add the general docs
   (RUNBOOK, SECURITY, OVERVIEW) in the code-only branch, so that it is easier to grab the context for the readers").
   `OVERVIEW.md` §8 says so; the code-only view (branch `dse-to-cc5-code-only`, fork PR #45) is refreshed with
   `RUNBOOK.md`, `SECURITY.md` and `OVERVIEW.md` in a separate task after this docs round. *Done 2026-10-22 (the same
   branch and pull request, from `dse-to-cc5-integration` at `bb62837c003`, on the merge base `de679319333`): the view
   carries `RUNBOOK.md`, `RUNBOOK-REFERENCE.md`, `SECURITY.md`, `OVERVIEW.md`, `PREFLIGHT.md`, `README.md`,
   `HISTORY.md`, `plan/stages.md` and the design notes they link to; those documents predated decision 3de. Refreshed
   again on 2026-10-22 onto the new merge base `890bab186fb`, with decision 3de's documents (3de (6)), and onto
   `8cccc5f3ed9` (3dg).*
3cx. (2026-10-21) **The gate of 3ch runs this work's own test classes** (owner, on the SAI vector tests: running them
   "seems a waste of time and resources"). `plan/gate-3ch-unit-classes.txt` is rebuilt from the test classes changed in
   `dse-to-cc5-integration` against its merge base with `origin/main-5.0` (not against this work's first base, which
   pulled in the test classes changed only by the merge of `origin/main-5.0`, the SAI `VectorSiftSmall*` classes among
   them), plus the classes whose name contains `Dse`, those of `io.sstable.metadata` and `tools.dsepreflight`,
   `ConnectionTest` and `ProxyHandlerConnectionsTest`: 76 classes, where the list of stage 15 (a)'s next code round
   had 152. DSE has no vector support; the `VectorSiftSmallTest` and `VectorSiftSmallLegacyTest` recall failures of that
   round are outside this work, with no further runs (§1). *Corrected by decision 3fd: DSE 6.9 has vector columns and
   indexes; ANN workloads are out of scope of the upgrade, so the conclusion stands.*
3cy. (2026-10-21) **The transaction log change is confirmed** (owner, verbatim: "86abd26f366 confirmed"): HCD 2.0 in
   `DSE_6`, the node and the offline tools, names its transaction logs as DSE 6 reads them and writes their remove
   records with the update time DSE checks (stage 15 (a)'s code round, fork PR #62, `86abd26f366`), beyond the two
   outcomes the rollback test's follow-up had planned. It is no longer open; the runbook passages that rest on it (3cq)
   stay as they are.
3cz. (2026-10-21) **The runbook sets no JDK for DSE** (owner, verbatim: "do not care about the JDK-8177809, it does not
   affect our work. DSE users already run DSE on a supported JDK, for our testing let's keep running with the JDK we are
   used to use"). R10 (6)'s requirement (DSE 6.8 on JDK 11 or a JDK 8 build with the fix of JDK-8177809) and the
   correction proposed after A60 (DSE 6.9 on JDK 11 only, the JDK 8 update L03 ran) are removed from `RUNBOOK.md` and
   `RUNBOOK-REFERENCE.md`; neither names a JDK for DSE. A60's JDK point (Q60.3 (d)) is moot, and L03's "Not covered"
   item on an older JDK 8 build is no longer followed.
3da. (2026-10-21) **The choices made where R11 left room are approved** (owner, verbatim: "approved all"): the upgrade
   marker after the last rollback kept while the node may be upgraded again and deleted when the upgrade is abandoned
   for good (L04's proposal, R11 (10)); section 3b step 3 keeping `-Dcassandra.trie_index_format_version=bb`, with the
   reason (R11 (5)); the completion of a transaction log by hand only with the upgrade owner's go-ahead (R10 (2), (3)).
3db. (2026-10-21) **The two runbook corrections after A60 are approved** (owner, verbatim: "approved"): (1) the
   `TOC.txt` passage of section 1 item 0 (DSE 6.8 and 6.9 alike; DSE's whole-sstable line `Writing entire component
   DATA` accepted beside the partial one, in `system.log` or `debug.log`), correcting R11 (3); (2) section 4's restore
   block and its undo, with the corrected removal paths, rewriting R11 (9). The "awaiting the upgrade owner's approval"
   wording leaves `RUNBOOK.md`'s status block, the reference's Header history and `PREFLIGHT.md` (no ids there, 3cv);
   `RUNBOOK.md` stays version 2.1, with the corrections approved on 2026-10-21. The owner left the two questions of the
   A60 code round to this work (verbatim: "let's ask Bob if you need it"): whether `SSTABLE_WITHOUT_TOC`'s remedy names
   DSE's `nodetool verify`, and whether `MIXED_PHASE_MARKER`'s note says "while the node may be upgraded again". A60
   Q60.4 already answers the first from DSE's code (DSE's `Verifier` writes a missing `TOC.txt`), so no new question
   goes to the collector. The code round puts "while the node may be upgraded again" in the note, as the runbook says
   (3da), and leaves `nodetool verify` out of the remedy (stage 15 (a), the A60 code round: the reasons).
3dc. (2026-10-21) **No build date in the runbook** (owner, verbatim: "no need to specify any build date, anywhere. in
   any case the runbook will be used only when the whole work is committed and a new release is cut."). The header's
   "Build required" row and section 1's "Build requirement" of `RUNBOOK.md` and `RUNBOOK-REFERENCE.md` name the HCD 2.0
   release that contains the whole DSE 6 compatibility work, including its sync with the `main-5.0` code line, run on
   JDK 17, without a date; every caveat on a build older than a date or than the required one goes, and so does the
   reference's list of what each dated build added, kept for traceability in `plan/runbook-sources.md` ("Version 2.2:
   the build dates removed"); the version history keeps its approval dates. Section 4's check for a transaction log
   named `bti-*_txn_*.log` before DSE starts stays, the log now "not expected" rather than "from a build older than the
   required one", with its reason (such a log comes only from HCD 2.0 run with a configuration other than `DSE_6`, such
   as an offline tool run with another `cassandra.yaml`: section 3b, "Offline sstable tools"). The runbook becomes
   version 2.2, in both files (`SECURITY.md`, `OVERVIEW.md` and `README.md` follow). This settles the open point of the
   A60 code round (a build made earlier on 2026-10-21 met the date and printed the older preflight texts): the release
   holds the whole work. It supersedes the dates of 3bl, 3bu, 3cd and 3cq (R10 (1), R11 (12)) and point (1) of 3cp;
   `PREFLIGHT.md`, `SECURITY.md` and `OVERVIEW.md` named no build date (`OVERVIEW.md` §8's "as of 2026-10-20" dates a
   measurement of the code, not a build, and stays). The other wording changed with it is written beyond the ruling, for
   the owner's confirmation: "development builds of this work" for the validated runs; the reason given for a `bti-` log
   in section 4; the batches sentence of section 3b; section 3b step 6c and the quick check of section 1 without an
   older build to contrast with; section 3b's "Expect a few …" on schema pulls; the reference's TDE note ("this work was
   synced with") and appendix A ("the required build"); "DSE 6.8 with the required build" out of "Not validated". The
   version number 2.2 rests on the ruling (3cq counts the approved changes); the reference's Header history says that
   the wording awaits the upgrade owner's confirmation. At the release cut, the header row and section 1 can name the
   release's version number and how to read it from the tarball (a release task, stage 15 (a)). *The wording written
   beyond the ruling was approved on 2026-10-22 (decision 3de (1)); the Header history says so.*
3dd. (2026-10-22) **A61 recorded and the A61 code round merged; the first version's scope stated as out of scope in the
   user-facing documents; the runbook corrections of this docs round await the upgrade owner's approval** (approved on
   2026-10-22, decision 3de (1)). (1) A61 (the owner put the three questions to the collector directly on 2026-10-21;
   reviewed in `collect/REVIEW-ROUND3.md`): DSE logs both `ZeroCopySSTableWriter` lines (`Writing entire component …`,
   `Writing partial component …`) at INFO, in every release 6.8.0 to 6.9.26, and its shipped `logback.xml` writes INFO
   and above to `system.log`; A60 review follow-up 5 is closed. (2) The A61 code round (stage 15 (a), fork PR #68,
   merged; the record is in stage 15 (a)): `SSTABLE_WITHOUT_TOC`'s remedy looks for both lines in DSE's `system.log` or
   its archives only; the EC2 naming WARN of the startup checks cites "section 1, item 0" with the comma (the owner,
   verbatim: "fix it"), and so do the javadocs of `ClusterAggregate` and `NodeInspector.legacyPortRestart` ("section 3b,
   step 3"). (3) The owner's scope for the first version (2026-10-21, verbatim: "TDE, docker tests and testing at scale
   are out of scope for now"): the user-facing documents present TDE (with KMIP), the docker-based upgrade tests (stage
   13) and the validation at scale as out of scope of this version, never as pending work; in this plan stage 13, stage
   14's scale part (3ak) and stage 15's TDE work (3ck) stay where they are, not scheduled. (4) The runbook corrections,
   both files, version 2.2 kept, **awaiting the upgrade owner's approval** (the status block of `RUNBOOK.md` and the
   reference's Header history said so until decision 3de (1) approved them): (a) section 1 item 0: the whole-sstable
   line is looked for in `system.log` or its archives, like the partial one; "`debug.log` … its log level was not
   checked" goes (a correction of the text 3db approved; the reference says that DSE logs both lines at INFO); (b)
   appendix A.2 of the reference quotes the EC2 naming WARN with "section 1, item 0", as the code now logs it; (c)
   section 0 and "Not validated": clusters of tens to hundreds of nodes "out of scope of this version" where
   `RUNBOOK.md` said "deferred" and the reference "deferred until cloud VMs are available"; in the reference, TDE "out
   of scope of this version" where it said "not supported yet" and "planned for a later version", and "The upgrade of a
   cluster with TDE was not tested." in place of the known open TDE bugs of the `main-5.0` code this work was synced
   with (that code already holds their fixes: 3i's update, stage 15 (a)), KMIP "out of scope of this version" where it
   said "not supported in this version", "HCD 2.0 has no KMIP key provider yet" and "expected in later `main-5.0` code",
   and the "Not validated" item "TDE." now "TDE and KMIP: out of scope of this version (section 0)", as `RUNBOOK.md` now
   says; in `RUNBOOK.md`, section 0's TDE item is headed "No encrypted (TDE) tables, no KMIP key provider: out of scope
   of this version." and its KMIP sentence ends "is out of scope of this version", where they said "No encrypted (TDE)
   tables, no KMIP key provider." and "is not supported.", and its "Not validated" item "TDE and KMIP: out of scope"
   gains "of this version". (5) Not runbook changes, made with them: `PREFLIGHT.md`'s `SSTABLE_WITHOUT_TOC` remedy
   column in the words of the tool's remedy (no `debug.log`), its `TDE_TABLE` row "out of scope of this upgrade", as its
   `system_info_encryption` finding says, where it said "for now"; `OVERVIEW.md` §5 and §6 (an "Out of scope of this
   version" item: TDE and KMIP, upgrade tests with docker images of DSE and HCD 2.0, validation at scale; TDE no longer
   "planned … but parked"; "deferred" gone), §6's status line on the wording awaiting the owner, and §8's counts
   measured again as of 2026-10-21 (151 main files, +21,469/−539; 476 test files, +48,864/−290; `MetadataCollector` and
   its test in group 6); `README.md`'s scope note of 2026-10-15 follows 3cu (no run credited since version 2.1);
   `SECURITY.md` needed no change. `plan/runbook-sources.md` lists the sources ("Corrections after A61 and the
   consistency pass").
3de. (2026-10-22) **Runbook 2.2 approved in full; the second sync with `main-5.0` and the javadoc reflow; the memtable
   pin out of the user-facing documents; no M1 re-run owed for that sync.** (1) The owner, verbatim "approved", on the
   wording written beyond 3dc (its seven points: "development builds of this work" for the validated runs; the reason
   given for a `bti-` log in section 4; the batches sentence of section 3b; section 3b step 6c and the quick check of
   section 1 without an older build to contrast with; section 3b's "Expect a few …" on schema pulls; the reference's TDE
   note and appendix A ("the required build"); "DSE 6.8 with the required build" out of "Not validated"), and, verbatim
   "approved", on 3dd's runbook corrections (its point (4)). The "awaiting" wording leaves `RUNBOOK.md`'s status block
   (now "version 2.2 names the HCD 2.0 release required, without a build date, and was approved by the upgrade owner on
   2026-10-21 and 2026-10-22, its corrections of 2026-10-22 included"), the reference's Header history (version 2.2:
   "Approved by the upgrade owner on 2026-10-21 (the ruling) and on 2026-10-22 (the wording written beyond it).
   Corrected, and approved by the upgrade owner, on 2026-10-22: …"), `OVERVIEW.md` §6, `README.md` and
   `plan/runbook-sources.md`; in this plan 3dc, 3dd and stage 15 (a)'s lists of what is left say that it was approved.
   The runbook stays version 2.2, which the approval completes. (2) The owner, verbatim "let's do both", on the reflow
   of `withoutTocRemedy`'s javadoc left of stage 15 (a) and a second sync with `main-5.0`: fork PR #70, branch
   `dse-to-cc5-sync-main-5.0-2`, the merge `0e02410b8a0` of `eolivelli/main-5.0` at `890bab186fb` (CNDB-19778, the
   TrieMemtable read path; equal to `origin/main-5.0`), without conflicts, the `trie_stage2` default of
   `conf/cassandra.yaml` kept, and `1eea19b1095`, the javadoc rewrapped at 120 columns; merged into
   `dse-to-cc5-s14-multidc` as `9879321f2c8` and into `dse-to-cc5-integration` as `a64baec4b8f`. The merge base with
   `main-5.0` is now `890bab186fb` (it was `de679319333`). The record and its gate are in stage 15 (a). (3) The owner on
   the pin of `TrieMemtableStage2`, verbatim: "the temporary hack of pinning TrieMemtableStage2 is due to the fact that
   we are aware of some performance regression with the default TrieMemtable implementation. This hack will be removed
   once all the fixes are in place. HCD 2.0 currently forces the stage2 implementation." It is recorded at 3cb, in this
   plan only. (4) The owner, on whether the runbook should tell operators to keep the shipped
   `default: inherits: trie_stage2` entry, verbatim: "ignore the trie_stage2 in the RUNBOOK, it is not relevant to this
   work. it is relevant only when we want to compare performance (that is outside the scope of this work)". The
   user-facing documents say nothing about the memtable pin: `OVERVIEW.md` drops it from §6 ("The build"), from group 2
   of §8 (its "What it does" and its risk for `NONE` mode) and from §8's "How `NONE` mode stays unchanged"; the
   reference's Header history drops it from version 1.2's revision of 2026-10-20; `RUNBOOK.md`, `SECURITY.md` and
   `PREFLIGHT.md` did not name it (3dc had already taken it out of the build requirement that 3cd wrote). The pin
   itself, its comment in `conf/cassandra.yaml` and `conf/cassandra_latest.yaml` (3cm) and
   `DefaultMemtableConfigurationTest` stay. So `OVERVIEW.md` §8, the guide for code reviewers, deliberately leaves out
   the one change of group 2 that applies in `NONE` mode too (the default memtable of the two shipped files); whether §8
   may keep one neutral sentence on it is a question for the owner. *Settled on 2026-10-22: the owner, verbatim "no
   need to mention the change to the default memtable because it is a temporary hack for performance"; §8 keeps no
   sentence on it.* (5) The owner, verbatim "skip", on stage 15 (a)'s M1 re-run on DSE 6.8.65 after a sync, for this
   one-commit sync: it is not owed. Nodes on the shipped default memtable, `TrieMemtableStage2`, do not use the changed
   read path, and its other change only drops the complex deletions of dropped columns, as sstable reads already
   did. (6) `OVERVIEW.md` §8's counts measured again as of 2026-10-22 against the new merge base, as before (`git diff
   --numstat` without `docs/` and `AGENTS.md`): 151 main files, +21,470/−539; 476 test files, +48,864/−290; 627 files,
   +70,334/−829; the one line more is `1eea19b1095`'s, in group 12 (13 main files, +6,840/−1). The code-only view (fork
   PR #45, branch `dse-to-cc5-code-only`) was refreshed with the general documents (3cw) on 2026-10-22, before this
   decision, from `dse-to-cc5-integration` at `bb62837c003`, on the old merge base `de679319333`: its documents still
   hold the "awaiting" wording of (1) and the memtable pin of (4), which its next refresh, onto the new merge base,
   removes; it is refreshed only when the owner asks. *Update (2026-10-22): the owner had already asked, on the evening
   of 2026-10-21, verbatim "When you are done with all the work, please refresh the code only view, the OVERVIEW, the
   RUNBOOK." `OVERVIEW.md` was refreshed by 3dd and by (6) here; `RUNBOOK.md` by 3dd, and it needed no change beyond
   (1), staying version 2.2. The view was refreshed onto the new merge base `890bab186fb`, with this decision's
   documents, and again after (4) was settled.*
3df. (2026-10-22) **A workspace skill for the collector: the lab demo of the whole upgrade, from two tarballs** (owner,
   verbatim: "I want to add a skill for Bob to set up the lab, then install DSE (default 3 nodes, 1 DC), verify it
   works, then upgrade to HCD 2.0, verify it works and then finalize the upgrade."). The skill takes the DSE tarball and
   the HCD 2.0 tarball and builds nothing; the lab learns the layout of the HCD product tarball (its branch
   `hcd-layout`); step 1 pulls the branch checked out, `dse-to-cc5` or `dse-to-cc5-integration`. `.bob/` is project
   tooling, not product code: it reaches `dse-to-cc5-integration` with the next docs merge, as `AGENTS.md` does, the
   code-only view leaves it out, and `OVERVIEW.md` §8's counts leave it out with `docs/` and `AGENTS.md`. Details in
   `HISTORY.md` (2026-10-22). The fixes after the collector's first run are 3dh.
3dg. (2026-10-22) **The third sync with `main-5.0`** (owner, verbatim: "Please merge latest commits so that the diffs
   are better."): fork PR #74, branch `dse-to-cc5-sync-main-5.0-3`, the merge `9d1a02c7dbe` of `eolivelli/main-5.0` at
   `8cccc5f3ed9` (CNDB-19877: the OpOrder unlinking and the memtable recycling state; equal to `origin/main-5.0`),
   without conflicts, the `trie_stage2` default of `conf/cassandra.yaml` and `conf/cassandra_latest.yaml` kept; merged
   into `dse-to-cc5-s14-multidc` as `b82bd7f4b32` and into `dse-to-cc5-integration` as `74fa381df81`. The merge base
   with `main-5.0` is now `8cccc5f3ed9` (it was `890bab186fb`). The record and its gate are in stage 15 (a).
   `OVERVIEW.md` §8's counts, measured again against the new merge base, are unchanged (151 main files, +21,470/−539;
   476 test files, +48,864/−290; 627 files, +70,334/−829). On stage 15 (a)'s M1 re-run on DSE 6.8.65 after this sync,
   the owner, verbatim: "skip". So it is not owed, although the reason recorded with 3de (5), which skipped it for the
   second sync (nodes on the shipped default memtable did not take that change), does not hold for this one, which
   reaches every node (every OpOrder, every flush of a `TrieMemtableStage2` table). It does so only through memory and
   garbage collection, not through what is read, written or sent. The code-only view (fork PR #45) was refreshed on
   2026-10-22 at the owner's request (verbatim "Please refresh the code view") from `dse-to-cc5-integration` at
   `6b64fd6f88b` onto `8cccc5f3ed9`; its documents predate this decision's "skip", which its next refresh brings.
   Details in `HISTORY.md` (2026-10-22).
3dh. (2026-10-25) **The lab demo skill (3df) after the collector's first context-free run**: green end to end on
   2026-10-23, with a network outage of the host (two VPNs broke the NAT of the VMs; the block was run again once the
   owner closed them). The owner passed on the collector's nine findings, all fixed. Every block that runs a playbook
   runs in the background with `long <name>`, and `wt <name>` waits for it at most 4 minutes per call (the collector's
   commands end after 270 seconds); the settings file is one per lab (`current-<VM prefix>`), and a fresh source of
   `lab-env.sh` is refused while its run has not ended, unless `--new`; a rerun keeps the earlier outputs as
   `<name>.failed-<n>.<ext>` (`rerun` after `need`), allowed in steps 7 and 9 as before, after a `mem` stop (a closing
   `mem` alone, as `04b` or `05b`) and after a lab network problem outside the upgrade and the flag drop; `mem` looks
   twice at the containers; `net` checks that each VM reaches the package mirrors, and the lab's `dnf` tasks retry (lab
   branch `bob-run1-fixes`); `pb` works for every playbook. Details in `HISTORY.md` (2026-10-25). The fixes after the
   collector's second run are 3di.
3di. (2026-10-26) **The lab demo skill after the collector's second context-free run**: green end to end on
   2026-10-25, no rerun, the long blocks and `wt` working in the collector's own tool. The collector's eight unclear
   spots are fixed: every command loads the settings file first, as each call of the tool runs in a new shell (a load
   prints one short line); a rule says how to ask the user without assuming a tool the collector may not have; step 1
   says when its pull changed the skill, which is then read again from step 0; step 4 checks the host's connected
   VPNs first with `vpn` (new in `lab-env.sh`) and says it is short; the poll rule says the tool's warning about
   repeated calls is expected; steps 7 and 8 explain the canary marks. Details in `HISTORY.md` (2026-10-26). The
   run data the skill records is 3dj.
3dj. (2026-10-26) **The lab demo skill records its run data in a machine-readable form** (owner, verbatim: "we should
   improve the exiting skill to collect data in a well known format, machine readable"), so that a later skill can build
   a visual report from it. The helpers of `lab-env.sh` record, from step 3 on and without printing a line more, what
   they already find into `$C/run.jsonl` (JSON Lines, schema `lab-demo-run/1`), through `run-data.py` beside it (Python
   3.10 or later, standard library only); step 10's `rundata` writes `$C/summary.json` (schema `lab-demo-summary/1`) and
   validates both; each step gets a status (green, red or incomplete) as the skill judges its lines. A recording that
   fails never fails a block or changes its exit status; it leaves a line in `$C/run-data.log`, which `rundata` reports.
   `from-outputs` rebuilds the same data, with the same parsers, for an earlier run (the owner added: the report must
   work on runs that already happened), and never overwrites the run data of a live recording. The blocks change only by
   `step <n>` at the start of each step's first block, `chk 04` in place of step 4's inline host check, and step 10's
   `rundata`; no expected line of steps 3 to 9 changed. Details in `HISTORY.md` (2026-10-26). The visual report
   built from that data is 3dk.
3dk. (2026-10-26) **A second skill for the collector: the visual report of one run of the lab demo** (owner, verbatim:
   "I would like to have the test run produce a visual report of the execution of the test. Something like a directory
   with HTML files that contain a visual representation of the operations, the outcomes, the status of the system at
   each step.", "it is fine to create another SKILL for Bob, to take the results of a run and produce that report, with
   some companion scripts" and "we can iterate on the second skill and run it multiple times, this is why I want a new
   skill, so that we can test it independently without re-running the entire procedure"). `.bob/skills/lab-demo-report`
   builds `$C/report/` (an overview, a page per step 3 to 10 and an about page: static HTML, inline CSS and SVG, no
   script, no network) from the run data of 3dj, through `report.py` (Python 3.10 or later, standard library only),
   which imports `run-data.py` and rebuilds the data of a run without `run.jsonl` into `run-from-outputs.jsonl`, never
   over a live recording; `check` verifies a report and `selftest` the script's own cases. The collector runs one
   command and copies two lines, and never writes or edits the generated files. `run-data.py` keeps its schemas (a
   parser of a canary report's times added, three parts of the summary and the two writers of `from-outputs` made
   functions). The lab demo skill's step 10 builds and checks the report after `rundata`; no other expected line
   changed. The owner, on the draft reports of the collector's two runs: "the reports are good". Details in `HISTORY.md`
   (2026-10-26). The smaller VMs of the lab demo by default are 3dl.
3dl. (2026-10-27) **The lab demo skill on smaller VMs by default** (owner, verbatim: "The skill to run the end to end
   procedure requires 16GM of memory, is it possible to shrink this requirement ? Otherwise most of the times we have
   to stop other things on the machine", then "Go with the small profile."). Step 0 gets a VM size, `small` (the
   default: node VMs of 2048 MB with heaps of 531 MB, a tools VM of 1024 MB, the sizing of the lab's two-DC runs) or
   `large` (the earlier `one-dc` sizing, 4096 MB and 2048 MB; `one-dc` only, `two-dc` with `large` refused), given to
   `lab-env.sh` as its second argument and kept in the settings file. The host memory check before the VMs start is the
   VMs' memory plus 2048 MB, computed as `HOST_MIN_MB`: 9216 for `one-dc small`, 16384 for `one-dc large`, 15360 for
   `two-dc`; `mem` prints and writes its minimum in its verdict line, so the expected lines are exact (and a
   `MEMORY LOW` no longer also prints `CONTAINERS RUNNING`). The run data records the VM size (an optional field of
   `run-start`; the minimum of a `mem` from its file), the report shows it; no schema version changed. Not run end to
   end with this skill yet. Details in `HISTORY.md` (2026-10-27). The split of the work into pull requests is 3dm.
3dm. (2026-10-27) **The work split into pull requests** (owner, verbatim: "The team approved the plan and the work we
   have done so far. Now we have to transform this work into something that is production ready. The main task is to
   split the work into several, smaller, self contained, PR, that can be stacked if needed." and "In such patches we
   don't need the history or plans... they belong to the integration branch. Only code changes"). `plan/patches.md`:
   26 pull requests on the fork, P00 to P25, branches `dse6/pNN-<topic>`, each with its files, tests, size, base,
   joins and gate; the merge waves; the completeness check against the integration branch, which takes every cleanup a
   patch makes; no document in any patch. The owner on the draft's questions, verbatim: the DSE-written fixtures "Yes,
   as they are"; the runtime messages that cite the runbook or SECURITY.md "Drop the references" (cleanup C6); the
   codename in user-visible names "Rename to hcd" (cleanup C7: `pre-hcd-` snapshots, `.imported-by-hcd-` marker, with
   the runbook, its reference, PREFLIGHT.md and the lab at the same time). Also decided: the in-JVM dtest framework fix
   is its own PR (P00), and `DseCompat` lands whole in the flag's patch (P02). On the `optimizer_options` of CNDB-19234
   towards DSE 6 peers, verbatim: "Yes refuse it": the read guard refuses them in `DSE_6` as it refuses index hints
   (new code in P10); CNDB-19234's own check refuses them first whenever a connection below `VERSION_DS_20` exists, so
   whether the DSE-specific refusal also goes there is open (`plan/patches.md` 7.2). Details in `HISTORY.md`
   (2026-10-27).
3dn. (2026-10-28) **The fourth sync with `main-5.0`, SAI optimizer options refused in `DSE_6`, and the first two pull
   requests of the split**: fork PR #76 (merged 2026-10-27), branch `dse-to-cc5-sync-main-5.0-4`, the merge
   `ef94b32c54` of `eolivelli/main-5.0` at `b8bdd16490` (the new merge base; it was `8cccc5f3ed9`), the
   `BatchlogManager` conflict in the imports only, and four follow-ups, the last of which, `70e73478bd`, makes the read
   guard refuse SAI optimizer options in `DSE_6` (option (a) of `plan/patches.md` 7.2.1, awaiting the owner's
   confirmation; count `read with an SAI optimizer option`); merged into `dse-to-cc5-s14-multidc` as `7821686b8e` and
   into `dse-to-cc5-integration` as `04c8b7a9e5`. The record and its gate are in stage 15 (a); the M1 re-run is
   proposed to be skipped, awaiting the owner. The runbook's A.8 (both files) names the new refusal, awaiting the
   upgrade owner's approval; `OVERVIEW.md` §8's counts are measured again. The first two patches are open: P00, PR #75,
   branch `dse6/p00-dtest-instance-stop` (`c50b1bc7e8`), and P01, PR #77, branch `dse6/p01-fixtures` (`d6e167015c`),
   both on `main-5.0` at `b8bdd16490`; their fixes are on `dse-to-cc5-split-fixes` (`357e1c5f0c`, `14868e32a0`),
   merged into `dse-to-cc5-integration` as `cacea6614f`. `plan/patches.md` is updated: the opening, 1.2, 1.3, C7, the
   summary, P00, P01, P10, P13, sections 4 and 6, 7.1.4, 7.2.1, 7.3.4 and section 8. Details in `HISTORY.md`
   (2026-10-28). *The owner answered the three open points on 2026-10-28 (decision 3do): option (a) confirmed, the
   A.8 correction approved, the M1 re-run skipped.*
3do. (2026-10-28) **The owner's answers to 3dn; texts accurate per patch; P02 opened.** The owner chose among the
   options put to them, verbatim: on the SAI optimizer options, "Confirm (a)": the refusal stays in `DseReadGuard` as
   `70e73478bd` implements it, `main-5.0`'s `OptimizerOptions` unchanged (`plan/patches.md` 7.1.5 and 7.2.1); on the
   runbook's A.8 correction, "Approved": the notes saying it awaited approval are gone from the status block of
   `RUNBOOK.md`, the reference's Header history and `README.md`, and `OVERVIEW.md` §6 now names that correction and its
   approval; on stage 15 (a)'s M1 re-run on DSE 6.8.65 after the fourth sync, "Skip", as for the second (3de (5)) and
   the third (3dg); on how the texts of a patch read, "Accurate per patch": the texts of each pull request (the
   `conf/cassandra.yaml` comments, the `Config` javadoc, log and error messages, other javadoc and comments, the
   descriptions of `nodetool` commands) describe only what that patch does, and later patches extend them back to the
   integration branch's wording (`plan/patches.md` 1.8; the completeness check still applies, a conflict between sibling
   patches on such a text, or on the `compatstatus` code and test assertions they extend side by side, being resolved
   with the integration branch's content). P02 is open: draft PR #78, branch `dse6/p02-flag` on `dse6/p01-fixtures`,
   commit `fab24a8eb1`, a commit with its text fixes to follow; three review rounds, its gate green. Beyond the plan: a
   new `DseCompatTest` (the release-version test moved there from `DseDialectVersionsTest`), `CompatStatusTest` trimmed
   by method and assertion (P05, P06, P09, P11, P16 and P17 restore what it leaves out), `CompatStatus` with P02's lines
   only (the same patches restore the integration content of `CompatStatus`, `CompatStatusTest` and
   `Dse6ModeSmokeTest`), and one `compatstatus` line for a server without the attributes. Its fixes are `32dad18ee3` on
   `dse-to-cc5-split-fixes`, built on the integration branch at `212662f107`, which fast-forwarded to it
   (`plan/patches.md` section 6 now allows that); the integration tests green. `OVERVIEW.md` §8's counts measured again
   against `b8bdd16490` (151 main files, +21,493/−539; 479 test files, +49,977/−290; 630 files, +71,470/−829). Details
   in `HISTORY.md` (2026-10-28).
3dp. (2026-10-28) **P02's texts accurate per patch; the `compatstatus` tests split by patch; the `dse6-split` label.**
   P02's text fixes (rule 1.8 of `plan/patches.md`) were squashed into its one commit and force-pushed: `2a73758d2f`,
   then `ddc2303024` (a counter reset in `CompatStatusTest`); PR #78 stays a draft. The sentences P02 leaves out are
   listed under P02 ("Texts restored by later patches"), by the patch that restores each (P09, P10, P11, P12, P15);
   those patches have a "Restores" item and a longer file list (P09 both yaml files; P11 both yaml files, `Config` and
   `DatabaseDescriptor`, among others; the shared-files table names every file and hunk). P12 also rewords the ambiguous
   end ("or 'none'") of the `dse_version` refusal on both sides. On the integration branch, `f7ea1c46e7` on
   `dse-to-cc5-split-fixes` (the integration branch fast-forwarded to it) splits `CompatStatusTest`'s method of five
   features into one `DSE_6` method per patch (P02's `printsTheDialectPeersAndTheRefusalsInDse6Mode`, byte for byte as
   in the PR; `printsTheRecordInDse6Mode`, P05; `printsTheSaiVersionPinInDse6Mode`, P09;
   `printsTheAccessControlCheckInDse6Mode`, P16; `printsTheNonCoreTracesInDse6Mode`, P17): 15 tests, was 11; the SAI
   assertions of `Dse6ModeSmokeTest` move to the helper `assertSaiVersionPinned(cluster, out)`, which P09 adds. Rule
   1.8, the entries of P05, P09, P16 and P17, the shared-files table and section 5 say so; three methods that mix
   sibling patches remain the known conflict points, and P06 drops from `printsDseLoneWriteGrants` the two assertions on
   P11's line. Whether P15 restores "chosen by the guards" is put to the owner (`plan/patches.md` 7.2.2). The owner,
   verbatim: "can you please mark each PR of this series with a GH label ? I will use that label to check the status of
   the porting to origin": the label `dse6-split` is on #75, #77 and #78, and every later PR gets it when opened
   (`plan/patches.md` section 4, 7.1.7 and section 8). P03 is in progress. `OVERVIEW.md` §8's test counts measured again
   (479 test files, +50,050/−290; 630 files, +71,543/−829). Details in `HISTORY.md` (2026-10-28).
3dq. (2026-10-28) **P03 opened; the wording of `DseCompatRefusals` decided; P04 in progress.** P03 is open: draft PR #79
   (label `dse6-split`), branch `dse6/p03-dse-local-keyspaces`, one commit `ef9ab28d88` on `main-5.0` at `b8bdd16490`;
   three review rounds, its gate green. Beyond the plan: a new `schema/DseLocalKeyspacesTest` (3 tests; the plan had no
   test of P03's `Schema` filter and loading from `system_schema`, `DseSchemaLoadTest` being P17's); new code in
   `StorageService.getEffectiveOwnership(null)`, what `nodetool status`, `ring` and `describecluster` use without a
   keyspace, which compares the replication settings of `getNonLocalStrategyKeyspaces()` minus the replicated system
   keyspaces instead of `getUserKeyspaces()`, so a DSE local keyspace alone no longer makes the effective ownership
   "meaningless" (a 13th call site and a behaviour outside `DSE_6`, `plan/patches.md` 1.2); two javadocs that no longer
   refer to the internode compatibility mode and a corrected ordering comment of `Schema.setDistributedKeyspaces`.
   Reverting the `SchemaArgsParser` change, the default keyspace of the range-to-endpoint map or the effective-ownership
   change, one at a time, each fails the new test. Its fixes are `031262ddbe` on `dse-to-cc5-split-fixes`, built on the
   integration branch at `623eb5b853`, which fast-forwarded to it; tested there, `DseSchemaLoadTest` (4) included. P03
   leaves out no text (rule 1.8). `plan/patches.md` 7.2.2, decided 2026-10-28 by the plan's owner-delegate (not by the
   owner, who may still overrule it): (b), "chosen by the callers" in the `DseCompatRefusals` javadoc on both sides
   (P07, P10 and P14 also count refusals and are not guards); P15 does not restore "chosen by the guards"; the next
   commit on `dse-to-cc5-split-fixes` (or a commit of its own for P02) ports P02's word to the integration branch (an
   open item of `plan/patches.md` section 6, owed before P15 is cut). P04 is in progress: its branch
   `dse6/p04-nodes-import` is being cut on `dse6/p02-flag`, with cleanup C7 (the import marker names). `OVERVIEW.md`
   §8's counts measured again against `b8bdd16490` (151 main files, +21,499/−540; 480 test files, +50,280/−290; 631
   files, +71,779/−830). Details in `HISTORY.md` (2026-10-28).
3dr. (2026-10-28) **P04 opened; a DSE node started without the mode left as it is; the import marker renamed in the
   documents and the lab.** P04 is open: draft PR #80 (label `dse6-split`), branch `dse6/p04-nodes-import`, one commit
   on `dse6/p02-flag` (`7b3f0f804b`, re-pushed with P01 to P03 as `26c0f352e5`, the same trees); seven review rounds,
   its gate green. The files as planned; beyond the plan, the `DseCompat` and `EndpointMessagingVersions` imports of
   `CC4NodesFileReaderDseTest` also join P11, a new method `dse6ModeImportsTheMixedPhaseFilesOfOneDataCenter`,
   `readsPeersOfBothVersions` split in two, and review fixes of the import (an interrupted DSE write, the peers import
   after a local re-import, damaged and non-file markers, a CRC32 of each file in the marker, host names refused). Its
   behaviour outside `DSE_6` is a new row of `plan/patches.md` 1.2: a DSE node started without the mode imports DSE's
   node metadata and archives `nodes/` to `nodes.migrated`, where a rollback to DSE does not find it. The owner, asked
   whether to refuse such a start: "Leave as is" (`plan/patches.md` 7.1.8); the runbook and its reference say what that
   start does, and that section 4 step 5 stops and reports a rollback of such a node, the reference listing what it also
   needs (the move back of `nodes.migrated`, the files of that start DSE cannot read); corrections awaiting the upgrade
   owner's approval. A copy of DSE's `nodes/` before the upgrade is put to the owner (`plan/patches.md` 7.2.3). C7's two
   marker names (`.imported-by-hcd-<host id>`, `.hcd-import-marker.tmp`) are in P04, on the integration branch, in the
   runbook and its reference, and in the lab, whose `rollback-node.yml` removes both the old and the new names (the
   tarballs it runs still write the old ones; dropping the old names is an open item of `plan/patches.md` section 6) and
   moves `nodes.migrated` back only when `nodes/` is absent; the submodule points at that lab commit. P17 restores three
   texts P04 leaves out (`DseNodeWorkloads`, `CC4NodesFileReader`). Its fixes are `d5d5c0e7c3` on
   `dse-to-cc5-split-fixes`, built on the integration branch at `b6839b6281`, which fast-forwarded to it; tested there.
   That commit does not carry P02's "chosen by the callers" for `DseCompatRefusals`: P05's does (the open item of
   `plan/patches.md` section 6). P05 is in progress. `OVERVIEW.md` §8's counts measured again against `b8bdd16490` (151
   main files, +21,587/−540; 480 test files, +50,654/−290; 631 files, +72,241/−830). Details in `HISTORY.md`
   (2026-10-28).
3ds. (2026-10-28) **3dr's runbook corrections approved; a copy of DSE's `nodes/` before the first start; the PR commits'
   author.** The owner approved 3dr's runbook corrections ("yes"): the notes that said they awaited approval are gone
   (`RUNBOOK.md`'s status block, the reference's Header history, `OVERVIEW.md` §6, `README.md`,
   `plan/runbook-sources.md`). On `plan/patches.md` 7.2.3, whether section 3b step 1 should also copy `nodes/` aside
   before the first HCD 2.0 start: "yes" (7.1.9). Section 3b step 1 copies `<metadata_directory>/nodes` with `cp -a` to
   `<copies>/pre-cc5-<timestamp>/nodes`, under the snapshot's name, and checks the copy; way back 4 removes it with the
   snapshot; `<copies>` and section 4's `<quarantine>` are kept apart; section 4 step 5, when `nodes/local` is missing,
   moves what HCD 2.0 left next to the copy and puts the copy back, then (awaiting the owner's approval,
   `plan/patches.md` 7.2.4) at every rollback checks with `dsepreflight` that HCD 2.0 left no file DSE cannot read, and
   stops and reports only without a copy or with such a file (a start without the mode but with every other setting of
   section 3b step 3, the SAI pin included, writes none that the check sees); appendix A.2's refusal of a node that
   already ran without the mode, whose files that check stops on, is now always stopped and reported (also awaiting
   approval); not validated. The lab (branch `nodes-copy-rollback`, `f340880`, its master fast-forwarded):
   `upgrade-node.yml` takes the copy next to the snapshot, `rollback-node.yml` puts it back before its preflight run and
   stops without a copy, then runs the check as a report only (its fall-backs to `nodes.migrated` and to the copied
   `local` and `peers` removed, as the runbook has neither); syntax-checked, the shell blocks run on scratch
   directories, no VM run; the submodule points at it. The P00–P04 PR commits were rewritten on the owner's request,
   verbatim: "Please amend all the dse6-split commits so that the git author is enrico.olivelli@ibm.com" (same trees,
   the committer unchanged, a trailing blank line added to each message by the rewrite; P00 `024e4b5ff7`, P01
   `6ee0b0901e`, P02 `995026f296`, P03 `ae25dee2ce`, P04 `26c0f352e5`, the heads 3dr recorded as a re-push with a blank
   line removed); `plan/patches.md` section 4 makes that author a rule, and names the owner's Bob skill
   `.bob/skills/dse6-pr-sync` (`3f7e444818` on the integration branch; the owner: "FYI I have pushed a new Bob skill in
   the integration branch that will allow me to sync the PRs in eolivelli with datastax/cassandra") as the way the PRs
   are ported to `datastax/cassandra`; its fix (base `main-5.0`, the author checked per PR, stacked PRs, the matching of
   merged PRs) is in progress at the owner's request ("please fix the skill and push"). Details in `HISTORY.md`
   (2026-10-28).
3dt. (2026-10-28) **P05 and P06 opened; the `HCD-608: ` prefix; 7.2.4 approved; the skill fixed.** The owner, verbatim:
   "All the PR titles and commit messages should start with HCD-608, because that's the umbrella ticket for the
   initiative, when you have time please fix all the current dse6-split patches and follow this pattern for all the
   patches related to this initiative": every PR title and PR commit subject is `HCD-608: <patch title>` (not the
   commits of `dse-to-cc5-split-fixes`); P00 to P05 were retitled and rewritten, P06 opened so, then the messages of P00
   to P06 cleaned of trailing blank lines with `git stripspace`, the same trees (3ds's note that each ends with an empty
   line is outdated): P00 `86c8705c39`, P01 `db3552a989`, P02 `3f8cc78756`, P03 `ee9089be56`, P04 `244879399b`, P05
   `e24b7f7efd`, P06 `2ab06cc0f8`. On `plan/patches.md` 7.2.4, the check at every rollback and appendix A.2 always
   stopped: "Approve both" (7.1.11); the notes that they awaited approval are gone (`RUNBOOK.md`'s status block, the
   reference's Header history, `OVERVIEW.md` §6, `README.md`, `plan/runbook-sources.md`). The owner's skill
   `dse6-pr-sync` is fixed (`fa9a69efa5` on the integration branch), and its three choices confirmed: "1. yes drafts
   stay draft 2. yes 3. yes" (a draft PR is ported as a draft, new commits reach an open origin PR as a fast-forward,
   the restack of origin PRs is the owner's); porting needs the gh token authorized for the datastax organization's
   single sign-on. P05 is open: draft PR #81, branch `dse6/p05-startup-checks` on `dse6/p02-flag`; six review rounds,
   its gate green; `EndpointMessagingVersions.assume` joins P11, `DsePeersRecordTest`'s one `DsePeers` method P12 (the
   plan's "other `DsePeers` methods" for P11 do not exist); code added in review (`DsePeersRecord.parseEntry`,
   `unparsedEntries`, `persistOn`, `StartupChecks.writeUpgradeMarker`); P11 and P12 restore texts of `DsePeersRecord`
   and of two tests; the open item of 3ds on the `checkDse6Artefacts` javadoc and message stays, as a follow-up commit
   on the PR. Two gaps found when P05 was cut, put to the owner: the WARN of stage 2 above ("P12 is fine": new code of
   P12, 7.1.14) and the drain window of the record of DSE peers ("a later patch is okay": an open item of P15, since
   P03, the only patch that changes `StorageService.drain`, is on `main-5.0`; 7.1.15). Its fixes are `fcbe601220` on
   `dse-to-cc5-split-fixes`, built on the integration branch at `fa9a69efa5`, which fast-forwarded to it; that commit
   also ports P02's "chosen by the callers" to `DseCompatRefusals` (7.2.2's open item closed). P06 is open: draft PR
   #82, branch `dse6/p06-auth-index` on `dse6/p02-flag`; five review rounds and a security check, its gate green;
   `ResourcesTest` touched, `Dse6IndexClassesTest`'s search method joins P17, the branches of `loneDseWriteGrantsSource`
   P16; new rows of `plan/patches.md` 1.2 (`REVOKE MODIFY` also removes DSE's two names, no NPE on a null permissions
   set, `RESTRICT` not read, DSE 6.8's SAI class alias in every mode, `IndexMetadata` with the ignore property, one more
   `compatstatus` line); P14, P15, P16, P17 and P22 restore texts of it; P17 aligns the two remedies for a DSE-only
   index. Its fixes are `3a0f434853` on `dse-to-cc5-split-fixes`, merged into the integration branch as `ff43ae87d1`, a
   merge commit, the owner having pushed there `63b6c1d63d` ("Add DSE 5.1 support feasibility report", on the
   integration branch only, and left there). What a DSE node's `REVOKE MODIFY` removes from a row holding `UPDATE` and
   `TRUNCATE`, not observed when P06 was opened (`plan/patches.md` 7.2.5), was answered the same day on one DSE 6.8.65
   node and one DSE 6.9.26 node: nothing of the pair, and `GRANT MODIFY` stores a literal `MODIFY` on both releases, so
   decision 3f's "DSE stores `GRANT MODIFY` as `UPDATE` + `TRUNCATE`" is wrong (the pair comes from `GRANT ALL`, the
   creator's permissions or two separate grants). The owner: "Keep the pair" (P06 keeps writing the pair in `DSE_6`;
   such a `MODIFY` is revoked on HCD 2.0, or on DSE with `REVOKE UPDATE` and `REVOKE TRUNCATE`; *superseded on
   2026-12-01 by decision 3fn: the name `MODIFY` is written*); a follow-up commit on
   P06's PR corrects its code texts and PR body; `SECURITY.md`, the reference's "Security first" item 2 and
   `plan/runbook-sources.md` are corrected in this round, awaiting the upgrade owner's approval (`plan/patches.md`
   7.2.6). P00 is ported to `origin` (`datastax/cassandra#2733`, label `dse6-ported-to-origin` on the fork PR). P07 is
   in progress. `OVERVIEW.md` §8's counts measured again against `b8bdd16490` (151 main files, +21,749/−541; 481 test
   files, +51,231/−290; 632 files, +72,980/−831). Details in `HISTORY.md` (2026-10-28).
3du. (2026-10-29) **P07 to P09 opened; 7.2.6 approved; P05 on P04; the patch number in the PR titles.** On
   `plan/patches.md` 7.2.6, the corrected texts on how DSE stores `MODIFY`: "Approve" (2026-10-28, 7.1.17); the notes
   that they awaited approval are gone. On the warning of a lone `UPDATE` (2026-10-28): "no need to change the docs to
   add that level of detail, INSERTs are not much different than UPDATE or DELETE" (7.1.18): the warning keeps "inserts,
   updates and deletes", and `SECURITY.md` says "writes". P06's PR got its second commit, `dd4e0e3e85` (the texts on how
   DSE stores `MODIFY`, behaviour unchanged, four review rounds), ported as `13ff7f38fe` (also the javadoc and the two
   lone-grant warnings of `Dse6AccessControlCheck`), merged into the integration branch as `888ed3cdd3`. P07 is open:
   draft PR #83, two commits on `dse6/p02-flag`, `37ead6fb6f` (seven review rounds; `LIVENESS_WITHOUT_HIDDEN_CELL`,
   DSE's table id only, `FSError` and `AssertionError` at the catalog's load, no DSE path for static rows; new
   `DseViewHiddenColumnCatalogTest` and in-JVM `Dse6ViewStartupTest`) and `3265fd93e0` (five review rounds), a fixture
   of DSE 6.8.65 and 6.9.26 at the owner's word, "Yes, local DSE fixture" (2026-10-28, 7.1.19), which checked the four
   facts the code assumed: (a), (b) and (d) hold, (c) is false in the safe direction (DSE's header names the hidden
   column always), with no code change; the fixtures are in P07, not P01, so that no opened patch is restacked;
   `DseViewUpdatesFixtureTest` fails by design in May 2036. Its fixes are `f0b3a45ce2` and `4afe9872c5` on
   `dse-to-cc5-split-fixes`, the integration branch fast-forwarded to each. P15, P20 and P23 restore texts of P07; the
   SAI property of `Dse6ViewStartupTest` goes to P22, the first patch with P07 and P09 below it, and the window before
   it is put to the owner (`plan/patches.md` 7.2.8). The collection answer that said `hidden_columns` lists only views
   of the legacy format has a dated correction note. P08 is open: draft PR #84, one commit, `122f18c75a`, on
   `dse6/p02-flag` (seven review rounds; production 1 148 lines, the plan's 860 exceeded by the conversion behaviour
   added in review: hints for an unknown column dropped and counted, distinct WARNs, empty files and orphan companions
   deleted, files gone before their conversion counted); on a DSE hints file cut short: "Keep all-or-nothing"
   (2026-10-29, 7.1.20). Its fixes are `164fb26700` (fast-forward). P13 and P15 restore texts of P08. The runbook and
   its reference quote the new hints lines, awaiting the upgrade owner's approval (7.2.7); the lab reads both forms of
   the summary line and counts the hints dropped for an unknown column as lost writes (lab `c0dbad7`, the submodule
   moved). P05 was restacked on P04 (`6e0f8fc39e`, the same content), so that P09, opened on it, has one base; the
   joins on P04 of P09 and P11 are gone. The owner, on 2026-10-29: "let's add to the PR title also the sequence number
   of the patch (P01, P02...), not in the commit message. please update them now" (7.1.21): every PR title is `HCD-608:
   [Pnn] <patch title>`, the nine open PRs retitled. P09 is open: draft PR #85, one commit, `ac5c1a2c3f`, on
   `dse6/p05-startup-checks` (three review rounds; the rollback to DSE 6.9.26 with `ca` recorded as observed; a new row
   of 1.2, the `compatstatus` line in `NONE`; P11 and P15 restore texts of it); its fixes are `fe3d4a2b43`
   (fast-forward). `OVERVIEW.md` §8's counts measured again against `b8bdd16490` (151 main files, +22,117/−541; 838 test
   files, +57,008/−290; 989 files, +79,125/−831). Details in `HISTORY.md` (2026-10-29).
3dv. (2026-10-29) **P08 on P09; P10 opened; 7.2.7 approved with a check of `hints_compression`; 7.2.8 closed; the PR
   sync skill for the whole series.** P08 was restacked on P09 (PR #84, base `dse6/p09-sai-pin`, head `01722bd817`, the
   same content), decided while the patches were being prepared, not by the owner, who can overrule it, so that P10 has
   one base: the chain is P01 → P02 → P04 → P05 → P09 → P08 → P10, with P06 and P07 on P02 and P00 and P03 on
   `main-5.0`. On `plan/patches.md` 7.2.7, the runbook's hints lines, the owner: "Approve + add the check" (7.1.22): the
   notes that they awaited approval are gone, and the runbook's section 1 ("Required DSE release") checks that DSE's
   `cassandra.yaml` does not set `hints_compression`, removed with the restarts of step 2b if it does, then waits until
   the hints files DSE wrote before those restarts are delivered (HCD 2.0 cannot convert a compressed DSE hints file;
   not validated); a preflight finding for it is new code of P22. 7.2.8 closed with (c), decided while the patches were
   being prepared: P07's third commit, `33233102af` on PR #83, sets the SAI property of `Dse6ViewStartupTest` with a
   neutral comment, and `e7cffb093c` on `dse-to-cc5-split-fixes` makes the integration branch's comment identical;
   nothing is restored in P22. Open on P07: when the setup of `DseViewHiddenColumnCatalogTest` fails, its
   `restoreDdlFreeze` throws a `NullPointerException`; fixed the next time P07 is touched. P10 is open: draft PR #86,
   one commit, `4cc064840c`, on `dse6/p08-commitlog-hints` (three review rounds; 1 460 production and 4 648 test lines;
   it uses P02 and P08 only; a new row of 1.2, none on the wire or in behaviour, with the differences on paths
   unreachable without the mode; the `ReadResponse` view hunk and the `dseViewHiddenColumns` argument of `ColumnFilter`
   left to P20, the test of `OutboundConnection.onRefusedForPre40Peer` to P11, the gossip verbs of
   `V11SerializationAuditTest` to P12; P11, P12, P13 and P15 restore texts of it); its fixes are `5cb1a69636`
   (fast-forward). The plan's file list of P10 names `checkReadCommands(group.queries)`. The owner, on 2026-10-29: "can
   you please update the skill that syncs the PRs from eolivelli to datastax to allow to port all the PRs and handle the
   stacking ?", "I also want PRs on datastax/cassandra to be labeled with a dse-to-hcd2 label", "I have already created
   the label in datastax/cassandra" (7.1.23): in progress; eolivelli is the source of truth, one consent for a plan of
   the whole series, the `dse6/*` branches of `datastax/cassandra` restacked with `--force-with-lease`, the stack above
   a PR squash-merged on `datastax/cassandra` rebased and pushed to both repositories, the label `dse-to-hcd2` on every
   origin PR; this reverses the owner's answer 3 of 3dt, at the owner's request. Found when recording: the owner ported P01 to
   P10 to `datastax/cassandra` (#2736 to #2745), and every origin PR of the series, P00's included, has the label
   `dse-to-hcd2`. P11 is next. `OVERVIEW.md` §8's counts measured again against `b8bdd16490` (151 main files,
   +22,182/−541; 838 test files, +57,155/−289; 989 files, +79,337/−830). Details in `HISTORY.md` (2026-10-29).
3dw. (2026-10-29) **The PR sync skill pushed; P11, P12, P13 and P18 opened; two structural problems of the split.**
   The owner, on the skill of 3dv: "You can push the skill, I will test it from Bob": `bbd29b2307` on the integration
   branch (one consent for a plan of the whole series, actions joined by `+`, `RESTACK` and `BASE` of the origin
   branches, `RETARGET` of a whole stack), and on its four questions: "1. OK 2. OK 3. it's fine, no change to the
   skill 4. please commit the tests for the skill" (`plan/patches.md` 7.1.24): the mock test suite is `629b55a21a`,
   under `.bob/skills/dse6-pr-sync/test/`; the owner tests the skill from Bob. P11 is open: draft PR #88, one commit,
   `874b36252f`, on `dse6/p10-codec` (five review rounds; `DsePeers` cut to the identification by a handshake, its
   gossip parts and three test methods left to P12, a test to P18; 1.2's row rewritten: what `NONE` shows, among it the
   handshake timeout that now closes the socket); its fixes are `c6debdf154` (fast-forward). P12 is open: draft PR #89,
   one commit, `ad0fe66942`, on `dse6/p11-handshake` (three review rounds; the WARN of a node in `DSE_6` that knows no
   DSE peer, shown to the owner with the PR, who may judge P15's status line enough; the `dse_version` refusal
   reworded on both sides; the HCD-241 translation removed); its fixes are `07c80efda5`. P18 is open: draft PR #90, one
   commit, `7dd3453655`, on `dse6/p11-handshake` (three review rounds; no behaviour outside `DSE_6`; an existing SSL
   fallback with optional encryption that can open a plain cross-DC connection, to ask the owner); its fixes are
   `5c5f10067d`. P13 is open: draft PR #91, one commit, `b2bd37d202`, on `dse6/p12-gossip`, branch
   `dse6/p13-dtest-harness` (three review rounds; no production change; it needs none of its joins and merges after
   them; `Dse6GossipTest` a plain in-JVM dtest; the first mixed-cluster run of P10 to P12 found no failure, after they
   were opened); its fixes are `20d642a147`, the integration branch fast-forwarded to each. Found when recording: the
   owner ported P11, P12 and P18 (#2748 to #2750). P14 and P19 are in progress. To ask the owner, with a proposal: P14's
   and P15's restores of texts of P06 and P07 cannot be done on their bases, P06 and P07 not being on the chain (to P16
   and P22, `plan/patches.md` 7.2.9); P20 needs P07's code, which its base P13 does not hold, and P16 and P17 need P06's
   (and P03's): cut them once those are merged into `main-5.0` and the open chain is rebased on it, recommended, or
   restack P07 into the chain (7.2.10); P20 is blocked meanwhile. `OVERVIEW.md` §8's counts measured again against
   `b8bdd16490` (151 main files, +22,359/−541; 838 test files, +57,965/−289; 989 files, +80,324/−830). Details in
   `HISTORY.md` (2026-10-29).
3dx. (2026-10-30) **P03, P06 and P07 moved into the chain; a preview branch for the preflight PRs; the owner's answers
   to the expanded questions; a DSE node lost for good can be removed; P14, P15, P16, P17, P19 and P20 opened.** The
   owner, on 7.2.9 and 7.2.10 of `plan/patches.md`: "1. move them into the chain": P03, P06 and P07 restacked below P13
   the same day (three review rounds), the chain P01 → P02 → P04 → P05 → P09 → P08 → P10 → P11 → P12 → P03 → P06 → P07 →
   P13 → P14 → P15 → P16 → P17, P19 on P13, P20 on P19 (decided while the patches were being prepared, not by the owner,
   who can overrule it), P18 on P11, P00 on `main-5.0`; P13 to P17, P19 and P20 merge after P00, without which
   `Dse6RollbackArtefactsTest` fails at times; the restack's one conflict, P06's first commit against the `compatstatus`
   sections of P05, P09, P11 and P12, resolved to the integration branch's order, and its reflow of a javadoc is
   `1cb0c68c4b`. The owner: "2. we need some dse-to-hcd-server-side-preview branch so that you can send the preflight
   tool PR against it": `dse-to-hcd-server-side-preview`, `main-5.0` plus merges of the stack tops with the IBM
   identity, rebuilt and force-pushed as the stacks change (now `f228cb324a`: P00, P17, P18, P20), with the mock draft
   PR #94, never merged; P22 to P25 target it on both repositories. The owner, on the expanded questions, verbatim: "Q1:
   b Q2: a Q3: a Q4: a Q5: b (you can have a mock PR to help keeping the branch in sync)": P20 rewords the advice of a
   kept batch that writes to a view (new code, every mode, both sides); for the SSL fallback with optional internode
   encryption, an explicit `optional: false` on the HCD 2.0 side in the runbook and `PREFLIGHT.md`, not written, since
   `ServerEncryptionOptions` makes the encryption optional with `dc` and `rack` whatever `optional` says (7.2.11
   reopened, a `DSE_6`-only refusal of the plain fallback recommended); P12's startup WARN and P15's status line both
   stay; P22's finding of `hints_compression` approved, blocking, to confirm in its PR; the preview branch kept in sync
   on `datastax/cassandra` by the skill through the mock PR (`0111d9ac94`; the label `dse-to-hcd2` on that PR open,
   recommended off). On P15's review finding F1, a DSE node lost for good that could never be removed, the owner chose
   "Fix in DSE_6 too": `assassinate` of a lost DSE node, `removenode force` of lost DSE nodes only and `removenode` once
   every other DSE node is lost are allowed, a replacement stays refused in `DSE_6` and is possible in `NONE` once no
   other DSE node is in gossip (which the flag drop's F1 does not reach while the lost node is in the ring: the runbook
   removes it instead; that and a lost HCD 2.0 node are 7.2.18); the runbook's section 6 has the procedure, not
   validated until the lab check planned as answer A62 (prompt with the owner, no answer yet) *Update (2026-10-31, A62
   and A63): A62, 2026-10-30, a DSE node validated on DSE 6.9.26 in one data center up to its assassination; A63,
   2026-10-31, an HCD 2.0 node validated the same way, with the property of the silence threshold (30 seconds refused at
   startup, 120 taken); step 4 onwards, several data centers, DSE 6.8, the moment a silent node starts to count as
   lost and `NONE` mode (every run in `DSE_6`) still not validated.*; the threshold as a property is open
   (recommended: no; decided otherwise in 3dy, "7.2.16: ye", 7.1.37; done in 3dz; the threshold itself removed by 3fo).
   P14 (#92, `ded2a3386f`), P19 (#93, `dc096521d7`), P15 (#95, `be1fd14788`), P20 (#96, `7255ad8d9e`), P16 (#97,
   `fdb49d804d`) and P17 (#98, `6e1d0ee6ef`) are open, draft, label `dse6-split`, their fixes on the integration branch
   (`8893a373d2`, `e19fe7d865`, `9bdd59de4d`, `1751a64229`, `703b9d6d6f`, `c5f79d64e4`); P21 needs a base with both
   branches of P13 (proposed: the preview branch).
   The runbook and its reference quote P15's, P16's and P17's texts (appendices A.3, A.4, A.7, A.9), awaiting the
   owner's approval. `OVERVIEW.md` §8's counts measured again against `b8bdd16490` (151 main files, +22,896/−541; 843
   test files, +59,858/−289; 994 files, +82,754/−830). Details in `HISTORY.md` (2026-10-30).
   *Update (2026-11-09): P00 is merged into `main-5.0` of `datastax/cassandra` (#2733), so P13 to P17, P19 and P20 no
   longer wait on it; Bob is syncing the branches of P00 to P26 (`plan/patches.md` section 8, its P00 row merged).*
3dy. (2026-10-30) **The preflight tool and the two-DC tests opened: all 26 patches open.** P22 (#99, `ba13ced3d3`, on
   the preview branch: node inspection), P23 (#100, `49e59dc403`: schema inspection), P24 (#101, `35094ffb65`: cluster
   aggregate), P25 (#102, `52af03c110`: Paxos rollback) and P21 (#103, `9d13ffbccc`, on the preview branch as 7.2.17
   recommends: the two-DC tests) are open, draft, label `dse6-split`, their fixes on the integration branch
   (`d040ecca9f`, `84dc15e9ea`, `74c0c885c7`, `ed17b13c51`, `612b479b15`). New in P22: the blocking `HINTS_COMPRESSION`
   on DSE's `hints_compression` and, beyond the owner's approval, on DSE hints files whose header records a compression
   or an encryption, with the warning `HINTS_UNREADABLE` (7.2.19); in P24 the blocking `STALE_REPORT`, reports more than
   24 hours older than the aggregate or 10 minutes newer (7.2.20); in P23 and P25 the refusal of `big` sstables before
   they are opened (opening one offline may delete or rewrite its files), and in P25 a data directory without
   `system.paxos` reported. P06's javadocs of `CassandraAuthorizer` restored by P23, not P22. The completeness check
   with every patch open: no split error, the 1.7 exclusions and six texts of the sibling rule (P15 with P19 and P20)
   left to whichever of each pair merges second. The documents describe the tool as it now is (`PREFLIGHT.md`, the
   runbook and its reference: no runbook section in the tool's texts, `upgrade_steps`, the new findings, `-pwf`, the
   24-hour limits), awaiting the owner's approval; the owner's C7 rename, `pre-hcd-<timestamp>` for the snapshot, its
   copy of the node metadata and the quarantine, in the documents and in the lab (which keeps reading the old names).
   `OVERVIEW.md` §8's counts measured again against `b8bdd16490` (151 main files, +23,482/−541; 844 test files,
   +60,840/−289; 995 files, +84,322/−830). The owner's answers the same day, verbatim: "7.2.11: b", "7.2.18: yes",
   "7.2.17: yes", "7.2.13: yes", "7.2.14: translate as a follow-up", "7.2.15: let's keep it", "7.2.16: ye", "P22:
   block", "P24: yes": the plain fallback refused in `DSE_6` towards a pre-4.0 or unknown peer (P18 follow-up), a lost
   HCD 2.0 node removable and the replacement refusal reworded (P15 follow-up), P21 on the preview branch, "or repair
   the view" (P20 follow-up), the view updates DSE stored on its own disk translated by a new P26 on P20, the label kept
   on the preview's origin PR, the lost-node silence threshold a property (P15 follow-up; *superseded by 3fo*), both new
   preflight findings blocking; recorded as decided, the code in progress (`plan/patches.md` 7.1.33 to 7.1.40). Details
   in `HISTORY.md` (2026-10-30, 3dy).
3dz. (2026-10-30) **The follow-ups of P15, P18 and P20 done, P26 opened.** P20's second commit (`8bce824c5b`): the
   advice of a kept view batch repairs the view on every node first (7.2.13). P18's second commit (`c840621f9c`): in
   `DSE_6` no plain-text retry of a connection the configuration encrypts to a peer not known at 4.0 or later, for
   messaging and, beyond the owner's decision, streaming (owner to confirm, 7.2.21; recommended: keep; kept by the
   owner, 7.1.41), with a WARN once per peer (7.2.11). P26 (#104, `7c43bffe6e`, on P20, merging after #75): the view
   updates DSE stored in its batchlog, hints and, beyond the plan, commit log translated when the catalog lists exactly
   the hidden column, else a WARN once per view and the behaviour of before; none outside `DSE_6` (7.2.14). P15's second
   commit (`8a4b6c9b18`): a lost node of this software removable like a lost DSE 6 node (*in `DSE_6` only since 3fo*),
   the replacement's refusal naming only the removal, the silence threshold the property
   `cassandra.internode_compatibility_mode.lost_node_silence_seconds` (floor the larger of one minute and twice the ring
   delay, refused below it at startup), the test hook gone (7.2.18, 7.2.16; *the silence and the property superseded on
   2026-12-02 by decision 3fo*); P16 and P17 restacked (`9a9b2aead8`, `bdc0f8c00e`). On the integration branch
   `cdfe5b5737`, `a47965428c`, `a19d77fdaa` and `c033c63435`. Every PR of the series, and the preview's mock PR, found
   ported to origin (`datastax/cassandra` #2751 to #2764). The preview branch rebuilt (`a7b7c2fcf5`: P00, P17, P18, P26)
   and P21 to P25 rebased on it; P22 amended (`180569f3ab`, on the integration branch `2b49cfe285`): DSE encrypts its
   hints with `dse.yaml`'s `system_info_encryption`, not `transparent_data_encryption_options`, and the remedy names it,
   the restart and the key kept in place (7.2.19, done; the documents corrected); the tool's TDE texts put to the owner
   (7.2.22; fixed as the owner decided, 7.1.42: P22's follow-up `d99b74159b`, P23 to P25 rebased on it, `57a86d1e49` for
   the integration branch). The completeness check:
   no split error. The documents: the runbook's section 6 entry "A node lost for good during the upgrade" (DSE or HCD
   2.0, the property, the new texts, still not validated until A62; *Update (2026-10-31, A62 and A63): A62, 2026-10-30,
   a DSE node validated on DSE 6.9.26 in one data center up to its assassination; A63, 2026-10-31, an HCD 2.0 node
   validated the same way, with the property of the silence threshold (30 seconds refused at startup, 120 taken); step 4
   onwards, several data centers, DSE 6.8, the moment a silent node starts to count as lost and `NONE` mode
   (every run in `DSE_6`) still not validated.*), P20's advice and P26's behaviour in section 6, section 3b step 3b and
   appendix A.10, a new section 1 paragraph on the refused plain-text retry with its WARN (appendix A.9) and
   `SECURITY.md` section 4, awaiting the owner's approval; the preflight's TDE rows, section 0, section 1 and appendix B
   (7.1.42); `OVERVIEW.md` §8's counts measured again against `b8bdd16490`, at `57a86d1e49` (152 main files,
   +23,931/−544; 847 test files, +62,793/−289; 999 files, +86,724/−833). Details in `HISTORY.md` (2026-10-30, the two
   3dz entries).
3ea. (2026-10-30) **`HISTORY.md` deleted** (owner, verbatim: "you can delete the HISTORY.md file. it is no more
   useful"). This plan and `plan/patches.md` record the decisions and the steps; the record of a failure that 3ch
   requires goes in this plan only. The mentions of `HISTORY.md` left in this plan, `plan/patches.md` and the collection
   files refer to its copy in the git history, as `README.md` says. `AGENTS.md` keeps its list unchanged (decision 3r).
3eb. (2026-11-03) **DSE 5.1 as a source, collection first.** The owner: "We should start the collection from Bob to
   include DSE 5.1. We had a request to also include that version. Let's collect the information and see if we can add
   5.1 on top of the current work, or is it better to rework the current patches to add 5.1 since day 1. Note that the
   patches have not been committed yet to origin/main-5.0 and no release has been cut." Questionnaire
   `collect/round2/Q64-dse-51.md`, answer `collect/answers/A64-dse-51.md` (DSE 5.1.51, the latest 5.1.x; the owner
   told the collector to read that release only). No code until the owner chooses between adding 5.1 on top of the
   current patches and reworking them to carry 5.1 from the first one.
3ec. (2026-11-03) **DSE 5.1: the sstables are at the latest format, and the upgrade is direct.** The owner: "we can
   assume that 5.1.x users upgraded all the sstables to the latest format. Also we want a direct upgrade from 5.1 to
   HCD 2.0, because clusters are large and doing 2 steps is risky and expensive". So the 5.1 path assumes every sstable
   at DSE 5.1.51's current format (big `me`, A64 Q64.6) before the first node, the runbook asking for
   `upgradesstables` on 5.1 as a precondition (the preflight can check it), and it is one hop, DSE 5.1 to HCD 2.0 in a
   rolling upgrade: no step through DSE 6.x, whatever DSE's own upgrade paths are (Q64.5 item 1 stays unanswered and is
   no longer needed).
3ed. (2026-11-03) **DSE 5.1: HCD 2.0 gets a writer of big `me`.** The owner, after a team discussion: "we have to
   implement a writer for 'me' format. it's the only way to support rollback. it's fine to copy code from DSE in this
   case". DSE 5.1 writes only big `me`, reads big up to `m*` and refuses to start with an `nb`, `oa` or trie sstable
   (A64 Q64.7); HCD 2.0 reads `me` but writes big `nb` or `oa`, or BTI, and no commit of `main-5.0` ever wrote `me`
   (the 4.0 line stopped writing the `m*` versions before `me` existed). So the rollback of a node to DSE 5.1 needs
   sstables written as `me`: the current version of DSE 5.1.51, which also carries the originating host id. The
   rollback is needed only during the upgrade, while DSE 5.1 nodes remain, never after the whole cluster runs HCD 2.0.
   Copying DSE code is allowed for this writer only. Questionnaire `collect/round2/Q65-me-writer-sources.md` (answer
   `collect/answers/A65-me-writer-sources.md`) finds the DSE code and copies it to the orphan branch
   `dse-me-writer-sources` of github.com/eolivelli/cassandra (private), which is never merged; the DSE code stays out
   of `dse-to-cc5` and its answers. Still to decide, after A65: whether HCD 2.0 writes `me` online during the whole
   mixed phase, or converts its sstables to `me` offline at rollback time. The writer is not the whole rollback: A64
   also found that DSE 5.1 refuses sstable generations that are not integers (Q64.7, Q64.8; `main-5.0` enables
   `uuid_sstable_identifiers_enabled` by default), commit log segments of a version other than 6 except the newest
   (Q64.13), and transaction logs of another format (Q64.10); and the SAI component files an HCD 2.0 node leaves
   need an answer too (Q65.4); BTI sstables are refused at start as a whole (Q64.7). *Update (2026-11-04, A65): A65
   answered Q65, and a sizing study read the fork against the copy on `dse-me-writer-sources` (`plan/patches.md` 9.2.4):
   the fork already has version-gated write code for every `me` component, the writer of `me` is sized at ~500–800
   production lines and no DSE code needs copying; online or offline is still the owner's choice (the study, on A65's
   facts, supports online); Q65.4 is answered: DSE 5.1.51 ignores the SAI component files next to a `me` sstable
   (`plan/patches.md` 9.2.6, 9.7 item 9).* *Update (2026-11-06, decision 3ei): online, as the plan recommends.*
3ee. (2026-11-04) **DSE 5.1 goes on top of the current patches.** The owner, on the analysis of A64: "please publish
   the anayslis as a GH issue in eolivelli/cassandra, then go with option a". The analysis is issue #109 of
   github.com/eolivelli/cassandra. This is the choice 3eb left open: DSE 5.1 is a later series of patches, P27 onward,
   stacked above P00 to P26 (the chain and the preview branch; the base of P27 is fixed in the series plan); option
   (b), carrying 5.1 from P01, is not taken. P00 to P26 stay as they are, and their DSE 6 behaviour and tests do not
   change; the analysis's advice to keep tables such as `DSE_OPERATION_TYPES` as data and not to make "DSE" mean DSE 6
   in new public names applies to the new series, not to the open pull requests. The analysis counts 6 of the 27
   patches untouched by 5.1 (tests at most), 17 to extend with a row, a rule or a branch, and 4 to redesign: P04 gains
   a sibling, P22 is redesigned, and the harness of P13 and P21 is replaced by a 5.1 lab matrix unless the series plan
   decides otherwise. Since, by decision 3ec, a cluster goes from DSE 5.1 straight to HCD 2.0 and so never holds DSE
   5.1 and DSE 6 at once, no peer-by-peer detection of the two families is needed; but 5.1 nodes must still be
   recognised as DSE peers (gossiped `NET_VERSION` 10 or 11 with a `3.11.3.<build>` release, or a 5.1 `dse_version`),
   one rule shared by P05, P11, P12 and P18. The analysis proposes its own value of `internode_compatibility_mode`
   (`DSE_5`) to select the 5.1 behaviour for the whole node; the series plan settles it. Before code: the owner's
   answer to the analysis's question F1 (the minimum 5.1.x, and whether a single-node cluster needs a rollback at
   all), a questionnaire Q66 for F2 to F8, F10 and F11 (F9 goes to Q65), and the series plan, starting from the
   analysis's proposed P27 to P37; A65 (decision 3ed) feeds the writer of big `me`. *Update (2026-11-04, A65): F9 is
   answered by A65 (Q65.3) and the sizing study: the digest of `me` is `Digest.crc32` (`plan/patches.md` 9.2.4).*
   *Update (2026-11-04, A66): Q66 is answered by A66 (`collect/answers/A66-dse-51-followups.md`, the ten questions, read
   in the DSE 5.1.51 source): F2 to F8, F10, F11 and the contradictions C1 to C3 of A64. With F1 settled (decision 3ef)
   and F9 answered (A65), the preconditions of this decision before code are met, except for the owner's choices of the
   series plan (`plan/patches.md` 9.7), which stay open. The series plan is updated (`plan/patches.md` section 9, 9.6):
   no patch waits on a question any longer; what A66 read but could not observe goes to the lab matrix (9.5, cells 1, 3,
   4, 5 and 10); P30's `SerializationHeader` part is required, since a 5.1.51 compaction names all five DSE columns in
   the header, and P30 also replays the commit log writes of DSE's persister; P31 answers the three repair requests 5.1
   sends with `CAL_BAC` with a failure response and ignores the schema pushes and answers the pulls of 5.1 nodes with no
   schema, which A66 shows 5.1 sends whenever a handshake stored messaging version 11 last; P33 refuses DSE's RLAC
   filter expression; P35 blocks while Thrift is on, as it is unless turned off (the installed `cassandra.yaml` has
   `start_rpc: true`). A66 corrects A64 in Q64.9 (a citation), Q64.20 (row 7), Q64.35, Q64.37, Q64.45, Q64.54, Q64.56
   (item 1.1) and Q64.57 (item 3). Two new choices are proposed to the owner (`plan/patches.md` 9.7, items 14 and 15:
   the native port the HCD nodes keep, and schema changes made on a 5.1 node during the upgrade).* *Update
   (2026-11-06, decision 3ei): the owner's choices of `plan/patches.md` 9.7 are decided, so the preconditions of this
   decision before code are met; code work starts with P28.*
3ef. (2026-11-04) **DSE 5.1: the release, and the rollback of a single-node cluster.** The owner, on the analysis's
   question F1 (decision 3ee): "1. 5.1.51 is neough for now. 2. yes, because during the upgrade the application that
   uses the database may have written data and we cannot lose it". So the 5.1 series requires DSE 5.1.51 (the release
   A64 read, and the latest 5.1.x, decision 3eb); an older 5.1.x is not supported for now (whether the preflight
   refuses it is for the series plan). A single-node cluster too must be able to go back to DSE 5.1 without losing what
   clients wrote while it ran HCD 2.0: restoring the `pre-hcd-<timestamp>` snapshot alone is not enough, so the
   rollback keeps the data the node wrote, in sstables DSE 5.1 reads (the writer of big `me`, decision 3ed), as for a
   node of a larger cluster. This amends 3ed for a single-node cluster: its rollback window is not closed when the node
   runs HCD 2.0; when it ends is for the series plan. For larger clusters 3ed's window stands. The analysis's reading
   that a single-node cluster needs no rollback and no writer of `me` (issue #109, "Single-node clusters") is
   rejected. This settles the first of 3ee's preconditions; Q66 and the series plan remain. *Update (2026-11-04, A66):
   Q66 is answered (A66) and the series plan (`plan/patches.md` section 9) is updated with it, so 3ee's preconditions
   are met, except for the owner's choices of the series plan (`plan/patches.md` 9.7). A66 changes nothing of this
   decision: the release rule matches `3.11.3.` and digits, a 5.1.51 node's release being `3.11.3.5151` (Q66.2, from the
   build files, the lab confirms it), and the single-node rollback keeps the proposal of `plan/patches.md` 9.2.5.*
   *Update (2026-11-06, decision 3ei): the proposal is decided: the window of a single-node cluster ends at the flag
   drop.*
3eg. (2026-11-04) **DSE 5.1: the header of the DSE files copied into P34.** The owner, on item 11 of the series plan's
   choices (`plan/patches.md` 9.7): "Licence header -> we have to convert it to the new IBM Apach licensed header in
   datastax/cassandra". So a DSE source file that P34 adds to the tree as a new file, from the branch
   `dse-me-writer-sources` (decision 3ed), carries the IBM header, in place of its DataStax copyright or where it has
   none (`plan/patches.md` 1.3; the in-tree example `src/java/org/apache/cassandra/utils/RandomPlus.java`). Two rules
   are this plan's reading of "convert it" (DSE's own header), decided while preparing the series, not by the owner, who
   can overrule them: a copied file under the ASF header, Apache Cassandra code that DSE carries, keeps it, as the six
   files restored in stage 6 do; DSE code merged into a file that already exists in the tree leaves that file's header
   as it is. The components of a test sstable copied as a fixture carry none, as the fixtures under
   `test/data/dse-compat/` (1.3). The branch `dse-me-writer-sources` keeps the files as DSE has them, and Q65's size and
   licence checks (block C2) are unchanged: they still decide which files are copied to that branch. *Update
   (2026-11-06, decision 3ej): the owner overruled the ASF reading, so every file the series adds other than a fixture
   carries the IBM header; the existing-file reading stays, see 3ej.*
3eh. (2026-11-04) **DSE 6: a LIVE complex deletion sent to a DSE 6 peer is read as LIVE (P10's follow-up).** Found while
   sizing the writer of big `me` (decision 3ed; `plan/patches.md` 9.2.4): `SerializationHeader.writeDeletionTime` (the
   fork's CNDB-17045, on `main-5.0`) writes a zero local-deletion-time delta for a LIVE `DeletionTime`, while DSE 6
   (32-bit, the Apache 3.x reader) reads a deletion as live only at `Integer.MAX_VALUE`; `UnfilteredSerializer` writes a
   LIVE complex deletion for every complex column of a row with any complex deletion, so DSE 6 replicas and coordinators
   stored or saw non-live complex deletions (digest mismatches, spurious tombstones; no data lost). It hit the mutations
   sent to DSE 6 nodes, with everything re-serialized at the peer's version (read repair, batches, counters, Paxos v1
   commits, hints), and the read responses (the replica built the response data at the current version). The owner:
   "let's do it now": a fix in the existing series, P00 to P26, not in the DSE 5.1 one. Done: P10's follow-up
   `b8e6d955d4` on `dse6/p10-codec` (draft PR #86, on `4cc064840c`), ported as `08175bae45` on `dse-to-cc5-split-fixes`,
   built on the integration branch at `b035278ef9`, and `dse-to-cc5-integration` fast-forwarded to it. In `DSE_6` a
   messaging header (not an sstable one) at a pre-4.0 version writes LIVE as the delta from its minimum local deletion
   time to `Integer.MAX_VALUE` (new overloads of `writeDeletionTime` and `deletionTimeSerializedSize` that take the
   version; `UnfilteredSerializer.checkPre40DeletionTime`, now public, refuses a header minimum past 2038), and a local
   data response is re-serialized at the pre-4.0 peer's version (cached; one more deserialization, serialization and
   copy per response to a DSE 6 peer). Outside `DSE_6`, from `VERSION_40` on and in `nb`, `oa` and `bti` sstables the
   bytes are unchanged; the one cost without the mode is one more reference, null, per local data response. Tests and
   gates in `plan/patches.md` (P10's entry), green on both branches; three review rounds on P10, four on the port. Known
   gaps: (1) trie `bb` sstables written in `DSE_6` keep the zero delta, so after a rollback DSE 6 reads non-live complex
   deletions there (digest mismatches, no data lost); (2) HCD 1.2 peers at `VERSION_40` or a `VERSION_DS_1x` version,
   and HCD 1.2 reading `nb` written by HCD 2.0, have the same problem: outside this project (the upgrade from HCD 1.x to
   2.0 is a separate project), found here and reported to the owner separately; (3) the DSE side of the tests is a model
   of the 32-bit reader, not a DSE capture: a lab check is worth adding; (4) A20 Q20.06's statement that a LIVE
   `DeletionTime` is "never written on wire" is wrong for complex deletions (A20 is not edited). Gaps (1) and (3) are
   open item 7.2.26 of `plan/patches.md`. The writer of `me` (P34) needs the same LIVE encoding, with the sstable
   exclusion lifted for `me` (`plan/patches.md` 9.2.4 and P34).
3ei. (2026-11-06) **DSE 5.1: the owner's answers to the series plan's choices, and a writer of hints version 1.** The
   owner, on the open choices of `plan/patches.md` 9.7: "keep dse6-split / implement the writer for the old hint format
   / the rest is good, let's go". So: item 12, the pull requests of the 5.1 series take the existing label `dse6-split`
   and no `dse51-split` label is made (the owner's skill `.bob/skills/dse6-pr-sync` needs no change); the branch prefix
   `dse51/` and the umbrella ticket HCD-608, as recommended. Item 6: in place of "no writer of hints version 1", HCD 2.0
   writes, in `DSE_5_1` mode, the hints files DSE 5.1.51 reads (hints version 1, the Apache 3.0 and 3.11 format: the
   descriptor of version 1 and the mutations at a pre-4.0 messaging version), so that a node rolled back to DSE 5.1.51
   delivers the hints it stored while it ran HCD 2.0; the rollback check (P37) no longer refuses version-1 hints, and
   still refuses hints of any other version. The 3.0 messaging version is 10; DSE 5.1.51 writes the mutations of its
   hints at 11 unless `cassandra.force_3_0_protocol_version` is set (A64 Q64.27 item 2; the series refuses the property,
   `plan/patches.md` 9.7 item 5), and a mutation has the same bytes at both versions, so the writer takes 11
   (`plan/patches.md` P38; Q67 asks to confirm the equality in 5.1.51's source). Item 9, as recommended: P33 keeps the
   refusal of SAI indexes in `DSE_5_1` mode (an SAI index created on an HCD node would split the schema between the two
   families, since an HCD node never sends its schema to a 5.1 node); P37 warns about leftover SAI component files
   instead of refusing (5.1.51 ignores them and removes them with their sstable, A65 Q65.4), and the runbook may remove
   them. Every other item (1 to 5, 7, 8, 10, 13, 14 and 15) as the plan recommends: item 7, the writer of `me` online,
   with the storage compatibility mode `DSE_5_1` (`plan/patches.md` 9.2.4); item 8, the flag drop ends the rollback
   window of a single-node cluster (9.2.5). Item 11 was decided by 3eg. Code work starts now. P28 is opened directly on
   P25 (`dse6/p25-preflight-paxos-rollback`), because P27 (the fixtures) waits on a capture on real DSE 5.1.51 nodes;
   P27 is inserted below P28 once its capture exists (its files are new test data only, so the rebase of P28 and the
   patches above it is free of conflicts). The writer of hints is a new patch at the end of the chain, P38 on P37
   (`plan/patches.md` 9.3 and P38), which waits on the source questionnaire `collect/round2/Q67-dse51-hints.md` (answer
   `collect/answers/A67-dse51-hints.md`); `plan/patches.md` section 9 is updated (its inputs and its "Waits on" note,
   9.1, 9.2.4 to 9.2.6, 9.3, P28, P29, P31, P33, P34, P37, P38, 9.5 to 9.7). *Update (2026-11-06, decision 3ej):
   item 11 is amended by 3ej.* *Update (2026-11-06): P28 opened, draft PR #112 (branch `dse51/p28-mode-peer-identity` at
   `d9b82a302f`, five commits, on P25 at `a79c1783f5`, five review rounds), ported as `e0d9a21864` on
   `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`; its tests green on both with JDK 17. Beyond its entry: the
   start refusal of a table compressor DSE 5.1 cannot read is a new class, `schema/Dse51Compressors`; a client gets
   `big` selected instead of a refusal; the unknown-value text of `internode_compatibility_mode` lists `DSE_5_1` in
   every mode; `StartupChecks.checkDsePeersWithoutFlag`, P29's file by the plan, names the mode the node runs in.
   Carried forward: P29 and P34 fix the advice of the compressor refusal, P31 refuses such a compressor at DDL and
   schema-apply time, and P29, P31 and P34 reword the texts of the mode that P28 wrote and each makes false. P29 in
   progress on P28. `plan/patches.md` updated (its introduction, section 8, 9.1, 9.2.1, 9.2.2, 9.2.4, 9.2.6, 9.3, P28,
   P29, P31, P34).* *Update (2026-11-06): P29 opened, draft PR #113 (branch `dse51/p29-startup-disk` at `f1ffccfcd8`,
   one commit, on P28 at `d9b82a302f`, six review rounds), ported as `28fb442eea` on `dse-to-cc5-split-fixes` and
   `dse-to-cc5-integration`; its tests green on the patch branch with JDK 17 (no run reported on the integration
   branch). Until P27, its tests generate the DSE 5.1 artefacts they need. Beyond its entry: big sstables accepted up to
   `oa`, not `me`, until P34; the 5.1 marker and record are files of their own, `dse51-upgrade-in-progress` and
   `dse51-peers-seen`; the transaction logs are named with the version written; their records are written as DSE 5.1.51
   writes them (the path without the trailing `-`, which corrects A64 Q64.10 item 2, and remove-record times cut to the
   second), and their files are found by the record's URI at start. Open to the owner (`plan/patches.md` 9.7, items 16
   and 17): refusing a `DSE_6` start while the 5.1 files exist (recommended, in P31), and the WARN of the override
   naming the DSE 6 files only when both upgrades' files exist (recommended: as it is). Carried forward: P27 replaces
   the generated artefacts with captured ones; P31 feeds the 5.1 record; P34 tightens the limit to `me` and changes the
   advice of the compressor refusal again; P35 and P37 read the two new names. P30 in progress on P29; P27's capture in
   progress, run locally on real DSE 5.1.51 nodes (3bz). `plan/patches.md` updated (section 8, section 9's introduction,
   9.1, 9.2.1, 9.2.4 to 9.2.6, 9.3, P27, P29 to P31, P34, P35, P37, 9.5 to 9.7).* *Update (2026-11-06): P27 opened,
   draft PR #114 (branch `dse51/p27-fixtures` at `7cb5455bbd`, one commit, on P25 at `a79c1783f5`, four review rounds),
   ported as `b5740e52b9` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`; `DseFixturesTest` green on both with
   JDK 17, `ant rat-check` and `ant checkstyle-test` on the patch branch. Captured locally on real DSE 5.1.51 nodes on
   Java 8 (3bz): a three-node cluster with the Cassandra workload, a one-node cluster started with Search and Graph, a
   one-node cluster for the transaction logs, the internode bytes through a user-space relay. The capture confirms the
   headers of `system.local` and `system.peers`, `RELEASE_VERSION` `3.11.3.5151` and `NET_VERSION` 11, the `DSE_RLACA`
   bytes, `start_rpc: true` as installed, Java 8 and no netty-tcnative, the DSE state at ordinal 9 with its `workloads`
   concatenated and a `health` key, and the full repair as the default of `nodetool repair` (the last two as A64 has
   them). It contradicts A64 on `active`, gossiped as the string `"true"`, and A64 and A66 on `workloads` in the system
   tables, a frozen set; it settles the plan's own assumptions on the default repair (full, not incremental) and on the
   remove-record times of the transaction logs (milliseconds); it shows that `RESTRICT ROWS` on a view stays on one node
   and that `UNRESTRICT ROWS` on a view fails and leaves a row after which the node cannot start; the companions of the
   hints file were not observed. Gaps: the lab playbooks given no 5.1.51 run, `system_auth.roles` left out. Open to the
   owner (`plan/patches.md` 9.7, items 18 and 19): the remedies for views restricted to rows (recommended: no RLAC
   statement on views on 5.1, the view dropped and created again, the leftover row's repair chosen after a local run)
   and the remove-record time (recommended: as the files give it, at P29's restack). Decided by the owner (item 20): the
   `server_id` the fixtures carry is kept, "option a, keep the values as collected from local machine" (keep the values
   as captured, the recommendation). P28 and P29 to be restacked on P27 next, so that the chain is P25, P27, P28, P29,
   P30; P30 in progress on P29. `plan/patches.md` updated (section 8, section 9's introduction, 9.1, 9.2.2, 9.2.3,
   9.2.6, 9.3, P27 to P33, P35 to P38, 9.5 to 9.7).* *Update (2026-11-06): P30 opened, draft PR #115 (branch
   `dse51/p30-system-tables` at `1df79b6138`, one commit, on P29 at `f1ffccfcd8`, ten review rounds), ported as
   `79f8458d4f` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`; its tests green on the patch branch with JDK
   17, and the subset run on the integration branch green but for `Dse6StartupChecksTest.theFilesDseWroteAreNotFlagged`,
   which fails there as on the base of the port (it lists P27's DSE 5.1.51 commit log fixtures among the files DSE 6
   wrote). In every mode, `NONE` included, `system.local` and `system.peers` record DSE 5.1's five columns as dropped
   columns, as `system.local` already records `thrift_version`, so the sstables DSE 5.1 wrote open with those cells
   skipped; the table definitions change, `DESCRIBE … WITH INTERNALS` shows the five, and the definitions of the local
   keyspaces that every start saves hold ten more rows of `system_schema.dropped_columns`, the local keyspaces being
   outside the schema digest. In `DSE_5_1` only: DSE 5.1's writes to those tables, at messaging version 10, replay
   without the five values, one INFO line per segment, any other unknown column still stopping the start; and at start,
   before the first write to `system.local`, `workloads` (a frozen set of text), `workload`, `graph` and `dse_version`
   are read for the node's own row and every peer and kept in `<metadata_directory>/dse51-system-columns`, deleted when
   the startup checks write the DSE 5.1 marker, the start refused if it cannot be deleted; values only the commit log
   holds are not captured. Seven deviations from the entry; two of them await the owner's sign-off (`plan/patches.md`
   9.7, items 21 and 22): the five as dropped system columns in every mode instead of a rule in `SerializationHeader`
   (recommended: keep), and the durable record instead of a read once at the first start (recommended: keep). Until the
   restack on P27, to come next for P28 to P30, its tests generate the DSE 5.1 artefacts; the captured ones were checked
   locally with probes not committed, and the tests gain them at the restack. The lab cell of the first start on a
   5.1.51 node was not run. Carried forward: P35, P37 and the runbook delete `dse51-system-columns`, its `.tmp` file and
   its `.unreadable-*` copies with the 5.1 marker at the flag drop, the node stopped, never followed by a restart in
   `DSE_5_1`; a rollback to DSE 5.1 must not keep both the 5.1 marker and the record, or a later upgrade loads the
   earlier record: it removes the marker, or keeps the marker and removes the record (P37 settles which); P32 and P33
   read `Dse51SystemTables.stored()`, whose `StoredColumns.nodeWorkloads()` gives P04's `DseNodeWorkloads`.
   `plan/patches.md` updated (section 8, section 9's introduction, 9.1, 9.3, P27, P30, P32, P33, P35, P37, 9.5 to 9.7).*
   *Update (2026-11-06): P28 to P30 restacked on P27, so that the chain is P25, P27, P28, P29, P30. #112's base is now
   `dse51/p27-fixtures`; P27 (`7cb5455bbd`) is unchanged. P28 at `b8f9e486ea`: its five commits rebased unchanged
   (`a2467fbbb6` to `a1a3330838`) and a test commit; P29 at `bef4734878`: `71e538988a` and a test commit; P30 at
   `2666543dd1`: `d9e96453df` (a conflict in a test javadoc resolved) and a test commit; three review rounds on each
   test commit. The production code is unchanged; the test commits are ported as `46b5ec446b` on
   `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on the integration branch at `9bb2c2c306`, their tests
   green there with JDK 17. Moved to the captured fixtures: in P28, the 5.1 peer rule on the captured gossip and
   handshakes; in P29, the records of the transaction logs (the builder gives both captured logs line for line, and the
   tests of a log DSE 5.1 wrote now run on the captured one), the header of the version-6 segments, the hints file (the
   generated one equal to the captured one byte for byte, its hints read back as the fixture rows), the startup check on
   the captured file names and the histograms of the 34 captured sstables; in P30, the captured `system.local` and
   `system.peers` sstables of both clusters read in every mode with their values, the captured segments replayed (the
   active one, and the two of the killed node), and an in-JVM start on the captured sstables. Still generated, where the
   capture does not hold the case: the logs the mode writes, P29's two replay tests, since before P30 the persister's
   writes in the captured segments stop their replay, the companions of the hints file, the 5.1 rule's other releases
   and refused values, and in P30 deleted, expired or unreadable inputs and the failure paths of the record.
   `Dse6StartupChecksTest.theFilesDseWroteAreNotFlagged`, red on P27 alone and through P28's first five commits, is
   fixed in P28's test commit by leaving out the DSE 5.1.51 fixtures, at the owner's request (2026-11-06, not quoted)
   that P27 be left as it is. The fixtures give `plan/patches.md` 9.7's item 19 its evidence: the captured remove-record
   times are in milliseconds, none on a whole second, so DSE 5.1.51, comparing exactly, would find P29's times, cut to
   the second, different (still open; recommended: the times as the files give them). They raise item 23, open: a hints
   file without its `-Statistics.hints` companion makes `HintsDescriptor` log an ERROR with a stack trace at each load
   (recommended: the fix in every mode, in P29, an exception to 9.1's 1.2 the owner grants, with a runbook note; in
   `DSE_5_1` only otherwise). A flaky test of P28's gate, untouched by the restack:
   `DsePaxosRowsTest.unknownDseVersionIsRefusedInNone` failed once in a batch run of the restack's gates with a
   `NoSuchElementException` and passed standalone three times. `plan/patches.md` updated (section 8, section 9's
   introduction, 9.3, P27 to P30, 9.5, 9.7).* *Update (2026-11-07): P31 opened, draft PR #117 (branch
   `dse51/p31-messaging-peers-schema` at `2ee596bb12`, one commit, on P30 at `2666543dd1`, eight review rounds), ported
   as `65841acc52` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`; its gate green on the patch branch with JDK
   17 but for `DseViewWireFormatTest.rowsOfTheDseFixtureGoBackToDseAsDseWroteThem`, red there as on its base (it imports
   sstables in `DSE_6`, which P15's guards refuse; tracked by the sibling rule of P15 and P20, 3dx), and the gate's 81
   unit classes and in-JVM classes green on the integration branch. In `DSE_5_1` the node now connects to the DSE 5.1.51
   nodes in their pre-4.0 dialect (messaging version 11) with Apache Cassandra 3.11's `DataLimits` ordinals, and applies
   the guards and the schema freeze of `DSE_6`: repair messages and Thrift reads are answered with a failure response or
   skipped, the connection open; DSE 5.1 peers are identified, recorded and warned of when not of DSE 5.1.51; no schema
   is exchanged with them; a compressor DSE 5.1 does not read, or encryption, is refused at DDL, schema-apply and JMX
   time; stored batches and Paxos rows at 10 and 11 are decoded at `VERSION_40` outside `DSE_6`, `NONE` included. Open
   to the owner (`plan/patches.md` 9.7, items 24 to 30; each recommended as P31 has it): the compressor check as a
   wrapper in `AlterSchemaStatement`; the JMX override checked too; the sites pinned to `DSE_6`, skipped or opened
   beyond 9.2.1's table (`GossipDigestAck` and `Ack2`, `DsePeers.presume` and `refutePresumption`,
   `MessagingService.seedDseDialectPeers`, the access-control recheck, `CassandraAuthorizer.maintainsResourceIndex`);
   "held back" for pulls only; the texts naming the release of the mode only; the `NONE` expectation of the DSE 6 test
   `DsePaxosRowsTest.decodingVersions` changed, an exception to 9.1's 1.2; and with `NONE` the guards' texts naming DSE
   6 while DSE 5.1 nodes are in gossip. Item 16 is left out of P31 and stays open, with the PR body's sketch recorded
   under it. The lab cells 2, 4, 5 and 9 were not run. Carried forward: P32 takes the DSE-flagged handshake in
   `DSE_5_1`, P33 the rest of `CassandraAuthorizer`, and P37 the decoding of DSE 5.1 rows at 10 and 11 by
   `dsepreflight`'s Paxos rollback, which its entry already plans (the PR body names P35). `plan/patches.md` updated
   (section 8, section 9's introduction, 9.1, 9.2.1, 9.2.4, 9.3, P31 to P33, P37, P38, 9.5, 9.7).* *Update (2026-11-07):
   P32 opened, draft PR #118 (branch `dse51/p32-handshake-gossip-tls` at `16909884d3`, one commit, on P31 at
   `2ee596bb12`, four review rounds), ported as `637fe8c563` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`
   without conflict; its gate green on the patch branch and on the integration branch with JDK 17. In `DSE_5_1` the
   gossip, handshake and TLS sites gated on `DSE_6`, but for four that stay there, take DSE 5.1.51's rules: delta gossip
   to DSE 5.1 nodes, which fire their listeners for every state they receive; the DSE state in the form DSE 5.1.51
   writes, with `dse_version` `5.1.51` and `active` the string `"true"`, but with `server_id` null and no `health`; no
   gossip state above ordinal 24 sent to them; `cassandra.internode_compatibility_mode.dse_version` `5.1.51` only, also
   the default in the mode, `none` or any other value refusing the start; the saved DSE 5.1 peers seeded at 11, by their
   stored release or, without one, the `dse_version` DSE 5.1 stored; a DSE 5.1 node at 10 refused both ways, naming the
   property that makes it speak 10; DSE 6's handshakes refused, a pre-4.0 first message requesting 12 among them, a
   refusal the PR body's deviations do not list (`plan/patches.md` 9.7, item 32); internode TLS by Apache Cassandra
   3.11's port rule, `ssl_storage_port`, never retried in plain text, for streaming too. `NONE` and `DSE_6` unchanged.
   Open to the owner (`plan/patches.md` 9.7, items 31 to 37, each recommended as P32 has it; the PR body's deviations 1
   to 10 and the refusal of a first message requesting 12): `NET_VERSION` unchanged and `GossipDigestAck` and `Ack2`,
   `DsePeers.presume` and `refutePresumption` kept on `DSE_6`; the refusals of a DSE 5.1 node at 10 and of DSE 6's
   handshakes made outbound too; the filter of the ordinals above 24; the release read first by the seeding; the names
   kept and the new `Dse51GossipStates`; the in-JVM test with the native transport; streaming's refusal of the
   plain-text fallback; the refusal of a first message requesting 12. With P32's 540 production lines the series'
   estimate, summed from `plan/patches.md` 9.3's table, is about 8 100 production lines without the writer of `me`, the
   first time it is above the analysis's 5 000 to 8 000 plus the writer (9.3). The lab cells 3, 4 and 10 were not run;
   DSE 5.1's serial echo is read in its source only, to be confirmed in the lab (cell 4). Carried forward: P33 reads
   `Dse51GossipStates.gossipedWorkloads` next to `Dse51SystemTables.StoredColumns.nodeWorkloads()`. `plan/patches.md`
   updated (1.6, section 8, section 9's introduction, 9.1, 9.2.1, 9.3, P31 to P33, 9.5, 9.7).* *Update (2026-11-07): P33
   opened, draft PR #119 (branch `dse51/p33-grants-access-controls-indexes` at `d037a90a62`, one commit, on P32 at
   `16909884d3`, three review rounds), ported as `72d3029bf6` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`,
   its diff unchanged; its gate green on the patch branch with JDK 17 but for the known
   `DseViewWireFormatTest.rowsOfTheDseFixtureGoBackToDseAsDseWroteThem` (no run reported on the integration branch). In
   `DSE_5_1` the grant, access-control, non-core and index sites take DSE 5.1.51's rules: only DSE 5.1's permissions
   written, `MODIFY` as one name; `rows/` grants and the `DSE_RLACA` key of a table or of a view refuse the start (a
   view's key only on the node that ran `RESTRICT ROWS`), and the access controls are checked again every ten minutes;
   the row a failed `UNRESTRICT ROWS` on a view leaves refused before the schema load, nothing repaired, as
   `plan/patches.md` 9.7's item 18 recommends (the item stays open for the remedies); DSE 5.1's RLAC filter expression
   refused, counted and answered with a failure; the non-core traces read before the schema load from the raw rows of
   `system_schema` and from the workloads DSE 5.1 stored, and the workloads DSE 5.1 peers gossip read once gossip has
   settled and periodically; DSE 5.1's Search index classes refused, SASI as a no-op index, no SAI index created,
   `allow_ddl` or not. `NONE` and `DSE_6` unchanged. Open to the owner (`plan/patches.md` 9.7, items 38 to 43; the PR
   body's deviations 1 to 11): the checks on raw rows before the schema load; the gossiped workloads after the join and
   the rollback's deletion of the 5.1 marker and record; `DseViewWireFormat` and `writesDseModify` kept on `DSE_6` and
   the recheck scheduled; no proxy check, with a warning of proxy grants for P36 if item 41 is taken; a test, two names
   and two refusals beyond the entry, each recommended as P33 has it; and, in an item of its own (43), a `DSE_5_1` node
   started while replicas of `system_auth` are down now waits up to 120 s in the cluster-wide pass and refuses to start
   unless `dse_restrictions_local_check_only` is set, as in `DSE_6`, for which the plan recommends a change: in
   `DSE_5_1` only, a cluster-wide read still failing at the end of the wait falls back to this node's replica, with a
   WARN of its own, while that replica's `role_permissions` has neither `restricted` nor `grantables`, since DSE 5.1 has
   no `RESTRICT` and no delegation and the keys that matter are in the schema the first pass reads, while the refusal
   costs availability, in small clusters most. New, item 44: a table compacted by `DateTieredCompactionStrategy`, which
   DSE 5.1.51 has and this software does not, fails the schema load with no remedy; recommended: refused with a remedy
   by P33's check of the raw rows, which also reads the compaction of views, the runbook switching such tables to TWCS
   on 5.1 before the first node. The production lines of the series, summed from `plan/patches.md` 9.3's table, are
   about 9 050 to 9 350 (about 8 550 without the writer of `me`). The lab cells 13 and 14 (new: the access controls, the
   non-core traces) were not run. Carried forward: to P33 itself, the changes items 43 and 44 recommend, if taken; to
   P36, a blocking check of `rows/` grants and, if item 41 is taken, the warning of proxy grants, which `UNRESTRICT
   ROWS` does not revoke and P33 refuses; to P37, the rollback's files (item 39); to the runbook, the notes of
   deviations 9 and 10 and the `REVOKE` of a table's `rows/` grants. `plan/patches.md` updated (1.6, section 8, section
   9's introduction, 9.1, 9.2.1, 9.3, P33, P36, 9.5, 9.7).* *Update (2026-11-07, decision 3ek): the items left open
   above, 16 to 19 and 21 to 44, are decided by 3ek, each as the plan recommends.* *Update (2026-11-07): P34 opened,
   draft PR #120 (branch `dse51/p34-me-writer-storage-mode` at `fffafcfbe9`, one commit, on P33 at `d037a90a62`, twelve
   review rounds), ported as `1284bd80f8` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, conflicts resolved
   in `SerializationHeader`, `UnfilteredSerializer` and `SerializationHeaderTest`; its gate green on the patch branch
   with JDK 17 (no run reported on the integration branch); both SHAs predate the restack of 3ek, in progress (P29, P31
   and P33 changed, P30 to P34 rebased), which changes them. In `DSE_5_1` the node now writes big `me` sstables, the
   version DSE 5.1.51 reads, through the new `storage_compatibility_mode: DSE_5_1`, the two settings requiring each
   other (*since decision 3fq, 2026-12-02: `storage_compatibility_mode: DSE_5_1` alone turns the DSE 5.1 mode on*):
   flush, compaction, scrub and `upgradesstables` write `me`, and so do the offline tools run with the node's
   configuration and the clients in the mode (their version tested, no write through them); the components of `me` are
   byte for byte DSE 5.1.51's on P27's sstables, but for the order of `TOC.txt`; the mode refuses column types DSE 5.1
   cannot read, a checksum type other than CRC32, transient replication, incremental repair on a participant,
   entire-sstable streams of other versions, a table's `min_compress_ratio` and sstables left on disk with a compressor
   DSE 5.1 does not read; the advice of the compressor refusals keeps every sstable at `me` (one start with the new
   property `ignore_dse51_compression`, `ALTER` with `allow_ddl`, `nodetool upgradesstables -a`, which the guards now
   let run in the mode); a start in the mode refuses big sstables newer than `me`. Outside `DSE_5_1`: the rebuilt bloom
   filter of a legacy big `m*` or trie `a*` sstable is saved in its old layout in every mode, and the refusal of a
   sharded memtable names `DSE_5_1`. Open to the owner (`plan/patches.md` 9.7, items 45 to 54; the PR body's deviations
   1 to 11 and three other points), each recommended as P34 has it but the last: the rewrites let run in the mode; the
   index table's compression; the every-mode bloom filter and text, an exception to 9.1's 1.2; the two changes of
   `Statistics.db`; the start check of the sstables on disk; the place of the `min_compress_ratio` refusal; the
   column-type refusals; the import, repair and gate points covered otherwise and the refusal of an entire-sstable
   stream; the size, 1 595 production and 3 145 test lines against ~500–800 and ~1 100–1 500, which brings the series'
   production lines, summed from `plan/patches.md` 9.3's table, to about 10 150 (about 8 550 without the writer); and
   the review finding P34 declined, `sstableupgrade` named as a remedy of P29's start refusal of `nb` and `oa`,
   recommended as a follow-up commit on P34 with its test. The lab cell 11 was not run. Found outside P34:
   `Row.toString` of a row with a non-frozen UDT ran out of memory in a test, a candidate issue. Carried forward: to the
   runbook, the compressor remedy, the rewrite of the `me` sstables after the flag drop before any incremental repair,
   and `stream_entire_sstables: false` on the nodes without the mode while some are in it. `plan/patches.md` updated
   (1.6, section 2's summary, section 8, section 9's introduction, 9.1, 9.2.1, 9.2.4, 9.3, P34, 9.5 to 9.7).* *Update
   (2026-11-07): P34 gained its follow-up commit `7a8cae0db6`, on `8f2fd7ed36`, with the three texts the review of its
   restack found (the guards sentence of `InternodeCompatibilityMode`, which now says that `upgradesstables` and
   `recompress_sstables` run in `DSE_5_1`; the start refusal on the DSE 5.1 files, whose remedy names
   `storage_compatibility_mode: DSE_5_1` and `sstable.selected_format: big` with the mode, the DSE 6 texts unchanged;
   `me` in `DseTransactionLogsTest`), and P35 opened, draft PR #121 (branch `dse51/p35-preflight-node-inspection` at
   `7cb24f201a`, one commit, on P34 at `7a8cae0db6`, eleven review rounds), the two ported, squashed, as `9c4245cb00` on
   `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`; P35's gate green on the patch branch with JDK 17, and the
   tests the two touch green at the port. `dsepreflight` now inspects a DSE 5.1.51 node too, read-only, the inspection
   chosen from the node's release, in a new sibling of the DSE 6 inspection, the checks both make moved unchanged to
   shared helpers; it reads the big sstables of `system.local`, `system.peers` and `system_schema` from a scratch copy,
   the node's files unchanged; it blocks another release, sstables other than big `me`, Thrift on, the two refused JVM
   options, a second native port, P33's markers, `system_info_encryption`, encrypted or compressed hints, hints and
   commit log segments of other versions and DSE 6's files, and reports whether RLAC is enforced, the TLS settings, the
   tool's JDK and the snitch; the report keeps its format version, with a new section; the aggregate refuses DSE 5.1
   reports until P36; a new option, `--jvm-options`; the server's behaviour unchanged. Open to the owner
   (`plan/patches.md` 9.7, items 57 to 62), each recommended as P35 has it: the Thrift clients gauge named, not read;
   `jvm.options` read with Apache Cassandra 3.11's rule, and `ds_version.txt` looked for in the installation directory
   only, both for the next questionnaire; TLS reported, never blocking, until lab cell 3; the checks beyond the entry
   (DSE 6's checks shared, DSE 6's files blocking fail-closed, unknown hints header parameters blocking, the aggregate's
   refusal of DSE 5.1 reports, the commit log and hints versions blocking where the DSE 6 inspection warns); the size,
   2 513 production and 1 455 test lines against ~1 700 and ~1 700, which brings the series' production lines, summed
   from `plan/patches.md` 9.3's table, to about 11 150 (about 9 550 without the writer); and the departures not among
   the PR body's deviations (the snitch and JDK checks warnings, the DSE columns read through the sstables' headers,
   `NodeLayout`'s paths, one DSE 6 test changed). DSE's Java 8 is not checked, the tool running on HCD 2.0's JDK, so the
   check 3ek's update note gives P35 if item 55 is taken needs a new input, in `Dse51NodeInspector.checkJava` (item 55).
   The lab cell 15, the tool on each node of the matrix, was not run. Carried forward: to P36, the aggregate of DSE 5.1
   reports; to the runbook, Thrift off, one native port, the remedy for a restricted view after its trial and
   `--jvm-options`; to the next questionnaire, the two source questions of item 58. `plan/patches.md` updated (1.6,
   section 8, section 9's introduction, 9.3, P34 to P36, 9.5 to 9.7).* *Update (2026-11-07): P36 opened, draft PR #122
   (branch `dse51/p36-preflight-schema-inspection` at `c0b7521732`, one commit, on P35 at `7cb24f201a`, five review
   rounds), ported as `9b85bf3f6d` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`; its gate green on the patch
   branch with JDK 17 and at the port. `dsepreflight` now checks the schema and the access controls of a DSE 5.1.51 node
   too, read offline from the big sstables of `system_schema` and `system_auth.role_permissions` with the DSE 6
   inspection's parsers, and aggregates the reports of DSE 5.1 nodes, which the aggregate refused until now; it blocks
   SASI indexes, compact tables, tables restricted to rows and `rows/` grants, a view restricted to rows in a node's
   schema and the row a failed `UNRESTRICT ROWS` on a view leaves, and warns of proxy grants; the aggregate names the
   nodes that hold each restricted view and leftover row, and refuses other DSE 5.1 releases and DSE 6 reports beside
   DSE 5.1 ones; the report keeps its format version; the server's behaviour unchanged. As 3ek decides
   (`plan/patches.md` 9.7, item 18), the tool prints the remedy for a restricted view (the view dropped and created
   again without the restriction) marked as not validated, and reports the leftover row only, with no repair; a local
   trial on real DSE 5.1.51 nodes is now running to validate that remedy and choose the repair (done since: 3ek's update
   note of the trial). Open to the owner (items 63 to 67), items 64 to 67 recommended as P36 has them and item 63 as a
   follow-up commit on P36: no replication check for DSE 5.1, where the plan recommends a commit that checks
   `system_auth` and the other replicated system keyspaces from `system_schema.keyspaces` and the data centers of
   `system.local` and `system.peers`, graded as for DSE 6 (DSE 5.1's default a warning), with the runbook's remedy,
   since client logins during the mixed phase depend on it; the tool's and P33's texts on a restricted view, which
   differ until the trial and are aligned in one follow-up after it; the checks and texts beyond the entry, kept; the
   size, 924 production and 940 test lines against ~650 and ~850, kept as one patch, which brings the series' production
   lines, summed from `plan/patches.md` 9.3's table, to about 11 450 (about 9 850 without the writer); and two points
   the tests do not reach, kept and noted. The lab cell 16, the aggregate of the matrix's nodes, was not run. Item 60's
   point 4 is resolved. Carried forward: to the runbook, the schema changes on DSE 5.1 (`DROP COMPACT STORAGE`, the SASI
   drop, the `REVOKE` of `rows/` grants after `UNRESTRICT ROWS`), the restricted-view remedy marked as not validated,
   the flush of `system_auth` before the tool and the aggregate of every node's report to find the restricted views.
   `plan/patches.md` updated (section 8, section 9's introduction, 9.3, P36, 9.5 to 9.7).*
   *Update (2026-11-08): P37 opened, draft PR #123 (branch `dse51/p37-preflight-paxos-rollback` at `cd79abe8f2`, one
   commit, on P36 at `c0b7521732`, seven review rounds), ported as `4bdfda255d` on `dse-to-cc5-split-fixes` and
   `dse-to-cc5-integration`; its gate green on the patch branch with JDK 17 and at the port. `dsepreflight`'s Paxos
   rollback now reads a node going back to DSE 5.1: its big sstables from scratch copies, its data centers from
   `system.local` and `system.peers` of the snapshot taken before the upgrade, and the proposals DSE 5.1 stored at
   messaging versions 10 and 11 decoded through P31's mapping. A new rollback check, `--rollback-check`, run on the
   drained HCD 2.0 node before the restore, refuses while an sstable is not big `me` with a numeric generation, a
   transaction log is left, a commit log segment holds an entry (a drain leaves none), a hints file is not of version 1
   or its descriptor is empty or damaged, the snapshot of the system tables is missing, ambiguous or without sstables,
   the metadata directory has no DSE 5.1 marker, or an input cannot be read; it accepts the hints files of version 1,
   listed by target, warns about those for targets not shown running DSE 5.1 (the warning waits on A67) and about SAI
   files, and lists what the rollback removes, may remove and keeps; the aggregate skips its reports; the server's
   behaviour unchanged. Items 22 and 39 of 3ek applied: the rollback keeps the DSE 5.1 marker, as for DSE 6, and removes
   P30's record and its `.tmp` file; P33's refusal of the workloads DSE 5.1 stored names the record only; P35's node
   inspection blocks a node that kept both. Open to the owner (`plan/patches.md` 9.7, items 68 to 76), items 68 to 73,
   and item 75's point 1, recommended as P37 has them, the others with a follow-up: the DSE 5.1 Paxos cases in a new
   test class; the marker kept and the record removed, with the change to P35; the refusals, warnings and option beyond
   the entry; a peer with no release recorded counted as HCD 2.0, and any entry of a segment taken as unflushed data;
   the size, 1 497 production and 1 755 test lines against ~950 and ~1 400, kept as one patch, which brings the series'
   production lines, summed from `plan/patches.md` 9.3's table, to about 12 000 (about 10 400 without the writer); the
   texts the tool shows in every run, an exception to 9.1's 1.2; the points the tests do not reach (`INSPECTION_ERROR`,
   which no input reaches, kept untested; a peer with no release recorded, the check's own `SSTABLE_WITHOUT_TOC` and the
   text of `ROLLBACK_KEEPS`, recommended as tests); item 76, the saved caches directory, which no option sets,
   recommended as a follow-up commit on P37 with `--saved-caches-dir`; and item 74, P35's `DSE6_UPGRADE_FILES` text in a
   metadata directory that can be listed but not searched, recommended as a fix in the batch of P36's follow-ups.
   Item 56 now has the case it names, which strengthens its recommendation. The lab cells 6 and 7, the two rollbacks
   with the check, were not run. Carried forward: to P38, the warning about hints for HCD 2.0 targets and the hints
   listed by target; to the runbook, the DSE 5.1 rollback steps (`--paxos-rollback` and `--rollback-check` before the
   restore, the record and its `.tmp` deleted and the marker kept, the commit log and the saved caches removed, the SAI
   files if the operator chooses). `plan/patches.md` updated (section 8, section 9's introduction, 9.2.6, 9.3, P37, P38,
   9.5 to 9.7).*
   *Update (2026-11-09, A67): Q67 is answered by A67 (`collect/answers/A67-dse51-hints.md`, the seven questions read in
   the DSE 5.1.51 source against Apache Cassandra 3.11.3, nothing from a running node). It confirms item 6's messaging
   version 11 (a mutation has the same bytes at 10 and 11 in 5.1.51) and P37's warning about hints for HCD 2.0 targets:
   DSE 5.1.51 offers a hints file only to a target that gossips its own schema version, checked every 10 seconds, with
   no setting that turns the check off and no log while a file waits. It gives what the writer must produce, which HCD
   2.0's writer already does; the one point it lacks is a start check of the compressor's options. The facts: the file
   name rebuilt from the descriptor; only the `compression` and `encryption` parameters read, a compressor's class and
   options resolved as for a table, an unknown one leaving the file undelivered until the next restart; the entries back
   to back with no padding, a zero after the last entry read as a damaged size, which stops the node's transports under
   the `disk_failure_policy: stop` DSE 5.1.51 ships; the `.crc32` companion never read, and `-Statistics.hints` read for
   a metric only. It corrects A64 in Q64.27 item 3.3 (with `system_info_encryption` on, DSE 5.1.51 writes its hints with
   an encrypting compressor, which P35 already blocks) and refines Q64.28 item 2.4 (a file whose host id maps to no
   address is never offered, so converted only in a race between the trigger's check and the dispatch: the reason
   P37's warning about unknown targets gives is wrong), and closes the `UNANSWERED` parts of Q64.27 items 1 and 4. P38's
   entry is rewritten from it (`plan/patches.md` P38): ~450 production and ~1 200 test lines with the read of each
   version-1 file in P37's check, M (S planned). Six new choices are proposed to the owner (`plan/patches.md` 9.7, items
   77 to 82: the options of `hints_compression` refused at start; the text of P37's warning about unknown targets; the
   rollback check reading each version-1 file to its end; the hints delivered past their `gc_grace_seconds`; the hints
   DSE 5.1 nodes keep for HCD 2.0 nodes during the upgrade; P35's texts on `transparent_data_encryption_options`, which
   by the plan's inference encrypts no hints file). `plan/patches.md` updated (section 8, section 9's introduction,
   9.2.6, 9.3, P35, P37, P38, 9.5 to 9.7).*
   *Update (2026-11-13): items 77 to 82 decided as recommended by 3el, 77 and 79 applied in P38, opened as draft PR
   #129, the last code patch of the series, with 990 production and 1 926 test lines; its departures open to the owner
   as `plan/patches.md` 9.7's items 83 to 87 (3el's update).*
3ej. (2026-11-06) **DSE 5.1: the IBM header on every file the series adds, fixtures aside.** The owner, on 3eg's two
   readings: "Use the new IBM apache license headers for all the files. This will look like new code". So every file the
   DSE 5.1 series adds to the tree other than a fixture carries the IBM header (`plan/patches.md` 1.3; the in-tree
   example `src/java/org/apache/cassandra/utils/RandomPlus.java`), a DSE source file copied from the branch
   `dse-me-writer-sources` (decision 3ed) included, whether DSE gave it the DataStax header, the ASF header or none: the
   owner overruled 3eg's reading that a copied file under the ASF header keeps it. Fixture files carry none, as 1.3 and
   3eg say (the DSE 5.1.51 artefacts of P27 included). This plan reads "all the files" as the files the series adds: a
   file already in the tree keeps its own header when DSE code is merged into it (now written in 1.3), a reading the
   owner can overrule. The six files restored under the ASF header in stage 6 belong to P00 to P26 and are not touched
   (3ee). The branch `dse-me-writer-sources` keeps the files as DSE has them. `plan/patches.md` is updated: 1.3 (the
   existing-file rule) and section 9 (its inputs, 9.1's 1.3, P34, 9.7's introduction and item 11); 3eg and 3ei get an
   update note. *Update (2026-11-07, decision 3ek): the reading is taken, with the rest of 9.7 ("Section 9.7:
   yes to all").*
3ek. (2026-11-07) **DSE 5.1: the owner's answers to the series plan's remaining choices, and a local fallback of the
   access check.** The owner, on the open items of `plan/patches.md` 9.7: "Item 23: ok / Item 43: fall back / Section
   9.7: yes to all". So every item of 9.7 still open, 16 to 19 and 21 to 44, is decided as the plan recommends, and so
   is 3ej's reading of item 11 (a file already in the tree keeps its own header when DSE code is merged into it). Item
   23, the recommendation (c): in P29, `HintsDescriptor.loadStatsComponent` catches `NoSuchFileException`, as it catches
   `FileNotFoundException`, and logs the WARN meant for an absent statistics companion, in every mode, an exception to
   9.1's 1.2 that the owner grants, recorded in P29's PR body, with a runbook note that the line is harmless. Item 43,
   "fall back": P33 changes in `DSE_5_1` only: the access check's cluster-wide pass keeps its retry for up to
   `dse_restrictions_check_wait_seconds`, and if the cluster-wide read still fails at the end of the wait the node
   checks its own replica and starts, with a WARN of its own, as long as that replica's `role_permissions` has neither
   the `restricted` nor the `grantables` column (DSE 5.1's table; a DSE 6-shaped table keeps the refusal); the
   cluster-wide read when it succeeds and the periodic recheck stay; `DSE_6` is unchanged. Item 16: P31 refuses a start
   in `DSE_6` while P29's DSE 5.1 marker exists or its record of DSE 5.1 peers lists a peer, an exception to 1.2 for
   `DSE_6` that the owner grants; item 29's exception to 1.2, already in P31, is granted too. Item 19: P29 writes the
   update time of a remove record as the files give it, in milliseconds. Item 44: P33 refuses, before the schema load, a
   table or view compacted by `DateTieredCompactionStrategy`, with the remedy, and reads the compaction of views too;
   the runbook switches such tables and views to `TimeWindowCompactionStrategy` on 5.1 before the first node; the two
   questions outside the item (whether DSE 6.8 or 6.9 keeps the class, and a sweep of what this tree's `NEWS.txt`
   removes after Apache Cassandra 3.11 that a DSE 5.1.51 schema can still name) go to the next questionnaire, pending.
   Item 18: the runbook forbids `RESTRICT ROWS` and `UNRESTRICT ROWS` on views on 5.1; the remedy for a view restricted
   to rows is to drop the view on 5.1 and create it again without the restriction (the runbook and P36's text); the
   repair of the row a failed `UNRESTRICT ROWS` on a view leaves is decided after a local trial on real DSE 5.1.51 nodes
   (decision 3bz), a pending task that also runs the drop and creation of a restricted view before P36 and the runbook
   state either; P33 already refuses both states. Item 41: P36 gains a warning of proxy grants. Items 22 and 39: P30's
   record and P33's two deviations kept as they are; P37 settles which of the 5.1 marker and P30's record the rollback
   removes, and rewords P33's text if it keeps the marker. The other items (17, 21, 24 to 28, 30 to 38, 40 and 42) keep
   the patches as they are. The changes to the opened patches, P29 (items 19 and 23), P31 (item 16) and P33 (items 43
   and 44), are added to their pull requests, the patches above them restacked; `plan/patches.md` 9.7 lists them in one
   table, with the tests of each, and each patch's entry carries a "Decided (3ek), to apply" note; P35 to P38 and the
   runbook take theirs when they are written. `plan/patches.md` is updated (1.6, section 8, section 9's introduction,
   9.1, 9.2.1, 9.2.6, 9.3, P27, P29 to P33, P35 to P38, 9.5 to 9.7); 3ei and 3ej get an update note.
   *Update (2026-11-07): 3ek applied to the opened patches. P29 (#113) gained a third commit, at `c5decbcd2f`: in
   `DSE_5_1` the update time of a remove record is written as the files give it, in milliseconds (`removeRecordTime`,
   which cut it to the second, removed; the check is a new test,
   `DseTransactionLogsTest.theRemoveRecordsTheModeWritesCarryTheCapturedTimes`, the test 9.7's table named now checking
   the captured logs only), and a hints file without its statistics companion loads with the WARN in every mode. P31
   (#117) gained a second commit, at `0d12f3403e`: a start in `DSE_6` refused while the DSE 5.1 marker is present or the
   record of DSE 5.1 peers lists a peer or cannot be read, the files checked with `Files.exists`, not
   `DseUpgradeMarker.exists(DSE_5_1)`, which counts a marker it cannot check as present and would refuse every `DSE_6`
   node with an unreadable metadata directory; the record's remedy is the `NONE` refusal's, and the override applies in
   `DSE_6` too, with a WARN of its own. P33 (#119) gained a second commit, at `31e51deb81`: item 43's fallback to this
   node's replica after the wait, for a read failing on the request only, a guardrail abort or another error still
   refusing; item 44's refusal of `DateTieredCompactionStrategy`, the compaction of views read. P30, P32 and P34 rebased
   (`c7c57bbdb1`, `9ecbc11bb4`, `8f2fd7ed36`); the three changes ported to the integration branch as `b771bc4cd0`, on
   `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`. Raised by the commits, open with a recommendation in
   `plan/patches.md` 9.7: item 55, the Java 8 builds without the fix of JDK-8177809, which read whole seconds, so that a
   DSE 5.1.51 node on one would see a millisecond record as differing at a start after a rollback (recommended: keep
   milliseconds, with a runbook requirement of a Java 8 build with the fix, which P35's Java check reports where the
   version tells it; the owner chose for the upgrade from DSE 6 not to cater for builds without the fix, 3cz, which
   the owner can extend to DSE 5.1); item 56, the first remedy of P31's `DSE_6` refusal, which suits a cluster still
   in the DSE 5.1 upgrade only (recommended: the refusal reworded to name both cases, a follow-up commit on P31). The
   review of P34's restack found three texts of P34 that predate it (the guards sentence of
   `InternodeCompatibilityMode`, the remedies of the start refusals on the DSE 5.1 files naming
   `storage_compatibility_mode: DSE_5_1` and the big format, `nb` for `me` in `DseTransactionLogsTest`), left to a
   follow-up commit on P34, in progress alongside the writing of P35 (PR #120: its next round). P35's Java check
   gains, if item 55 is taken, the build with the fix. `plan/patches.md` is updated (1.6, section 8, section 9's
   introduction, 9.1, 9.2.1, 9.2.6, 9.3, P27, P29 to P35, 9.5, 9.7).*
   *Update (2026-11-07): the local trial of item 18 done, run (decision 3bz) on a local three-node DSE 5.1.51 cluster
   with DSE's authenticator, authorizer and role manager and row-level access control on. The remedy for a view
   restricted to rows works as decided (the `REVOKE` of its `rows/` grants, the view dropped and created again without
   the restriction; `DROP MATERIALIZED VIEW` alone also removes the grants); a view's `RESTRICT ROWS` stays on the node
   that ran it only until that node restarts, after which every node takes it. The repair of the row a failed
   `UNRESTRICT ROWS` on a view leaves is chosen: on a node still running, the `DELETE` of that row of
   `system_schema.tables`, a drain, a restart, then the view's remedy; for a node already down, one start with
   `cassandra.ignore_corrupted_schema_tables`, the `DELETE`s and a restart without it, or, where that property does not
   help, the node's `system_schema` sstables moved aside so that it pulls the schema from its peers, then the `REVOKE`
   of the view's `rows/` grants and, if the node was not drained, a repair; never `nodetool resetlocalschema`. After the
   remedies, the grants revoked, nothing P33 refuses at start is left. The texts of P33 and P36 that follow (P36's
   marker of a remedy not validated removed, the repair of a running node given, the spread at restart stated) are
   proposed as follow-ups in `plan/patches.md` 9.7's item 64, open to the owner; no code changed. `plan/patches.md`
   updated (section 8, section 9's introduction, 9.3, P27, P33, P36, 9.5, 9.7).*
   *Update (2026-11-08): items 22 and 39 applied in P37 (3ei's update note of P37): the rollback keeps the 5.1 marker
   and removes P30's record and its `.tmp` file, P33's text names the record only, and P35's node inspection blocks a
   node that kept both; open to the owner as `plan/patches.md` 9.7's item 69.*
3el. (2026-11-13) **DSE 5.1: the owner's answers to the series plan's choices 45 to 82, and P38.** The owner, on the
   open items of `plan/patches.md` 9.7: "go with P38", then "yes to all". So every item of 9.7 still open, 45 to 82, is
   decided as the plan recommends, the exceptions to 9.1's 1.2 of items 47 and 73 granted. In P38: item 77, (a): in
   `DSE_5_1` mode the start refuses a `hints_compression` whose class is named outside
   `org.apache.cassandra.io.compress` (a name without a dot gets that prefix, as DSE 5.1.51 does), a class other than
   `LZ4Compressor`, `SnappyCompressor` and `DeflateCompressor`, and any option the class does not support, values out of
   range included (`LZ4Compressor`: `lz4_compressor_type` `fast` or `high`, `lz4_high_compressor_level` 1 to 17; the
   other two none), `chunk_length_in_kb` and `crc_check_chance` among them; item 79, (a): P37's rollback check
   (`Dse51RollbackInspection`) reads each version-1 hints file it accepts to its end as DSE 5.1.51 frames it (each size
   and its checksum, each hint's checksum, through the decompressor of the descriptor, the mutations not decoded) and
   checks its name against its descriptor and its compression, blocking (`HINTS_DAMAGED`) on a size whose checksum does
   not match, zeros after the last entry, a name other than the descriptor's and a compression DSE 5.1.51 cannot build,
   and warning (`HINTS_TRUNCATED`) on a partial last entry or a hint whose checksum does not match. The items that
   change the opened patches or the runbook, or go to the next questionnaire and the lab, 54 (P34), 55 (the runbook, the
   first Java 8 update of each vendor with the fix of JDK-8177809 to the next questionnaire, then P35), 56 (P31), 57, 58
   and 81 (the runbook, the next questionnaire and the lab), 63, 64, 74 and 82 (P33, P35 and P36, with the javadoc of
   `SchemaInspector.checkViewTableRows`, stale since the local trial of item 18), 75, 76, 78 and 80 (P37 and the
   runbook), are to be applied in a follow-up batch, a worker of its own after P38, with a restack of P31 to P38
   (`plan/patches.md` 9.7, the table of 3el). The batch also carries one change P38's review left to it, P37's remedies
   naming the hints companions, not an owner's item. Item 59 waits on lab cell 3; the others (45 to 53, 60 to 62, 65 to
   73) keep the patches as they are. `plan/patches.md` is updated (section 8, section 9's introduction, 9.1, 9.3, P29,
   P31, P33 to P38, 9.5 to 9.7).
   *Update (2026-11-13): P38 opened, draft PR #129 (branch `dse51/p38-hints-v1-writer` at `867b421787`, one commit, on
   P37 at `cd79abe8f2`), six review rounds, 990 production and 1 926 test lines (~450 and ~1 200 planned), its tests on
   P27's fixtures where the capture holds the case; ported to the integration branch as `ccf161f1ec`, on
   `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, three review rounds. Items 77 and 79 applied as decided. Its
   departures are open to the owner in `plan/patches.md` 9.7: item 83, no start check of version-1 hints files with
   `NONE`, the entry's premise that this software has no reader of version 1 without the mode not holding (it reads
   them, and delivers them after the flag drop, which P38's tests pin; recommended: no check, as P38 has it); item 84,
   the LIVE complex deletion at 11 on the series' branches, which predate P10's follow-up of 3eh (the integration branch
   has it, and P38's port pins it; recommended: the follow-up cherry-picked under P27 at the restack of the follow-up
   batch); items 85 to 87, the refusals and the API beyond the entry, the points the tests do not reach and the size
   (recommended: kept).*
   *Update (2026-11-14): the follow-up batch applied, with 3em's item 84 (3em below).*
3em. (2026-11-14) **DSE 5.1: the owner's answers to P38's departures, and the follow-up batch.** The owner, on the open
   items of `plan/patches.md` 9.7: "Go with 83-87". So items 83 to 87 are decided as the plan recommends. Item 83, (a):
   no start check of version-1 hints files with `NONE`, the files the mode wrote delivered after the flag drop; the
   texts that rested on the planned refusal follow (9.1's 1.2, the runbook's wait before the flag drop, now optional,
   item 23's reasoning). Item 84, (a): P10's follow-up of decision 3eh (`b8e6d955d4`), as the integration branch ported
   it (`08175bae45`, with the view cases of `DseViewWireFormatTest`), cherry-picked under P27, so that the series writes
   a LIVE complex deletion at 11 as DSE 5.1 reads LIVE, P27 to P38 restacked on it, and the case of the LIVE delta and
   its refusal that P38's port carried moved to P38. Items 85 to 87: P38 kept as it is. The follow-up batch of 3el and
   3em is applied: a commit on each of P31 (`e0855c54bb`, item 56), P33 (`84bb7b2dd9`, item 64), P34 (`c99e24ccc1`, item
   54), P36 (`f103d42b3e`, items 63, 64, 74 and 82, with P35's texts), P37 (`f16db0f663`, items 75, 76, 78 and 80 and
   the remedies naming the companions) and P38 (`95fa080a14`, item 84), the cherry-pick under P27 (`28861db219`), the
   chain restacked from P27 (P28, P29, P32 and P35 rebased unchanged; P30's conflict resolved with both sides' tests
   kept; P31's merged (the javadoc of `UnfilteredSerializer.checkPre40DeletionTime`, and two lines of
   `V11SerializationAuditTest`); P34's resolved as the integration branch has them; P33's two first commits and P36's
   and P37's first commits rebased unchanged; P38's merged with P37's commit of 3el), and one port to the integration
   branch, `b783ab0dad`. The runbook items of 54, 55, 57, 58, 63, 64, 76, 80, 81 and 83 are in `plan/patches.md` 9.5,
   the DSE 5.1 runbook not written yet; item 55's check of DSE's Java in P35 waits on the next questionnaire, item 59 on
   lab cell 3. Found on the way: a comment of P37 in `DsePreflight` named the procedure documents, which their citation
   check reads as a citation, reworded in P37's commit. Raised by the review of the batch, open with a recommendation in
   `plan/patches.md` 9.7: item 88, the sstables `sstableupgrade` does not rewrite at `me` (those of a secondary index,
   and an `oa` sstable with a time after 2038, which the writer of `me` would write wrong without failing; recommended:
   the writer refuses such a time, and a test of the index case), the refusal leaving both to the snapshot restore until
   then; item 89, the other schema remedies of a DSE 5.1 node in the mixed phase, which still ask for a change on DSE
   5.1 (recommended: the views' mixed-phase text for them too; until then unchanged); item 90, the order of the lists of
   the cluster aggregate, which follows the directory and so the file system (the lists of P24 and P25, those of the DSE
   5.1 series sorted by the batch; recommended: the aggregate sorts the listing; until then unchanged, two cases of
   `ClusterAggregateTest` failing where the order differs). Departures the review found and recorded in 9.7's table: the
   pointer of item 64 for a node already down names "the upgrade documentation", no tool text citing a document (C6);
   the remedy of a restricted view in P33's refusal holds before any node runs HCD 2.0 only. `plan/patches.md` is
   updated (section 8, section 9's introduction, 9.1, 9.3, P27 to P38, 9.5 to 9.7).
   *Update (2026-11-15): items 88 to 90 decided by 3en and applied (3en below).*
3en. (2026-11-15) **DSE 5.1: the owner's answers to the follow-up batch's items 88 to 90.** The owner, on the open items
   of `plan/patches.md` 9.7: "ok" to items 88, 89 and 90, each as the plan recommends. Item 88, (a): a rewrite at `me`
   of an `oa` sstable holding a deletion or expiration time after 2038 fails rather than writes a wrong time, and a test
   of `sstableupgrade` on a table with a secondary index. Applied in P34 with one departure from the option's words,
   found by its review: the refusal is in `Upgrader`, the rewrite of `sstableupgrade`, for an input of a version with
   unsigned deletion times (`oa`) written at a version with the 3.x encoding (`me`), not in the writer of `me`, which
   must keep writing back the overflowed expiration times of CASSANDRA-14092 that the 3.x sstables of DSE 5.1 can hold
   (a refusal there would fail compaction, flush, scrub and streaming of such data in the mode); the refusal of P29's
   start names it, the check by hand with `sstablemetadata` dropped; the test shows that `sstableupgrade` does not
   rewrite the sstables of a legacy secondary index (its listing holds the table's own; the name of the index's table is
   not one it looks up), so their remedy stays the snapshot restore. Item 89, (a): in the mixed phase the remedies of
   every schema finding of a DSE 5.1 node the Schema step names, the Schema step itself, and, read as the
   recommendation's "one text for every schema change of the mixed phase", the `ROW_LEVEL_ACCESS` of the tables
   restricted to rows (its `UNRESTRICT ROWS` a schema change) and the Security step say that no schema change is made
   then, the grants' `REVOKE` kept but for those of a table or view still restricted on any node, and the grants of a
   restricted view kept (P36). Item 90, (a): the aggregate reads the directory in the order of the paths of its files
   (P24, the `ClusterAggregateTest` cases that failed on tmpfs now green on tmpfs and ext4), P25 pinning its list, the
   sorts the follow-up batch had added in P36 and P37 removed (one order). One commit on each of P24 (`5406f151a9`), P25
   (`970a4f2350`), P34 (`afe19643f8`), P36 (`6bfd4df380`) and P37 (`bc2f743e15`); P38's first commit merged with P34's
   check (one walk, one exception carrying the time); the chain restacked from P25 (P27 to P33 and P35 rebased
   unchanged), and one port to the integration branch, `38da378bd8`. Raised by the batch's review, open with a
   recommendation in `plan/patches.md` 9.7: item 91, the other ways an `oa` sstable reaches the writer of `me` in the
   mode (the offline `sstablescrub` and `sstablesplit` run with the node's configuration, `sstableloader` streaming an
   `oa` backup into a node in the mode), which write such a time wrong without the check; item 92, the remedy of the
   sstables of a legacy secondary index in P29's refusal (their deletion and `nodetool rebuild_index` instead of the
   snapshot restore, and the sentence on the data lost by a deletion, untrue for an index); item 93, the warning of the
   settings on row-level access control, whose summary still names the `UNRESTRICT ROWS` of the tables in the mixed
   phase; item 94, the remedies of the markers of non-core features, schema changes too, in the mixed phase; item 95,
   the schema remedies when `system.peers` cannot be read. `plan/patches.md` is updated (section 8, section 9's
   introduction, 9.3, P24, P25, P27 to P38, 9.5, 9.7).
3eo. (2026-11-15) **DSE 6 split: P20's test fix, the preview rebuilt on `main`, the stacks on it restacked.** The owner:
   "Go with P20". `DseViewWireFormatTest.rowsOfTheDseFixtureGoBackToDseAsDseWroteThem` failed on every split branch from
   the preview up: it imports its fixture in `DSE_6`, which P15's guards refuse. P20 gains a third commit, `9335b3d40f`,
   test-only: the integration branch's `importInto`, the import run with the mode `NONE` and the mode of the test
   restored in a `finally`; an exception to the sibling rule of 3dx, which left that switch to whichever of P15 and P20
   merges second (its comment holds once P15 is in the tree; on P20 alone the import runs as before). P26 rebased on it.
   The preview branch rebuilt as `7927cd5d6e` on `main` at `5141da547d` with no-ff merges of the current tops of P17,
   P18 and P26; the merge of P00 dropped, P00 being in `main` (`79e715ee29`). Its six conflicts with the commits of
   `main` since `b8bdd16490` are resolved by keeping both sides, and the seventh, between the two stacks, the sibling
   rule's sentence of `DseViewHiddenColumnCatalog`, in the integration branch's wording (`plan/patches.md` section 4).
   P21 to P25 and P27 to P38 restacked on it, each PR with the same commits, but P27, whose first commit
   (`plan/patches.md` 9.7, item 84) is dropped: P10 and P20 below hold P10's follow-up of 3eh, but for two comments of
   `DseViewWireFormatTest` that the integration branch words less exactly, and the integration branch takes P20's
   (`dd9a93d2ad`); and P38, whose first commit merges its imports of `HintsServiceTest` with those `main` gained. P00 to
   P19 unchanged. Gate, green (JDK 17): `DseViewWireFormatTest` on P20 (15), the preview, P25 and P27 (17), P31 (17),
   P33 (18) and P38 (18); `ant jar` and the tests built on the preview, P21, P25, P27, P31, P33, P34 and P38; on the
   preview `ColumnFilterTest` (27), `BlockingReadRepairTest` (13), `V11SerializationAuditTest` (19),
   `NodeToolServerExtensionsTest` (9), in-JVM `Dse6GuardsTest` (8) and `NodeToolExtensionDistributedTest` (2); on P38
   `ColumnFilterTest` (27), `BlockingReadRepairTest` (14), `HintsServiceTest` (21), `ClusterAggregateTest` (44),
   `SerializationHeaderTest` (11), `ReadResponseTest` (9), `V11SerializationAuditTest` (20), `Dse51HintsWriterTest`
   (11), `Dse51HintVerbHandlerTest` (1), `HintsDescriptorTest` (12), `HintsBufferTest` (3), `HintsDispatcherTest` (4),
   `DseHintsFileTest` (12), `HintSerializerGetKeyspaceFromBufferTest` (3), `BatchlogManagerTest` (10),
   `Dse51ModeConfigTest` (18), `Dse51RollbackInspectionTest` (29), `DseGossipTest` (21); checkstyle and checkstyle-test
   on the preview and P38. Raised by the review, open for the owner with a recommendation: `plan/patches.md` 7.2.27,
   CNDB-19930 in the preview and not in the integration branch, and 7.2.28, the exit code of `tools/bin/dsepreflight`
   when `cassandra.in.sh` refuses the JDK. `plan/patches.md` is updated (sections 1.8, 2, 4, 5 and 8, P20 to P38, 7.2,
   7.3, 9.1, 9.3, 9.7).
3ep. (2026-11-16) **The documentation patch, P39.** The owner: "I need another branch, with a PR, with all the docs
   about the project, that is to be part of the series of PRs, and synced by Bob: OVERVIEW, SECURITY, RUNBOOKS...",
   then: not stacked with anything, base `main`. P39, `dse6/p39-operator-docs` (title `HCD-608: [P39] DSE compatibility:
   operator documentation of the upgrade from DSE 6.8 and 6.9`, to be opened as a draft PR with the label `dse6-split`):
   one commit on `main` at `5141da547d`, `be64a56be0`, documentation only, independent of the other patches in git (no
   patch below or above it, no conflict), but merged with or after them, since it describes what they deliver. Content
   rule: the five reader documents (`OVERVIEW.md`, `RUNBOOK.md`, `RUNBOOK-REFERENCE.md`, `PREFLIGHT.md`, `SECURITY.md`),
   at their paths under `docs/dse-to-cc5/`, linking only to each other; `README.md`, the design notes and the removal
   ticket of `plan/`, `REPORT-DSE51-SUPPORT.md`, `tools/check-runbook-split.sh`, `background/`, `collect/` and the lab
   stay out (`plan/patches.md` section 10 gives why). It overrides decision 3dm ("Only code changes") for those five
   documents only (`plan/patches.md` sections 5 and 6). `dse-to-cc5` stays the source and P39 is a byte-for-byte copy of
   the same paths: a change goes to `dse-to-cc5` first, and every change of a reader document is followed by a refresh
   of P39, one commit rebuilt on the same base and force-pushed with a lease (the script in `plan/patches.md` section
   10); no restack is ever needed, and a rebase on `main` only when `main` changes one of the five paths. To make the
   documents stand alone, `6a94b7dae9` on `dse-to-cc5`: `OVERVIEW.md` no longer links to the design notes, the stage
   log, the removal ticket and `README.md` (the engineer's row of section 9 points to section 8 and `PREFLIGHT.md`, the
   history row to section 6 and the reference's header history), section 8 no longer names the tooling files and says
   the general documents go in a pull request of their own; the reference no longer names the path of the check script;
   one line of `RUNBOOK.md` wrapped at 120 columns. Then `2530145645`, the review's fixes of the text (section 10).
   Checked: `check-runbook-split.sh` PASS with the documents against the code of P38 and of the integration branch; the
   links; the publication greps (`plan/patches.md` section 10). The skill (`.bob/skills/dse6-pr-sync`) needs no change
   of its script: it takes a `dse6/` head with base `main` like P00 and P01; its `SKILL.md` names P39 and its refresh,
   and its mock suite gains the scenario `t_docs_root` (a late root PR on `main`: ported alone, a refresh mirrored as a
   `RESTACK` with no other origin ref moved, a `RETARGET` of the series leaving it alone, a rebuild on a newer `main`
   mirrored as a `RESTACK` too): 374 checks in 32 scenarios, all passing (340 in 31 before). Raised by the review and
   open for the owner (`plan/patches.md` 10.1): the licence header RAT asks of the five documents, the codename in the
   path, `OVERVIEW.md` section 8, the approval history, the facts read in DSE's code, two corrections of the review to
   approve. Until the owner decides, P39 is not pushed, and neither are this decision, the two source commits and the
   skill change. `plan/patches.md` is updated (its introduction, sections 5, 6, 8 and 10).
3eq. (2026-11-16) **P39: the owner's answers to `plan/patches.md` 10.1.** 1, the licence header: the IBM Apache header
   of `RandomPlus.java` in an HTML comment at the top of each of the five documents, at the source; `ant rat-check`
   on the P39 tree reads them as Apache-licensed, 0 unknown licences (5 before, on `be64a56be0`). 2, the path
   `docs/dse-to-cc5/` kept; the reference's history no longer says the snapshot tag had an internal codename. 3,
   `OVERVIEW.md` section 8 reduced to the code areas (what each does, its main code, its risk in `NONE` mode), without
   counts, dates, the pull-request plan, the integration branch or the lab submodule. 4, the approval history neutral:
   `RUNBOOK.md`'s status block, `OVERVIEW.md` section 6, the reference's header history (what each version changed,
   without dates, approvals, requests or choices), `SECURITY.md`'s notes and the confirmations of `PREFLIGHT.md` and
   the reference; the upgrade owner of the procedure's steps stays. 5, the facts read in DSE's code kept as they are.
   6, the two corrections of the review approved. The commit subject keeps "DSE compatibility", the owner's reason:
   "we now cover also 5.1"; the documents name no DSE 5.1 release (they cover the upgrade from DSE 6.8 and 6.9 only),
   so the title and the body say "from DSE 6.8 and 6.9". Applied at the source in `9229768dc7`, copied to P39,
   `c60059a4f6`; reviewed (its round fixed the Appendix R row that still named the owner's confirmation, the scope
   sentence of the restart after the last rollback, `RUNBOOK.md`'s "validation status", the history's wording and
   `OVERVIEW.md`'s code areas, `.gitignore` among them); `check-runbook-split.sh` PASS against P38 and the integration branch, the link check and the
   publication grep green. Pushed: `dse-to-cc5` and `dse6/p39-operator-docs`, opened as draft PR #130 (label
   `dse6-split`, base `main`); `dse-to-cc5` merged into `dse-to-cc5-integration` with the skill change of 3ep,
   `dse-to-cc5-split-fixes` fast-forwarded to it. `plan/patches.md` is updated (sections 8 and 10, 10.1 decided).
3er. (2026-11-16) **P40: the SAI on-disk formats of DSE 6.8 and 6.9, tested in the tree.** The owner asked for in-tree
   tests proving SAI on-disk compatibility between this software and DSE 6.8 and 6.9 under the pin of P09 (*since
   decision 3fq, 2026-12-02: under the SAI version the storage mode selects*). Until then
   the evidence was the lab: in the read direction, this software reading a DSE 6.9.26 sstable with its SAI index
   (`plan/implementation-plan.md` §6.17, both sets; see also the fixtures' README); in the write direction, DSE reading
   the pinned files after a rollback without rebuilding them (the stage 9 notes below, "Lab 6.8.65 2026-09-28", and, on
   DSE 6.9.26, the collector round 3 notes below, M1 with A34, "rollback without SAI rebuild"); and the file names of
   `Dse6SaiVersionPinTest`. P40, `dse6/p40-sai-format-tests`, test-only on the preview branch like P21:
   `DseSaiFormatCompatibilityTest` on the `-t` fixtures of both releases. Reading: the fixture sstable placed in a table
   directory and opened as a node start opens it (the startup scrub of the directory, the storage handler's initial load
   before any index exists, the index registered as a new table registers it, its initialization task while the node is
   `STARTING`, then its pre-join task): no index build submitted or logged, the files unchanged, the index view at DSE's
   version, the queries through the index (equality on every value, `IN`, `OR`, with a filter, within a partition)
   answering the rows of a full scan; the same with the pin off (`ec`), a flush then adding `ec` files; a corrupt
   per-sstable component fails its checksum at start and that index is built again from the data at DSE's version (the
   start checks the checksums of the per-sstable components, only the header and footer of the per-index ones); a
   rebuild of DSE's sstable writes DSE's version again, pin or no pin, one posting per live row, its per-sstable map
   holding one key more than DSE's flush (partition 1, which only its deletion holds: an index build passes every
   partition's static row to the writer on a table with static columns, a flush skips an empty one). Writing, with the
   pin: the rows of the fixture flushed, the index files decoded with this tree's readers and compared with DSE's:
   versions, file names, `TOC.txt` entries, headers and footers, group metadata, primary keys, segment count and term
   bounds equal (for `ca` also the row count, row id bounds and key bounds), the per-sstable components byte for byte
   DSE's (but `aa`'s partition offsets, which point into the data file), the same answers from both files. Two
   differences in the postings, found by the test and accepted by the owner ("accept and document"), asserted as such:
   an `aa` flush writes one posting per partition, at its last row (`RowMapping` keyed by partition-only primary keys,
   the last row id kept), so `numRows` (99 against DSE's 196), the row id bounds and the max key differ, and the values
   of rows a range deletion removed keep a posting at the partition's surviving static row; DSE writes one per row, as
   an index build of this tree does; queries are not affected, an `aa` posting leading to a partition that is read and
   filtered. DSE's `ca` files keep a posting for a cell deleted after it was indexed, which this tree removes (in `aa`
   both flushes keep it, at the partition); its postings are a subset of DSE's. SAI read compatibility with DSE 6.8 and
   6.9 now has in-tree evidence; DSE reading this tree's files stays a lab check. Open: a lab check of DSE 6.8.65
   reading `aa` files this tree flushed for a clustered table with range deletions, after a rollback (run by the lab,
   not waited for); for the owner, whether the "Not validated" list of `RUNBOOK-REFERENCE.md` names it until it has run,
   at the next refresh of P39 (`plan/patches.md` 10.2). The fixtures' README corrected: the 6.9.26 `-t` set holds other
   values than its statements give (`v = 'val<2 * i + j>'` in partitions 4 to 100). Opened as draft PR #131 (label
   `dse6-split`, base the preview branch); on the integration branch the same commit squashed (`6a928e2e9f`) and the
   skill commit (`414d83b749`), then `dse-to-cc5` with this decision merged into it; `dse-to-cc5-split-fixes` and
   `dse-to-cc5-integration` at that merge. The skill (`.bob/skills/dse6-pr-sync`) needs no change of its logic: it takes
   P40 as it takes P21; its `SKILL.md` and a comment of its script name P40; mock suite unchanged, 374 checks in 32
   scenarios passing. No reader document is inexact (they describe the pin and the rollbacks validated in the lab), so
   P39 is not refreshed. `plan/patches.md` is updated (the introduction, sections 1, 2, 3 and 8).
3es. (2026-11-17) **The operator documents of the upgrade from DSE 5.1, in P39; the local SAI `aa` rollback check and
   three runbook fixes.** The owner: "in the latest PR with the docs only I don't see the upgrade from DSE 5.1 to HCD
   2.0, please check and fix". The five reader documents described the upgrade from DSE 6.8 and 6.9 only; the DSE 5.1
   series (P27 to P38) had no operator text (`plan/patches.md` 9.5, "The 5.1 runbook", planned it). Layout: a procedure
   of its own, `RUNBOOK-DSE51.md` (version 1.0, not for production), self-contained for the operator where the steps
   differ and citing `RUNBOOK.md` by anchor where a step is the same (the restore block, the service units, the lost
   node, the Paxos reads), with no reference companion (its rationale is short enough to stay inline); the four common
   documents extended: `OVERVIEW.md` a new section 5 ("The upgrade from DSE 5.1", its later sections renumbered 6 to
   11), a row of the code areas, the status and the glossary; `PREFLIGHT.md` a new section 7 (the DSE 5.1 inspection,
   its report, every code of the node mode, the aggregate, the Paxos rollback and the rollback check, what the tool does
   not check), its usage and options updated to the code; `SECURITY.md` a new section 5; `RUNBOOK.md` and
   `RUNBOOK-REFERENCE.md` a pointer for DSE 5.1 readers at the top only (no section renumbered). The texts are read from
   the code at the integration head (`8450fcb4c0`), the preflight's codes and texts extracted from `tools/dsepreflight/`
   and checked. The code cites no section of a DSE 5.1 runbook; its texts name "the procedures the upgrade documentation
   gives for a node already down" (`SchemaKeyspace`, `SchemaInspector`, `ClusterAggregate`), which `RUNBOOK-DSE51.md`
   section 6 holds under that name (anchor `s6-node-down`). Validation status, written neutrally: not run end to end
   against a DSE 5.1 cluster (no HCD 2.0 node has run with DSE 5.1 nodes; the lab cells of 9.5 were not run); what it
   rests on: P27's capture on real DSE 5.1.51 nodes, the local trial of 9.7's item 18, the unit and in-JVM tests of the
   series. Open items 91 to 95 of 9.7 and 7.2's items 27 and 28 are not decided: the documents describe today's
   behaviour (only `sstableupgrade` refuses an `oa` time past 2038, the others written as "do not run `sstablescrub`,
   `sstablesplit` or `sstableloader` on `oa` data in the mode"; the snapshot restore for the sstables of a legacy index;
   the tool's texts as they are; a JDK the launcher refuses exits 1). `tools/check-runbook-split.sh` extended: (c)
   checks the links of `RUNBOOK-DSE51.md` to `RUNBOOK.md`, to the reference and to its own anchors, the links of the
   other files to it, and its anchors unique; (g) checks it for ids; (a) leaves out `PREFLIGHT.md` section 7, which
   cites the sections of `RUNBOOK-DSE51.md`, and the name `RUNBOOK-DSE51.md` in prose; PASS against the integration
   branch and against P38. The refresh of `plan/patches.md` section 10 takes the sixth file, and its publication grep
   clears the JDK bug id `JDK-8177809`. Also in this round, approved by the owner: (A) the local check of 2026-11-16,
   DSE 6.8.65, a single node upgraded as `RUNBOOK.md` says with the pin `aa`, writes and range, row, cell and partition
   deletions, flushes and a compaction on HCD 2.0, then the rollback of section 4: DSE started on HCD 2.0's `aa` files
   with no index build (no build line in its logs; the SHA-256 of the 60 sstable and index files of the keyspace
   unchanged across DSE's start) and answered 1759 of the 1760 index queries of each of the two tables as a full scan
   (the other, `v IN (...)`, refused by DSE 6.8 as an unsupported operator, before the upgrade as after); HCD 2.0 and
   DSE answered the same to the 3502 queries compared (the 16 with a `LIMIT` and the 2 DSE refuses left out); the
   flush's one posting per partition on the text index (P40's accepted difference) did not change DSE's answers. It
   answers 10.2's item 1: the reference's Validated list and its section 2 say it (no "Not validated" entry); (B)
   `RUNBOOK.md` and the reference: section 1, "Required DSE release", says that the preflight's `DSE_RELEASE` note
   accepts every DSE 6.8 and 6.9 release (the code's intent: the runbook requires the latest patch release, 6.8.66 as of
   this version, decision 3w, and the tool does not check it, 3z kept the validation on 6.8.65), no code change; section
   4 step 5 presents the first exit 1 of `--paxos-rollback` with `system looks already restored` on a node where HCD 2.0
   wrote no `system.paxos` sstable as the expected path, the next run with `--not-restored` (`RUNBOOK-DSE51.md` and
   `PREFLIGHT.md` section 7.3 say the same for DSE 5.1); section 2 checks the pin with
   `ps -ef | grep -o '[c]assandra.sai.latest.version=[a-z]*'` (the earlier pattern also printed the empty match of the
   `grep` process itself; no other `ps | grep` in the documents); the reference's header history gains the entry. The
   P22 fix of `LIVE_UNAVAILABLE` (a separate worker) leaves `PREFLIGHT.md`'s text of it unchanged here. P39 refreshed
   with the six files (`158ff29964`, on `main` at `5141da547d`; the documents at the source in `0dbaac4515`), its commit
   subject and PR #130's title and body naming DSE 5.1, 6.8 and 6.9; `ant rat-check` 0 unknown licences. Three review
   rounds (accuracy against the code of the integration head, and the publication audit), every finding fixed: among
   them the hints DSE 5.1 keeps for upgraded nodes (9.7's item 81: reads at `ONE` stale, the hints of tables with a
   short `gc_grace_seconds` expiring before the deadline), the rollback's drop-in moved after the checks (a remedy
   restarts HCD 2.0), new paths for a node refused at its start and for a failure after the drain before HCD 2.0's first
   start, `MARKER_NOT_FOUND` allowed to remain only when HCD 2.0's logs show it never wrote the marker, the table
   compression the preflight does not check (`min_compress_ratio`, a compressor HCD 2.0 loads) checked by hand in
   section 1 item 2, the single-node Paxos warning in full, and the script's citation check of `PREFLIGHT.md` section 7
   and patch ids. Declined, with the reason: the report-only check (e) of the script extended to `RUNBOOK-DSE51.md`
   (noisy, never a gate; its texts checked by hand and by the review); the wording "its sync with the `main` code line"
   and an example timestamp of the reference, already published and approved, left as they are; the patch-id pattern
   `P[0-9]{2}` kept although it would flag a latency percentile "P99" (none in the documents). Found in the code, for
   the owner, not changed (documentation only): the aggregate's header says "DSE 6 preflight inspection" for DSE 5.1
   reports; the WARN `No DSE peers found, the mode can be dropped` in `DSE_5_1` names
   `internode_compatibility_mode NONE` only, while the flag drop also sets `storage_compatibility_mode: HCD_1` (the
   refusal of a start without it names both); the rollback check's remedy of `MARKER_NOT_FOUND` says the rest of the
   rollback applies without the check, with no condition, where the runbook now asks for HCD 2.0's logs; the read
   refusal of a DSE 5.1 node's row-level access control expression advises `UNRESTRICT ROWS` on the DSE 5.1 nodes, a
   schema change the mixed phase forbids. *Fixed (3ev), with the start refusal of a column type the mode does not write;
   the Java 8 build of the DSE 5.1 nodes stays a check by hand.* `dse-to-cc5` merged into `dse-to-cc5-integration` with
   the skill's `SKILL.md` naming the six files of P39 (mock suite unchanged, 374 checks in 32 scenarios passing);
   `dse-to-cc5-split-fixes` fast-forwarded to that merge. `plan/patches.md` is updated (section 8's P39 row, P40, 9.5,
   section 10 and 10.2).

3et. (2026-11-17) **The preflight: a node whose live state was not read is not `READY`, and DSE's `nodetool` runs
   without the tool's environment.** Found in a local run on a single DSE 6.8.65 tarball node: `dsepreflight --nodetool
   <dse home>/bin/nodetool` reported every `nodetool` command as failed (`LIVE_UNAVAILABLE`, a warning) and still ended
   `READY`, exit 0. DSE's `nodetool` had not started (`dse.in.sh: line 479: <hcd>/tools/bin/../../conf/jvm-dependent.sh:
   No such file or directory`): the caller had `CASSANDRA_CONF` exported, so the value `tools/bin/dsepreflight` gives
   it, the configuration directory of the HCD 2.0 installation, reached DSE's scripts, which take a `CASSANDRA_CONF`
   that has a `cassandra.yaml` and a `CASSANDRA_HOME` that has a `tools/lib`. The owner approved both fixes ("the
   preflight should say 'not checked' instead of READY"). (1) New node result `INCOMPLETE`, exit 3
   (`DsePreflight.EXIT_INCOMPLETE`): no blocking finding, but a `LIVE_UNAVAILABLE` finding, a command of `--nodetool`
   that failed, timed out or could not run, `gossipinfo` and `tpstats` included (kept strict: the owner may narrow it to
   the commands that feed checks). `BLOCKED` (exit 1) still wins; exits 1 and 2 keep their meaning; an unknown result
   exits 1; the result line adds `; the live state was not checked completely, see LIVE_UNAVAILABLE`. A command is
   skipped as one the release lacks (`LIVE_COMMAND_UNKNOWN`) only when it is `listpendinghints`, which DSE 6.8.65 and
   6.9.26 lack, rejected by its own words: before, any "Found unexpected parameters" counted, which `nodetool` also
   prints for an argument it does not take, so one bad `--nodetool-arg` made every command "unknown" and the node
   `READY`. Without `--nodetool` nothing changes: the files alone give the result, as the reader documents already say
   (the live state is optional), and the rollback checks of the runbook run without it on purpose. The same rule in DSE
   5.1 mode (P35's follow-up). The aggregate blocks with `NODE_INCOMPLETE` on an `INCOMPLETE` report and on a `READY`
   one with `LIVE_UNAVAILABLE`, as an earlier build of the same release wrote it; its own result stays `READY` or
   `BLOCKED`, exit 0 or 1. The report format stays 1. Exit 3 is new in the node mode only; 7.2.28 (exit 1 when
   `cassandra.in.sh` refuses the JDK, 2 recommended) is untouched and does not collide with it. (2) `LiveState` runs
   DSE's `nodetool` without `LiveState.TOOL_ENVIRONMENT`: every variable the two scripts set but `MAX_HEAP_SIZE` (set
   only when empty), that is `CASSANDRA_HOME`, `CASSANDRA_CONF`, `CLASSPATH`, `JVM_OPTS`, `JAVA_AGENT`, `JAVA`,
   `JVM_VERSION`, `JAVA_VERSION`, `JVM_VENDOR`, `JVM_ARCH`, `JVM_OPTS_FILE`, `JVM_DEP_OPTS_FILE`, `USING_JDK`,
   `cassandra_storagedir` and the scripts' loop and scratch variables (`jars_cnt`, `dir`, `dse_db_bin`, `jar`, `java`,
   `java_ver_output`, `jvmver`, `short`, `jvm`, `opt`), plus `CASSANDRA_INCLUDE` and `JAVA_OPTS`, which the owner named
   (in the run the caller's environment was set up for HCD 2.0, so giving the caller's values back would bring the bug
   back); a test reads both scripts and fails when they set a variable the list lacks. `PATH`, `JAVA_HOME` (neither
   script sets them) and the caller's other variables (`DSE_HOME`, `DSE_CONF`) stay. DSE 6.8.65's and 6.9.26's
   `nodetool` run on JDK 17, the tool's; DSE 5.1.51's refuses it, so the new option `--nodetool-java-home <dir>` gives
   DSE's `nodetool` its own Java (`JAVA_HOME`, first in its `PATH`); the Paxos rollback mode refuses it, as the other
   `nodetool` options; like them, it is ignored without `--nodetool` (for the owner: refuse the three without it?).
   Checked by hand with the built tool, the nodes stopped: the `nodetool` of DSE 6.8.65 and 6.9.26 starts and fails to
   connect, `INCOMPLETE`, exit 3; DSE 5.1.51's refuses JDK 17 and starts with a Java 8 given by `--nodetool-java-home`;
   DSE 6.8.65's, given the tool's `CASSANDRA_CONF`, fails in `dse.in.sh` as in the run. Follow-up commits: P22
   `b0da324fec`, P24 `2ee86749b2`, P25 `61c93da2d7`, P35 `a710cc2618` (its subject with ", decision 3et"); P23 to P25
   and P27 to P38 restacked (`plan/patches.md` section 2 and 9.4, each entry); for the integration branch one squashed
   commit, `984c795366`, on `67ba227b16`. Gate, green (JDK 17): at P22 `DsePreflightTest` (75) and
   `DsePreflightToolTest` (2); at P24 `ClusterAggregateTest` (38), `DsePreflightTest` (156) and `DsePreflightToolTest`
   (3); at P25 the same and `PaxosRollbackTest` (29); at P35 `Dse51PreflightTest` (33), `DsePreflightTest` (157),
   `DsePreflightToolTest` (4) and `ClusterAggregateTest` (38); at P36's first commit `Dse51PreflightTest` (43),
   `ClusterAggregateTest` (46), `DsePreflightTest` (157), `DsePreflightToolTest` (4), `PaxosRollbackTest` (29) and
   `Dse6NonCoreTracesTest` (25); at P38 and on the integration branch `DsePreflightTest` (158), `DsePreflightToolTest`
   (5), `ClusterAggregateTest` (46), `Dse51PreflightTest` (47), `Dse51RollbackInspectionTest` (29), `PaxosRollbackTest`
   (29) and `Dse51PaxosRollbackTest` (5); `ant jar` and the tests built at P23, P27 and P37
   (`Dse51RollbackInspectionTest`, 24); checkstyle and checkstyle-test at P22, P24, P25, P35, P36's first commit, P38
   and the integration branch. Three review rounds; every finding fixed but the ignored `--nodetool-java-home` without
   `--nodetool` (above) and the test counts of the restacked commits' messages (left as written, but P36's, which this
   round changed). The reader documents (`PREFLIGHT.md`, `RUNBOOK.md`, `RUNBOOK-REFERENCE.md`) are to describe the
   result `INCOMPLETE`, exit 3, `NODE_INCOMPLETE` and `--nodetool-java-home`; their texts go to the reader documents'
   round and to P39 at its next refresh. `plan/patches.md` is updated (sections 2, 4 and 9.4).
3eu. (2026-11-17) **The lab and the lab demo skill run DSE 5.1.51.** The owner asked to test the upgrade from DSE 5.1 in
   the lab, on the collector's machine: the lab and the skill made ready for it, proved locally first. The lab
   (github.com/eolivelli/dse-to-cc5-lab, `77bb4fa1e7` on its `master`, pinned here) takes a DSE 5.1 tarball beside the
   6.8 and 6.9 ones and follows `RUNBOOK-DSE51.md` (3es), with no change to a DSE 6 run: the group variables `dse_major`
   (`5.1` or `6`, from the DSE release) and `lab_dse_compat_mode` (`DSE_5_1` or `DSE_6`); the dse role's Java 8 and
   5.1's address keys, TLS refused with DSE 5.1 (not run); a secondary index in the data set in place of the SAI one;
   the tools box's cqlshrc at protocol V4 (appendix C); the canary and the check scripts on the DSE driver DSE 5.1
   bundles; `dse51-prepare.yml` (section 1 steps 1 and 4: `nodetool upgradesstables` and every live sstable at big `me`,
   a second native port refused, Thrift off and the compression, a restart) before the preflight, which flushes `system`
   too; `upgrade-cluster.yml` and `upgrade-node.yml` in `DSE_5_1` (the release family of each DSE node, Thrift off and
   `me` in the preflight, both modes, the big format, no trie version, no SAI pin, `jvm.options` kept aside, no `nodes/`
   copied, the hints files of version 1 listed, not converted); `dse51-refusals.yml` (DDL and an SAI index refused
   through an upgraded node, counted by `compatstatus`); `rollback-node-dse51.yml` (section 4: the hints for HCD 2.0
   nodes, the drain, `dsepreflight --paxos-rollback`, again with `--not-restored` when it says so, its serial reads
   through a DSE 5.1 node once every other replica is up, `dsepreflight --rollback-check`, the files it lists removed
   and kept, the restore, DSE 5.1 started and its ERROR lines reported; a node refused at its start accepted, the check
   deciding); `drop-compat.yml` in `DSE_5_1` (section 5: its record, the transaction logs on the drained node, both
   modes in one restart, the DSE 5.1 marker and records deleted). Where the lab differs from the runbook: JDK 17 is the
   package (the runbook stages an unpacked tarball, so that DSE 5.1's `java` stays the default), and the lab sets the
   node's default `java` back to the product's (Java 8 after the preflight's install, JDK 17 at the upgrade, Java 8 at a
   rollback); the per-node preflight (3a P0), the batches checks (3b, section 4 step 0) and the drop-in
   `rolled-back.conf` are not automated, as for DSE 6; the rollback runs the serial reads between its two tool runs and
   removes the files before the restore. The skill takes a `dse-5.1.51…-bin.tar.gz` (`one-dc` only) and runs blocks of
   its own in steps 6 and 7 (the preparation before the preflight and the build check of the runbook; then the first
   node alone, the checks of the mixed cluster, the rollback of that node, every node); `run-data.py` knows their plays,
   the 5.1 release and the gates of the first node's upgrade, and `lab-demo-report` labels a 5.1 run with `DSE_5_1` and
   shows the blocks a run of its source runs, and its storage modes. The HCD 2.0 tarball of the proof: the recipe of 3df
   (the HCD 2.0.9-SNAPSHOT packaging with the integration branch's db jar and `tools/bin/dsepreflight` overlaid), from
   `dse-to-cc5-integration` at `fc1d75e14d` (with 3et's preflight; the earlier runs, at `8450fcb4c0`, showed what 3et
   fixed: every DSE 5.1 report `LIVE_UNAVAILABLE`, yet `READY`, DSE 5.1's `nodetool` refusing the tool's JDK 17);
   `dse-preflight.yml` passes `--nodetool-java-home` with DSE 5.1's Java 8. The local proof (three DSE 5.1.51 VMs and a
   tools VM, small, one data center, beside other VMs of the host under their own prefix and subnet): two earlier runs
   found and fixed the lab's own faults (a fail message templated eagerly, DSE 5.1's tools refusing the JDK 17 package
   as the default `java`, a registered result overwritten by a skipped task, an unparsable task file), the second ending
   green after a rollback rerun by hand; then one run of the skill's DSE 5.1 path as written, with this lab commit (but
   for the comments, the README and two small changes the commit names) and the tarball at `fc1d75e14d`, no rerun, every
   step as expected in 46 minutes (steps 3 to 9): every preflight `READY` with its live checks run, the aggregate
   `READY`; the first node's `m2-checks.yml` 275 checks and `m3-checks.yml` 31 passed, both refusals counted; its
   rollback with 2 serial reads, the rollback check `READY`, no ERROR in DSE 5.1's log after its start, the counts at
   `ALL` unchanged; every node upgraded and gated; the flag drop and its repair; the canary 23 978 writes and reads,
   `wrong_reads=0`, no failure, `RED` only for the restarts; `run data: ok (91 records)`, the report green. Found for
   the runbook, not changed here: the command line of `RUNBOOK-DSE51.md` section 1 item 0 (and 3a P0) needs
   `--nodetool-java-home <DSE's Java 8>` since 3et; its F2 sets no `stream_entire_sstables: false` on the nodes already
   on `NONE`, which its section 3b ("Offline sstable tools") asks for while some nodes are in the mode (the lab follows
   F2: no stream runs during the flag drop); its F2 says both "If the start fails: restore `cassandra.yaml`, and report"
   and "Never start the node in `DSE_5_1` again" (the lab keeps the second). Open for the coordinator and the owner (not
   in 9.7, whose items 91 to 95 this decision leaves alone). `plan/patches.md` 9.5 records the cells the proof covers.

3ev. (2026-11-17) **The DSE 5.1 code's texts found while writing `RUNBOOK-DSE51.md` (3es), fixed; the reader
   documents brought to the preflight's `INCOMPLETE` (3et) and to the lab run of 3eu; the owner's answers to the two
   points 3et left open.** The owner, on the points 3es recorded: "fix 1 to 5; the JDK is fine as a manual check".
   Each fix is a follow-up commit, subject ", decision 3ev", on the patch that owns the code, the patches above it
   restacked:
   1. (P36) the printed cluster aggregate was headed `DSE 6 preflight inspection, cluster aggregate` whatever the
      release of its reports: it now names it, `DSE 5.1 …` when every report is of a DSE 5.1 node, `DSE 5.1 and DSE 6
      …` beside `MIXED_SOURCES`, `DSE 6 …` otherwise and without a report (not written to JSON: a reader tells a DSE
      5.1 node by its report's `dse51` section; the JSON of a DSE 6 aggregate unchanged). The other texts of the
      aggregate already named DSE 5.1's tables and remedies; checked against 3et's `NODE_INCOMPLETE`, which uses no
      header.
   2. (P31; P29 and P35 for texts of the same kind) in `DSE_5_1` the WARN `No DSE peers found, the mode can be dropped`
      named `internode_compatibility_mode NONE` only: it now says to stop the node, delete the marker and the two
      records (each with its `.tmp` file, the record of DSE 5.1's columns with its `.unreadable-<time>` copies) and
      start it set to `internode_compatibility_mode NONE with storage_compatibility_mode HCD_1`; the content of a new
      DSE 5.1 marker, two notes of the DSE 5.1 inspection (`MIXED_PHASE_MARKER`, `DSE51_SYSTEM_COLUMNS`) and, from the
      reviews, the refusal of an SAI index in `DSE_5_1` (P33: "once the upgrade is complete
      (internode_compatibility_mode NONE with storage_compatibility_mode HCD_1 on every node)") say the same. DSE 6's
      texts unchanged, among them the two texts of the grants that `DSE_5_1` shares with `DSE_6` and that name the end
      state only.
   3. (P37) the rollback check's `MARKER_NOT_FOUND` remedy let the rest of the rollback go on without the check,
      unconditionally. It now carries the runbook's condition, made positive: HCD 2.0's logs since DSE 5.1's drain
      show its start refused with no line `Wrote the DSE 5.1 upgrade marker`, `Unable to write the DSE 5.1 upgrade
      marker` or `Failed to run startup check post-action on` before it; after the second or third, the marker is
      created by hand; otherwise DSE 5.1 is never started and the upgrade owner is told. The tool does not read the
      logs (their directory is HCD 2.0's), but checks what its files tell: a replayed DSE 5.1 segment, or the record
      `dse51-system-columns`, which HCD 2.0 writes after its startup checks (a post-action of which writes the marker)
      and every rollback removes, show a start past them (not `dse51-peers-seen`, which a rollback keeps), and
      the remedy then leaves the logs out (the marker by hand); a segment HCD 2.0 wrote or replayed shows that it
      started (*since 3fp, with the replayed segments deleted: the record alone, and a segment HCD 2.0 wrote*), and
      since its commit log creates every directory first, a missing metadata directory is then not HCD 2.0's; a commit
      log not read is said. The quoted words come from `DseUpgradeMarker.writtenText` and `notWrittenText` and
      `StartupChecks.POST_ACTION_FAILED`, which the start now logs with (output unchanged, DSE 6 included).
   4. (P33) the refusal of a read carrying DSE 5.1's row-level access control expression (kind 4) advised `UNRESTRICT
      ROWS` on the DSE 5.1 nodes, a schema change the mixed phase forbids: it now says to upgrade no further node and
      report, the restriction removed on DSE 5.1 only once every upgraded node is rolled back (as before the upgrade:
      for a table `UNRESTRICT ROWS` then the `REVOKE`s, for a view the grants revoked and the view created again,
      never `UNRESTRICT ROWS` on it). The reviews found the same unconditional advice in the other `DSE_5_1` remedies
      that roll a node back, now conditioned the same way ("if no other node runs this software, …; otherwise, in the
      mixed phase, which makes no schema or grant change …, upgrade no further node and report to the upgrade owner"):
      the access control check's refusal and periodic ERROR (which also asked for a `REVOKE` it then forbade), the
      refusal of a DSE Search index, and the refusal of the features outside DSE core when its remedies include a
      schema change (restarting peers as plain Cassandra nodes and deleting `solr.data` stay unconditional). DSE 6's
      texts unchanged. `MIXED_PHASE_MARKER` names `dse51-peers-seen` among the files to delete too.
   5. (P34 for the text, P36 for a new preflight check) the start refused for a column of a type the mode does not
      write named the flag drop as its only remedy and said the rollback was no longer possible. Where such a column
      can come from (the analysis): a statement in the mode refuses it; a node in the mode applies no schema change
      that carries one, pushed or pulled; a node that ran outside the mode is refused first by the check of the files
      it wrote; the refusal comes after the schema load and before the commit log replay. So the column came with DSE
      5.1's schema (a type of a class both products load, such as a custom type: DSE 5.1 reads it, so the texts now say
      "a type this software does not write for DSE 5.1" rather than "DSE 5.1 cannot read"), the last node of the
      upgrade included, or from a run of this node outside the mode (its flag drop undone). The refusal gives a remedy
      for each: keep the mode, roll back, drop the column on DSE 5.1 before the first node (in the mixed phase, report);
      or, once no node runs DSE 5.1, the flag drop again. The smallest fix that leaves a safe path: the text, and the
      preflight check that keeps the first case from reaching a node, `COLUMN_TYPE` (blocking, the rule of the start
      check on the tables and views the DSE 5.1 inspection builds; a type HCD 2.0 cannot load, and a view whose base
      table it cannot load, stay `UNLOADABLE_TABLE`'s), named by the Schema step. Not checked, for the owner: the
      refusal comes after the start's first write of the local node's metadata, so the rollback check may see that
      write in the commit log (`COMMITLOG_UNFLUSHED`), in which case the runbook stops and reports; moving the check
      before that write would need the column types read from the rows of `system_schema`.
   6. The Java 8 build of the DSE 5.1 nodes stays a check by hand (the owner).
   Not changed, with the reason: the order "UNRESTRICT ROWS, then REVOKE" of the kind-4 text, the procedure's order,
   where the start refusal lists the remedies as a set; the key of the count of the refused statements in `nodetool
   compatstatus` (`schema change with a column type DSE 5.1 does not read`), kept as a key.
   The commits, each on its owning patch, the patches above restacked (heads before → after, pushed with
   `--force-with-lease` on the heads of the push of 3et): P29 `88a0e31bea` → `2994918c1b`, P30 `531dd5dda4` →
   `a6fa731c82`, P31 `545a144c2c` → `c4b89f98af`, P32 `adccd44342` → `35f977bf9b`, P33 `4ca723f2ec` → `b39acdb618`, P34
   `d522c677e2` → `b5d69c7676`, P35 `a710cc2618` → `7371bcc97a`, P36 `483c09b065` → `7288d70512`, P37 `ad08121ce4` →
   `3e14c94334`, P38 `678dfd9484` → `cc078f9964`; the follow-up is the head of its owning branch, but on P36, whose two
   follow-ups are `e3f28aef33` (item 1) and its head (item 5); each branch keeps its commit count plus its follow-ups,
   every PR open, draft, on its base. The restack's conflicts, resolved by hand: P33's tests (the lines of the offline
   markers exist only from P35), P34 (`PREFLIGHT_CODE` and its words are P36's), P35's base commit (the suffix of the
   non-core texts in `Dse6NonCoreTracesTest`) and its follow-up, P36's second follow-up (`Dse51ColumnTypes` and its
   test, taken from the squashed result), P37's base commit (`Dse51NodeInspector`'s `MIXED_PHASE_MARKER` and
   `Dse51PreflightTest`); the range-diffs show only the follow-ups and context lines, and P38's diff from its old head
   equals the integration port's. The integration branch: one commit, `e067c0cd46` on `24778aa3a2`, the sum of the
   follow-ups, then `dse-to-cc5` with these records merged into it, `dse-to-cc5-integration` and
   `dse-to-cc5-split-fixes` both at that merge. Gate, JDK 17: `ant jar` at P25 and P27 and at every rebuilt branch; at
   P29 `Dse51StartupChecksTest` (14) and `Dse6StartupChecksTest` (38); at P31 `Dse51PeersTest` (9); at P33
   `Dse51RlacExpressionTest` (6), `Dse6AccessControlCheckTest` (41), `Dse6NonCoreTracesTest` (25),
   `Dse6IndexClassesTest` (8), `Dse6SchemaFreezeTest` (8); at P34 `Dse51ColumnTypesTest` (11), `SerializationHeaderTest`
   (11), `Dse51ModeConfigTest` (16) and the in-JVM `Dse51CompressorsStartupTest` (5); at P35 `Dse51PreflightTest` (33);
   at P36 `ClusterAggregateTest` (47), `Dse51PreflightTest` (47), `DsePreflightTest` (158), `Dse51ColumnTypesTest` (11)
   and the in-JVM test; at P37 `Dse51RollbackInspectionTest` (24), `Dse51StartupChecksTest` (24),
   `Dse6StartupChecksTest` (38); at P38 and on the integration commit every class above (`Dse6NonCoreTracesTest` 26,
   `Dse51PreflightTest` 48, `DsePreflightTest` 159, `Dse51RollbackInspectionTest` 29, `Dse51ModeConfigTest` 18) and the
   in-JVM test, with checkstyle and checkstyle-test, all green; `Dse6SchemaFreezeTest` failed once in that run at P33,
   P38 and the integration commit ("Unable to gossip with any peers" in its class setup, before any test) and passed
   when rerun alone at the three heads; after the last review's javadoc change of P33's test, `Dse6NonCoreTracesTest`
   (25, 26, 26), checkstyle and checkstyle-test again green at the three heads. Ten review rounds (seven of the code and
   the restack, three of the documents); every finding fixed but four, answered: the integration merge and the heads
   above, recorded as pushed, pushed in the same push as these records; the kind-4 order (above); the periodic ERROR
   that names the rollback for its grants and again for its tables (one sentence per kind, kept); the
   `MIXED_PHASE_MARKER` note that names the two records but not their `.tmp` and `.unreadable` copies, which the
   neighbouring `DSE51_SYSTEM_COLUMNS` note lists (the split kept). The reader documents: `RUNBOOK-DSE51.md` (appendix
   A's texts as the code now writes them, `COLUMN_TYPE` in section 1 item 2 and in the table of section 7),
   `PREFLIGHT.md` (section 7: `COLUMN_TYPE`, `MARKER_NOT_FOUND`, the aggregate's header), and the texts of 3et
   (`INCOMPLETE`, exit 3, `NODE_INCOMPLETE`, `--nodetool-java-home`, the P22 to P24 texts) in `PREFLIGHT.md`,
   `RUNBOOK.md` and `RUNBOOK-REFERENCE.md`, with their DSE 5.1 counterparts, each checked against the code of the new
   heads; P39 refreshed with them (section 10).
   Two additions the coordinator asked for, in the reader documents: the flag drop is a rolling restart, the mode being
   read only at a node's start (`OVERVIEW.md` phase 4, `RUNBOOK.md`, `RUNBOOK-REFERENCE.md` and `RUNBOOK-DSE51.md`
   section 5); no performance claim (`OVERVIEW.md`'s limits: no parity measured or claimed with DSE 6.8, 6.9 or 5.1, the
   workload to benchmark on HCD 2.0, with the settings that stay after the flag drop, before the upgrade). From the
   review of the documents: 3a P0 passes on `READY` only (an `INCOMPLETE` report is fixed and the tool run again), in
   the three runbooks. Left as it was: the documents' "not run end to end" for the upgrade from DSE 5.1; the lab run of
   3eu, which left that status open for the coordinator and the owner, is not taken as that validation here; only the
   clause that no HCD 2.0 node had run in a cluster with DSE 5.1 nodes, which that run made untrue, is dropped
   (`OVERVIEW.md`, `RUNBOOK-DSE51.md`). `RUNBOOK-REFERENCE.md`'s header history records the changes of `RUNBOOK.md`. The
   "Not validated" list of `RUNBOOK-DSE51.md` is kept as it is, for the same reason, although the runbook's fixes from
   that run name the preflight and the flag drop it ran.
   The findings of the lab run of 3eu, fixed in `RUNBOOK-DSE51.md`: (1) the preflight of section 1 item 0 and of 3a P0
   needs `--nodetool-java-home <DSE's Java 8>` (without it, `INCOMPLETE`, exit 3); (2) the `stream_entire_sstables:
   false` of 3b dropped: nodes in the mode and without it meet only during the flag drop, which streams nothing between
   them, the setting kept for an `sstableloader` into a node still in the mode; (3) F2's start that fails: leave the
   node stopped with `NONE` and `HCD_1`, never back to `DSE_5_1` (the deletions are done), and report; (4) the staging:
   JDK 17 as a tarball or as a package, as long as DSE 5.1, its tools and its `nodetool` keep DSE's Java 8 as their
   `java`.
   The answers of the owner to the two points 3et left open: `--nodetool-java-home`, `--nodetool-arg` and
   `--nodetool-timeout` without `--nodetool` stay silently ignored; `INCOMPLETE` stays strict (a failure of any live
   command, `gossipinfo` and `tpstats` included). No code change for either.
3ew. (2026-11-18) **The branch layout of the series: a feature branch, an integration branch, the project's branches
   kept private.** The owner decided a new layout of the branches of HCD-608, in six points:
   1. `HCD-608-integration` on `eolivelli/cassandra`, the former code-only view (`dse-to-cc5-code-only`, renamed; its
      fork PR #45 closed by the rename), rebuilt with every patch, reviewed or not, for end-to-end tests: three commits
      on `b8bdd16490` (production code, tests, the operator documents; head `24c7612508`), draft fork PR #132 against
      `main` with the label `dse6-split`. A generated branch, force-pushed at each refresh and never merged; the skill
      mirrors it to `datastax/cassandra` with the same name and a draft PR against `main`.
   2. `HCD-608-dse-to-hcd2-feat` on `eolivelli/cassandra`, created at `origin/main` `26b505b7b1`: the feature branch.
      Every reviewed patch is merged into it; it grows until it has the same tree as the integration branch. A PR from
      it against `main` is kept open and synced by the skill on both repositories. GitHub refuses a PR with no
      commits, so that PR can be opened only once the first patch is merged: until then the skill reports it as not
      yet possible (the branch level with `main`), and opens both PRs (drafts, title `HCD-608: DSE 6.8/6.9 and DSE
      5.1 to HCD 2.0 in-place upgrade`, a short public body) in the first plan after the first merge.
   3. Every PR of the series whose base was `main` now has base the feature branch: on the fork #77 (P01), #94 (the
      preview) and #130 (P39), retargeted by the owner the same day; the PRs above them stay stacked on their parent
      branches. On `datastax/cassandra` the teammates review a PR, iterate on it, and merge it into the feature
      branch; in the very end the feature branch is merged into `main`. The origin PRs still on `main` (P01's #2736,
      the preview's #2754, P39's #2807, and any other the skill's status finds) are moved to the feature branch by the
      skill's plan, a base change through the API after the consent, no close and reopen, the review comments kept.
   4. Both `HCD-608-*` branches are rebased onto `origin/main` now and then, on demand: the integration branch at a
      refresh, the feature branch only on the owner's explicit request; so both can be force-pushed.
   5. The branches this project's runs and skills use (`dse-to-cc5`, `dse-to-cc5-integration`,
      `dse-to-cc5-split-fixes`, any `dse-to-cc5*`) stay on `eolivelli/cassandra` only: the skill never pushes them to
      `datastax/cassandra`, says so in its "never does" section, and refuses any head or base matching `dse-to-cc5*`.
   6. `HISTORY.md` stays deleted (3ea) and is never tracked again; its last copy outside the project's own branches, on
      the old code-only branch, went with the rebuild of point 1 (older stage branches of the project may still hold
      it). `AGENTS.md` still names it among the files not to edit; it stays as it is (decision 3r).
   The direction rule of the feature branch, which the skill enforces: the skill creates it on `datastax/cassandra`
   once, at the commit the fork has, and only when that commit is in `origin/main` (nothing new is published); from then
   on the merges happen on `datastax/cassandra`, so origin leads and the fork follows by fast-forward only; the fork may
   lead only while its branch holds nothing but commits of `origin/main` (a move onto a newer `main` before any merge, a
   fast-forward too). A rebase onto `main` (point 4) is made by the owner on one side, and the two branches then differ:
   the skill stops until the owner says which side leads (`--feat-leader eolivelli` or `origin`), then checks that the
   leader contains the current `origin/main` and holds the same commits on top of it as the other side (by author and
   subject, in order; a merge made meanwhile on one side stops it), and force-pushes it to the other side with a lease;
   anything else is a stop. A PR on the feature branch that still holds a commit of the old one after such a rebase is
   for the owner to restack. The skill change, on `dse-to-cc5-integration` where the skill lives: `ef85f8c0e7`, "Teach
   the dse6-pr-sync Bob skill the HCD-608 branch layout" (`plan/patches.md` section 4 has what it does); its mock suite
   513 checks in 43 scenarios, all passing (374 in 32 before). `plan/patches.md` is updated (its introduction, sections
   1.7, 4, 5, 6, 7.2's question 5, 8 and 10).
3ex. (2026-11-18) **The series restacked on `main` 26b505b7b1, the integration branch synced with it, the memtable pin
   moved to the lab, the upgrade from DSE 5.1 run end to end.**
   1. The restack (made before this batch): restacked on `main` at 26b505b7b1 (the owner asked for it). The feature
      branch `HCD-608-dse-to-hcd2-feat` is at that commit and is the base of P01 (#77), the preview (#94) and P39
      (#130). P01 to P26 moved from `b8bdd16490` (35 commits of `main`), and P39 and the preview from `5141da547d`. The
      preview was rebuilt as `3b6e9a1d4d`: merges of P17, P18 and P26 with the same messages. P21 to P25, P40 and the
      DSE 5.1 series were rebased on it. Every PR keeps its own commits. The conflicts of 3eo now fall in the patches
      and were resolved as there: P10's first commit (imports of `BlockingPartitionRepair`; `ColumnFilterTest`), P16
      (`CassandraDaemon`, `Instance` imports), P17 (`Instance` imports), P20's first commit (imports of `ColumnFilter`
      and `RowFilter`), and the merge of P26 into the preview (`DseViewHiddenColumnCatalog` javadoc). P10 gained a third
      commit, test-only: since CNDB-19679 a read whose restrictions no row satisfies is answered at the coordinator
      before the read guard, neither refused nor counted, while an OR that keeps a satisfiable condition beside the
      empty branches is still refused; `Dse6ReadGuardTest` pins it. Tips: P38 `b6de168e02`, P21 `bc5f938dd7`, P40
      `d0decd13d6`, P39 `c8a38d6e7c` (before its refresh below), the preview `3b6e9a1d4d`, P10 `b476814347`
      (`plan/patches.md` section 4).
   2. The memtable pin out of the code (the owner: "we can remove the memtable pin entirely from the code, it's
      important only for when we run tests in the lab"): on the integration branch `ab842381e1` takes
      `conf/cassandra.yaml`, `conf/cassandra_latest.yaml`, `test/conf/latest_diff.yaml` and `MixedModeReadWriteTest`
      (without `readsAndWritesAcrossVersionsWithTrieMemtableStage2`) from the series, byte for byte, and deletes
      `DefaultMemtableConfigurationTest`; `plan/gate-3ch-unit-classes.txt` drops that class (75 classes). The lab
      (`eolivelli/dse-to-cc5-lab`, branch `dse51`, from `77bb4fa`) keeps the memtable it ran: `19ba595` writes
      `memtable.configurations.default.inherits: trie_stage2`, with the `trie_stage2` configuration, into every
      `cassandra.yaml` its cc5 role renders (a standalone cluster, the upgrade of a DSE 6 or DSE 5.1 node; the flag
      drop, `cc5-build-update.yml` and `internode-tls-apply.yml` keep the file), asserted after rendering (the value
      must name a configuration other than `default`), its README saying so (the HCD 2.0 product tarball already runs
      `TrieMemtableStage2` under the name `trie`, to which the role adds `trie_stage2`); `aec3483` makes the DSE 5.1
      rollback's report print `hints pending for HCD 2.0 nodes that are up: <addresses>; down: <addresses>`, an empty
      list as `none`, in place of the two raw summary lines (`unknown` without them, each value read from its own line).
      Checked with `ansible-playbook --syntax-check` and local renders (the merge on the `cassandra.yaml` of an apache
      and of an HCD 2.0 tarball, the assertion, the report's message in five cases); not run on the lab's VMs, so lab
      runs should behave as before but have not shown it yet. The submodule is at `aec3483`. No lab skill or lab
      document stated the pin.
   3. The sync of the integration branch with `main` 26b505b7b1, merged into it directly (the earlier syncs' line,
      `dse-to-cc5-s14-multidc`, ended with the split), with the identity of the earlier syncs' merges: `651282a1e5` (35
      commits, among them CNDB-19930, CNDB-19931, CNDB-19679 and HCD-638). Its seven conflicts fall where the restack
      resolved the same places (P10, P16, P17, P20, and P38's first commit for the imports of `HintsServiceTest`), each
      resolved with the series' content: the imports of `BlockingPartitionRepair`, `ColumnFilter`, `RowFilter`,
      `Instance` and `HintsServiceTest`; `ColumnFilterTest` keeping CNDB-19930's tests before the pre-4.0 layout tests;
      `CassandraDaemon.setup` (and `Instance`) running the DSE access-control check before
      `NodeToolServerExtensions.setupAll`. Then `5c8338e1bc`, the port of P10's third commit. Acceptance: the union of
      the series (P38's tip merged with P21, P40 and P39, never pushed) against the integration tree, the private paths
      left out, differs only in the six files of the guard wording (`plan/patches.md` 7.2.29, for the owner) and the
      `bdp/` lines of `.gitignore`. Open, raised by the review: CNDB-19930 makes a coordinator send, while any peer
      gossips a release below 5.0 (every DSE peer does), the column filter that fetches every static column, the form
      Cassandra 3.0 sends and DSE reads; no test with a gossiped DSE peer pins those bytes at version 11 (a test would
      go into P10 or P20 first, then here; not written). And two of `Dse6ReadGuardTest`'s new reads (`v > 5 AND v < 3`,
      `v >= 4 AND v <= 4 AND v != 4`) would not be refused by the guard anyway, so only the map entry and the OR of
      empty branches discriminate (a comment or their removal goes into P10 first; not done here, the file equal to
      P10's).
   4. The upgrade from DSE 5.1 has run end to end twice, on two machines, on a three-node, single-data-center lab
      cluster with DSE 5.1.51 (3eu's local proof and the collector's run): upgrade, the checks of the mixed phase, the
      rollback of the first node to DSE 5.1 (while no other node ran HCD 2.0), the full upgrade, the flag drop and the
      repairs; data unchanged, no failed or wrong read or write. The collector's green run on 2026-11-18: three nodes,
      one data center, lab at `77bb4fa`, 49 minutes, canary writes=21744 reads=21744 with 0 failures and 0 wrong reads,
      only coordinator-unavailable counts from the restarts; the rollback clean, 0 ERROR lines; two earlier attempts
      failed on host networking. The reader documents (`dse-to-cc5` `79fd025217`) now say so, worded as the DSE 6
      status: `RUNBOOK-DSE51.md`'s header (what was run is in the Validated list; the build row's development builds;
      one data center validated), its Validated list (the whole procedure, run end to end twice, each time on a test
      cluster of three DSE 5.1.51 nodes in one data center, without internode TLS, on a small data set, with what the
      checks covered), its Not validated list (several data centers, more than three nodes and larger data, internode
      TLS and compression between the products, the hints HCD 2.0 writes for DSE 5.1 nodes, the rollback while other
      nodes run HCD 2.0 and the other rollback cases, section 4 step 0 and step 6's serial reads, the refusals at the
      start, other drivers and `cqlsh`), section 0, section 3b step 4, and section 4 (the single-node rollback not
      validated; step 6 validated for the first node upgraded, but for the drop-in `rolled-back.conf` and the serial
      reads after DSE 5.1's start); `OVERVIEW.md`'s section 5, limits and status. Also: the read guard's `a nested group
      of conditions in the WHERE clause` in A.8 of `RUNBOOK-REFERENCE.md` and `RUNBOOK.md` (the list otherwise complete
      against `DseReadGuard`), with a line of the reference's header history; `RUNBOOK-DSE51.md` says the refusal text
      starts `DSE 5.1 compatibility mode:`. `check-runbook-split.sh` PASS against the integration branch and P38; the
      links and the publication grep clean. P39 refreshed, `2e79f0eeba` on 26b505b7b1, its message's RUNBOOK-DSE51.md
      bullet now "run end to end on a test cluster of one data center"; `ant rat-check` 0 unknown licences.
   5. `HCD-608-integration` rebuilt on 26b505b7b1 (the merge base of the synced integration branch with `main`):
      `2a20e23d62`, `2cb890df8c`, `80a08408a9`; its tree against the union of the series with the new P39 differs only
      in the six files of the guard wording; draft PR #132's body updated.
   Gate (JDK 17) on the integration head: `ant realclean`, `ant jar`, checkstyle and checkstyle-test; `ColumnFilterTest`
   (27), `RowFilterTest` (4), `Dse6ReadGuardTest` (12), `DseViewWireFormatTest` (18), `Dse6AccessControlCheckTest` (41),
   `BlockingReadRepairTest` (14), `HintsServiceTest` (21); in-JVM `MixedModeReadWriteTest` (1),
   `Dse6AccessControlMixedTest` (1), `Dse6ModeSmokeTest` (2), `NodeToolExtensionDistributedTest` (2); all green, the
   tests now on the product's default memtable, none failing because of it. Reviews of the integration changes, the
   documents and the lab, two rounds each for the documents and the lab: every finding fixed but those recorded as open
   above and in `plan/patches.md`, and the short lines of `README.md`'s long paragraph, kept to avoid reflowing it.
   `plan/patches.md` is updated (sections 1.7, 4, 5, 7.2, 8 and 10); `README.md` notes the pin's removal, fork PR #45
   closed by the rename and replaced by #132, and `RUNBOOK-DSE51.md`'s status.
3ey. (2026-11-19) **P02's review answered: the trie index format version that DSE_6 sets is logged, `DseCompat` cites
   the fixtures that exist; the series restacked on it.** The reviewer of the public PRs approved P01 without comments
   and P02 with two, both taken:
   1. "nit: would be nice to have a log here", on the silent `setString` of `cassandra.trie_index_format_version` in
      `DatabaseDescriptor.applyDse6SSTableOutput` (reached from `applyInternodeCompatibilityMode`). The mode now logs
      `internode_compatibility_mode DSE_6 sets cassandra.trie_index_format_version=bb, which was not set: DSE 6 cannot
      read newer trie indexes` (the key from `getKey()`), at INFO on every path, the node included: it is the expected
      case and asks nothing of the operator, and on the node the mode itself is announced with a WARN once the
      version is verified (`verifyDse6SSTableFormat`). The tools print WARN and above only (`conf/logback-tools.xml`),
      so the output of the sstable tools, `nodetool` and `dsepreflight` does not change. The three
      `InternodeCompatibilityMode*Test` classes, which already capture the log, assert the line, and
      `InternodeCompatibilityModeTest` its absence when the property is already set. The DSE_5_1 mode (P28) sets no trie version (it writes big) and logs what it forces, so
      no follow-up in the DSE 5.1 series.
   2. The javadoc of `DseCompat.isDse6ReleaseVersion` cited `system-local.json`, `nodes-local.json` and
      `nodetool-gossipinfo.txt` under `test/data/dse-compat`, which never existed; it now cites DSE's node metadata
      files `nodes/dse-6.8.65/local` and `nodes/dse-6.9.26/local`, and `gossip/dse-6.9.26/gossipinfo.txt`, which hold
      `4.0.0.6865` and `4.0.0.6926`. A sweep of every fixture path cited in `src/`, `test/unit`, `test/distributed`
      and the fixtures' README at the tips of P38, P21 and P40 found no other dangling fixture reference; the README
      (P01, approved, unchanged) cites for provenance the capture files of `docs/dse-to-cc5/collect/`, which are
      outside the series' tree by design.
   One follow-up commit on P02, `4963686d29` (IBM identity); every branch above it restacked bottom-up without a
   conflict, `git range-diff` "=" for every commit but P02's new one; the preview rebuilt as `7f241c6b4a` (merges of
   P17, P18 and P26, the same messages; the merge of P26 conflicts as before on the javadoc of
   `DseViewHiddenColumnCatalog`, resolved with the preview's content), its tree the old one plus P02's change; P21 to
   P25, P40 and the DSE 5.1 series rebased on it. P01, P39 and P00 do not move. New tips: P38 `1ce2f00ae1`, P21
   `cba6e65aa9`, P40 `796f5b3ae8` (every head in `plan/patches.md` section 4). The port: `2e5e5b6655` on the
   integration branch, the five files equal to P38's. Acceptance: the union of the series (P38's tip merged with P21,
   P40 and P39) against the integration tree, the private paths left out, differs only in the six files of the guard
   wording (`plan/patches.md` 7.2.29) and the `bdp/` lines of `.gitignore`. `HCD-608-integration` rebuilt on
   26b505b7b1: `23e981e03f`, `e9f3beb270`, `855e8bf6a6`, the old view plus the change. Gate (JDK 17): at P02's tip
   `ant jar`, checkstyle and checkstyle-test, `InternodeCompatibilityModeTest` (21),
   `InternodeCompatibilityModeToolTest` (1), `InternodeCompatibilityModeClientTest` (1),
   `Dse6TrieVersionInitialisedEarlyTest` (1), `DatabaseDescriptorRefTest` (1), `DseCompatTest` (7), in-JVM
   `Dse6ModeSmokeTest` (2, its node logging the line); the same at P38's tip (`ant jar`, checkstyle; `DseCompatTest`
   17 there) and on the integration branch (`ant jar`), the tests run before the last review round, which changed a
   code comment and the messages only, then `ant jar` (and checkstyle at P02 and P38) again on the final heads; the
   view's commit 1 builds the production jars alone. Two review rounds of the follow-up and the port, six findings
   each: the wording of the line, the commit messages (the tools' WARN, the tests' claims, the gating statements),
   the code comment, a test comment and the tests the port names fixed; the reader documents' list of the lines a
   DSE_6 start logs (A.1 of `RUNBOOK-REFERENCE.md`) not extended, since it lists WARN lines and the reader documents
   are not changed by this batch: open for the owner, an INFO line not listed there.
   `plan/patches.md` is updated (sections 4 and 8).
3ez. (2026-11-19) **P01 merged into the feature branch; the series restacked on it; the six files of the guard wording
   and the two P10 test follow-ups brought into the series.**
   1. P01 was merged on `datastax/cassandra` (#2736, squash `f35b4ce568` on `HCD-608-dse-to-hcd2-feat`, `main`
      26b505b7b1 plus that commit; its tree equals P01's `541ed87259`). The fork's feature branch was fast-forwarded to
      it (no force). P02 was rebased onto it without P01's commit (`git rebase --onto f35b4ce568 541ed87259`), every
      branch above it bottom-up, the preview rebuilt on it with the merges of P17, P18 and P26 (the same messages, the
      IBM identity, the conflict of P26's merge on the javadoc of `DseViewHiddenColumnCatalog` resolved with the
      preview's content), P21 to P25, P40 and the DSE 5.1 series on it, P39 onto `f35b4ce568` too; `git range-diff`
      "=" for every commit but the new ones and P31's (below). Fork PR #78 has base the feature branch since; #77 is
      closed on the fork (its origin PR merged, labelled on both sides), its branch `dse6/p01-fixtures` kept. The
      origin side is the sync skill's: its next plan restacks every origin PR above P01 and opens the feature branch's
      PRs against `main` on both repositories (with the fast-forward of the fork's `main`).
   2. The six files of the guard wording (`plan/patches.md` 7.2.29; the owner: "do it"): every hunk needs P15's guards
      (the repair refusal, the schema freeze, the refusal of import and of a fresh start in the mode), and P15 is a
      sibling of P19 and P20, which own the files. The first patch with both under it, below the DSE 5.1 patches that
      extend the same ERROR, is P22: a follow-up commit there, `c28a5b8d3e`, takes the integration branch's wording of
      `BatchlogManager` (the ERROR about a kept batch ends, in `DSE_6`, "(once the DSE 6 upgrade is finished: repair
      is refused while it is in progress)"), `DseBatchlogReplayTest`, `DsePaxosStateTest` (in `DSE_6` each repair form,
      `--paxos-only`, `-full`, incremental, asserted refused with "repair is refused while the DSE 6 upgrade is in
      progress (internode_compatibility_mode: DSE_6", the remedy, and counted on its node; the remedy and the count
      added by the review, and ported), `DseBatchlogStateTest`, `DseViewWireFormatTest` and `DsePaxosRowsTest`. P31's
      first commit conflicts with it on `repairWhen` and was resolved to the integration branch's line
      (`DseCompat.source()`, the repair refused in `DSE_5_1` too). The review found the DSE 5.1 ending of that ERROR
      asserted nowhere: P31's follow-up `56e3822fc0` (`DseBatchlogReplayTest.repairWhen()` knows `DSE_5_1`, and
      `aBatchStoredBeforeCassandra30IsKeptNotDecoded` asserts the end of the ERROR in every mode). The fork PR bodies
      of P19 (#93) and P15 (#95) now name P22 (#99) as the patch that restores the texts, and #99's body has a section
      for its fifth commit.
   3. The two P10 test follow-ups (3ex, open; the owner: "do it"), one commit on P10, `3e0a6f190c`:
      `ColumnFilterTest.pre40LayoutOfAStaticSelectionWithDse6Peers` pins, with the minimum version 4.0.0.6865 in
      `DSE_6`, the bytes at version 11 of the filter CNDB-19930 sends for a selection of a static column (`*/[s1]`):
      `03 02 027331 027332 03 0c45736361706564204e616d65 027631 027632 01 027331 00`, from the Cassandra 3.0.14 layout
      (header `FETCH_ALL_REGULARS | HAS_QUERIED`, no `FETCH_ALL_STATICS` below 4.0; the fetched columns, every column
      of the table, then the queried ones; statics then regulars; vint counts and vint-length names; simple columns
      before complex ones, then by name); read back at 11 they give the same filter; with the mode off 11 keeps the
      4.0 layout (`0x0b`). No fixture under `test/data/dse-compat` holds such a filter (the only captured read
      messages, DSE 5.1's `messages/dse-5.1.51/rlac-read.txt`, carry a wildcard filter, header `01` and the fetched
      columns, the same layout). Found by the review and left open: a DSE 6 replica, unlike Cassandra 3.0.14 and HCD
      1.2, takes every static column as queried for that header (A33, item 3), so its answer to such a selection holds
      the other static columns too; whether that makes digests differ between a DSE replica and an HCD 2.0 replica
      (extra data reads, read repair, no wrong result) is for a lab check (7.2.30). `Dse6ReadGuardTest`: the two empty
      reads that carried nothing the guard refuses (`v > 5 AND v < 3`, `v >= 4 AND v <= 4 AND v != 4`) now carry GROUP
      BY with a selector function, each followed by a satisfiable control that is refused and counted; the map entry
      and the OR of empty branches got the same control.
   4. The integration branch: `8a842c583e` ports the three follow-ups' test changes (P10's two files, P22's review
      addition to `DsePaxosStateTest`, P31's `DseBatchlogReplayTest`); the six files needed no port. Acceptance: the
      union of the series (P38's tip `5967c603da` merged with P21, P40 and P39) against the integration tree, outside
      the private paths, differs only in the `bdp/` lines of `.gitignore`: 7.2.29 is closed. `HCD-608-integration`
      rebuilt on 26b505b7b1 (below in `plan/patches.md` section 4).
   Gate (JDK 17): `ant jar` at P02, P10, P22, P21, P40, the preview and P38; checkstyle and checkstyle-test at P10, P22
   and P38; `ant rat-check` at P39; at P10 `ColumnFilterTest` (27) and `Dse6ReadGuardTest` (10); at P22
   `DseBatchlogReplayTest` (24), `DseViewWireFormatTest` (17), `DsePaxosRowsTest` (17), in-JVM `DseBatchlogStateTest`
   (2) and `DsePaxosStateTest` (3); at P31 `DseBatchlogReplayTest` (28); at P38's tip and on the integration branch
   `ColumnFilterTest` (28), `Dse6ReadGuardTest` (12), `DseBatchlogReplayTest` (28), `DseViewWireFormatTest` (18),
   `DsePaxosRowsTest` (19), in-JVM `DseBatchlogStateTest` (2), `DsePaxosStateTest` (3); all green. Two review
   rounds each of P10's follow-up and of P22's, P31's and the port: every finding fixed, but one left as it is (P31's
   first commit message says `DseViewWireFormatTest.rowsOfTheDseFixtureGoBackToDseAsDseWroteThem` fails on its base,
   no longer true since 3eo; the commit's message records its time and #117's body has the update).
   `plan/patches.md` is updated (sections 1.8, 4, 5, 7.1, 7.2 and 8).

3fa. (2026-11-19) **A lab check of the static column digests between DSE 6 and HCD 2.0 replicas (7.2.30), added, not
   run yet.** The owner: "let's do the lab check". The lab (`70d9717f93` on its branch `dse51`, pinned here) has
   `static-digest-check.yml` and its script `files/static_digest.py`, on the mechanism of the M2/M3 checks
   (`tasks/mixed-check.yml`, the canary's coordinators and credentials, the output in `captures/<tag>/`):
   1. The table `lab.statics` (`id int` partition key, `ck text` clustering, `s1 int` and `s2 int` static, `v text`)
      in the data set, created before the first node like `lab.scratch` (DDL is frozen in the mixed phase), not
      counted by `verify.yml`. Each run writes three partitions at `ALL`, each with two clustering rows: `s1` and `s2`
      set, `s2` never written, `s2` deleted (a cell tombstone); they are deleted at the end.
   2. Five read shapes per partition, through every node at `QUORUM` and `ALL`, each read traced and repeated
      (`static_digest_reps`, default 2): three that select some of the statics, with the header `0x03` and some
      statics queried (`*/[s1]`, the shape of `ColumnFilterTest.pre40LayoutOfAStaticSelectionWithDse6Peers`, for
      `SELECT s1` and `SELECT DISTINCT id, s1`; `*/[s1 v]` for the regular-row read `SELECT ck, v, s1`), and two
      controls that select every static column (`SELECT *`, `SELECT s1, s2`), where DSE's substitution (A33, item 3)
      changes nothing.
   3. The evidence: each read's rows against the expected ones; its trace, a mismatch being an event that names one
      (`Digest mismatch: Mismatch for key …`, `Sending read-repair-mutation to …` and `Enqueuing <type> data read to …`
      in this tree's `AbstractReadExecutor`, `BlockingPartitionRepair` and `AbstractReadRepair`; DSE's trace texts are
      not known, so a DSE-coordinated read counts as a mismatch only when its trace names one), and the nodes the trace
      names (both products or one); and each node's read-repair counters from `nodetool netstats`, "Read Repair
      Statistics", as the lab's canary report reads them on both products, before and after the reads (in this tree
      `Mismatch (Blocking)` counts the digest mismatches that started a read repair on that coordinator,
      `ReadRepairMetrics.repairedBlocking`, `read_repair` being `BLOCKING` by default; `Attempted` is never marked; the
      counters are global, the canary counted too).
   4. One `VERDICT` line per partition and shape: `WRONG_RESULT`, `ERROR` (a read failed twice: a failed read is tried
      once more), `DIGEST_MISMATCH`, `MATCH` (only when the traces cover each level through each coordinator product
      and, in a mixed cluster, at least one traced read through an HCD 2.0 node involved both products) or `NO_TRACE`
      (too few traces to judge; a coordinator whose trace could not be read twice in a row is read untraced for the rest
      of that partition and shape), with the reads per level and coordinator product, `TRACE` excerpts of the first
      mismatching read through each product, then `STATICS RESULT: <phase> (<all DSE|mixed|all HCD 2.0>): …`; `COUNTERS`
      lines per node in `static-digest-counters-<phase>.txt`. Only `WRONG_RESULT` and `ERROR` fail. The owner asked for
      only a wrong result to fail: `ERROR` failing too (a read at `QUORUM` or `ALL` failing twice with every node up,
      after the ring gate) is this batch's choice, for the owner to confirm.
   5. `upgrade-cluster.yml -e lab_static_digest_check=true` runs it, DSE 6 only (skipped with DSE 5.1), before the first
      node of its plan (on a new cluster every node on DSE: the control before the upgrade) and in the gate of each
      node, before its canary gate, so that the canary's window covers it (mixed, then every node on HCD 2.0 after the
      last one: the control after it). The lab demo skill's DSE 6 path passes it in step 7 (`07-upgrade`, its rerun
      block too) and prints the `STATICS RESULT` lines and the `VERDICT` lines that are not `MATCH`; its report lists
      the `VERDICT`, `TRACE` and `COUNTERS` lines. `run-data.py` records the checks (kind `statics`: per phase its
      cluster, its result line and its verdicts; not ok only on `WRONG_RESULT`, `ERROR` or a missing result line), and
      `lab-demo-report` shows them in step 7 with their files.
   Validated statically only: `ansible-playbook --syntax-check` of both playbooks, the counters' template and the report
   play run on a local inventory with sample `netstats` output, the script against a stand-in driver (a mismatch, a
   wrong result, no trace, no trace through HCD 2.0 only), `run-data.py` and the report rebuilt from a copy of an
   earlier run with sample check files, the report's self-test. No VM, no DSE node: the reads, the trace texts and the
   counters on DSE are unverified until the collector's run. Two review rounds, every finding fixed but the `ERROR`
   verdict of item 4, for the owner to confirm. 7.2.30 stays open (`plan/patches.md`): the lab check is added, awaiting
   its run.

3fb. (2026-11-19) **P02 merged into the feature branch without its review follow-up; the follow-up on a PR of its own;
   the series restacked on it.**
   1. P02 was squash-merged on `datastax/cassandra` (#2737) as `e41946311c` on `HCD-608-dse-to-hcd2-feat`. Its tree
      equals P02's first commit only (`bfe3c8ad1f`): the origin branch was still at the first commit as restacked by 3ex
      (`ea707926b2`) when it was merged, so P02's second commit (3ey: the INFO line of the trie index format version
      that DSE_6 sets, and the fixtures `DseCompat.isDse6ReleaseVersion` cites; the answer to the two review comments on
      #2737) is not in the feature branch. The replies on #2737 announced those two changes; once the follow-up is
      ported, the two threads need a reply that names its origin PR. The fork's feature branch was fast-forwarded to
      `e41946311c` (no force).
   2. The follow-up is a PR of its own: branch `dse6/p02b-flag-followup`, the feature branch plus that commit
      (`git rebase --onto e41946311c bfe3c8ad1f`), `f8498cc3af`, the tree of P02's tip before the merge; fork PR #136
      (draft, base the feature branch, label `dse6-split`), titled "HCD-608: [P02] DSE 6 compatibility: log the trie
      index format version DSE_6 sets, cite the fixtures that exist (review follow-up)". Fork PR #78 is closed, as #77
      was after P01's merge, its branch `dse6/p02-flag` kept at `53d12e0e64`. #78 was not kept open for the follow-up,
      because of how the sync skill reads it: the skill matches a fork PR to its origin PR by head branch first and
      counts a merged origin PR as ported, so #78 would show `DONE` and the follow-up would never reach
      `datastax/cassandra` (`plan/patches.md` 7.1.49).
   3. P04 was rebased onto the follow-up (fork PR #80's base is now `dse6/p02b-flag-followup`), then every branch above
      it bottom-up. The preview was rebuilt on the feature branch as `36d49c020d`: the merges of P17, P18 and P26, the
      same messages, the IBM identity, and P26's merge conflicting as before on the javadoc of
      `DseViewHiddenColumnCatalog`, resolved with the preview's content. P21 to P25, P40 and the DSE 5.1 series were
      rebased on it, and P39 onto `e41946311c`. `git range-diff` shows "=" for all 94 commits. Every tree is unchanged
      except P39's, which changed by exactly P02's diff.
   4. The review comment on P03's origin PR (#2738) about the javadoc of `Keyspace.distributed()` is answered with a
      reply on the PR, and P03 is unchanged (the owner's choice for this batch). The facts were checked.
      `dse_system_local` and `dse_insights_local` are ordinary rows of `system_schema` with `LocalStrategy` (A21). Both
      DSE 6 (A05, Q05.03) and this software (`SchemaKeyspace.calculateSchemaDigest`) leave out of the schema digest only
      the local system keyspaces, `system` and `system_schema` (here also the virtual ones:
      `SchemaConstants.LOCAL_SYSTEM_KEYSPACE_NAMES`, `SchemaKeyspace.isSystemKeyspaceSchemaPartition`; A05's list of
      examples also names `system_auth`, which DSE 6.9.26's set does not hold), so the two keyspaces count in the schema
      version on both. Their definitions are distributed schema, so they are in `distributedKeyspaces()`; their data is
      node-local (`LocalStrategy`), so they are out of `getNonLocalStrategyKeyspaces()`. The node loads every keyspace
      defined in `system_schema` as distributed schema, and once the DSE nodes are upgraded the two keyspaces count in
      the schema version every node computes. The schema version is not what makes them needed in the mixed phase: an
      upgraded node and its DSE 6 peers gossip different schema versions during the whole mixed phase anyway (DSE-only
      columns of `system_schema`, A05 Q05.03; the runbook expects two schema versions), and in `DSE_6` no schema is
      exchanged with DSE peers (P14). The reply posted on #2738 says otherwise ("or it would never agree on the schema
      version with its DSE peers") and needs a correcting reply.
   5. The integration branch has no code change: `dse-to-cc5` was merged into it. Acceptance: the union of the series
      (P38's tip merged with P21, P40 and P39) against the integration tree, outside the private paths, differs only in
      the `bdp/` lines of `.gitignore`. `HCD-608-integration` is not rebuilt, since its tree still equals that union on
      every path (`f5b27baa51`, `a745e93883`, `ce317eec48` on 26b505b7b1).
   Gate (JDK 17): `ant jar` at the follow-up, P03, the preview and P38; checkstyle and checkstyle-test at P03; at the
   follow-up `InternodeCompatibilityModeTest` (21), `InternodeCompatibilityModeToolTest` (1) and
   `InternodeCompatibilityModeClientTest` (1); at P03 `DseLocalKeyspacesTest` (3); all green. `plan/patches.md` is
   updated (sections 4, 5, 7.1 and 8).

3fc. (2026-11-19) **P04's review answered: DSE's import in `Dse6UpgradeNodesPersistence`, `CC4UpgradeNodesPersistence`
   unchanged; the series restacked on the merged follow-up of P02.**
   1. State at the start. P02's follow-up (#136, origin #2836) was squash-merged as `8ad20c53ac` on
      `HCD-608-dse-to-hcd2-feat`, its tree equal to `dse6/p02b-flag-followup`. The colleague's sync had fast-forwarded
      the fork's feature branch and rebased P04 to P20 and P26 onto it (P04 `69be5c60cf`, fork #80 on the feature
      branch, every commit "="); the preview, P21 to P25, P40, the DSE 5.1 series and P39 were still as 3fb left them;
      every fork head equalled its origin head. #136 is closed on the fork, as #77 and #78 were, its branch kept.
   2. The review comment on origin #2739, from jasonstack on the class javadoc of `CC4UpgradeNodesPersistence`: "is
      there a reason to reuse `CC4UpgradeNodesPersistence` instead of adding a new `Dse6UpgradeNodesPersistence`? new
      logics are only applicable for dse6, not cc4." The owner: "apply his suggestions". P04's second commit
      `7a1e40a506` moves everything P04 added for DSE into the new `nodes/Dse6UpgradeNodesPersistence` (IBM header), as
      it was, with `handlesNodesDirectory()`; `Nodes.nodesDirectoryImport()` takes it in `DSE_6` or when the nodes
      directory holds a regular file named like an import marker, else `CC4UpgradeNodesPersistence`. `git diff
      8ad20c53ac 7a1e40a506 -- CC4UpgradeNodesPersistence.java CC4UpgradeNodesPersistenceTest.java` is empty. `NONE`
      without a marker is the feature branch's CC4 import (P04's reader changes in `CC4NodesFileReader` aside); `DSE_6`
      and `NONE` with a marker behave as P04's first commit. The new class extends `NodesPersistence` (`plan/patches.md`
      7.1.50): no hook was left in the CC4 class. Its name stays for DSE 5.1, which has no `nodes/` directory (P30) and
      whose patches do not touch it. Tests: `Dse6UpgradeNodesPersistenceTest` (new, 4: the choice of `Nodes`, a
      directory that cannot be listed, the CC4 import archiving in its load, the loads with the flag dropped from a
      stale marker flushing nothing), every assertion P04 had kept; `CC4NodesFileReaderDseTest` keeps its name.
   3. Every commit above P04 was rewritten with the new class: its tree is its own changes since P04 merged onto the new
      P04, the class's other references renamed (three conflicts, on import lines, the `tearDown` of
      `CC4NodesFileReaderDseTest` and P17's javadoc of `DseNodeWorkloads`, resolved with the commit's side). `git
      range-diff` "=" for all but six, changed by the rename alone: P09, P11's first commit, P12, P17, P22's first and
      P33's. The preview rebuilt on `8ad20c53ac` as `140d3e20fc` (the merges of P17, P18 and P26, the same messages, the
      IBM identity, P26's conflict resolved as before); P21 to P25, P40 and the DSE 5.1 series on it.
      `CC4UpgradeNodesPersistence` and its test equal the feature branch's at every head. The heads are in
      `plan/patches.md` section 4 (3fc).
   4. Documents: `OVERVIEW.md` names `nodes/Nodes` and `nodes/Dse6UpgradeNodesPersistence` in its code areas
      (`558a0d0de8`, with the removal ticket, the runbook sources and the class list of the `NONE` invariance suite);
      P39 refreshed on its base as `f9391ed432`. The PR bodies of #80, #85 and #99 name the new class.
   5. The integration branch: the port `e93d90b765` ("DSE 6 compatibility, split P04: …"), then `dse-to-cc5` merged;
      `dse-to-cc5-split-fixes` set equal to it. Acceptance: the union of the series (P38's tip merged with P21, P40 and
      P39) against the integration tree, outside the private paths, differs only in the `bdp/` lines of `.gitignore`.
      `HCD-608-integration` (#132) is not rebuilt: at the owner's request it is refreshed on demand only from now on
      (`plan/patches.md` 7.1.51), and it is behind by this batch.
   Gate (JDK 17): at P04 `ant jar`, checkstyle, checkstyle-test and rat-check, `CC4NodesFileReaderDseTest` (44),
   `Dse6UpgradeNodesPersistenceTest` (4), `CC4UpgradeNodesPersistenceTest` (4), `CC4NodesFileReaderTest` (13),
   `NodesPersistenceTest` (3), `NodesTest` (17); the same classes with `Dse6SaiVersionPinTest`, `Dse6NonCoreTracesTest`
   and `DsePreflightTest` where present, and `ant jar`, at P09, P11, P12, P17, the preview, P22, P33 and P38, checkstyle
   and checkstyle-test at the six reworked heads; in-JVM `Dse6RollbackArtefactsTest` (1) at P38; all green. The review's
   last nit (the test of a directory that cannot be listed skipped where POSIX permissions do not exist) changed that
   test only, at every head: `Dse6UpgradeNodesPersistenceTest` and checkstyle-test again at P04, the test again at P38,
   green. `plan/patches.md` is updated (sections 2, 4, 5, 7.1 and 8).

3fd. (2026-11-19) **No ANN workloads in the upgrade from DSE 6.9: nothing of the series to drop, the preflight blocks on
   VECTOR columns (`VECTOR_COLUMN`).**
   1. The owner, verbatim: "we decided to NOT support ANN workloads for upgrades from DSE 6.9 (the only version that has
      the vector indexes) to HCD 2.0. if we have code that tests the upgrade or that makes something special we can drop
      it. but we also have to add a new check to the preflight tool that looks for VECTOR columns in schemas and marks
      this as a problem". A scope decision, beside 3i (TDE) and 3j (DSE core only): ANN workloads and tables with vector
      columns are out of scope of the in-place upgrade from DSE 6.9 to HCD 2.0. No server-side refusal was added (the
      owner asked for the preflight check only).
   2. The inventory (the integration branch at `fff9e31928` against its merge base with `main`, the lab at `70d9717f93`,
      the reader, plan and collection documents, the fork PR bodies) found nothing that exists only to make ANN, vector
      indexes or vector columns work or be tested across the upgrade, so nothing is dropped and no PR is emptied. What
      the series has is refusals, kept: the read guard refuses the ANN operator (code 15, above Cassandra 3.0.14's 14)
      in `DSE_6` and `DSE_5_1`, counted (P10, P31; `Dse6ReadGuardTest`), and `DSE_5_1` refuses a vector column at DDL,
      in received schema rows, at start and in the writer of big `me` (P34's `Dse51ColumnTypes`, `Dse51ColumnTypesTest`,
      `SerializationHeaderTest`, the in-JVM `Dse51CompressorsStartupTest`). The SAI pin (P09) and the SAI format tests
      (P40) hold nothing vector-specific and serve every SAI index of DSE 6.8 and 6.9. The fixtures under
      `test/data/dse-compat` hold no vector column, index or read (no merged fixture becomes unused); the lab neither;
      the reader documents named neither vectors nor ANN, so no procedure text described their upgrade. Two plan notes
      said "DSE has no vector support" (section 1 and 3cx), wrong for DSE 6.9: corrected.
   3. P23's sixth commit `4375bcc131`: the new blocking finding `VECTOR_COLUMN` of `SchemaInspector`, one per table
      outside the system keyspaces and DSE core's own keyspaces with a column of the vector type at any depth of its
      declared type (a collection, frozen or not, a map key or value, a tuple, a field of a user type the column uses;
      partition key, clustering, static or regular). The types are those the inspection already builds with
      `CQLTypeParser`: DSE 6.9 writes a vector column's type to `system_schema.columns` in its CQL form, `vector<float,
      3>` (its `CQL3Type.Vector`, read in the DSE 6.9.26 jar, not captured from a node; the class name
      `org.apache.cassandra.db.marshal.VectorType(...)` of A03 and A13 is the form of sstable headers, which the tool
      does not parse for user tables), read as a `VectorType`; DSE 6.8 and DSE 5.1 have no vector type. The message:
      "ANN workloads and tables with VECTOR columns are not supported by the in-place upgrade from DSE 6.9 to HCD 2.0:
      the table <keyspace>.<table> has the vector column(s) <column> (<declared type>), …", then "; the indexes on
      it/them: <keyspace>.<table>.<index> (<class_name> or kind <kind>[, similarity_function <function>])" (found by the
      index target, parsed by `TargetParser`), "; the materialized views that select it/them: <keyspace>.<view>
      (<columns>)", "; its dropped vector column(s): <column> (<type>)" and "; its indexes whose target does not parse:
      <keyspace>.<table>.<index> (target <t>)" (such an index may be on a vector column, and an upgraded node would fail
      to create it too). A table whose only vector columns are dropped ones (`system_schema.dropped_columns`) gets a
      warning with the same code: the sstables written before the drop may still hold their data (remedy: `nodetool
      upgradesstables -a <keyspace> <table>` on every DSE node unless done since the drop; in the mixed phase, no
      rewrite, report). The blocking remedy, the coordinator's wording for the owner to confirm, then this batch's
      addition from the review: "remove these columns or tables, or move that data by other means, before the upgrade; a
      vector in the primary key goes only with its table, and once a column is dropped (ALTER TABLE ... DROP, after the
      indexes and views on it), nodetool upgradesstables -a <keyspace> <table> on every DSE node rewrites the sstables
      without its data"; in the mixed phase (`UPGRADED_PEERS`), this batch's choice for the owner to confirm: "the
      upgrade has started (UPGRADED_PEERS), so these columns and tables stay as they are (no schema change in the mixed
      phase): upgrade no further node and report to the upgrade owner". Blocking, so the node is `BLOCKED` (exit 1), its
      JSON entry `{"severity": "BLOCKING", "code": "VECTOR_COLUMN", "message": …, "remedy": …}` as every finding's.
      Seven new `DsePreflightTest` cases: a plain vector column (one finding per table, a system keyspace and a DSE
      keyspace left out, nothing else blocking); vectors nested in every kind of column; a vector SAI index with its
      `similarity_function`, one with the short class name, an SAI index on another column left out, a view selecting
      the column; a quoted case-sensitive column with its quoted target, a `values(m)` target without a class name, an
      unparsed target, a table HCD 2.0 cannot load (`UNLOADABLE_TABLE` only); dropped vector columns, named beside
      current ones and a warning alone; the mixed-phase remedy; no finding on the fixtures' DSE 6.8 schema nor on a
      schema of floats, tuples, a user type and an SAI index. The rows of these tests are shaped from DSE 6.9's code
      (the type text of its `CQL3Type.Vector`, the index options as `CREATE CUSTOM INDEX` stores them), not captured
      from a DSE 6.9 node: the check reads only the parsed types and the target, so it holds for either form, but the
      texts the tests expect are not grounded in a capture. The DSE 5.1 inspection does not run the check (P36, `if
      (!dse51)`): DSE 5.1 has no vector type, and a type it cannot read is `COLUMN_TYPE`'s (a new `Dse51PreflightTest`
      case, in P36's last commit, pins it).
   4. Restacked above P23 with `git rebase --onto`: P24, P25 and the DSE 5.1 series, every commit "=" in `git
      range-diff` but three of P36's: its first commit and its 3ev commit conflict in `SchemaInspector` (the imports;
      the new section beside `checkViewTableRows`; the call beside `if (dse51) checkColumnTypes()`), resolved by keeping
      both sides in the integration branch's order, the call gated with `if (!dse51)` from the first on; its 3el commit
      changed by context only. The preview, P03 to P22, P26, P21 and P40 are unchanged. The heads: P23 `4375bcc131`; P24
      `2dd79a628d`; P25 `20a41bb5a4`; P27 `d3854fe6bc`; P28 `85a5a91e1f`; P29 `663756e83b`; P30 `21972109e6`; P31
      `9132e16531`; P32 `f1c413250a`; P33 `65ddcc2b68`; P34 `89e2ebe139`; P35 `f35659d884`; P36 `4559087831`; P37
      `2dee069630`; P38 `5b7efb48d6`.
   5. Documents (`208909ccb6`): the limit in `OVERVIEW.md` section 6 and phase 1, in section 0, step 1 of the procedure
      in brief and appendix B of `RUNBOOK.md` and `RUNBOOK-REFERENCE.md` (the reference also says that the ANN operator
      is refused until the flag drop, and records the change in its header history), and the `VECTOR_COLUMN` row of
      `PREFLIGHT.md`'s "Schema and tables". P39 is refreshed once, with the documents of 3fe (3fe). The lab is unchanged
      (its pin stays `70d9717f93`), and so are its Bob skills.
   6. The integration branch: the port `077eb0091e` ("DSE 6 compatibility, split P23: …"; the three files equal P38's),
      then `dse-to-cc5` merged (with 3fe's documents); `dse-to-cc5-split-fixes` set equal to it at the push. Acceptance:
      the union of the series (P38's tip merged with P21, P40 and P39) against the integration tree, outside the private
      paths, differs only in the `bdp/` lines of `.gitignore`. `HCD-608-integration` (#132) is not rebuilt (7.1.51):
      behind by 3fc and 3fd.
   7. For the owner (`plan/patches.md` 7.2.31): the remedy wording, its additions and its mixed-phase form (above);
      recommended, not done: a WARN (or a refusal) at the start of a node in `DSE_6` whose schema holds a vector column,
      for a cluster upgraded without the preflight (the ANN read is refused only at an upgraded coordinator: a DSE 6.9
      coordinator can still send an ANN read or a vector write to an upgraded replica in the mixed phase, a path nothing
      handles or tests); a capture of DSE 6.9's `system_schema` rows of a vector table and its index.
   Gate (JDK 17), run on the commits as pushed: `ant jar` at P23, P36, P38 and on the integration branch; checkstyle and
   checkstyle-test at P23 and P36; `DsePreflightTest` (163) and `DsePreflightToolTest` (2) at P23; `DsePreflightTest`
   (166), `Dse51PreflightTest` (49) and `DsePreflightToolTest` (5) at P38 and on the integration branch; all green.
   Three review rounds (with 3fe and 3ff), every finding fixed: the PR body of P36 cleaned of branch names and ids;
   indexes whose target does not parse listed apart; the dropped vector columns; the remedy's primary key and rewrite,
   with its two mixed-phase forms; the DSE 5.1 gate and its test; the tests of quoted names, map targets and unloadable
   tables; singular and plural; the type form marked as read in DSE's code, the capture left to the owner (item 7).
   `plan/patches.md` is updated (sections 2, 4, 5, 7.1, 7.2 and 8).

3fe. (2026-11-19) **The restart of every DSE node after the last rollback, with or without internode TLS.**
   1. A report from another test effort, relayed by the owner: on DSE 6.9.27, three nodes in one data center, no
      internode TLS, NodeSync off, after the rollback of the only upgraded node by section 4, one DSE node kept the
      messaging version of the mixed phase for the rolled-back node: `Cannot write message READS.MULTI_RANGE_READ … to
      legacy node` for more than six minutes, `IllegalArgumentException: serializedSize() called with non-matching
      version OSS_30` in its dispatch of hints at the rolled-back node's start, its mutations to that node timing out
      and its hints for it written again every 10 s, reads at `ALL` (SAI counts included, which use multi-range reads)
      timing out; gossip looked normal, the other DSE node was fine (the asymmetry of the TLS run of the reference); not
      on every run. The restart of every DSE node behind the restart gate, the rolled-back node last, ended it: no
      refusal line afterwards, reads at `ALL` and `nodetool repair -full -pr` passed. Until now the documents made that
      restart only with internode TLS on DSE 6.9.
   2. The cause is on the DSE side: the version a DSE node stores for a peer, kept across the peer's restart as DSE (the
      reference already said the refusals depend on it, the port being their visible sign with TLS). Checked against the
      code: no HCD 2.0 code runs on that path (the rolled-back node runs DSE, and the stale entry is in another DSE
      node's messaging state); what an upgraded node does at its drain (the gossip shutdown of the series, the echo
      retries) only marks it down on its peers, and in Cassandra 3.0 a node down keeps its stored version, which only
      the removal of the endpoint (`removenode`, `assassinate`, out of the question here) or a restart of the DSE node
      clears. No cheap product-side fix was found; none is implemented.
   3. The documents (`6611f50bc4`): RUNBOOK.md and RUNBOOK-REFERENCE.md make the restart after the last rollback
      (section 4, `s4-last`, its heading without the TLS condition, the anchor kept) for DSE 6.9 with or without
      internode TLS, and for DSE 6.8 as a precaution, saying that the state was never looked for there; every place that
      carried the condition follows (section 0's internode TLS item and the way back after a schema change, section 1
      item 6, section 4's time limit in both files and the order of the restore, the reference's procedure in brief and
      its section 0 note, the remedy of section 6 for a rolled-back node shown `DN`, the troubleshooting rows, the
      anchors table). The signs name `READS.MULTI_RANGE_READ` beside `READS.NODESYNC`, the hint-dispatch line, writes to
      the rolled-back node and reads at `ALL` timing out; what is reported is the state after the restarts; the count of
      the refusal lines counts the hint-dispatch line too. The run is in the Validated lists, with its release (the
      documents name exact releases for observations), said to be a patch release newer than the one the documents name,
      and with its shortened ring delay, without naming the test effort; the mechanism (a DSE node keeping the version
      of the mixed phase for a rolled-back peer) is marked inferred, as the report itself calls it a hypothesis; the Not
      validated lists keep DSE 6.8, several data centers and NodeSync after the last rollback; the reference's header
      history records it. T0 to T3 with internode TLS are unchanged. OVERVIEW.md does not state the condition. The
      reference's required release says that one test of section 4 ran on DSE 6.9.27. P39 refreshed on its base with the
      documents of 3fd and 3fe as `8365b5172c` (section 10's steps on local refs: `check-runbook-split.sh` PASS against
      the integration branch's new head and P38's; no link outside the six; the publication grep empty; `ant rat-check`
      green), its message kept; it stays on its commit of the feature branch (`e41946311c`), so the skill's `--merge`
      (3ff) refuses it until it is rebased onto the feature head.
   4. Not changed: the preflight's printed steps (`upgrade_steps`) do not carry the condition (they name no restart
      after a rollback); the lab and its Bob skills have no restart after the last rollback at all (the lab's rollback
      playbook ends with the node's own checks): nothing to fix there, and the lab does not exercise this restart
      (recommended: a lab step after the last rollback, the restart behind the restart gate and the count of the refusal
      lines). RUNBOOK-DSE51.md has no such restart and is unchanged: DSE 5.1 nodes speak messaging version 11 among
      themselves (A64), the version an HCD 2.0 node uses in `DSE_5_1`, so a DSE 5.1 node has no other version to keep
      for a rolled-back peer; the risk is not plausible there. Recommended: no change without evidence; a repair on DSE
      5.1 after the last rollback in the next lab run of that path would confirm it.
   Review: three review rounds with the rest of the batch (3fd), every finding fixed (the reference's time limit and
   section 6's remedy, which still carried the condition; the newer release and the ring delay named; the mechanism
   marked inferred; short lines rewrapped). `plan/patches.md` is updated (sections 4 and 7.1).

3ff. (2026-11-19) **P03 re-landed under a new branch after its origin PR was merged into its parent branch; the sync
   skill refuses to drop such a merge and merges one PR into the feature branch after the owner's consent.**
   1. Found at the start of the batch: the owner merged P03's origin PR (`datastax/cassandra#2738`, approved at
      `abccdbf67c`, an earlier push of the same patch, the same diff) while its base was the stack parent
      `dse6/p12-gossip`, so its squash (`c23ce8756b`, the tree of P03's head `ef14020d1b`) landed on origin's
      `dse6/p12-gossip`, not on `HCD-608-dse-to-hcd2-feat` (still `8ad20c53ac`), and GitHub deleted origin's
      `dse6/p03-dse-local-keyspaces`. The colleague's sync then restacked origin `dse6/p12-gossip` back to the fork's
      `b49a57d6de` with a lease (`RESTACK`), which dropped the squash from every origin branch, and stopped on #82 (P06,
      "the origin PR #2738 of dse6/p03-dse-local-keyspaces is merged into dse6/p12-gossip, not
      HCD-608-dse-to-hcd2-feat"), skipping the PRs above it. P03's content was then in no origin branch, #2738 shows
      merged, fork #79 was open at `ef14020d1b`.
   2. The re-land, as 7.1.49 prescribes for a merged patch: `dse6/p03b-dse-local-keyspaces` at the same commit
      `ef14020d1b` (P12 is unchanged, so the commit stays the child of P12), a new draft fork PR, #137 (base
      `dse6/p12-gossip`, label `dse6-split`, title "HCD-608: [P03] DSE 6 compatibility: DSE's local keyspaces in the
      distributed schema (re-opened)", P03's body with a first paragraph on the re-opening and its "Depends on" for the
      current layout); #82 (P06) retargeted to it and the chain lines of the PR bodies that named #79 moved to the new
      PR; #79 closed as #77, #78 and #136 were, its branch kept. The order on the fork, with no run of the skill in
      between: the new branch, its PR, the retarget, the close.
   3. The skill (`.bob/skills/dse6-pr-sync`, on `dse-to-cc5-integration`): `caea5c1281`, `67d39088ba` and, after the
      review, `e7c1e71e4e` (author `enrico.olivelli@ibm.com`): before any force-push over an origin branch whose head is
      not in the eolivelli head (`RESTACK`), and for every member of a `RETARGET` (whose rebased head would drop it
      too), when the origin head holds a commit made by GitHub that eolivelli lacks (a squash), the script reads the
      origin PRs merged into that branch (by their base, once per branch, one request of the REST budget, so a PR whose
      fork PR is closed counts too) and stops (`STOP`, naming the merged origin PR) when one's merge commit is in the
      origin head but not in the eolivelli head; the parent of today's merge would have been a `STOP`, not a `RESTACK`.
      A fork PR whose origin PR is merged into another branch than the feature branch or `main` is a `STOP` that says
      how to re-land it (it was `DONE`; a merge into the old `main-5.0` keeps its handling). The title fallback no
      longer takes a merged or closed origin PR of another branch for a fork PR, so a re-landed patch may keep its
      title. SKILL.md has the rule (§ 5; item 5 here) and what the status shows after such a merge and after the
      re-land; its example stack is brought up to date (a finding of 3fb's review). Mock suite: `t_merged_into_parent`
      (the parent `STOP`, nothing pushed, `PLAN=EMPTY`; the re-land with the old title while origin still holds the
      merge: the parent stays `STOP`; once the owner drops it from origin: the old fork PR absent, the parent `DONE`,
      the new PR `PORT+LABEL`, the PR above `BASE`, the plan, a rerun all `DONE`) and `t_merged_into_parent_retarget`.
      For the real state, where origin `dse6/p12-gossip` no longer holds the merge, the next status shows #79 absent
      (closed), #89 `DONE`, the new PR `PORT+LABEL` and #82 `BASE`.
   4. The merge action, at the owner's request ("Please also add to the skill the ability to merge safely the PRs, after
      my consent"): `8229a153af` (author `enrico.olivelli@ibm.com`), `--merge <fork PR>` (with `--merge-message <file>`
      to give the squash subject and body), never part of a sync plan, one PR per consent. The check run is read-only
      and refuses, merging nothing, a PR whose origin base is not `HCD-608-dse-to-hcd2-feat` ("merge its parent first"),
      the integration, feature and preview PRs, a PR whose status row is not `DONE` (origin head equal to the fork head,
      labels set), feature branches that differ between the two repositories, a head that does not contain the feature
      head, no approval at all, conflicts (mergeable state other than clean, unstable, has_hooks or draft), and gh
      without access to datastax/cassandra. An approval only at an older commit, changes requested, unresolved review
      threads, and failing or pending checks are not refused: the `CONSENT=` line then starts `DESPITE …` and says each.
      The consent line names the fork and origin PR, title, base, head SHA, approvals, checks, the merge method (squash)
      and the squash subject (the PR title and "(#<origin PR>)", as GitHub writes it); the body (the summary section of
      the PR description, not the commit messages) is printed before; `Co-authored-by`, `Signed-off-by` and other
      attribution trailers are removed. The plan, after "yes": re-checks everything the consent rests on (any change
      stops it); marks a draft ready for review; squash-merges pinned to the agreed head SHA (a push meanwhile makes
      GitHub refuse); verifies that the squash's only parent is the old feature head, its tree the PR head's, its
      subject the agreed one, with no trailer (`MERGE_VERIFY` stops it otherwise, with nothing else done); fast-forwards
      the fork's feature branch (no force); reports whether GitHub deleted the merged branch and each stacked origin
      PR's base; and prints `RESTACK_NEEDED`: it never rebases the fork series, and the next status shows the stack
      above as `RETARGET` (§ 5's sync plan rebases it). Only squash; never into `main`; the existing guards stay.
      SKILL.md § 9 documents it, with an owner-facing how-to; § 8 says the skill merges only this way. Mock suite:
      `t_merge_happy`, `t_merge_refusals`, `t_merge_old_approval`, `t_merge_checks`, `t_merge_head_moved`,
      `t_merge_verify_mismatch`, `t_merge_children`. Decided while the batch was prepared, for the owner to confirm
      (7.1.55): only each reviewer's last review counts and never the gh user's own; any change between the consent and
      the run needs a new consent, a pending check turning green included; a draft marked ready stays ready if the merge
      then fails; the squash's author is printed, not checked; no checks at all is said, not a caution.
   5. The rule, in the skill and in `plan/patches.md` (7.1.54): on `datastax/cassandra` only a PR whose base is
      `HCD-608-dse-to-hcd2-feat` may be merged; a PR higher in a stack is merged after its parent, once GitHub (or the
      skill's `RETARGET`) has given it that base.
   6. The integration branch: the skill commits on the port of 3fd, then `dse-to-cc5` merged; `dse-to-cc5-split-fixes`
      set equal to it. No code patch changes; the union of the series is as for 3fd.
   Review: three review rounds with the rest of the batch; every finding fixed but two, answered: the squash's author is
   printed, not checked, since GitHub sets it from the gh user's account email (7.1.55, for the owner); the mock suite
   does not cover every negative case the review listed (it covers a stacked base, the integration PR, no approval,
   conflicts, still computing, behind, blocked, an origin PR on main, not synced, feature branches that differ, SAML,
   usage errors). The mock suite: 631 checks in 52 scenarios, all green, on `e7c1e71e4e`. `plan/patches.md` is updated
   (sections 4, 5, 7.1 and 8).

3fg. (2026-11-20) **P03 moved to the bottom of its stack, so that its origin PR can be merged into the feature branch
   now.**
   1. The request. The owner: "the target branch of #2839 is still wrong". P03's origin PR (`datastax/cassandra#2839`,
      the port of fork #137 made by the sync after 3ff, label `dse-to-hcd2`) had base `dse6/p12-gossip`, since 3dx put
      P03 between P12 and P06 so that the patches above it hold it; by 7.1.54 it could be merged only after P04 to P12.
      At the start every fork head equalled its origin head and the feature branch was `8ad20c53ac` on both.
   2. Independence. P03's commit uses nothing of P04 to P12: put on `8ad20c53ac` alone (`e04913493c`, one auto-merge,
      in `StorageService`, the one file it shares with them, by line numbers only), `ant jar`, checkstyle,
      checkstyle-test, `DseLocalKeyspacesTest` (3), `PendingRangeCalculatorServiceTest` (2) and
      `StorageServiceDrainTest` (1) are green (JDK 17).
   3. The move. The new order is feature branch ← P03 ← P04 ← P05 ← P09 ← P08 ← P10 ← P11 ← P12 ← P06 ← P07 ← P13 …,
      everything else as it was: fork #137 (branch and title kept) has base `HCD-608-dse-to-hcd2-feat`, #80 (P04)
      `dse6/p03b-dse-local-keyspaces`, #82 (P06) `dse6/p12-gossip`. Every branch was restacked bottom-up with `git
      rebase --onto`, without a conflict, the author dates kept, author and committer the IBM address; the preview
      rebuilt on `8ad20c53ac` (the merges of P17, P18 and P26, the same messages, P26's conflict resolved as before,
      each merge's tree equal to the old one's); P21 to P25, P40 and the DSE 5.1 series on it; P39, which sat on
      `e41946311c`, rebased onto `8ad20c53ac` so that the skill's `--merge` will accept it (its tree gains P02's
      follow-up only). `git range-diff` "=" for all 95 commits, with no context-only change (the `StorageService` merge
      differs in line numbers only, which `range-diff` ignores). Trees: from P12 up (P06, P07, P13 to P17, P19, P20,
      P26, the preview, P21 to P25, P40, the DSE 5.1 series) identical to before; P04 to P11 and P18 the old tree plus
      exactly P03's diff (equal `git patch-id`). The heads are in `plan/patches.md` section 4 (3fg).
   4. The PR bodies on the fork: #137 (its base, the chain, the gate on the new base, mergeable now; its test list
      marked as run on the earlier base), #80 (its base #137, unused), #81, #84 and #86 (the PRs below them), #82
      (stacked on #89; the chain; it named the closed #79), #83, #91, #92 and #93 (the chain); found by the review and
      fixed with them: #121, #123 and #129 named the project's own branches, now "the integration branch", and #94,
      #99, #100 and #101 still named `main` where the feature branch is meant. The origin bodies were written at the
      port and the skill does not sync them: #2839's still names #89 as its base and says it waits for the PRs below
      it, the chain text of #2739, #2741, #2742, #2751, #2752 and #2753 is the old one, and #2789, #2790, #2791 and
      #2806 name the project's own branches; they are for the owner to edit by hand (the batch never writes to
      datastax/cassandra).
   5. The order of the writes. A PR whose head is in its base is marked merged by GitHub. So on the fork: #137's branch
      pushed and its base changed, then #80's and #82's bases, then every other branch in one atomic push with leases,
      then the PR bodies; the project's branches (`dse-to-cc5`, the integration branch, `dse-to-cc5-split-fixes`)
      last. The sync skill (`.bob/skills/dse6-pr-sync`) does the same on origin without a change of its code: it syncs
      the PRs base before upper, each PR's `RESTACK` then its `BASE`, so #2839 is pushed and moved to the feature
      branch before its old base, origin `dse6/p12-gossip`, which now holds it, is pushed (the preview and the PRs on
      it, which hold it too, may be pushed before it: #2839 never has them as base). `9bb3f5af63` on
      `dse-to-cc5-integration` (author `enrico.olivelli@ibm.com`) adds the mock scenario `t_move_to_bottom` (with the
      preview, a lower PR number, merging the top; a hook of the origin repository checks after every push, and after
      the last base change, that no open origin PR has its head in its base), the SKILL.md paragraph "A PR moved down a
      stack" and the example stack of 2026-11-20; the mock suite: 643 checks in 53 scenarios, all green.
   6. The integration branch has no code change: the skill commit, then `dse-to-cc5` merged; `dse-to-cc5-split-fixes`
      set equal to it. Acceptance: the union of the series (P38's tip merged with P21, P40 and P39) against the
      integration tree, outside the private paths, differs only in the `bdp/` lines of `.gitignore`.
      `HCD-608-integration` (#132) not rebuilt (7.1.51), the lab pin not moved.
   Gate (JDK 17): at P03 the above; `ant jar` after `ant realclean` at P18 (which holds P04 to P11), P04, P12, P06, the
   preview and P38; all green. Review: one round, every finding fixed (the bodies, the wording of the rule, the
   scenario, the gate, the plan's tables and notes). `plan/patches.md` is updated (sections 2, 3, 4, 5, 7.1 and 8).

3fh. (2026-11-20) **The sync skill keeps the titles and descriptions of the origin PRs equal to the fork's, translated,
   and writes nothing on datastax/cassandra that names the fork.**
   1. The request. The owner, on the skill writing an origin PR's description only when it ports the PR: "I can have
      the skill learn to refresh upstream descriptions from the fork", then "yes, please, ensure that it removes any
      reference to "eolivelli"". The origin texts had gone stale since their ports (3fg item 4): #2839's first
      sentence had been cut by hand on datastax/cassandra (its reference to the fork removed, the words around it
      left), and it still said it waits for the PRs below it; the chain lines of #2739, #2741, #2742, #2751, #2752 and
      #2753 were the old ones; #2789, #2790, #2791 and #2806 named the project's own branches; and a `PORT` wrote every
      reference to a fork PR as `eolivelli/cassandra#<n>`.
   2. The translation (`.bob/skills/dse6-pr-sync/pr-sync-status.sh`, one code path for a `PORT` and for the refresh):
      `#80` and `eolivelli/cassandra#80` of a PR of the series become `#<m>`, its origin PR, open or merged (a fork PR
      closed after its origin PR was merged, as P00 to P02 and the first P03, counts with that merged PR); a PR URL of
      the fork becomes the origin PR's URL; an open PR of the series not on origin yet becomes "a later PR" ("PR #80",
      "the PR #80" too), and in a plan that ports it its number is filled in at the end of the plan; ", ported from
      #79", " (ported from #79)" and "fork PR " before a reference are removed; a branch, file or comparison URL of the
      fork becomes the same URL on datastax/cassandra when its branches are there, else, in an inline Markdown link, the
      link becomes its text. Nothing else of the text changes. Refused, the PR then a `STOP` naming the line and nothing
      written for it: a reference the translation cannot map (no PR of the series, a closed fork PR whose origin PR is
      not merged, a PR whose origin PR was closed without merge), a line saying that a closed fork PR is closed (its
      number is a merged PR on datastax/cassandra), a PR number glued to a word or to another number (`PR#80`,
      `#80#81`), a link to a PR not on origin yet (`#80` is the form to use), a fork URL with a fragment, a plain,
      angle-bracket or reference-style link to a branch not on origin, "ported from" or "fork PR" left over, a title or
      description longer than GitHub keeps, and, after the translation, the guard: a `dse-to-cc5*` branch (the path
      `docs/dse-to-cc5/` aside), or a word of the guard list of the script (the fork owner's name and a list of tool and
      vendor names and attribution phrases), in any case. Decided while the batch was prepared, not by the owner, who
      can overrule it (7.1.57): the words "a later PR", and what is refused rather than dropped.
   3. The action `BODY`: an open origin PR of the gh user whose title or description differs from the eolivelli PR's,
      translated, gets both rewritten (`gh pr edit --title --body-file`), at the end of the plan after every push and
      base change; the comparison ignores carriage returns, blanks at the ends of lines and blank lines at the end.
      The plan reads both texts again before it writes (`LEASE`), and checks the text against the guard once more.
      Never on a merged or closed origin PR, the feature branch's PR against `main`, or outside the series; an origin
      PR of someone else whose text no longer matches is a `STOP`; the integration PR has it too. The consent says how
      many descriptions are rewritten ("then rewrite the description and the title of <k> existing origin PR(s) from
      their eolivelli PR(s), translated for datastax/cassandra: #…", after the force-pushes). `--body-diff`
      (read-only) prints, for each `BODY`, the title now and new and the unified diff of the description, for each
      `PORT` the text it writes, then the refused PRs and a summary line, for the owner to see before the consent. The
      same guard covers the messages of the commits the skill pushes for a PR (it named only the project's branches
      before) and the squash message of `--merge`, the `--merge-message` file included (`MERGE=REFUSED`); the labels
      and the feature branch's PR text are fixed, the feature branch is pushed there only with commits already on
      datastax/cassandra, and the skill comments only on the fork.
   4. Commits on `dse-to-cc5-integration` (author and committer `enrico.olivelli@ibm.com`): `be2b3fd8b7` (the
      translation, `BODY`, `--body-diff`, the guard, SKILL.md, the mock scenarios), `9a1de0c9b0`, `8a607219df` and
      `d49037b8e9` (the review's findings). Mock suite: `t_body_refresh`, `t_body_guard`, `t_body_foreign`,
      `t_body_with_restack`, `t_merge_message_guard`, and the scenarios that checked the old `eolivelli/cassandra#<n>`
      form now check the translation; 836 checks in 58 scenarios, all green. SKILL.md: **Titles and descriptions** (the
      rules, the guard, `--body-diff`, a note for the owner), `BODY` in the tables, § 3b and § 6b run `--body-diff`
      before the consent, § 1's REST budget, § 4, § 7, § 8 and § 9.
   5. The real data, read-only (the fork PRs with `gh`, the origin PRs once each with unauthenticated REST, the
      translation run offline with the skill's own programs): the origin PRs of 39 of the 40 open fork PRs of the series
      (the integration and preview PRs included) differ from the translation, all but #2817 (P40); #2807 (P39) also in
      its title (the fork's names DSE 5.1 too). Every closed fork PR the descriptions name (#75, #77, #78, #79) has its
      origin PR merged (#2733, #2736, #2737, #2738), and no other number is named. Two fork descriptions were reworded,
      their meaning unchanged: #94 (the preview's mock PR), whose first line named the fork's owner ("keeps the branch
      `dse-to-hcd-server-side-preview` in sync between eolivelli/cassandra and datastax/cassandra" became "… in sync
      between the repository where it is built and datastax/cassandra"), and #137 (P03), whose first paragraph said "#79
      is closed.", which on datastax/cassandra would have read "#2738 is closed." for a merged PR (now "The earlier PR
      of this patch on the repository where it is built is closed."). None is refused now. Each of those 39 gets a
      `BODY` at the next sync when its row is an action or `DONE`, the PR below it is neither a `SKIP`, `OWNER` nor
      `STOP`, and its origin PR is the gh user's own (they all are); the others wait until that is fixed.
   6. Out of the skill's reach, for the owner: the merged origin PRs #2733, #2736, #2737, #2738 and #2836 keep their
      descriptions as merged, with `eolivelli/cassandra#<n>` references (the skill never writes a merged PR; they can
      be edited by hand on datastax/cassandra); and two squash commits on the origin feature branch name the fork in
      their messages, `e41946311c` (P02, #2737) and `8ad20c53ac` (P02's follow-up, #2836), which only a rewrite of the
      feature branch would change. Recommended: edit the five descriptions by hand; leave the commits.
   7. The integration branch: the skill commits, then `dse-to-cc5` merged; `dse-to-cc5-split-fixes` set equal to it.
      No code patch changes; `HCD-608-integration` (#132) not rebuilt (7.1.51), the lab pin not moved.
   Review: three rounds. The first found 31 points (4 major), all fixed but two, answered: the commits the feature
   branch pushes to datastax/cassandra are not checked, being already there (item 3); jq 1.6 was checked on the real
   texts with its own `sub` and `gsub` (byte for byte the same), not with a jq 1.6 binary. Fixed: a plain link to a
   branch not on origin, a closed fork PR said to be closed, "PR #80", leading zeros, long numbers and texts, close
   spellings of the list now refused or translated rather than dropped; the marks chosen once every `STOP` is settled;
   the other author's PR a `STOP` of its own; `--check`'s references and REST cost; the `PORT` texts in `--body-diff`;
   the consent's order; the merge check's PR through stdin; the owner's note; the test inputs built from the script's
   list; new negative cases (`t_body_foreign`, the leases, the plan's own text check, a title-only `--check`); #137
   reworded (item 5) and the merged leftovers recorded (item 6). The second found two regressions of the first round's
   fixes and was fixed in `8a607219df`: a `BODY` could be planned for another user's PR when its text named a PR the
   same plan ports (now never; the plan's lease also covers the author), and for a PR above a `STOP` (now none, as for
   the other actions); also "the PR #80", a number glued to a word (refused), a closed fork PR said closed before the
   reference or through its URL, a phrase of the list split by a line break, more test cases. One point answered, not
   changed: the guard list in the tracked script names the tool and vendor words; the owner's brief allows that list in
   the script, phrased without explanation. The third found no blocker; fixed in `d49037b8e9`: the lengths measured with
   a PR not on origin yet written as a nine-digit number with "the PR" kept (a text at the limit could have grown past
   it once the number was filled in), `#80#81` refused, a phrase split by a line break checked by the plan too (tested)
   and its line shown, "The #80" giving "A later PR", the lease message naming the head repository; accepted: a line
   with the word "closed" near a closed fork PR is refused even when it says something else (SKILL.md says so). Its
   re-check of those fixes found two nits, fixed in the same commit (only the first glued number looked for, its
   leading punctuation dropped), and a broader rule, kept and documented: any word without "/" glued to a number is
   refused (`file.md#12` too). `plan/patches.md` is updated (sections 7.1 and 8).

3fi. (2026-11-20) **P04's second review on #2739 answered: one import marker of a fixed name, DSE6 in the import's
   log lines; P03 merged into the feature branch, the series restacked on it.**
   1. Found at the start: the owner squash-merged P03's origin PR (`datastax/cassandra#2839`) into
      `HCD-608-dse-to-hcd2-feat` as `a35f337894`, whose only parent is `8ad20c53ac` and whose tree is that of fork P03's
      head `e04913493c`; the fork's feature branch, still at `8ad20c53ac`, is fast-forwarded to it. Fork PR #137 is
      closed with a comment (merged on datastax/cassandra into the feature branch), its branch kept, as #77, #78, #79
      and #136 were. P04 (#80) is the bottom of the stack, base the feature branch.
   2. The review. Zhao (jasonstack) approved #2739 (at `7a1e40a506`, before this batch) with two comments on
      `Dse6UpgradeNodesPersistence`; the owner: apply them. (a) "some logs still mention `CC4`": the four lines of the
      class that name the store they read say DSE6 (`Migrating local node metadata from DSE6 file-based store
      (host_id=…)`, `Migrating {} peer entries from DSE6 file-based store`, `No DSE6 local metadata found to migrate,
      falling back to system tables` at DEBUG and, with the flag dropped, the WARN `No DSE6 peer metadata found to
      migrate, falling back to system tables`). The texts of `CC4NodesFileReader`, the reader the CC4 import shares,
      and of `CC4UpgradeNodesPersistence` are unchanged (the review's first finding, answered: out of the comment's
      scope; the reply says so). No test, document or lab playbook asserted or grepped those lines. The reader
      documents quote the WARN `No CC4 peer metadata found to migrate, …` of a single node's first start in `NONE`
      (section 5, F2, and the reference's section 5 and history): kept, since the run that saw it logged it from the
      import without a marker (no stale-marker WARN), which is the CC4 import's own line. (b) "do we need the host id
      here? the host id is already part of the checksum stored in marker, then we can remove list markers method": the
      marker is one file, `nodes/.imported-by-hcd` (`IMPORT_MARKER_NAME`), no host id, no `-unknown`; `listMarkers`,
      the removal of the markers of other host ids and the WARN of a marker of another host id are gone; the marker
      write replaces an earlier marker through the temporary file `nodes/.hcd-import-marker.tmp`, as before. Checked
      case by case that nothing the name covered is lost, so the host id is not put in the marker's content: a
      replaced or rewritten `nodes/local` changes its size, modification time or CRC32; an import made without
      `nodes/local` records `local=absent`, so a local file that appears later makes the import stale (new test); a
      rollback in which DSE rewrote the files changes them as before; and another node's directory whose files match
      its own marker (a copy that kept the modification times) is caught by the check, unchanged, of the host id of
      `nodes/local` against the system tables behind a valid marker, which makes the import stale for the peers too
      (new test, the peers asserted). `handlesNodesDirectory()` and the import state look for the one file
      (`Files.readAttributes`, a regular file counts) and fail closed: a nodes directory that cannot be read fails the
      start (`Failed to read <nodes>: whether it holds the import marker cannot be told`), and so does one that can be
      read but not searched (`Failed to read the attributes of <marker>`), where the listing found no marker and the
      CC4 import ran (new test). A damaged `nodes/local` behind a marker now fails at the import (`Failed to read CC4
      local metadata from …`) rather than at the read of its host id for the marker's name. No released build wrote
      the per host id name; such a file is no marker now (a lab node upgraded with it is rebuilt from DSE, as for
      C7).
   3. The commits. P04: a third commit, `2fb5ce9256`, on the two commits of P04 rebased onto `a35f337894` unchanged
      (`git range-diff` "="), never rewriting them. Later patches that named the marker, amended in place by the
      restack: P13 (`Dse6RollbackArtefactsTest`: its javadoc names the one file, the CRC32 the marker records and what
      deleting it at a rollback adds, and its assertion on the metadata directory), P22's first commit
      (`NodeInspector`'s `NODE_RAN_HCD` reads the attributes of the one file through a new `isImportMarker`: a
      regular file counts, a nodes directory the tool may not search fails the inspection of the metadata directory
      as the listing did, which `aNodesDirectoryTheToolMayNotReadIsUnreadableNotAbsent` asserts; new test
      `theImportMarkerOfAnEarlierRunIsANote`, the literal name pinned). P15's first commit differs by the context of
      P13's javadoc only, and P23's fifth commit no longer adds the imports `NoSuchFileException` and
      `BasicFileAttributes` to `NodeInspector`, which P22 now has. Every other commit "=" in `git range-diff`. The
      preview rebuilt on `a35f337894` (the merges of P17, P18 and P26, the same messages, the IBM identity, P26's
      conflict resolved as before); P21 to P25, P40 and the DSE 5.1 series on it; P39 rebuilt on `a35f337894` with the
      documents of this batch. The heads are in `plan/patches.md` section 4 (3fi). No other file of the series names
      the marker; the fixtures' README keeps the old name where it describes a capture of an earlier build.
   4. The documents, at the source (`bc0747f431`): RUNBOOK.md and RUNBOOK-REFERENCE.md remove
      `metadata/nodes/.imported-by-hcd` at a rollback (section 4), the reference's section 3b step 3 names it among the
      files a rollback removes, its header history records the change (and its older entry says "then named");
      `plan/runbook-sources.md` follows. PREFLIGHT.md, OVERVIEW.md, SECURITY.md and RUNBOOK-DSE51.md name no marker
      file. P39 refreshed with the steps of `plan/patches.md` section 10 on local refs: `check-runbook-split.sh` PASS
      against the integration branch's port and P38's new head, no link outside the six, the publication grep empty.
      The Bob skills name no marker file.
   5. The lab (lab commit `f623d1c`, branch `dse51`, author `eolivelli@gmail.com`, made in a clone of its own):
      `rollback-node.yml` removes `metadata/nodes/.imported-by-hcd` too, the older names kept (the tarballs the lab
      runs may write any of them); syntax-checked, its deletion loop tried on a sample directory with the four names.
      No playbook greps the import's log lines. The submodule points at it.
   6. The integration branch: the port `6788991fc5` (`dse-to-cc5-split-fixes`' form, the seven files equal to P38's
      new head), then `dse-to-cc5` merged; `dse-to-cc5-split-fixes` set equal to it. Acceptance: the union of the
      series (P38's tip merged with P21, P40 and P39) against the integration tree, outside the private paths, differs
      only in the `bdp/` lines of `.gitignore`. `HCD-608-integration` (#132) not rebuilt (7.1.51): behind by 3fc, 3fd
      and 3fi.
   7. On the fork: #80's base changed to the feature branch after P04's push, then #137 closed, then every other
      branch in one atomic push with leases; #80's description (the marker, the texts, the counts, a section "Second
      review follow-up") and the chain lines of #81, #82, #83, #84, #86, #91, #92, #93 and #94 (P03 merged, #80 the
      bottom) updated, checked offline with the skill's translation and guard (nothing refused). Not synced to origin
      by this batch: the skill's next plan restacks every origin PR of the series and refreshes their descriptions;
      the replies for #2739, the squash message of P04 and the prompt for the sync and `--merge 80` are prepared for
      the owner.
   Gate (JDK 17): at P04 `CC4NodesFileReaderDseTest` (43), `Dse6UpgradeNodesPersistenceTest` (5),
   `CC4UpgradeNodesPersistenceTest` (4), `CC4NodesFileReaderTest` (13), `NodesPersistenceTest` (3), `NodesTest` (17),
   checkstyle and checkstyle-test; at P22 the same with `DsePreflightTest` (76); at P38's head the same (P11 adds two
   tests to `CC4NodesFileReaderDseTest`: 45) with `DsePreflightTest` (167) and `Dse51PreflightTest` (49), checkstyle,
   and in-JVM `Dse6RollbackArtefactsTest` (1, `test-jvm-dtest-dse`, the marker written as `.imported-by-hcd`); all
   green. Review: four rounds of the picky reviewer, every finding fixed but one, answered (the reader's CC4 texts):
   the first on P04's commit (4 minor: the reader's texts, the stale peers of the replaced-directory test, the
   untested non-searchable directory, the comment of the host id check; 9 nits), the second (two layout nits), the
   third on P13 and P22 (P13's javadoc on what the marker records; `NodeInspector`'s `exists()`, which counted a
   directory and silently dropped a non-searchable one, the latter also failing
   `aNodesDirectoryTheToolMayNotReadIsUnreadableNotAbsent`), the fourth (the cause in the exception text, a javadoc
   line). `plan/patches.md` is updated (sections 2, 4, 5, 6, 7.1, 8 and 10).

3fj. (2026-11-20) **The sync skill made cheap to run: a short SKILL.md, one command, a compact summary with the detail
   in files, a short consent bound to the plan file.**
   1. The request. The owner: "The bob skill to sync PR uses too many tokens, we have to simplify it". Measured at the
      start (`.bob/skills/dse6-pr-sync` at `e2660840e8`): SKILL.md 77 441 bytes, 969 lines, read in full at every use;
      a sync took the status, `--body-diff` and `--plan`, each printing several lines per PR of the 40 of the series,
      and SKILL.md had Bob repeat the steps, the consent, the diffs and the final table word for word.
   2. SKILL.md (134 lines, 8 146 bytes) keeps what Bob needs to act: the prerequisites in one command, the sync in
      one command (`--plan`), the fixed shape of the reply (the summary lines as printed, every line that needs
      attention, the path of the files, the `CONSENT=` text word for word, the only text quoted), the run of the plan,
      the other commands, `--merge`, when to report and stop, the never list in three bullets. It says never to read
      `pr-sync-status.sh` or `test/`. Everything else moved to the new `REFERENCE.md` (about 91 KB, read one section at
      a time with the `sed` command SKILL.md gives): the layout, the stacks, the feature, preview, integration and
      project branches, the old layout, the titles and descriptions, the output and its files, the values of `NEXT`,
      one section per kind of `OWNER`, `SKIP`, `WAIT` and `STOP`, SAML, the errors, `--check`, the sync, the consent,
      the plan script and each kind of `STEP_FAIL`, the retarget, the merge, the prerequisites in detail, the full never
      list. Every `STOP`, `OWNER`, `SKIP`, `STEP_FAIL`, `PLAN_CHANGED`, `PLAN_EXPIRED`, `MERGE=REFUSED` and `ERROR` line
      names its section (`see REFERENCE.md#<id>`).
   3. The output (`pr-sync-status.sh`; the decisions unchanged, only the presentation). Every mode but `--json` writes
      `status.txt` (the full table), `texts.txt` (every body diff and every text a `PORT` writes) and `plan.txt` (every
      step and the long consent, `CONSENT_DETAIL=`) to a run directory `~/.cache/dse6-pr-sync/run-<time>-<pid>/`, kept a
      day, and prints a summary bounded in lines: the feature branch's row, the counts, then what needs attention (the
      SAML read-only line, `OLD_LAYOUT`, `ORIGIN_LABEL_MISSING`, every `STOP` and `OWNER` row with the owner's command,
      the `SKIP` PRs grouped by the PR they wait for), then the PRs grouped by `NEXT` on one line each, `DONE` as a
      count, one short line per text written on datastax/cassandra (`+<added>/-<removed>`) and, when they are 40 lines
      or fewer, the changed lines themselves. `--plan` alone is a sync; the status and `--body-diff` stay, optional.
      `--verbose` gives the old output (with the long consent as `CONSENT_DETAIL=`). The plan script, without
      `--verbose`, writes its steps to `plan-run.log` and prints its failure, the merge's lines and one end line naming
      the new PRs. Not done (optional in the brief): a cache of the REST reads between runs.
   4. The consent: `CONSENT=yes, run sync plan <id>: <k> force-push(es), <k> base change(s), <k> description
      rewrite(s), <k> new PR(s)[, <k> description fill(s)][, <k> push(es) without force][, <k> label(s)] on
      datastax/cassandra[; … on eolivelli/cassandra][; <s> not touched (STOP, OWNER or SKIP)[, <a> of them left on old
      commits above a rebased stack]]`, and for a merge `yes, merge #<n> at <sha> into HCD-608-dse-to-hcd2-feat as plan
      <id>[ DESPITE <reasons>][; marking it ready for review first]; then fast-forward eolivelli
      HCD-608-dse-to-hcd2-feat to the squash`. `<id>` is the first 8 hex digits of the plan file's git blob hash; the
      `RUN=` line passes it (`bash <plan file> <id>`) and the plan script refuses to run when its own hash differs
      (`PLAN_CHANGED`, before the run mark, the expiry and every lease). What the owner sees of the texts before the
      consent is the owner's rule of the brief ("never print full diffs or full description texts on stdout unless a
      `--verbose` flag is given"): the counts and the changed lines when few, the files otherwise.
   5. Commits on `dse-to-cc5-integration` (author and committer `enrico.olivelli@ibm.com`): `341caa4892` (the change),
      `c44bf59f21`, `7c334ae702` and `e792cf442a` (the review's findings). Mock suite: the scenarios run with `--verbose`; every short
      consent the suite sees is checked against the writes counted from its own plan file; new scenarios
      `t_compact_series` (40 PRs ported, then restacked with 40 descriptions changed: the summary within 12 lines, the
      files, the plan's two lines), `t_plan_id` (a plan file changed after the consent, a wrong or no id, the compact
      failure lines, a `STOP` with its section and the PRs above on one `SKIP` line) and `t_skill_files` (SKILL.md
      within 200 lines and 8 192 bytes, the section each kind of `STOP` text names, every section named exists);
      compact checks in nine other scenarios; 1061 checks in 61 scenarios, all green.
   6. The real data, read-only (the fork PRs with `gh`, the 46 origin PRs once each with unauthenticated REST, the
      branches fetched into scratch mirrors, the script run against them through the suite's fake `gh`, nothing written
      anywhere): P04 merged as #2739, the series not restacked on it, so 17 PRs `RETARGET` (#81 and the stack above it)
      and 22 `DONE`. Before and after, stdout of each mode: status 21 510 bytes / 325 lines and 430 / 5; `--plan` 24 246
      / 333 and 1 145 / 8; `--check 81` 4 126 / 23 and 2 109 / 19; the plan run 7 316 / 66 and 275 / 2; the status after
      it 19 498 / 324 and 346 / 4; stderr 1 999 bytes per run before, none after. With every fork description changed
      (38 `BODY`): `--plan` 35 658 / 372 and 2 573 / 12, `--body-diff` 35 086 / 533 and 1 912 / 5. The paths in these
      runs are about 130 characters longer than on Bob's machine. A typical sync (SKILL.md, the plan, its run, the
      status after, Bob's reply), at four bytes a token: about 39 000 tokens before, 3 000 after; with 38 descriptions
      changed, about 64 000 before, 3 600 after.
   7. The integration branch: the skill commits, then `dse-to-cc5` merged; `dse-to-cc5-split-fixes` set equal to it.
      No code patch changes; `HCD-608-integration` (#132) not rebuilt (7.1.51); nothing written on datastax/cassandra.
   Review: three rounds of the picky reviewer. The first (4 major, 9 minor, 13 nits): the reply template dropped rows
   that need attention, the consent no longer showed the texts (answered: the owner's rule of the brief, recorded; the
   changed lines added when few), the short consent left out the description fills, the label creation, the PRs above
   a rebased stack and the merge's draft and fast-forward, the tests checked only the long consent (now every short
   consent against its plan file); `row_anchor` misrouted some texts, fd 3 opened late, a subshell refusal reported
   twice, the `SKIP` walk named a `DONE` PR, stale and duplicated passages of REFERENCE.md, long lines. The second
   (1 major answered as above, 3 minor, 7 nits): wordings, the merge consent's separators, the hash of a relative path,
   the verbose differences documented. The third found no blocker, three nits (a long line, the full list of the
   verbose differences, the resolution of the plan's own path), fixed. The owner's rule on the texts comes from the
   batch's brief, given through the coordinator. `plan/patches.md` is updated (7.1).

3fk. (2026-11-23) **P05's review on #2740 answered: the refusal of a start without the mode before the commit log
   starts, "Let" in the override's javadoc; P04 merged into the feature branch, the series restacked on it.**
   1. Found at the start: the owner squash-merged P04's origin PR (`datastax/cassandra#2739`) into
      `HCD-608-dse-to-hcd2-feat` as `f1062fa373`, whose only parent is `a35f337894` and whose tree is that of fork P04's
      head `2fb5ce9256`; the fork's feature branch was already at `f1062fa373` (fork and origin heads of every branch of
      the series equal, the series not restacked). Fork PR #80 is closed with a comment (merged on datastax/cassandra
      into the feature branch), its branch kept, as #77, #78, #79, #136 and #137 were. P05 (#81) is the bottom of the
      stack, base the feature branch.
   2. The review. Zhao (jasonstack) approved #2740 (at `cfbf50d80b`, before this batch) with two comments. (a) On the
      javadoc of `INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS`, a suggestion: "Let a node start …" for "Lets a node
      start …"; applied, the lines after it unchanged (they read on). No other text of P05, of the later patches or of
      the documents restates that line; P31's extension ("It lets a node start in the same way …") still reads after it
      and is kept. (b) On the entry `checkDsePeersWithoutFlag` of the default list: "commit log is started before
      startup checks, is it safe? should we move `checkDsePeersWithoutFlag` before commitlog". The analysis, from the
      code: `CassandraDaemon.setup` runs `migrateSystemDataIfNeeded` (a no-op on a node whose marker exists: the start
      in `DSE_6` that wrote it already ran it), JMX, the nodetool extensions, the security manager, `logSystemInfo` and
      `mlockall`, none of which writes to the node's directories; then `CommitLog.instance.start()`, whose construction
      runs `DatabaseDescriptor.createAllDirectories` (directories only) and whose
      `AbstractCommitLogSegmentManager.start` creates the first segment before it returns (the allocator thread prepares
      a second one), of the version of `CommitLogDescriptor.currentStorageVersion`: 7 with `storage_compatibility_mode`
      `HCD_1` (which `DSE_6` requires) or `CASSANDRA_4`, 110 (`VERSION_DS_20`) with `NONE` or `UPGRADING`; then the
      startup checks, the refusal among them, before the system keyspace check, the import of P04 (in
      `checkSystemKeyspaceState`, through `Nodes`), `persistLocalMetadata`, the schema load, the replay
      (`recoverSegmentsOnDiskWithArchive`, which archives and renames: P08's `.replayed`; *deletes since 3fp*), hints
      and every flush. So nothing is replayed, archived, deleted, imported or flushed before the refusal; only the new
      segments are written.
      With `HCD_1` they are harmless (a retry in `DSE_6` accepts version 7, and the rollback of the runbook removes
      `commitlog/CommitLog-7-*.log`). With `NONE` or `UPGRADING` (a flag drop made together with the storage mode, or a
      storage mode changed while the marker or the record is left) they were a real hazard: the retry with `DSE_6`
      restored, the remedy the refusal names, was refused by `checkDse6Artefacts` ("the node already ran without it …
      Restore the node from its pre-upgrade snapshot"), and a rollback to DSE stopped at the preflight's
      `COMMITLOG_VERSION`, which must count only version 7. Shown by the new test before the change: the refused start
      left `CommitLog-110-<id>.log` segments (5 MiB each in the test configuration). The same holds for P29's extension
      of the check (`NONE` refused by the DSE 5.1 files; the retry in `DSE_5_1`, whose rule refuses any version above
      7). The other DSE checks at that place are not subject to it and keep their place: `checkDse6Artefacts` (P05,
      extended by P29 for `DSE_5_1`) runs in a mode whose storage mode writes version 7, which neither rule refuses;
      P08's segments are moved aside at the replay, after every check (*deleted since 3fp*).
   3. The change (P05's second commit, on its first rebased onto `f1062fa373` unchanged): `checkDsePeersWithoutFlag`
      leaves the default list; the new `StartupChecks.verifyBeforeCommitLogStart` runs it, through the new
      `CassandraDaemon.runStartupChecksBeforeCommitLogStart`, which `setup` calls right before
      `CommitLog.instance.start()`; the in-JVM `Instance` makes the same call before it starts the commit log (found by
      the review: without it the in-JVM nodes no longer ran the check). The check reads only files of the metadata
      directory and needs nothing the commit log or the other checks set up; not gated (it must run with `NONE`). A
      one-line comment at the check names where it runs. New test `Dse6StartupRefusalTest`: `CassandraDaemon.setup` with
      `NONE`, `storage_compatibility_mode: NONE` and the marker: refused, the data, commit log, metadata, hints, saved
      caches and CDC directories unchanged (sizes and modification times), `checkDse6Artefacts` in `DSE_6` then finds
      nothing; `Dse6StartupChecksTest` asserts the check is out of the default list. No reader document states the
      order, so none changes; P39 is rebased only.
   4. The restack. Every branch rebased bottom-up with `git rebase --onto` in the existing order and bases, the preview
      rebuilt on `f1062fa373` (the merges of P17, P18 and P26, the same messages, the IBM identity, P26's conflict
      resolved as before), P21 to P25, P40 and the DSE 5.1 series on it, P39 rebased onto `f1062fa373` (its tree: the
      old one plus P04's diff). One conflict: P34's first commit (`CassandraRelevantProperties`, the new property
      inserted above the changed javadoc line), resolved with the commit's side and "Let". Every tree is the old one
      plus the follow-up's diff. `git range-diff` "=" for every commit but P05's new one and four that differ by context
      only: P12 (the list entry above `checkDse6GossipedDseVersion`), P29's first commit (the comment in the check's
      body), P31's second and P34's first (the javadoc's first word). The heads are in `plan/patches.md` section 4
      (3fk).
   5. On the fork: P05's branch pushed first, then #81's base changed to the feature branch, then #80 closed, then every
      other branch in one atomic push with leases. #81's description (the check's place, the files, the gate, a section
      "Review follow-up", the chain) and the chain lines of #82, #83, #84, #86, #91, #92, #93 and #94 (P04 merged, #81
      the bottom) updated, checked offline with the skill's translation and guard (nothing refused). Not synced to
      origin by this batch: the skill's next plan restacks every origin PR of the series and refreshes their
      descriptions; the replies for #2740, the squash message of P05 and the prompt for the sync and `--merge 81` are
      prepared for the owner.
   6. The integration branch: the port `5987a2eac0` (the six files equal to P38's new head), then `dse-to-cc5` merged;
      `dse-to-cc5-split-fixes` set equal to it. Acceptance: the union of the series (P38's tip merged with P21, P40 and
      P39) against the integration tree, outside the private paths, differs only in the `bdp/` lines of `.gitignore`.
      `HCD-608-integration` (#132) not rebuilt (7.1.51): behind by 3fc, 3fd, 3fi and 3fk.
   Gate (JDK 17): at P05 `Dse6StartupRefusalTest` (1), `Dse6StartupChecksTest` (33), `DsePeersRecordTest` (12),
   `StartupChecksTest` (15), `CompatStatusTest` (8), in-JVM `Dse6ModeSmokeTest` (2), checkstyle, checkstyle-test and
   rat-check; at P38's head `Dse6StartupRefusalTest` (1), `Dse6StartupChecksTest` (38), `Dse51StartupChecksTest` (24),
   `DsePeersRecordTest` (20), `StartupChecksTest` (15), `Dse6UpgradeGuardsTest` (27), `Dse6SaiVersionPinTest` (21),
   `CompatStatusTest` (19), in-JVM `Dse6ModeSmokeTest` (2) and `Dse51ModeSmokeTest` (5), checkstyle and
   checkstyle-test; all green. Review: three rounds of the picky reviewer. The first (1 major, 6 minor, 9 nits): the
   in-JVM `Instance` no longer ran the check (now it calls the new daemon method); the rollback clause (kept, reworded,
   with the reason: the runbook's rollback removes only version 7 and its preflight blocks on any other version); the
   texts that would have turned wrong with the DSE 5.1 patches ("two files", "the NONE check"); the place of the check
   named at its definition; the test (the marker deleted after it, the modes restored, the CDC directory, modification
   times, the check asserted alone first, the exception's type, the migration of the local system data qualified); "two
   segments" (the second is the allocator's spare); the commit message's gating paragraph and the rule for other callers
   of `withDefaultTests` (any one outside this repository is the owner's to check). The second: a javadoc that said why
   but not what (fixed) and an informational nit (a refusal in `Instance` exits the in-JVM JVM, as every check of
   `runStartupChecks` does already; no change). The third found nothing. `plan/patches.md` is updated (sections 2, 4 and
   7.1).

3fl. (2026-11-24) **P05 merged into the feature branch; the series restacked on it by a script, no test run.**
   The owner squash-merged P05's origin PR (`datastax/cassandra#2740`) into `HCD-608-dse-to-hcd2-feat` as `454304a787`
   (parent `f1062fa373`, the tree of fork P05's head `d964560c72`); the fork's feature branch was already there. P09
   (#85) is the new bottom, base the feature branch; #81 closed with a comment, its branch kept. A pure rebase: every
   head's tree equal to the old one (P39's: the old one plus the squash, its own diff unchanged), every commit "=" in
   `git range-diff`, the preview's three merges rebuilt with their messages and identity; so, by the owner's
   instruction (7.1.61), no build, test, checkstyle or review. Done with the new `plan/restack-series.sh` (the stack in
   `plan/restack-series.txt`; a dry run by default, `--push` for the leased pushes, the base change and the close).
   The chain lines of #82, #83, #84, #86, #91, #92, #93 and #94 updated, checked offline with the skill's translation
   and guard. Heads in `plan/patches.md` section 4 (3fl). Integration branch: `dse-to-cc5` merged only.

3fm. (2026-11-26) **The lab runs DSE 5.1.51 → HCD 2.0 with internode TLS `all`: green end to end.** The owner: "most
   of the production deployments use TLS, it is very important that it works".
   1. The lab (branch `dse51`, `0cafa1a`, `5ef325c`, `8b3d1e1`, author `eolivelli@gmail.com`, made in a clone of its
      own; the submodule points at `8b3d1e1`): the dse role renders DSE 5.1's one `store_type` in both encryption
      blocks (DSE 5.1 refuses `keystore_type`/`truststore_type`); `tls_checks.yml` takes `internode_encryption` `none`
      or `all` with DSE 5.1 and still refuses `dc`, `rack` and client TLS; `internode-tls-check.yml` checks an upgraded
      node in `DSE_5_1` as one in `DSE_6` and adds, with DSE 5.1, the DSE 5.1 nodes' listeners and SSL error lines
      (system.log and debug.log, rotated files included) and each upgraded node's versions, protocols and ciphers in
      and out. DSE 6 renders, saves and prints as before (rendering diffed for 6.8.65, 6.9.26, 5.1.51 with `all` and
      `none`).
   2. Found by the first start of the run (`demo-5151-one-dc-20261126T084503Z`, kept): every DSE 5.1 node saw only
      itself, "No trusted certificate found" both ways. DSE 5.1.51's `DseConfigurationLoader` sets
      `server_encryption_options.algorithm` to `DseServerReloadableTrustManager`, whose `reloadTrustManager()` loads the
      truststore with `KeyStore.load(in, null)`: the encrypted certificate bag of a keytool PKCS12 truststore then
      reads as empty. A lab fault, not a product one: the lab now imports the CA with
      `-Dkeystore.pkcs12.certProtectionAlgorithm=NONE` for DSE 5.1, rebuilds a truststore DSE 5.1 cannot read without
      its password and asserts it after a rebuild. HCD 2.0 opens the same file with its password. RUNBOOK-DSE51.md
      section 3b step 3 says so.
   3. The skill: `--internode-tls all` (DSE 5.1 only, any order with `--new`), kept in the settings file and the
      run data (`internode_tls`, shown in the report when `all`), `tlsck`, five TLS checks (`05-tls`, `07a-tls`,
      `07b-tls`, `08-tls`, `09-tls`). dse-picky-reviewer: three rounds, every finding fixed.
   4. The run `demo-5151-one-dc-20261126T090633Z` (HCD 2.0 packaging of the public integration view `ce317eec48`,
      small VMs, one data center): every step as expected, no rerun, steps 3 to 9 in 67 minutes. DSE 5.1 nodes on
      7001 only; the upgraded node in `DSE_5_1` on 7000 and 7001 (its INFO line), the DSE 5.1 nodes connected to it on
      7001 and dialled there at version 11, upgraded nodes between them on 7000; TLSv1.3 (`TLS_AES_128_GCM_SHA256`,
      `TLS_AES_256_GCM_SHA384`) between Java 8u514 and JDK 17 with no protocol or suite set; no unencrypted
      connection and no SSL error line in any check; after the flag drop 7000 alone. Mixed checks 275 and 31 passed,
      both refusals, the rollback with 3 serial reads and no ERROR line, counts unchanged, canary `wrong_reads=0`.
      `run data: ok (106 records)`, report green. No server code changed.
   5. The reader documents (RUNBOOK-DSE51.md, OVERVIEW.md, SECURITY.md) now list internode TLS `all` as validated in
      one data center; `dc`, `rack` and client TLS remain not validated. P39 and the series branches are not
      refreshed by this batch (pending); `HCD-608-integration` not rebuilt.

3fn. (2026-12-01) **P06's review: changes requested, fixed by the reviewer; one follow-up on P06; every patch above P06
   rebuilt; three decisions reversed.**
   1. The review. Jeremiah Jordan reviewed P06 (fork #82, origin `datastax/cassandra#2741`) on 2026-11-30 and requested
      changes with five comments, from which the review guide draws its rules R1 to R5 (item 8): keep no list or
      reporting surface that no decision reads; no no-op stand-in for a case a check already refuses; write what DSE
      writes (`GRANT MODIFY` as `MODIFY`); let the node fill the reverse index of the permissions rather than a runbook
      step; build both sides of a case-insensitive match with the same call. He wrote the fixes himself as
      `datastax/cassandra#2855`, three commits on P06, ref `origin/dse6/p06-auth-index-review-fixes`: `44abe4628f0` (a
      DSE index class handled as without the mode, no `NoopIndex` in the mode, `IndexMetadata.validate` and `NoopIndex`
      as before the series, the DSE 6.8 SAI alias registered with `toLowerCase()`, `CREATE CUSTOM INDEX` with DSE's SAI
      class name refused in every mode), `a930fba418f` (`GRANT MODIFY` writes `MODIFY` in `DSE_6`; the static list of
      lone DSE grants, its scan hooks, the two MBean attributes, the `NodeProbe` methods and the `compatstatus` line
      "DSE UPDATE/TRUNCATE alone" removed; the WARN per lone grant kept), `134114f7023` (outside the mode
      `CassandraAuthorizer.setup` fills `system_auth.resource_role_permissons_index` when `role_permissions` has DSE's
      `grantables` column and the fill is not recorded in `system."IndexInfo"`; `revokeAllOn` filters `role_permissions`
      until then). The owner accepted them; they stay as written (author, message), never rewritten.
   2. The review of the three commits (no blocker, 18 findings) and where each went: 2 (`GRANT MODIFY` in the mode could
      write nothing on a row holding the pair or on a stale `LOCAL_ONE` read), 4 (an unpaged read and a parse per row),
      6 (executor lifecycle), 9 (GRANT and REVOKE logging what they read), 10 (the `grantables` comment), 14 (a dead
      assertion), 15 (the Turkish locale test) and 18 (the repeated INFO line) in P06's follow-up `df8bf6d2aa5`; 1 (an
      index class the node cannot load reaching the mixed phase) in P17's new commit `9d04ba419a9` and in the runbooks
      (no DDL on DSE in the mixed phase, P0's preflight before each node, the recovery: roll back, then `DROP INDEX` on
      DSE and upgrade again only while no other node runs HCD 2.0, else report, never the ignore property on part of the
      cluster); 3 (no fill after DSE 5.1, which has no `grantables`) in P33's new commit `40fe735896a`; 5 (the per-node
      "filled" record) accepted, item 4; 7 (a grant held by a minority of replicas before F3 can be missed by the fill)
      stated as a limit in the runbook, the fill not run again; 8 (the fill not gated by the mode) recorded, item 4; 11
      (the stage gate and the documents) by this entry and the reader documents; 16 (the realistic sequence of the fill)
      in P15's new in-JVM test `1a3bf33616b`; 17 (`CassandraAuthorizerDse6Test` at P14) in P14's first commit; 12 (the
      wording of the reviewer's commit messages) and 13 (`IF NOT EXISTS` a no-op only for a byte-identical class string;
      the reviewer's message says it for an index loaded from DSE) left, the reviewer's commits being kept.
   3. P06's follow-up `df8bf6d2aa5` ("follow-up of the P06 review fixes (GRANT MODIFY always written in the mode, paged
      fill)", 6 files, +237/−76): in `DSE_6` a grant of `MODIFY` on a data resource (`GRANT MODIFY`, `GRANT ALL`, a
      creator's permissions) writes the name `MODIFY` whatever the `LOCAL_ONE` read found, the set returned to the
      statement unchanged; the read of GRANT and REVOKE logs neither the pair nor a lone name (`permissions()` takes a
      flag); the fill reads `role_permissions` 1000 rows a page at the auth read consistency level, prepares the INSERT
      once, stops before its next write once `StorageService#isShutdown` (no record), is scheduled once per JVM, passes
      a `Throwable` to `JVMStabilityInspector` and tries again, and logs the wait for schema agreement at most once a
      minute; the `grantables` comment says why the column is kept. Tests: `CassandraAuthorizerDseRowsTest`,
      `CassandraAuthorizerDse6Test`, `Dse6IndexClassesTest` (the ignore property in both modes),
      `IndexMetadataTurkishLocaleTest`. *Amended (2026-12-02, decision 3fr, the reviewer's `0f2351e64ad`): only `GRANT
      MODIFY` writes `MODIFY` whatever the read found; `GRANT ALL` and a creator's permissions leave a row holding the
      pair (or `MODIFY`) as it is; the fill no longer stops at drain, is not guarded once per JVM and catches
      `Exception`, without `JVMStabilityInspector`.*
   4. Reversed or new decisions. (a) "Keep the pair" (`plan/patches.md` 7.1.16, 3dt) is superseded: in `DSE_6` and
      `DSE_5_1` a grant of `MODIFY` writes the name `MODIFY`, which DSE honours for writes and truncate and whose
      `REVOKE MODIFY` and `REVOKE ALL` remove it; an upgraded node's `REVOKE MODIFY` removes `MODIFY`, `UPDATE` and
      `TRUNCATE`. *Amended (2026-12-02, decision 3fr): `GRANT ALL` and a creator's permissions keep a pair the row
      holds, as DSE's do.* (b) Stage 4's "an unknown custom index class loads as `NoopIndex` with a `WARN` in `DSE_6`"
      is reversed: no no-op index in any DSE mode; the startup check of the mode refuses an index class this software
      cannot load (P17 for `DSE_6`, P33 for `DSE_5_1`). (c) The manual rebuild of the reverse index (3g, the open
      decision of the lab M1 notes, runbook F4) is replaced by the fill each node makes at its first start with `NONE`;
      F4 keeps its number and anchor and becomes a wait: no `DROP` until every node has logged the fill and F3 has run.
      (d) The fill and one local `IndexInfo` read run outside the mode: a deliberate exception to "every new branch is
      gated by the mode" (`plan/patches.md` 1.2); a cluster that never ran DSE pays a metadata lookup and one local read
      at setup and at each drop of a resource. (e) The record of the fill is per node: every upgraded node fills the
      whole index once, a node added or replaced later after DSE 6 too (idempotent writes); accepted. (f)
      `AuthConfig.refuseWhatNeedsTablesDseLacks` is renamed `validateAgainstDseSystemAuth` (asked in P14's review).
   5. DSE facts re-observed on 2026-12-01 on single DSE 6.8.65 and 6.9.26 nodes, identical on both: `GRANT MODIFY`
      stores `MODIFY` (deprecation warning); a stored `MODIFY`, also one written raw, authorizes INSERT, UPDATE, DELETE
      and TRUNCATE; `REVOKE MODIFY` removes only the literal `MODIFY` (on a row holding only the pair: nothing, warning
      "was not granted MODIFY"; on a row with all three: the pair stays); `REVOKE UPDATE` and `REVOKE TRUNCATE` never
      remove `MODIFY`; `GRANT ALL` on a table or keyspace and a table creator's permissions store `UPDATE` + `TRUNCATE`,
      never `MODIFY`; `REVOKE ALL PERMISSIONS` removes every stored name, a literal `MODIFY` included; `DROP ROLE`
      deletes a row holding only `MODIFY`. The 6.8.65 node was driven with the 6.9.26 `cqlsh`.
   6. The rebuild. Every branch above P06 rebuilt locally as `rework/<branch>` on P06's new head, nothing pushed.
      Edited: P14 (approved on `datastax/cassandra#2752` by a reviewer on 2026-12-01 at its old head `a6c045ba56`; the
      first commit changed only for the fill, the javadoc of `maintainsResourceIndex`, the class javadoc and the fill
      test of `CassandraAuthorizerDse6Test`, which switches to `NONE` before the keyspace setup, finding 17; plus the
      rename commit `80eb1b1b647` the reviewer asked for), P15 (first commit: the javadoc of `grant` and
      `Dse6IndexClassesTest` under the freeze; new `f3d09855662`, a unit test that DSE's `grantables` survives the first
      start outside `DSE_6`, and `1a3bf33616b`, the in-JVM upgrade sequence of `Dse6ResourceIndexFillTest`), P16 (the
      access-control check logs the lone grants itself, at startup and when a cluster-wide read finds a different set;
      no list, no MBean attribute; the message notes that a whole cluster restarted in `DSE_6` one node at a time needs
      `dse_restrictions_local_check_only` on its first nodes, or its nodes started together), P17 (texts of the DSE-only
      index refusal, in every mode, with the rollback remedy; new `9d04ba419a9`, the startup check refuses an index
      class this software cannot load, by `Dse6NonCoreTraces.indexClassLoad`), P23 (a javadoc reflowed; new
      `3a8102952d8`, `UNLOADABLE_CLASS` uses the node's test and says the node refuses to start), P28 (the rename), P31
      (`compatstatus`'s class javadoc without the lone grants), P33 (its messages and code: data resources treated as in
      `DSE_6`, an unloadable index class refused at startup in `DSE_5_1`; new `40fe735896a`, the DSE 5.1 fill trigger,
      item 7), P34 (its message names the DSE 5.1 case of `Dse6ResourceIndexFillTest`), P35 (the DSE 5.1 node inspection
      leaves the unloadable index classes to the schema inspection), P36 (the `UNLOADABLE_CLASS` text in its rebased
      commits; new `dbcf7669cde`, the `SASI_INDEX` text "HCD 2.0 has no SASI, so an upgraded node refuses to start with
      them"); the preview rebuilt with its three merges (P17, P18, P26; the same messages and identity). Replayed
      unchanged ("=" in `git range-diff`): P07, P13, P19, P20, P26, P21, P22, P24, P25, P40, P27, P29, P30, P32, P37,
      P38. The heads in `plan/patches.md` section 4 (3fn), each patch's entry and the status table. Gates as run, from
      the commit messages (JDK 17): at P06 the tests of item 3; at P14 `AuthConfigDse6Test`, `AuthConfigTest`, the gate
      of its first commit with `CassandraAuthorizerDse6Test`; at P15 `CassandraAuthorizerDse6Test`, in-JVM
      `Dse6ResourceIndexFillTest` (2), checkstyle-test; at P17 `Dse6NonCoreTracesTest`, `Dse6IndexClassesTest`,
      `DseSchemaLoadTest`, `CompatStatusTest`, in-JVM `Dse6GuardsTest`; at P23 `DsePreflightTest` (164),
      `Dse6NonCoreTracesTest` (20); at P33 `CassandraAuthorizerDse6Test` (12), in-JVM `Dse6ResourceIndexFillTest` (3);
      at P36 `Dse51PreflightTest`; at P38's head the build and `Dse6UpgradeGuardsTest` (27), `SchemaTest` (5),
      `AuthConfigTest` (3), `DseSystemKeyspacesTest` (5), `MigrationCoordinatorTest` (15), `ResourcesTest` (5),
      `CreateIndexStatementTest` (3), in-JVM `Dse6GuardsTest` (9) and `Dse6ResourceIndexFillTest` (3), the full gate of
      the final head of the series (`5c000efd692`), passed on 2026-12-01; all green.
   7. The DSE 5.1 fill trigger (P33's new commit `40fe735896a`): DSE 5.1's `role_permissions` has no `grantables`
      column, so in `DSE_5_1` `StorageService#doAuthSetup` has `CassandraAuthorizer` record, whatever the configured
      authorizer, that this node owes the fill: a row of `system."IndexInfo"` named
      `resource_role_permissons_index_fill_owed`, written once, kept after the fill, logged at INFO
      "system_auth.resource_role_permissons_index may lack grants DSE 5.1 made: this node fills it once it runs with
      internode_compatibility_mode NONE"; recorded also when `system_auth` has the table (DSE 5.1 is not known to
      maintain it); the fill is scheduled in no DSE mode; a rollback to DSE 5.1 restores the `system` tables of the
      snapshot. Decided by the owner (2026-12-01): no code for a DSE 5.1 node started without the mode (the runbook
      requires the mode); the record stays written in `DSE_5_1` only. A node added after the upgrade from DSE 5.1 fills
      nothing; the index, one replicated table, is filled by the upgraded nodes.
   8. The review guide (local `rework/dse6/review-guide`, the reference, two commits, `3f4c9272491` and `ec8c478fef9`,
      after two review rounds): `3f4c9272491` records the rules R1 to R5 drawn from the five comments and refreshes the
      briefs of P06 and P14 to P17; `ec8c478fef9` refreshes the briefs of P23 and P28 to P36, re-checks P27 to P38
      against R1 to R5 and applies the review of the guide, its candidates left as reviewer questions; every open patch
      re-checked against the rules; the candidates found stay questions in the briefs of their patches, not findings
      (the owner, 2026-12-01: leave them as questions).
   9. The reader documents (`RUNBOOK.md`, `RUNBOOK-REFERENCE.md`, `RUNBOOK-DSE51.md`, `OVERVIEW.md`, `SECURITY.md`,
      `PREFLIGHT.md`) updated at the source on this branch: F4, `GRANT MODIFY`, the lone grants, the index classes. Done
      locally: the port to `dse-to-cc5-split-fixes` (`rework/dse-to-cc5-split-fixes`, `8dccfbbc2d`, to be pushed; proven
      by comparison: the integration branch differs from the new top of the series exactly as it differed from the old
      one; gate green: 19 unit classes, 484 tests, in-JVM `Dse6ResourceIndexFillTest` (3), checkstyle),
      `dse-to-cc5-integration` to be fast-forwarded to the same commit plus the merge of these documents at the push.
      Still to do: the refresh of the documentation patch P39; the lab playbook step that rebuilds the reverse index
      (`drop-compat.yml`, `rebuild_permissions_index.py`), unnecessary for DSE 6 and DSE 5.1; the push of the rebuilt
      series and the sync to origin (#2741's head and every origin PR above it); `HCD-608-integration` (#132) not
      rebuilt.
   10. The two documentation commits of this round went through two review rounds on 2026-12-01: every finding applied
       but M2 (a cluster without `CassandraAuthorizer`), not applied by owner decision (2026-12-01): HCD always runs
       with `CassandraAuthorizer`, and the case is not supported and not documented.
   11. Open nit for P23, not fixed in code this round: the tool's `UNLOADABLE_CLASS` message says "an upgraded node
       refuses to start with them" also for an index with no `class_name` option, which the node's startup check skips
       (`PREFLIGHT.md` says so).

3fo. (2026-12-02) **P15's review: no lost-node silence, bulk loads refused, no messaging flag; a node without the mode
   refuses the removals; P15 changed, the series above it rebuilt; the sync skill's author check widened.**
   1. The review. Zhao reviewed P15 (fork #95, origin `datastax/cassandra#2755`) on 2026-12-02, with three points. (a)
      The lost-node silence goes: no `cassandra.internode_compatibility_mode.lost_node_silence_seconds`, no default of
      the largest of 30 minutes, `max_hint_window` and twice the ring delay, no startup check
      (`StartupChecks.checkLostNodeSilence`) and no `StorageService.DEFAULT_RING_DELAY_MILLIS`; a node is lost for the
      guards when it is down for the node that runs the command and of a known kind (a DSE 6 node, or a node of this
      software), and the operator makes sure it will not come back, as for `removenode` in any cluster. The usual
      protections stay: `removenode` refuses a node alive to the coordinator, and `removenode` and `assassinate` fail
      when the node's gossip generation (for `assassinate`, also its heartbeat) changes during the ring delay.
      `removenode` (streaming) still needs every DSE 6 node still in the cluster to be lost; `assassinate` and
      `removenode force` do not. The defect that motivated it: `removenode` refreshes the gossip update timestamp of its
      target (`Gossiper.advertiseRemoving`), on which the silence was measured, so a failed removal postponed
      `removenode force` and `assassinate` by a whole window. (b) `DseUpgradeGuards.pre40Peers()` reads no messaging
      versions in a tool or a client (`DatabaseDescriptor.isClientOrToolInitialized()`) instead of keying on
      `MessagingService.isInstantiated()`, which is gone: P15 no longer changes `MessagingService`. (c) An incoming bulk
      load (a `StreamInitMessage` of `BULK_LOAD`: `sstableloader`) is refused by `StreamDeserializingTask` while the
      upgrade is in progress (`DSE_6`, or `NONE` with a DSE 6 peer recorded), the same rule as `nodetool import` and
      `refresh`: the receiving node logs a WARN with the plan id and counts it under `bulk load` in `nodetool
      compatstatus`, once per stream session; the sender gets `SESSION_FAILED`; no session is created.
   2. A consequence of (a), drawn by the rework: a node without the mode never sees a DSE 6 node up (it completes no
      echo with one), so without the silence it would count every DSE 6 node as lost. While DSE 6 nodes are recorded it
      refuses `removenode`, `assassinate` and `removenode force` outright: "<operation> is refused while the DSE 6
      upgrade is in progress (internode_compatibility_mode: NONE, but DSE 6 peers are in the cluster: [<peers>]); a node
      without the mode cannot tell a DSE 6 node that is down from one that is up: run the removal from a node in
      internode_compatibility_mode DSE_6" (from P31 on: "… DSE_6 (DSE_5_1 in an upgrade from DSE 5.1)"); the removal is
      run from a node in the mode. The procedure does not reach that refusal once every node runs `NONE` (F1 leaves no
      DSE node), so a node lost then is removed or replaced as in any cluster.
   3. Reversed: the silence threshold of 3dx and its property (3dy and 3dz: `plan/patches.md` 7.1.37 and 7.2.16, 1.6's
      row), and the removal of a lost node in `NONE` as in `DSE_6` (3dx, extended by 3dz to a node of this software;
      7.1.39, 1.2's row of P15), now refused (item 2). The lab runs A62 and A63 stay a validation of the refusals and of
      the assassination they observed, with a build that also waited for the silence; the procedure with the new build
      is not validated.
   4. The change: P15's new commit `d1f6da1dd91` on `rework/dse6/p15-guards` (local): `DseUpgradeGuards` (`isLostNode`
      without the silence, `isClientOrToolInitialized`, `BULK_LOAD`, the WARNs "which is down", the refusal of item 2),
      `StreamDeserializingTask` (the refusal), `StartupChecks`, `CassandraRelevantProperties`, `MessagingService` and
      `StorageService` (hunks of P15 taken out). Tests: new `StreamDeserializingTaskBulkLoadTest` (the receive path), a
      bulk-load step in in-JVM `Dse6GuardsTest`, the bulk load and the removals without the mode in
      `Dse6UpgradeGuardsTest`; the lost-node tests run in `DSE_6` only, and in in-JVM `Dse6LostDseNodeTest` the removals
      without the mode are replaced by their refusal; `DseUpgradeGuardsWithoutMessagingTest` runs as a tool; the tests
      of the silence removed. Gate as run on P38's head `de31448cce8` (JDK 17): `Dse6UpgradeGuardsTest` (28),
      `Dse51UpgradeGuardsTest` (9), `Dse6StartupChecksTest` (37), `Dse51StartupChecksTest` (24),
      `StreamDeserializingTaskBulkLoadTest` (2), `DseUpgradeGuardsWithoutMessagingTest` (1),
      `CassandraEntireSSTableStreamReaderDse51Test` (2), `InternodeCompatibilityModeTest` (21); in-JVM `Dse6GuardsTest`
      (9), `Dse6LostDseNodeTest` (3), `Dse6LostNodeOfThisSoftwareTest` (2), `Dse6ResourceIndexFillTest` (3; two runs
      failed on a port held by another test cluster on the machine, then passed on a free port); checkstyle; all green.
      At P17 and the preview: the build and `Dse6UpgradeGuardsTest` (28). At P15's own head `d1f6da1dd91` no run is
      recorded after its last amend (the earlier runs of the commit, `Dse6UpgradeGuardsTest` (26) and in-JVM
      `Dse6LostDseNodeTest` (3), were before the remedy text changed): to run there before the push.
   5. The reader documents (`RUNBOOK.md`, `RUNBOOK-REFERENCE.md`, `RUNBOOK-DSE51.md`, `OVERVIEW.md`) updated at the
      source on this branch: section 6's lost node without a silence, run from an upgraded node in `DSE_6`, the refusal
      in `NONE`, the WARNs, appendix A.7 without the property's startup refusals and with `bulk load`, section 1 item 5
      and `RUNBOOK-DSE51.md` section 3b (`sstableloader` only after the flag drop), the validated lists (the test runs
      had a build that also waited for a silence). The DSE 5.1 texts (`RUNBOOK-DSE51.md` section 3b, A.5, the row of
      section 6) checked against the rebuilt P38 (`de31448cce8`): "DSE 5.1" for "DSE 6" and `DSE_5_1` for `DSE_6`, but
      for the texts of a node in `NONE`, which name DSE 6 (P31's convention), its refusal of a removal ending "… DSE_6
      (DSE_5_1 in an upgrade from DSE 5.1)"; section 3b says, as P34's javadoc, that during the upgrade only the streams
      of a lost node's removal reach a node in the mode.
   6. The review guide (`rework/dse6/review-guide`) not updated in this round: the places of P15's brief and of the
      guide's section 6 that the change makes false, and three candidate rules for section 8 (a guard does not key on a
      clock that the guarded operation itself resets; no tunable threshold where the stock checks and the operator's
      confirmation already apply; a refusal of one entry point of an operation applies to all of them: import, refresh,
      bulk load), listed for the owner.
   7. Rebuilt locally (to be pushed), the 22 branches of the push plan, from P15 to P38; P16, P28, P31, P33, P34 and P38
      needed a manual resolution of conflicts (not recorded here in detail), and P34's texts were amended
      (`conf/cassandra.yaml`: the guards of the mode "refuse every import, refresh and bulk load"; the javadoc of
      `CassandraEntireSSTableStreamReader`: during the upgrade only the streams of a lost node's removal reach a node in
      the mode). Heads: P15 `d1f6da1dd91`; P16 `211d2e07d05`; P17 `de4edae9283`; the preview `f92297228e1`; P21
      `9e3d164afa6`; P40 `6dd089c3871`; P22 `d90e315701b`; P23 `154aac630a9`; P24 `59dce1d83c8`; P25 `1c28fe2a8b7`; P27
      `4a2a57bd3b8`; P28 `b7bf92321a7`; P29 `7609cd1d71b`; P30 `f283635929e`; P31 `c2b45c5fb60`; P32 `81f2deb7024`; P33
      `6272d7f3cba`; P34 `3499a1bee83`; P35 `a6b1b756e9a`; P36 `6b8eb8d5797`; P37 `bcddd7a7895`; P38 `de31448cce8`. Not
      in the push plan: the port to `dse-to-cc5-split-fixes` and P39; the push and the sync to origin follow.
   8. The sync skill (`.bob/skills/dse6-pr-sync`, on the private integration branch: `94c03dfe9dd`, 2026-12-01, author
      `enrico.olivelli@ibm.com`): the author check accepts every commit whose author email is at `ibm.com` (a local part
      of ASCII letters, digits and `.` `_` `%` `+` `-`, the domain `ibm.com` exactly, any case; look-alike domains,
      empty and malformed emails fail), on the git side and on the GitHub side alike, and still refuses co-authors (a
      `Co-authored-by` trailer, or a commit GitHub lists with no author or more than one); several authors in one PR are
      fine. The `RETARGET` rebases keep each commit's author and are committed as `Enrico Olivelli
      <enrico.olivelli@ibm.com>`. A `--merge` of a PR with several authors prints them (`AUTHORS=`) and asks consent
      with `DESPITE commits by <k> authors, the squash by <login> alone`: the squash credits the gh user only. Mock
      suite: 1181 checks in 67 scenarios (was 1061 in 61). Open question (`plan/patches.md` 7.2): whether GitHub adds
      `Co-authored-by` lines of its own to the squash of a pull request with several authors (if it does, the skill's
      check after the merge stops the plan with the squash already merged); to test on a scratch repository before P06
      is merged.

3fp. (2026-12-02) **P08's review: the DSE commit log segments read at the first start are deleted, no `.replayed`
   files; the listing of DSE hints files moves to `DseHintsConverter`; P08 changed, the series above it rebuilt.**
   1. The review. Zhao reviewed P08 (fork #84, origin `datastax/cassandra#2744`) on 2026-12-02, with two points. (a) The
      rename of a DSE segment read at the start to `<segment>.replayed` goes: the renamed file was used neither by HCD
      2.0 nor by a rollback (DSE does not replay a file of that name either); keeping it "for inspection" cost the
      operator two manual deletion steps, at a rollback (runbook section 4) and when the mode is dropped (F2). In
      `DSE_6` a DSE segment (version 680) read by the startup replay (replayed, or skipped as empty) without failed
      mutations is handed to the usual segment handling as fully replayed, the flag of skipped mutations of unknown
      tables cleared (those are of DSE-only tables, and a kept segment would be replayed at every start), so that the
      default handler deletes it after the flush of what it replayed; one INFO line per deleted segment, logged after
      the deletion: "Commit log segment `<path>` was written by DataStax Enterprise 6 and read at the start (replayed,
      or skipped as empty); its mutations of tables unknown to this software (DSE-only tables, listed by the "Skipped
      ... mutations from unknown" lines above), if any, were skipped. Deleted (what it replayed is flushed) so that it
      is not replayed again." Gone: the rename, its directory sync, the WARN of the rename and the two WARNs of a failed
      rename, `CommitLog.REPLAYED_DSE_SEGMENT_SUFFIX` and the segment managers' hook `handleMovedAsideReplayedSegment`
      (`CommitLog.moveAsideReplayedDseSegment` becomes `isReplayedDseSegmentToDelete`); `CommitLogSegmentManagerCDC` is
      back to its own code, whose handling of a replayed segment deletes the untracked `cdc_raw` link. A segment with
      failed mutations, a segment this software wrote, or a replay other than the startup one keep the usual handling;
      nothing changes outside the mode. (b) `dseHintsFiles` and its file name pattern move from `HintsCatalog` to
      `DseHintsConverter`, their only user; no change of behaviour (P08 keeps only the accessor
      `HintsCatalog.getHintsDirectory`).
   2. The owner chose the deletion on 2026-12-02. The consequence, stated in the reader documents: after the replay the
      segment was the only copy of the writes DSE had not flushed, and those to DSE-only tables, skipped by the replay,
      are lost with it (NodeSync's tables, which NodeSync rebuilds; any other DSE-only table, which nothing rebuilds).
      They were lost with the rename too (DSE does not replay a `.replayed` file, and the rollback deleted it), so the
      drain of DSE before the upgrade (runbook section 3b step 2) is what keeps them, as before. What the rename
      allowed and the deletion does not: a replay of the segment again by hand, by removing the suffix, which its WARN
      reserved for the recovery from a failed replay; a segment with a failed mutation is not deleted.
   3. Superseded: the rename of the review round of 2026-09-26 ("Status and plan changes after the review round", the
      bullets "Stage 10" and "Stage 10, rollback": the rollback and `drop-compat.yml` deleting
      `commitlog/*.log.replayed`), P08's purpose and its row of 1.2 (`plan/patches.md`), P29's move-aside in `DSE_5_1`
      (`plan/patches.md` 9.2 and P29's entry: now the deletion of DSE 5.1's segments, version 6, with "DataStax
      Enterprise 5.1" in the INFO line), and in P37's rollback check (3ev item 3) a replayed DSE 5.1 segment as a sign
      of a start past the startup checks (the record `dse51-system-columns` alone now) and as a segment HCD 2.0 replayed
      (for a missing metadata directory, only a segment of another version than DSE 5.1's 6 now:
      `it holds <a segment|segments> HCD 2.0 wrote, <names>`); the preflight's `COMMITLOG` note on segments already
      replayed by HCD 2.0 (P22, P35) is gone, and with it the part of the way back's check of 3bp that looked for it;
      `*.log.replayed` is no segment name to the tool; the rollback check lists no `.replayed` file.
   4. The change: P08's new commit `90c4035af0f` on `rework/dse6/p08-commitlog-hints` (pushed; on `2d856160626`, P08's
      head before): `CommitLog`, `AbstractCommitLogSegmentManager`, `CommitLogSegmentManagerCDC` (P08 no longer changes
      the last two), `DseHintsConverter`, `HintsCatalog`, `HintsDescriptor` (a line wrapped). Tests:
      `DseReplayedSegmentTest` (the selection of `isReplayedDseSegmentToDelete`, the tests of a failed rename gone),
      `DseCommitLogReplayTest` (the startup replay deletes the DSE segments, logs one INFO line each, and only at the
      startup replay; a segment of this software with mutations of an unknown table kept),
      `CommitLogSegmentManagerCDCTest` (`testStartupReplayInDse6ModeDeletesTheDseSegmentAndItsCdcLink`),
      `DseHintsConversionTest`. Tested on P08 (JDK 17): `DseReplayedSegmentTest` (4), `DseCommitLogReplayTest` (15),
      `CommitLogSegmentManagerCDCTest` (11), `DseHintsConversionTest` (61), `DseHintsFileTest` (8),
      `DseHintsContentTest` (3), `HintsCatalogTest` (5), `HintsDescriptorTest` (11), `CommitLogSegmentHandlerTest` (4),
      `BatchCommitLogTest` (1440), `GroupCommitLogTest` (1332); checkstyle, checkstyle-test.
   5. The series above P08 rebuilt locally and pushed to the fork on 2026-12-02 (P08 alone first, then the 33 others),
      the 34 branches of the push plan from P08 to P38, the preview branch included. Adapted by hand: P13
      (`Dse6RollbackArtefactsTest`: the DSE segment deleted, its INFO line asserted, the javadoc), P26
      (`DseCommitLogReplayTest`), P22 (`NodeInspector`: no `COMMITLOG` note on replayed segments, `COMMITLOG_FILE`
      without the suffix), P27 (`Dse51Fixtures`, the javadoc of the hints file), P29's two commits (`CommitLog`: in
      `DSE_5_1` the deletion of DSE 5.1's segments; `DseHintsConverter` and `HintsCatalog`; `conf/cassandra.yaml` and
      `conf/cassandra_latest.yaml`: "DSE 5.1's replayed commit log segments are deleted after the replay's flush";
      `DseReplayedSegmentTest`, `DseCommitLogReplayTest`, `Dse51ModeSmokeTest`, `DseHintsFileTest`,
      `DseHintsContentTest`), P30's two commits (`DseCommitLogReplayTest`, among them
      `dse51ModeReplaysADse51SegmentAndDeletesIt`, `Dse51ModeSmokeTest`), P31's two commits (`Dse51ModeSmokeTest`, the
      yaml texts), P32 (`Dse51ModeSmokeTest`), P34 (the yaml texts, `Dse51ModeSmokeTest`), P35 (`Dse51NodeInspector`,
      `Dse51PreflightTest`: no `COMMITLOG` note on replayed segments), P37's two commits (`Dse51RollbackInspection`,
      `Dse51RollbackInspectionTest`: no `.replayed` file listed or used, the texts of `MARKER_NOT_FOUND`), P38
      (`DseHintsConverter`'s javadoc: messaging version 11 with `storage_compatibility_mode: DSE_5_1`); every other
      commit replayed unchanged. Commit messages changed: P13's (`DseCommitLogReplayTest` 15, where it said 16); P29's
      first ("deleted" where it said "moved aside", `DseHintsConverter` where it named `HintsCatalog`) and second (the
      captured hints read with the clock at the file's timestamp, item 9); P30's second (`…AndDeletesIt`, "deleted",
      the INFO line where it said the WARN); P37's second (`MARKER_NOT_FOUND` without the replayed segments).
   6. Gate, on P38's head `ba25aa1450c` of the first rebuild of this round (JDK 17): the build; `DseCommitLogReplayTest`
      (27), `DseReplayedSegmentTest` (8), `CommitLogSegmentManagerCDCTest` (11), `DseHintsConversionTest` (63),
      `DseHintsFileTest` (12), `Dse51PreflightTest` (50), `Dse51RollbackInspectionTest` (29), `DsePreflightTest` (167),
      `HintsCatalogTest` (5), `HintsDescriptorTest` (12); in-JVM `Dse6RollbackArtefactsTest` (1), `Dse51ModeSmokeTest`
      (5), `Dse6ModeSmokeTest` (2); checkstyle; green but `DseHintsContentTest` (5, one failure: item 9). At P17 and the
      preview: the build and `DseCommitLogReplayTest` (15 and 17). That rebuild's in-JVM `Dse6RollbackArtefactsTest`
      asserted the deletion and its survival of a restart, not yet the INFO line, which a later rebuild added and no
      in-JVM run has checked since (the unit `DseCommitLogReplayTest` asserts the line). On the next rebuild (P38
      `cab04f6bc12`): the build, `DseCommitLogReplayTest` (27), checkstyle. At the final heads of P29 and P38 (item 10):
      the build, `DseHintsContentTest` (6), `DseHintsFileTest` (12), `DseHintsConversionTest` (63); checkstyle-test;
      green.
   7. The reader documents (`RUNBOOK.md`, `RUNBOOK-REFERENCE.md`, `RUNBOOK-DSE51.md`, `PREFLIGHT.md`, `OVERVIEW.md`)
      updated at the source on this branch: the INFO line of a deleted segment at the first start (section 3b step 4,
      appendix A.10), where they quoted the WARN of a rename; no `commitlog/*.log.replayed` at the rollback (section 4,
      `RUNBOOK-DSE51.md` section 4 step 6) nor at the flag drop (F2); the way back of section 3b without the
      `COMMITLOG` note; `MARKER_NOT_FOUND` and `COMMITLOG` in `PREFLIGHT.md`; appendix A.10 of the reference on the
      writes to DSE-only tables lost with a deleted segment unless DSE flushed them (the drain); the validated lists
      (the test runs had a build that renamed the segments; the deletion covered by unit and in-JVM tests only, for
      DSE 5.1 by unit tests only); `RUNBOOK-DSE51.md` section 3b step 4 on the writes to DSE 5.1's own tables lost the
      same way; the reference's section 4 on a DSE segment left in the commit log directory and appendix A.10 on a
      segment whose mutation failed to apply (not deleted: stop and report); section 3b step 3b of both runbook files on
      DSE hints older than the smallest `gc_grace_seconds` of their tables, dropped (item 9).
   8. The review guide (`eolivelli/dse6/review-guide`) not updated in this round: the places that the change makes false
      (P08's brief, the briefs of P13, P22, P26, P29, P30, P35, P37 and P38, the README's tables) and a proposed rule
      for its section 8, listed for the owner.
   9. Found and fixed: `DseHintsContentTest.theHintsDse51WroteAreReadAsTheDispatcherReadsThemAndGiveBackTheFixtureRows`
      failed at the top of the series independently of this change (the same way at the heads of 3fo, P37's
      `bcddd7a7895` and P38's commit `cda9a23e19c`). Outcome: a test that depended on the date, not a defect of the
      product. `HintsReader`'s iterators take the current time and skip a hint past its creation time plus its gc grace;
      the captured DSE 5.1.51 hints were written on 2026-11-06 with a gc grace of ten days, so from 2026-11-16 the test
      read none of the 203 hints. Fixed in the commit that added the test, P29's second commit (`a4894f545e5`): the test
      reads at the file's timestamp, and a new test, `theHintsDse51WroteAreNoLongerLive`, pins that none is read at the
      current time; P27's `Dse51Fixtures.hintsFile()` says in its javadoc that the hints have expired. The other fixture
      tests checked: none depends on the date. The product is unchanged (stock): expired hints are not delivered, and
      the DSE 6 conversion drops and counts them as expired; the runbook's section 3b step 3b now says so for DSE's
      hints files (`RUNBOOK-DSE51.md` already said that a hint older than the smallest `gc_grace_seconds` of its tables
      is dropped at its delivery).
   10. Heads (pushed to the fork on 2026-12-02): P08 `90c4035af0f`; P10 `c7cbb92d787`; P11 `74f67082388`; P12
      `84e2adcb445`; P18 `28cc91e0cf8`; P06 `a0741e2a31c`; P07 `40e6fe01dbf`; P13 `121526eb760`; P14 `f923de58c56`; P19
      `4e8727d8653`; P15 `ee653d66d35`; P20 `4f8eebb5c0a`; P16 `18ee1f8501a`; P26 `f1b5b3525d2`; P17 `9bad7f7307f`; the
      preview `ca3f093b1d0`; P22 `ce52fd5f069`; P21 `510cfeec176`; P40 `509dc38cf29`; P23 `c27dd58f391`; P24
      `14336e698cb`; P25 `b647757d210`; P27 `6b4795d1b22`; P28 `55db5173298`; P29 `0e6d7ba18c3`; P30 `30131e7e427`; P31
      `4a06d5bceb5`; P32 `d472fee586a`; P33 `a30f66e764f`; P34 `1bb81d5aeca`; P35 `d99c1310c41`; P36 `7b077c3501f`; P37
      `bdfa6b2f687`; P38 `a84fbded2de`.
   11. Not changed: the lab's playbooks `drop-compat.yml` and `rollback-node.yml` still delete
       `commitlog/*.log.replayed` and describe such files in their comments; harmless (the glob matches nothing), to
       correct with the lab's next change.

3fq. (2026-12-02) **P09's rework: one setting, `storage_compatibility_mode: DSE_6_8` or `DSE_6_9`; the SAI version
   follows it; `internode_compatibility_mode` and the SAI pin removed; the properties of the mode renamed; P09 pushed
   alone, the series above it rebuilt.**
   1. The review and the direction. Jeremiah Jordan's review of P09 (fork #85, origin `datastax/cassandra#2743`) led to
      its rework, the owner's direction of 2026-12-02, agreed with the team (it reverses the owner's 3ca): the SAI
      on-disk version follows from the storage mode instead of a system property the operator pins and the node checks,
      and the second setting goes, its values never being able to differ from the storage mode's. A read-only
      investigation the same day (kept with the rework's notes, not in this repository) found that no procedure, code
      path or test needs the two settings to hold independent values: the code accepted exactly (`NONE`, any non-DSE
      storage mode), (`DSE_6`, `HCD_1`) and (`DSE_5_1`, `DSE_5_1`), every runbook changes them in the same rolling
      restart, and the "who we talk to" setting already drove the on-disk output (trie `bb`, numeric generations,
      transaction logs, statistics, big `me`, commit log and hints, compressor refusals).
   2. The change, three commits on P09's head before the rework, `18a95de5bd0` (the SAI pin, on the feature branch with
      P05 merged): `52bb6dd5c09` ("SAI on-disk version from the DSE 6 storage compatibility modes": the new values
      `StorageCompatibilityMode.DSE_6_8` and `DSE_6_9`, major 4 like `HCD_1`, `isDse6()`; the default SAI version
      selector, `Version.Selector.DEFAULT`, returns `aa` for `DSE_6_8`, `ca` for `DSE_6_9`, else the stock default; in
      that commit `internode_compatibility_mode: DSE_6` required `DSE_6_8` or `DSE_6_9` and the reverse, a pairing the
      next commit removes with the setting; `service/Dse6SaiVersionPin`, `StartupChecks.checkDse6SaiVersionPin`, the
      property `cassandra.internode_compatibility_mode.ignore_sai_version_pin`, the `compatstatus` line "SAI version
      pinned", the MBean attribute `DseSaiVersionPin`, its `NodeProbe` method and the comment of
      `conf/jvm-server.options` removed; new `Dse6StorageModeVersionTest`), `45ee9a02235` ("the storage compatibility
      mode alone turns the DSE 6 mode on": `Config.internode_compatibility_mode` and the daemon property
      `cassandra.internode_compatibility_mode` removed, a `cassandra.yaml` that still has the key refused by the loader
      as an unknown property; `InternodeCompatibilityMode` kept as the value derived from the storage mode,
      `getInternodeCompatibilityMode`, `isDse6CompatibilityMode`, `isDse6SSTableOutput` and the test setter
      `setInternodeCompatibilityMode` unchanged in meaning; the pairing refusals gone; every refusal, log line and
      javadoc names the storage mode, `storage_compatibility_mode DSE_6_8 requires paxos_variant v1, …`,
      `storage_compatibility_mode is HCD_1 but …`, `cannot enter storage_compatibility_mode DSE_6_8: …`, the startup
      WARN `Running in storage_compatibility_mode DSE_6_8: … until storage_compatibility_mode is changed`, the marker "…
      before restarting with storage_compatibility_mode: HCD_1 (or a later mode)."; `compatstatus` prints the storage
      mode as its first line, no "Internode compatibility mode" line, the MBean attribute `InternodeCompatibilityMode`
      removed; one block in both yaml files under `storage_compatibility_mode`), `9a270943cc8` ("the properties of the
      DSE 6 mode are named after storage_compatibility_mode": `cassandra.storage_compatibility_mode.allow_ddl`,
      `.dse_version`, `.ignore_dse_peers`, constants `STORAGE_COMPATIBILITY_MODE_<NAME>`). Leaving the mode is setting
      `storage_compatibility_mode: HCD_1` (or a later mode) in a rolling restart; the stock `UPGRADING` and `NONE` steps
      follow as for any upgrade from HCD 1.x.
   3. A finding of the rework, and how it is handled: stock code forces the effective storage mode of offline tools and
      clients to `NONE` (`DatabaseDescriptor.applyCompatibilityMode`), so a tool keyed on the effective mode would write
      the default SAI version and none of the DSE output. Tools and clients take the on-disk half of the mode from the
      configured mode, `DatabaseDescriptor.getConfiguredStorageCompatibilityMode()` (the node's mode on the node; the
      value of `conf` for a tool), which the SAI selector reads too; clients, which read no `cassandra.yaml`, take it
      from the new property `cassandra.client.storage_compatibility_mode` (`DSE_6_8` or `DSE_6_9`, any other value
      refused; read by clients only; `DSE_5_1` accepted from P28). Tests: `InternodeCompatibilityModeToolTest`,
      `InternodeCompatibilityModeClientTest`, `Dse6StorageModeVersionTest`.
   4. Not added by the rework, and listed in its report as open for the owner (`plan/patches.md` 7.2.34): no check of
      the SAI properties against the mode (`-Dcassandra.sai.latest.version` is ignored in the mode by the default
      selector; a custom `-Dcassandra.sai.version.selector.class` wins, as outside the mode); no check of
      `DSE_6_8`/`DSE_6_9` against the DSE release stored in `nodes/local` and the saved peers (the operator sets the
      value the preflight prints; `DSE_6_9` on a DSE 6.8 cluster writes `ca` index files, which a node rolled back to
      DSE 6.8 rebuilds at its start; the reader documents say so); no compatibility code for the removed daemon
      property, which a node now ignores like any unknown system property. Also open for the owner: naming leftovers in
      code and tests (the enum `InternodeCompatibilityMode`, `checkDsePeersWithoutFlag`,
      `InternodeCompatibilityModeTest` and some test method names).
   5. Supersedes: the two-settings design of `plan/compat-mode-design.md` §1 (2026-09-23, "Why a separate key and not a
      new `storage_compatibility_mode` value") and stage 1's setting as designed; decision 3ca (two settings stay); the
      SAI pin decisions: 3h (pinned and enforced), the review round's "SAI version pin" of 2026-09-28 (mandatory runbook
      step, enforced at startup, the override property, the `compatstatus` line), stage 2's scoped exception for the
      pin's reading of stored releases, P09's purpose (`plan/patches.md`); on the DSE 5.1 side, 3ei's pairing of
      `internode_compatibility_mode: DSE_5_1` with `storage_compatibility_mode: DSE_5_1` (`plan/patches.md` 9.2.1,
      9.2.4, 9.2.5, 1.6): `storage_compatibility_mode: DSE_5_1` alone turns the DSE 5.1 mode on. Each is marked where it
      stands. The lab runs stay a validation of what they observed (among them the rollbacks to DSE 6.8.65 with `aa` and
      to DSE 6.9.26 with `ca` keeping the index files the upgraded node wrote), with builds that had the two settings
      and the pin set by hand; the single setting and the SAI version it selects are covered by unit and in-JVM tests
      only.
   6. The fast path, a process decision of 2026-12-02: a reviewed patch is pushed alone first, for its review, and the
      patches that depend on it follow as one batch once rebuilt. P09 was pushed alone to the fork at `45ee9a02235` (the
      first two commits), then at `9a270943cc8` (the rename of the properties, a picky review's three findings fixed,
      re-review clean). Gate as run on `9a270943cc8` (JDK 17): the build, `DseCompatTest` (7), `Dse6StartupChecksTest`
      (33), `InternodeCompatibilityModeTest` (19), in-JVM `Dse6ModeSmokeTest` (2); checkstyle, checkstyle-test. The
      classes the messages of `52bb6dd5c09` and `45ee9a02235` list ran on the working tree before those commits (logs
      kept with the rework's notes), green: among them `InternodeCompatibilityModeTest` (19),
      `Dse6StorageModeVersionTest` (5), `CompatStatusTest` (8), `DsePeersRecordTest` (12), `CC4NodesFileReaderDseTest`
      (43), `MemtableParamsTest` (28), `MixedVersionsInSSTableTest` (110), `CreateIndexWithNewVersionTest` (220).
      Origin's `dse6/p09-sai-pin` (#2743) took `45ee9a02235`; `9a270943cc8` to sync. The PRs are titled "HCD-608: [P09]
      DSE 6 compatibility: storage modes DSE_6_8 / DSE_6_9 turn the mode on and select the SAI on-disk version".
   7. The series above P09 rebuilt (local branches `restack/<branch>`), with these changes beyond the mechanical rename:
      no `internode_compatibility_mode` key anywhere (the in-JVM configs and `DseDialectTestBase` set
      `storage_compatibility_mode: DSE_6_8`, `DSE_6_9` or `DSE_5_1`); messages naming the storage mode; no SAI pin
      (`Dse6SaiVersionPin`, `ignore_sai_version_pin`, the `compatstatus` line, `-Dcassandra.sai.latest.version` in the
      in-JVM configs, "pinned to" log assertions); each later property named
      `cassandra.storage_compatibility_mode.<name>` in the patch that introduces it; the preflight (P22, P24, P35, P37)
      prints `storage_compatibility_mode: DSE_6_8`, `DSE_6_9` or `DSE_5_1`, no internode setting, no SAI JVM option, no
      pin step, the release mapped by `NodeInspector.dse6StorageMode`; P07's third commit, which only set the SAI
      property of `Dse6ViewStartupTest`, empty and pruned; P27, the fixtures README names the storage modes; P28,
      `StorageCompatibilityMode.DSE_5_1` (major 4, as `HCD_1`, until P34 makes it the `me` writer) and
      `InternodeCompatibilityMode.of(StorageCompatibilityMode)`, the refusal "DSE_5_1 requires
      storage_compatibility_mode HCD_1" gone, messages `storage_compatibility_mode DSE_5_1 …`, the client property
      accepting `DSE_5_1`, its tests reworked (`Dse51ModeConfigTest`, `Dse51ModeToolTest`, `Dse51ModeClientTest`,
      `AuthConfigDse6Test`, `CompatStatusTest`); P29, the start refusals and the marker name the storage mode, the SAI
      pin check gone from the DSE 5.1 changes, `Dse51Compressors`' advice naming the storage modes; P34, the both-ways
      refusals and the `HCD_1` texts gone; P40, `DseSaiFormatCompatibilityTest` on the storage mode in place of
      `Dse6SaiVersionPin`, its commit message corrected. The reviewer's commits keep their author, date and message
      (Jeremiah's on P06).
   8. A text sweep of the rebuilt series then renamed, in the patch that owns each one, the operator texts (string
      literals and yaml comments) that said the mode or the flag is dropped, or `DSE_6` mode: "the switch to
      storage_compatibility_mode HCD_1" and "the DSE 6 mode". The 10-minute status WARN of the guards
      (`DseUpgradeGuards.statusLine`, logged, not a `nodetool compatstatus` line) now says "delete the upgrade marker,
      then switch to storage_compatibility_mode HCD_1", since a start outside the mode is refused while the marker
      exists (from P31, in the DSE 5.1 mode: "delete the upgrade marker and the other files of the DSE 5.1 upgrade that
      the startup WARN lists, then switch to storage_compatibility_mode HCD_1"). The messages of the owner's commits on
      P06 were swept too; the other commit messages were not (item 12).
   9. Heads, pushed to the fork on 2026-12-03 (`eolivelli/<branch>`): P09 `9a270943cc8`; P08 `baa18fd75d5`; P10
      `2e697da78f3`; P11 `f2b24ad1657`; P12 `a82b587bbc5`; P18 `b5ec32cd6a4`; P06 `3db5513c920`; P07 `9e1fe531f53`; P13
      `683822c1952`; P14 `40002e03921`; P19 `aa5ac78502f`; P15 `18e733e86eb`; P20 `a89c43c8421`; P16 `7ba4162862a`; P26
      `1d43e662c9c`; P17 `69f1f0daace`; the preview `ac075c381e0`; P22 `fb579b30c8d`; P21 `51012944691`; P40
      `828e8c91443`; P23 `093f740c740`; P24 `d27fd613772`; P25 `7c2a65da04c`; P27 `46fd9a7e054`; P28 `a3cf4d46ec0`; P29
      `5c869bd4520`; P30 `5d9767e56c9`; P31 `ea4e0a55ba7`; P32 `3229219e08f`; P33 `f073681a0f0`; P34 `c0da6a6f96b`; P35
      `8e738b9ca26`; P36 `0ccd3c81603`; P37 `d1262cd7fb4`; P38 `ed514c4cf2d`.
   10. Gate (JDK 17). At the tip, on `0af02369a1d`: the build, checkstyle, checkstyle-test and 67 unit classes (1219
       tests), green but `Dse51SchemaExchangeTest` (4, 2 failures: item 11), rerun green on `d6ce6301147`. In-JVM, 19
       classes, `jvm-dtest-some` and `jvm-dtest-dse`, on `d6ce6301147` and `71c0d23c052`, green (one ignored method in
       `Dse6DialectSmokeTest` and in `MixedModeHintsTest`); `Dse6AccessControlMixedTest` and `Dse6DialectSmokeTest` gave
       no result at the first run, the HCD 1.2 dtest jar (`build/dtest-4.0.11.0.jar`) missing, and passed once it was
       built; `Dse6ResourceIndexFillTest` failed (item 11), once more on a port held by another run, and passed at
       `ed514c4cf2d` and at P33 `f073681a0f0`. The trees tested differ from the final heads only in
       `Dse51SchemaExchangeTest` and `Dse6ResourceIndexFillTest`, both rerun green at the final heads. At the preview
       `ac075c381e0`: the build, checkstyle, checkstyle-test and 15 unit classes, among them `Dse6UpgradeGuardsTest`
       (28). At intermediate heads, the build and the classes of each patch: P08 `baa18fd75d5`, P11 `f2b24ad1657`, P14
       `40002e03921`, P22 to P25 (`DsePreflightTest` 76 at P22, 164 at P23 to P25), P40 `828e8c91443`
       (`DseSaiFormatCompatibilityTest` 8), P28 `a3cf4d46ec0`, P31 `ea4e0a55ba7`, P34 `07f2b7c6d1f`, P36 `a6fbb25d013`,
       P37 `a2afe59b169`, two commits of P06 and P15's first; at P18 `b5ec32cd6a4` the build and checkstyle only.
       Earlier rounds of the gate also met a checkstyle failure at an intermediate tip (`af81377fb13`), fixed, and a
       `DseSaiFormatCompatibilityTest` run at P25, where that test of P40 is absent (no result).
   11. Four test defects found by the gate and fixed in the tests: `DsePreflightToolTest` still expected the report's
       "SAI on-disk version to pin" line (fixed in P22's commit `2fcd4dac4b7`); `Dse51SchemaExchangeTest` expected the
       log texts with "in storage_compatibility_mode DSE_5_1", where the code says "in the DSE 5.1 compatibility mode"
       (a wrong rename in P31's first commit); the in-JVM `Dse6ResourceIndexFillTest` lacked a restart helper and used
       an unescaped regular expression (P33; a redundant setting before a restart removed in P34);
       `Dse6UpgradeGuardsTest.anEntryOfTheRecordThatIsNotAnAddressIsInTheStatusLine` asserted
       `storage_compatibility_mode: HCD_1` in a test that runs in `DSE_6_8` (a wrong rename, fixed at P15's first commit
       `505ac604e56`, 23 green there).
   12. Waived: lines over 120 columns that the original patches already had; not every commit was built (105 commits
       above P09 on the branches of the series, about 30 of them built). Left for the owner (7.2.34): the refusal of a
       start on files written outside the mode, `StartupChecks`, "… and repair the node once the compatibility mode is
       dropped" (P05's text, merged; P09 the lowest open patch that holds it); identifiers that still say Internode or
       Flag; comments and javadoc, outside the sweep, that still say "flag drop", "DSE_6 mode" or "the mode is
       dropped"; the messages of four of the reviewer's commits on P06 and of about 40 of the owner's commits above
       P09 that name `DSE_6` or the removed setting; the release-to-mode mapping written twice, in P22's
       `NodeInspector.dse6StorageMode` and in P40's test.
   13. The reader documents (`RUNBOOK.md`, `RUNBOOK-REFERENCE.md`, `RUNBOOK-DSE51.md`, `PREFLIGHT.md`, `OVERVIEW.md`,
       `SECURITY.md`) updated at the source on this branch: one setting, the value of the DSE release, which nothing
       checks; `RUNBOOK.md` section 2 keeps its number with nothing to set; "the switch to `HCD_1`" where they said "the
       flag drop"; appendix A without the pairing and pin texts; the renamed properties and `compatstatus` lines; a
       `cassandra.yaml` still holding the old key refused at startup; the DSE 6 runbook at version 2.3 (a new entry of
       the reference's header history); the validated lists (the lab runs had builds with the two settings and the pin;
       the single setting covered by unit and in-JVM tests only). The review guide not updated in this round: the places
       the change makes false and the proposed rules, listed for the owner.
   14. The sync skill (`.bob/skills/dse6-pr-sync`) met a limit that day: it skips a PR whose base PR is not rebuilt yet,
      so with P09 pushed alone it skipped every PR above it, P06 included. P06's new head (decision 3fr) was pushed to
      origin by hand as a fast-forward of `dse6/p06-auth-index`. To consider for the skill: an explicit mode for a PR
      whose new head only adds commits on its old head.

3fr. (2026-12-02) **P06's second review commit: `GRANT ALL` keeps DSE's pair; the fill without its extra guards.**
   1. Jeremiah Jordan pushed a second commit on P06, `0f2351e64ad` ("Keep DSE's pair on GRANT ALL in DSE_6 mode, drop
      unneeded fill guards", on `a0741e2a31c`, P06's head of 3fp), taken as is (author, date and message kept). In the
      DSE 6 mode, on a data resource: `GRANT MODIFY` through an upgraded node still writes the name `MODIFY` whatever
      the row holds, as DSE's `GRANT MODIFY` does; `GRANT ALL` and a creator's permissions no longer add `MODIFY` to a
      row that holds the pair `UPDATE` + `TRUNCATE` (or `MODIFY`): they leave it as it is, as DSE's do, so that a DSE
      node's `REVOKE UPDATE` still takes the writes away; over a lone `UPDATE` or `TRUNCATE` they add `MODIFY`. The fill
      of `system_auth.resource_role_permissons_index`: no check for drain before each write and before the record (drain
      stops messaging first and flushes what the commit log holds), no once-per-JVM guard (`doAuthSetup` calls `setup()`
      once), `Exception` caught and the fill rescheduled, as `CassandraRoleManager#scheduleSetupTask` does, where the
      follow-up passed a `Throwable` to `JVMStabilityInspector`; still paged. Tests: `CassandraAuthorizerDseRowsTest`
      (`GRANT ALL` over the pair), `CassandraAuthorizerDse6Test` (the case of a fill stopping at drain dropped).
   2. Noted, not changed: `GRANT ALL` over the pair relies on the row read at `LOCAL_ONE`; a pair a DSE node has just
      broken (a `REVOKE UPDATE` not yet seen by that replica) is read as `MODIFY` and nothing is written, as with any
      grant this software makes on a stale read; the reader documents say so.
   3. Supersedes in part 3fn item 3 and item 4 (a) (and `plan/patches.md` 7.1.62): a grant of `MODIFY` writes the name
      `MODIFY` whatever the read found only for `GRANT MODIFY`; the fill's drain checks, once-per-JVM guard and
      `Throwable` handling are gone. The same rule applies in the DSE 5.1 mode, where P33 treats data resources as in
      the DSE 6 mode. The reader documents (`RUNBOOK-REFERENCE.md` "Security first" item 2, `SECURITY.md` section 2)
      updated on this branch; the review guide's brief of P06 listed for the owner. Rebuilt with the series of 3fq
      (P06's restack keeps its author, date and message): P06 at `3db5513c920`; gate: 3fq items 10 and 11.

3fs. (2026-12-03) **The lab and the lab skills follow 3fq: one setting, no SAI pin, the switch to `HCD_1` at the end.**
   1. The lab (branch `dse51`, `47c1c62`, `84fdff3` and `f507377` on `8b3d1e1`, author `eolivelli@gmail.com`, made in a
      clone of its own; the submodule points at `f507377`; not run in the lab yet): the cc5 role renders no
      `internode_compatibility_mode` (asserted) and no `-Dcassandra.sai.latest.version`; `upgrade-node.yml` sets
      `storage_compatibility_mode` from the node's `dse -v` (6.8.x `DSE_6_8`, 6.9.x `DSE_6_9`, 5.1.x `DSE_5_1`), refuses
      another release, no longer writes the DSE 6 upgrade marker and asserts after the start that HCD 2.0 wrote its
      marker (`metadata/dse-upgrade-in-progress` or `dse51-upgrade-in-progress`); `upgrade-cluster.yml` checks each
      upgraded node on `Storage compatibility mode` (the mode of the DSE release) and, in each gate with DSE 6, the SAI
      files the node writes after a flush of `lab.types_all` (a row the node replicates, the first of ids 0 to 9 by
      `nodetool getendpoints`, rewritten with its own values at `ALL` through it; none: skipped): with `DSE_6_9` at
      least one `SAI+ca+` file and no `SAI+ec+` file, with `DSE_6_8` at least one file of the aa naming (`SAI_…`);
      `drop-compat.yml`, the switch to `HCD_1`, sets `storage_compatibility_mode: HCD_1` before the drain on DSE 6 and
      DSE 5.1 alike and checks the drain as F2 says (exit 0 and `DRAINED` since the last start; a failure, or with DSE
      5.1 a transaction log left, sets the node's DSE mode back), refuses DSE 6 nodes in both `DSE_6_8` and `DSE_6_9`,
      checks `Storage compatibility mode   : HCD_1`, and no longer rebuilds
      `system_auth.resource_role_permissons_index`: it checks, per node, that the node filled it by itself (F4), by its
      INFO line since the node's last start where the product fills (DSE 6's `grantables` column in `role_permissions`,
      or the fill owed recorded in the DSE 5.1 mode; the conditions read with the node's own `cqlsh`, a failed read
      failing the check), the rebuild kept as a fallback behind `-e lab_rebuild_permissions_index=true`;
      `rollback-node.yml` rolls back only a node in `DSE_6_8` or `DSE_6_9` (a node in `HCD_1` is past the switch to
      `HCD_1`: no rollback); `rollback-node-dse51.yml`, `internode-tls-check.yml` and `echo-loss.yml` read
      `storage_compatibility_mode`; `cc5-build-update.yml` refuses a node whose `cassandra.yaml` holds
      `internode_compatibility_mode`. No later step moves the mode beyond `HCD_1` (none did before). The lab variables
      `lab_dse_compat_mode` and `lab_compat_mode` (`DSE_6`, `DSE_5_1`) stay, as the lab's names of the source family;
      the capture names of the last step (`verify-after-none-<node>.log`, `canary-after-none-<node>.txt`, the canary
      mark `after-none-<node>`) are kept, the report tools read them. Builds with `internode_compatibility_mode` are not
      supported any more. Checked: `ansible-playbook --syntax-check` of every playbook, the new expressions on localhost
      against sample `dse -v`, `compatstatus`, cqlsh and SAI file outputs, the log poll on sample `system.log` files,
      the cc5 role's defaults rendered on localhost.
   2. The skills: `lab-dse-hcd-upgrade` (its texts and expected lines, the permissions index line of each node in step
      9; `run-data.py` gives a node the state `cc5/<storage mode>`, `cc5/<internode mode>` only from the output of
      builds that printed it) and `lab-demo-report` (steps 8 and 9 expect `cc5/DSE_6_8`, `cc5/DSE_6_9` or
      `cc5/DSE_5_1`, then `cc5/HCD_1`; a run whose records hold an internode mode keeps its texts and states,
      `cc5/DSE_6`, `cc5/DSE_5_1`, `cc5/NONE`; a run that stopped before any compatibility record shows the texts of one
      setting). The thirteen runs kept give the same summaries as before; their reports differ only in the names of
      step 9, in the block of step 7 the DSE 5.1 runs show (this skill's, now reading the Storage line only) and, for
      the two runs that stopped before step 8, in the texts of steps 7 to 9. The report's self-test covers both forms.

3ft. (2026-12-03) **P19's origin review: the kept batches as a set of ids, every ERROR with its stack trace, the cap
      on the batches kept at once.**
   1. The reviewer (`jasonstack`) approved P19 on origin (`datastax/cassandra#2753`) with three comments on
      `BatchlogManager`, answered by one more commit on P19, `f1459c0d713` on `aa5ac78502f` (P19's head of 3fq):
      `undecodableBatches` is a `Set<TimeUUID>` (a `LinkedHashSet`, the order the batches were met), so the periodic
      WARN lists ids without `(version <n>)` / `(no version)` (the version is in each batch's ERROR); the counter
      `undecodableErrorsLogged` is gone, a batch is logged at ERROR while at most ten are kept, counting it
      (`UNDECODABLE_ERROR_MAX_BATCHES`, now commented as the most batches kept at once that are logged at ERROR), and
      the notice of the cap when the set reaches eleven; `tracedUndecodableCauses` is gone, every ERROR carries the
      stack trace of its decoding failure (none for an unknown or missing version), where only the first of each
      exception class did. Difference: the old counter was reset only when the set emptied; now, once the periodic check
      forgets deleted rows, ERRORs resume and the notice can be logged again. The message templates are unchanged; the
      WARN's list drops the versions. `DseBatchlogReplayTest` covers the listing, the stack traces and the cap after
      forgetting. A fourth comment, on `PaxosRows.getAccepted(Row, long, long)`, was withdrawn by the reviewer (kept for
      compatibility).
   2. The 22 branches above P19 rebuilt and pushed to the fork on 2026-12-03, every commit replayed with its author,
      date and message, but P20's (`keepUndecodableBatch`, resolved by hand: `describeRepair` kept, the plain cause) and
      P31's (its context only); between old and new heads only `BatchlogManager.java` and `DseBatchlogReplayTest.java`
      differ. Heads: P19 `f1459c0d713`; P20 `2c0ca98c8dd`; P26 `cdaaa3f7a40`; the preview `6e8a337000f`; P21
      `187696e0761`; P22 `1c05b87604e`; P23 `aa1c13c4a8a`; P24 `c41441c82c1`; P25 `f5cd33f7fc4`; P40 `78d8e2a8b53`; P27
      `97615ceaf84`; P28 `c37c742a5bb`; P29 `e675d46bc61`; P30 `e282b5fc811`; P31 `6cf57ffcd5d`; P32 `d03b3ad3e09`; P33
      `80b59a4275b`; P34 `3266107c7d2`; P35 `542590eb8f9`; P36 `e0e44b8735c`; P37 `a225f46170e`; P38 `5a315902035`; the
      full preview `234e14f061c`.
   3. Gate (JDK 17): at P19 the build, `DseBatchlogReplayTest` (17), `BatchlogManagerInterceptorTest` (8),
      `BatchlogManagerTest` (9), checkstyle; in-JVM `DseBatchlogStateTest` (2) and `MixedModeDseBatchlogTest` (1) at the
      first version of the commit; at P20 and P31 the build and `DseBatchlogReplayTest` (20, 28); at P38 the build,
      `DseBatchlogReplayTest` (28), `BatchlogManagerTest` (10), `BatchlogManagerInterceptorTest` (8), checkstyle; green.
      Not run: the in-JVM tests on the rebuilt heads, the other branches (their trees differ only in the two files).
   4. The reader documents (`RUNBOOK-REFERENCE.md`) updated at the source on this branch: section 6's entry says that
      the ERROR carries the stack trace and that, past ten batches kept at once, one ERROR says so and the others are
      logged at DEBUG (in `debug.log`; `SELECT id, version FROM system.batches` lists every batch), the procedure
      following the ERROR or its DEBUG line; appendix A.10 quotes that ERROR and the WARN's ending as the code says it
      ("See the errors logged when they were first met"; it quoted the earlier wording, "See the error logged for each
      when it was first met", which P19's review fixes of 2026-10-29 changed); a sentence of version 2.3 in the header
      history. The port to the integration branch, P39 and the review guide's brief of P19 follow.

3fu. (2026-12-03) **The upgrade from DSE ends with `UPGRADING`, then `NONE`; new P41 (the 2038 limit kept in
      `UPGRADING`) and P42 (the texts of P09, P08 and P10).**
   1. The owner's decisions (2026-12-03): the upgrade from DSE does not pass through `storage_compatibility_mode:
      HCD_1`. Once no DSE node remains, one rolling restart from the DSE mode (`DSE_6_8`, `DSE_6_9`, `DSE_5_1`) to
      `UPGRADING`, the marker and the record deleted while the node is stopped (as before); later one rolling restart to
      `NONE`. No `-Dcassandra.trie_index_format_version=bb` step: the DSE 6 mode sets `bb` itself, new sstables take the
      default version after the switch, a line left by an earlier runbook is harmless in the mode and is removed at the
      switch. The rollback to DSE is guaranteed only while a node is in the DSE mode; its first start outside it is the
      point of no return, and the return to the DSE mode after such a start is not offered (the node refuses it,
      `checkDse6Artefacts`): the old "if the start fails, set the DSE mode back and recreate the marker" is removed, a
      failed start in `UPGRADING` is fixed and started again in `UPGRADING`. The procedure stays as short as possible,
      with no CQL interruption. P41: a generic fix on the feature branch, the 2038 limit kept in `UPGRADING` until
      `NONE`. P42: the texts of P09, P08 and P10, a patch of its own above P10, so that those three keep their heads.
   2. The evidence (an investigation of 2026-12-03 with an uncommitted in-JVM test, then the trie check): every action
      of a node leaving the DSE mode is gated by "not a DSE mode", none by `HCD_1`, and `HCD_1` differs from
      `UPGRADING`/`NONE` only by the storage major (commit log 7 against 110, big `nb` against `oa`, the `memtable`
      column of the schema, the three CIDR and identity tables of `system_auth`); DSE_6_9 → `UPGRADING` → `NONE` and
      DSE_5_1 → `UPGRADING` → `NONE` ran with 3 nodes, writes and reads at ALL, LWTs through every node, a `CREATE
      TABLE` through the first `UPGRADING` node reaching the nodes still in the mode, schema agreement within 0.5 s and
      no failed request. The hazard found: in this code base every node of HCD 2.0 speaks `DS_20`, so `UPGRADING` never
      kept the 2038 limit; a 15-year TTL through an `UPGRADING` coordinator broke the next commit log replay of the
      replicas in `DSE_6_9` or `HCD_1` and was written wrapped into DSE 5.1's big `me` (also on the stock `HCD_1` →
      `UPGRADING` path): hence P41. A start in `UPGRADING` writes commit log segments of version 110 before the startup
      checks (`CommitLog.start` precedes `runStartupChecks`; only the marker check runs before it), so even a failed
      start closes the way back (both new tests prove the refusal). The trie check of the same day found that the old
      way back of F2 worked only because the property kept `bb` in `HCD_1`; with `UPGRADING` it is moot.
   3. P41 (`dse6/p41-upgrading-deletion-time-cap`, #154, one commit `197bc08dfd2` on the feature branch, amended after
      two reviews): `CellData.getVersionedMaxDeletiontionTime` gives 2106 only in `NONE`; NEWS.txt, CASSANDRA-14092.txt,
      the yaml files; `ExpirationDateOverflowHandlingTest` and in-JVM `UpgradingModeExpirationLimitTest` (new, the
      latter failing without the change), `TTLTest`; the upstream `MixedModeTTLOverflow*UpgradeTest` adapted, not run.
      A behaviour change for every user of `UPGRADING` (patches.md 1.2). P42 (`dse6/p42-upgrading-texts`, #155, one
      commit `6ab92c884fd` on P10's head `2e697da78f3`, merging after P41): the yaml paragraph, the DSE 6 marker, the
      hints WARN, the read guard's refusal; P11 rebased on it. Follow-up commits naming `UPGRADING` as the end of the
      upgrade, with their tests, on P12, P06, P14, P15, P17 (new in-JVM `Dse6ModeToUpgradingTest`), P21, P22, P29, P31,
      P33, P34 (new in-JVM `Dse51ModeToUpgradingTest`), P35, P37 and P38; the other branches above P10 replayed (P28 and
      P36 with a conflict resolved as the transform of their own files). P11 also got a test commit answering a comment
      of its upstream review, `6556c400df8`: `DseCompatTest` checks that this software's messaging versions stay below
      DSE's handshake range. P09, P08 and P10 keep their heads. Every operator text, old and new, in the code round's
      `texts-old-new.md`.
   4. Heads pushed to the fork on 2026-12-03 (old → new): P41 new `197bc08dfd2`; P42 new `6ab92c884fd`; P11
      `f2b24ad1657` → `6556c400df8`; P12 `a82b587bbc5` → `feae1e2858c`; P06 `3db5513c920` → `5b5b9f159e8`; P07
      `9e1fe531f53` → `6d984e6f509`; P13 `683822c1952` → `84284a7dcaa`; P14 `40002e03921` → `b7da5b80bb2`; P15
      `18e733e86eb` → `febf42b8651`; P16 `7ba4162862a` → `f02df658271`; P17 `69f1f0daace` → `e50ef6b826d`; P18
      `b5ec32cd6a4` → `640a6bcce14`; P19 `f1459c0d713` → `5462e0cb293`; P20 `2c0ca98c8dd` → `ccc10b031ab`; P26
      `cdaaa3f7a40` → `ba8f3d22940`; the preview `6e8a337000f` → `ff5eebc84f6`; P21 `187696e0761` → `c9f71a41675`; P40
      `78d8e2a8b53` → `1e7d0ea44c2`; P22 `1c05b87604e` → `d29b7ecb2e8`; P23 `aa1c13c4a8a` → `b9deac549ff`; P24
      `c41441c82c1` → `a13c3b6f4c0`; P25 `f5cd33f7fc4` → `076de83ea14`; P27 `97615ceaf84` → `7e589de4f1c`; P28
      `c37c742a5bb` → `ea6e024b657`; P29 `e675d46bc61` → `1fb2e4fbc0a`; P30 `e282b5fc811` → `3ac12ec2d23`; P31
      `6cf57ffcd5d` → `4e0a6856538`; P32 `d03b3ad3e09` → `dbb6537a3df`; P33 `80b59a4275b` → `d1acca637ac`; P34
      `3266107c7d2` → `c517ad5cd59`; P35 `542590eb8f9` → `50deee5878f`; P36 `e0e44b8735c` → `efc4ea103b6`; P37
      `a225f46170e` → `d67d0d559e1`; P38 `5a315902035` → `a5fa363f6c2`; the full preview `234e14f061c` → `4ed0c5cb0b2`
      (now P38 with merges of P21, P40 and P41, the conflict of the merge of P41 in `CellData` resolved as "2106 only in
      `NONE` and not when writing for DSE 5.1"; patches.md section 8).
   5. Gate (JDK 17): at P38 the build, checkstyle, 47 unit classes (842 tests) and `DseCompatTest` (18), in-JVM
      `Dse51ModeSmokeTest` (5); at the full preview the build, checkstyle, 55 unit classes (905 tests), in-JVM
      `UpgradingModeExpirationLimitTest` (2), `Dse6ModeToUpgradingTest` (1), `Dse51ModeToUpgradingTest` (1),
      `Dse6ModeSmokeTest` (2), `Dse6GuardsTest` (9), `Dse6ResourceIndexFillTest` (3), `Dse6LostDseNodeTest` (3),
      `Dse51CompressorsStartupTest` (5), `DsePaxosStateTest` (3), `Dse6SystemKeyspacesTest` (1); at every intermediate
      head with a follow-up, the build and the unit and in-JVM tests it touches; P41 alone
      `ExpirationDateOverflowHandlingTest` (3), `TTLTest` (19, 1 skipped), `UpgradingModeExpirationLimitTest` (2),
      checkstyle. All green (one environmental port-bind failure, green when run alone). Not run: the
      `MixedModeTTLOverflow*` upgrade dtests (they need older-version dtest jars), checkstyle at intermediate heads, the
      in-JVM suites the round does not touch, a lab run of the new end of the upgrade.
   6. The reader documents (this branch): `RUNBOOK.md` version 2.4 (a procedural change; history in the reference),
      `RUNBOOK-REFERENCE.md`, `RUNBOOK-DSE51.md` version 1.1, `OVERVIEW.md`, `SECURITY.md`, `PREFLIGHT.md`: the switch
      to `UPGRADING` as the end of the upgrade, then the switch to `NONE` (every node in `UPGRADING` and F3 finished;
      never while a node is in a DSE mode), what changes on disk at the first start in `UPGRADING`, the point of no
      return of each node and the remedy of a failed start (fixed and started again in `UPGRADING`; section 6's
      transaction log completed by hand with the upgrade owner's go-ahead; appendix A.2's refusal of a node set back to
      the DSE mode), no trie property (section 3b step 3, F2 removes a line left), the settings that stay
      (`paxos_variant: v1`, `uuid_sstable_identifiers_enabled: false`), the TTL rules of P41, the DSE 5.1 specifics (big
      `oa` after the switch, `upgradesstables` after F3, needed only for incremental repair), every quoted text as the
      code now words it. The validated runs ended with `HCD_1` and say so; the new end rests on in-JVM tests only.
      Section numbers unchanged.
   7. The lab (`dse51`, `f0a5a64` on `f507377`, made in a clone of its own; the submodule points at it; not run in the
      lab): `drop-compat.yml` sets `UPGRADING` (refusals, skip of the nodes already there, the asserts of
      `Storage compatibility mode`), removes a trie version property from the cc5 unit's JVM options at the switch (the
      property last, in the middle or alone on the `JVM_EXTRA_OPTS` line, its closing quote kept), checks after the
      drain that no transaction log is left (DSE 6 and DSE 5.1, for the switch to `UPGRADING` only), keeps the set-back
      of the node's mode only on a failed drain or such a log (the node has not started outside it then), never after a
      start, and offers the later switch with `-e lab_storage_mode_target=NONE` (off by default: every node in
      `UPGRADING` or `NONE`, no repair); `upgrade-node.yml` and the cc5 role set no trie property; `rollback-node.yml`
      refuses any non-DSE mode as past the switch; texts and README. Checked: `ansible-playbook --syntax-check` of the
      47 playbooks, the new expressions on localhost (the removal of the property on the exact unit lines),
      `py_compile`. The skills (`lab-dse-hcd-upgrade`, `lab-demo-report`): new runs end in `cc5/UPGRADING`; runs of one
      setting that ended in `HCD_1` (their checkpoint of step 9) and runs of two settings keep their texts and states;
      `report.py selftest` ok (77 cases); the thirteen runs kept re-rendered with the same statuses and link counts,
      only the two runs that stopped before step 8 show the new texts of step 9.
   8. Restack topology (`plan/restack-series.txt`): P41 on the feature branch (#154), P42 on P10 (#155), P11 on P42, and
      the full preview as a merge line (P38 plus P21, P40, P41). `restack-series.sh` now accepts a commit whose replay
      differs by its context only when the branch's tree is the old one with the squash merged in, on a WARN line. Dry
      runs: a synthetic squash of P09: OK, P41 on a WARN line (its context in `conf/cassandra.yaml`), every other branch
      OK, the full preview rebuilt from its three merges; a synthetic squash of P41: P09 and P28 on WARN lines, FAIL at
      P34 (a real conflict in `CellData.getVersionedMaxDeletiontionTime`, the only conflicted file) and so P35 to P38
      and the full preview: nothing pushed; the file says what to do by hand then (P34 resolved as the full preview's
      merge, P35 to P38 replayed, P41 dropped from the full preview's merges and from the file).
   9. Left open (patches.md 7.2.35): the `cc` trie sstables' max local deletion time capped at 2038 in `NONE`, a defect
      to file on its own; the ways back to a DSE mode after a run outside it that the code still offers
      (`Dse51ColumnTypes.startRefusal`, `DSE51_REWRITE_AT_ME`, the restore or deletion of the DSE 6 refusal of
      `checkDse6Artefacts`): the next code round; "(or a later mode)" kept in state texts only; the batchlog label of a
      major-4 node; the remedies written from reading the code (a transaction log at the first start in `UPGRADING`, a
      node started in `NONE` by mistake). The port to the integration branch (`9f35a5353f8`, the code of the full
      preview: the delta to it as before the round less the javadoc of `MixedModeMultiDcPaxosTest`, which now takes
      P21's text), P39 and the review guide follow.
  10. The review of the closing batch (2026-12-03), every point applied: the lab's removal of the trie property no
      longer eats the closing quote of the unit's `JVM_EXTRA_OPTS` line, and its check of the transaction logs after the
      drain runs for DSE 6 too, for the switch to `UPGRADING` only; F2 of both runbooks sets the DSE mode back after a
      failed drain or when a transaction log is left after it (prevention of section 6's case, whose hand completion is
      the last resort, files moved aside and kept until F3); the remedy of a node started in `NONE` by mistake; the
      known defect of the trie sstables written in `NONE` named under the TTLs; for DSE 5.1 the deletions of F2 are the
      point of no return, and its F3 repairs `system_distributed`; `restack-series.sh` accepts a context-only range-diff
      on the tree check (item 8); `report.py`'s `end_mode` left as it is.

3fv. (2026-12-04) **Materialized views are not supported by the upgrade from DSE; P07, P20 and P26 dropped.**
   1. The owner's decision (2026-12-04): the in-place upgrade from DSE 6.8, 6.9 and 5.1 does not support materialized
      views. They are dropped on DSE before the upgrade, the base tables keeping their data; the preflight blocks on
      them (`MATERIALIZED_VIEW`); a node in a DSE mode refuses to start while its schema holds a view (remedy: roll that
      node back, drop the views on DSE, upgrade it again) and refuses `CREATE MATERIALIZED VIEW`, even with `allow_ddl`.
      The rules that stay: no DDL on DSE nodes in the mixed phase, the preflight run again before each node. After the
      upgrade views can be created again as HCD 2.0 views, under that product's own conditions
      (`materialized_views_enabled`, `false` in the shipped yaml files). For DSE 5.1, `VIEW_TABLE_ROW` stays, its repair
      ending with the drop of the view; `RESTRICTED_VIEW` and the other view findings go. The documents are simplified:
      the view procedures, the hidden-column explanations and the view caveats are deleted, not reworded.
   2. The code (`plan/patches.md` 7.1.75 and the entries of each patch): P07, P20 and P26 dropped whole (fork PRs #83,
      #96, #104 and their origin ports to close); P13 on P06; the preview merges P17, P18 and P19. Changed: P15
      (`CreateViewStatement` refuses the view in every DSE mode, `DseUpgradeGuards.refuseMaterializedView`, counted as a
      schema change), P17 (`Dse6NonCoreTraces`: the start refusal of a schema with a view, in-JVM
      `Dse6ViewRefusalTest`), P19 (a javadoc), P21 (`MixedModeMultiDcViewTest` removed), P23 (`MATERIALIZED_VIEW` in
      place of `VIEW_HIDDEN_COLUMNS`, `VIEW_OLD_FORMAT`, `VIEWS_HANDLED` and the view variants of `TIERED_STORAGE`,
      `TDE_TABLE` and `UNLOADABLE_TABLE`; `hidden_columns` no longer read), P24 (a test), P29 (test helpers), P31, P33
      (the DSE 5.1 start refusal from the rows of `system_schema.views`, after the check of the leftover view row, both
      in `verifyDse51BeforeSchemaLoad`; the view half of the access-control check removed), P34, P35, P36
      (`RESTRICTED_VIEW` removed, `MATERIALIZED_VIEW` for DSE 5.1); the others above P06 rebased only, P40 too. P06 and
      the patches below it, P08, P09, P10, P11, P12, P18, P41, P42 and the feature branch unchanged. P39 amended with
      the documents. New P43 on the feature branch: the fixtures' README (`test/data/dse-compat/README.md`), which still
      described DSE's hidden view columns; the full preview merges it. The mutations of a dropped view still in DSE's
      commit log, hints files or batchlog are skipped as those of an unknown table (existing code and tests). Gate (JDK
      17) at P25 and P38 green; heads, conflicts and results in the code round's report; not pushed yet (after the
      owner's go-ahead).
   3. Superseded: the reading of DSE's hidden view columns and P07's fixtures (7.1.19, 3du, 3dv), the restores of P07's
      texts (7.1.25), the advice of a kept view batch and its "or repair the view" (7.1.27, 7.1.34, 3dx, 3dz), the
      replay of the view updates DSE stored (7.1.35, P26, 3dy, 3dz), the remedies of a view restricted to rows on DSE
      5.1 (9.7 item 18, 3ei, 3ek) and the restricted-view texts of P33 and P36 (3em, 3en); the lab's views dataset and
      `m1-views-check.yml` (the M1 and two-DC views checks are history).
   4. The documents (this branch): `RUNBOOK.md` version 2.5, `RUNBOOK-DSE51.md` version 1.2, `RUNBOOK-REFERENCE.md`,
      `OVERVIEW.md`, `SECURITY.md`, `PREFLIGHT.md`: section 1 item 2 drops every view, section 0 says why, appendices
      A.4 and A.7 quote the refusals, appendix B has one row; the view procedures, the hidden-column texts, the rebuild
      of the views at a rollback, the view advice of section 6 and the view items of appendices A.9 and A.10 removed;
      for DSE 5.1, every view dropped in item 2, a leftover view row repaired first, section 6's repair ending with the
      drop. The lab: the views dataset and `m1-views-check.yml` removed, a negative check added (the preflight blocks
      with `MATERIALIZED_VIEW` on a schema with a view; not run). `plan/restack-series.txt`, the gate's class list and
      the plan documents follow. The port to the integration branch, P39 and the review guide follow. Views can be
      created again once every node runs `UPGRADING`, as the code allows (`DseCompat.enabled()` gates the refusal): the
      owner's "after the upgrade" read that way, to confirm.

3fw. (2026-12-11) **`TRUNCATE` of a table of a replicated keyspace joins the schema freeze.**
   1. An upgraded node in a DSE mode refuses `TRUNCATE` of a table of a replicated keyspace (the replicated system
      keyspaces included), through CQL and through the JMX operation `StorageService.truncate`, with the text
      `storage_compatibility_mode <mode> refuses TRUNCATE: it is not available while the upgrade from DSE is in
      progress`; `allow_ddl` lifts it, as for the other refusals of the freeze. A `TRUNCATE` through a DSE node is not
      prevented. The reason: a node rolled back to DSE has its truncation records of before the upgrade again and
      applies writes from before the `TRUNCATE` that reach it late (hints, replayed batches), so the truncated rows come
      back on it and read repair and the next repair spread them (a `TRUNCATE` leaves no tombstone).
   2. The documents: `RUNBOOK-DSE6.md` version 2.19, `RUNBOOK-DSE51.md` version 1.16, `CLIENTS.md` version 1.4;
      `TRUNCATE` in the freeze, the state tables, item 5, the change freeze of the preflight, appendices A.7 and A.5,
      `CLIENTS.md` section 4.2 and the section 6 and 7.5 tables of `PREFLIGHT.md`.

4. The legacy LZ4 codec is restored in stage 6 from H and validated in the lab with
   `internode_compression: all` during stage 8.

Approved to start with stage 0.

### Status and plan changes after the review round (2026-09-26)

All stages 0–6 were reviewed after delivery and every finding fixed (PRs #14–#20 updated); stages 7–10 were
reviewed before push (PRs #24, #22, #25, #23). Changes to the plan they caused:

* **Stage 7, reconciliation reads (deviation from decision 2, accepted by the owner 2026-09-26):** filtered
  and indexed reads above CL ONE are accepted and the `NEEDS_RECONCILIATION`/`ACCEPTS_TRANSIENT` flags left out
  below 4.0, instead of refused: DSE applications run such queries today. Runbook text: *while DSE 6 nodes
  remain, a filtered read above CL ONE that involves a DSE 6 replica can miss a row whose matching values were
  written to different replicas by separate partial updates, as on DSE 6 itself; normal behaviour returns once
  the mode is NONE everywhere.*
* **Stage 7, hints (follow-up 2026-09-29, `741f28f91c`, supersedes the A03-based entry):** DSE acknowledges every
  HINT it applies, at every dialect, with an empty `REQUEST_RESPONSE` (verb 4), and does not answer a hint it drops
  (A33 Q33.03, A35 Q35.03; A03's "one-way" was wrong). This software has no same-schema-version gate on hint
  dispatch (this fork removed upstream's), so its hints reach DSE nodes during the mixed phase; they now wait for
  DSE's acknowledgement, as upstream: a timeout or a failure keeps the file, which is sent again from the failed page
  (`HintsSentWithoutAcknowledgement` removed). A hint DSE drops holds back the later hints for that node until it
  expires or the node is upgraded; the WARN `DSE 6 compatibility mode: hints not acknowledged by DSE 6 node …` is
  logged at most every ten minutes per node. DSE holds back its hints for upgraded nodes while two schema versions
  coexist, and CC5 never reads DSE hints files (stage 10). **The runbook keeps the full repair after the flag drop
  mandatory.** **Lab 6.8.65 (2026-09-29, umbrella `34c99d5e9c`):** 200 writes through the upgraded node while DSE
  node 1 was down produced a hints file; 46 s after node 1 restarted it was dispatched, acknowledged and deleted
  (`Finished hinted handoff …`, no "partially", no WARN), and node 1's own sstables hold the keys. Open: which writes
  of this software can produce hints for tables or columns DSE lacks (tables only CC5 replicates:
  `system_auth.identity_to_role`, `cidr_*`, `system_distributed.partition_denylist`; whether DSE drops a hint with an
  unknown column or fails the connection); capture a DSE acknowledgement as a fixture.
* **Stage 7, refusals:** verbs the dialect lacks are refused before queuing and counted (`DseCompatRefusals`,
  `nodetool compatstatus`).
* **Stage 8, follow-up 8b:** gossip-ordinal translation only for peers identified as DSE (see above).
* **Stage 9, RLAC extensions (owner decision 2026-09-26, applied 2026-09-28 after Q33.02):** the check refuses on
  `DSE_RLACA`, the only table extension key DSE writes; other keys are listed in one INFO line at the first startup
  pass (PR #30). **SAI version pin (owner decision 2026-09-28): mandatory during the upgrade, runbook step**
  (`RUNBOOK.md` §2): every upgraded node runs with `-Dcassandra.sai.latest.version=aa` (DSE 6.8) or `ca` (DSE 6.9)
  until the flag drop. Lab 6.8.65 2026-09-28: with the pin DSE reads the index files an upgraded node wrote, after a
  rollback, without rebuilding; without it DSE ignores the `SAI+ec+` files and rebuilds the index of each such
  sstable at startup. Lab `upgrade-node.yml` pins it from the node's `dse -v`. **Enforced (owner decision
  2026-09-28, fail fast):** stage 9 `1503763276`..`b8fc83ec78` (`service/Dse6SaiVersionPin`, umbrella `2d6a26e3f4`):
  in `DSE_6` the node refuses to start unless the pin matches the DSE release stored in `nodes/local` and the saved
  peers (builds 68x/68xx → `aa`, 69x/69xx → `ca`), or, with no release stored, is `aa` or `ca`; a custom SAI version
  selector and stored releases of more than one DSE version (a known one next to an unknown DSE 6 release included)
  are refused; override `ignore_sai_version_pin` warns on every start; `compatstatus` line `SAI version pinned`.
  Lab 6.8.65: with the pin, INFO `SAI on-disk version pinned to aa ... derived from DSE 6.8 (...)`; without it the
  start is refused with the message naming `-Dcassandra.sai.latest.version=aa`. Open: `ca` on 6.9.26 (Q34).
  *Superseded (2026-12-02, decision 3fq): no pin, no runbook step, no check; the storage mode selects the SAI version.
  The lab observations stand, made with the pin set by hand.*
* **Stage 10:** rollback deletes, besides `CommitLog-7-*`: `CommitLog-680-*.log.replayed` (*none since 3fp: deleted at
  the replay*), CC5 hints (version 2),
  `saved_caches/*`, `system/_paxos_repair_state`, `nodes/.imported-by-cc5-*`, and stage 9's `dse-peers-seen`
  records; DSE must deliver its hints before a node is switched (preflight gate, stage 11).
* **Stage 5:** `jvm-dtest-dse` cannot run in CI (private HCD 1.2 jar, JDK 11): it runs on the developer machine
  for every stage.
* **Lab M1 additional checks:** DSE's third handshake message at 11; LZ4 with `internode_compression: all`;
  response verb ids in the capture; GROUP BY and FETCH_ALL_STATICS reads; digest parity (read-repair counters
  under mixed QUORUM reads); DSE's log on our responses to its HINT (acked at every dialect, A35 Q35.03) and SCHEMA_PUSH; paging across
  coordinators of the two products.
* **Stage 10, rollback (supersedes "`rollback-node.yml` stays as written" in the stage 10 section):** in `DSE_6`
  mode every DSE commit log segment (version 680) read at start is renamed `*.log.replayed` after its replay,
  so it is never replayed again (a kept segment would resurrect purged deletions at every start). Stage 11
  extends `rollback-node.yml` to delete `commitlog/*.log.replayed`, CC5 hints (`*-2.hints`, `*-2.crc32`,
  `*-2-Statistics.hints`), `saved_caches/*`, `data/system/_paxos_repair_state/`,
  `metadata/nodes/.imported-by-cc5-*`, `metadata/nodes/.cc5-import-marker.tmp` and stage 9's
  `dse-peers-seen`/`dse-peers-seen.tmp`; it keeps the `bb` sstables, DSE's own `*-v*.hints`,
  `snapshots/upgrade-*`, `nodes/local` and `nodes/peers` (byte for byte) and `dse-upgrade-in-progress` while the
  cluster is mixed. `drop-compat.yml` refuses while a DSE `*-v*.hints` file remains and deletes
  `commitlog/*.log.replayed`. Deleting the set-aside DSE segments at rollback loses DSE's unflushed writes to
  DSE-only tables: drain DSE before the switch. *Superseded (2026-12-02, decision 3fp, P08's review): each DSE segment
  read at the start is deleted after the flush of what it replayed; no `*.log.replayed` file, nothing for the rollback
  or the flag drop to delete; the loss of DSE's unflushed writes to DSE-only tables stays, and with it the drain.* Lab
  M3 checks that imported truncation records suppress replay and `system_auth` replay on a real node; M5 the system
  tables after a rollback.
* **Stage 9, deviations:** DDL that changes nothing (`CREATE … IF NOT EXISTS` of an existing object, `DROP … IF
  EXISTS` of a missing one) passes the schema freeze in `DSE_6` (decision 3 refuses only schema changes); with
  `NONE`, a `com.datastax.bdp.*` index fails with a message naming the index and the fix. A new node is refused
  while any peer speaks the dialect (gossiped 11 included, not only DSE's 256+), since it could not talk to it
  (owner decision 2026-09-26: keep, and document it in the runbook: no node may be added or replaced until
  every node runs this software and the mode is dropped).
  Stage 9 is stacked on stage 8 (PR #25 → #22 → #24).
* **Lab, additional check:** HCD 1.2 and `main-5.0` number `DISK_USAGE`/`SSTABLE_VERSIONS` the other way round
  (gossip ordinals 18/19), at every messaging version; check what DSE uses at those ordinals in the M1 capture.
* **Lab M1 on DSE 6.8.65, attempts 1 and 2 (2026-09-26):** node 3 upgraded in place with the umbrella build.
  Attempt 1 stopped on `AssertionError: LocalStrategy should not be used` (DSE's `dse_system_local` and
  `dse_insights_local`), fixed in stage 4. Attempt 2 loaded DSE's whole schema, opened its `bb` sstables and SAI
  indexes without rebuild, reused the imported node identity, then stopped on `Unknown column .v` in a
  materialized-view sstable: DSE views keep hidden columns (`system_schema.hidden_columns`); for a regular base
  column in the view primary key DSE decides row liveness by the hidden cell alone. Stage 4 now turns that
  cell into the row liveness (`db/view/DseViewHiddenColumns`, fixture `sstables/dse-6.8.65-mv`, in every mode,
  `.v` stripped from every sstable this software writes) and refuses the other hidden kinds with a remedy. Both
  rollbacks returned the node to DSE with one schema version (the second after the lab fixed its upgrade
  timestamp, lab `351570a`). DSE stores `GRANT MODIFY` as `UPDATE` + `TRUNCATE` (decision 3f).
* **Open, views in the mixed phase (next M1 risk):** view mutations from DSE carry `.v` (refused by the internode
  path, stage 7) and ours lack it (DSE reads them as dead rows); view digests and repair disagree on `.v`;
  a rolled-back node must rebuild its views (DSE treats view rows this software wrote as dead);
  `sstableloader` refuses DSE view sstables. Runbook preflight: `SELECT * FROM system_schema.hidden_columns`;
  views with other hidden kinds (filtered unselected columns, virtual cells) must be dropped before the upgrade
  and recreated after; do not scrub in `DSE_6` mode without `--reinsert-overflowed-ttl` (bb/cc drop TTL rows).
* **Lab M1 attempt 3 (2026-09-26): first real mixed cluster.** Node 3 on this software, nodes 1–2 on DSE 6.8.65,
  all `UN` on both products, two schema versions as designed; our 4.0-style first message gets DSE's 1024, we
  retry at 11 and identify both peers as DSE; `verify.yml` counts are right at ONE through either product and at
  QUORUM through node 3 (including the view read from DSE's files). Findings:
  - **DSE NodeSync kills its own connections to us** (`Cannot write message READS.NODESYNC ... to legacy node`
    closes the connection; ~320 reconnects a minute, other messages at risk). Runbook, mandatory: `nodetool
    nodesyncservice disable` on every DSE node before the first upgrade (re-enable after the flag drop is moot:
    no DSE node remains).
  - **Views in the mixed phase:** a DSE-coordinated read of the view at ALL fails on our replica (DSE's read
    command names `.v`). **Decision (owner, 2026-09-26): translate the hidden column on the wire in both
    directions** (read commands, read responses and digests, mutations/view updates, hints, batchlog); stage 7
    follow-up in progress.
  - Every DSE node logs an ERROR stack for each connection an upgraded node opens with the 4.0-style probe:
    follow-up, connect at 11 directly to peers known as DSE (imported `nodes/peers` release versions, gossip).
  - The stage 9 access-control check timed out twice at LOCAL_QUORUM during startup (third start passed):
    follow-up, retry while the DSE connections come up instead of refusing the start.
  - **Soak passed:** the mixed cluster stayed `UN` on both products from 11:26 to 17:38 UTC (about six hours),
    no connection churn after the NodeSync step, no error but the deliberate view read.
  - **View translation delivered** (stage 7, commit `c0a64d7e0f`, `DseViewWireFormat`,
    `DseViewHiddenColumnCatalog`, test `DseViewWireFormatTest`): at version 11 in `DSE_6`, `.v` is accepted and
    turned into row liveness on everything DSE sends (read commands, responses, mutations, hints, batchlog, read
    repair) and added, with DSE's tombstones, to everything sent to DSE; digests at version 11 follow A13 Q13.06.
    Which views have `.v` comes from DSE's own `system_schema.hidden_columns`, read from the node's data
    directories at startup (old-format views have none); views with other hidden kinds refuse the start.
    Known limit: rows DSE wrote by UPDATE digest differently on the two products (one extra data read per such
    read above ONE; same rows, nothing repaired). Runbook preflight: views with other hidden kinds dropped on DSE
    before the upgrade; every node keeps its `system_schema/hidden_columns-*` directory.
  - Pending in M1: re-run of the view checks on the new build (ALL count via DSE, write via the upgraded node seen
    in the view on DSE, delete of `v`, TTL'd `v`, golden DSE bytes for the view), LZ4
    (`internode_compression: all`), the handshake byte comparison. Collector: A13 Q13.06 vs A03 Q03.08 on the
    hidden cell's local deletion time in digests; A21 Q21.04 on old-format views.
* **Lab M1, rollback after the six-hour run (2026-09-26):** DSE did not start on node 3: this software had written
  its own versions of DSE's `system` tables (local, peers, peers_v2, compaction_history, sstable_activity,
  size/table estimates, nodesync_checkpoints, sstable_activity_v2) and of every `system_schema` table (including
  its own `column_masks`) into the directories DSE uses (same table ids, other schemas); DSE refused
  `system/compaction_history` ("sstable metadata is not compatible with ... table schema"). Recovered by moving
  those sstables aside; lab `6e118bb`: `rollback-node.yml` now quarantines every `system`/`system_schema`
  sstable written after the rollback point before starting DSE. Stage 10's cleanup list gains this (the in-JVM
  harness could not show it: HCD 1.2 has its own system tables, not DSE's).
* **Lab M1, schema change reached DSE:** during the run the DSE nodes pulled this software's schema and now have
  `system_auth.network_permissions` and `system_distributed.partition_denylist` (DSE logs an error on their
  compaction options). This violates the schema freeze: in `DSE_6` this software must not add its own tables to
  the replicated system keyspaces (deferred until the flag is dropped). Stage 9 fix in progress; runbook text
  for a DSE cluster that already received them follows the fix.
* **Lab M1 with the fixed build (umbrella `5c05cb3795`, 2026-09-26):** node 3 started on the first try.
  - **Views pass against real DSE** (`captures/m1e-6865/views-check.txt` in the lab): count at ALL through DSE
    5000; write through this software seen in the view on DSE; delete of `v` removes it on DSE; `v` with TTL 20
    visible then expired on DSE; write through DSE seen through this software; change of `v` on DSE moves the view
    row on both products; final count 5001.
  - **Schema freeze holds:** the DSE nodes stay on their schema version; 65 DSE schema pulls from node 3 were
    answered with no schema (compatstatus `schema pull (answered with no schema)`), no DSE error, no merge.
  - **LZ4 fails:** with `internode_compression: all` every inbound LZ4 connection from DSE dies in
    `FrameDecoder.channelRead` (IllegalArgumentException): main-5.0 dropped HCD 1.2's hand-off of the
    decompressed `ShareableBytes` from `FrameDecoderLegacyLZ4`; no test ran the legacy LZ4 path end to end.
    Stage 6 fix in progress; the lab is back to `internode_compression: dc` meanwhile.
  - Open decision: `system_auth.resource_role_permissons_index` is created empty at the first NONE start (DSE has
    none); recommended: mandatory runbook step, automated by the drop-compat playbook, copying (resource, role)
    from `role_permissions` into it. *Superseded (2026-12-01, decision 3fn): the node fills it (P06, P33).*
* **Lab M1 on DSE 6.8.65: reached (2026-09-27, umbrella `d8329e7f92`).** Stage 6 LZ4 fix (`b2cbcf4c74`: the hand-off
  of decompressed blocks main-5.0 had dropped, plus a guard for blocks after a fatal error; DSE's blocks carry
  HCD 1.2's xxHash32 checksum, A12 Q12.05 erratum). With `internode_compression: all` on every node, all
  connections between the products are LZ4, every table counts right at ALL through DSE and through this software
  (views included), both products see all nodes `UN`. With the earlier results (handshake at 11 confirmed on the
  wire, six-hour soak, view checks, schema freeze), M1 is reached on 6.8.65; M1 on 6.9.26 waits for the collector.
  **Rollback, second finding:** moving this software's `system`/`system_schema` files aside was not enough — it
  compacts DSE's own sstables there, and DSE then lost part of its schema ("Error reading the schema of table ...
  in system_schema.columns"). Lab `f01595a`: `rollback-node.yml` restores `system` and `system_schema` from the
  `pre-cc5-<timestamp>` snapshot DSE takes at the upgrade (current files moved aside). Stage 10 and the runbook
  follow: rollback = restore those two keyspaces from the upgrade snapshot; LWTs in flight and batchlog entries
  of the run are lost (drain first).
* **Lab M1, no more handshake errors on DSE (2026-09-27, umbrella `0c2d0a3c2a`).** Stage 8 (`3fb7bba917`) connects at
  11 straight away to saved peers whose release is `4.0.0.<build>` (wp2 design §3 path 0). Stage 9 (`6fd1e16fa9`)
  makes the access-control check retry every 5 s for up to
  `-Dcassandra.internode_compatibility_mode.dse_restrictions_check_wait_seconds` (default 120) before it refuses
  the start. Lab: node 3 rolled back (restore from snapshot, clean DSE start, `verify.yml` green), upgraded again,
  then restarted. At the first start and at the restart the node logs the seeding line for both DSE peers, the
  DSE nodes log no handshake ERROR (there was one per probe before), the access-control check passes at the
  first attempt, `verify.yml` is green and `compatstatus` shows both peers at 11. DSE still logs one WARN per
  reconnection, `Seed gossip version is 11; will not connect with that version`: DSE tries 12 first because
  we gossip `NET_VERSION` 12 (wp2 §4), gets 11 back and reconnects at 11. It is expected and harmless; the runbook
  says so. Lab gotcha found on the way: every build of the branch is `5.0.7.0-SNAPSHOT`, so the lab's install
  kept the first extracted build; lab `f88cbd1` re-extracts when the tarball checksum changes.
  **Runbook text (startup wait):** *A node in `DSE_6` mode reads DSE's access controls (`RESTRICT`, row-level
  permissions) from `system_auth` at LOCAL_QUORUM while it starts. If those replicas are not reachable, it
  retries for up to `dse_restrictions_check_wait_seconds` (120 s by default) and then refuses to start. In a
  rolling upgrade the other nodes are up and the check passes within seconds. In a whole-cluster restart, start
  the nodes together, not one after the other. A node that must start alone while the other replicas stay down
  can be started once with `-Dcassandra.internode_compatibility_mode.dse_restrictions_local_check_only=true`,
  which checks the local replica only: remove the property at the next restart.*
  **Runbook text (DSE log):** *after a node is upgraded, each DSE node logs `Seed gossip version is 11; will not
  connect with that version` when it reconnects to that node; this is expected. An `Unexpected error while
  negotiating internode protocol handshake` ERROR on a DSE node is not expected: report it.* *Update (2026-10-08,
  decision 3al):* except on a node rolled back to DSE, which logs it once per upgraded node at its DSE start (runbook
  §4).
* **Lab M1, open (2026-09-27): upgraded node can keep a restarted DSE node down.** After the lab's second
  restart of DSE node 1 within three minutes, node 3 logged `state jump to NORMAL` for it but never `is now UP`; the DSE
  nodes saw all `UN`, and node 3 showed node 1 `DN` until node 1 was restarted again (three further restarts, with
  gossip TRACE on: echo sent at NORMAL, answered in about 3 ms, node UP). The gossiper marks a peer up only when its
  ECHO is answered, and sends one ECHO per peer state (upstream behaviour): a lost ECHO or response is never
  retried within that generation. Around its start DSE opens connections with its own version, then reconnects at
  11, which makes such a loss more likely than between two nodes of this software. Follow-up (stage 8): in `DSE_6`,
  resend the ECHO to a DSE peer that stays unanswered. Runbook text until then: *if an upgraded node shows a DSE
  node `DN` while the DSE nodes show every node `UN`, restart that DSE node (and disable NodeSync on it again).*
  **Reproduced 2026-09-28** (two of about six DSE restarts; evidence `collect/answers/captures/lab-6865-flagged-255/`
  §3). **Fixed in stage 8** (`e5a6bae330`, umbrella `3addb91870`): in `DSE_6` an ECHO to a DSE-identified peer that is
  refused or unanswered is sent again (one gossip interval after a failure, or after the request timeout), and ECHOs to
  DSE nodes carry the failure-callback flag as in HCD 1.2 (both extended to every peer on 2026-10-13, decision 3be).
  Lab: six DSE restarts, node marked up every time; twice DSE refused the first ECHO while starting and the retry marked
  it up 1.5 s later (evidence §4). The cause is DSE refusing ECHO during its start. Stage 8 keeps the
  request-at-12/flagged-255 identification paths, documented as not observed with 6.8.65; DSE peers are identified by
  gossiped `NET_VERSION`, the probe reply or the saved release.
  **Runbook text:** *after a DSE node restarts, an upgraded node can show it `DN` for a few seconds after it is
  NORMAL; `system.log` then shows `answered the echo request sent again ... marking it up` and `is now UP`. A DSE node
  that stays `DN` on an upgraded node while `nodetool gossipinfo` shows it NORMAL with a growing heartbeat is not
  expected: collect `debug.log` of both nodes.* **Runbook, NodeSync:** DSE re-enables NodeSync at every start;
  after any DSE restart disable it again at once (a persistent way is asked in Q34.10).
  **Also found:** on each DSE reconnection, our side logged `ERROR ... Timeout handshaking` 30 s after DSE gave
  up a socket, both for a request at 12 and for DSE's flagged first message (255), which DSE closes at once and
  reopens at 11 (A19 Q19.02 erratum). Fixed in stage 6 (`64a5de273b`, `609884ac9d`): in `DSE_6` those sockets are
  closed quietly and a close cancels the timeout; lab after the fix: `handshake_errors=0`, no ERROR on node 3; DSE turns NodeSync back on at
  every start (runbook: disable it again after any DSE restart); lab `1b255db` adds `m1-prepare.yml`,
  `m1-views-check.yml` and `m1-logs.yml`, and the collector's M1 on 6.9.26 is written as Q34.
* **Found by the stage 8 worker:** `gms/PendingRangeCalculatorServiceTest` fails since stage 4 (`5aeac2757a`): it
  mocks `Schema` and stubs only `distributedKeyspaces()`, while the service now reads `getNonLocalStrategyKeyspaces()`.
  Product code correct. Fixed in stage 4 (`586997938d`..`cfbaaa413d`: both accessors stubbed, plus a check that a
  LocalStrategy keyspace is left out), merged forward through stages 5 to 10; umbrella `39e06bfe6b`.
* **TDE (owner, 2026-09-28): out of scope until the known TDE bugs of `main-5.0` are fixed**; it cannot be tested
  before. Recorded as a limitation in `RUNBOOK.md` §0; the upgrade applies to clusters without TDE tables.
  *Update (2026-10-07, owner):* fixed on `origin/main-5.0`; stage 15 (after stage 14) syncs with it and adds TDE.
* **Collector round 3 (2026-09-28), reviewed in `collect/REVIEW-ROUND3.md`: M1 reached on DSE 6.9.26** (A34: upgrade,
  data and views through both products, `SAI+ca+` files, restart, 145-minute soak, rollback without SAI rebuild).
  Soak caveat: the Q32 playbook drained and restarted services on node 3 during it (clean re-run asked, Q35.01).
  Follow-ups: stage 9 refuses on the RLAC key `DSE_RLACA` only (A33 Q33.02, decision 3d); the 6.9.26 commit log and
  hints fixtures go into the stage 0/10 tests (A32); A33 Q33.03 contradicts A03 on HINT acknowledgements (Q35.03, then
  lab, then stage 7 if needed); DSE 6.9.26 completes its flagged handshake on the same socket (stage 8's
  identification path is used with 6.9); runbook: `nodesync: enabled: false` in DSE's `cassandra.yaml` (Q34.10), refuse
  manual DSE starts after the upgrade with a systemd drop-in (DSE refuses HCD 2.0's commit log; lab `5791e16`), expected schema-pull volume from DSE 6.9.
* **A35 (2026-09-28): M1 on DSE 6.9.26 fully reached** with a clean 121-minute soak on build `2d6a26e3f4` (the
  earlier ERRORs were DSE start attempts on the upgraded node). HINT is acknowledged by DSE at every dialect (A03
  wrong): stage 7 follow-up queued (wait for DSE's ack on hints sent to it). DSE 6.9's schema pulls scale with
  DSE × upgraded nodes (runbook note; measured in stage 11).
* **Owner requirements to close the initiative (2026-09-28):** the runbook (stage 12, detailed manual procedures,
  draft in `RUNBOOK.md`) and the preflight inspection tool for every DSE node (stage 12b), which fails when a
  forbidden feature is present on disk.
* **6.9.26 fixtures in the tests (2026-09-28, A32):** stage 0 `379bfbcdc8` and stage 10 `8435c6c429`, merged forward
  (umbrella `0934a56a5c`): the 6.9.26 segment replays in `DSE_6` and `NONE` (renamed `*.log.replayed` in `DSE_6`;
  *deleted since 3fp*), the
  6.9.26 hints file is left unread like the 6.8.65 one, the formerly skipped fixture tests run (11/11). New facts: the
  hints header checksums are Cassandra's own `HintsDescriptor` CRC32 (each long fed low half first) and the records use
  this software's framing; both DSE hints files decode at the DSE 6.8 messaging version and not at the current one
  (`DseHintsContentTest`). Q32 is closed.
* **Stage 11 lab item (from the stage 6 LZ4 fix, `b2cbcf4c74`):** capture a few LZ4-compressed blocks sent by DSE
  (`internode_compression: all`) as a unit-test fixture for `LegacyLZ4FramingTest`; DSE reading our LZ4 stream is
  already shown by the M1 runs on 6.8.65 and 6.9.26 (counts right with compression on). Stage 6 changed HCD 1.2's
  legacy LZ4 decoder (block hand-off, release after a fatal error) rather than restoring it unchanged.
* **Stage 11 part A (2026-10-02, lab `5791e16..d7ea459`):** canary (`canary-*.yml`, QUORUM writes and reads through
  every node of both products), `upgrade-cluster.yml` (preflight, serial per-node upgrade with gates, resumable;
  deletes DSE hints stranded for the upgraded node after its switch, `-e lab_truncate_undeliverable_hints=false`
  refuses instead), `drop-compat.yml` (refusal checks, NONE rolling restart, full repair, auth index rebuild; not run
  yet), `m2-checks.yml`, `m3-checks.yml`, `m3-hints.yml`. Runbook §3a/3b/§4/§5 now carry the manual procedures.
  **M2 passed** (269 checks: every writer/reader pair at ONE/ALL, QUORUM/QUORUM, ALL/ONE, statics, range, IN, GROUP BY,
  token-range and filtering reads, paging switching product every page). **M3 passed** (LWT v1 from three coordinators:
  162 applied, no lost update; counters; logged/unlogged/conditional batches; views 12/12; hints HCD→DSE delivered).
  **M5 passed** (61 min clean under canary, rollback, re-upgrade through `upgrade-cluster.yml`; canary 80 672 writes
  and reads, 0 failures). Found:
  1. **Bug:** `BlockingPartitionRepair.maybeSendAdditionalWrites` throws `ArrayIndexOutOfBoundsException: Index -1`
     when the speculative read-repair write targets a DSE replica (`msgVersionIdx(11) = 11 - minimum_version(12)`); a
     QUORUM read coordinated by HCD 2.0 fails (canary, 1 read). **Fixed** in stage 7 `2fc263d753` (merged forward;
     umbrella `495b9dfb73`): in `DSE_6` the per-version array starts at `DseCompat.OLDEST_PRE40_VERSION` and the
     mutation is sized and sent at 11; NONE unchanged. A whole-tree audit of version-offset arrays, caches and
     `version >= 4.0` assertions reachable by a peer at 11 found no other site. Tests: `BlockingReadRepairTest`, new
     in-JVM `MixedModeSpeculativeReadRepairTest` (both reproduce the crash before the fix).
  2. **DSE SAI queries:** DSE refuses to send its SAI verb `READS.MULTI_RANGE_READ` to an upgraded node (`Cannot write
     message ... to legacy node`) and reopens that connection every 100 ms until the read times out, dropping the
     other messages on it (DSE hints for node 3 follow). A DSE-coordinated SAI query at ALL always fails; at ONE and
     QUORUM it works only while DSE can avoid upgraded replicas. **Fixed** (stage 8 `7b55e5c7a7`, decision 3k): DSE kept
     node 3's old `dse_version` from `system.peers`; upgraded nodes now gossip `DSE_GOSSIP_STATE` with `dse_version`
     6.8.1, which turns DSE's endpoint grouping off, so DSE sends SAI range reads as `READS.RANGE_READ`. Lab (umbrella
     `0efa882080`): SAI queries coordinated by both DSE nodes at ALL and QUORUM return the rows, no `to legacy node`
     error since. Fallback: `-Dcassandra.internode_compatibility_mode.dse_version=none` on upgraded nodes plus
     `-Ddse.disable_endpoint_group_range_reads=true` on DSE nodes.
  3. **DSE hints for upgraded nodes are stranded** (~60 KB per switch per DSE node; `truncatehints` cannot remove
     them while DSE holds them open): deleted after each switch, writes restored by the repair after the flag drop.
  4. **Topology churn on DSE:** DSE logs `Node /<upgraded> state jump to NORMAL` and two `Updating topology` lines
     every ~1.3 s (about 2 700 an hour per DSE node) while node 3's own gossip state is stable. **Fixed** (stage 8
     `8b35773dbc`): CASSANDRA-19983 makes a node answer a digest about itself with all its states and DSE runs its
     listeners for each; DSE peers now get only the delta. Lab: 30–48 lines a minute before, 0 after (one per node 3
     start).
  5. DSE SERIAL reads time out with 0 responses under heavy contention (nothing written); counted apart in M3.
  M4 (whole cluster, flag drop) is next; it consumes the DSE lab, which is then rebuilt with `e2e.sh` and the DSE
  6.8.65 tarball now kept in `ansible/artifacts/`.
* **Lab M4 on DSE 6.8.65 (2026-10-03, umbrella `8545e7931e`, lab `8e4948b`):** `dsepreflight` READY on both DSE nodes and
  the aggregate; `upgrade-cluster.yml` upgraded nodes 1 and 2 (DSE hints converted: 327 and 755, 0 dropped); with all
  nodes on HCD 2.0 in `DSE_6`, M2 271/271 and M3 30/30; **the first flag drop passed** (`drop-compat.yml`: NONE rolling
  restart, full repair, 25 auth index pairs), then one schema version, counts right at ALL, M2 271/271, DDL and repair
  allowed again; canary 19 322 operations, 0 failures, 0 wrong reads. **Bug found:** DSE's rows in `system.paxos` carry
  version 1024 and this software decodes them as its own format (`AssertionError` in `PartitionUpdate`), so LWTs on
  partitions that took an LWT on DSE within `gc_grace_seconds` fail on HCD 2.0 replicas, in `DSE_6` and in NONE, and
  Paxos repair floods ERRORs (63 457 per node in 8 minutes). **Fixed** on stage 7 (`3d2a40db90`, merged up to s10 and
  s12b, umbrella `1c3056b3ae`; stage 10 bullet above): verified on the lab before the rows expired (build `8545e7931e` +
  `3d2a40db90`, 2026-10-03 13:34–13:40 UTC): LWTs through every node and every repair form succeed,
  zero ERRORs since the restarts (capture `m4-6865-paxos/after-fix/`). Lab reset next.
  The deferred system-keyspace additions could not be checked (DSE had merged them in M1 from an older build).
* **Upstream bug found on the way (2026-10-04, outside this project):** `SystemKeyspace.loadPaxosState` and
  `PaxosRows` compare `Ballot.uuidTimestamp()` (100 ns units since 1582) with a purge bound in Unix microseconds, so
  in `paxos_state_purging: repaired` the grace is a tenth of `paxos_purge_grace_period`, and the `legacy`/`gc_grace`
  bound never matches (no production impact: the production caller passes `nowInSec` 0). Introduced by CASSANDRA-19617
  (4.1.6+), present in apache 4.1, 5.0, trunk and `main-5.0`; it does not change this project's DSE handling. The
  owner has a draft ASF JIRA and handles it as a separate initiative (REVIEW-ROUND3, A39 §3).
* **Collector's milestones on DSE 6.9.26 (A39, 2026-10-04, umbrella `51d504d9c7`):** preflight READY ×3; M3 reached;
  M5 reached with caveats (canary RED only on planned stops; `--paxos-rollback` not yet used); M2 not reached
  (sections 1/1b unrun through HCD 2.0, Q40.01). New HIGH bug on stage 7: DSE's rows in `system.batches` stopped the
  batchlog replay (fixed, umbrella `c47d5594b0`). Runbook bound of the mixed phase by `gc_grace_seconds` and a repair
  on DSE before the first node: runbook §1 item 6. DDL through DSE documented as a known limitation (decision 3p); Q40
  (live LWTs on DSE's 6.9 Paxos rows by 2026-10-07).
* **Lab M5b on DSE 6.8.65 (2026-10-04, node 3 on HCD 2.0 `6c0d06ea72`, tool and re-upgrade from umbrella `c47d5594b0`,
  lab `6d9b552` with the rollback hold of `c4d7311`; `aa9ed4d` after the run):** node 3 held Paxos state of its own
  (chained LWTs, LWTs that did not apply, logged batches through every coordinator, three open rounds written into
  `system.paxos`) and was rolled back following runbook §4, with `dsepreflight --paxos-rollback` run at the lab's
  hold, after the restore (the out-of-order path, `--paxos-dir <quarantine>/system/paxos-<id>`): 94 partitions listed;
  their serial reads through a DSE node completed the two rounds a quorum had accepted and dropped the one only node 3
  held; afterwards serial reads agreed through every node, logs were clean, canary 0 failures and 0 wrong reads;
  re-upgrade with `c47d5594b0`: M3 30/30, counts right at ALL. **Bug found:** a `--paxos-dir` naming a parent
  directory (`<quarantine>` or `<quarantine>/system`) was read as empty without a word, skipping HCD 2.0's Paxos
  state. **Fixed** (stage 12b `83b117465a`, umbrella `59cb7a8c3e`, now required by runbook §1): such a directory is a
  problem (exit 1) naming, when it finds one, the directory to pass, and every directory read is listed. Lab `dfe3bf0`
  prints the tool's arguments at the hold, an empty quarantined table directory included (not yet run). Capture
  `m5b-6865-paxos-tool`.
* **Stage 9, NONE-mode refusal of a leftover DSE-only index (owner, 2026-09-29, option 2):** no remedy is offered for
  DSE Search in NONE mode (a Search index targets the `solr_query` pseudo-column, which even
  `-Dcassandra.index.unknown_custom_class.ignore=true` cannot load outside `DSE_6`; making it work is not worth it,
  since clusters using Search or other non-core DSE features cannot be upgraded, decision 3j). The message becomes:
  `internode_compatibility_mode NONE refused: the schema still contains the DSE-only index <ks>.<table>.<index> (<class>).
  DSE Search and the other DSE features outside DSE core are not supported by this software, and a cluster using them
  cannot be upgraded: the index must be dropped on DSE before the upgrade (the runbook's preflight and the DSE_6 startup
  checks refuse it)`. Delivered: stage 9 `337a90ddaa`, umbrella `be25eaa967`. Note: the message covers every
  `com.datastax.bdp.*` index class while the `DSE_6` check covers the Search classes; no other DSE index class exists
  (`CreateIndexStatement.DSE_INDEXES`). Minor leftover: the javadoc of `DseUpgradeGuards` (line ~218) says "the
  runbook quotes it" before the runbook exists.
* **Collector:** Q32 (6.9.26 commit log and hints) and Q33 (mixed-phase follow-up) are open; Q34 (M1 on 6.9.26,
  including the NodeSync question Q34.10) is ready.
