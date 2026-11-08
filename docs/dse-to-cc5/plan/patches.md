# Patches: the DSE 6 compatibility work as reviewable pull requests

This plan cuts the code of `dse-to-cc5-integration` into 26 self-contained pull requests (and one more, P26, new code
decided later, decision 3dy, opened as decision 3dz records; the DSE 5.1 series, P27 onward, is planned in section 9) on
github.com/eolivelli/cassandra, stacked where the code requires it. The input is the code-only view
`eolivelli/dse-to-cc5-code-only`: three commits on `8cccc5f3ed9` (the merge base when the view was cut, equal to
`eolivelli/main-5.0` then; now `b8bdd16490`, section 4):

| Commit | Content | Files | Lines |
|---|---|---|---|
| `3f87419c79` | production code, build, configuration, tool scripts | 150 | +21 463 / −539 |
| `3ee02ccb17` | tests and test data (`test/data/dse-compat`: 365 files) | 476 | +48 864 / −290 |
| `27b9fe840d` | reader documents and design notes | 11 | +12 753 |

The patches carry code only: production code, tests, test data, build files, configuration and tool scripts. The
third commit is in no patch (section 6). All line counts below are added lines as `git diff --numstat` gives them,
comments included: the code is heavily commented, so the real code is about half of each count.

P27 onward is the DSE 5.1 series of decision 3ee (`plan/stages.md`), stacked above P00 to P26 and planned in section
9; P00 to P26 do not change for it. Sections 1 to 7 are about P00 to P26, and section 8 gives the status of every
opened patch, those of the series included; section 9 says which rules of sections 1 to 8 apply to the series.

## 1. Rules for every patch

### 1.1 Self-contained

* A patch compiles, and passes its own gate (section 2), on top of its base: `main-5.0` or the patch it stacks on. Check
  it with JDK 17: `ant realclean && ant jar && ant build-test`, then the gate classes with `ant testsome` (unit) or
  `ant test-jvm-dtest-some` / `ant test-jvm-dtest-dse` (in-JVM).
* Production code, its tests and its test data are in the same pull request. Exceptions, test-only: P00 (a fix of the
  in-JVM dtest framework), P01 (the DSE-written fixtures and their reader, which many later patches use) and P21 (the
  two-DC tests, which span every feature).
* A test class whose methods exercise code of several patches is split by method: each method lands with the latest
  patch whose code it needs. Section 2 names the known cases; any other is found when the patch's tests are compiled on
  its base. A moved method is recorded in the patch's row of section 8, so the completeness check (section 5) can
  account for it.
* A patch changes only the files and hunks section 2 gives it. `git diff --name-only <base>...<branch>` is compared with
  the patch's list before the PR is opened.

### 1.2 Default behaviour unchanged

The feature stays off unless `internode_compatibility_mode: DSE_6` (or `-Dcassandra.internode_compatibility_mode=DSE_6`)
is set. The gates are `DatabaseDescriptor.isDse6CompatibilityMode()` (the node), `isDse6SSTableOutput()` (the node and
the offline tools) and `DseCompat.enabled()` / `DseCompat.isPre40Layout(version)` (the network code). With `NONE` no
pre-4.0 version is reachable: `MessagingService.minimum_version` stays 40, and the pre-4.0 codec paths throw
`AssertionError` when the mode is off (`DseCompat.checkPre40Layout`).

Some code runs in every mode on purpose: it reads what DSE left on disk, and that outlives the flag (the table of
`plan/removal-ticket.md`). Each PR body lists the behaviour its patch changes outside `DSE_6`. The known ones:

| Patch | Change outside `DSE_6` | Why it is safe for a cluster that never ran DSE |
|---|---|---|
| P00 | test infrastructure: `Instance` (in-JVM dtests) waits for the queued sstable deletions before `SSTableReader.shutdownBlocking` at stop, and fails the stop if they have not run within 60 s; `WithProperties` restores an absent property as absent | applies to every in-JVM dtest; its own PR off `main-5.0` |
| P03 | `Schema` accepts `LocalStrategy` for `dse_system_local` and `dse_insights_local` in the distributed schema; `Schema.getNonLocalStrategyKeyspaces()` replaces `distributedKeyspaces()` at 12 ring call sites (9 in `StorageService`, `BootStrapper`, `PendingRangeCalculatorService`, `SchemaArgsParser`), and drain flushes `Keyspace.distributed()`; a 13th call site (decision 3dq): `StorageService.getEffectiveOwnership(null)`, the effective ownership of `nodetool status` without a keyspace, compares the replication settings of `getNonLocalStrategyKeyspaces()` minus `REPLICATED_SYSTEM_KEYSPACE_NAMES` instead of `getUserKeyspaces()`, so a DSE local keyspace alone no longer makes that ownership "meaningless" | without those keyspaces the filtered list is the same object as `distributedKeyspaces()`, and the keyspaces whose settings the effective ownership compares are those of `getUserKeyspaces()` |
| P04 | `CC4NodesFileReader` reads DSE's address keys and DSE 6.9's empty peers map (before, all but the peer and preferred addresses were dropped, and the empty map failed the start), with an INFO line for that map, and reads a msgpack string address only as an IP literal (before: an import failure, or its bytes read as a raw address when 4 or 16 long); every load of a CC4 nodes directory lists it for import markers (a listing failure fails the start; with the flag dropped, a valid marker is archived with the directory to `nodes.migrated`, a stale one imports again, then archives). A DSE node started without the mode imports DSE's files and archives the directory, where a rollback to DSE does not find them: kept as it is (the owner, "Leave as is", decision 3dr) | a file written by CC4 carries none of DSE's keys and its peers file is an array, so it reads as before; markers exist only on a node that ran `DSE_6`, and without one the import, the archive and the absence of any flush are unchanged |
| P05 | `checkSSTablesFormat` rewritten on the new `walkSSTableFiles` (shared with the DSE_6 artefact check); `checkDsePeersWithoutFlag` refuses a `NONE` start while the upgrade marker or a record of DSE peers exists, and fails closed (a marker whose presence cannot be checked, an unreadable metadata directory for example, or a record that cannot be read also refuses the start, naming the file and the override); `nodetool compatstatus` prints one more line, `DSE 6 peers on record        : not maintained (internode_compatibility_mode NONE)`, and the MessagingService MBean has the attribute `DsePeersOnRecord`, empty (decision 3dt) | same visits and the same refusals for the existing check (a new test pins it); the marker and the record exist only on a node that ran `DSE_6`; outside `DSE_6` nothing is recorded, loaded or written, and `EndpointMessagingVersions` takes the same path as before |
| P06 | `CassandraAuthorizer` reads unknown permission names and unparseable or unknown resources as no grant, with a WARN once (before: exception); DSE's `UPDATE`+`TRUNCATE` read as `MODIFY` (INFO once); `Resources.tryFromName`. As opened (decision 3dt): `REVOKE MODIFY` on a data resource also removes `UPDATE` and `TRUNCATE` when the row holds them (a client warning and an INFO line when the role did not hold `MODIFY`); `GRANT` and `REVOKE` on a row with a null permissions set no longer throw a `NullPointerException`; DSE's `RESTRICT` (the `restricted` column) is not read, so a DSE restriction is not enforced (documented in `CassandraAuthorizer`); `nodetool compatstatus` prints one more line (the lone `UPDATE`/`TRUNCATE` grants dropped, in every mode) | this software never writes such rows: rows without DSE's names are read and written exactly as before |
| P06 | `SecondaryIndexManager.dseOnlyIndexRefusal`: a `com.datastax.bdp.*` index class refuses the start with a DSE-specific message. As opened (decision 3dt): DSE 6.8's SAI class name `com.datastax.bdp.index.StorageAttachedIndex` is an alias of `StorageAttachedIndex` in every mode; `IndexMetadata.validate` accepts an unknown custom index class when `cassandra.index.unknown_custom_class.ignore` is set (the manager already loaded it as a `NoopIndex`) | before, the same start failed on an unknown class; no schema of this software names a `com.datastax.bdp` class; the property only lets `validate` agree with the manager |
| P07 | `SerializationHeader` reads, in every mode, an sstable whose header names an unknown column starting with `.` through `DseViewHiddenColumns.resolve` (the hidden column of a DSE view: read, or refused with a DSE-specific `UnknownColumnException`; before, "Unknown column … during deserialization"); `SSTableWriter` drops that column from a header it reuses. As opened (decision 3du): the hidden column of a regular base column in the view primary key is read with one INFO line per view, any other such column refused; `SerializationHeader.make` and `SSTableWriter.Builder.setSerializationHeader` drop the column from a header that has it, any other header returned as it is; `UnfilteredSerializer` takes the new row path only for such a header, never for a static row; a partial stream or a scrub of such an sstable writes the expired liveness of its rows without the hidden cell as it is, so the sstable written has the smallest minimum timestamp until it is compacted (overlapping compactions purge less, no expired sstable of the view is dropped whole, the timestamps of the next compaction take more bytes); the startup check of the views returns at once outside `DSE_6` | this software never writes such a column name, so no sstable it could read before is read differently; a table that is not a view, a static column and a name without the leading `.` fail as before |
| P08 | none (decision 3du): the segment rename, the hints conversion and the WARN of unacknowledged hints are each gated by the mode; `HintsDescriptor`'s file name pattern is built from a shared host id expression, the same regular expression as before; the CDC segment manager's link clean-up moved to a helper unchanged | – |
| P09 | `nodetool compatstatus` prints one more line, `SAI version pinned           : not checked (internode_compatibility_mode NONE)`, and the MessagingService MBean has the attribute `DseSaiVersionPin`, null (decision 3du); the check reads and checks nothing | outside `DSE_6` nothing is read, checked or refused |
| P10 | none on the wire or in behaviour (decision 3dv); on paths that cannot be reached without the mode: below 4.0 the `Message` codec entry points and `InetAddressAndPort.Serializer` throw an `AssertionError` even with assertions disabled (the base code had `assert version >= VERSION_40`); a message whose verb has no serializer of its own (`REQUEST_RSP`, `INTERNAL_RSP`, `UNUSED_CUSTOM_VERB`) is sized and written with the serializer of its callback's request instead of failing on a null serializer; `Message`, `Mutation` and `CounterMutation` hold one more reference, null without the mode, and so does a local data response of `ReadResponse` since the follow-up of decision 3eh (its bytes from `VERSION_40` on, and those of `nb`, `oa` and `bti` sstables, unchanged); the new `ParamType` ids 2, 3, 4 and 7 are skipped when read from 4.0 on, as unknown ids were; `DataLimits` keeps its ordinals and its errors at every version | every pre-4.0 path is gated and `minimum_version` stays 40, so no peer is at a pre-4.0 version without the mode |
| P11 | the handshake and the framing are unchanged (decision 3dw): every pre-4.0 path is gated. Visible without the mode: a handshake whose first message never arrived is closed by the handshake timeout, with an error line naming the remote socket (before, the timeout task failed with a `NullPointerException` and the socket stayed open); the outbound debug line of the handshake versions prints the requested version (it printed the maximum accepted version twice), and the trace line of a first message names its framing instead of printing `true`; the MessagingService MBean has the attribute `DsePeers`, empty; `nodetool compatstatus` prints one more line, `DSE peers                    : not tracked (internode_compatibility_mode NONE)` | `minimum_version` stays 40; the timeout change only closes a socket that was left open |
| P12 | `EndpointState` loses the HCD-241 pre-4.0 state translation; gossip is otherwise unchanged byte for byte (decision 3dw: `DsePeerGossipTest.withoutTheModeTheAcksAreWrittenAndReadAsBefore`, every version from 4.0 on); `nodetool compatstatus`, on a node without the mode, notes a DSE node known from gossip only as `(DSE 6 node known from gossip only; reachable in DSE_6 mode only)` | unreachable since `minimum_version` is 40: dead code with `NONE`; the note is printed only for a DSE node's own gossip value |
| P13 | no production change (decision 3dw); the default build and test targets are unchanged and never need the HCD 1.2 dtest jar; `.build/run-tests.sh` has the new target type `jvm-dtest-dse`, and its `jvm-dtest` split leaves out the new classes that extend `DseDialectTestBase` (and refuses them with `-t`); `.build/docker/run-tests.sh` gives `jvm-dtest-dse` the memory of the other jvm-dtest types; `.gitignore` and `ide/idea-iml-file.xml` name `build-hcd12/` | test infrastructure only |
| P14 | none (decision 3dx): the schema exchange, the definitions of the replicated system keyspaces, the refusals of what needs tables DSE lacks and the trace rows are each gated by the mode; outbound schema pushes keep their version rule in every mode, which a new test pins | – |
| P15 | as opened (decision 3dx): `refuseJoinWithDsePeersInGossip` runs in every mode at bootstrap and replace, and refuses only when a gossip state of the shadow round carries a pre-4.0 `NET_VERSION` (DSE's own, 256 or more, or 11 or less), the node being replaced not counted; every other guard (the refused `join` of a node that has not completed its bootstrap included) and `StorageProxy.setPaxosVariant` (the v2 variants only) refuse while a peer is recorded at a pre-4.0 messaging version, which without the mode only a DSE `NET_VERSION` gossiped by an upgraded peer causes, and the removal of a lost DSE 6 node is then allowed as in `DSE_6` (P15's entry); the upgrade marker is no trigger; the schema freeze, the periodic status line and the refusal of repair messages are `DSE_6` only; new `MessagingService.isInstantiated` and `DsePeers.presumedSnapshot` (empty without the mode); the final write of the record of DSE peers at drain is a no-op without the mode. Follow-up (decision 3dz): the removal of a lost node of this software (one that gossips a `NET_VERSION` of 4.0 or later) is allowed in `NONE` as in `DSE_6`, while the guards are active there (a DSE 6 node seen in gossip); the new startup check `checkLostNodeSilence` runs in every mode and refuses a start only when `cassandra.internode_compatibility_mode.lost_node_silence_seconds` is set to a value it refuses (1.6), and logs at INFO a value it takes, in `NONE` too; `StorageService.DEFAULT_RING_DELAY_MILLIS` is a new constant, the same 30 s | only a gossiped DSE `NET_VERSION` or a pre-4.0 peer triggers the guards, and `minimum_version` stays 40; the guards never create the messaging service without the mode; the property is unset by default, and a cluster that never ran DSE has no node the guards act on |
| P16 | as opened (decision 3dx): the check never runs without the mode (both startup passes and the periodic check return at once, the periodic task is scheduled in `DSE_6` only), and its three properties are read only by it; `nodetool compatstatus` prints one more line, `DSE access controls ignored  : not checked (internode_compatibility_mode NONE)`, and its description names the access controls; the MessagingService MBean attribute `DseAccessControlCheck` is an empty map; the source of the lone DSE write grants that `compatstatus` prints reads `the rows read since startup; no startup check with internode_compatibility_mode NONE` (P06's: `the rows read since startup`) | nothing is read, checked or refused without the mode |
| P17 | as opened (decision 3dx): the check never runs without the mode (`verifyAtStartup` returns at once, the search-index branches of `SecondaryIndexManager` and `IndexMetadata` are gated); `nodetool compatstatus` prints one more line, `Non-core DSE traces          : not checked (internode_compatibility_mode NONE)`, and its description names it; the MessagingService MBean attribute `DseNonCoreTraces` is null; the `NONE` refusal of a `com.datastax.bdp` index class ends "the index must be dropped on DSE before the upgrade (a node in DSE_6 mode refuses a DSE Search index and loads any other as a no-op index)" | an index of an unknown class is refused, or loaded as a no-op index with the ignore property, as before |
| P18 | none (decision 3dw): no extra listener and no port change; `withLegacyPortIfNecessary` returns the same settings object. Follow-up (decision 3dz): `DseTlsPorts.sslFallback`, called by `OutboundConnection` and `NettyStreamingConnectionFactory`, returns the SSL fallback strategy it is given outside `DSE_6`, with nothing looked up | – |
| P19 | `BatchlogManager` decodes a batch stored at a DSE 6 version at the dialect and `PaxosRows` reads DSE's rows, in every mode (decision 3dx). Visible without the mode, for rows that already fail: a batch whose decoding throws a `RuntimeException` or an `AssertionError`, or that has no version, is kept with an ERROR instead of aborting the replay cycle (the ERRORs capped at 10 per run of the node, then one ERROR saying so and DEBUG lines, the periodic WARN listing the kept batches); a batch below version 12 whose decoding throws an `IOException` is kept, not skipped; a batch without mutations is removed; a `system.paxos` row without a ballot reads as no state instead of a `NullPointerException` | the versions this software stores are below 256; the `IOException` path is unchanged for versions 40 to 255; only rows that failed before are handled differently |
| P20 | the wire is unchanged without the mode (decision 3dx); the one change in every mode is the wording of the ERROR of a kept batch whose mutation writes to a materialized view, since the follow-up of decision 3dz: "repair the view <ks.view> on every node (the view replicas that miss its updates are usually other nodes), which restores the lost view rows that another replica of the view holds, or repair its base table <ks.table>, which restores the lost view rows only where the replicas of the base table differ, or rebuild the view (drop it and create it again, with materialized_views_enabled: true), which restores all the view rows" (as opened: "repair the base table <ks.table> of view <ks.view>, …, which restores all of them"; P19's "repair the tables it writes to" for the other tables); the new field of `ColumnFilter` is not in its `equals`, `hashCode`, `toString` or serialized form | only the text of an ERROR for a batch that cannot be decoded changes |
| P21 | none (decision 3dy): test-only, seven in-JVM test classes | – |
| P22 | none in the server, in any mode (decision 3dy): a new `CassandraRelevantEnv.DSE_HOME`, a javadoc of `DseTlsPorts`, and the new `nodes/DseNodesFiles` and `nodes/DseNodeRecord`, used by the tool only; the preflight tool is new, offline and read-only | – |
| P23 | none in the server, in any mode (decision 3dy): `SchemaKeyspace.createTableParamsFromRow` public, the new `Dse6NonCoreTraces.nonCoreKeyspaceFeature`, javadocs of `CassandraAuthorizer` and `DseViewHiddenColumns` | – |
| P24 | none (decision 3dy): the preflight tool only | – |
| P25 | none (decision 3dy): the preflight tool only | – |
| P26 | none (decision 3dz): the translation needs the mode, and the catalog of DSE's hidden columns is not read without it; a view update DSE stored fails to decode as before (a DSE batch is kept with its ERROR, a mutation of a DSE commit log segment fails its replay; the hints conversion runs in `DSE_6` only) | – |

### 1.3 Headers

Every new file carries the IBM header, except six files restored from the pre-CASSANDRA-18314 code (through
`origin/hcd-1.2.3`), which keep their ASF header (decision of 2026-09-25, `plan/stages.md` stage 6):
`net/FrameDecoderLegacy.java`, `net/FrameDecoderLegacyLZ4.java`, `net/FrameEncoderLegacy.java`,
`net/FrameEncoderLegacyLZ4.java`, `net/LegacyFlag.java`, `net/LegacyLZ4Constants.java`. The two new scripts
(`tools/bin/dsepreflight`, `test/bin/build-hcd12-dtest-jar.sh`) carry the IBM header. Fixture files under
`test/data/dse-compat/` carry none (they are artefacts written by DSE): `.build/build-rat.xml` excludes
`test/data/dse-compat/conf/**` and `test/**/*.tsv` (the fixtures' one tab-separated dump,
`paxos/dse-6.8.65/system-paxos.tsv`, beside the existing `test/**/*.csv` and `test/**/*.txt` rules) from RAT. A file
already in the tree keeps its header when a patch changes it.

### 1.4 Cleanups made during the split

Each cleanup is made in the patch that owns the file, and the same change is made on `dse-to-cc5-integration`
(section 6). Findings in the code-only view:

**C1. Plan and collection ids in comments.** About 210 added production lines in 55 files name a collection answer or
question (`A14 Q14.01`), a stage (`stage 9`), a decision (`decision 3f`), a lab run or milestone (`lab`, `M1`, `L04`), a
work package (`WP8`), a design section (`design §4`) or a path under `docs/dse-to-cc5`. Largest: `net/DseCompat.java`
(19), `tools/dsepreflight/NodeInspector.java` (18), `net/DsePeers.java` (15), `net/DseTlsPorts.java` (13),
`net/InboundConnectionInitiator.java` and `gms/DseGossipStates.java` (11 each), `service/Dse6AccessControlCheck.java`
(9), `net/DseDialectVersions.java` (8), `service/Dse6NonCoreTraces.java` and `db/view/DseViewHiddenColumnCatalog.java`
(7 each). Tests: about 440 lines in 63 files (comments, a few test names, `lab`/`collector` wording), mostly in
`DsePreflightTest`, `CC4NodesFileReaderDseTest`, `DseFixtures`, `DsePaxosRowsTest`, `DseHandshakeTest`,
`V11SerializationAuditTest`. The fixture files under `test/data/dse-compat/`, their `README.md` included, are published
unchanged (decision 3dm): C1 does not apply to them. Rule: keep the fact, drop the id ("DSE 6.8.65 answers …", not
"A34"; "observed with DSE 6.8.65" for "lab"). Find them with `git diff <base> <branch> | grep -E '^\+' | grep -nE
'\bQ[0-9]{2}|\bA[0-9]{2}\b|[Ss]tage [0-9]|[Dd]ecision [0-9]|\blab\b|[Cc]ollector|\bWP[0-9]|design §|plan
§|\bM[0-9]\b|\bL0[0-9]\b'` (`MetadataCollector` and `A40` (a 4.0 node) are false positives).

**C2. Comments that point at documents outside the product tree.** `docs/dse-to-cc5/SECURITY.md`
(`CassandraRelevantProperties`, `CassandraDaemon`, `Dse6AccessControlCheck`), `docs/dse-to-cc5/plan/stages.md`
(`DseUpgradeGuards` class comment), `docs/dse-to-cc5/collect/…` (`DseCompat`, `DsePeers`, `InboundConnectionInitiator`,
`Dse6SaiVersionPin`, `DseEchoRetries`), `wp2-handshake-design.md` (`VersionedValue`, `DseDialectVersions`, `DsePeers`),
"on the dse-to-cc5 branch" (`HintsDispatcher`, `ForwardingInfo`, `DsePeers`, `DseEchoRetries`), "plan §5, decision 2"
(`DseReadGuard`), "the plan (stage 9)" (`StorageService`, `SSTableImporter`). Replace with the reason itself.
Runtime messages that cite documents are C6.

**C3. Stale comments.** `SSTableImporter.importNewSSTables` and `StorageService` (the upgradesstables guard) say the SAI
version is "not pinned for DSE yet (WP8 part 2, deferred by stage 9)": `Dse6SaiVersionPin` pins it now (P09).
`DseCompat`: "Used by the gossip stage (stage 8)". `CompatStatus.NOT_REPORTED`: "a server of an earlier build of the DSE
6 compatibility work" (all of it ships at once; keep the fallback for a nodetool newer than the server, reword it).

**C4. Test names.** `ClusterAggregateTest.reportsOfTheLabNodesAgreeOnceTheyDescribeTheSameCluster`,
`DsePreflightTest.theDse6865LabNodeIsReadyAndLeftUntouched`, and in `PaxosRollbackTest`
`readsEachSSTableOnItsOwnAndTheSnapshotWithTheDseRowsOfTheLab`, `readsTheDse6926PaxosSSTableOfTheLabInTheSnapshot`,
`readsTheRowsOfTheM5RollbackCellByCell`, `readsTheQuarantineOfTheM5RollbackAfterTheRestore` and the helper
`assertM5Partitions`: name the fixture, not the lab or the milestone.
`DsePreflightTest.noTextOfTheToolHoldsAPlanDecisionId` stays (it guards the tool's output against such ids).

**C5. One move to cut a dependency.** `DseDialectVersions.isDse6ReleaseVersion` and `dse6MinorAndPatch` (pure functions
on a `CassandraVersion`) move to `DseCompat` (P02). Then the SAI pin (P09) and the preflight tool need no handshake
class, and P09 needs no network patch.

**C6. Runtime messages without document references** (decision 3dm: "Drop the references"). Messages state the problem
and the fix only, with no pointer to the runbook, its sections or appendices, SECURITY.md or any other document. About
107 string lines: 8 in the server (`StartupChecks` EC2 check, P05; `Dse6SaiVersionPin`, P09;
`SecondaryIndexManager.dseOnlyIndexRefusal`, P06; `Dse6AccessControlCheck`, P16; `Dse6NonCoreTraces`, P17) and the rest
in the preflight tool (`NodeInspector` 72, `SchemaInspector` 13, `DsePreflight` 5, `PaxosRollback` 4, `ClusterAggregate`
3, `NodeReport` 2; P22–P25). In the tool, the per-node upgrade path keeps its steps without their section labels
("Section 3b, step 1 (snapshot): …" becomes "Snapshot: …"), the heading "Runbook steps for this node" becomes "Upgrade
steps for this node", and the JSON key `runbook_steps` of `NodeReport.UpgradePath` becomes `upgrade_steps` (P22).
`ClusterAggregate` reads only the report's settings, never its steps, and no report has shipped: no alias, and
`NodeReport.FORMAT_VERSION` stays 1. Tests that assert the old texts change with them: `DsePreflightTest` (53 lines),
`ClusterAggregateTest` (3), `PaxosRollbackTest` (2), `Dse6GuardsTest` (5), `Dse6IndexClassesTest`,
`Dse6AccessControlCheckTest`, `Dse6NonCoreTracesTest` (2 each), `Dse6AccessControlMixedTest`,
`MixedModeMultiDcAccessControlTest`, `Dse6ModeSmokeTest`, `Dse6SaiVersionPinTest`, `Dse6StartupChecksTest` (1 each).
Find them with `git grep -niE 'runbook|SECURITY\.md|appendix|section [0-9]' -- src/java test`, string literals only (the
comments are C2). *In the tool, done by P22 to P25 (decision 3dy): no runtime text of the tool cites a document, and
`DsePreflightTest` guards it (`DOCUMENT_REFERENCE`, P25); the documents quote the new texts.*

**C7. The internal codename out of user-visible names** (decision 3dm: "Rename to hcd"). Every `cc5` a user or operator
sees becomes `hcd`; internal class and variable names may stay (for example `CC4UpgradeNodesPersistence`):

| Name | Where | Patch |
|---|---|---|
| `nodes/.imported-by-cc5-<host id>` → `.imported-by-hcd-<host id>` | `CC4UpgradeNodesPersistence.IMPORT_MARKER_PREFIX`, class comment; `CC4NodesFileReaderDseTest`, `Dse6RollbackArtefactsTest` | P04 (P13 for the dtest) |
| `nodes/.cc5-import-marker.tmp` → `.hcd-import-marker.tmp` | `CC4UpgradeNodesPersistence.MARKER_TEMP_NAME`; `CC4NodesFileReaderDseTest`, the `Dse6RollbackArtefactsTest` javadoc | P04 (P13 for the dtest) |
| snapshot tag `pre-cc5-<timestamp>` → `pre-hcd-<timestamp>` | `PaxosRollback.SNAPSHOT_PREFIX` and comments, `PaxosRollbackReport`, `DsePreflight` option help (`--paxos-rollback`, the snapshot option), `NodeInspector` (disk-space finding, snapshot step); `PaxosRollbackTest` (`TAG`, comments) | P22, P25 |
| `cc5-written-quarantine` (a directory name; in the code only in a test, also in one fixture dump, left unchanged) → `hcd-written-quarantine` | `PaxosRollbackTest` | P25 |

The comment "without a CC5 counterpart" that this work adds to `CC4NodesFileReader` becomes "without an HCD 2.0
counterpart" (P04). No log line, JMX attribute or nodetool output of this work carries `cc5`; the other `cc5` strings in
the tree (`MemtableParams`, `SchemaKeyspace`, `@Deprecated(since = "CC5")`) are `main-5.0`'s and stay. The fixtures
are published unchanged (decision 3dm), `cc5` strings included: their `README.md` names the `docs/dse-to-cc5/` paths,
the branches `dse-to-cc5` and `dse-to-cc5-integration`, the marker `.imported-by-cc5-<host id>` and a `pre-cc5-`
snapshot, and one Paxos dump (`paxos/dse-6.8.65-m5/node3-paxos-sstables-during-hold.txt`) the directory
`cc5-written-quarantine` and the same `pre-cc5-` snapshot, as the lab nodes wrote them; C7 does not apply to them. The
runbook, its reference, PREFLIGHT.md and the lab rename at the same time (section 6). *The two marker names: done in
P04, on the integration branch, in the runbook, its reference and the lab (decision 3dr); the snapshot tag and the
quarantine directory wait for P22 and P25.* *Done (decision 3dy): the snapshot tag in P22 and P25, the quarantine
directory in P25's test, on the integration branch, in the runbook, its reference, PREFLIGHT.md and the lab (section
6).*

**C8. Javadoc links to classes of later patches.** `DseViewHiddenColumns` and `DseViewHiddenColumnCatalog` (P07) link
to `DseViewWireFormat` (P20); `DseDialectVersions` (P11) links to `DseTlsPorts` (P18); `Dse6SaiVersionPin` (P09) links
to `DseDialectVersions#…`, retargeted to `DseCompat` by C5; `SerializationHeader` (P07: the `dseViewLivenessColumn`
field and getter) links to `DseViewWireFormat` (P20); `DseUpgradeGuards` (P15) links to
`Dse6AccessControlCheck#recheck()` (P16); `NodeInspector` (P22) links to `DseDialectVersions#dse6MinorAndPatch`,
retargeted to `DseCompat` by C5. Until the target lands, `{@code}` instead of `{@link}`; the
patch that adds the target turns them back into links.

**Clean already** (no action): no `TODO`, `FIXME`, `XXX`, `printStackTrace` or commented-out code in the added lines;
`System.out`/`System.err` only in `DsePreflight.main`; no runtime string carries a plan id (`DsePreflightTest` asserts
it for the tool).

### 1.5 Test-only hooks in production code

99 `@VisibleForTesting` members in 35 production files, most of them package-private accessors. The ones that let a
test change state, to keep in mind in review:

* `DseUpgradeGuards.accessControlRecheck` (a `static volatile Runnable` tests replace), `DseHintsConverter`'s file
  functions (failing stand-ins in tests), `DseEchoRetries.setClock`, `DseViewHiddenColumnCatalog.setInstance`.
* `DseUpgradeGuards.setLostPeerSilenceMillis` (P15, decision 3dx; public): how long a DSE 6 peer that is down must be
  silent to count as lost, a negative value restoring the default (the largest of 30 minutes, `max_hint_window` and
  twice the ring delay); the in-JVM `Dse6LostDseNodeTest` and `Dse6UpgradeGuardsTest` set it. *Gone (decision 3dz):
  P15's follow-up replaced it with the property of 1.6, which the tests set once their nodes have started;
  `DseUpgradeGuards.isLostDsePeer` is now package-private, for the tests.*
* `DatabaseDescriptor.setInternodeCompatibilityMode` (public).
* Resets: `DsePeers.reset`, `DseCompatRefusals.reset`, `DsePeersRecord.clear`/`awaitPersisted`,
  `DseTlsPorts.resetPlainFallbackRefusalLog` (P18's follow-up, decision 3dz),
  `Dse6SaiVersionPin.resetStatus`, `Dse6NonCoreTraces.resetStatus`, `Dse6AccessControlCheck.resetLastCheck`,
  `CassandraAuthorizer.resetLoneDseWriteGrants`,
  `CC4UpgradeNodesPersistence.resetPendingCompletion`/`awaitPendingCompletion`.
* `BatchlogManager.undecodableBatchIds`/`expireUndecodableBatchesWarnInterval`, `StartupChecks.getPreFlightChecks`,
  `Message.Serializer.skippedPayloadsPre40`.

None is reachable from configuration. They stay unless a reviewer asks.

### 1.6 System properties

Nine new `CassandraRelevantProperties`, all documented in the runbook, so all needed in production (ten since decision
3dz, the row of `lost_node_silence_seconds`; eleven since P34, the last row, whose runbook text comes with the 5.1
runbook, 9.5, when it is written):

| Property | Default | Use | Patch |
|---|---|---|---|
| `cassandra.internode_compatibility_mode` | (unset) | overrides the yaml setting | P02 |
| `cassandra.internode_compatibility_mode.dse_version` | `6.8.1` (in `DSE_5_1`: `5.1.51`) | the `dse_version` gossiped to DSE (`6.8.0`, `6.8.1` or `none`); in `DSE_5_1`, the one gossiped to DSE 5.1 nodes: only `5.1.51`, also the default in that mode, `none` or any other value refusing the start | P02 (read by `DseCompat`), checked at start from P12; its `DSE_5_1` meaning P32 |
| `cassandra.internode_compatibility_mode.ignore_dse_peers` | `false` | `NONE` start despite the marker or the record of DSE peers; in `DSE_6`, a start despite the DSE 5.1 marker or record, with a WARN of its own (3ek, 9.7's item 16) | P05; its `DSE_6` use on the DSE 5.1 files P31 |
| `cassandra.internode_compatibility_mode.ignore_sai_version_pin` | `false` | `DSE_6` start without the SAI pin | P09 |
| `cassandra.internode_compatibility_mode.allow_ddl` | `false` | lifts the schema freeze | P02 (tests of P02 to P13 and P20 set it), read from P15 |
| `cassandra.internode_compatibility_mode.dse_restrictions_check_wait_seconds` | `120` | retry time of the cluster-wide access-control read; in `DSE_5_1`, the wait after which a read still failing on the request (unavailable replicas, a timeout, a read failure) gives way to the check of this node's replica alone and a start with a WARN, while that replica's `role_permissions` has neither `restricted` nor `grantables`; a read aborted by the guardrails or failing otherwise still refuses the start (3ek, 9.7's item 43, applied in P33) | P16; its `DSE_5_1` meaning P33 |
| `cassandra.internode_compatibility_mode.dse_restrictions_local_check_only` | `false` | start when the cluster-wide read fails; in `DSE_5_1`, the start on this node's replica with no wait, one of the two ways, with `ignore_dse_restrictions`, past a read aborted by the guardrails or failing otherwise, which the fallback after the wait does not cover (3ek, 9.7's item 43, applied in P33) | P16; its `DSE_5_1` meaning P33 |
| `cassandra.internode_compatibility_mode.ignore_dse_restrictions` | `false` | start despite unenforced DSE access controls (they are dropped) | P16 |
| `cassandra.internode_compatibility_mode.ignore_dse_peer_workloads` | `false` | start despite non-Cassandra workloads in `nodes/peers`; in `DSE_5_1`, in the peers' entries of DSE 5.1's `system.peers`, as this node read them at its first start in the mode (`Dse51SystemTables.stored()`), not in the workloads the peers gossip | P17; its `DSE_5_1` meaning P33 |
| `cassandra.internode_compatibility_mode.lost_node_silence_seconds` | (unset: the largest of 30 minutes, `max_hint_window` and twice the ring delay) | how long nothing must have been heard of a node that is down for it to count as lost during the upgrade, so that it can be removed; at least the larger of one minute and twice the ring delay (60 s with the default ring delay), else the start is refused, in every mode (`StartupChecks.checkLostNodeSilence`); a value taken is logged at INFO | P15 (its follow-up, decision 3dz) |
| `cassandra.internode_compatibility_mode.ignore_dse51_compression` | `false` | in `DSE_5_1`, the start refusals of a table or view compressed with a compressor DSE 5.1 does not read, encrypted or given a `min_compress_ratio`, and of an sstable on disk compressed with such a compressor or encrypted, logged at WARN instead, for the one start in the mode that changes the compression (with `allow_ddl`) and rewrites the sstables (`nodetool upgradesstables -a`); the statements, schema changes and JMX settings that would set such a compression refused all the same | P34 |

Plus the environment variable `DSE_HOME` (`CassandraRelevantEnv`, P22) and the existing `cassandra.sai.latest.version`
documented in `conf/jvm-server.options` (P09). P16 as opened (decision 3dx) adds its three properties with the defaults
above (120, `false`, `false`). The silence after which P15 counts a DSE 6 node as lost (the largest of 30 minutes,
`max_hint_window` and twice the ring delay) is no property: tests set it through the hook of 1.5; whether operators
should get one is 7.2.16. *Decided (decision 3dy, 7.1.37): a property, added by a follow-up commit on P15's PR, its name
recorded here once its worker has chosen it.* *Done (decision 3dz): the row of `lost_node_silence_seconds`; the hook of
1.5 is gone. The value is read at each use and checked only at startup; a value below the floor is refused rather than
corrected, so that the node never uses a silence the operator did not set.* P34 adds no property for its storage mode:
`storage_compatibility_mode: DSE_5_1` is a new value of the existing yaml setting, set and dropped together with
`internode_compatibility_mode: DSE_5_1`, each refused without the other (9.2.4). P35 adds no property either:
`--jvm-options <file>`, the path of DSE 5.1's `jvm.options`, is an option of `dsepreflight` (P35's entry).

### 1.7 Exclusions

Not in any patch:

* the temporary default-memtable pin of the integration branch, which the code-only view also carries: the `memtable`
  hunks of `conf/cassandra.yaml` and `conf/cassandra_latest.yaml` (`trie_stage2`), the comment added to
  `test/conf/latest_diff.yaml`, `test/unit/org/apache/cassandra/schema/DefaultMemtableConfigurationTest.java`, and in
  `MixedModeReadWriteTest` the method `readsAndWritesAcrossVersionsWithTrieMemtableStage2` with
  `shippedMemtableSection`, `assertMemtableClass` and `memtableClass` (P13 keeps `readsAndWritesAcrossVersions`; the
  memtable-class parameter of its helper goes if nothing else uses it);
* the third commit of the code-only view (reader documents, design notes), everything under `docs/dse-to-cc5/` (plan,
  collection, history, lab submodule), `.bob/`, and three files the integration branch changes beyond the code-only
  view: `AGENTS.md`, `.gitmodules` (the lab submodule) and the `bdp/` entry of `.gitignore` (a collector working
  directory).

### 1.8 Texts accurate per patch

Decision 3do (the owner, on how the texts of a patch read: "Accurate per patch"). The texts of each pull request (the
`conf/cassandra.yaml` comments, the `Config` javadoc, log and error messages, other javadoc and comments, the
descriptions of `nodetool` commands) describe only what that patch does, not what later patches add. A later patch that
adds a behaviour extends the texts it touches, so that once every patch is in, the texts read as the integration
branch's again. The integration branch keeps its wording. The sentences a patch leaves out are listed under that patch,
with the later patch that restores each. Patches on the same base may extend the same text: one string literal, such as
the description of `nodetool compatstatus`, or one comment of `conf/cassandra.yaml`. Each extends the text of its own
base, so the branches conflict on that text when merged; the shared-files table names such texts. The same holds for
code that sibling branches extend side by side: the sections of `CompatStatus`, the MBean, its implementation and
`NodeProbe`, and the methods of `CompatStatusTest` that still assert the lines of several patches. *Since the restack
of decision 3dx every patch that extends those sections (P02, P05, P06, P09, P11, P12, P16 and P17) is on one chain,
P01 → P02 → P04 → P05 → P09 → P08 → P10 → P11 → P12 → P03 → P06 → P07 → P13 → P14 → P15 → P16 → P17, so they no longer
conflict there: the restack resolved P06's first commit against the `compatstatus` sections of P05, P09, P11 and P12 to
the integration branch's order (DSE peers, record, SAI pin, lone grants, refusals). The siblings left are P18 (on P11)
and P19 and P20 (on P13), which touch none of those sections; the texts they share with P15 and P16 follow the sibling
rule below.* Since decision 3dp the integration branch's `CompatStatusTest` has one method
per patch for the lines printed in `DSE_6` (`printsTheDialectPeersAndTheRefusalsInDse6Mode`, P02;
`printsTheRecordInDse6Mode`, P05; `printsTheSaiVersionPinInDse6Mode`, P09; `printsTheAccessControlCheckInDse6Mode`, P16;
`printsTheNonCoreTracesInDse6Mode`, P17): each patch adds its own method whole and leaves the others alone. The
integration branch's former `printsTheRecordAndTheRefusalsInDse6Mode` is gone and is not re-created in any patch. Three
methods there still assert the lines of sibling branches and are the known conflict points: `printsModesAndPeerVersions`
(the `NONE` lines of P05, P09, P11, P16 and P17), `printsTheRefusalsByReason` (the order of the sections of P05, P06,
P09, P11, P16 and P17) and `attributesOfAnEarlierServerBuildAreUnknown` (P05, P06, P09, P11, P16 and P17; P05 also moves
its last check from `getDseCompatRefusals` to `getDsePeersOnRecord`). There each patch asserts its own lines against the
sections present on its own branch (an order of sections, a full list of lines), so its assertions may differ from the
integration branch's until the merge, which resolves them to the integration content. A fourth method,
`aDseNodeKnownFromGossipOnlyWithoutTheMode`, mixes P05, P11, P12 and P16, which are on one chain: each extends it in
turn, and it does not conflict. `printsDseLoneWriteGrants` also asserts P11's "DSE peers" line; P06 removes that (its
"To do" item). In `Dse6ModeSmokeTest` the SAI assertions are in the helper `assertSaiVersionPinned(cluster, out)`, which
P09 adds with its call and the SAI property of the test. The completeness check (section 5) still applies: a conflict on
such a text or such code is resolved with the integration branch's content, and the union must then equal the
integration branch as before; a conflict anywhere else is a split error. *Since the restack of decision 3dx, P05, P06,
P09, P11, P16 and P17 are on one chain: the three methods are extended in turn along it and no longer conflict.*

The sibling rule (decision 3dx). A patch may need, for a text that is accurate per patch, code of a sibling branch that
is not below it: P19 and P20 (on P13) and P15 and P16 (on P14 and P15) are on two branches of P13. Neither patch carries
the other's part; whichever of the two merges second restores it, in a follow-up commit on its PR, with the integration
branch's wording. The pairs, each listed under both patches: P15 and P19 (the repair refusal in the ERROR of a kept
batch and in the tests of the batchlog and the Paxos state, their guard comments), P15 and P20 (the schema freeze in
the javadoc of `DseViewHiddenColumnCatalog`, which both extend, so the two branches also conflict on that sentence when
merged; the comment on `allowDdl` and the switch of the mode around the import of `DseViewWireFormatTest`; P15's longer
repair suffix in the ERROR of a kept batch), P16 and P20 (the comment on the views at the startup calls of
`CassandraDaemon` and of the in-JVM `Instance`). P26 (decision 3dz), on P20, extends the class javadoc of
`DseViewHiddenColumnCatalog` too, in the paragraph after P15's and P20's sentence (P20's sentence on how the catalog
decides the exchange of view data, and P26's on the view updates DSE stored and the catalog read before the replays):
a trial merge of the tops of P17 and P26 conflicts on that one sentence, as P17's and P20's do, and P26 restores
nothing of P15's (the completeness check of decision 3dz, section 5).

## 2. The patches

Order of the list = the patch numbers; the order of the merges is section 3's (since the restack of decision 3dx, P03,
P06 and P07 merge after P12). "Base" is the branch the PR targets while the lower patch is open; once the lower patch is
merged, the PR is retargeted to `main-5.0` (section 4). "preview" is the branch `dse-to-hcd-server-side-preview`
(section 4), the base of the PRs of the preflight tool. "After" names patches that must be merged first although they
are not the base (a join). Paths are relative to `src/java/org/apache/cassandra/` (production) and
`test/unit/org/apache/cassandra/` (tests) unless they start with `test/`, `conf/`, `tools/bin/`, `build.xml`, `ide/`,
`.gitignore` or `.build/`. `dsecompat/` names the in-JVM tests under
`test/distributed/org/apache/cassandra/distributed/test/dsecompat/`, except `dsecompat/DseFixtures`, `DseFixturesTest`
and `DseCommitLogReplayTest`, which are unit tests under `test/unit/org/apache/cassandra/dsecompat/`.

### Summary

The titles below are the patch titles. The title of each PR, and the subject of each commit of a PR, is `HCD-608: `
followed by the patch title, HCD-608 being the umbrella ticket of the initiative (decision 3dt; the owner, on
2026-10-28: "All the PR titles and commit messages should start with HCD-608, because that's the umbrella ticket for the
initiative, when you have time please fix all the current dse6-split patches and follow this pattern for all the patches
related to this initiative"; section 4): for example
`HCD-608: DSE 6 compatibility: test fixtures written by DSE 6.8 and 6.9`. The PR title, and not the commit subjects,
also carries the patch number in brackets after the prefix (decision 3du; the owner, on 2026-10-29: "let's add to the PR
title also the sequence number of the patch (P01, P02...), not in the commit message. please update them now"):
`HCD-608: [P01] DSE 6 compatibility: test fixtures written by DSE 6.8 and 6.9` (section 4).

| # | Title (PR title: `HCD-608: [Pnn] <title>`) | Base | After | Prod | Tests |
|---|---|---|---|---|---|
| P00 | In-JVM dtests: wait for the queued sstable deletions at instance stop; WithProperties restores absent properties | main-5.0 | – | 0 | ~220 |
| P01 | DSE 6 compatibility: test fixtures written by DSE 6.8 and 6.9 | main-5.0 | – | 2 | ~1 900 + 365 data files |
| P02 | DSE 6 compatibility: the `internode_compatibility_mode` flag and the on-disk output DSE reads | P01 | – | ~1 150 | ~1 300 |
| P03 | DSE 6 compatibility: DSE's local keyspaces in the distributed schema | P12 | – | ~110 | ~45 |
| P04 | DSE 6 compatibility: import of DSE's node metadata files | P02 | – | ~780 | ~1 000 |
| P05 | DSE 6 compatibility: startup checks, upgrade marker and record of DSE peers | P04 | – | ~830 | ~1 000 |
| P06 | DSE 6 compatibility: DSE grants in system_auth and DSE index classes | P03 | – | ~780 | ~1 600 |
| P07 | DSE 6 compatibility: sstables of DSE materialized views | P06 | – | ~930 | ~560 |
| P08 | DSE 6 compatibility: DSE's commit log segments and hints files at the first start | P09 | – | ~860 | ~2 570 |
| P09 | DSE 6 compatibility: SAI on-disk version pinned to the DSE release | P05 | – | ~490 | ~600 |
| P10 | DSE 6 compatibility: pre-4.0 message codec, payload serializers and the read guard | P08 | – | ~1 600 | ~4 300 |
| P11 | DSE 6 compatibility: pre-4.0 handshake and legacy framing with DSE 6 peers | P10 | – | ~2 150 | ~3 900 |
| P12 | DSE 6 compatibility: gossip with DSE 6 peers | P11 | – | ~1 430 | ~2 700 |
| P13 | DSE 6 compatibility: in-JVM mixed-cluster harness on HCD 1.2 nodes | P07 | P00 | ~100 (build) | ~3 300 |
| P14 | DSE 6 compatibility: schema exchange and system keyspace definitions | P13 | P00 | ~330 | ~1 300 |
| P15 | DSE 6 compatibility: operational guards and the schema freeze | P14 | P00 | ~520 | ~1 400 |
| P16 | DSE 6 compatibility: startup check of DSE access controls | P15 | P00 | ~1 060 | ~1 500 |
| P17 | DSE 6 compatibility: refusal of non-core DSE features | P16 | P00 | ~575 | ~1 600 |
| P18 | DSE 6 compatibility: internode TLS ports of DSE 6 peers | P11 | – | ~200 | ~470 |
| P19 | DSE 6 compatibility: batchlog and Paxos state stored by DSE | P13 | P00 | ~320 | ~2 000 |
| P20 | DSE 6 compatibility: materialized view data exchanged with DSE 6 peers | P19 | P00 | ~640 | ~1 500 |
| P21 | DSE 6 compatibility: mixed-cluster tests with two data centers | preview (7.2.17: (a)) | P14–P20 | 0 | ~1 500 |
| P22 | DSE 6 compatibility: preflight tool, node inspection | preview | P00–P21 | ~3 600 | ~2 700 |
| P23 | DSE 6 compatibility: preflight tool, schema inspection | P22 | – | ~870 | ~600 |
| P24 | DSE 6 compatibility: preflight tool, cluster aggregate | P23 | – | ~770 | ~1 100 |
| P25 | DSE 6 compatibility: preflight tool, Paxos rollback | P24 | – | ~1 870 | ~2 000 |
| P26 | DSE 6 compatibility: view updates DSE stored on its own disk | P20 | P00 | ~210 | ~950 |

Totals: production ≈ 21 500, as in the code-only view. Tests: the column, an estimate, sums to about 42 700; the
code-only view has 40 678 test lines outside the fixtures, plus the 8 186 text lines of the fixtures that P01's "365
data files" stands for (48 864 in all). P22 is above the size target: its core, `NodeInspector`, is one 2 000-line class
(risk 7.3.6). The two size columns stay the estimates made before the cut; an opened patch may differ (P03 as opened
adds 88 production and 271 test lines, its new `DseLocalKeyspacesTest` among them; P04 864 and 1 320; P05 967 and 1 249;
P06 819 and 1 792, 823 and 1 799 with its second commit; P07 984 and 2 150, with 354 fixture files and a section of the
fixtures' README besides; P08 1 148 and 3 090). P05 was restacked on P04 on 2026-10-29 (decision 3du), so that P09,
which needs both, has one base: P09 and P10, then on P05, have P04 below them, and the joins on P04 of P09 and P11 are
gone from the "After" column (section 3), as are P04 and P05 from P13's, now on its own chain. P09 as opened adds 490
production and 639 test lines. P08 was restacked on P09 on 2026-10-29 (decision 3dv), so that P10, which needs P08 and
continues the chain above P05, has one base: the chain is P01 → P02 → P04 → P05 → P09 → P08 → P10, P06 and P07 stay on
P02, P00 and P03 on `main-5.0`; P10's join on P08 is gone, and so is P08 from P13's "After" column. P10 as opened adds
1 460 production and 4 648 test lines. As opened (decision 3dw): P11 2 072 production and 4 237 test lines (the yaml
files counted as production), P12 1 589 and 2 975, P18 205 and 612, P13 88 build and 3 055 test lines (its build script
among them). The restack of decision 3dx (the owner: "move them into the chain"; 7.2.9 and 7.2.10 decided: (b)) moved
P03, P06 and P07 into the chain below P13: the chain is P01 → P02 → P04 → P05 → P09 → P08 → P10 → P11 → P12 → P03 → P06
→ P07 → P13 → P14 → P15 → P16 → P17, with P19 on P13, P20 on P19, P18 on P11 and P00 on `main-5.0`; P13's joins on P03,
P06 and P07 are gone, those of P16 and P17 on them too, and P13 to P17, P19 and P20 merge after P00. As opened (decision
3dx): P14 371 production and 1 049 test lines (358 and 1 045 before the restack, which added the texts of P06 it
restores), P15 812 and 2 036, P16 1 231 and 1 806, P19 343 and 2 438, P20 785 and 1 457, P17 590 and 1 590. As opened
(decision 3dy): P22 3 539 production and 2 444 test lines (`NodeInspector` 2 029; the javadocs of `CassandraAuthorizer`
went to P23, and the parts of `DseTableReader` and `DseNodeFixture` that P23 and P25 use went to them), P23 1 205 and
766, P24 919 and 1 370, P25 2 117 and 2 274 (its script lines counted as production), and P21 none and 1 528. With P21
to P25 opened, all 26 patches are open (section 8). As opened (decision 3dz): P26 211 production and 953 test lines;
with their follow-up commits, P15 941 and 2 461 (the follow-up 209 and 491), P18 328 and 1 125 (126 and 513), P20 791
and 1 458 (13 and 12).

### P00 — In-JVM dtests: wait for the queued sstable deletions at instance stop; WithProperties restores absent properties

* Purpose: a fix of the in-JVM dtest framework, found with the DSE 6 harness but not specific to it: at instance stop,
  let the sstable deletions queued on the non-periodic tasks executor run before `SSTableReader.shutdownBlocking`
  clears the lookup they need (otherwise a compaction's inputs and committed transaction log stay on disk); and
  `WithProperties` restores a property that was absent as absent (it restored the default value).
* Files: `test/distributed/org/apache/cassandra/distributed/impl/Instance.java` (`waitForDeletions` and its call in the
  stop sequence, not the DSE 6 startup calls),
  `test/distributed/org/apache/cassandra/distributed/shared/WithProperties.java`.
* Tests (new): `test/distributed/org/apache/cassandra/distributed/test/InstanceStopDeletesObsoleteSSTablesTest.java`,
  `test/unit/org/apache/cassandra/distributed/shared/WithPropertiesTest.java`.
* Behaviour (in-JVM dtests only): the stop waits for the queued deletions at most one minute; if they have not run by
  then, the stop fails with a `TimeoutException` ("Timed out after 60000 ms waiting for the queued sstable deletions").
  After a drain the executor is already shut down and there is nothing to wait for.
* Depends on: nothing. Parallel: yes; merged before P13 (decision 3dm), and before P14 to P17, P19 and P20 (decision
  3dx): without it the in-JVM `Dse6RollbackArtefactsTest` fails at times on those branches, a compaction of
  `system_schema.tables` still running at the harness stop leaving its transaction log behind, the case P00 fixes (on
  P14's head alone 2 runs in 4 failed, 1 in 5 before the restack; with P00 merged in locally 7 in 7 passed).
* Gate: the two tests above; in-JVM `GossipTest`, `MessageForwardingTest` and the dtests that restart instances
  (`ring/BootstrapTest`). `ResourceLeakTest`, named in the first draft, is `@Ignore`d on `main-5.0` and is not part of
  the gate.
* Branch `dse6/p00-dtest-instance-stop` (the draft's name was `dse6/p00-dtest-stop-deletions`), PR #75.

### P01 — DSE 6 compatibility: test fixtures written by DSE 6.8 and 6.9

* Purpose: the artefacts real DSE 6.8.65 and 6.9.26 nodes wrote (schema, sstables, nodes files, commit log, hints,
  Paxos, gossip, handshake bytes, configuration), and the test helper that reads them. No product code.
* Files: `test/data/dse-compat/**` (365 files, its `README.md` included), published unchanged (decision 3dm);
  `dsecompat/DseFixtures.java`; `.build/build-rat.xml` (exclude `test/data/dse-compat/conf/**` and `test/**/*.tsv`,
  1.3). 368 files in all.
* Tests: `dsecompat/DseFixturesTest` (23 tests).
* Depends on: nothing (`DseFixtures` uses only `main-5.0` classes). Parallel: yes.
* Gate: `DseFixturesTest`; `ant rat-check`.
* Cleanup: C1 in the `DseFixtures` and `DseFixturesTest` comments only; the fixtures' `cc5` strings stay (C7).
* Branch `dse6/p01-fixtures`, PR #77.

### P02 — DSE 6 compatibility: the `internode_compatibility_mode` flag and the on-disk output DSE reads

* Purpose: the setting and its checks (`storage_compatibility_mode: HCD_1`, `bti` at trie version `bb`, numeric
  generations, the compression rules, `paxos_variant: v1`), the on-disk half inherited by offline tools, the files DSE 6
  must read after a rollback (114-bucket cell histogram, transaction log names and records), the shared facts and
  counters, and `nodetool compatstatus` with its first lines.
* Production files:
  * new: `config/InternodeCompatibilityMode.java`, `net/DseCompat.java` (whole, with the two helpers of C5; its texts
    per 1.8), `net/DseCompatRefusals.java`, `db/lifecycle/DseTransactionLogs.java`, `tools/nodetool/CompatStatus.java`
    (mode, storage mode, sstable format, peers with a known version, requests refused);
  * `config/Config.java`, `config/DatabaseDescriptor.java` (all hunks), `config/CassandraRelevantProperties.java`
    (`INTERNODE_COMPATIBILITY_MODE`, `INTERNODE_COMPATIBILITY_MODE_DSE_VERSION`, and the constant
    `INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL` only, which the tests of P02 to P13 and P20 set and P15 reads),
    `service/paxos/Paxos.java` (`checkPaxosVariantAllowed`), `io/sstable/metadata/MetadataCollector.java`,
    `db/lifecycle/LogFile.java`, `db/lifecycle/LogRecord.java`, `db/commitlog/CommitLogDescriptor.java` (`version()`,
    used by P05 and P08);
  * `net/MessagingServiceMBean.java`, `net/MessagingServiceMBeanImpl.java`, `tools/NodeProbe.java`: the attributes
    `InternodeCompatibilityMode`, `StorageCompatibilityMode`, `SSTableFormatVersion`, `EndpointMessagingVersions`,
    `DseCompatRefusals`; `net/EndpointMessagingVersions.java` (`snapshot()`, read by `getEndpointMessagingVersions`);
    `tools/NodeTool.java` (registration);
  * `conf/cassandra.yaml`, `conf/cassandra_latest.yaml`: the `internode_compatibility_mode` section only.
* Tests: `config/InternodeCompatibilityModeTest`, `InternodeCompatibilityModeClientTest`,
  `InternodeCompatibilityModeToolTest`, `Dse6TrieVersionInitialisedEarlyTest`, `DatabaseDescriptorRefTest` (one line),
  `io/sstable/metadata/MetadataCollectorDse6Test`, `db/lifecycle/DseTransactionLogsTest`, `net/DseCompatRefusalsTest`,
  `net/DseCompatTest` (new, see below), `tools/nodetool/CompatStatusTest` (the methods on the P02 lines),
  `dsecompat/Dse6ModeSmokeTest` (without the SAI property, the call of `assertSaiVersionPinned` and the helpers
  `assertSaiVersionPinned` and `saiVersionPinRefusal`, which join P09, and without P11's clause of the mode's WARN and
  P15's sentence of the class javadoc, "Texts restored by later patches").
* Depends on: P01 (`MetadataCollectorDse6Test` reads fixture sstables). Every later patch but P03 needs P02.
* Gate: the tests above; `NONE` invariance: `DatabaseDescriptorTest`, `LogTransactionTest`, `MetadataSerializerTest`,
  `StartupChecksTest`.
* Cleanup: C1/C3 in `DseCompat`, C3 in `CompatStatus.NOT_REPORTED`, C5.
* As opened, beyond the plan above (draft PR #78, branch `dse6/p02-flag`, base `dse6/p01-fixtures`; opened at
  `fab24a8eb1`, then the text fixes of 1.8 as `2a73758d2f` and a counter reset in `CompatStatusTest` as `ddc2303024`,
  each squashed into the one commit and force-pushed, decision 3dp):
  * a new test, `net/DseCompatTest`: the pure functions of `DseCompat`, the two helpers of C5 included; the
    release-version test moved there from `DseDialectVersionsTest`, on the integration branch too;
  * `CompatStatusTest` trimmed by method and by assertion: P02's `printsTheDialectPeersAndTheRefusalsInDse6Mode`, the
    peers at the dialect and the refusals in `DSE_6`, which the integration branch has since taken over byte for byte
    when it split its method of five features into one method per patch (1.8, decision 3dp); a new method,
    `aServerWithoutTheAttributesHasNoCompatibilityStatus`; the `requireAuthentication()` call left out, P06 adds it
    back;
  * `CompatStatus` prints P02's lines only, and its description names only them; the MBean, its implementation and
    `NodeProbe` grow with the later patches' lines (the shared-files table). P05, P06, P09, P11, P12, P15, P16 and
    P17, when cut, restore the integration branch's content of `CompatStatus` (their lines, their words of the
    description and of the class javadoc; P12 a comment, a javadoc and a note), `CompatStatusTest` and
    `Dse6ModeSmokeTest` that falls to them (the "Restores" item of each, and "Texts restored by later patches");
  * a review fix, made on the integration branch too: for a server without the compatibility attributes (one older
    than the `nodetool`), `nodetool compatstatus` prints one line and nothing else,
    `Internode compatibility mode : unknown (this node does not report its compatibility status)`.
* Gate as run, green (JDK 17): `InternodeCompatibilityModeTest` (21 tests), `InternodeCompatibilityModeClientTest` (1),
  `InternodeCompatibilityModeToolTest` (1), `Dse6TrieVersionInitialisedEarlyTest` (1), `DatabaseDescriptorRefTest` (1),
  `MetadataCollectorDse6Test` (3), `DseTransactionLogsTest` (12), `DseCompatRefusalsTest` (3), `DseCompatTest` (7),
  `CompatStatusTest` (7), `Dse6ModeSmokeTest` (2, in-JVM); `NONE` invariance: `DatabaseDescriptorTest` (44),
  `LogTransactionTest` (49), `MetadataSerializerTest` (8), `StartupChecksTest` (15); checkstyle and `ant rat-check`.
  Three review rounds; two more for the text fixes and the split of the integration branch's `CompatStatusTest`, after
  which `CompatStatusTest` (7), `Dse6ModeSmokeTest` (2) and checkstyle-test are green again.
* On the integration branch: `32dad18ee3` on `dse-to-cc5-split-fixes` (section 6): C5 with its callers updated
  (`DseDialectVersions`, `DseTlsPorts`, `Dse6SaiVersionPin`, `NodeInspector`), `DseCompatTest`, and the
  `CompatStatus` line for a server without the attributes. Green there: P02's gate, `DseDialectVersionsTest` (13),
  `DseTlsPortsTest` (8), `Dse6SaiVersionPinTest` (19), `DsePreflightTest` (85), `CompatStatusTest` (11). Then
  `f7ea1c46e7` on `dse-to-cc5-split-fixes` (decision 3dp, test code only), built on the integration branch at
  `6a7280c6e4`, which fast-forwarded to it: `CompatStatusTest`'s `printsTheRecordAndTheRefusalsInDse6Mode` split into
  one method per patch (1.8), each resetting the state it checks and restoring it and the mode afterwards; the SAI
  assertions of `Dse6ModeSmokeTest` moved to the helper `assertSaiVersionPinned(cluster, out)`, called at the end of the
  `DSE_6` test. Green there: `CompatStatusTest` (15, was 11), `Dse6ModeSmokeTest` (2), checkstyle-test.

#### Texts restored by later patches

The sentences of the integration branch's texts that P02 leaves out (1.8), each with the later patch that restores it
(decision 3dp). The later patch takes the integration branch's wording as it is; where a sentence is long, the file and
member are named instead of the words. Where a sentence of P02 is rewritten rather than extended, P02's words go.

* P09 (SAI pin):
  * `conf/cassandra.yaml` and `conf/cassandra_latest.yaml`, the `internode_compatibility_mode` comment, after
    "flush_compression fast or table.": "It also requires the SAI on-disk version to be pinned to the one the cluster's
    DSE release writes, with -Dcassandra.sai.latest.version=aa (DSE 6.8) or =ca (DSE 6.9) in jvm-server.options.";
  * `Dse6ModeSmokeTest`: the SAI property of `formerDseNodeWritesBbSstablesWithNumericGenerations`
    (`SAI_CURRENT_VERSION` `aa`, with its comment), the call of `assertSaiVersionPinned(cluster, out)` at the end of the
    test, the helpers `assertSaiVersionPinned` and `saiVersionPinRefusal`, and their imports.
* P10 (codec):
  * `net/DseCompatRefusals`, class javadoc: "by reason: the message features that cannot be sent to a DSE 6 peer (verbs
    and reads the pre-4.0 dialect lacks)".
* P11 (handshake, dialect):
  * both yaml files, the same comment, after P09's sentence: "With DSE 6 peers the node speaks the pre-4.0 internode
    dialect DSE uses with non-DSE peers.";
  * `config/Config`, javadoc of `internode_compatibility_mode`: "and lets the node speak DSE's pre-4.0 internode dialect
    with DSE 6 peers";
  * `config/DatabaseDescriptor`: the WARN of the mode gains "; it speaks with DSE 6 peers the pre-4.0 internode dialect
    DSE uses with non-DSE peers" (before ", until the flag is dropped"), and `Dse6ModeSmokeTest` asserts that WARN; the
    javadoc of `isDse6CompatibilityMode` becomes "the gate of every DSE-specific code path: the on-disk format DSE
    reads, the pre-4.0 internode dialect spoken with DSE 6 peers" (P15 ends it); the javadoc of
    `applyInternodeCompatibilityMode` takes "the settings a DSE peer needs to read what this node writes";
  * `config/InternodeCompatibilityMode`: the first line "Which foreign internode dialect this node is willing to speak,
    on top of its own."; `NONE` "Only the native dialects of this software; the default."; in the class javadoc "A node
    in the mode also speaks, with DSE 6 peers, the pre-4.0 handshake and the Cassandra 3.0.14 messaging dialect DSE uses
    with non-DSE peers" (P12 and P15 extend it);
  * `net/DseCompat`: `DSE_DIALECT` "and the only one this software speaks with DSE"; `enabled()` "True while the node
    accepts DSE 6 peers: the guard of every pre-4.0 code path."
* P12 (gossip):
  * `config/InternodeCompatibilityMode`, class javadoc: "with DSE's gossip states";
  * `config/CassandraRelevantProperties`, the javadoc of `INTERNODE_COMPATIBILITY_MODE_DSE_VERSION` as the integration
    branch words it ("gossips to DSE nodes as its dse_version …", "Read only in that mode; any other value refuses the
    start");
  * `net/DseCompat`: the javadocs of `NET_VERSION_PUBLISHED` ("published in DSE_6 mode"), `NO_DSE_VERSION` ("with which
    this node gossips no DSE_GOSSIP_STATE"), `gossipedDseVersion` ("this node gossips …", "or null when it gossips
    none") and `isPre40Initiate` ("stored OSS_40 for us (from our gossip NET_VERSION, …)"); the message of the
    `dse_version` refusal in `gossipedDseVersion` ("which this node gossips to DSE nodes so that they do not send it the
    range reads …, or 'none'"), and in `DseCompatTest` its assertion (`hasMessageStartingWith`, as on the integration
    branch). That message ends in an ambiguous "or 'none'"; P12 rewords it on both sides (the patch and the integration
    branch), P02's word order being the clearer start;
  * `tools/nodetool/CompatStatus`: the comment on the raw versions ("11 for a DSE node in DSE_6 mode, by the handshake
    and by gossip alike; only a node without the mode records …"), the javadoc of `isDseGossipValue` ("which only a
    node without the mode records") and the note "; reachable in DSE_6 mode only" of a DSE node known from gossip only;
  * `CompatStatusTest.aDseNodeKnownFromGossipOnlyWithoutTheMode`: that note in its assertion, and its comment "without
    the mode, …".
* P15 (guards, schema freeze):
  * `config/CassandraRelevantProperties`, the javadoc of `INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL`: "Lifts the schema
    freeze …" (P02's says nothing reads it yet);
  * `config/InternodeCompatibilityMode`, class javadoc: "and refuses the operations a mixed cluster cannot run
    (topology changes, repair, sstable rewrites, schema changes)";
  * `config/DatabaseDescriptor`, javadoc of `isDse6CompatibilityMode`: "and the operations refused during the
    upgrade";
  * `net/DseCompatRefusals`, class javadoc: "the upgrade's operational guards (topology changes, repair, sstable
    rewrites, the schema freeze)" and "and in the periodic status line of the upgrade"; P15 keeps P02's "chosen by
    the callers", not the integration branch's former "chosen by the guards": the integration branch has taken P02's
    word (7.2.2, decided 2026-10-28: (b); ported by P05's commit there, decision 3dt);
  * `Dse6ModeSmokeTest`, class javadoc: "and the schema freeze of the mode is lifted by its property for the table";
  * `MetadataCollectorDse6Test`, the comment of `aFlushInDse6ModeWritesDsesCellCountHistogramAndWithNoneItsOwn`:
    "DSE_6 freezes schema changes, which this test does not exercise".

The `compatstatus` lines and words of the description that P05, P06, P09, P11, P16 and P17 restore are in their own
"Restores" items. So P09 touches both yaml files beyond its plan, and P11 both yaml files, `Config` and
`DatabaseDescriptor` (the WARN and two javadocs).

### P03 — DSE 6 compatibility: DSE's local keyspaces in the distributed schema

* Purpose: a node upgraded from DSE loads `dse_system_local` and `dse_insights_local` (`LocalStrategy`) without
  treating them as ring data.
* Production: `schema/Schema.java`, `schema/SchemaConstants.java`, `db/Keyspace.java` (`distributed()`),
  `dht/BootStrapper.java`, `service/PendingRangeCalculatorService.java`,
  `repair/consistent/admin/SchemaArgsParser.java`, `service/StorageService.java` (the 9 `getNonLocalStrategyKeyspaces`
  swaps, the 2 `Keyspace.distributed()` lines of drain and, new in the PR, `getEffectiveOwnership`).
* Tests: `service/StorageServiceDrainTest`, `gms/PendingRangeCalculatorServiceTest`, and, new in the PR,
  `schema/DseLocalKeyspacesTest`. `schema/DseSchemaLoadTest`, which loads a DSE 6.8.65 schema with these keyspaces,
  joins P17: its shared helper `loadAndCheckDseSchema` also runs `Dse6NonCoreTraces.verifyAtStartup` (P17), checks the
  schema pull answers (P14) and `DsePeersRecord` (P05).
* Depends on: `main-5.0` only (`SchemaConstants`, `KeyspaceParams.local()` in the tests). Parallel: yes. *Since the
  restack of decision 3dx its base is P12, for the patches above it, not for its own code.*
* Gate: the tests above; `SchemaTest`, `StorageServiceServerTest`, `BootstrapTest` (in-JVM).
* As opened, beyond the plan above (draft PR #79, branch `dse6/p03-dse-local-keyspaces`, base `main-5.0` at
  `b8bdd16490`, one commit `ef9ab28d88`, decision 3dq):
  * a new test, `schema/DseLocalKeyspacesTest` (3 tests): the two keyspaces load from `system_schema` and stay out of
    the keyspaces that own token ranges, of the `repair_admin` tables, of the default keyspace of the range-to-endpoint
    map and of the effective ownership, and the filtered list is the distributed list itself once they are dropped;
    `LocalStrategy` is still refused for any other name; the names are compared exactly. The plan had no test of the
    `Schema` filter and of the loading from `system_schema`, `DseSchemaLoadTest` being P17's;
  * new code, made on the integration branch too: `StorageService.getEffectiveOwnership(null)`, what `nodetool status`,
    `ring` and `describecluster` use without a keyspace, compares the replication settings of
    `Sets.difference(getNonLocalStrategyKeyspaces().names(), REPLICATED_SYSTEM_KEYSPACE_NAMES)` instead of those of
    `getUserKeyspaces()`, so a DSE local keyspace alone no longer makes the effective ownership "meaningless". A 13th
    call site, and a behaviour outside `DSE_6` (1.2);
  * texts, on the integration branch too: the javadocs of `SchemaConstants.DSE_LOCAL_STRATEGY_KEYSPACE_NAMES` and
    `Schema.isRefusedLocalStrategyKeyspace` no longer refer to the internode compatibility mode (the keyspaces are
    accepted "whatever the configuration of the node", and stay "until an operator drops them"); the comment of
    `Schema.setDistributedKeyspaces` states its ordering guarantee correctly (for a keyspace being added; while one is
    dropped, the filtered list may name it a moment longer).
* Gate as run, green (JDK 17): `DseLocalKeyspacesTest` (3), `StorageServiceDrainTest` (1),
  `PendingRangeCalculatorServiceTest` (2), `SchemaTest` (5), `StorageServiceServerTest` (20), in-JVM
  `ring.BootstrapTest` (7); also `StorageServiceGossipTest` (11), `SchemaKeyspaceTest` (11), `StatusTest` (2),
  `TokenAllocationTest` (9); checkstyle, checkstyle-test and `ant rat-check`. Reverting, one at a time, the
  `SchemaArgsParser` change, the default keyspace of the range-to-endpoint map and the effective-ownership change each
  fails the new test; the other swaps are checked by reading only. Three review rounds.
* On the integration branch: `031262ddbe` on `dse-to-cc5-split-fixes` (the new test, `getEffectiveOwnership`, the
  rewordings), built on the integration branch at `623eb5b853`, which fast-forwarded to it. Green there: P03's tests,
  `DseSchemaLoadTest` (4) among them. Rule 1.8: P03 leaves out no text of the integration branch, so no later patch
  restores anything for it.
* Restacked into the chain (decision 3dx, 2026-10-29; the owner: "move them into the chain", 7.2.10: (b)): PR #79's
  base is now `dse6/p12-gossip`, its head `2ada826a20`, the same P03 content (one commit), so that P13 and every patch
  above it hold P03 (P17's `DseSchemaLoadTest`). P03 can now merge only after P12. Its origin port,
  `datastax/cassandra#2738`, still has its earlier head and base `main-5.0`: the owner's skill restacks it (section 4).

### P04 — DSE 6 compatibility: import of DSE's node metadata files

* Purpose: in `DSE_6`, read DSE's `nodes/local` and `nodes/peers` (DSE address keys, empty peers map), keep them in
  place, the import marker, and the readers of the release and workloads that P09 and P17 use.
* Production: `nodes/CC4NodesFileReader.java`, `nodes/CC4UpgradeNodesPersistence.java`, new
  `nodes/DseNodeWorkloads.java`.
* Tests: `nodes/CC4NodesFileReaderDseTest` (without the two methods that call `DseDialectVersions.seed`, the
  `DsePeers.reset()` line of `tearDown` and the `DsePeers`/`DseDialectVersions` imports, which join P11),
  `nodes/CC4UpgradeNodesPersistenceTest`, `nodes/DeferredSyncPersistence` (helper).
* Depends on: P02. Parallel with P05–P08.
* Gate: the tests above.
* Cleanup: C7 (the marker names), C1.
* As opened (draft PR #80, label `dse6-split`, branch `dse6/p04-nodes-import` on `dse6/p02-flag`, one commit, decision
  3dr; pushed as `7b3f0f804b` on `ddc2303024`, then rewritten with P00 to P03 as `26c0f352e5` on `995026f296`, the same
  trees, with the author `Enrico Olivelli <enrico.olivelli@ibm.com>` (3ds; 3dr recorded it as a re-push with a trailing
  blank line gone from the commit messages, when the rewrite added one); then `bbb3661e1b` (the subject `HCD-608: …`)
  and `244879399b` (no trailing blank lines), the same tree, decision 3dt: the files as planned, `CC4NodesFileReader`
  (+293/−4), `CC4UpgradeNodesPersistence` (+513/−4), new `DseNodeWorkloads` (+58), new `CC4NodesFileReaderDseTest`
  (+1 187, 44 tests), `CC4UpgradeNodesPersistenceTest` (+45), new `DeferredSyncPersistence` (+88); 864 production and
  1 320 test lines. Beyond the plan:
  * `CC4NodesFileReaderDseTest` also leaves out the `DseCompat` and `EndpointMessagingVersions` imports, which join P11
    with the two methods that call `DseDialectVersions.seed` (`dse6ModeImportsTheMixedPhaseFilesOfTwoDataCenters`,
    `importedDsePeersAreSeededAtTheDialect`), the `DsePeers.reset()` line of `tearDown` and the `DsePeers` and
    `DseDialectVersions` imports; it has a new method, `dse6ModeImportsTheMixedPhaseFilesOfOneDataCenter` (the mixed
    DSE 6.8.65 files of one data center), and `readsPeersOfBothVersions` is split into `readsPeersOf6865` and
    `readsPeersOf6926`;
  * kept for later patches: `CC4NodesFileReader.createCC4ObjectMapper` and `holdsNoPeer` package-private (P22's
    `DseNodesFiles` reads the files with them), and `DseNodeWorkloads.CASSANDRA` (P17, P22);
  * review fixes (seven rounds), made on the integration branch too: the import is stale as soon as a `.old` backup of
    an interrupted DSE write exists, before `nodes/local` is read; a stale local import carries over to the peers
    import, which is no longer skipped after the local one was imported again; a marker with damaged content (invalid
    UTF-8 among others) reads as stale instead of failing the start; a directory (or other non-file) under the
    marker's name fails the marker write with a message asking to remove it; the marker also holds the CRC32 of
    `nodes/local` and `nodes/peers`, so a marker written by an earlier build reads as stale once and the node imports
    DSE's files again; a host name in a msgpack string is refused instead of resolved; a WARN when a stale marker
    cannot be removed once the new one is in place; the temporary marker file is removed when the write fails; an INFO
    line when the reload waits for the import's flush.
* Behaviour outside `DSE_6` (1.2): the reader changes apply in every mode: a DSE-written file is imported with all its
  addresses, and DSE 6.9's empty peers map is read as no peers instead of failing the start, with a new INFO line; a
  msgpack string address must be an IP literal; every load of a CC4 nodes directory lists it for import markers (a
  listing failure fails the start; with the flag dropped, a valid marker archives the directory to `nodes.migrated`, a
  stale one imports again, then archives; without a marker, nothing changes). A DSE node started without the mode
  therefore imports DSE's files and archives the directory to `nodes.migrated`, where a rollback to DSE does not find
  them (as a DSE 6.8 node, or a DSE 6.9 node with peers, already did before this patch). Asked whether to refuse such
  a start, the owner, on 2026-10-28: "Leave as is" (7.1.8). The runbook and its reference say what that start does,
  and that a rollback of such a node stops and is reported (section 4 step 5; the reference lists what it also needs,
  the move back of `nodes.migrated` among it).
* Gate as run, green (JDK 17): `CC4NodesFileReaderDseTest` (44), `CC4UpgradeNodesPersistenceTest` (5),
  `CC4NodesFileReaderTest` (13), `NodesPersistenceTest` (3), `NodesTest` (17), `StartupChecksTest` (15, the startup
  gate of the base, since the import runs during the start); checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `d5d5c0e7c3` on `dse-to-cc5-split-fixes` (C7's two names, C1, the review fixes, the
  reworded messages that `Dse6NonCoreTracesTest` and `Dse6SaiVersionPinTest` assert, the `Dse6RollbackArtefactsTest`
  javadoc and assertion), built on the integration branch at `b6839b6281` (the merge of 3dq's documents), which
  fast-forwarded to it. Green there: `CC4NodesFileReaderDseTest` (46), `CC4NodesFileReaderTest` (13),
  `CC4UpgradeNodesPersistenceTest` (5), `NodesPersistenceTest` (3), `NodesTest` (17), `DseNodesFilesTest` (6),
  `Dse6NonCoreTracesTest` (17), `Dse6SaiVersionPinTest` (19), `StartupChecksTest` (15), `DseFixturesTest` (23),
  `DsePreflightTest` (85), in-JVM `Dse6RollbackArtefactsTest` (1); checkstyle. It does not carry P02's word for
  `DseCompatRefusals` (section 6, open item).
* Texts restored by later patches (1.8): P17 restores, in the class javadoc of `DseNodeWorkloads`, "a node in
  `internode_compatibility_mode: DSE_6` only checks them (`Dse6NonCoreTraces`)" (P04 says that
  `CC4UpgradeNodesPersistence` reads them from the files DSE wrote), and in the two field comments of
  `CC4NodesFileReader` "the DSE 6 mode only checks them (readLocalWorkloads)" and "(readPeerWorkloads)" (P04: "…
  reads them on their own").

### P05 — DSE 6 compatibility: startup checks, upgrade marker and record of DSE peers

* Purpose: refuse `DSE_6` on artefacts DSE cannot read and write the upgrade marker; refuse `NONE` while the marker or
  a recorded DSE peer exists; persist the DSE peers seen; warn of an EC2 snitch with the standard names.
* Production: `service/StartupChecks.java` (`walkSSTableFiles` with the rewrite of `checkSSTablesFormat`,
  `staleSystemTableName`, `checkDse6Artefacts`, `checkDsePeersWithoutFlag`, `loadDsePeersRecord`,
  `checkDse6Ec2NamingScheme`, `getPreFlightChecks`, their entries in the default list); new
  `service/DseUpgradeMarker.java`, `service/DsePeersRecord.java`; `net/EndpointMessagingVersions.java` (all but
  `snapshot()`, which is P02's);
  `net/MessagingService.java` (`new EndpointMessagingVersions(!testOnly)`); `locator/Ec2Snitch.java`
  (`usesLegacyNaming`); `CassandraRelevantProperties` (`INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS`); compatstatus
  "DSE 6 peers on record" (`getDsePeersOnRecord` in the MBean, impl, `NodeProbe`, `CompatStatus`).
* Tests: `service/Dse6StartupChecksTest` (without `dse6RefusesADseVersionItMayNotGossip`,
  `noneDoesNotReadTheGossipedDseVersion`, `dse6StartsGossipingADseStateUnlessNone`, which join P12),
  `service/DsePeersRecordTest` (all but `gossipedDseVersionsReachTheRecordAtTheDialect`, its one method that uses
  `DsePeers`, which joins P12 with its helper `gossipNetVersion`; no method joins P11: the plan said "the other
  `DsePeers` methods P11", and there are none, decision 3dt), `locator/Ec2Snitches` (helper).
* Depends on: P02. Base P04 since 2026-10-29 (below).
* Gate: the tests above; `StartupChecksTest`, `EndpointMessagingVersions` users (`MessagingServiceTest`).
* Cleanup: C6 (the EC2 check's message).
* Restores what P02 left out for it: the "DSE 6 peers on record" line of `CompatStatus` and its words of the
  description and of the class javadoc; in `CompatStatusTest`, the method `printsTheRecordInDse6Mode` (P02's
  `printsTheDialectPeersAndTheRefusalsInDse6Mode` stays as it is) and the record's assertions of the methods that mix
  several patches (1.8), the last check of `attributesOfAnEarlierServerBuildAreUnknown` on `getDsePeersOnRecord`
  included.
* As opened (draft PR #81, label `dse6-split`, branch `dse6/p05-startup-checks` on `dse6/p02-flag`, one commit,
  decision 3dt; pushed as `ca39c518a0` on `995026f296`, rewritten with the subject `HCD-608: …` as `f199f07b5c` on
  `e55812f7b5`, then as `e24b7f7efd` on `3f8cc78756` without the trailing blank lines of its message, the same tree
  each time, section 4): the files as planned, 967 production and 1 249 test lines. Beyond the plan:
  * `EndpointMessagingVersions.assume` is left out: it joins P11 with its only caller, the dialect seed of the
    handshake (`DseDialectVersions.seed`); `MessagingService.isInstantiated` stays P15's, as planned;
  * code added in review (six rounds), on the integration branch too: `DsePeersRecord.parseEntry` (an entry is an IP
    address with port, never resolved), `DsePeersRecord.unparsedEntries` (the lines of the file that are not, which
    `getDsePeersOnRecord` reports and which also refuse a `NONE` start), `DsePeersRecord.persistOn` (the write takes
    its executor, so that the fallbacks can be tested); `StartupChecks.writeUpgradeMarker` with its interface
    `UpgradeMarkerWrite` (the post-action logs a WARN when the marker's content cannot be written, the file being
    there, and an ERROR when the file is absent); a failed load of the record can be retried, and the temporary file
    is removed with the record; the drain window documented in `DsePeersRecord` (the next item).
* Gaps found when P05 was cut, put to the owner (decision 3dt):
  * the drain window: the record is written on the non-periodic tasks executor, which a drain shuts down at its end,
    so a change recorded in the last moments before messaging stops may not reach the file (the peer enters the record
    again when it is next seen). A final synchronous write needs a hook in
    `StorageService.drain`. The owner, asked whether P05 should add it: "a later patch is okay" (7.1.15); it is an open
    item of P15;
  * the WARN of `plan/stages.md` stage 2, "no DSE peers found, the mode can be dropped" (a `DSE_6` start with no DSE
    peer known), is implemented in no patch and not on the integration branch. The owner: "P12 is fine" (7.1.14): new
    code of P12.
* Behaviour outside `DSE_6`: 1.2's row; the PR body lists it with the messages P05 adds.
* Gate as run, green (JDK 17): `Dse6StartupChecksTest` (33), `DsePeersRecordTest` (12), `CompatStatusTest` (8),
  `StartupChecksTest` (15), `MessagingServiceTest` (23); P02's gate (`InternodeCompatibilityModeTest` (21),
  `InternodeCompatibilityModeClientTest` (1), `InternodeCompatibilityModeToolTest` (1),
  `Dse6TrieVersionInitialisedEarlyTest` (1), `DatabaseDescriptorRefTest` (1), `MetadataCollectorDse6Test` (3),
  `DseTransactionLogsTest` (12), `DseCompatRefusalsTest` (3), `DseCompatTest` (7), `DatabaseDescriptorTest` (44),
  `LogTransactionTest` (49), `MetadataSerializerTest` (8), in-JVM `Dse6ModeSmokeTest` (2)); checkstyle,
  checkstyle-test and `ant rat-check`. Declined in review, the reasons in the PR body: the artefact refusal lists every
  file, as `checkSSTablesFormat` does; the record has no size bound (the node writes it, one line per DSE 6 peer); the
  nested hints and saved-caches skips of the walk have no test (`DatabaseDescriptor` has no setters for those
  directories; the tested nested commit log case uses the same skip set).
* On the integration branch: `fcbe601220` on `dse-to-cc5-split-fixes` (C1; C6 of the EC2 WARN; the reworded
  refusals; the review fixes of `DseUpgradeMarker`, `DsePeersRecord`, `StartupChecks` and `CompatStatus`; the new and
  stronger tests of `Dse6StartupChecksTest` and `DsePeersRecordTest`), built on the integration branch at
  `fa9a69efa5` (the fix of the owner's skill, section 4), which fast-forwarded to it. It also gives the class javadoc
  of `DseCompatRefusals` P02's "chosen by the callers" (7.2.2: (b)), which closes that open item of section 6. Tested
  there, as its message lists: `Dse6StartupChecksTest`, `DsePeersRecordTest`, `StartupChecksTest`, `CompatStatusTest`,
  `MessagingServiceTest`, `DseCompatRefusalsTest`, `Dse6UpgradeGuardsTest`, `DseDialectVersionsTest`, `Ec2SnitchTest`,
  `Dse6ReadGuardTest`, `Dse6SchemaExchangeTest`, `DseSchemaLoadTest`, in-JVM `Dse6ModeSmokeTest` and `Dse6GuardsTest`;
  checkstyle, checkstyle-test.
* Texts restored by later patches (1.8, decision 3dt):
  * P11: in the class javadoc of `DsePeersRecord`, how a peer enters the record by a handshake (an inbound handshake;
    an answer in the dialect to this node's 4.0-style first message, `DseDialectVersions.answeredInTheDialect`; an
    outbound handshake recording the version in its connection's copy of the map only; the dialect assumed for a peer
    stored with a DSE 6 release, `DseDialectVersions.seed` and `EndpointMessagingVersions.assume`, not a sighting);
    in the class javadoc of `DsePeersRecordTest`, "the dialect from a handshake";
  * P12: in the class javadoc of `DsePeersRecord`, the gossip `NET_VERSION` that the storage service stores as the
    dialect in `DSE_6`; in the class javadoc of `Dse6StartupChecksTest`, the clause on the gossiped DSE version; the
    comment of `DsePeersRecordTest.rawDseGossipValuesAreRecordedAsDsePeers` ("the gossip code stores the dialect in
    DSE_6 mode");
  * `CompatStatusTest.aDseNodeKnownFromGossipOnlyWithoutTheMode` is extended by P11, P12 and P16 in turn (1.8).
* Open item (decision 3ds, kept by 3dt): the javadoc of `checkDse6Artefacts` says that a run without the mode that
  wrote Paxos v2 state also wrote trie sstables newer than `bb`, which the `bb` pin outside the mode makes false, and
  its message says "Restore the node from its pre-upgrade snapshot", which holds no `nodes/` (the copy of the
  runbook's section 3b step 1 does). P05's PR is open: the fix is a follow-up commit on it, ported to
  `dse-to-cc5-split-fixes` (section 6). *Still open (decision 3du): PR #81 has one commit.*
* Restacked on P04 (decision 3du, 2026-10-29; decided while the patches were being prepared, not by the owner, who can
  overrule it): PR #81's base is now `dse6/p04-nodes-import`, its head `6e0f8fc39e`, the same P05 content (P04's and
  P05's files are disjoint), so that P09, which needs P04 and P05, has one base and the chain is P01 → P02 → P04 → P05
  → P09. The combination was not built when it was restacked; the worker of P09 builds it.

### P06 — DSE 6 compatibility: DSE grants in system_auth and DSE index classes

* Purpose: read DSE's rows of `system_auth.role_permissions` (unknown names skipped, `UPDATE`+`TRUNCATE` as `MODIFY`,
  lone `UPDATE`/`TRUNCATE` listed), refuse grants DSE cannot read in `DSE_6`; DSE index classes as no-op indexes in
  `DSE_6`, the DSE 6.8 SAI class alias.
* Production: `auth/CassandraAuthorizer.java` (all), `auth/Resources.java`, `index/NoopIndex.java`,
  `index/SecondaryIndexManager.java` and `schema/IndexMetadata.java` (without the search-index lines, which join P17),
  `cql3/statements/schema/CreateIndexStatement.java`; compatstatus "DSE UPDATE/TRUNCATE alone"
  (`getDseLoneWriteGrants`, `getDseLoneWriteGrantsSource`).
* Tests: `auth/CassandraAuthorizerDseNamesTest`, `auth/CassandraAuthorizerDseRowsTest`,
  `auth/CassandraAuthorizerDse6Test`, `index/Dse6IndexClassesTest` (without the search-index cases), `CompatStatusTest`
  lone-grant methods.
* Depends on: P02.
* Gate: the tests above; `CassandraAuthorizerTest`, `CustomIndexTest`.
* Cleanup: C6 (`dseOnlyIndexRefusal`).
* Restores what P02 left out for it: the "DSE UPDATE/TRUNCATE alone" lines of `CompatStatus` and their words of the
  description and of the class javadoc; in `CompatStatusTest`, the `requireAuthentication()` call, the lone-grant
  methods and the lone-grant assertions of the methods that mix several patches (1.8).
* To do in this patch (decision 3dp): `CompatStatusTest.printsDseLoneWriteGrants` asserts, on the integration branch,
  that the lone-grant line comes after the "DSE peers" line, which is P11's, a sibling branch: P06 cannot carry those
  two assertions and P11 cannot add them back. P06 drops them from the method on the integration branch too (on
  `dse-to-cc5-split-fixes`; `printsTheRefusalsByReason` already asserts that order), so the method is P06's alone.
  *Done (decision 3dt): `3a0f434853`.*
* As opened (draft PR #82, label `dse6-split`, branch `dse6/p06-auth-index` on `dse6/p02-flag`, one commit, decision
  3dt; pushed as `47c1dab625` on `e55812f7b5`, its subject already `HCD-608: …`, then as `2ab06cc0f8` on `3f8cc78756`,
  the same tree, section 4): the production files as planned, 819 production and 1 792 test lines. Beyond the plan:
  * `auth/ResourcesTest` (+17), not in the plan's list: the new method `unknownResourceTypesAreNullNotErrors`
    (`Resources.tryFromName`), moved there from `CassandraAuthorizerDseRowsTest`, on the integration branch too;
  * `Dse6IndexClassesTest` without `searchIndexIsRefusedInDse6ModeWhateverTheProperties` and its helper, which join
    P17 (the plan's "search cases");
  * `CassandraAuthorizer.loneDseWriteGrantsSource` without its branches by mode (in `DSE_6`, "startup check not run
    yet; only the rows read so far"; otherwise "the rows read since startup; no startup check with
    internode_compatibility_mode …"): P06 returns the last scan or "the rows read since startup", and P16, which adds
    the scans of `Dse6AccessControlCheck`, restores the branches (code that P16 extends, 1.8);
  * code added in review (five rounds, and a security check, clean), on the integration branch too: in `DSE_6`,
    `REVOKE MODIFY` on a data resource also removes a literal `MODIFY` (DSE 6.8.65's and 6.9.26's form of an explicit
    `GRANT MODIFY`, 7.2.5), which the `LOCAL_ONE` read may miss; the read of `GRANT` and `REVOKE` (`STATEMENT_READ`)
    leaves the list of lone `UPDATE`/`TRUNCATE` grants as it is and logs neither a lone name nor the pair; `NoopIndex`
    depends on every column a multi-part target names, and its messages say "on column c", "on target X" or "with no
    target"; any failure to parse a foreign resource name reads as no grant (fail closed). New tests:
    `rowsWrittenByDse6865` (the `role_permissions` rows DSE 6.8.65 wrote, from P01's fixtures),
    `scansRecordTheSourceAndACompleteOneForgetsWhatItDidNotFind`, `modifyWithOneDseNameReadsAsModify`,
    `grantAndRevokeDoNotReportTheLoneNameTheyRead` (`CassandraAuthorizerDseRowsTest`) and
    `ignorePropertyWithoutTheModeIsUnchanged` (`Dse6IndexClassesTest`). Answered in review, not changed: `revokeAllOn`
    does not union the reverse index with a scan of the permissions (in the full series schema changes are frozen in the
    mixed phase); non-canonical resource names (`data//ks`) are left as `main-5.0` parses them.
* Behaviour outside `DSE_6`: 1.2's two rows; the PR body lists it with the texts P06 adds.
* Gate as run, green (JDK 17): `CassandraAuthorizerDseNamesTest` (3), `CassandraAuthorizerDseRowsTest` (18),
  `CassandraAuthorizerDse6Test` (4), `Dse6IndexClassesTest` (6), `CompatStatusTest` (9), `ResourcesTest` (5);
  `CassandraAuthorizerTest` (1), `CassandraAuthorizerTruncatingTest` (2), `RolesTest` (5),
  `CassandraNetworkAuthorizerTest` (7), `AuditLoggerAuthTest` (14), `ClientStateTest` (1), `CreateIndexStatementTest`
  (3), `VerifyTest` (1), `CustomIndexTest` (33), `SecondaryIndexManagerTest` (23) (the CIDR authorizer tests and
  `AddIdentityStatementTest` skip by their own assumptions); checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `3a0f434853` on `dse-to-cc5-split-fixes` (C1, C2, C6 of `dseOnlyIndexRefusal`; the
  review fixes above; how DSE stores `MODIFY`, per release, in the comments; `RESTRICT` documented as not read; the
  tests above; the two assertions of `printsDseLoneWriteGrants` on P11's line dropped), built on the integration branch
  at `b4a137c694` (the merge of 3ds's documents). The integration branch had moved meanwhile (the owner's
  `63b6c1d63d`, section 6), so it was merged, not fast-forwarded: the merge commit `ff43ae87d1`. Tested there, as its
  message lists: `CassandraAuthorizerDseNamesTest`, `CassandraAuthorizerDseRowsTest`, `CassandraAuthorizerDse6Test`,
  `CassandraAuthorizerTest`, `ResourcesTest`, `AuthConfigDse6Test`, `Dse6IndexClassesTest`, `CustomIndexTest`,
  `SecondaryIndexManagerTest`, `CompatStatusTest`, `Dse6AccessControlCheckTest`, `DsePreflightTest`,
  `DseSchemaLoadTest`, `Dse6NonCoreTracesTest`; checkstyle, checkstyle-test.
* Texts restored by later patches (1.8, decision 3dt):
  * P14 (system keyspace definitions): the javadoc of `CassandraAuthorizer.maintainsResourceIndex`, its clause on the
    definition of `system_auth` DSE 6 wrote (`DseSystemKeyspaces`) and its paragraph on the index created at the first
    start with `NONE`; the class javadoc of `CassandraAuthorizerDse6Test`; *done (decision 3dx), on P06 restacked
    below P14, with the bullet on `resource_role_permissons_index` of the class javadoc of `DseSystemKeyspaces`;*
  * P15 (schema freeze): "(with `allow_ddl`)" in the javadoc of `CassandraAuthorizer.grant`; the comments on the
    freeze in `CassandraAuthorizerDse6Test` and `Dse6IndexClassesTest`; *done (decision 3dx);*
  * P16 (access-control check): the branches of `loneDseWriteGrantsSource` (above), the field comment and the javadocs
    of `CassandraAuthorizer` that name `Dse6AccessControlCheck`, the javadoc of `getDseLoneWriteGrantsSource` in the
    MBean, the comment of `CompatStatus` on the lone grants, the source strings and javadocs of
    `CassandraAuthorizerDseRowsTest`, and the source string of `CompatStatusTest`; *done (decision 3dx);*
  * P17 (non-core features): the clause of the `NoopIndex` javadoc on DSE Search indexes (`Dse6NonCoreTraces`); the
    search-index lines of `SecondaryIndexManager` and `IndexMetadata` (as planned); the end " (the DSE_6 startup checks
    refuse it)" of the `NONE` refusal of `dseOnlyIndexRefusal` (P17 reworded that ending instead, decision 3dx: "(a node
    in DSE_6 mode refuses a DSE Search index and loads any other as a no-op index)"); in `Dse6IndexClassesTest`,
    `searchIndexIsRefusedInDse6ModeWhateverTheProperties` and its helper;
  * P22 (preflight tool): "for the DSE 6 preflight inspection" in three javadocs of `CassandraAuthorizer` (P06: "for a
    caller that reads DSE's rows itself"); the class javadoc of `CassandraAuthorizerDseNamesTest`; *restored by P23
    instead, whose schema inspection alone calls those methods (decision 3dy).*
* What a DSE node's `REVOKE MODIFY` removes from a row that holds `UPDATE` and `TRUNCATE` (7.2.5, answered the same day,
  decision 3dt): nothing. What DSE 6.8.65 and 6.9.26 do, on one node each, identically: `GRANT MODIFY` stores a literal
  `MODIFY` (with a deprecation warning); `REVOKE MODIFY` removes only a literal `MODIFY` and leaves `UPDATE` and
  `TRUNCATE` in place (with the warning that the role "was not granted MODIFY"); `REVOKE UPDATE` and `REVOKE TRUNCATE`
  never touch `MODIFY`; the pair comes (on a table) from `GRANT ALL`, the creator's permissions, or a `GRANT UPDATE` and
  a `GRANT TRUNCATE` (both exist and store the name alone); `LIST` shows the names as stored; a lone `UPDATE` allows
  inserts and not truncation, a lone `TRUNCATE` truncation and not inserts. The owner, asked whether P06 should write a
  literal `MODIFY` in `DSE_6` or keep the pair: "Keep the pair" (7.1.16). So P06 keeps writing `UPDATE` + `TRUNCATE` for
  `GRANT MODIFY` in `DSE_6`; a `MODIFY` granted so can be revoked only on HCD 2.0, whose `REVOKE MODIFY` removes
  `MODIFY`, `UPDATE` and `TRUNCATE` (more than DSE's), or on DSE with `REVOKE UPDATE` and `REVOKE TRUNCATE` (DSE's
  `REVOKE MODIFY` leaves the pair, and the role keeps inserts and truncate).
* Open item (decision 3dt), *done (decision 3du), below*: a follow-up commit on P06's PR, and its port on
  `dse-to-cc5-split-fixes`, corrects the code texts the experiment contradicts: the comment of `DSE_UPDATE` and the
  javadoc of `CassandraAuthorizer.grant` (its "has not been observed" and the claim that DSE 6.8.65 stores `GRANT
  MODIFY` as the pair, which the comments added in review repeat), and PR #82's body (its "`MODIFY` stored as `UPDATE` +
  `TRUNCATE` (DSE 6.8.65's `GRANT MODIFY` …)", "DSE 6.9's form" of a literal `MODIFY`, and "has not been observed" among
  the answers of its review); also the comment of `CassandraAuthorizerDseRowsTest.rowsWrittenByDse6865`, "as DSE stored
  them: MODIFY as UPDATE + TRUNCATE, never alone and never literal", true of those fixture rows (the creator's
  permissions) but not in general.
* The follow-up commit (decision 3du): `dd4e0e3e85` on PR #82, "HCD-608: DSE 6 compatibility: DSE's GRANT MODIFY writes
  the name MODIFY, not UPDATE and TRUNCATE", four review rounds. Texts only, behaviour unchanged: the comments and
  javadoc of `CassandraAuthorizer` and `CompatStatus`, the test comments, and the javadoc of `grant`, which now states
  how a `MODIFY` granted in `DSE_6` is revoked (`REVOKE MODIFY` on a node of this software; on a DSE node `REVOKE
  UPDATE` and `REVOKE TRUNCATE`, and `REVOKE MODIFY` when the row also holds the name). In every mode two texts change,
  with the tests that assert them: the INFO line logged once when the pair is read as `MODIFY` ends "DataStax Enterprise
  writes the two for GRANT ALL and a creator's permissions, and this software for every grant of MODIFY (GRANT MODIFY,
  GRANT ALL, a creator's permissions) with internode_compatibility_mode DSE_6 (logged once)", and the warning of a
  `REVOKE MODIFY` that removes a lone name reads "Revoked <name> (a DataStax Enterprise permission), granted alone to
  role '<role>' on <resource>, which this software did not honour". The message of the first commit still carries the
  claim the experiment contradicts; the second commit's message corrects it, and both stay as they are (the PRs are
  squash-merged on `datastax/cassandra`). PR #82's body was corrected with it. On the integration branch: `13ff7f38fe`
  on `dse-to-cc5-split-fixes`, merged into it as `888ed3cdd3` (a merge commit, the integration branch having merged
  3dt's documents meanwhile), which also corrects the javadoc of `Dse6AccessControlCheck` and a comment of
  `Dse6AccessControlCheckTest`, and words the two warnings of `Dse6AccessControlCheck` on lone `UPDATE` or `TRUNCATE`
  grants (startup pass and periodic check) "…, DataStax Enterprise permissions: this software has MODIFY only, …" where
  they said "written by DataStax Enterprise" (this node writes the pair in the mode, and a DSE `REVOKE UPDATE` or
  `REVOKE TRUNCATE` leaves the other alone), with the test constant `DROPPED` that asserts them; those two warnings are
  P16's. Tested there: the P06 tests, `DsePreflightTest` and `Dse6AccessControlCheckTest`.
* The wording of a lone grant (decision 3du): the warning of a lone `UPDATE` keeps "so the role loses inserts, updates
  and deletes". The owner, on 2026-10-28, asked whether the warning and the documents should narrow it to what the DSE
  experiment tried (a lone `UPDATE` allowed inserts): "no need to change the docs to add that level of detail, INSERTs
  are not much different than UPDATE or DELETE" (7.1.18). The documents say "writes" for it (`SECURITY.md`).
* Restacked into the chain (decision 3dx, 2026-10-29; 7.2.10: (b)): PR #82's base is now `dse6/p03-dse-local-keyspaces`,
  its head `a5800076ca`, two commits (`63d9ae43cb`, the patch, and `a5800076ca`, the texts on how DSE stores `MODIFY`).
  The one conflict of the whole restack was in its first commit, against the `compatstatus` sections of P05, P09, P11
  and P12 (the MBean, its implementation, `NodeProbe`, `CompatStatus`, `CompatStatusTest`), resolved to the integration
  branch's order (DSE peers, record, SAI pin, lone grants, refusals). P14 and P15 now restore P06's texts on their own
  bases, and P16 and P17 hold P06's code; P06 merges only after P12. On the integration branch: `1cb0c68c4b` on
  `dse-to-cc5-split-fixes` reflows the javadoc of `CassandraAuthorizer.maintainsResourceIndex` as the restack left it
  (built on `0111d9ac94`, the integration branch fast-forwarded to it). Its origin port, `datastax/cassandra#2741`,
  still has its earlier head and base: the owner's skill restacks it.
* P14 needs P06 below it (decision 3dx, a data-safety finding of P14's review): DSE 6.9.26's `system_auth` has no
  `resource_role_permissons_index`, and P06 makes `CassandraAuthorizer` maintain that index only when the loaded
  `system_auth` has it. Without P06, a node in the mode fails a `GRANT` or a `REVOKE` after it has updated
  `role_permissions`, and a `DROP KEYSPACE`, `TABLE`, `FUNCTION` or `ROLE` leaves the grants on the dropped resource
  behind, which a resource created again with the same name gets back. The restack puts P06 below P14.

### P07 — DSE 6 compatibility: sstables of DSE materialized views

* Purpose: read DSE view sstables, whose header names a hidden column; the catalog of DSE's
  `system_schema.hidden_columns`; the startup check of each view; rewritten sstables drop the column.
* Production: new `db/view/DseViewHiddenColumns.java`, `db/view/DseViewHiddenColumnCatalog.java`;
  `db/SerializationHeader.java` (`dseViewLivenessColumn`, `withoutDseViewLivenessColumn`, the sstable deserialization
  with `DseViewHiddenColumns.resolve`); `db/rows/UnfilteredSerializer.java` (`deserializeDseViewRowBody`);
  `io/sstable/format/SSTableWriter.java`; `service/CassandraDaemon.java` (`checkViewsAtStartup`);
  `test/distributed/…/impl/Instance.java` (the same call).
* Tests: `db/view/DseViewHiddenColumnsTest`.
* Depends on: P02 (`isDse6SSTableOutput`, `DseCompatRefusals`).
* Gate: the test above; `SerializationHeaderTest`, `cql3/ViewTest`, `cql3/ViewComplexTest`.
* Cleanup: C8 (links to `DseViewWireFormat`).
* As opened (draft PR #83, label `dse6-split`, branch `dse6/p07-view-sstables` on `dse6/p02-flag`, two commits,
  opened on 2026-10-28, decision 3du): `37ead6fb6f` (the patch, seven review rounds) and `3265fd93e0` (a DSE-written
  view fixture, five review rounds). 984 production and 2 150 test lines, besides 354 fixture files and a section of
  131 lines in the fixtures' README. Beyond the plan:
  * tests: `db/view/DseViewHiddenColumnCatalogTest` (new; the catalog-only methods of `DseViewWireFormatTest`, P20's,
    moved there on the integration branch too, with DSE 6.8.65's sstable of `system_schema.hidden_columns` from P01's
    fixtures, corrupt and truncated sstables, an unlistable directory and another table id; on the integration branch
    `DseViewWireFormatTest` keeps `aCatalogThatCannotBeReadRefusesTheViewData`, the wire part), in-JVM
    `dsecompat/Dse6ViewStartupTest` (new: a node with a view started in `NONE`, then in `DSE_6` with DSE's table
    listing the view's column, with an empty table and without it), `db/view/DseViewUpdatesFixtureTest` (new, the
    second commit);
  * code added in review, on the integration branch too: a row of a DSE view sstable without the hidden cell gets
    `DseViewHiddenColumns.LIVENESS_WITHOUT_HIDDEN_CELL`, an expired liveness older than any write (before, no liveness,
    and such a row was shown when it had live cells), so the merged row is live exactly when one of its sources has a
    live hidden cell and compaction purges it otherwise; the catalog reads only DSE's table id
    (`2461e8b28f6a31a1ac7230b9cd9c6ca5`), other ids skipped with a WARN (with several directories it had merged
    readers of different table metadata, which failed an assertion); the load of the catalog also catches `FSError` and
    `AssertionError` (a truncated copy) and applies the disk failure policy after the failure is recorded; the DSE row
    path of `UnfilteredSerializer` is not taken for a static row.
* The DSE facts and the fixture (decision 3du). The first commit relied on four facts about DSE that P01's view
  fixture, with the hidden column alone, did not show; asked, the owner chose a new fixture from local runs of DSE:
  "Yes, local DSE fixture" (7.1.19). The second commit adds sstables written by DSE 6.8.65 and DSE 6.9.26
  (`test/data/dse-compat/sstables/dse-6.8.65-mv-updates/` and `dse-6.9.26-mv-updates/`, 177 files each: a view whose
  base table has other regular columns, written by every kind of base update, one flush each; the base table's
  sstables; a view of DSE's old format; DSE's `system_schema.hidden_columns`; what DSE answered, its `sstabledump` and
  `sstablemetadata`), read by the new `DseViewUpdatesFixtureTest` (6 tests). What they show:
  * (a) DSE writes the hidden cell in every update of a live view entry: holds (the only view rows without it carry a
    row deletion);
  * (b) DSE orders the hidden column among the other regular columns as this software does: holds (simple columns
    before complex ones, each by name; the javadoc's example corrected: `"-x"` sorts before `.v`);
  * (c) a DSE view sstable none of whose rows has a hidden cell does not name the column: false, in the safe direction.
    DSE's header names every regular column of the view, the hidden one included, whatever its rows hold, so every row
    DSE wrote without the hidden cell reads as dead unless another sstable has its live hidden cell; no code change, and
    the javadoc keeps the limit it described as a conditional statement;
  * (d) a view of DSE's old format has no row in `system_schema.hidden_columns`: holds, with a view created by a DSE
    node started with `-Dcassandra.mv.create_legacy_schema=true` (`version` 0 in `system_schema.views`, the new
    format 1). DSE refuses to create a view of the new format while a node of the cluster runs a release before DSE 6.7
    or is not a DSE node. Not checked: a view created on DSE 5.1 or 6.0 and kept through an upgrade.
  The fixtures are in P07, not in P01 with the other DSE fixtures (decision 3du, a deviation from P01's "the
  artefacts real DSE 6.8.65 and 6.9.26 nodes wrote"): P02 to P06 stack on P01, and adding them there would have
  restacked every opened patch. `DseViewUpdatesFixtureTest` fails by design, with a message, once the rows of the
  fixture with a long TTL expire, in May 2036; its purge path does not depend on the date (a user-defined compaction
  with `gcBefore`). The collection answer that said the opposite of (d) (A21, Q21.04: `hidden_columns` lists only views
  of the legacy format) has a dated correction note below it (decision 3du); the answer itself is left as written.
* Behaviour outside `DSE_6`: 1.2's row, extended (decision 3du); the PR body lists it with the texts P07 adds.
* Gate as run, green (JDK 17): `DseViewUpdatesFixtureTest` (6), `DseViewHiddenColumnsTest` (10),
  `DseViewHiddenColumnCatalogTest` (7), in-JVM `Dse6ViewStartupTest` (1); `SerializationHeaderTest` (5),
  `cql3.ViewTest` (22), `cql3.ViewComplexTest` (16), `UnfilteredSerializerTest` (4); with the first commit only,
  `ViewComplexLivenessTest` (12), `ViewComplexDeletionsTest` (20), `ViewComplexTombstoneTest` (8),
  `ViewComplexTTLTest` (20), `ViewComplexUpdatesTest` (32), `ViewTimesTest` (10), `ViewBuilderTaskTest` (1), in-JVM
  `Dse6ModeSmokeTest` (2) (the second commit changes no code they run); checkstyle, checkstyle-test and
  `ant rat-check` (the fixture files are covered by the existing exclusions under `test/data`).
* On the integration branch: `f0b3a45ce2` on `dse-to-cc5-split-fixes` (C1; the review fixes above; the new tests; the
  catalog-only methods moved out of `DseViewWireFormatTest`), built on the integration branch at `888ed3cdd3`, which
  fast-forwarded to it; then `4afe9872c5` (the fixture, its test and the javadoc facts, also in `DseViewWireFormat` and
  in the javadoc of the empty DSE table the in-JVM tests create, `DseDialectTestBase`; the texts the PR rewords keep
  the integration branch's wording, and the new test imports the DSE sstables with the mode off, the upgrade guards
  refusing an import in `DSE_6`), which it fast-forwarded to as well. Tested there as their messages list, with
  `DseViewWireFormatTest`, `DsePreflightTest` and the in-JVM `MixedModeMaterializedViewTest` among them.
* A third commit (decision 3dv): `33233102af`, "HCD-608: DSE 6 compatibility: the DSE view startup test runs with the
  SAI on-disk version of DSE 6.8", on PR #83 (7.2.8, (c)): the in-JVM `Dse6ViewStartupTest` sets
  `cassandra.sai.latest.version` (`SAI_CURRENT_VERSION`) to `aa`, an existing property of `main-5.0`, with the neutral
  comment "the SAI on-disk version is pinned to aa, the one DSE 6.8 writes, as on a node upgraded from DSE 6.8", so that
  the test keeps passing once P09's pin is in; test code only (+3/−1). On the integration branch: `e7cffb093c` on
  `dse-to-cc5-split-fixes`, built on the integration branch at `072ec925ee` (the merge of 3du's documents), which
  fast-forwarded to it: the integration branch's comment, which cited P09's startup check, now reads as P07's, so the
  two are identical and no patch restores a wording. Tested there: in-JVM `Dse6ViewStartupTest` (1), checkstyle-test.
  P07's origin port (below, section 4) carries it.
* The texts of P07 (rule 1.8; decided while the patch was prepared, not by the owner, who can overrule it): the texts
  that justified the startup check by the exchange of view data with DSE 6 nodes, which P07 does not do, describe what
  it does (reading DSE's view sstables and DSE's catalog), in the second commit; P20, which adds the exchange,
  restores them (below).
* Texts restored by later patches (1.8, decision 3du):
  * P20 (view data on the wire): the javadoc of `SerializationHeader` on the view data of DSE 6 peers; in
    `UnfilteredSerializer`, the comments of the DSE row path and its condition `else if (header.isForSSTable())`; the
    paragraph of the class javadoc of `DseViewHiddenColumns` on the view data exchanged with DSE nodes
    (`DseViewWireFormat`); in `DseViewHiddenColumnCatalog`, the class javadoc's paragraph on the startup check and the
    javadocs of `REFUSED_VIEW`, `Translation`, `checkViewsAtStartup`, `StartupProblem`, `startupProblems` and
    `translatedColumn`, its messages (the two startup refusals: "this software only reproduces the hidden column of a
    regular base column in the view primary key, and refuses the view's data rather than return wrong view rows", and
    "the data directories of this node do not hold the table DSE wrote, and this software cannot tell which hidden
    columns DSE keeps in the view's data") and its log lines; the comments at the `checkViewsAtStartup` calls of
    `CassandraDaemon` and of the in-JVM `Instance`; in the tests, the messages and log lines that
    `DseViewHiddenColumnCatalogTest`, `DseViewUpdatesFixtureTest` (the WARN of a view DSE lists no hidden column for)
    and `Dse6ViewStartupTest` assert, a comment and the javadoc of
    `DseViewHiddenColumnCatalogTest.startupRefusesTheViewsWhoseDataCannotBeRead`, and its name, which was
    `…CannotBeExchanged`; *done (decision 3dx), on P07 restacked below P20's base;*
  * P15 (schema freeze and upgrade guards): the clause of the catalog's javadoc on the schema freeze; in
    `DseViewHiddenColumnsTest`, `DseViewHiddenColumnCatalogTest` and `DseViewUpdatesFixtureTest`, the class comment that
    names the schema freeze (P07's names the property reserved for schema changes in the mode) and the switch of the
    mode to `NONE` around the sstable import of `importInto`, which the upgrade guards refuse in `DSE_6`; *done
    (decision 3dx), but for the part of the catalog's sentence that P20 also extends (the sibling rule of 1.8: whichever
    of P15 and P20 merges second restores it);*
  * P23 (preflight, schema inspection): the clause of the javadoc of `DseViewHiddenColumns.requiredHiddenColumn` (the
    form for a view and a base table given) on the preflight, which builds them from DSE's `system_schema` rows;
  * none for the SAI pin in a view test: `Dse6ViewStartupTest` sets the property in P07 itself, with the integration
    branch's comment made identical (the third commit; 7.2.8, decided by 3dv: (c)). 3du had planned the restore for
    P22, the first patch with both P07 and P09 below it.
* Open items (decision 3du): the table of the fixtures' README says, for `dse-6.8.65`, "the public release (no build
  hash recorded)", while P07's new section records that the DSE 6.8.65 node of the new fixture logs its version as
  `6.8.65-4a7b9eb`. The row describes the lab cluster's fixtures, published as they are (7.1.1), so both may hold;
  whether the row names that build is left to a follow-up of P07, on the integration branch too. An idea for later, not
  in any patch: the startup check could read the `version` column of DSE's `system_schema.views` (0 for the old format,
  1 for the new) to tell an old-format view from a catalog missing from the data directories, where the WARN now says
  either.
* Open item (decision 3dv): when the class setup of `DseViewHiddenColumnCatalogTest` fails before it sets `allowDdl`,
  its `@AfterClass` method `restoreDdlFreeze` calls `allowDdl.close()` on null and throws a `NullPointerException`, a
  second, misleading error after the real one. A null check there, in P07 and on the integration branch, the next time
  P07 is touched (a follow-up commit on PR #83 while it is open, with its port on `dse-to-cc5-split-fixes`). *Closed
  (decision 3dx): P20 adds the null check to the four view test classes, on the integration branch too (`1751a64229`);
  P07 is left as it is.*
* Restacked into the chain (decision 3dx, 2026-10-29; 7.2.10: (b)): PR #83's base is now `dse6/p06-auth-index`, its
  head `071c060034`, three commits (`64ae90683d`, the patch; `8d77a951ef`, the DSE-written view fixture; `071c060034`,
  the SAI property of `Dse6ViewStartupTest`), the same content, so that P13 and everything above it hold P07's catalog
  (P20's need) and P15 restores P07's texts on its own base. P07 merges only after P12. Its origin port,
  `datastax/cassandra#2742`, still has its earlier head and base: the owner's skill restacks it.

### P08 — DSE 6 compatibility: DSE's commit log segments and hints files at the first start

* Purpose: a replayed DSE segment is moved aside, not replayed again; DSE's hints files are converted at dispatch
  start; the WARN when a DSE 6 node does not acknowledge hints.
* Production: `db/commitlog/CommitLog.java`, `AbstractCommitLogSegmentManager.java`, `CommitLogSegmentManagerCDC.java`;
  new `hints/DseHintsConverter.java`; `hints/HintsCatalog.java`, `HintsDescriptor.java`, `HintsService.java`,
  `HintsDispatcher.java`.
* Tests: `db/commitlog/DseReplayedSegmentTest`, `dsecompat/DseCommitLogReplayTest`,
  `db/commitlog/CommitLogSegmentManagerCDCTest`, `hints/DseHintsConversionTest`, `DseHintsFileTest`,
  `DseHintsContentTest`. `hints/DseHintsAcknowledgementTest` joins P10 (it dispatches at version 11).
* Depends on: P02, P01. The two halves could be two PRs (commit log ≈ 100 lines).
* Gate: the tests above; `CommitLogTest`, `HintsCatalogTest`, `HintsServiceTest`.
* As opened (draft PR #84, label `dse6-split`, branch `dse6/p08-commitlog-hints` on `dse6/p02-flag`, one commit,
  `122f18c75a`, opened on 2026-10-28, decision 3du; restacked on P09 since, below): the files as planned, in one PR;
  1 148 production and 3 090 test lines. Production is above the plan's 860 because of code added in review to
  `DseHintsConverter`, on the integration branch too:
  * a hint that names a column unknown here is dropped and counted, with a WARN naming the columns (before, it failed
    the whole file at every start);
  * content that cannot be converted (a checksum mismatch, a record cut short, a descriptor that is not DSE's, a
    compressed or encrypted file, a hint that does not decode) has its own WARN, saying that the conversion fails the
    same way at every start, apart from the WARN of a write or delete error, which is retried at the next start;
  * a WARN for the hints of a host that is not in the ring; the WARNs of dropped hints are logged before the hand-over;
  * an empty DSE hints file is deleted; the companion files of DSE hints files that are gone are deleted at every
    run; a file gone before its conversion is counted as such;
  * so the summary line gains "…, {} gone before their conversion, …", and the summary and the line of each file
    "{} for an unknown column" (the lab reads both forms of the summary, the HCD 2.0 tarballs it runs writing the old
    one; section 6).
  The data safety was checked in review: a crash between the steps can deliver hints twice and does not lose them,
  given the best-effort sync of the directory. The WARN of `HintsDispatcher` for unacknowledged hints cannot fire
  until the handshake patch (P11) makes a pre-4.0 version reachable. `hints/DseHintsAcknowledgementTest` and its helper
  `hints/HintMessages` join P10, as planned.
* A DSE hints file cut short (decision 3du): converted whole or not at all, a cut last record included. A reviewer
  proposed converting up to the cut; the owner, on 2026-10-29: "Keep all-or-nothing" (7.1.20).
* Behaviour outside `DSE_6`: none (1.2's row, decision 3du).
* Gate as run, green (JDK 17): `DseHintsConversionTest` (61), `DseReplayedSegmentTest` (8), `DseCommitLogReplayTest`
  (16), `CommitLogSegmentManagerCDCTest` (12), `DseHintsFileTest` (8), `DseHintsContentTest` (3); `BatchCommitLogTest`
  (1440) and `GroupCommitLogTest` (1332) (the `CommitLogTest` subclasses), `CommitLogSegmentHandlerTest` (4),
  `CommitLogUpgradeTest` (4), `HintsCatalogTest` (5), `HintsServiceTest` (8), `HintsDescriptorTest` (11),
  `HintsDispatcherTest` (3); checkstyle, checkstyle-test and `ant rat-check`. Seven review rounds.
* On the integration branch: `164fb26700` on `dse-to-cc5-split-fixes` (C1, C2; the review changes above; the reworded
  javadocs and comments; the new test cases; the in-JVM `Dse6HintsConversionTest` follows the reworded INFO and
  summary lines), built on the integration branch at `4afe9872c5`, which fast-forwarded to it. Tested there as its
  message lists, with `DseHintsAcknowledgementTest` (8) and the in-JVM `Dse6HintsConversionTest` and
  `Dse6RollbackArtefactsTest`.
* Texts restored by later patches (1.8, decision 3du): P13 (in-JVM harness), the sentence of the class javadoc of
  `DseCommitLogReplayTest` saying that a real start is covered by the in-JVM `Dse6RollbackArtefactsTest` (P08: "is not
  exercised here: this test drives the replay directly"); P15 (schema freeze), the schema freeze in the javadoc of
  `DseCommitLogReplayTest.createFixtureSchema` (P08 names the property `allow_ddl` instead). The integration branch took
  P08's wording with `164fb26700`, so P13 and P15 restore those texts on both sides.
* The documents (decision 3du): the runbook and its reference quote the summary line and the WARNs of the conversion
  as P08 logs them, a correction approved by the upgrade owner on 2026-10-29 with a check added to the runbook's
  section 1 that DSE's `cassandra.yaml` does not set `hints_compression` (decision 3dv; 7.2.7, decided: 7.1.22). A
  compressed DSE hints file is refused by P08's converter as it was before its review (a descriptor with parameters is
  `UnconvertibleFileException`, "its descriptor has parameters … (compression or encryption), which the conversion does
  not support"): left in place, with the WARN that its content cannot be converted, at every start.
* Restacked on P09 (decision 3dv; on 2026-10-29, decided while the patches were being prepared, not by the owner, who
  can overrule it): PR #84's base is `dse6/p09-sai-pin`, its head `01722bd817`, the same P08 content (the diff of the
  commit is identical; the files of P08 and of P04, P05 and P09 are disjoint), so that P10, which continues the network
  chain above P05 and needs P08 for `DseHintsAcknowledgementTest`, has one base. Not rebuilt at the restack: P10's
  worker built the combination (`ant realclean jar build-test` on `01722bd817`, green) and ran `DseHintsConversionTest`
  (61), `DseCommitLogReplayTest` (16), `DseHintsFileTest` (8), `Dse6SaiVersionPinTest` (20) and `Dse6StartupChecksTest`
  (33) on it, green.

### P09 — DSE 6 compatibility: SAI on-disk version pinned to the DSE release

* Purpose: refuse `DSE_6` unless `cassandra.sai.latest.version` matches the DSE release on record (`aa` 6.8, `ca` 6.9).
* Production: new `service/Dse6SaiVersionPin.java`; `StartupChecks.checkDse6SaiVersionPin` and its list entry;
  `CassandraRelevantProperties` (`INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN`); `conf/jvm-server.options`;
  `conf/cassandra.yaml`, `conf/cassandra_latest.yaml` (the SAI sentence of the `internode_compatibility_mode` comment);
  compatstatus "SAI version pinned".
* Tests: `service/Dse6SaiVersionPinTest`, the SAI lines of `Dse6ModeSmokeTest` (the helper `assertSaiVersionPinned`,
  its call and the SAI property), `CompatStatusTest` SAI methods.
* Depends on: P04 (`CC4UpgradeNodesPersistence.localReleaseVersionInNodesDirectory`), P05 (`StartupChecks`), P02 (C5).
  Since P05's restack on P04 (decision 3du), P09's base P05 holds both; P09 is no longer a join on P04.
* Gate: the tests above; `StartupChecksTest`.
* Cleanup: C6, C8.
* Does not restore the SAI property of P07's `Dse6ViewStartupTest`, which is not on its branch: P07 sets it itself
  (P07's third commit; 7.2.8, decided by 3dv: (c)), so nothing is restored.
* As opened (draft PR #85, label `dse6-split`, branch `dse6/p09-sai-pin` on `dse6/p05-startup-checks`, one commit,
  `ac5c1a2c3f`, opened on 2026-10-29, decision 3du): the files as planned, 490 production and 639 test lines; three
  review rounds. Its base, P05 on P04, was built first (`ant realclean jar build-test`) and `StartupChecksTest` (15),
  `CC4NodesFileReaderDseTest` (44) and `Dse6StartupChecksTest` (33) ran green on it. Changed in review, on the
  integration branch too: the class javadoc of `Dse6SaiVersionPin` records that a rollback to DSE 6.9.26 with the pin at
  `ca`, like one to DSE 6.8.65 with the pin at `aa`, kept the index files the upgraded node wrote without rebuilding
  them (A34), where it said that the 6.9.26 rollback was still to be run; its example of a node with no DSE release
  stored is "a node that never ran DSE", where it said "the in-JVM tests whose old nodes are HCD 1.2"; the refusal no
  longer points at the runbook (C6); `CompatStatus.printDseSaiVersionPin` is private; the new test
  `saiVersionOfEachDseReleaseNamesTheIndexFilesItWrote` (the version pinned for each DSE release names the SAI files of
  its fixture sstables), the peer without an address exercised.
* Behaviour outside `DSE_6`: 1.2's new row (decision 3du).
* Gate as run, green (JDK 17): `Dse6SaiVersionPinTest` (20), `StartupChecksTest` (15), `Dse6StartupChecksTest` (33),
  `CompatStatusTest` (9), in-JVM `Dse6ModeSmokeTest` (2); checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `fe3d4a2b43` on `dse-to-cc5-split-fixes`, built on the integration branch at
  `164fb26700`, which fast-forwarded to it.
* P08 is stacked on P09 since 2026-10-29 (decision 3dv; P08's entry): PR #84 targets `dse6/p09-sai-pin`.
* Texts restored by later patches (1.8, decision 3du): P11 (handshake), the sentence on the pre-4.0 dialect after the
  SAI one in the `internode_compatibility_mode` comment of both yaml files, and the dialect clause of the WARN asserted
  by `Dse6ModeSmokeTest`; P15 (schema freeze), the clause of the class javadoc of `Dse6ModeSmokeTest` on the freeze. In
  the description and the class javadoc of `CompatStatus`, P09's words come before those of P06, P11, P16 and P17,
  which extend them (P06 being a sibling branch, the two meet at the merge, 1.8).
* Restores what P02 left out for it: in `Dse6ModeSmokeTest`, the SAI property of the `DSE_6` test with its comment, the
  call of `assertSaiVersionPinned(cluster, out)` and the helpers `assertSaiVersionPinned` and `saiVersionPinRefusal`;
  the SAI sentence of both yaml files (P02's "Texts restored by later patches"); the "SAI version pinned" line of
  `CompatStatus` and its words of the description and of the class javadoc; in `CompatStatusTest`, the method
  `printsTheSaiVersionPinInDse6Mode` and the SAI assertions of the methods that mix several patches (1.8).

### P10 — DSE 6 compatibility: pre-4.0 message codec, payload serializers and the read guard

* Purpose: the 3.0.14 message header and parameters, verbs mapped or refused, every payload serializer at version 11,
  and the reads DSE cannot serve refused at the coordinator.
* Production: `net/DseCompatRefusals.java` (the class javadoc, 1.8), `net/Message.java` (all), `net/ParamType.java`, new
  `net/LegacyFlag.java`, `net/Verb.java`, `net/RequestCallbacks.java`, `net/OutboundMessageCallbacks.java`,
  `net/InboundMessageHandler.java`, `net/MessagingService.java` (`refuseForPre40Peer`), `net/OutboundConnection.java`
  (pre-4.0 sizes, refusals; not the handshake hunks of P11 nor the `withLegacyPortIfNecessary` line of P18),
  `net/ForwardingInfo.java`, `locator/InetAddressAndPort.java` (all the code: the address-only pre-4.0 layout of
  `Serializer` (serialize, deserialize, `extract` of sizes 4 and 16, `serializedSize`), which the pre-4.0 message header
  and `ForwardingInfo` write, and `FwdFrmSerializer`; P11 extends a comment of it, decision 3dw), `db/Mutation.java`,
  `db/CounterMutation.java`, `db/MutationVerbHandler.java`, `db/ReadCommand.java` / `db/ReadResponse.java` /
  `db/filter/ColumnFilter.java` (the `isPre40Layout` hunks; the view hunks join P20; in `ReadResponse` the pre-4.0 hunk
  that calls `DseViewWireFormat.columnFilterFor` joins P20 too, and P10 keeps the base `command.columnFilter()` there,
  decision 3dv; in `ReadResponse` also the re-serialization of a local data response at a DSE 6 peer's pre-4.0 version,
  the follow-up of decision 3eh), `db/filter/DataLimits.java`, `db/filter/RowFilter.java` (`kindCode`),
  `db/SerializationHeader.java` (the follow-up: the overloads of `writeDeletionTime` and `deletionTimeSerializedSize`
  that take the version), `db/rows/UnfilteredSerializer.java` (`checkPre40DeletionTime*`; the follow-up:
  `checkPre40DeletionTime` public, the version passed), `db/rows/UnfilteredRowIteratorSerializer.java` (pre-4.0 header;
  the follow-up: the version passed), `exceptions/RequestFailureReason.java`,
  `service/reads/repair/BlockingPartitionRepair.java`, `service/pager/PagingState.java` (comment); new
  `service/DseReadGuard.java`, `service/StorageProxy.java` (the call `checkReadCommands(group.queries)` for
  single-partition reads and the call `checkReadCommand(command)` for range reads; decision 3dv, where this list said
  "the two `checkReadCommand` calls"), `service/reads/range/RangeCommandIterator.java`.
* Tests: `net/MessageTest`, `net/V11SerializationAuditTest` (without the gossip payloads of
  `requestsRoundTripAtVersion11`, which join P12), `net/Dse6RefusedVerbTest` (without
  `refusedWhenSerializedOnAConnectionAtVersion11`, which opens a connection at 11 and joins P11),
  `net/DseForwardFromCaptureTest`,
  `net/DseForwardToCaptureTest`, `net/ForwardingInfoTest`, `db/MutationVerbHandlerForwardingTest`,
  `db/filter/ColumnFilterTest` (pre-4.0 methods), `db/filter/DataLimitsTest`,
  `service/reads/repair/BlockingReadRepairTest`, `service/Dse6ReadGuardTest`,
  `service/reads/range/Dse6EndpointGroupingTest`, `hints/DseHintsAcknowledgementTest`, helper `hints/HintMessages`; the
  follow-up extends `net/V11SerializationAuditTest`, `db/SerializationHeaderTest` and `db/ReadResponseTest`.
* Depends on: P02 (`DseCompat`, `DseCompatRefusals`), P08 (`DseHintsAcknowledgementTest`), and a `main-5.0` that
  contains CNDB-19234 (`22e36b32aa`, `RowFilter.optimizerOptions`) for the new code below. Nothing from P04, P05 or P09:
  it stacks on them only to continue the network chain, which P11 continues in turn (P11's legacy framing calls the
  pre-4.0 `Message.Serializer.inferMessageSize(…, version)`, and P11's tests send messages at version 11). Since P08's
  restack on P09 (decision 3dv) its base is P08, which holds P02, P04, P05 and P09 below it, and P10 has no join.
* Gate: the tests above; `MessageTest`, `ReadCommandTest`, `ReadResponseTest`, `RowFilterTest`,
  `RangeCommandIteratorTest`, in-JVM `MessageForwardingTest`; for the follow-up (decision 3eh) also
  `UnfilteredSerializerTest`, `PartitionUpdateTest`, `RowsTest`.
* Restores what P02 left out for it: in the class javadoc of `net/DseCompatRefusals` (so P10 also touches that file),
  the message features refused to a DSE 6 peer (P02's "Texts restored by later patches").
* New code (decision 3dm, 7.1.4; its form, option (a) of 7.2.1, confirmed by the owner, decision 3do): in `DSE_6`,
  `DseReadGuard.unsupportedReadFeature` names `an SAI optimizer option` for a read whose `RowFilter` carries
  `OptimizerOptions` other than `NONE` (CNDB-19234), checked after the index hint; the coordinator refuses it as it
  refuses an index hint, with the DSE-specific message `DSE 6 compatibility mode: an SAI optimizer option is not
  available while the upgrade from DSE 6 is in progress; run the query once internode_compatibility_mode is NONE on
  every node`, and counts it in `compatstatus` as `read with an SAI optimizer option` (the message and the count are
  built from the same noun phrase). The code exists already on the integration branch (`70e73478bd`, from the fourth
  sync with `main-5.0`); P10 carries it. CNDB-19234's own check runs earlier: `SelectStatement.execute` → `getQuery` →
  `validateSelectOptions` → `OptimizerOptions.validate` throws "SAI optimizer options are not supported in clusters
  below DS 20." (uncounted) when the node has a connection pool below `VERSION_DS_20`, established or not, to a node of
  the keyspace's ring, before `StorageProxy` reaches the guard; and the serializer throws below `VERSION_DS_20`. So the
  guard acts for a DSE 6 peer the node has no pool to yet, and for every such read once no DSE 6 peer is left while the
  mode is still `DSE_6`. Its tests: in `Dse6ReadGuardTest`, `classifiesReadFeatures` (extended),
  `refusesOptimizerOptionsAtTheCoordinator` (served with `NONE`, refused and counted once in `DSE_6`, an empty clause
  served) and `optimizerOptionsCheckRefusesFirstWithAPoolToADsePeer` (CNDB-19234's generic refusal first, nothing
  counted); `V11SerializationAuditTest.optimizerOptionsAreNotSentAtVersion11`; the in-JVM method of
  `Dse6DialectSmokeTest` is P13's.
* As opened (draft PR #86, `HCD-608: [P10] DSE 6 compatibility: pre-4.0 message codec, payload serializers and the
  read guard`, label `dse6-split`, branch `dse6/p10-codec` on `dse6/p08-commitlog-hints`, one commit, `4cc064840c`,
  opened on 2026-10-29, decision 3dv; three review rounds; two commits since the follow-up `b8e6d955d4` of decision 3eh,
  below): 28 production files, +1 460/−106, and 14 test files, +4 648/−50, the files as planned. It uses P02 and P08
  only. Its base was built first (`ant realclean jar build-test` on `01722bd817`) and five classes of P08, P09 and P05
  ran green on it (P08's entry). Left out, for later patches:
  * P20: the pre-4.0 hunk of `ReadResponse` that builds its iterator with `DseViewWireFormat.columnFilterFor` (P10 keeps
    the base `command.columnFilter()` there), and the `dseViewHiddenColumns` argument with which `ColumnFilter`'s
    serializer deserializes the columns a DSE 6 coordinator names (the hidden column of a view among them);
  * P11: `Dse6RefusedVerbTest.refusedWhenSerializedOnAConnectionAtVersion11`, which opens a connection at version 11
    and is the test of `OutboundConnection.onRefusedForPre40Peer` (the refusal of a request queued before the peer's
    version was known, when it is serialized): without the handshake no connection reaches version 11, so that path
    has no test in P10;
  * P12: the gossip verbs of `V11SerializationAuditTest.requestsRoundTripAtVersion11`, as planned.
* Code changed in review, on the integration branch too: `DataLimits` keeps its base ordinals and errors outside the
  pre-4.0 layout (`VERSION_30` and 4.0 on), the explicit errors only in the dialect; the inference of a pre-4.0
  message's size uses long arithmetic, refuses a negative count or length or an address of neither 4 nor 16 bytes with
  `Invalid pre-4.0 message: <what> <value>` (an `InvalidPre40MessageException`; the connection is closed), fails
  lengths past the maximum message size as an oversized message before the end is buffered, and reads the address
  length unsigned; the unused three-argument `inferMessageSize` removed; `OutboundConnection` inspects the throwable
  (`JVMStabilityInspector`) before it falls back to the canonical size; `Message` copies the cached pre-4.0 sizes
  without the mode check; `LegacyFlag.serializer` final; `DseReadGuard.checkReadCommands` returns before iterating
  when the mode is off; a nested group of conditions without `OR` is refused as "a nested group of conditions in the
  WHERE clause", where it was named "a disjunction (OR)". Three new tests,
  `MessageTest.pre40LengthsNoMessageHasAreRefused`, `Dse6RefusedVerbTest.notRefusedWithTheModeOff` and
  `ColumnFilterTest.pre40LayoutsAreUnchangedWithTheModeOff` (versions 10 and 11 with the mode off), and two extended,
  `V11SerializationAuditTest.pre40LayoutsAreNotUsedWithTheModeOff` (the address serializer with the mode off) and
  `DataLimitsTest.unknownKindOrdinalIsRefused` (the base errors with the mode off).
* New texts (the PR body lists them): the refusal of an SAI optimizer option (above); "a nested group of conditions in
  the WHERE clause"; `Invalid pre-4.0 message: <what> <value>`.
* Behaviour outside `DSE_6`: 1.2's row (decision 3dv): none on the wire or in behaviour; the PR body lists the
  differences on paths that cannot be reached without the mode. The follow-up (decision 3eh) adds one reference per
  local data response, null without the mode; the bytes from `VERSION_40` on and in `nb`, `oa` and `bti` sstables are
  unchanged.
* Gate as run, green (JDK 17): `MessageTest` (14), `V11SerializationAuditTest` (18), `Dse6RefusedVerbTest` (2),
  `DseForwardFromCaptureTest` (7), `DseForwardToCaptureTest` (14), `ForwardingInfoTest` (2),
  `MutationVerbHandlerForwardingTest` (9), `ColumnFilterTest` (23), `DataLimitsTest` (4), `BlockingReadRepairTest`
  (13), `Dse6ReadGuardTest` (9), `Dse6EndpointGroupingTest` (1), `DseHintsAcknowledgementTest` (8), `ReadCommandTest`
  (24), `ReadResponseTest` (8), `RowFilterTest` (2), `RangeCommandIteratorTest` (3), in-JVM `MessageForwardingTest`
  (1); `NONE` invariance: `MessagingServiceTest` (23), `ConnectionTest` (11) and `ProxyHandlerConnectionsTest` (5);
  checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `5cb1a69636` on `dse-to-cc5-split-fixes` (the cleanups: plan and collection ids, lab
  wording and document paths dropped from the comments, the capture tests naming their records by the node that saw
  them, the texts no longer tying the oldest pre-4.0 version to the handshake; and the review fixes above), built on
  the integration branch at `e7cffb093c`, which fast-forwarded to it. Tested there as its message lists: P10's gate,
  `FramingTest` and `DseHandshakeTest` (the framing that infers pre-4.0 sizes), in-JVM `Dse6DialectSmokeTest`;
  checkstyle, checkstyle-test.
* Follow-up (decision 3eh, 2026-11-04): `b8e6d955d4`, "HCD-608: DSE 6 compatibility: a LIVE complex deletion sent to a
  DSE 6 peer is read as LIVE", on `4cc064840c`. The bug: `SerializationHeader.writeDeletionTime` (the fork's CNDB-17045,
  on `main-5.0`) writes a zero local-deletion-time delta for a LIVE `DeletionTime`, while DSE 6 (32-bit, the Apache 3.x
  reader) reads a deletion as live only at `Integer.MAX_VALUE`; `UnfilteredSerializer` writes a LIVE complex deletion
  for every complex column of a row with any complex deletion, so DSE 6 replicas and coordinators stored or saw non-live
  complex deletions (digest mismatches, spurious tombstones; no data lost), in the mutations (and everything
  re-serialized at the peer's version: read repair, batches, counters, Paxos v1 commits, hints) and in the read
  responses (the replica built the response data at the current version). The fix: new overloads
  `SerializationHeader.writeDeletionTime(dt, out, version)` and `deletionTimeSerializedSize(dt, version)`: for a
  messaging header (not an sstable one) at a pre-4.0 version in `DSE_6`, LIVE is written as the delta from the header's
  minimum local deletion time to `Integer.MAX_VALUE`, and sized to match; `UnfilteredSerializer.checkPre40DeletionTime`
  public, refusing a header minimum past 2038; `UnfilteredSerializer` and `UnfilteredRowIteratorSerializer` pass the
  version; in `DSE_6` a local data response of `ReadResponse` re-serializes its data at the pre-4.0 peer's version
  (cached; one more deserialization, serialization and copy per response to a DSE 6 peer), its re-read with the base
  `command.columnFilter()` (P20's `DseViewWireFormat.responseColumnFilter` takes its place when P20 is restacked on the
  follow-up, as on the integration branch). Outside `DSE_6`, from `VERSION_40` on and in `nb`, `oa` and `bti` sstables
  the bytes are unchanged; the one in-memory cost without the mode is one more reference per local data response, null
  (1.2's row). Tests: `V11SerializationAuditTest` (new `liveComplexDeletionIsLiveForA32BitReader`;
  `extendedDeletionTimesAreNeverSentAtVersion11` extended), `SerializationHeaderTest`, `ReadResponseTest`. Three review
  rounds. Gate as run, green (JDK 17): `UnfilteredSerializerTest` (4), `SerializationHeaderTest` (6),
  `V11SerializationAuditTest` (19), `MessageTest` (14), `ReadResponseTest` (9), `PartitionUpdateTest` (3), `RowsTest`
  (16), `ReadCommandTest` (24), `BlockingReadRepairTest` (13). On the integration branch: `08175bae45` on
  `dse-to-cc5-split-fixes` ("DSE 6 compatibility, split P10: …"), built on the integration branch at `b035278ef9`, which
  fast-forwarded to it; the re-read there uses `DseViewWireFormat.responseColumnFilter`, `DseViewWireFormatTest` is
  extended, and the lines are `ReadResponse` +106/−7, `SerializationHeader` +62/−0, `UnfilteredRowIteratorSerializer`
  +2/−2, `UnfilteredSerializer` +33/−20; tests `ReadResponseTest` +72/−0, `SerializationHeaderTest` +115/−0,
  `DseViewWireFormatTest` +89/−1, `V11SerializationAuditTest` +274/−1; the gate above and `DseViewWireFormatTest` (17),
  green; four review rounds. P11 to P26 are not restacked on the follow-up yet, and origin's `datastax/cassandra#2745`
  is still at `4cc064840c`. Known gaps (decision 3eh): trie `bb` sstables written in `DSE_6` keep the zero delta, so
  after a rollback DSE 6 reads non-live complex deletions there (digest mismatches, no data lost); the DSE side of the
  tests is a model of the 32-bit reader, not a DSE capture (a lab check is worth adding); A20 Q20.06's statement that a
  LIVE `DeletionTime` is "never written on wire" is wrong for complex deletions. The first two are open item 7.2.26.
* Texts restored by later patches (1.8, decision 3dv):
  * P11 (handshake): in the class javadoc of `Dse6RefusedVerbTest`, the sentence on a message refused when it is
    serialized, with `refusedWhenSerializedOnAConnectionAtVersion11` and its fixtures; in the comment of the pre-4.0
    layout of `InetAddressAndPort.Serializer.serialize`, "handshake and";
  * P12 (gossip): in `V11SerializationAuditTest`, "but the gossip verbs" of the class javadoc, the removal of the skip
    of the gossip verbs in `requestsRoundTripAtVersion11`, their payloads, the imports and the helper `endpointState`;
  * P13 (in-JVM harness): in `BlockingReadRepairTest`, "and against HCD 1.2 by the mixed-mode in-JVM tests
    (MixedModeSpeculativeReadRepairTest for this write)";
  * P15 (guards, schema freeze): in `V11SerializationAuditTest`, the comment on the schema freeze above `allowDdl`; the
    sentences of the class javadoc of `DseCompatRefusals` on the operational guards and the periodic status line,
    already listed under P02.

### P11 — DSE 6 compatibility: pre-4.0 handshake and legacy framing with DSE 6 peers

* Purpose: per-peer negotiation: DSE-flagged and plain first messages answered at 11, the third message, the retry on a
  DSE reply, unframed and legacy-LZ4 framing, identification of DSE peers, the dialect versions seeded from saved peers.
* Production: `net/HandshakeProtocol.java`, `net/InboundConnectionInitiator.java`,
  `net/OutboundConnectionInitiator.java` (all hunks); new `FrameDecoderLegacy`, `FrameDecoderLegacyLZ4`,
  `FrameEncoderLegacy`, `FrameEncoderLegacyLZ4`, `LegacyLZ4Constants`, `DsePeers`, `DseDialectVersions` (all in `net/`);
  `net/OutboundConnections.java`, `net/FrameDecoder.java`; `net/OutboundConnection.java` (the `initiateMessaging(…,
  messagingVersion, …)` hunk, `connectionVersion`, `supersededDialect`, `answeredInTheDialect`);
  `net/MessagingService.java` (`seedDseDialectPeers`); `net/EndpointMessagingVersions.java` (`assume`, which P05
  leaves out, decision 3dt); compatstatus "DSE peers" (`getDsePeers`); the texts of the
  dialect (P02's "Texts restored by later patches"): `conf/cassandra.yaml`, `conf/cassandra_latest.yaml`,
  `config/Config.java`, `config/DatabaseDescriptor.java` (the WARN of the mode and two javadocs),
  `config/InternodeCompatibilityMode.java`, `net/DseCompat.java`. The third handshake message uses the address-only
  layout of `InetAddressAndPort.Serializer`, which P10 adds.
* Tests: `net/DseHandshakeTest`, `net/FramingTest`, `net/LegacyLZ4FramingTest`, `net/DseLegacyLZ4ConnectionTest`,
  `Dse6RefusedVerbTest.refusedWhenSerializedOnAConnectionAtVersion11` (also the test of P10's
  `OutboundConnection.onRefusedForPre40Peer`, which needs a connection at version 11; decision 3dv),
  `net/DseDialectVersionsTest`, the two `DseDialectVersions.seed` methods of `CC4NodesFileReaderDseTest`
  (`dse6ModeImportsTheMixedPhaseFilesOfTwoDataCenters`, `importedDsePeersAreSeededAtTheDialect`, with the
  `DsePeers.reset()` line of its `tearDown` and its `DseCompat`, `DseDialectVersions`, `DsePeers` and
  `EndpointMessagingVersions` imports, which P04 leaves out), `CompatStatusTest` DSE-peer methods, the assertion of
  the mode's WARN in `Dse6ModeSmokeTest`. No method of `DsePeersRecordTest` joins P11 (decision 3dt: its one `DsePeers`
  method is P12's).
* Depends on: P10 (`FrameDecoderLegacy` calls the pre-4.0 `inferMessageSize`; `FramingTest`, `LegacyLZ4FramingTest`
  and `DseHandshakeTest` serialize messages at 11), P05 (`DseDialectVersionsTest` uses `DsePeersRecord`), P04 (test
  methods only). `DseDialectVersions` depends on `DsePeers`.
* Gate: the tests above; `HandshakeTest`, `ConnectionTest`, `ProxyHandlerConnectionsTest`, `MessagingServiceTest`.
* Cleanup: C8 (link to `DseTlsPorts`).
* Restores what P02 left out for it: the "DSE peers" lines of `CompatStatus` and their words of the description and of
  the class javadoc; in `CompatStatusTest`, the DSE-peer methods (`listsTheDsePeersSeenInGossip`,
  `dsePeersOfAServerWithoutTheAttributeAreUnknown`) and the DSE-peer assertions of the methods that mix several patches
  (1.8); the texts of the dialect in both yaml files, `Config`, `DatabaseDescriptor`, `InternodeCompatibilityMode` and
  `DseCompat`, with the WARN's assertion in `Dse6ModeSmokeTest` (P02's "Texts restored by later patches").
* Restores what P05 left out for it (1.8, decision 3dt): in the class javadoc of `DsePeersRecord`, how a peer enters
  the record by a handshake (an inbound handshake, an answer in the dialect to the 4.0-style first message, the copy of
  the map of an outbound connection, the dialect assumed by `DseDialectVersions.seed` and
  `EndpointMessagingVersions.assume`); in the class javadoc of `DsePeersRecordTest`, "the dialect from a handshake";
  its own part of `CompatStatusTest.aDseNodeKnownFromGossipOnlyWithoutTheMode` (1.8).
* Restores what P09 left out for it (1.8, decision 3du): the sentence on the pre-4.0 dialect after the SAI sentence of
  the `internode_compatibility_mode` comment in both yaml files; the dialect clause of the WARN asserted by
  `Dse6ModeSmokeTest`.
* Restores what P10 left out for it (1.8, decision 3dv): the sentence of the class javadoc of `Dse6RefusedVerbTest` on a
  message refused when it is serialized, with `refusedWhenSerializedOnAConnectionAtVersion11` and its fixtures;
  "handshake and" in the comment of the pre-4.0 layout of `InetAddressAndPort.Serializer.serialize`. So P11 also touches
  `locator/InetAddressAndPort.java` (a comment).
* As opened (draft PR #88, `HCD-608: [P11] DSE 6 compatibility: pre-4.0 handshake and legacy framing with DSE 6 peers`,
  label `dse6-split`, branch `dse6/p11-handshake` on `dse6/p10-codec`, one commit, `874b36252f`, opened on 2026-10-29,
  decision 3dw; five review rounds): 37 files, +6 309/−90, of which 27 production and configuration files
  (+2 072/−62) and 10 test files (+4 237/−28). Beyond the plan:
  * `DsePeers` holds only the identification of DSE nodes by a handshake: its gossip methods and the presumption that
    a seeded peer is a DSE node join P12, with the presumption of `DseDialectVersions` and its lock shared with
    `StorageService.updateNetVersion`; `DseDialectVersions.isPre40` and `versionRaised` are package-private (P12 makes
    them public, as on the integration branch);
  * test methods that join P12: `DseDialectVersionsTest.aRestartRecordsTheNewNetVersionNotTheOldOne`, the gossip half
    of `upgradedPeerTakenForADseNodeIsReconnectedAtTheCurrentVersion` and the presumption assertions;
    `DseHandshakeTest.dseNodeReconnectingAt11IsIdentifiedByGossip`, which P11 replaces with
    `dseNodeReconnectingAt11IsNotIdentifiedByTheHandshakes`; the `DsePeers.reset()` line of the `tearDown` of
    `CC4NodesFileReaderDseTest` and its `DsePeers` import (planned for P11 above);
  * `DseHandshakeTest.legacySslPortOnlyForPre40PeersInDse6Mode` joins P18, with `withLegacyPortIfNecessary`;
  * the `compatstatus` entries of the DSE peers say "identified as DSE (…)" or "not identified as DSE by a handshake";
    P12 restores "gossip ordinals: …";
  * the fallbacks to the old codec are gone from `LegacyLZ4FramingTest` and `DseLegacyLZ4ConnectionTest`, on the
    integration branch too; a new accessor, `MessagingService.inboundSockets()` (`@VisibleForTesting`);
  * `locator/InetAddressAndPort.java` gets a comment (P10's restore above), so P10's file list no longer gives it all
    to P10;
  * C8 does not apply: `DseDialectVersions` no longer links to `DseTlsPorts` (C5 moved the release helpers to
    `DseCompat`);
  * review changes, on the integration branch too: the third handshake message accepts only a 4- or 16-byte address
    (otherwise a WARN, and the connection is closed); the peer must echo this node's pre-4.0 first message exactly
    (which refused DSE 6.8.65: the follow-up below); an LZ4 block that decompresses short is refused; a connection
    completed in the dialect after the peer's version rose is made again at once only the first time, then with the
    delays of a failed attempt.
* Follow-up commit (2026-10-30, `52cc593e3e`, the subject of the PR's commit; three review rounds): the exact echo
  refused DSE 6.8.65, found by a local run against a DSE 6.8.65 node. DSE 6.8.65 answers the pre-4.0 first message at
  11 with its own version, 1024 (DSE 6.9.26 echoes 11), so a node in `DSE_6` mode refused every DSE 6.8.65 peer
  (`Incompatible peer: /<ip>:7000, messaging version: 1024` once a second, then `Unable to gossip with any peers` in
  the shadow round); before `c6debdf154` the answer was compared after mapping a DSE version to the dialect, and the
  lab and L04 (build `125c9a2d960`) ran with DSE 6.8.65 that way. The peer must now echo the requested version or, at
  11, answer with a well-formed DSE version (`DseCompat.isDseHandshakeVersion`, `relative << 8`, relative 1 to 255);
  any other answer stays final and is reported raw. That answer identifies a DSE node (`DsePeers.fromPre40Reply`,
  evidence `pre-4.0 handshake reply with the DSE messaging version <n>`); the 4.0-style answer identifies one only when
  it is a well-formed DSE version, its evidence text unchanged. The review's reason for the exact echo ("a DSE version
  is not an echo") was the reading of DSE 6.9's source (A19 Q19.01), refuted for DSE 6.8.65 (A19 Q19.01's erratum); no
  other tightening of `c6debdf154` depends on a difference between DSE 6.8 and 6.9 (the third message's address, the
  short LZ4 block, the write of the third message, the superseded dialect, `onlyDseSendsIt`), but none has run against
  DSE 6.8.65 since. Tests: `DseHandshakeTest` (`dseVersionAnsweringOurPre40MessageIsAccepted`,
  `knownDsePeerIsFirstSentThePre40MessageNeverTheProbe` with DSE 6.8.65's own answer, the boundaries of the refusals),
  `DseCompatTest.dseHandshakeVersionsAreTheRelativeVersionsShiftedBy8`. Gate, green (JDK 17): `DseHandshakeTest` (43),
  `DseCompatTest` (8), `HandshakeTest` (12), `MessagingServiceTest` (23), `DseDialectVersionsTest` (14),
  `CompatStatusTest` (12), `ConnectionTest` (11, alone), in-JVM `Dse6ModeSmokeTest` (2); checkstyle, checkstyle-test.
  P12 carries the texts on the presumption this answer ends, and the presumption assertions of
  `knownDsePeerIsFirstSentThePre40MessageNeverTheProbe`. On the integration branch: `3feefa9dcc` on
  `dse-to-cc5-split-fixes`, built on `237375626a`.
* Behaviour outside `DSE_6`: 1.2's row (decision 3dw); the PR body lists it.
* Gate as run, green (JDK 17): `DseHandshakeTest` (42), `FramingTest` (6), `LegacyLZ4FramingTest` (13),
  `DseLegacyLZ4ConnectionTest` (2), `Dse6RefusedVerbTest` (3), `DseDialectVersionsTest` (14),
  `CC4NodesFileReaderDseTest` (46), `CompatStatusTest` (12), `DsePeersRecordTest` (12), `V11SerializationAuditTest`
  (18), `MessagingServiceTest` (23), `HandshakeTest` (12), in-JVM `Dse6ModeSmokeTest` (2); `ConnectionTest` (11) and
  `ProxyHandlerConnectionsTest` (5), each run alone with a 30-minute timeout, since they take longer than the default
  480 s; checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `c6debdf154` on `dse-to-cc5-split-fixes` (the cleanups and the review fixes), built on the
  integration branch at `629b55a21a`, which fast-forwarded to it.
* Texts restored by later patches (1.8, decision 3dw):
  * P12 (gossip): the gossip parts of the class javadoc of `DsePeers`, its methods P11 leaves out and the suffix of its
    identification log line; the presumption parts of `DseDialectVersions`, its lock with
    `StorageService.updateNetVersion` and the visibility of `isPre40` and `versionRaised`; "for the ordinals of gossip"
    in `InboundConnectionInitiator.confirmPre40` and in `OutboundConnectionInitiator`; "a plain first message at the
    NET_VERSION we gossip" in the javadoc of `isAbandonedByDse`; the javadoc of `getDsePeers` in the MBean; the
    "gossip ordinals: …" wording of the DSE peers' entries, with the assertions of `CompatStatusTest` that read it
    (`listsTheDsePeersSeenInGossip` among them); the class javadoc of `DseDialectVersionsTest`; in `DseHandshakeTest`,
    the gossip test, its comments and the javadoc of `inboundFirstMessageIdentifiesDseNodes`; the `DsePeers.reset()`
    line of `CC4NodesFileReaderDseTest`;
  * P15 (guards): the end of the javadoc of `isDse6CompatibilityMode` (already under P02); the mentions of
    `DseUpgradeGuards` in `DsePeers`;
  * P18 (TLS ports): `DseHandshakeTest.legacySslPortOnlyForPre40PeersInDse6Mode`, with `withLegacyPortIfNecessary`.
* Ported to origin (found when decision 3dw was recorded): `datastax/cassandra#2748`, draft, base `dse6/p10-codec`,
  label `dse-to-hcd2`.

### P12 — DSE 6 compatibility: gossip with DSE 6 peers

* Purpose: DSE's application-state ordinals, the published `NET_VERSION` and `DSE_GOSSIP_STATE`, only the requested
  states to DSE peers, echo retries, `NET_VERSION` from DSE peers mapped to the dialect.
* Production: new `gms/DseGossipStates.java`, `gms/DseEchoRetries.java`; `gms/EndpointState.java`,
  `GossipDigestAck.java`, `GossipDigestAck2.java`, `GossipDigestAckVerbHandler.java`,
  `GossipDigestAck2VerbHandler.java`, `GossipDigestSynVerbHandler.java`, `VersionedValue.java`, `ApplicationState.java`
  (comments); `gms/Gossiper.java` (all but the `assassinate` guard); `service/StorageService.java` (`addDseState` and
  its call, the `NET_VERSION` handling, the re-read of `NET_VERSION` in `onRestart`, where this list said the
  state-normal path, decision 3dw); `StartupChecks.checkDse6GossipedDseVersion` and its list entry; the texts of gossip
  (P02's "Texts restored by later patches"): `config/InternodeCompatibilityMode.java`,
  `config/CassandraRelevantProperties.java` (the javadoc of `INTERNODE_COMPATIBILITY_MODE_DSE_VERSION`),
  `net/DseCompat.java` (four javadocs and the `dse_version` refusal), `tools/nodetool/CompatStatus.java` (a comment, a
  javadoc, the note of a DSE node known from gossip only).
* Tests: `gms/DseGossipTest`, `gms/DsePeerGossipTest`, `gms/DseEchoRetryTest`,
  `gms/EndpointStateDeserializationEdgeCasesTest`, `gms/EndpointStateIndexStatusTest`, the three gossip methods of
  `Dse6StartupChecksTest`, the gossip payloads of `V11SerializationAuditTest.requestsRoundTripAtVersion11` with the
  helper `gms/GossipMessages`, `DsePeersRecordTest.gossipedDseVersionsReachTheRecordAtTheDialect`; the assertion of
  the `dse_version` refusal in `DseCompatTest`; the gossip note and comment of
  `CompatStatusTest.aDseNodeKnownFromGossipOnlyWithoutTheMode`.
* Depends on: P11 (`DsePeers`), P10 (gossip messages serialized at 11).
* Gate: the tests above; `GossiperTest`, `EndpointStateTest`, `GossipDigestTest`, in-JVM `GossipTest`.
* Restores what P02 left out for it: the texts of gossip listed under P02 ("Texts restored by later patches").
* Restores what P10 left out for it (1.8, decision 3dv): in `V11SerializationAuditTest`, "but the gossip verbs" of the
  class javadoc, the skip of the gossip verbs in `requestsRoundTripAtVersion11` removed, their payloads, the imports
  and the helper `endpointState`.
* To do in this patch (decision 3dp): the `dse_version` refusal of `DseCompat.gossipedDseVersion` ends, on the
  integration branch, in an ambiguous "or 'none'"; P12 rewords it, in the patch and on the integration branch alike,
  with `DseCompatTest`'s assertion to match.
* Restores what P05 left out for it (1.8, decision 3dt): in the class javadoc of `DsePeersRecord`, the gossip
  `NET_VERSION` that the storage service stores as the dialect in `DSE_6`; the clause of the class javadoc of
  `Dse6StartupChecksTest` on the DSE version gossiped in `DSE_6`; the comment of
  `DsePeersRecordTest.rawDseGossipValuesAreRecordedAsDsePeers` on the gossip code; with
  `gossipedDseVersionsReachTheRecordAtTheDialect` its helper `gossipNetVersion`; its own part of
  `CompatStatusTest.aDseNodeKnownFromGossipOnlyWithoutTheMode` (1.8).
* New code (decision 3dt; the owner: "P12 is fine", 7.1.14): the WARN of `plan/stages.md` stage 2, "no DSE peers
  found, the mode can be dropped", for a node in `DSE_6` that knows no DSE peer, is in no patch and not on the
  integration branch; P12, which knows the DSE peers from gossip, adds it, in the patch and on the integration branch
  (`dse-to-cc5-split-fixes`) alike, with its test. When it fires (once gossip has settled, from the record and from
  `DsePeers`) and its exact words are P12's to settle. Found while recording this: the periodic status WARN of
  `DseUpgradeGuards` (P15) already says, once no DSE peer is left, "no peer speaks the pre-4.0 dialect any more and
  none is on record; once every node runs this software, drop the mode and delete the upgrade marker", and the
  reference's appendix A.9 quotes it as the cue for section 5; P12's WARN at startup must not contradict it (to be
  shown to the owner with P12's PR, who may judge that line enough). *Done (decision 3dw), below; shown to the owner
  with P12's PR (7.2.12).*
* As opened (draft PR #89, `HCD-608: [P12] DSE 6 compatibility: gossip with DSE 6 peers`, label `dse6-split`, branch
  `dse6/p12-gossip` on `dse6/p11-handshake`, one commit, `ad0fe66942`, opened on 2026-10-29, decision 3dw; three review
  rounds): 39 files, +4 564/−495, of which 25 production files (+1 589/−240) and 14 test files (+2 975/−255). Beyond the
  plan:
  * more files: `service/CassandraDaemon.java` (the call of the new WARN); the gossip parts of P11's classes
    (`DsePeers`, `DseDialectVersions`, the comments of `InboundConnectionInitiator` and `OutboundConnectionInitiator`,
    the MBean and its implementation for the gossip ordinals of `getDsePeers`); the tests `DseDialectVersionsTest`,
    `DseHandshakeTest` (`dseNodeReconnectingAt11IsIdentifiedByGossip`, which replaces P11's handshake-only variant and
    keeps its assertions) and `CC4NodesFileReaderDseTest` (P11's entry);
  * `NET_VERSION` is re-read in `StorageService.onRestart`, not in the state-normal path the plan named;
  * new in review, on the integration branch too: a state from a sender not identified as a DSE node that carries any
    value at ordinal 21 (DSE's disk usage, this software's padding slot X1) is dropped and asked for again;
  * `EndpointStateDeserializationEdgeCasesTest` keeps its name.
* New WARN (decision 3dw; 7.1.14), in the patch and on the integration branch alike:
  `DsePeers.warnIfNoneKnownAtStartup`, called by `CassandraDaemon` once, after the wait for gossip to settle, logs when
  a node in `DSE_6` knows no DSE 6 peer (none at the dialect, the peers `DseDialectVersions.seed` assumed included; none
  on the record, its entries that are not addresses included; none presumed or identified as a DSE node, nor gossiping a
  DSE `NET_VERSION`, unless it left the ring): "No DSE peers found, the mode can be dropped
  (internode_compatibility_mode DSE_6: no peer speaks the pre-4.0 dialect or gossips a DSE messaging version, and none
  is known or on record as a DSE 6 node): once every node runs this software, delete the DSE 6 upgrade marker <path> and
  restart the node with internode_compatibility_mode NONE". It agrees with P15's periodic status line (drop the mode and
  delete the marker once every node runs this software). Tested in `DseDialectVersionsTest`; the call site in
  `CassandraDaemon` is not tested. Shown to the owner with P12's PR, who may judge P15's status line enough (7.2.12).
* The `dse_version` refusal (to do of decision 3dp, done): reworded in the patch and on the integration branch alike,
  "<property> is '<value>': it must be 'none' (no DSE version) or the DSE version 6.8.0 or 6.8.1, which this node
  gossips to DSE nodes so that they do not send it the range reads of a storage-attached index query with a verb only
  DSE nodes understand"; `DseCompatTest` and `Dse6StartupChecksTest` assert the whole message.
* Behaviour outside `DSE_6`: 1.2's row (decision 3dw); the PR body lists it.
* Gate as run, green (JDK 17): `DseGossipTest` (16), `DsePeerGossipTest` (16), `DseEchoRetryTest` (17),
  `EndpointStateDeserializationEdgeCasesTest` (8), `EndpointStateIndexStatusTest` (10), `GossiperTest` (15),
  `EndpointStateTest` (3), `GossipDigestTest` (1), `gms.SerializationsTest` (2), `ShadowRoundTest` (3),
  `Dse6StartupChecksTest` (36), `DsePeersRecordTest` (13), `V11SerializationAuditTest` (18), `DseCompatTest` (7),
  `DseHandshakeTest` (42), `DseDialectVersionsTest` (16), `CompatStatusTest` (12), `CC4NodesFileReaderDseTest` (46):
  18 classes, 281 tests; in-JVM `GossipTest` (7); checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `07c80efda5` on `dse-to-cc5-split-fixes` (the cleanups, the review fixes and the new
  WARN), built on `c6debdf154`, which the integration branch fast-forwarded to.
* Restores what P11 left out for it (1.8, decision 3dw): the items listed under P11 for P12 (the gossip parts of
  `DsePeers`, `DseDialectVersions`, the two connection initiators, the MBean, the "gossip ordinals: …" wording and the
  tests that assert it, `DseDialectVersionsTest`, `DseHandshakeTest`, `CC4NodesFileReaderDseTest`).
* Texts restored by later patches (1.8, decision 3dw): P15 (guards), in `DsePeers` the clause of the shadow round "(the
  operational guards of the upgrade refuse it)" and the uses by `DseUpgradeGuards` named in the javadocs of
  `hasLeftTheRing` and `gossipedDseVersion` (and of `knownAtStartup`); in `InternodeCompatibilityMode`, "and refuses
  the operations a mixed cluster cannot run …" (already under P02); the schema-freeze comment of
  `V11SerializationAuditTest` (already under P10); the guard of `Gossiper.assassinateEndpoint` (P15's code, as
  planned); optionally, `DseUpgradeGuards.knownDsePeers` may reuse `DsePeers.knownAtStartup`. *Done by P15 (decision
  3dx), but the optional reuse: `knownAtStartup` returns strings, where the guards need addresses.*
* Ported to origin (found when decision 3dw was recorded): `datastax/cassandra#2749`, draft, base
  `dse6/p11-handshake`, label `dse-to-hcd2`.

### P13 — DSE 6 compatibility: in-JVM mixed-cluster harness on HCD 1.2 nodes

* Purpose: HCD 1.2 nodes speaking the DSE dialect stand in for DSE; nodes upgraded in place to this build in `DSE_6`;
  the first mixed-cluster tests, including those of the features merged below.
* Files: `build.xml` (`test-jvm-dtest-dse`, `_check-hcd12-dtest-jar`, the properties), `.build/run-tests.sh`,
  `.build/docker/run-tests.sh`, `.gitignore`, `ide/idea-iml-file.xml` (`build-hcd12`),
  `test/bin/build-hcd12-dtest-jar.sh`; `dsecompat/DseDialectTestBase.java` (without the `hidden_columns` lines, which
  join P20), `dsecompat/TwoDataCenters.java`.
* Tests: `dsecompat/Dse6DialectSmokeTest` (with `optimizerOptionsAreRefusedWithoutAConnectionPool`: P10's refusal of
  an SAI optimizer option, in a cluster without connection pools), `MixedModeReadWriteTest` (1.7), `MixedModeBatchTest`,
  `MixedModeTruncateTest`, `MixedModeSpeculativeReadRepairTest`, `MixedModeForwardingTest`, `Dse6GossipTest` (without
  `theAccessControlCheckWaitsForTheReplicasOfSystemAuth` and the `DSE_RESTRICTIONS_LOCAL_CHECK_ONLY` wrapper of
  `twoNodesPresumingEachOtherToBeDseNodesStillExchangeTheirStates`, which join P16), `Dse6RollbackArtefactsTest`,
  `Dse6HintsConversionTest`, `MixedModeHintsTest`.
* Depends on: P10–P12 (a mixed cluster needs codec, handshake, gossip); P03–P08 merged (their mixed tests); P00 merged
  (the harness stops and restarts instances). *As opened (decision 3dw): every test of P13 passes on P12 alone, so
  nothing of P00, P03, P06 or P07 is needed to compile or pass; they still merge first ("After"), so that the
  harness's mixed clusters then run with them (the PR body says so). P04, P05 and P08 are on the chain below it.* *Since
  the restack (decision 3dx) P03, P06 and P07 are below it as well; P00 stays a join.*
* Gate: `ant test-jvm-dtest-dse` for the classes above (needs `build/dtest-4.0.11.0.jar` from the script, JDK 11).
* Cleanup: C7 (`Dse6RollbackArtefactsTest`).
* Restores what P08 left out for it (1.8, decision 3du): the sentence of the class javadoc of `DseCommitLogReplayTest`
  saying that a real start is covered by the in-JVM `Dse6RollbackArtefactsTest`, on the integration branch too, which
  took P08's wording (texts only).
* Restores what P10 left out for it (1.8, decision 3dv): in `BlockingReadRepairTest`, "and against HCD 1.2 by the
  mixed-mode in-JVM tests (MixedModeSpeculativeReadRepairTest for this write)" (texts only).
* As opened (draft PR #91, `HCD-608: [P13] DSE 6 compatibility: in-JVM mixed-cluster harness on HCD 1.2 nodes`, label
  `dse6-split`, branch `dse6/p13-dtest-harness` on `dse6/p12-gossip`, one commit, `b2bd37d202`, opened on 2026-10-29,
  decision 3dw; three review rounds): 20 files, +3 143/−6, of which 5 build files (+88/−4) and 15 test files
  (+3 055/−2, the build script among them); no production file. The branch name is `dse6/p13-dtest-harness`, where
  section 8 said `dse6/p13-harness`. Beyond the plan:
  * the joins (the side patches P00, P03, P06 and P07): everything stays in P13, which merges after them, as the
    "After" column says; none of them is needed to compile or pass (above);
  * `Dse6GossipTest` starts no HCD 1.2 node: it is a plain in-JVM dtest (it does not extend `DseDialectTestBase`), run
    by CI's `jvm-dtest` split like `Dse6ModeSmokeTest`, on the integration branch too; its ignored test on an HCD 1.2
    node, `hcd12PeerAtTheDialectJoinsDse6Nodes`, moved to `Dse6DialectSmokeTest`. P16's method and wrapper go into
    this plain dtest (P16's entry);
  * changed in review, on the integration branch too: the check target `_check-hcd12-dtest-jar` also refuses a jar
    version that differs from the harness's `HCD12_DTEST_JAR_VERSION` and a `-Dtest.name` that matches no class;
    `jvm-dtest -t` of `.build/run-tests.sh` refuses a class of the harness; `test/bin/build-hcd12-dtest-jar.sh` takes
    the remote of `hcd-1.2.3` from `HCD12_REMOTE` and reuses a jar already built from the same commit; a helper
    `fixtureSchema(version, rf)` in `DseDialectTestBase`;
  * left out (1.7): the memtable-pin method of `MixedModeReadWriteTest` and the `bdp/` entry of `.gitignore` (P13's
    `.gitignore` adds `build-hcd12/` only);
  * no CI stage runs `jvm-dtest-dse` yet: the gate is a local run (risk 7.3.7).
* Behaviour outside `DSE_6`: 1.2's row (decision 3dw): no production change; the default ant targets are unchanged;
  `.build/run-tests.sh` has the new target type `jvm-dtest-dse`.
* Gate as run, green (JDK 17): `ant test-jvm-dtest-dse`, every class, on P12's tip plus P13: 20 tests, 2 skipped (the
  two `@Ignore`d ones), no failure (`Dse6DialectSmokeTest` 4, `Dse6GossipTest` 3, `Dse6HintsConversionTest` 1,
  `Dse6ModeSmokeTest` 2, `Dse6RollbackArtefactsTest` 1, `MixedModeBatchTest` 1, `MixedModeForwardingTest` 2,
  `MixedModeHintsTest` 3, `MixedModeReadWriteTest` 1, `MixedModeSpeculativeReadRepairTest` 1, `MixedModeTruncateTest`
  1); `Dse6GossipTest` also with `ant test-jvm-dtest-some`, without the harness's JVM arguments; P13 merged locally
  with P00, P03, P06 and P07: the same results, and `Dse6ViewStartupTest` (1); `DseCommitLogReplayTest` (16),
  `BlockingReadRepairTest` (13); the check target's refusals and the refusal of `run-tests.sh -a jvm-dtest -t
  Dse6DialectSmokeTest`; checkstyle, checkstyle-test and `ant rat-check`.
* The first mixed-cluster run of P10 to P12 as they were cut (section 3): no failure from their codec, handshake or
  gossip code. Section 3 asked for it before the first PR of the chain P10–P13 was opened; P10 to P12 were opened
  before it ran, so the requirement is met after the fact (risk 7.3.3).
* On the integration branch: `20d642a147` on `dse-to-cc5-split-fixes` (the cleanups and the review fixes), built on
  `5c5f10067d` (P18's), which the integration branch fast-forwarded to.
* Texts restored by later patches (1.8, decision 3dw): P15 (schema freeze, guards), the schema-freeze comments of
  `Dse6GossipTest` and the clause of the javadoc of its `formerDseNodes` on the guards ("the operational guards of the
  mode refuse a node that has not completed its bootstrap"); P16 (access-control check),
  `theAccessControlCheckWaitsForTheReplicasOfSystemAuth` and the `DSE_RESTRICTIONS_LOCAL_CHECK_ONLY` wrapper, into the
  plain dtest `Dse6GossipTest`; P19 (batchlog, Paxos), its `MixedModeDseBatchlogTest` and `DseBatchlogStateTest` with
  the fixture schema (they call `DseFixtures.fixtureSchema` on the integration branch, not P13's helper: to check when
  P19 is cut); P20 (view data on the wire), the `hidden_columns` lines of `DseDialectTestBase` as the integration branch
  has them (the clause of the class javadoc, `createDseHiddenColumnsDirectory`, its call and its imports). *All done
  (decision 3dx), by P15, P16, P19 and P20 as opened. The check for P19: `MixedModeDseBatchlogTest` and
  `DseBatchlogStateTest` use P13's helper `fixtureSchema(version, rf)`, on both sides.*
* A slip of rule 1.8, fixed by the restack (decision 3dx): the comment of `Dse6RollbackArtefactsTest` "(repair is
  refused while the cluster is mixed)" described P15's guards, which are not below P13. P13 as restacked leaves it out,
  and P15 restores it.
* Restacked (decision 3dx, 2026-10-29): PR #91's base is now `dse6/p07-view-sstables`, its head `fa38d73192`, the same
  content but that comment, so that P03, P06 and P07 are below it and its "After" column names P00 only. It needs P00
  merged first: without it `Dse6RollbackArtefactsTest` fails at times (P00's entry); its PR body says "merges after
  #75". *Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2751`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.*

### P14 — DSE 6 compatibility: schema exchange and system keyspace definitions

* Purpose: no schema pull from or push to DSE peers (pulls answered without schema), DSE's definitions of the
  replicated system keyspaces kept in `DSE_6`, what needs tables DSE lacks refused (network and CIDR authorizers, mTLS
  authenticators, the partition denylist), trace events without port columns.
* Production: `schema/DefaultSchemaUpdateHandler.java`, `schema/MigrationCoordinator.java`, new
  `schema/DseSystemKeyspaces.java`, `service/StorageService.java` (`setUpSystemKeyspace`), `auth/AuthConfig.java`,
  `schema/PartitionDenylist.java`, `tracing/TraceKeyspace.java`.
* Tests: `schema/Dse6SchemaExchangeTest`, `schema/MigrationCoordinatorTest`, `auth/AuthConfigDse6Test`,
  `service/PartitionDenylistTest`, `tracing/TraceKeyspaceDse6Test`, `dsecompat/Dse6SystemKeyspacesTest`.
* Depends on: P02 (`DseCompat`, `DseCompatRefusals`), P05 (`DsePeersRecord` in `Dse6SchemaExchangeTest`), P13 (the
  dtest), and P06 (decision 3dx, a data-safety finding of its review): DSE 6.9.26's `system_auth` has no
  `resource_role_permissons_index`, which P06 maintains only when the loaded `system_auth` has it; without P06 a node in
  the mode fails `GRANT` and `REVOKE` after updating `role_permissions`, and a `DROP` of a keyspace, table, function or
  role leaves the grants on it behind (P06's entry). P06 is below it since the restack. Merges after P00 (P00's entry).
* Gate: the tests above; `AuthConfigTest`, `SchemaTest`, in-JVM `MigrationCoordinatorTest`.
* Restores what P06 left out for it (1.8, decision 3dt): in the javadoc of `CassandraAuthorizer.maintainsResourceIndex`,
  the definition of `system_auth` DSE 6 wrote (`DseSystemKeyspaces`) and the paragraph on the index created at the first
  start with `NONE`; the class javadoc of `CassandraAuthorizerDse6Test`. So P14 touches `auth/CassandraAuthorizer.java`
  and `CassandraAuthorizerDse6Test` (texts only). *Cannot be done on P14's base (decision 3dw): P06 is on P02, not on
  the chain below P13, so P14's branch has neither P06's texts of `CassandraAuthorizer` nor
  `CassandraAuthorizerDse6Test`. Proposed to the owner: P16 restores them, which needs P06 below it anyway (7.2.9).*
  *Done in P14 itself after the restack (decision 3dx; 7.2.9 decided: (b)), with the bullet on
  `resource_role_permissons_index` of the class javadoc of `DseSystemKeyspaces`; P14's worker, cutting it before the
  restack, had moved them to P16.*
* As opened (draft PR #92, `HCD-608: [P14] DSE 6 compatibility: schema exchange and system keyspace definitions`, label
  `dse6-split`, branch `dse6/p14-schema-exchange`, one commit, opened on 2026-10-29 as `7711ae8756` on the earlier P13,
  decision 3dx; four review rounds, data safety clean; restacked on P13 at `fa38d73192` as `ded2a3386f`, which adds the
  restored texts): 17 files, +1 420/−23, of which 8 production files (+371/−17) and 9 test files (+1 049/−6). Beyond the
  plan:
  * new tests `schema/DseSystemKeyspacesTest` and `service/StorageServiceDse6SystemKeyspacesTest`;
  * changed in review, on the integration branch too: in the mode only a DSE 6 peer (known at the pre-4.0 dialect, or
    identified as DSE) gets the empty answer to its schema pulls; any other peer the node does not exchange schema with
    (version unknown, or another version from 4.0 on) gets a failure response, so that it retries instead of taking an
    empty answer for the schema; empty answers and ignored pushes are counted and each case is logged at most every ten
    minutes;
  * nothing of P03 or P07 is needed.
* Behaviour outside `DSE_6`: none (1.2's row, decision 3dx).
* Gate as run, green (JDK 17): `Dse6SchemaExchangeTest` (7), `DseSystemKeyspacesTest` (4),
  `StorageServiceDse6SystemKeyspacesTest` (1), `MigrationCoordinatorTest` (15), `AuthConfigDse6Test` (6),
  `PartitionDenylistTest` (25), `TraceKeyspaceDse6Test` (2), `AuthConfigTest` (3), `SchemaTest` (5); in-JVM
  `Dse6SystemKeyspacesTest` (1), `MigrationCoordinatorTest` (3) and `ant test-jvm-dtest-dse` (12 classes, the two
  documented skips); after the restack the same, with `CassandraAuthorizerDse6Test` (4) and `ant test-jvm-dtest-dse`
  (13 classes); checkstyle, checkstyle-test and `ant rat-check`. `Dse6RollbackArtefactsTest` fails at times without P00
  (P00's entry).
* On the integration branch: `8893a373d2` on `dse-to-cc5-split-fixes` (the cleanups and the review fixes), built on
  `e19fe7d865` (P19's), which the integration branch fast-forwarded to.
* Texts restored by later patches (1.8, decision 3dx): P15 (schema freeze), in `DefaultSchemaUpdateHandler` the INFO of
  the schema pulls ("the schema is frozen and"), the WARN of the schema pushes ("the schema is frozen, and"), with the
  two assertions of `Dse6SchemaExchangeTest` on them, and the javadoc of `ignoreSchemaPush`; the freeze in the javadoc
  of `MigrationCoordinator.exchangesSchemaWith`; in `DseSystemKeyspaces`, "The schema is frozen during the upgrade" and
  "(DseUpgradeGuards)" in the bullet on `repair_history`; in `StorageService.setUpSystemKeyspace`, ", and would break
  the schema freeze of the upgrade". So P15 touches `DefaultSchemaUpdateHandler`, `MigrationCoordinator`,
  `DseSystemKeyspaces` and `Dse6SchemaExchangeTest` (texts only).
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2752`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.

### P15 — DSE 6 compatibility: operational guards and the schema freeze

* Purpose: refuse bootstrap, replace, decommission, removenode, move, rebuild, repair, refresh, import, assassinate,
  upgradesstables, resetlocalschema and Paxos-variant changes while the upgrade is in progress; refuse DDL in `DSE_6`;
  the periodic status WARN.
* Production: new `service/DseUpgradeGuards.java` (without `accessControlRecheck`, which joins P16);
  `service/StorageService.java` (every `DseUpgradeGuards` call, `refuseSSTableRewriteWhileUpgrading`);
  `gms/Gossiper.java` (`assassinate`); `db/ColumnFamilyStore.java`; `db/SSTableImporter.java`;
  `cql3/statements/schema/AlterSchemaStatement.java`; `service/StorageProxy.java` (`setPaxosVariant`);
  `repair/messages/PrepareMessage.java`; `net/MessagingService.java` (`isInstantiated`); the read of
  `INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL` (the constant is P02's); the texts of the guards and the freeze (P02's
  "Texts restored by later patches"): `config/CassandraRelevantProperties.java` (the javadoc of
  `INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL`), `config/InternodeCompatibilityMode.java`,
  `config/DatabaseDescriptor.java` (the javadoc of `isDse6CompatibilityMode`), `net/DseCompatRefusals.java`.
* Tests: `cql3/statements/schema/Dse6SchemaFreezeTest`, `service/Dse6UpgradeGuardsTest`, `dsecompat/Dse6GuardsTest`
  (`operationsAndSchemaChangesAreRefusedInDse6Mode`, `noNodeCanBootstrapOrReplaceInDse6Mode`,
  `aNodeWithoutTheModeCannotJoinWhileDseNodesAreInGossip`; `noneModeIsUnchanged` joins P17, it runs the access-control
  and non-core checks); the class javadoc of `Dse6ModeSmokeTest` and a comment of `MetadataCollectorDse6Test` (the
  schema freeze).
* Depends on: P11 (`DsePeers`), P05 (`DsePeersRecord`), P14.
* Gate: the tests above; `StorageServiceServerTest`, in-JVM `BootstrapTest`, `FailedBootstrapTest`.
* Cleanup: C3 (the SAI comments of `SSTableImporter` and `StorageService`), C8.
* Restores what P02 left out for it: the texts of the guards and the schema freeze listed under P02 ("Texts restored
  by later patches"). In the class javadoc of `DseCompatRefusals` it keeps P02's "chosen by the callers" and does not
  restore "chosen by the guards" (7.2.2, decided 2026-10-28: (b); the integration branch has that word since P05's
  commit there, `fcbe601220`).
* Restores what P06 left out for it (1.8, decision 3dt): "(with `allow_ddl`)" in the javadoc of
  `CassandraAuthorizer.grant`; the comments on the schema freeze in `CassandraAuthorizerDse6Test` and
  `Dse6IndexClassesTest`. So P15 also touches `auth/CassandraAuthorizer.java`, `CassandraAuthorizerDse6Test` and
  `Dse6IndexClassesTest` (texts only).
* Restores what P09 left out for it (1.8, decision 3du): the clause of the class javadoc of `Dse6ModeSmokeTest` on the
  schema freeze.
* Restores what P07 and P08 left out for it (1.8, decision 3du): the clause of the javadoc of
  `DseViewHiddenColumnCatalog` on the schema freeze; in `DseViewHiddenColumnsTest`, `DseViewHiddenColumnCatalogTest` and
  `DseViewUpdatesFixtureTest`, the class comment that names the schema freeze and the switch of the mode to `NONE`
  around the sstable import of `importInto`, which its guards refuse in `DSE_6`; the schema freeze in the javadoc of
  `DseCommitLogReplayTest.createFixtureSchema`, on the integration branch too, which took P08's wording.
* Restores what P10 left out for it (1.8, decision 3dv): in `V11SerializationAuditTest`, the comment on the schema
  freeze above `allowDdl`; the sentences of the class javadoc of `DseCompatRefusals` on the guards and the periodic
  status line are P02's item above.
* Restores what P11, P12 and P13 left out for it (1.8, decision 3dw): the mentions of `DseUpgradeGuards` in `DsePeers`
  (P11), with the clause of the shadow round "(the operational guards of the upgrade refuse it)" and the uses by
  `DseUpgradeGuards` named in the javadocs of `hasLeftTheRing`, `gossipedDseVersion` and `knownAtStartup` (P12); the
  end of the javadoc of `isDse6CompatibilityMode` and the clause of `InternodeCompatibilityMode` are P02's items above,
  the comment of `V11SerializationAuditTest` P10's; the schema-freeze comments of the in-JVM `Dse6GossipTest` and the
  clause of the javadoc of its `formerDseNodes` on the guards (P13). Optional (P12's note):
  `DseUpgradeGuards.knownDsePeers` may reuse `DsePeers.knownAtStartup`. So P15 also touches `net/DsePeers.java` and
  `Dse6GossipTest` (texts only). *Done (decision 3dx), but the optional reuse (the item "Wrong in this plan" below).*
* Restores of P06 and P07 that cannot be done on P15's base (decision 3dw): the items "Restores what P06 left out" and
  "Restores what P07 and P08 left out" above (P07's part) name texts of `CassandraAuthorizer`,
  `CassandraAuthorizerDse6Test`, `Dse6IndexClassesTest`, `DseViewHiddenColumnCatalog` and the view tests, none of which
  P15's branch holds as P06 and P07 wrote them: P06 and P07 are on P02, not on the chain. Proposed to the owner (7.2.9):
  P06's part goes to P16, P07's to P22 (or to P16 if P07 is in `main-5.0` when P16 is cut); or P15 is cut only once P06
  and P07 are merged and the chain rebased on them, and keeps them. *Decided otherwise (decision 3dx, 7.2.9: (b)): P06
  and P07 are restacked below P13, and P15 restores both parts itself: "(with allow_ddl)" in
  `CassandraAuthorizer.grant`, the comments of `CassandraAuthorizerDse6Test` and `Dse6IndexClassesTest`, the freeze
  clause of `DseViewHiddenColumnCatalog` but for the part P20 also extends (the sibling rule of 1.8), the class comment
  of the three view tests and the switch of the mode to `NONE` around their `importInto` (functional: the import is
  refused in `DSE_6`).*
* Open item (decision 3dt; the owner, on the drain window of P05's `DsePeersRecord`: "a later patch is okay", 7.1.15):
  a final, synchronous write of the record of DSE peers when `StorageService.drain` stops messaging, so that a change
  recorded in the last moments before the drain reaches the file; then the drain-window paragraph of the
  `DsePeersRecord` javadoc goes, in the patch and on the integration branch alike, with a test. P15 takes it: the only
  patch that changes `StorageService.drain` is P03 (the two `Keyspace.distributed()` lines), which is on `main-5.0`
  and cannot call P05's `DsePeersRecord`. P15 is above P05, changes `StorageService` already (the guards), depends on
  `DsePeersRecord` already, and holds the operational code of the upgrade (the guards, the periodic status WARN); P12,
  also above P05 and in `StorageService`, is about gossip. *Done (decision 3dx):
  `DsePeersRecord.persistAtDrain()`, called by the drain after gossip and messaging stop, in `DSE_6` only, writes the
  record once more, synchronously, waiting up to 10 s for a pending asynchronous write; a no-op without the mode; new
  test `DsePeersRecordDrainTest`, which fails without the call.*
* Restores what P13 and P14 left out for it (1.8, decision 3dx): the clause of `Dse6RollbackArtefactsTest` "(repair is
  refused while the cluster is mixed)" (P13's slip, dropped by the restack); P14's items (the freeze in
  `DefaultSchemaUpdateHandler`, its two assertions of `Dse6SchemaExchangeTest`, `MigrationCoordinator`,
  `DseSystemKeyspaces`, `StorageService.setUpSystemKeyspace`; P14's entry). *Done.*
* Wrong in this plan (decision 3dx): "`DseUpgradeGuards.knownDsePeers` may reuse `DsePeers.knownAtStartup`" (P12's
  note, above and in P12's entry): not done, `knownAtStartup` returns strings, where the guards need addresses.
* A DSE 6 node lost for good during the upgrade (decision 3dx; a blocker of P15's review, F1). As first cut, such a node
  could never be removed or replaced, even after the mode was dropped: the upgraded nodes keep its DSE `NET_VERSION`
  from gossip, `removenode`, `removenode force` and `assassinate` were refused, and a replacement was refused in every
  mode. Asked with three options (a minimal fix in `NONE` and a runbook procedure; a runbook procedure only; a fix in
  `DSE_6` too), the owner chose "Fix in DSE_6 too" (7.1.32). The design, in the patch and on the integration branch
  alike (six review rounds):
  * a DSE 6 node is lost (`DseUpgradeGuards.isLostDsePeer`) when it gossips a pre-4.0 `NET_VERSION` or is recorded at a
    pre-4.0 messaging version (a peer only on the record or presumed is not enough), this node holds its gossip state,
    it is not alive, and nothing new has been heard of it (no newer heartbeat, directly or relayed, no new generation)
    for the largest of 30 minutes, `max_hint_window` and twice the ring delay; a node that restarts, or that only this
    node cannot reach, keeps its state fresh and is not lost;
  * `assassinate` of a lost DSE 6 node is allowed, whatever DSE 6 nodes are alive (nothing streamed); `removenode force`
    only when every node being removed is a lost DSE 6 node; `removenode` (which streams, and DSE 6 cannot stream with
    this software) only once every other DSE 6 node is lost too; each allowed removal logs a WARN with the consequences
    (fewer replicas until a full repair after the upgrade; after a rollback to DSE the node is back in DSE's ring, down,
    to remove there with DSE's `nodetool removenode`; the guard cannot tell a lost node from one silent for longer);
  * a replacement stays refused in `DSE_6`, its message naming the ways out; in `NONE` the shadow round no longer counts
    the node being replaced, so once every node runs `NONE` and no other DSE 6 node is in gossip, a node without the
    mode can replace a lost one;
  * the test hook `DseUpgradeGuards.setLostPeerSilenceMillis` (1.5); the threshold is no property (7.2.16; decided
    otherwise, decision 3dy: a property, in a follow-up commit, 7.1.37; done, decision 3dz, below);
  * the runbook's procedure "A DSE node lost for good during the upgrade" (`RUNBOOK.md` section 6, the reference's
    detail, appendix A.7), not validated: a lab check that a stopped DSE node becomes lost after the threshold and a
    running one never does, in both modes (planned as answer A62 of the collection, no answer yet; the prompt is with
    the owner, to run on an HCD 2.0 tarball built from the integration branch at `9bdd59de4d` or later) *Update
    (2026-10-31, A62 and A63): A62, 2026-10-30, a DSE node validated on DSE 6.9.26 in one data center up to its
    assassination; A63, 2026-10-31, an HCD 2.0 node validated the same way, with the property of the silence threshold
    (30 seconds refused at startup, 120 taken); step 4 onwards, several data centers, DSE 6.8, the moment a silent
    node starts to count as lost and `NONE` mode (every run in `DSE_6`) still not validated.*;
  * not covered, put to the owner (7.2.18): an HCD 2.0 node lost during the upgrade (the guards count only DSE nodes as
    lost, so it cannot be removed and blocks the flag drop), and the replacement in `NONE` that the replacement's
    refusal names, which section 5 does not reach while the lost node is in the ring (F1). *Decided (decision 3dy,
    7.1.39): the exception extended to an HCD 2.0 node lost during the upgrade, the refusal of a replacement reworded
    to the removal, in a follow-up commit on P15's PR and on the integration branch, in progress; then the runbook's
    section 6 entry, with the texts of that commit.* *Done (decision 3dz), below; the runbook's entry is now "A node
    lost for good during the upgrade".*
* As opened (draft PR #95, `HCD-608: [P15] DSE 6 compatibility: operational guards and the schema freeze`, label
  `dse6-split`, branch `dse6/p15-guards` on `dse6/p14-schema-exchange` at `ded2a3386f`, one commit, `be1fd14788`,
  opened on 2026-10-29, decision 3dx; eight review rounds in all, clean): 39 files, of which 20 production files
  (+812/−57) and 19 test files (+2 036/−40). Beyond the plan:
  * more files: `schema/DefaultSchemaUpdateHandler.java`, `schema/MigrationCoordinator.java`,
    `schema/DseSystemKeyspaces.java` and `Dse6SchemaExchangeTest` (P14's restores); `service/DsePeersRecord.java` (the
    drain write) with `DsePeersRecordTest` and the new `DsePeersRecordDrainTest`; `net/DsePeers.java` (the accessor
    `presumedSnapshot`, besides P11's and P12's texts); `auth/CassandraAuthorizer.java`,
    `db/view/DseViewHiddenColumnCatalog.java`, `CassandraAuthorizerDse6Test`, `Dse6IndexClassesTest` and the three view
    tests (P06's and P07's restores); `Dse6RollbackArtefactsTest` and `DseCommitLogReplayTest` (texts); new
    `service/DseUpgradeGuardsWithoutMessagingTest` (the guards create no messaging service without the mode) and
    in-JVM `dsecompat/Dse6LostDseNodeTest` (4 methods, the removal and replacement of a lost DSE 6 node in both modes,
    a class of its own since `Dse6GuardsTest` ran out of memory with 12 methods on the integration branch, on both
    sides); the `Gossiper` call site of the `assassinate` guard;
  * a new refusal: `nodetool join` of a node started without joining the ring that has not completed its bootstrap
    (`join is refused while the DSE 6 upgrade is in progress …`, counted as `join`);
  * the periodic status line also names the entries of the record of DSE peers that are not addresses, which keep a
    start in `NONE` refused until they are removed by hand;
  * `checkSchemaChangeAllowed` removed (unused).
* Behaviour outside `DSE_6`: 1.2's row (decision 3dx): every guard fires in `NONE` while a DSE `NET_VERSION` is seen,
  the removal of a lost DSE 6 node excepted as above.
* Gate as run, green (JDK 17): `Dse6UpgradeGuardsTest` (23), `DseUpgradeGuardsWithoutMessagingTest` (1),
  `Dse6SchemaFreezeTest` (6), `DsePeersRecordTest` (15), `DsePeersRecordDrainTest` (1), `StorageServiceServerTest`
  (20), `StorageServiceDrainTest` (1), `Dse6SchemaExchangeTest` (7), `V11SerializationAuditTest` (18),
  `DseCommitLogReplayTest` (16), `MetadataCollectorDse6Test` (3), `CassandraAuthorizerDse6Test` (4),
  `Dse6IndexClassesTest` (6), `DseViewHiddenColumnCatalogTest` (7), `DseViewHiddenColumnsTest` (10),
  `DseViewUpdatesFixtureTest` (6); in-JVM `Dse6GuardsTest` (3), `Dse6LostDseNodeTest` (4), `Dse6ModeSmokeTest` (2),
  `Dse6GossipTest` (3), `Dse6ViewStartupTest` (1), `Dse6RollbackArtefactsTest` (1), `BootstrapTest` (7),
  `FailedBootstrapTest` (1); checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `9bdd59de4d` on `dse-to-cc5-split-fixes` (the cleanups, the review fixes and the new
  code), built on `1cb0c68c4b`, which the integration branch fast-forwarded to. The lab check of the lost-node rule
  needs an HCD 2.0 tarball built from it or later.
* Texts restored by later patches (1.8, decision 3dx): P16 (access-control check), in `DseUpgradeGuards` the recheck of
  the access controls in the class javadoc, `startStatusLog`, `accessControlRecheck` and `recheckAccessControls`; in
  `Dse6UpgradeGuardsTest` `thePeriodicAccessControlCheckSurvivesFailures` and the access-control half of the test of the
  periodic tasks; in `Dse6GuardsTest` the `compatstatus` assertion on the access controls, the access-control tests and
  helpers and a clause of the class javadoc; the access-control parts of `Dse6GossipTest`; P17 (non-core features), in
  `Dse6GuardsTest` `noneModeIsUnchanged`, the non-core tests and the "NONE test" clause of the javadoc of the
  trie-version field; P20 (view data on the wire), the rest of the freeze clause of `DseViewHiddenColumnCatalog`
  (sibling rule); P19 (batchlog, Paxos), the sibling rule (P19's entry).
* The sibling rule as the completeness check found it (decision 3dy, section 5), each restored by whichever of the two
  patches merges second, in a follow-up commit on its PR: with P19, `BatchlogManager` (the suffix ": repair is refused
  while it is in progress" of `repairWhen`), `DseBatchlogReplayTest` (the same text), `DseBatchlogStateTest` (the guard
  comments), `DsePaxosStateTest` (the javadoc, the guard comments, the assertions of the repair refusal and the import
  of `NodeToolResult`) and `DsePaxosRowsTest` (": DSE_6 refuses DDL and import"); with P20, `DseViewWireFormatTest`
  (the comment on `allowDdl` and the switch of the mode to `NONE` around the import). The sentence of
  `DseViewHiddenColumnCatalog` that both extend is the merge conflict, resolved with the integration branch's wording.
* The follow-up commit (decision 3dz; 7.2.16 and 7.2.18, the owner's "7.2.16: ye" and "7.2.18: yes", 7.1.37 and
  7.1.39): `8a4b6c9b18`, the second commit of PR #95, on 2026-10-30; the PR now has 43 files, +3 402/−102 (22
  production files, +941/−61; 21 test files, +2 461/−41), the follow-up itself 5 production files (+209/−84) and 5
  test files (+491/−67). P16 was restacked on it as `9a9b2aead8` (a javadoc of `Dse6GuardsTest` naming the new test
  class, an import of `Dse6UpgradeGuardsTest`) and P17 as `bdc0f8c00e` (the same patch). On the integration branch:
  `c033c63435` on `dse-to-cc5-split-fixes`, built on `a19d77fdaa` (P26's), the integration branch fast-forwarded to it.
  * A node lost for good (`DseUpgradeGuards.isLostNode`, with the same silence rule) is a DSE 6 node (a pre-4.0
    `NET_VERSION`, or recorded at a pre-4.0 version) or a node of this software (a `NET_VERSION` of 4.0 or later but not
    DSE's own: 4.0 in `DSE_6`, its own version without the mode, as `DseDialectVersions.gossipedVersion40OrLater`, now
    public, reads it); never this node itself, nor a peer whose gossip state carries no readable `NET_VERSION` and that
    is not recorded at a pre-4.0 version. `assassinate` of a lost node and `removenode force` of lost nodes only stream
    nothing and are allowed whatever DSE 6 nodes are alive; `removenode` is allowed once every DSE 6 node still in the
    cluster is lost (it streams between the lost node's other replicas and the nodes that take over its ranges, which
    nodes of this software do with each other in either mode, and DSE 6 nodes cannot do with this software). A peer on
    the record of DSE 6 peers that gossips 4.0 or later and is lost no longer counts among the live DSE 6 nodes. Once
    removed, the node has left the ring and the record of DSE 6 peers of the nodes that see the removal, so a start in
    `NONE` is no longer refused for it, and the flag drop can pass F1.
  * The texts: the replacement's refusal in `DSE_6` (`REPLACE_REMEDY`) names only the removal: "a replacement cannot
    start in internode_compatibility_mode DSE_6; remove the node lost for good instead, a DSE 6 node or a node of this
    software (nodetool removenode once every DSE 6 node still in the cluster is lost, nodetool assassinate otherwise),
    and add a new node once the upgrade is finished"; the WARNs of the allowed removals name "the DSE 6 node <node>" or
    "the node <node> of this software" and give the silence in seconds, the forced removal "the lost nodes [<nodes>]",
    and the caveat says "being upgraded or rolled back"; the refusal of `removenode` names the lost node the same way.
    The javadocs say that the code still lets a node without the mode replace a lost node once every node runs without
    the mode, but that a lost DSE 6 node stays on the record, which refuses those starts until it is removed.
  * The property `cassandra.internode_compatibility_mode.lost_node_silence_seconds` (1.6); the new startup check
    `StartupChecks.checkLostNodeSilence`, in every mode, refuses a value that is not a whole number of seconds or is
    below the larger of one minute and twice the ring delay (read from `cassandra.ring_delay_ms` without initialising
    `StorageService`, whose default is now the constant `StorageService.DEFAULT_RING_DELAY_MILLIS`), and logs a value
    it takes at INFO; the test hook `setLostPeerSilenceMillis` is gone (1.5).
  * Files: `config/CassandraRelevantProperties.java`, `net/DseDialectVersions.java`, `service/DseUpgradeGuards.java`,
    `service/StartupChecks.java`, `service/StorageService.java`; tests `Dse6UpgradeGuardsTest`, `Dse6StartupChecksTest`,
    in-JVM `Dse6LostDseNodeTest` (also the record of DSE 6 peers before and after a removal), `Dse6GuardsTest` (the new
    replacement refusal) and the new in-JVM `Dse6LostNodeOfThisSoftwareTest` (`removenode` with streaming in both modes,
    `assassinate` while a DSE 6 node is alive; a class of its own for the time of one test JVM).
  * Behaviour outside `DSE_6`: 1.2's row (the removal of a lost node of this software in `NONE` while the guards are
    active; the startup check refuses only a value it refuses).
  * Gate as run, green (JDK 17): `Dse6UpgradeGuardsTest`, `Dse6StartupChecksTest`, `DseDialectVersionsTest`,
    `DseUpgradeGuardsWithoutMessagingTest`, `DsePeersRecordTest`, `StorageServiceServerTest`; in-JVM
    `Dse6LostDseNodeTest`, `Dse6LostNodeOfThisSoftwareTest`, `Dse6GuardsTest`, `BootstrapTest`; checkstyle,
    checkstyle-test and `ant rat-check` (the commit message; the method counts not recorded).
  * The runbook's section 6 entry, now "A node lost for good during the upgrade", and appendix A.7 quote these texts
    (decision 3dz), still not validated until the lab check planned as answer A62. *Update (2026-10-31, A62 and A63):
    A62, 2026-10-30, a DSE node validated on DSE 6.9.26 in one data center up to its assassination; A63, 2026-10-31, an
    HCD 2.0 node validated the same way, with the property of the silence threshold (30 seconds refused at startup, 120
    taken); step 4 onwards, several data centers, DSE 6.8, the moment a silent node starts to count as lost and
    `NONE` mode (every run in `DSE_6`) still not validated.*
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2755`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.

### P16 — DSE 6 compatibility: startup check of DSE access controls

* Purpose: refuse to start while `RESTRICT` or row-level access controls exist (local pass before joining, cluster-wide
  pass after), recheck periodically, report in compatstatus.
* Production: new `service/Dse6AccessControlCheck.java`; `service/CassandraDaemon.java` (two calls);
  `DseUpgradeGuards.accessControlRecheck`; `CassandraRelevantProperties`
  (`INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS`, `…_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY`,
  `…_IGNORE_DSE_RESTRICTIONS`); compatstatus "DSE access controls ignored"; `test/distributed/…/impl/Instance.java` (two
  calls).
* Tests: `service/Dse6AccessControlCheckTest`, `dsecompat/Dse6AccessControlMixedTest`, `Dse6GuardsTest`
  (`dseAccessControlsRefuseTheStart`, `tablesRestrictedToRowsRefuseTheStart`), `Dse6GossipTest` (the method and the
  wrapper P13 leaves out), `CompatStatusTest` methods.
* Depends on: P06 (lone grants of `CassandraAuthorizer`), P15.
* Gate: the tests above; `CassandraAuthorizerTest`.
* Cleanup: C6.
* Restores what P02 left out for it: the "DSE access controls ignored" lines of `CompatStatus` and their words of the
  description and of the class javadoc; in `CompatStatusTest`, the method `printsTheAccessControlCheckInDse6Mode` and
  the access-control assertions of the methods that mix several patches (1.8).
* Restores what P06 left out for it (1.8, decision 3dt): the branches by mode of
  `CassandraAuthorizer.loneDseWriteGrantsSource` (code: in `DSE_6`, "startup check not run yet; only the rows read so
  far", otherwise "the rows read since startup; no startup check with internode_compatibility_mode …"); the field
  comment and the javadocs of `CassandraAuthorizer` that name `Dse6AccessControlCheck`; the javadoc of
  `getDseLoneWriteGrantsSource` in `MessagingServiceMBean`; the comment of `CompatStatus` on the lone grants; the
  source strings and javadocs of `CassandraAuthorizerDseRowsTest`; the source string of `CompatStatusTest`. So P16
  touches `auth/CassandraAuthorizer.java` and `CassandraAuthorizerDseRowsTest`.
* Restores what P13 left out for it (1.8, decision 3dw): `theAccessControlCheckWaitsForTheReplicasOfSystemAuth` and
  the `DSE_RESTRICTIONS_LOCAL_CHECK_ONLY` wrapper of `twoNodesPresumingEachOtherToBeDseNodesStillExchangeTheirStates`
  go into `Dse6GossipTest`, which since P13 is a plain in-JVM dtest (it starts no HCD 1.2 node, `jvm-dtest` split).
* Proposed to the owner (7.2.9, decision 3dw): P16 also restores what P14 and P15 cannot restore of P06 on their base
  (P14's item on `CassandraAuthorizer.maintainsResourceIndex` and `CassandraAuthorizerDse6Test`; P15's "(with
  `allow_ddl`)" in `CassandraAuthorizer.grant` and its comments in `CassandraAuthorizerDse6Test` and
  `Dse6IndexClassesTest`), and, if P07 is in `main-5.0` when P16 is cut, P15's items of P07. *Obsolete (decision 3dx):
  P14 and P15 restore them on their own bases after the restack (7.2.9: (b)).*
* P06 below it (decision 3dw): P16 needs P06's code (the lone grants of `CassandraAuthorizer`), which the chain does
  not hold; P16 is cut once P06 is in its base (7.2.10). *Since the restack (decision 3dx) P06 is in the chain below
  it.*
* Restores what P15 left out for it (1.8, decision 3dx): the items listed under P15 for P16 (the access-control recheck
  of `DseUpgradeGuards` and its tests in `Dse6UpgradeGuardsTest`, `Dse6GuardsTest` and `Dse6GossipTest`). *Done.*
* As opened (draft PR #97, `HCD-608: [P16] DSE 6 compatibility: startup check of DSE access controls`, label
  `dse6-split`, branch `dse6/p16-access-controls` (section 8 said `dse6/p16-access-control`) on `dse6/p15-guards`, one
  commit, `fdb49d804d`, opened on 2026-10-29, decision 3dx; five review rounds, clean): 17 files, +3 037/−50, of which
  9 production files (+1 231/−28) and 8 test files (+1 806/−22). Beyond the plan:
  * `Dse6UpgradeGuardsTest` (`thePeriodicAccessControlCheckSurvivesFailures` and the test of the periodic tasks), not in
    the plan's list; `Dse6GuardsTest` kept whole (5 methods);
  * changed in review, beyond the integration branch and ported to it: with `ignore_dse_restrictions`, the periodic
    check logs the access controls added after the start at WARN, once each; every start with one of the fallback
    properties set says so at WARN; an invalid wait value refuses the start from the first pass; a missing
    `role_permissions` refuses at the second pass (the first pass says "not checked"); the message explains a stale
    replica; a `rows/` resource or a row without permissions is not a grant; unsafe names are shown as cut hex;
    `compatstatus` says "at least N" for a check of the replica only. The port also updates P21's
    `MixedModeMultiDcAccessControlTest` (no reference to the runbook; "at least 0").
* Behaviour outside `DSE_6`: 1.2's row (decision 3dx): the `compatstatus` line `DSE access controls ignored  : not
  checked (internode_compatibility_mode NONE)` and its help text, the empty MBean attribute `DseAccessControlCheck`, the
  source of the lone grants "the rows read since startup; no startup check with internode_compatibility_mode NONE". The
  three properties default to 120, `false` and `false` (1.6).
* Gate as run, green (JDK 17): `Dse6AccessControlCheckTest` (33), `CompatStatusTest` (15),
  `CassandraAuthorizerDseRowsTest` (18), `CassandraAuthorizerTest` (green; the PR gives no count),
  `Dse6UpgradeGuardsTest` (25); in-JVM
  `Dse6AccessControlMixedTest` (1), `Dse6GuardsTest` (5), `Dse6GossipTest` (4); checkstyle, checkstyle-test and
  `ant rat-check`. Merges after P00.
* On the integration branch: `703b9d6d6f` on `dse-to-cc5-split-fixes`, which P16's worker pushed to the integration
  branch itself, a fast-forward from `1751a64229` (the same result as the usual merge).
* Texts restored by later patches (1.8, decision 3dx): P17 (non-core features), the javadoc of `CompatStatus` and the
  description of its `@Command` ("traces of the DSE features it does not support that it ignored"), the non-core lines
  of `CompatStatusTest`, the trie-version clause of `Dse6GuardsTest`, the non-core calls and comments in
  `CassandraDaemon` and the in-JVM `Instance`; P20 (view data on the wire), the comment on the views in
  `CassandraDaemon` and `Instance` (sibling rule of 1.8: whichever of P16 and P20 merges second); P21 (two-DC tests),
  the wording of the integration branch in `MixedModeMultiDcAccessControlTest`; P22 (preflight tool), the three javadocs
  of `CassandraAuthorizer` already listed under P06 (`Dse6AccessControlCheck.permissionsEntry` stays public for the
  preflight's `SchemaInspector`, P23). *P21's done; the javadocs restored by P23 instead of P22 (decision 3dy).*
* Restacked on P15's follow-up (decision 3dz): `9a9b2aead8` (the javadoc of `Dse6GuardsTest` names the removal of a
  node lost for good as the tests of `Dse6LostDseNodeTest` and `Dse6LostNodeOfThisSoftwareTest`; an import of
  `Dse6UpgradeGuardsTest`).
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2757`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.

### P17 — DSE 6 compatibility: refusal of non-core DSE features

* Purpose: refuse `DSE_6` on traces of DSE Search, Graph, Analytics, DSEFS/CFS, Advanced Replication (keyspaces,
  index classes, Solr data, workloads in `nodes/peers`).
* Production: new `service/Dse6NonCoreTraces.java`; `service/CassandraDaemon.java` (one call);
  `index/SecondaryIndexManager.java`, `schema/IndexMetadata.java` (the search-index refusal lines);
  `CassandraRelevantProperties` (`INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_PEER_WORKLOADS`); compatstatus "Non-core DSE
  traces"; `test/distributed/…/impl/Instance.java` (one call); the texts of P04 it restores:
  `nodes/DseNodeWorkloads.java` (the class javadoc) and `nodes/CC4NodesFileReader.java` (two field comments).
* Tests: `service/Dse6NonCoreTracesTest`, `Dse6IndexClassesTest` (search cases), `schema/DseSchemaLoadTest` (whole: its
  helper needs P03, P05, P14 and this patch), `Dse6GuardsTest` (`aKeyspaceOfAnUnsupportedDseFeatureRefusesTheStart`,
  `aSearchIndexAndASolrDataDirectoryRefuseTheStart`, `noneModeIsUnchanged`).
* Depends on: P04 (workloads), P06 (index lines), P15 (`Dse6GuardsTest`), P03 (`DseSchemaLoadTest`), P16
  (`noneModeIsUnchanged` runs the access-control check): reviewed in parallel with P16, merged after it.
* Gate: the tests above; `CustomIndexTest`, `SchemaTest`.
* Cleanup: C6.
* Restores what P02 left out for it: the "Non-core DSE traces" line of `CompatStatus` and its words of the description
  and of the class javadoc; in `CompatStatusTest`, the method `printsTheNonCoreTracesInDse6Mode` and the non-core
  assertions of the methods that mix several patches (1.8).
* Restores what P04 left out for it (1.8, decision 3dr): in the class javadoc of `DseNodeWorkloads`, "a node in
  `internode_compatibility_mode: DSE_6` only checks them (`Dse6NonCoreTraces`)", and in the two field comments of
  `CC4NodesFileReader` on the workload keys, "the DSE 6 mode only checks them (readLocalWorkloads)" and "the DSE 6 mode
  only checks them (readPeerWorkloads)".
* Restores what P06 left out for it (1.8, decision 3dt): the clause of the `NoopIndex` javadoc on DSE Search indexes
  ("refused in that mode instead, see Dse6NonCoreTraces"); the search-index lines of `SecondaryIndexManager` and
  `IndexMetadata`, with their comments; the end " (the DSE_6 startup checks refuse it)" of the `NONE` refusal of
  `dseOnlyIndexRefusal` (*as opened, decision 3dx: reworded on both sides to " (a node in DSE_6 mode refuses a DSE
  Search index and loads any other as a no-op index)"*); in `Dse6IndexClassesTest`,
  `searchIndexIsRefusedInDse6ModeWhateverTheProperties` and its helper (the "search cases" above). So P17 also touches
  `index/NoopIndex.java`.
* To do in this patch (decision 3dt): the two remedies for a DSE-only index disagree. The WARN of a `NoopIndex` in
  `DSE_6` says "drop it before switching internode_compatibility_mode back to NONE", the `NONE` refusal of
  `dseOnlyIndexRefusal` "the index must be dropped on DSE before the upgrade". P17, which adds the refusal of DSE
  Search in `DSE_6`, aligns the two, in the patch and on the integration branch alike. *Done (decision 3dx).*
* Open item (decision 3ds, kept by 3dt): the message of `Dse6NonCoreTraces` when DSE's node files cannot be read says
  to "restore them from the pre-upgrade snapshot if they are damaged", which holds no `nodes/`: the copy of the
  runbook's section 3b step 1 does (section 6). *Done (decision 3dx).*
* P03 and P06 below it (decision 3dw): P17 needs code of P06 (the index lines) and of P03 (`DseSchemaLoadTest`), which
  the chain does not hold; like P16, it is cut once they are in its base (7.2.10). *Since the restack (decision 3dx)
  both are in the chain below it; P17 is cut on P16 (base `dse6/p16-access-controls`), which removes its join on P16,
  and merges after P00.*
* Restores what P15 and P16 left out for it (1.8, decision 3dx): the items listed under P15 for P17
  (`Dse6GuardsTest.noneModeIsUnchanged`, the non-core tests, the "NONE test" clause of the javadoc of the trie-version
  field) and under P16 for P17 (the javadoc and the `@Command` description of `CompatStatus`, the non-core lines of
  `CompatStatusTest`, the non-core calls and comments of `CassandraDaemon` and the in-JVM `Instance`). *Done.*
* As opened (draft PR #98, `HCD-608: [P17] DSE 6 compatibility: refusal of non-core DSE features`, label `dse6-split`,
  branch `dse6/p17-non-core` on `dse6/p16-access-controls`, one commit, `6e1d0ee6ef`, opened on 2026-10-30, decision
  3dx; three review rounds, clean): 18 files, +2 180/−29, of which 12 production files (+590/−17) and 6 test files
  (+1 590/−12). Beyond the plan:
  * the remedies for a DSE-only index aligned (the to-do of 3dt): the WARN of an unknown index class loaded as a no-op
    index in `DSE_6`, the warning of `NoopIndex` and the `NONE` refusal all say to drop the index on DSE before the
    upgrade; the `NONE` refusal ends "(a node in DSE_6 mode refuses a DSE Search index and loads any other
    as a no-op index)", where the plan kept "(the DSE_6 startup checks refuse it)";
  * the open item of 3ds closed on both sides: the message for unreadable node files says "restore them from the copy
    of the nodes directory made before the upgrade if they are damaged";
  * left out: `Dse6NonCoreTraces.nonCoreKeyspaceFeature`, which only the preflight's `SchemaInspector` uses, joins P23;
  * changed in review, on the integration branch too: a `solr.data` trace must be a directory; `printDseNonCoreTraces`
    private; javadocs without collection ids; the test name `NTS_IN_THE_LAB` now `NTS_SWITCHED_KEYSPACES`.
* Behaviour outside `DSE_6`: 1.2's row (decision 3dx).
* Gate as run, green (JDK 17): `Dse6NonCoreTracesTest` (17), `Dse6IndexClassesTest` (7), `DseSchemaLoadTest` (4),
  `CompatStatusTest` (16), `CustomIndexTest` (33), `SchemaTest` (5); in-JVM `Dse6GuardsTest` (8); checkstyle,
  checkstyle-test and `ant rat-check`. Merges after P00.
* On the integration branch: `c5f79d64e4` on `dse-to-cc5-split-fixes`, built on `703b9d6d6f`, which the integration
  branch fast-forwarded to.
* Texts and code left for later patches (1.8, decision 3dx): P23 (preflight, schema inspection),
  `Dse6NonCoreTraces.nonCoreKeyspaceFeature`; P20 (view data on the wire), the comment on the views at the startup
  calls of `CassandraDaemon` and `Instance` (the sibling rule of 1.8, with P16's part); P22 calls
  `Dse6NonCoreTraces.nonCore`, public for it. *P23's done (decision 3dy).*
* Restacked on the restacked P16 (decision 3dz): `bdc0f8c00e`, the same patch.
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2758`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.

### P18 — DSE 6 compatibility: internode TLS ports of DSE 6 peers

* Purpose: listen on `ssl_storage_port` for DSE 6 nodes and dial each DSE node on the port its release uses.
* Production: new `net/DseTlsPorts.java`; `net/InboundSockets.java`; `net/OutboundConnectionSettings.java`
  (`withLegacyPortIfNecessary`); `net/OutboundConnection.java` (the line that calls it);
  `conf/cassandra.yaml`, `conf/cassandra_latest.yaml` (the `legacy_ssl_storage_port_enabled` comment).
* Tests: `net/DseTlsPortsTest`, `test/distributed/…/test/Dse6InternodeTlsPortTest`.
* Depends on: P11 (`DseDialectVersions`, `DsePeers`, the outbound handshake hunks). Parallel with P12–P17.
* Gate: the tests above; `ConnectionTest`, in-JVM `InternodeEncryptionEnforcementTest`.
* As opened (draft PR #90, `HCD-608: [P18] DSE 6 compatibility: internode TLS ports of DSE 6 peers`, label
  `dse6-split`, branch `dse6/p18-tls-ports` on `dse6/p11-handshake`, a side branch, one commit, `7dd3453655`, opened on
  2026-10-29, decision 3dw; three review rounds): 9 files, +817/−3: the 6 production and configuration files as
  planned (+205/−3) and 3 test files (+612). Beyond the plan: the test
  `DseHandshakeTest.legacySslPortOnlyForPre40PeersInDse6Mode`, moved from P11 (P11's entry); C8 does not apply
  (`DseDialectVersions` no longer links to `DseTlsPorts`); nothing needs P12: without it the DSE version of a peer comes
  from the release stored for it in `system.peers`.
* Behaviour outside `DSE_6`: none (1.2's row, decision 3dw).
* An existing behaviour, not changed by P18, to ask the owner about as a follow-up (the PR body; 7.2.11): with optional
  encryption (`optional: true`, implied for `dc` and `rack`), the SSL fallback of `OutboundConnection` can retry a
  failed TLS connection without TLS. Against a DSE peer below 6.9.7 the retry reaches the TLS-only `ssl_storage_port`
  and fails; against the optional `storage_port` of a DSE 6.9.7 or later peer, or a peer whose version is not known,
  under `dc` or `rack` encryption, it can open a plain connection across data centers, as it can on P18's base. *The
  owner answered (a), documents only (7.1.28); not applied, since `optional: false` has no effect with `dc` or `rack`,
  and reopened (7.2.11, decision 3dx).* *Decided (decision 3dy, the owner: "7.2.11: b", 7.1.33): in `DSE_6`,
  `OutboundConnection` refuses the plain fallback towards a peer at a pre-4.0 or unknown version: a follow-up commit
  on P18's PR and on the integration branch, in progress.*
* Gate as run, green (JDK 17): `DseTlsPortsTest` (9), in-JVM `Dse6InternodeTlsPortTest` (1), `DseHandshakeTest` (43),
  `ConnectionTest` (11, run alone), in-JVM `InternodeEncryptionEnforcementTest` (7); checkstyle, checkstyle-test and
  `ant rat-check`. The unit tests ran with a copy of `test/conf` on relocated ports (`-Dtest.conf`), since
  `DseTlsPortsTest`, like `ConnectionTest`, binds the configured storage ports.
* On the integration branch: `5c5f10067d` on `dse-to-cc5-split-fixes` (the cleanups and the review fixes), built on
  `07c80efda5` (P12's), which the integration branch fast-forwarded to.
* Texts restored by later patches (1.8, decision 3dw): P22 (preflight tool), in the class javadoc of `DseTlsPorts`,
  "(the preflight tool lists them among the settings to carry)". *Done (decision 3dy).*
* Ported to origin (found when decision 3dw was recorded): `datastax/cassandra#2750`, draft, base
  `dse6/p11-handshake`, label `dse-to-hcd2`.
* The follow-up commit (decision 3dz; 7.2.11, the owner's "7.2.11: b", 7.1.33): `c840621f9c`, the second commit of PR
  #90, on 2026-10-30; the PR now has 11 files, +1 453/−6 (7 production files, +328/−6; 4 test files, +1 125), the
  follow-up itself 3 production files (+126/−6) and the new test `net/DseTlsFallbackTest` (+513). The origin port,
  #2750, carries the same head. On the integration branch: `a47965428c` on `dse-to-cc5-split-fixes`, built on
  `cdfe5b5737` (P20's follow-up), the integration branch fast-forwarded to it.
  * In `DSE_6`, when the configuration encrypts the connection to a peer (`OutboundConnectionSettings.withEncryption`:
    `internode_encryption: all`, and `dc` or `rack` towards another data center or rack) and the peer is not known at
    messaging version 4.0 or later, the SSL fallback strategy `NO_SSL` is replaced by `SERVER_CONFIG`, the configured
    TLS connection, in messaging (`OutboundConnection`), and is not tried in streaming
    (`NettyStreamingConnectionFactory`); the encrypted strategies (`SERVER_CONFIG`, `MTLS`, `SSL`) are kept
    (`DseTlsPorts.sslFallback`). A peer counts as known at 4.0 or later only when the attempt connects at 4.0 or later,
    the connection's versions or the node's know it, and neither knows it at a pre-4.0 version; a DSE version gossiped
    by a DSE node (256 or more) counts as the dialect, and the node's versions are read because the connection's are a
    copy taken when it was created.
  * The refusal is logged at WARN once per peer for the life of the process: "DSE 6 compatibility mode: refusing the
    unencrypted fallback of the internode connections to <peer>: internode_encryption (<setting>) encrypts the
    connections to this peer and <reason>, so a failed TLS connection is not retried in plain text: the connections to
    it keep failing while the peer does not accept TLS on port <port>; check the peer's internode_encryption and
    ssl_storage_port, and the certificates and truststores of both nodes", the reason being "its messaging version is
    not known yet (it may be a DSE 6 node)" or "it is at messaging version <n>, below 4.0 (DSE 6 nodes are at 11)". A
    peer that accepts only plain text is never reached: messaging retries it with TLS, with the usual delays and failure
    lines, and a streaming connection to it fails. A peer known at 4.0 or later (HCD 1.2 outside the dialect, nodes of
    this software), an unencrypted connection (`none`, or `dc` and `rack` within the data center or rack) and mode
    `NONE` keep the upstream fallback.
  * Beyond the owner's decision, which named `OutboundConnection`: the refusal also covers streaming connections, at
    the reviewer's suggestion. Kept, decided by the owner on 2026-10-30 (7.2.21, 7.1.41), no code change: no streaming
    with a DSE 6 node works with this software anyway, so the refusal costs nothing there, and towards a peer of unknown
    version it keeps data from being streamed unencrypted to another data center or rack.
  * Behaviour outside `DSE_6`: none (1.2's row).
  * Gate as run, green (JDK 17): `DseTlsFallbackTest` (new: the decision in both modes for every `internode_encryption`
    and `optional` setting, towards peers in the local rack, another rack and another data center, for every way the
    connection's and the node's versions know the peer; the strategies and the WARN once per peer; through real sockets
    against a node that accepts only plain text, messaging and streaming), `DseTlsPortsTest`, in-JVM
    `Dse6InternodeTlsPortTest`, `DseHandshakeTest`, `ConnectionTest`, in-JVM `InternodeEncryptionEnforcementTest`;
    checkstyle, checkstyle-test and `ant rat-check`.
  * The runbook's section 1 ("Internode TLS: no plain-text retry towards DSE nodes"), appendix A.9 and `SECURITY.md`
    section 4 describe it (decision 3dz).

### P19 — DSE 6 compatibility: batchlog and Paxos state stored by DSE

* Purpose: replay the batches and read the Paxos rows DSE stored at its own messaging versions.
* Production: `batchlog/BatchlogManager.java`, `service/paxos/uncommitted/PaxosRows.java`, `db/SystemKeyspace.java`,
  `db/partitions/PartitionUpdate.java` (`isEmpty(ByteBuffer, Flag, DecoratedKey, int)`).
* Tests: `batchlog/DseBatchlogReplayTest`, `batchlog/BatchlogManagerInterceptorTest`,
  `service/paxos/uncommitted/DsePaxosRowsTest`, `dsecompat/DseBatchlogStateTest`, `DsePaxosStateTest`,
  `MixedModeDseBatchlogTest`, `MixedModePaxosV1Test`.
* Depends on: P02 (`DseCompat` stored versions), P10 (mutations decoded at 11), P13 (mixed tests).
* Gate: the tests above; `BatchlogManagerTest`, `PaxosRowsTest`.
* Note: `BatchlogManager` is the one file with a textual conflict with `origin/main-5.0` (DB-1314, `1144368d67`); it is
  resolved once on the integration branch before the patches are cut (section 4), so this patch starts from the
  resolved file (risk 7.3.4).
* Takes from P13 (decision 3dw): `MixedModeDseBatchlogTest` and `DseBatchlogStateTest` and the fixture schema (P13's
  entry, to check when P19 is cut). In progress (section 8). *Checked (decision 3dx): both use P13's helper
  `fixtureSchema(version, rf)`, on both sides.*
* As opened (draft PR #93, `HCD-608: [P19] DSE 6 compatibility: batchlog and Paxos state stored by DSE`, label
  `dse6-split`, branch `dse6/p19-batchlog-paxos`, one commit, opened on 2026-10-29 as `4826faa3fc` on the earlier P13,
  decision 3dx; four review rounds, clean: no batch lost or replayed twice, no Paxos row misread, in either mode;
  restacked on P13 at `fa38d73192` as `dc096521d7`, the same patch, its commit message tidied): 11 files, +2 781/−29, of
  which 4 production files (+343/−29) and 7 test files (+2 438), as planned. Beyond the plan:
  * left out: `DsePaxosStateTest` runs no repair in `DSE_6` (the refusal of repair is P15's); `PartitionUpdate.forPeer`
    is P20's;
  * changed in review, on the integration branch too: the ERRORs of kept batches capped at 10, then one ERROR saying so,
    then DEBUG lines; a version read leniently (an empty value is no version); the advice on when to repair only in
    `DSE_6`; `PaxosRows.getAccepted(Row, long, long)` kept for the projects built on this code; the Paxos error says
    "for a round with a serial consistency"; tests of versions 256 and 512, of a table unknown before 4.0, of an unknown
    column, of an `AssertionError` injected with Byteman with a failing check of the kept batch (`DseBatchlogReplayTest`
    under `BMUnitRunner`), of an empty version, and `unknownDseVersionIsRefused` in both modes; the keyspace of the
    tests `lab_6926` renamed `dse_6926`.
* Behaviour outside `DSE_6`: 1.2's row (decision 3dx): DSE's rows are read in every mode; visible without the mode only
  for rows that already failed.
* Gate as run, green (JDK 17): `DseBatchlogReplayTest` (17), `BatchlogManagerInterceptorTest` (8), `DsePaxosRowsTest`
  (17), `BatchlogManagerTest` (9), `PaxosRowsTest` (2); in-JVM `DseBatchlogStateTest` (2), `DsePaxosStateTest` (3),
  `MixedModeDseBatchlogTest` (1), `MixedModePaxosV1Test` (1); after the restack `ant test-jvm-dtest-dse`, every class
  (16, two skipped by `@Ignore`); checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `e19fe7d865` on `dse-to-cc5-split-fixes`, built on `3161511b97` (the merge of 3dw's
  documents), which the integration branch fast-forwarded to.
* Texts left out for the sibling P15 (1.8, decision 3dx; P15 is not below P19, and the two touch no common file):
  whichever of P15 and P19 merges second restores them in a follow-up commit: in `BatchlogManager`, ": repair is
  refused while it is in progress" in the ending of `DSE_6`, with the text `DseBatchlogReplayTest` expects; in
  `DsePaxosStateTest` the assertions of the repair refusal in `DSE_6`, with its javadoc and comments; the guard comments
  ("the mode freezes it") of `DseBatchlogStateTest` and `DsePaxosStateTest`; in `DsePaxosRowsTest`, ": DSE_6 refuses DDL
  and import". Listed under P15 too. *Confirmed by the completeness check of decision 3dy (section 5): five files,
  `BatchlogManager`, `DseBatchlogReplayTest`, `DseBatchlogStateTest`, `DsePaxosStateTest` (with the import of
  `NodeToolResult`) and `DsePaxosRowsTest`, whichever of P15 and P19 merges second.*
* A question for the owner from P19's work, on the advice of a kept batch that writes to a view (decision 3dx): "repair
  the tables it writes to" may not suit a view; change it in P19 or in P20? Asked as Q1 of the expanded questions, the
  owner: "b" (7.1.27): P20 rewords it (P20's entry).
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2753`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.

### P20 — DSE 6 compatibility: materialized view data exchanged with DSE 6 peers

* Purpose: translate the hidden column of DSE views in reads, responses, digests and mutations at version 11.
* Production: new `db/view/DseViewWireFormat.java`; the view hunks of `db/filter/ColumnFilter.java`
  (`dseColumnFilter`, `with/withoutDseViewHiddenColumn`), `db/ReadCommand.java`, `db/ReadResponse.java`,
  `db/SerializationHeader.java` (`deserializeForMessaging`), `db/Columns.java`, `db/partitions/PartitionUpdate.java`
  (`forPeer`), `db/filter/RowFilter.java` (refusal), `db/rows/UnfilteredRowIteratorSerializer.java`,
  `db/partitions/UnfilteredPartitionIterators.java` (`keepDseViewHiddenCells`).
* Tests: `db/view/DseViewWireFormatTest`, `ColumnFilterTest` (view methods), `dsecompat/MixedModeMaterializedViewTest`,
  the `hidden_columns` lines of `DseDialectTestBase`.
* Depends on: P07 (catalog), P10 (pre-4.0 serializers), P13.
* Gate: the tests above; `ColumnFilterTest`, `ReadCommandTest`, `ReadResponseTest`, `cql3/ViewTest`.
* Restores what P07 left out for it (1.8, decision 3du): the texts of the view data exchanged with DSE 6 nodes, listed
  under P07 (`SerializationHeader`, `UnfilteredSerializer` with its condition `else if (header.isForSSTable())`,
  `DseViewHiddenColumns`, `DseViewHiddenColumnCatalog` with its two startup refusals and its log lines, the comments
  of `CassandraDaemon` and of the in-JVM `Instance`, and the tests that assert them, with the name
  `startupRefusesTheViewsWhoseDataCannotBeExchanged`). On the integration branch `DseViewWireFormatTest` keeps
  `aCatalogThatCannotBeReadRefusesTheViewData`, the wire part of a method P07 moved to `DseViewHiddenColumnCatalogTest`.
* Adds what P10 left out for it (decision 3dv): the pre-4.0 hunk of `ReadResponse` with
  `DseViewWireFormat.columnFilterFor`, and the `dseViewHiddenColumns` argument of `ColumnFilter`'s deserialization of
  the columns (P10's entry).
* Restores what P13 left out for it (1.8, decision 3dw): the `hidden_columns` lines of `DseDialectTestBase` (the
  tests above), as the integration branch has them: the clause of the class javadoc, `createDseHiddenColumnsDirectory`,
  its call and its imports.
* Blocked (decision 3dw; 7.2.10): P20 needs P07's catalog (`DseViewHiddenColumnCatalog`, `DseViewHiddenColumns`),
  which its base P13 does not hold, P07 being on P02, not on the chain. It cannot be cut on P13 until P07 is merged into
  `main-5.0` and the chain is rebased on it, or P07 is restacked into the chain below P13; 7.2.10 has both options and
  the recommendation. *Unblocked (decision 3dx): the owner chose the restack (7.2.10: (b)); P07 is below P13.*
* Base P19, not P13 (decision 3dx; decided while the patches were being prepared, not by the owner, who can overrule
  it): the new code the owner asked for (Q1 (b), below) changes the ERROR of a kept batch that P19 adds in
  `BatchlogManager`.
* New code (decision 3dx; the owner, on Q1 of the expanded questions: "b", 7.1.27), in the patch and on the integration
  branch alike: the ERROR of a kept DSE batch whose first table of a mutation is a materialized view advises, in every
  mode, "repair the base table <ks.table> of view <ks.view>, which restores the view rows only where the replicas of the
  base table differ, or rebuild the view (drop it and create it again, with materialized_views_enabled: true), which
  restores all of them", followed in `DSE_6` by P19's timing " (once the DSE 6 upgrade is finished)"; "repair the other
  tables it writes to" for the rest.
* As opened (draft PR #96, `HCD-608: [P20] DSE 6 compatibility: materialized view data exchanged with DSE 6 peers`,
  label `dse6-split`, branch `dse6/p20-view-wire` on `dse6/p19-batchlog-paxos`, one commit, `7255ad8d9e`, opened on
  2026-10-29, decision 3dx; two review rounds): 25 files, of which 15 production files (+785/−67) and 10 test files
  (+1 457/−22). Beyond the plan:
  * `ColumnFilterTest` gets a new view method, `dseViewHiddenColumnFilters` (the integration branch had none);
    `BatchlogManager` (`describeRepair`) and `DseBatchlogReplayTest` for the new code;
    `db/rows/UnfilteredSerializer.java`, `DseViewHiddenColumns`, `DseViewHiddenColumnCatalog` (`REFUSED_VIEW` made
    public), `CassandraDaemon` and the in-JVM `Instance` for P07's restores, with `Dse6ViewStartupTest` and the view
    tests;
  * the null check of `restoreDdlFreeze` in the four view test classes (P07's open item, closed), on the integration
    branch too;
  * not translated, documented in `DseViewWireFormat`: the view mutations DSE stored on its own disk before the upgrade
    (its batchlog and its hints), decoded at DSE's own messaging version, name the hidden column: such a batch is kept
    as undecodable, with the ERROR above, and such a hint is dropped by the hints conversion and counted among the hints
    of an unknown column (7.2.14). *Translated since P26 (decision 3dz), when the translation is certain.*
* Behaviour outside `DSE_6`: 1.2's row (decision 3dx): only the wording of the view-batch ERROR.
* Gate as run, green (JDK 17): `DseViewWireFormatTest` (14), `DseBatchlogReplayTest` (20),
  `DseViewHiddenColumnCatalogTest` (7), `DseViewUpdatesFixtureTest` (6), `DseViewHiddenColumnsTest` (10),
  `ColumnFilterTest` (24), `ReadCommandTest` (24), `ReadResponseTest` (8), `SerializationHeaderTest` (5),
  `UnfilteredSerializerTest` (4), `BatchlogManagerTest` (9), `PartitionUpdateTest` (3), `cql3.ViewTest` (22); in-JVM
  `MixedModeMaterializedViewTest` (1), `Dse6ViewStartupTest` (1); checkstyle, checkstyle-test and `ant rat-check`.
  Merges after P00. The HCD 1.2 jar of the restack's worktree could not be used (`ClassNotFoundException` of
  `MessagingService`): the in-JVM run used a `build/dtest-4.0.11.0.jar` built by the script in the worktree.
* On the integration branch: `1751a64229` on `dse-to-cc5-split-fixes`, built on `9bdd59de4d` (P15's), which the
  integration branch fast-forwarded to.
* Texts restored by the sibling rule of 1.8 (decision 3dx), by whichever of the two patches merges second: with P15,
  the freeze clause of the javadoc of `DseViewHiddenColumnCatalog` (P15 and P20 extend the same sentence, so their
  branches conflict there when merged: the integration branch's wording), the comment on `allowDdl` and the switch of
  the mode to `NONE` around `importInto` in `DseViewWireFormatTest`, and P15's longer repair suffix in the ERROR of a
  kept batch; with P16, the comment on the views at the startup calls of `CassandraDaemon` and `Instance`. *As the
  completeness check of decision 3dy found it (section 5): with P15, `DseViewWireFormatTest` (the comment on `allowDdl`
  and the switch around the import), whichever of P15 and P20 merges second, and the conflict on the sentence of
  `DseViewHiddenColumnCatalog`; P15's longer repair suffix is in `BatchlogManager`, P19's file, restored with P15 and
  P19's pair; with P16, nothing left: the comments of `CassandraDaemon` and `Instance` merge without a difference.*
* Questions for the owner from P20's work (decision 3dx): add "or repair the view" to the advice (a repair of the base
  table finds no difference when the base write reached every base replica; 7.2.13); translate the view mutations DSE
  stored on its own disk (7.2.14).
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2756`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.
* The owner's answers on P20's questions (decision 3dy): "7.2.13: yes", "or repair the view" added to the advice, in a
  follow-up commit on this PR and on the integration branch, in progress (7.1.34); "7.2.14: translate as a follow-up",
  P26 (7.1.35).
* The follow-up commit (decision 3dz; 7.2.13): `8bce824c5b`, the second commit of PR #96, on 2026-10-30; the PR now
  has 25 files, +2 249/−89 (15 production files, +791/−67; 10 test files, +1 458/−22), the follow-up itself
  `BatchlogManager` (`describeRepair` and its javadoc, +13/−7) and `DseBatchlogReplayTest` (+12/−11, its two tests of a
  kept batch of a view renamed after the repair of the view). The advice for a view, in every mode: "repair the view
  <ks.view> on every node (the view replicas that miss its updates are usually other nodes), which restores the lost
  view rows that another replica of the view holds, or repair its base table <ks.table>, which restores the lost view
  rows only where the replicas of the base table differ, or rebuild the view (drop it and create it again, with
  materialized_views_enabled: true), which restores all the view rows", followed in `DSE_6` by P19's " (once the DSE 6
  upgrade is finished)" (on the integration branch P15's longer suffix, " (once the DSE 6 upgrade is finished: repair
  is refused while it is in progress)", by the sibling rule). The batchlog holds the view updates a base replica sends
  to its paired view replica, usually another node: hence the repair of the view on every node, first; the advice for
  a batch that writes to no view is unchanged. On the integration branch: `cdfe5b5737` on `dse-to-cc5-split-fixes`,
  built on `a534eda18a` (the merge of 3dy's documents), the integration branch fast-forwarded to it. The runbook's
  section 6 and its reference quote it (decision 3dz).

### P21 — DSE 6 compatibility: mixed-cluster tests with two data centers

* Purpose: the two-DC in-JVM tests, which span every feature.
* Files: `dsecompat/MixedModeMultiDcAccessControlTest`, `…BatchlogCounterTest`, `…EachQuorumTest`, `…PaxosTest`,
  `…PlacementTest`, `…ReadRepairTest`, `…ViewTest`.
* Depends on: P13 (`TwoDataCenters`), P14–P20 merged. Test-only, like P00 and P01.
* Gate: the classes above with `ant test-jvm-dtest-dse`.
* Cleanup: C6 (`MixedModeMultiDcAccessControlTest`).
* Its base (decision 3dx): P21 needs both branches of P13, P16 and P17 (`MixedModeMultiDcAccessControlTest`) and P20
  (`MixedModeMultiDcViewTest`), and no single branch of the chain holds both. Proposed to the owner (7.2.17): open it on
  the preview branch, like P22 to P25, now that P17 is in it; or wait until one of the two branches is merged into
  `main-5.0`.
* Restores what P16 left out for it (1.8, decision 3dx): the integration branch's wording of
  `MixedModeMultiDcAccessControlTest` (P16's port changed it there: no reference to the runbook, "at least 0").
  *Done (decision 3dy).*
* As opened (draft PR #103, `HCD-608: [P21] DSE 6 compatibility: mixed-cluster tests with two data centers`, label
  `dse6-split`, branch `dse6/p21-multi-dc-tests`, where the plan said `dse6/p21-two-dc-tests`, on the preview branch at
  `f228cb324a`, one commit, `9d13ffbccc`, opened on 2026-10-30, decision 3dy; two review rounds, clean): 7 test files,
  +1 528, no production, build or configuration file, the seven classes planned. Its base is the preview branch, as
  7.2.17 recommends: decided while the patches were being prepared, then by the owner ("7.2.17: yes", decision 3dy,
  7.1.38). Changed in review, on the integration branch too: the comments no longer
  cite plan or collection ids, stages, the lab or the project's branch, the facts they stated kept; no string literal
  cites the runbook.
* Behaviour outside `DSE_6`: none (1.2's row): test-only.
* Gate as run, green (JDK 17): `ant test-jvm-dtest-dse` on the seven classes (8 tests); checkstyle-test and
  `ant rat-check`.
* On the integration branch: `612b479b15` on `dse-to-cc5-split-fixes` (the comments of the two-DC tests), built on
  `ed17b13c51` (P25's), which the integration branch fast-forwarded to, mirrored to the IBM remote. P21's seven classes
  equal the integration branch's.
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2763`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.

### P22 — DSE 6 compatibility: preflight tool, node inspection

* Purpose: `tools/bin/dsepreflight` on a DSE 6.8/6.9 node: read-only inspection of the configuration, nodes files,
  data, commit log, hints, metadata directory and live state, with the report and the upgrade path.
* Production: new `tools/dsepreflight/DsePreflight.java` (node mode), `NodeInspector.java` (without the
  `SchemaInspector` uses), `NodeLayout.java`, `NodeReport.java`, `LiveState.java`, `Finding.java`,
  `DseTableReader.java`; new `nodes/DseNodesFiles.java`, `nodes/DseNodeRecord.java` (only the tool uses them);
  `tools/bin/dsepreflight`; `config/CassandraRelevantEnv.java` (`DSE_HOME`).
* Tests: `nodes/DseNodesFilesTest`, `tools/dsepreflight/DseNodeFixture`, `DsePreflightTest` (node methods),
  `DsePreflightToolTest`.
* Depends on: in code `InternodeCompatibilityMode`, `DseCompat` (P02), `DsePeersRecord`, `DseUpgradeMarker` (P05),
  `Dse6SaiVersionPin` (P09), `Dse6NonCoreTraces` (P17), `CC4UpgradeNodesPersistence` (P04). Base `main-5.0` once the
  server patches are merged. *Until then, base the preview branch `dse-to-hcd-server-side-preview` (decision 3dx; the
  owner: "we need some dse-to-hcd-server-side-preview branch so that you can send the preflight tool PR against it",
  7.1.26), on both repositories, now that P17 is in it; P23 to P25 stack on P22 as planned (section 4).*
* Gate: the tests above; `DsePreflightTest.noTextOfTheToolHoldsAPlanDecisionId`.
* Cleanup: C4, C6 (the upgrade steps, `upgrade_steps`), C7 (`pre-hcd-` in the disk-space finding and the snapshot step).
* Restores what P06 left out for it (1.8, decision 3dt): "for the DSE 6 preflight inspection" in three javadocs of
  `CassandraAuthorizer` (P06: "for a caller that reads DSE's rows itself"); the class javadoc of
  `CassandraAuthorizerDseNamesTest`. So P22 touches `auth/CassandraAuthorizer.java` and
  `CassandraAuthorizerDseNamesTest` (texts only). *Moved to P23 (decision 3dy): only P23's schema inspection calls
  those methods; P23 restores them, and P22 touches neither file.*
* Restores nothing of P07 (decision 3dv): the SAI property of the in-JVM `Dse6ViewStartupTest`, planned here by 3du,
  is set by P07 itself (P07's third commit; 7.2.8, decided: (c)). Proposed to the owner (7.2.9, decision 3dw): P22
  restores P15's items of P07 (the schema freeze in `DseViewHiddenColumnCatalog` and the view tests) unless P16 or P15
  can. *Obsolete (decision 3dx): P15 restores them after the restack (7.2.9: (b)).*
* After P16 (decision 3dx): P16 carries P06's wording of the three javadocs of `CassandraAuthorizer` ("for a caller
  that reads DSE's rows itself"), so P22's restore of P06 above is unchanged; P16 keeps
  `Dse6AccessControlCheck.permissionsEntry` public, which the preflight's `SchemaInspector` (P23) calls.
* Restores what P18 left out for it (1.8, decision 3dw): in the class javadoc of `DseTlsPorts`, "(the preflight tool
  lists them among the settings to carry)". So P22 also touches `net/DseTlsPorts.java` (texts only). *Done (decision
  3dy).*
* New code (decision 3dv; 7.2.7's option (b), which the owner chose: "Approve + add the check", 7.1.22): a finding of
  the node inspection when DSE's `cassandra.yaml` sets `hints_compression` (HCD 2.0 cannot convert a compressed DSE
  hints file; the runbook's section 1 checks it by hand meanwhile), in the patch and on the integration branch
  (`dse-to-cc5-split-fixes`) alike, with its test and a row of `PREFLIGHT.md`, the row of section 6 then going. Whether
  it blocks or warns is P22's to settle, and its PR body says so for the owner. *Approved (decision 3dx; the owner, on
  Q4 of the expanded questions: "a", 7.1.30). Whether it blocks was not answered in so many words; the recommendation
  was to block: P22 makes it blocking and its PR body asks the owner to confirm.* *Done (decision 3dy), wider than
  approved (the next item).*
* As opened (draft PR #99, `HCD-608: [P22] DSE 6 compatibility: preflight tool, node inspection`, label `dse6-split`,
  branch `dse6/p22-preflight-node` on the preview branch at `f228cb324a`, one commit, `ba13ced3d3`, opened on
  2026-10-30, decision 3dy; three review rounds, clean, read-only behaviour and secrets checked): 17 files, +5 983/−3,
  of which 12 production files (+3 539/−3; `NodeInspector` 2 029) and 5 test files (+2 444). Beyond the plan:
  * moved to P23: the three javadocs of `CassandraAuthorizer` and the class javadoc of
    `CassandraAuthorizerDseNamesTest` (P06's restore planned here: only the schema inspection of P23 calls those
    methods), so P22 touches neither file;
  * `DseTableReader` cut to what P22 uses (the names of the table directories and the table described from the sstable
    headers, for the test fixture): the reading of rows joins P23, the read of a snapshot, `readSSTable` and
    `isTableDirectoryName` join P25; `DseNodeFixture` cut likewise (`writeRows`, `deletePartitions`, `write` join P23);
  * a new test helper, `test/unit/org/apache/cassandra/hints/HintsDescriptorBytes.java` (it serializes a real
    `HintsDescriptor`, for the header check below); a new test, `rowLevelAccessControlInDseYamlBlocks`, on both sides;
    the tests read the JSON reports with `JsonUtils` (`ClusterAggregate.READER` is P24's);
  * nothing of P07's view tests (the restore proposed for P22 by 7.2.9 is moot: P15 made it);
  * new code, on both sides: `HINTS_COMPRESSION`, blocking, when DSE's `cassandra.yaml` sets `hints_compression` and
    also, at the reviewer's request and beyond what the owner approved, when a DSE hints file still on the node records
    parameters (a compression or an encryption) in its header, the message naming each file with the names of its
    parameters, never their values, so that a run after the key is removed shows whether the files written before are
    gone; `HINTS_UNREADABLE`, a warning, for a DSE hints file whose header cannot be read; the `Hints` step names
    `HINTS_COMPRESSION`. Both questions were the owner's: blocking rather than a warning (7.1.30), and the check of the
    headers (7.2.19); the owner, "P22: block": both kept (7.1.40);
  * the cleanups: C1; C4 (`theDse6865LabNodeIsReadyAndLeftUntouched` renamed
    `theDse6865FixtureNodeIsReadyAndLeftUntouched`); C6 (no runbook, section or `SECURITY.md` reference in a runtime
    text of the tool; the upgrade steps labelled, `Snapshot: …` for `Section 3b, step 1 (snapshot): …`; the heading
    `Upgrade steps for this node`; the JSON key `upgrade_steps`, `NodeReport.FORMAT_VERSION` still 1); C7
    (`pre-hcd-<timestamp>` in the disk-space finding and the snapshot step). The fixes leave the texts the lab reads as
    they were on the integration branch (the help lines of `--paxos-rollback` and `--paxos-dir`, the `DSE_RELEASE`
    note, `Result:`, `Reports read:`).
* Behaviour outside `DSE_6`: none in the server, in any mode (1.2's row): a `CassandraRelevantEnv` constant and a
  javadoc. The tool is offline and read-only: files opened for reading, directories listed, no sstable opened, the
  read-only `nodetool` commands each with a time limit, the `--json` report the only file written, through a new
  temporary file; no secret printed (the TLS keys named, never their passwords; no excerpt of a YAML syntax error;
  `-pwf <file>` advised for `nodetool`); the script runs with the jars and configuration of its own installation,
  whatever the environment of the DSE node says.
* Gate as run, green (JDK 17): `DsePreflightTest` (66, `noTextOfTheToolHoldsAPlanDecisionId` among them),
  `DsePreflightToolTest` (2), `DseNodesFilesTest` (6), `DseTlsPortsTest` (9), `CassandraAuthorizerDseNamesTest` (3, a
  regression run: P22 no longer touches the class); `ant artifacts`, the binary tarball holding
  `tools/bin/dsepreflight`, whose `--help` runs from the unpacked tarball; checkstyle, checkstyle-test and
  `ant rat-check`.
* On the integration branch: `d040ecca9f` on `dse-to-cc5-split-fixes` (the cleanups, the review fixes and the check of
  the hints compression), built on `4a6152399d` (the merge of 3dx's documents), which the integration branch
  fast-forwarded to, mirrored to the IBM remote.
* Texts and code left for later patches (1.8, decision 3dy), restored by each (done, decision 3dy):
  * P23 (schema inspection): in `NodeInspector` the block that creates and reads the schema inspection, the
    `SSTABLES_ONLY` note, `partitioner()`, `authorizationEnabled()`, `dsefsKeyspace()`, the `Materialized views` step,
    `RESTRICT` in the `Security` step and the schema's codes in the `DSE core only` step; `NodeReport.AccessControls`
    (`access_controls`); the quieting of `StatsMetadata`'s warnings in `DsePreflight`; the class javadoc and the row
    reading of `DseTableReader`; the javadocs of `CassandraAuthorizer` and of `CassandraAuthorizerDseNamesTest`;
    `DseNodeFixture.writeRows`, `deletePartitions` and `write`; the schema versions of `DsePreflightTest`'s tests
    (`theDse6865FixtureNodeIsReadyAndLeftUntouched`, `tieredStorageBlocks`, `encryptedTablesBlock`,
    `filesTheToolCannotReadBlock`, the tests of a node's directory, `anSSTableBeingWrittenIsNoFinding`,
    `anEmptyDseYamlIsReadNotUnreadable`) and of `DsePreflightToolTest` (the schema assertions, `OPTIONAL_THREADS`, the
    remark on the trie format);
  * P24 (cluster aggregate): the aggregate's sentence of the `Preflight` step and its wording in the step of DSE's
    legacy TLS port; the javadoc of `cannotRead`; `DEFAULT_STORAGE_PORT`; `NodeReport.AGGREGATE`, the javadocs of the
    report kind and of the class; in `DsePreflight` the aggregate's usage line, misuse, `printAggregate` and exit codes,
    with `wrongUsageExitsWithTwo`; `run` and `assertNoPlanDecisionIds` of the tests widened;
  * P25 (Paxos rollback): the mode, its options, help and exit codes; the sentence of the script's header;
    `sstablesIn` package-private; the guard against document references in `noTextOfTheToolHoldsAPlanDecisionId`.
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2759`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.
* Amended and rebased (decision 3dz): `180569f3ab`, one commit on the rebuilt preview branch at `a7b7c2fcf5`, 17
  files, +6 012/−3: the remedy of `HINTS_COMPRESSION` names `system_info_encryption` with `hints_compression`, the
  restart and the key kept in place, and `HINTS_UNREADABLE` and the step `Hints:` say "compressed or encrypted"
  (7.2.19); on the integration branch `2b49cfe285`, built on `c033c63435`, the integration branch fast-forwarded to it.
  The tool's `TDE_COMMITLOG` and `TDE_TABLE` texts: 7.2.22, done (below).
* Follow-up commit (7.2.22, decided by the owner, 7.1.42): `d99b74159b`, on `180569f3ab`, with the subject of the PR's
  commit; texts and their tests only, no detection added. Read in the code of DSE 6.8.65 and 6.9.26 (in review): while
  `dse.yaml` enables `system_info_encryption`, DSE encrypts the tables `system.batches`, `system.paxos`,
  `system_backups.backup_stores` and `system_backups.backup_configurations` (the only callers of
  `CompressionParams.forSystemTables`), and at its start sets its encrypting compressor as the compression of its commit
  log and of its hints files, and encrypts its saved caches; `transparent_data_encryption_options` encrypts the commit
  log and adds nothing to a hints file's header (`HintsService.createDescriptorParams` writes `compression` only).
  `TDE_COMMITLOG` speaks of the commit log only, and its remedy keeps the keystore in place for the restart's replay;
  `TDE_TABLE` from `system_info_encryption` names the four tables, the commit log, the saved caches and the hints files,
  and its remedy gives the order: `enabled: false` in `dse.yaml`; a restart of DSE on every node with the system key in
  place (it replays the older segments); `nodetool upgradesstables -a system batches paxos` and `nodetool
  upgradesstables -a system_backups` on every node, which the tool does not check; the system key kept until the
  rewrite is done and the older hints files are delivered; all before the first node is upgraded. The remedy of
  `HINTS_COMPRESSION` on the key ends "(this tool names the compressed or encrypted files left)", still naming
  `hints_compression` only; that on the files' headers names the system key and, if `system_info_encryption` was
  enabled, the rewrite of the four tables. New constants `NodeInspector.SYSTEM_INFO_ENCRYPTED_TABLES` and
  `SYSTEM_INFO_REWRITE`; `DsePreflightTest` asserts the texts whole, and an encrypted hints file left with the setting
  off (`HINTS_COMPRESSION` only) and on (with `TDE_TABLE`). Five review rounds. Deferred, as new detection: the headers
  of commit log segments left encrypted and the sstables of the four tables. P23 to P25 rebased on it (`4500dfd9af`,
  `86155e3946`, `9c3ecca631`; the same patches, P23's test `encryptedTablesBlock` asserting the new texts); for the
  integration branch, `57a86d1e49` on `dse-to-cc5-split-fixes`, built on the integration branch at `f8502591f8`, which
  fast-forwarded to it, then merged with `97a74f49e7` as `e3750a9afb`; it replaces `ccfdbce99b`, made on `2b49cfe285`
  (the same patch and the same code tree as there, where it was tested).
* Second follow-up commit (2026-10-30, from the local run L06; texts only, no detection added, as the owner asked: "keep
  TDE work small"): `b580893480`, on `671bbffd3d`, with the subject of the PR's commit. The remedies of `TDE_TABLE`
  (from `system_info_encryption`) and of `HINTS_COMPRESSION` (on the files' headers) asked to keep "the system key";
  they now ask to keep "the whole directory that system_key_directory names in dse.yaml (by default /etc/dse/conf), its
  system/system_table_keytab included," and end with "without the original system/system_table_keytab of that directory,
  DSE cannot read what it encrypted before (DSE 6.8.65, started without it, made a new one with no warning, failed on
  its encrypted hints files and, under disk_failure_policy: stop, stopped serving)" (in `HINTS_COMPRESSION`, "for
  encrypted files, …"): in L06, DSE 6.8.65 started with the directory moved aside wrote a new keytab with no WARN, then
  `Failed to dispatch hints file …: file is corrupted` (`BadPaddingException`) and stopped its native transport and
  gossip; with only `system_key` back it exited at its start. New constants `SYSTEM_KEY_DIRECTORY`, `SYSTEM_KEY_LOSS`
  and the list `SYSTEM_INFO_ENCRYPTED_TABLE_NAMES`, sorted (the texts now name `backup_configurations` before
  `backup_stores`), from which `SYSTEM_INFO_ENCRYPTED_TABLES` is built (P23 uses it); the comments on DSE's `nodetool`
  say DSE 6.9.26 lacks `listpendinghints` too (L06); `SYSTEM_INFO_KEEP_UNTIL`, the end of `TDE_TABLE`'s remedy, shared
  with P23's new finding; new test `systemInfoEncryptedTablesAreSortedAndNamed`. Five review rounds. Gate, green (JDK
  17): `DsePreflightTest` (67), checkstyle, checkstyle-test. P23 to P25 rebased on it. For the integration branch, with
  P23's follow-up: `02dfb47dcb` on `dse-to-cc5-split-fixes`, built on the integration branch at `bc3b853ec8` (its tip
  when the commit was made, after the removal of the chronological log), so that it fast-forwards. Decided by the owner
  (7.1.43).

### P23 — DSE 6 compatibility: preflight tool, schema inspection

* Production: new `tools/dsepreflight/SchemaInspector.java`; the `NodeInspector` lines that create and read it (the
  `schema` field, the summary, the views step); `schema/SchemaKeyspace.java` (`createTableParamsFromRow` public);
  `service/Dse6NonCoreTraces.java` (`nonCoreKeyspaceFeature`, which P17 leaves out, decision 3dx).
* Tests: `DsePreflightTest` (schema, views, access-control, non-core methods).
* Depends on: P22; `Dse6AccessControlCheck` (P16), `CassandraAuthorizer` (P06), `DseViewHiddenColumnCatalog` and
  `DseViewHiddenColumns` (P07), `Dse6NonCoreTraces` (P17).
* Cleanup: C6.
* Restores what P07 left out for it (1.8, decision 3du): the clause of the javadoc of
  `DseViewHiddenColumns.requiredHiddenColumn` (the form for a view and a base table given) on the DSE 6 preflight
  inspection, which builds them from DSE's `system_schema` rows, offline. So P23 touches
  `db/view/DseViewHiddenColumns.java` (texts only). *Done (decision 3dy).*
* As opened (draft PR #100, `HCD-608: [P23] DSE 6 compatibility: preflight tool, schema inspection`, label
  `dse6-split`, branch `dse6/p23-preflight-schema` on `dse6/p22-preflight-node` at `ba13ced3d3`, one commit,
  `49e59dc403`, opened on 2026-10-30, decision 3dy; four review rounds, clean: read-only, no secret, `system_auth.roles`
  never read, names escaped): 13 files, of which 9 production files (+1 205/−28; `SchemaInspector` 930) and 4 test
  files (+766/−25). Beyond the plan:
  * more files, the restores of P22 (P22's entry): `NodeReport` (`access_controls`: `authorization_enabled`, read by
    the aggregate of P24, and `role_permissions_rows`), `DsePreflight` (the quieting of `StatsMetadata`'s warnings),
    `DseTableReader` (the reading of rows: committed transactions only, trie formats only, opened offline without
    validation, merged as a node merges them), `auth/CassandraAuthorizer.java` (its three javadocs, which the plan gave
    to P22) and `CassandraAuthorizerDseNamesTest`, `DseNodeFixture` (schema rows and partition deletions written as
    more sstables, in either format), `DsePreflightToolTest` (the schema read in a fresh JVM);
  * changed in review, on both sides: an sstable of the `big` format is refused before it is opened, in
    `DseTableReader.read()` and not in the reader the Paxos rollback shares (opening it may delete `Summary.db` or
    rewrite `TOC.txt`; P22's `SSTABLE_FORMAT` reports it anyway), with `UNREADABLE_SCHEMA`'s remedy naming
    `nodetool upgradesstables` and a run again on a running node; no `TOC.txt` written for an sstable without one; a
    transaction log the tool cannot read fails the schema read; names from the schema that may hold control characters
    (triggers, functions, dropped columns, hidden columns, extensions) escaped, and the names of
    `system_auth.role_permissions` escaped as the startup check escapes them; custom index classes looked up without
    being initialised; the iterator closed; the `Security` step honest (proxy grants a review, the inputs not read
    named: `not checked completely (not read: dse.yaml)`, for example); an empty `rows/` grant not blocking, as in the
    startup check; the count of the views step;
  * the codes of the schema inspection (`PREFLIGHT.md` has them all): blocking `UNREADABLE_SCHEMA`,
    `NON_CORE_KEYSPACE`, `GRAPH_KEYSPACE`, `SEARCH_INDEX`, `UNLOADABLE_KEYSPACE`, `UNLOADABLE_TYPE`,
    `UNLOADABLE_TABLE`, `UNLOADABLE_CLASS`, `COMPACT_STORAGE`, `LEGACY_AUTH_TABLES`, `JAVASCRIPT_UDF`, `UDF_LANGUAGE`,
    `VIEW_HIDDEN_COLUMNS`, `RESTRICT` (and `TIERED_STORAGE`, `TDE_TABLE`, `ROW_LEVEL_ACCESS` extended to the schema);
    warnings `TRIGGER`, `PROXY_GRANT`, `DELEGATION`, `LONE_WRITE_GRANT`, `DSE_ONLY_PERMISSION`, `DSE_ONLY_RESOURCE`,
    `NO_ROLE_PERMISSIONS`; notes `VIEW_OLD_FORMAT`, `VIEWS_HANDLED`, `AUTH_REPLICA`, `TABLE_EXTENSIONS`,
    `SSTABLES_ONLY`; the texts of `SchemaInspector` cite no document (C6), and say nothing of the aggregate or of the
    Paxos rollback (1.8).
* Behaviour outside `DSE_6`: none in the server, in any mode (1.2's row): `SchemaKeyspace.createTableParamsFromRow`
  public, `Dse6NonCoreTraces.nonCoreKeyspaceFeature` added, javadocs. The tool writes only its `--json` report; no
  schema, keyspace or commit log is loaded (`DsePreflightToolTest`).
* Gate as run, green (JDK 17): `DsePreflightTest` (101, `noTextOfTheToolHoldsAPlanDecisionId` among them),
  `DsePreflightToolTest` (2), `DseNodesFilesTest` (6), `CassandraAuthorizerDseNamesTest` (3), `Dse6NonCoreTracesTest`
  (17), `DseViewHiddenColumnsTest` (10), `SchemaKeyspaceTest` (11); `ant artifacts`, then `tools/bin/dsepreflight
  --help` from the binary tarball; checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `84dc15e9ea` on `dse-to-cc5-split-fixes`, built on `d040ecca9f` (P22's), which the
  integration branch fast-forwarded to, mirrored to the IBM remote.
* Texts and code left for later patches (1.8, decision 3dy), restored by each (done, decision 3dy):
  * P24 (cluster aggregate): the end " (the aggregate mode does)" of the `AUTH_REPLICA` note, with its assertion; ",
    for the aggregate mode" in the javadoc of `NodeReport.AccessControls`; the class and kind javadocs of `NodeReport`
    and `AGGREGATE`; the javadoc of `cannotRead`; `--aggregate` in the `Preflight` step and the aggregate's wording of
    the step of DSE's legacy TLS port; `DEFAULT_STORAGE_PORT`; in the tests `run`, `assertNoPlanDecisionIds` and
    `withInternodeTls` package-visible, `ClusterAggregate.READER`, the assertions of the `--aggregate` usage;
  * P25 (Paxos rollback): the overload of `DseTableReader.read` for a snapshot, `readSSTable`, `sstablesIn`
    package-visible with its javadoc, `isTableDirectoryName`; "read by the tool" in a javadoc of `DsePreflight`. Two
    risks for P25, named here: `readSSTable` opened `big` sstables (an unloadable `Summary.db` deleted), and the read
    of the snapshot's schema refused the `big` format with the remedy "upgradesstables on DSE", wrong on a node being
    rolled back; both handled in P25 (P25's entry).
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2760`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.
* Follow-up commit (2026-10-30, from the local run L06; no new detection, a finding split): `1dbacc0242`, on the PR's
  commit rebased unchanged on P22's second follow-up, with the subject of the PR's commit. The schema's `TDE_TABLE`
  listed `system.batches`, `system.paxos`, `system_backups.backup_stores` and `system_backups.backup_configurations`
  with the `ALTER TABLE … LZ4Compressor` remedy of user tables; DSE sets their compression back itself at its first
  start with `system_info_encryption` off (L06), so: with the setting enabled in `dse.yaml` they are left out (the
  setting's own finding names them); with it off, or `dse.yaml` unread, and their schema still encrypting (a node not
  restarted since, or `system_schema` not flushed since), a `TDE_TABLE` of their own: "tables that
  system_info_encryption of dse.yaml encrypted, whose schema still names an encrypting compression although dse.yaml
  does not enable it here, or could not be read: …", its remedy "do not ALTER these system tables: set enabled: false …
  and restart DSE on every node that has not run with it off yet, with <the key directory> still in place, so that DSE
  replays the commit log segments written before (if DSE already runs with it off on every node, run nodetool flush
  system_schema on this node and this tool again); then run nodetool upgradesstables -a system batches paxos and
  nodetool upgradesstables -a system_backups on every node (this tool does not check that the rewrite is done), and keep
  that directory in place until the rewrite is done and, with every node up, DSE has delivered the hints files written
  before (…); all of it before the first node of the cluster is upgraded; <what happens without the keytab>". The state
  the owner described, after the restart and before the rewrite, has the schema back at `LZ4Compressor` (L06 section 2,
  step 2): there the tool sees nothing (the sstables' compression is not read, deferred as new detection since 7.2.22).
  `SchemaInspector` takes whether `dse.yaml` enables the setting. New test `tablesEncryptedBySystemInfoEncryption` (the
  four tables with DSE's parameters; the setting on with a user table, off, and `dse.yaml` unreadable; the exact
  blocking codes, every message and remedy whole). Five review rounds. Gate, green (JDK 17): `DsePreflightTest` (103),
  checkstyle, checkstyle-test. P24 and P25 rebased on it (`828bbb6c7a`, `98e58446ae`, the same patches;
  `DsePreflightTest` 103 on P25). The integration branch: P22's entry.
* Second follow-up commit (2026-10-31, the owner's decision on 7.2.23, 7.1.44): `5e367f2e3f`, with the subject of the
  PR's commit, the new blocking finding `SYSTEM_AUTH_REPLICATION` of the schema inspection and the upgrade step
  "Replication of system_auth". It blocks while `system_auth` is not on `NetworkTopologyStrategy`, lists no data
  center with a replica, leaves out a data center of `nodes/local` and `nodes/peers`, gives one fewer than three
  replicas (fewer than its nodes when it has fewer than three), or more replicas than its nodes where that raises its
  `LOCAL_QUORUM`, or when the schema read has no `system_auth`; its remedy gives the `ALTER KEYSPACE system_auth` with
  every data center the node knows and the replicas each needs, with the NodeSync flag off first, the checks of the
  schema version, `nodetool repair -full system_auth` on every node and a new run, before the first node, with the
  caveat for data centers of fewer than three nodes and, with several data centers, the other keyspaces of item 7
  left to the check by hand. In the mixed phase it still blocks, its remedy to upgrade no further node and report to
  the upgrade owner. When the nodes files are missing or unreadable, or some nodes record no data center, the nodes
  counted are a lower bound: no upper bound, no cap, three replicas asked in each data center named, a warning when
  nothing else is found. The decisions taken while implementing are in 7.1.44. Twelve review rounds, the last clean
  but for a test javadoc, fixed. Gate, green (JDK 17): `DsePreflightTest` (125, 22 new), `DsePreflightToolTest` (2),
  checkstyle, checkstyle-test. P24 and P25 restacked on it (`04cd3147a1`, `8730071e04`, the same patches;
  `DsePreflightTest` 125 on P25). The integration branch: `36d3cf24ad` on `dse-to-cc5-split-fixes`, built on the
  integration branch at `497130fee4` (its tip; the integration branch fast-forwards to it), `DsePreflightTest` 125,
  `DsePreflightToolTest` 3, `ClusterAggregateTest` 34, `PaxosRollbackTest` 29.
* Third follow-up commit (2026-10-31, the owner's answers to the choices of 7.1.44): `29b83b5df5`, with the subject of
  the PR's commit. `SYSTEM_AUTH_REPLICATION` graded by what stops an upgraded node from starting, so that single-node
  and small development clusters can be upgraded as they are: blocking where a data center with nodes has no replica,
  `SimpleStrategy` spans several data centers, the class or the factor cannot be used, or a data center has more
  replicas than its nodes can make a `LOCAL_QUORUM` of ("… or an upgraded node there cannot start, even with every node
  up", then "; besides, …" and any shortfall); a warning where an upgraded node cannot start while another node of its
  data center is down and three replicas, or the nodes, would let it, never in a data center of one or two nodes ("…
  more replicas (3, or up to the nodes of the data center) let the upgrade go on while a node is down", or "as many
  replicas as the nodes of the data center let …" when there are too many, or, with both, "more replicas (3 where a data
  center has fewer), and as many as its nodes where it has more replicas than nodes, let …"), its remedy the same
  `ALTER` and repair marked optional; in the mixed phase the warning drops that clause and its remedy is "the upgrade
  has started (UPGRADED_PEERS), so the replication stays as it is (no schema change and no repair in the mixed phase):
  keep every node of <data centers> up while an upgraded node there starts"; no finding for one data center whose
  replication meets `LOCAL_QUORUM` with every node up (DSE's default on a single node passes). The texts name
  `LOCAL_QUORUM` as HCD 2.0's default `auth_read_consistency_level`, and the remedy of `UNLOADABLE_KEYSPACE` names
  `EverywhereStrategy` among the strategies HCD 2.0 has. DSE's `EverywhereStrategy` is graded by the quorum of the whole
  ring: it passes in one data center and always blocks over several (at most one data center can meet that quorum). The
  choices taken while implementing are in 7.1.44. Twelve review rounds, the last clean; one more on the port and the
  restack, clean but for two nits on the port's message kept by convention (its opening paragraph, its short Tested
  line). The documents commit had six review rounds, the findings of each fixed. Gate, green (JDK 17):
  `DsePreflightTest` (131), `DsePreflightToolTest` (2), checkstyle, checkstyle-test. P24 and P25 restacked on it
  (`312b7555ca`, `541f05160c`, the same patches; `DsePreflightTest` 131 and `DsePreflightToolTest` 3 on P25). The
  integration branch: `2ea81d5c5e` on `dse-to-cc5-split-fixes`, built on the integration branch at `7b10eb6285` (its
  tip), `DsePreflightTest` 131, `DsePreflightToolTest` 3.
* Fourth follow-up commit (2026-11-01, the owner's answer of 7.1.47 and the local run L07): `681ce4c6ce`, with the
  subject of the PR's commit. The new warning `KEYSPACE_REPLICATION` of the schema inspection, one per keyspace, for the
  other replicated system keyspaces of item 7 (`system_distributed`, `system_traces`, `dse_security`, `dse_leases`,
  `dse_perf`, any other `system_*` or `dse_*` keyspace and `solr_admin`, on `SimpleStrategy` or
  `NetworkTopologyStrategy`; not the keyspaces of `NON_CORE_KEYSPACE`, nor a Graph keyspace), checked in full only when
  `nodes/local` and `nodes/peers` name several data centers (with one, the data center of every node known, only a
  replication that gives no node a replica), graded by the code `SYSTEM_AUTH_REPLICATION` now shares
  (`SchemaInspector.grade` and `change`): a data center with nodes not listed, at 0 or with no number (", so dc2 holds
  no replica of <keyspace>"); `SimpleStrategy` over several data centers, unless its factor is at least the nodes, all
  counted (", so a data center of the nodes may hold no replica of part of <keyspace>"); no replica in any data center
  of the nodes, among them `NetworkTopologyStrategy` listing no data center with a replica, or a `SimpleStrategy` factor
  missing, 0 or no number (", so no node holds a replica of <keyspace>"); a data center of no node listed with no
  number; fewer than the three recommended in a data center of three nodes or more ("dc1 has 1 replica and 3 nodes,
  fewer than the 3 recommended"); never blocking; the message names what HCD 2.0 does with the keyspace ("HCD 2.0 writes
  the build status of materialized views to system_distributed at ONE and reads it at ONE (and, once repairs are allowed
  again after the upgrade, writes the repair history there at ANY)"; "HCD 2.0 writes the traces of queries to
  system_traces at ANY (and, once repairs are allowed again after the upgrade, those of repairs, which it reads back at
  ONE)"; "HCD 2.0 does not read or write <keyspace>, which only DSE uses"; "HCD 2.0 itself does not use <keyspace> (its
  clients may)"), then "so this does not stop the upgrade; replicas in every data center, 3 (or as many as its nodes if
  fewer) recommended, keep it available in each" (that last clause not in the mixed phase); its remedy the `ALTER
  KEYSPACE` and `nodetool repair -full <keyspace>` of `SYSTEM_AUTH_REPLICATION` for that keyspace, "before the first
  node of the cluster is upgraded, …" where a data center lacks replicas, "optional, before …" for a low count only, and
  in the mixed phase "the upgrade has started (UPGRADED_PEERS), so the replication stays as it is (no schema change and
  no repair in the mixed phase)"; the upgrade step "Replication of the other system keyspaces", naming the keyspaces
  whose replication cannot be read; with `nodes/peers` not read or not trusted, the blocking remedy of
  `SYSTEM_AUTH_REPLICATION` and its check by hand end "; only if no peer already runs HCD 2.0, which this tool cannot
  tell while nodes/peers cannot be read or trusted (in the mixed phase, no schema change and no repair; if one does,
  upgrade no further node and report to the upgrade owner)" (`KEYSPACE_REPLICATION`, graded then for a replication that
  gives no node a replica only, ends its remedy the same way); a warning `INSPECTION_ERROR` if the check fails.
  `SYSTEM_AUTH_REPLICATION`'s texts unchanged but for five: the mixed-phase caveat above, in its remedies; the caveat of
  a missing `nodes/peers` in its remedies and the note " (no nodes/peers: this node counted alone, see NO_PEERS_FILE)"
  in its step; its clause on the other keyspaces, now in its remedies only and only when the data centers of the nodes
  are not all known (three variants), and the reason the nodes counted are a lower bound, now "nodes/local is missing,
  or nodes/local or nodes/peers could not be read, or nodes/peers was being rewritten by DSE, and the data centers of
  the nodes are not all known" (it said "nodes/local or nodes/peers is missing or could not be read, …"). From L07: a
  missing `nodes/peers` is no peer (DSE 6.9.26 wrote none on a single node that never had a peer, which got a warning on
  DSE's defaults; the fixtures have DSE's empty map for the same case), with an info `NO_PEERS_FILE` (not with
  `nodes/local` missing or unreadable, or recording no data center; run with `--nodetool`, a blocking `UNREADABLE_INPUT`
  in its place when `nodetool status` lists more than one node) and, on the remedies of `SYSTEM_AUTH_REPLICATION` and
  `KEYSPACE_REPLICATION` that change a replication, "; nodes/peers is missing, so this node was counted alone: apply
  this only if nodetool status lists no other node, otherwise report to the upgrade owner (see NO_PEERS_FILE)"; a
  `nodes/peers.old` left, a `nodes/peers.txn` without `nodes/peers`, the file changing while read, or its attributes
  unreadable, a blocking `UNREADABLE_INPUT`, its peers then not used and the nodes counted a lower bound; DSE hints
  files for host ids of no known node, with `nodes/local` or `nodes/peers` not read or not trusted, an info
  `PENDING_HINTS` in place of the warning ("…; some may be pending for live DSE peers: this tool checks them once it
  reads both"), and the upgrade step "Hints: <n> host id(s) with DSE hints files, not checked against nodes/local and
  nodes/peers (not both read and trusted); see PENDING_HINTS", and with both trusted "<n> host id(s) of no known node
  with DSE hints files; see PENDING_HINTS", where it said "no DSE hints file pending"; the summary printed before the
  findings says "Peers in nodes/peers: none (no nodes/peers file, see NO_PEERS_FILE)" or "not used (see
  UNREADABLE_INPUT)", where it said 0. The choices taken while implementing are in 7.1.47. Twenty review rounds, and
  three more of the restack with P24's and P25's second commits, the findings of each fixed or answered (the answers in
  7.1.47 and in the commit message). Gate, green (JDK 17): `DsePreflightTest` (148, seventeen new),
  `DsePreflightToolTest` (2), checkstyle, checkstyle-test. P24 and P25 restacked on it (`152b56eb85`, `5310e5c2cd`, the
  same patches), each with a second commit from the review of the restack (their entries). The integration branch:
  `752d025a58` on `dse-to-cc5-split-fixes`, built on the integration branch at `881d44f4e4` (its tip), then `8277572289`
  and `b7b3ed7e31` for P24's and P25's second commits; `DsePreflightTest` 148, `DsePreflightToolTest` 3,
  `ClusterAggregateTest` 36, `PaxosRollbackTest` 29 there and on P25.

### P24 — DSE 6 compatibility: preflight tool, cluster aggregate

* Production: new `tools/dsepreflight/ClusterAggregate.java` (without the `PaxosRollbackReport.KIND` skip, which joins
  P25); `DsePreflight` aggregate mode and `printAggregate`.
* Tests: `tools/dsepreflight/ClusterAggregateTest`, `DsePreflightTest`/`DsePreflightToolTest` aggregate methods.
* Depends on: P23 (`NodeInspector` constants, reports with the schema summary).
* Cleanup: C4, C6.
* As opened (draft PR #101, `HCD-608: [P24] DSE 6 compatibility: preflight tool, cluster aggregate`, label
  `dse6-split`, branch `dse6/p24-preflight-aggregate` on `dse6/p23-preflight-schema` at `49e59dc403`, one commit,
  `35094ffb65`, opened on 2026-10-30, decision 3dy; four review rounds, clean): 8 files, of which 5 production files
  (+919/−17; `ClusterAggregate` 781) and 3 test files (+1 370/−10; `ClusterAggregateTest` 1 315). Beyond the plan:
  * more files, P22's and P23's restores (their entries): `NodeInspector` (`DEFAULT_STORAGE_PORT`, `--aggregate` in the
    `Preflight` step, the internode TLS step, the `cannotRead` javadoc), `NodeReport` (`AGGREGATE`, javadocs) and
    `SchemaInspector` (the end of the `AUTH_REPLICA` note); the aggregate's branch of `misuse` is P24's;
  * changed in review, on both sides: the reports are read strictly, every key the node inspection always writes
    required, with the tool, the kind, the report format and the result checked, and a `READY` report must give its
    node's host id, address, cluster name, release and schema version; a value of the wrong type, a key written twice or
    a file over 16 MiB is an unreadable report; links are not followed and the entries that are not regular files are
    listed (`NOT_A_FILE_SKIPPED`, a note); `--aggregate` refuses every other option but `--json` and `--help`; `--json`
    never replaces a file that is not an aggregate report; the findings are printed before the JSON is written;
    "release" where the texts said "build" (`MIXED_TOOL_BUILDS` keeps its code); `NODE_BLOCKED` reads "nodes not ready";
    new, blocking: `STALE_REPORT`, a report written more than 24 hours before the aggregate or more than 10 minutes
    after it (whether it blocks, and the two limits, were the owner's to confirm, 7.2.20: "P24: yes", 7.1.40). The
    integration branch now does the same where it differed: a Paxos-only option given with `--aggregate` is refused with
    "does not apply to --aggregate";
  * the cleanups: C4 (`reportsOfTheLabNodesAgreeOnceTheyDescribeTheSameCluster` renamed
    `reportsOfTheFixtureNodesAgreeOnceTheyDescribeTheSameCluster`); C6 (the remedies of `MIXED_RELEASES` and
    `MIXED_STORAGE_PORTS` state the fix only); nothing of the Paxos rollback (1.8).
* Behaviour outside `DSE_6`: none (1.2's row): no server code. The aggregate reads only the reports of the directory
  given, never a node's files, and writes only its `--json` report, through a temporary file.
* Gate as run, green (JDK 17): `ClusterAggregateTest` (34), `DsePreflightTest` (101), `DsePreflightToolTest` (3);
  `ant artifacts`, then from the binary distribution `--help` (exit 0), two fixture nodes inspected and aggregated
  (exit 1: the schema disagreement of the fixtures and a DSE peer without a report), the same with an earlier aggregate
  report in the directory (skipped), a missing directory (exit 2); checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `74c0c885c7` on `dse-to-cc5-split-fixes`, built on `84dc15e9ea` (P23's), which the
  integration branch fast-forwarded to, mirrored to the IBM remote. The texts the lab reads are unchanged.
* Texts and code left for P25 (1.8, decision 3dy; done, decision 3dy): the `--paxos-rollback` line of the usage; in
  `misuse`, the check of `PAXOS_ROLLBACK_EXCLUDED` before the aggregate's branch and of `PAXOS_ROLLBACK_ONLY` after
  it; the prefix "the listing of the open Paxos rounds failed: " of the error; the help header "With --paxos-rollback,
  …" and the footer of the exit codes; "an sstable read by the tool" in the javadoc of `quietLibraryWarnings`; the
  header of `tools/bin/dsepreflight`; in `ClusterAggregate` the skip of `PaxosRollbackReport.KIND` (after the
  aggregate's skip, before the strict check) with `PAXOS_ROLLBACK_REPORT_SKIPPED`; the expectation of
  `wrongUsageExitsWithTwo`.
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2761`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.
* Second commit (2026-11-01, from the review of the restack on P23's fourth follow-up, which reads a missing
  `nodes/peers` as no peer): `d669269300`, the same subject. A blocking `NO_PEERS_RECORDED` ("nodes whose nodes/peers
  records no other node, although other nodes of the cluster have reports: <node> (no nodes/peers file), <node> (no peer
  recorded); their reports counted each of them alone", remedy: restart DSE on each, wait until `nodetool status` shows
  its peers, run the tool again and aggregate again, apply no remedy of `SYSTEM_AUTH_REPLICATION` or
  `KEYSPACE_REPLICATION` from the reports it replaces, and report to the upgrade owner if `nodes/peers` still records no
  peer) for a ready report with no peer when the reports are of more than one node (by host id, broadcast address or
  file); a blocked report is left to `NODE_BLOCKED`; the message says that the reports counted each node alone, also for
  a report that could not count it (a missing file beside a `nodes/local` without data center, which DSE always
  records): kept. Gate, green (JDK 17): `ClusterAggregateTest` (36, two new), `DsePreflightTest` (148),
  `DsePreflightToolTest` (3); checkstyle, checkstyle-test. On the integration branch: `8277572289`.

### P25 — DSE 6 compatibility: preflight tool, Paxos rollback

* Purpose: on a node being rolled back, list the open Paxos rounds of HCD 2.0 and of the snapshot, and the serial reads
  that complete them.
* Production: new `tools/dsepreflight/PaxosRollback.java`, `PaxosRollbackReport.java`; the `--paxos-rollback` options
  of `DsePreflight`; the `ClusterAggregate` skip.
* Tests: `tools/dsepreflight/PaxosRollbackTest`, `DsePreflightTest` Paxos methods.
* Depends on: P24; `DseCompat` stored versions (P02), `DseNodesFiles` (P22).
* Cleanup: C4, C6, C7 (`pre-hcd-`, `hcd-written-quarantine`).
* As opened (draft PR #102, `HCD-608: [P25] DSE 6 compatibility: preflight tool, Paxos rollback`, label `dse6-split`,
  branch `dse6/p25-preflight-paxos-rollback`, where the plan said `dse6/p25-preflight-paxos`, on
  `dse6/p24-preflight-aggregate` at `35094ffb65`, one commit, `52af03c110`, opened on 2026-10-30, decision 3dy; four
  review rounds, clean): 8 files, +4 391/−39, of which 6 production files (+2 117/−32; `PaxosRollback` 1 611,
  `PaxosRollbackReport` 283) and 2 test files (+2 274/−7; `PaxosRollbackTest` 2 248). After the port, the tool's
  sources on P25's branch equal the integration branch's. Beyond the plan:
  * more files, P22's, P23's and P24's restores (their entries): `DseTableReader` (the read of a snapshot,
    `readSSTable`, `sstablesIn`, `isTableDirectoryName`), `tools/bin/dsepreflight` (its header), and in `DsePreflight`
    the misuse checks, the error prefix, the help header and the footer of the exit codes;
  * P23's first risk confirmed and fixed, on both sides: opening a `big` sstable offline deletes a `Summary.db` it
    cannot load and can rewrite or create `TOC.txt`, so `readSSTable` refuses a sstable that is not of the trie format
    before opening it (a problem of the report: "check it by hand with sstabledump on a copy of its files"), in both
    read paths, and the tests check that every node file is unchanged after each run; the second: the reader's message
    is neutral, and the node inspection keeps its remedy `nodetool upgradesstables` in its own text;
  * changed in review, on both sides: a review blocker, a data directory without `system.paxos` was skipped silently
    (open rounds could be missed with exit 0), now a problem of the report; an unreadable `cassandra.yaml` with DSE's
    default directories assumed, and an unknown data center with an unreadable `cassandra-rackdc.properties`, are
    problems too; a proposal no later than its commit is listed when the commit expires before it within 24 hours of
    the run; `valid_until` (24 hours after the run) in the screen output, in both cqlsh files and in the JSON;
    `--snapshot` takes a tag only; `written_by` from `proposal_version` only; the usage, misuse, error and exit-code
    texts of P24's list;
  * the cleanups: C1; C2 and C6 (no runbook, section or document reference in comments and runtime texts; a guard in
    `DsePreflightTest`, `DOCUMENT_REFERENCE`, on the literals and the runtime output); C4 (the test names name the
    fixture: `readsEachSSTableOnItsOwnAndTheSnapshotWithTheDse6865PaxosRows`,
    `readsTheDse6926PaxosSSTableInTheSnapshot`, `readsTheRowsOfTheRollbackDumpCellByCell`,
    `readsTheQuarantineOfTheRollbackDumpAfterTheRestore`, `assertRollbackDumpPartitions`); C7 (`pre-hcd-`,
    `hcd-written-quarantine`).
* Behaviour outside `DSE_6`: none (1.2's row): the offline tool only. It writes only the files named with `--json` and
  `--cql`; it opens sstables offline, without validation, and only in the trie format.
* Gate as run, green (JDK 17): `PaxosRollbackTest` (29), `DsePreflightTest` (101), `DsePreflightToolTest` (3),
  `ClusterAggregateTest` (34); `ant artifacts`, then from the tarball `--help` (the `--paxos-rollback` option line and
  the `--paxos-dir` sentence "Only the directory given is read, not its subdirectories" present) and `--paxos-rollback`
  on a fixture node (exit 0, the node's files unchanged); checkstyle, checkstyle-test and `ant rat-check`.
* On the integration branch: `ed17b13c51` on `dse-to-cc5-split-fixes`, built on `74c0c885c7` (P24's), which the
  integration branch fast-forwarded to, mirrored to the IBM remote.
* The documents and the lab (C7, section 6; decision 3dy): `RUNBOOK.md`, `RUNBOOK-REFERENCE.md` and `PREFLIGHT.md`
  name `pre-hcd-<timestamp>`; the lab takes `pre-hcd-<timestamp>` and quarantines into `hcd-written-quarantine`,
  reading the old names too. Until the documents were renamed, a node snapshotted with the runbook's tag got exit 2
  from a build with P25 unless `--snapshot` was passed; the lab passes it.
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2762`, draft, label
  `dse-to-hcd2`, with the fork PR's title, head and base.
* Second commit (2026-11-01, from the review of the restack on P23's fourth follow-up): `a79c1783f5`, the same subject.
  `--paxos-rollback` trusts `nodes/peers` by the node inspection's rules (`NodeInspector.peersFileProblem` and
  `peersReadFailure`): a `peers.old` left, a `peers.txn` without the file, the file changing while read, its attributes
  unreadable, or a failed read leave its peers unused and the data centers unknown, a problem of the report ("… (<nodes
  directory>): the data centers of the cluster are unknown, so the reads of the keyspaces whose replicas may span data
  centers are left to choose: name their consistency with --serial-consistency <keyspace>=<level>; do not start DSE
  before every read has succeeded"), not the node inspection's remedies, which would start DSE; a missing `nodes/peers`
  still leaves the data centers unknown here; where the node inspection's remedy is to run the tool as the user DSE runs
  as, the clause "; if the file cannot be read for its permissions, run the tool as the user DSE runs as (or as root)";
  a `nodes/local` that cannot be read, caught on its own, "cannot read nodes/local: <error> (<nodes directory>)" with
  the same ending and that clause, where it said "cannot read the nodes files of <nodes directory> (<error>): the data
  centers of the cluster are unknown"; `NodeInspector.PEERS_NOT_CHECKED` for the clause on the releases of the peers.
  Gate, green (JDK 17): `PaxosRollbackTest` (29), `DsePreflightTest` (148), `DsePreflightToolTest` (3),
  `ClusterAggregateTest` (36); checkstyle, checkstyle-test. On the integration branch: `b7b3ed7e31`.

### P26 — DSE 6 compatibility: view updates DSE stored on its own disk

* New code, decided by the owner on 7.2.14 (decision 3dy, "7.2.14: translate as a follow-up", 7.1.35); planned.
* Purpose: translate the hidden column of DSE views in the view updates DSE stored on its own disk before the upgrade,
  decoded at DSE's own messaging version: the batches of its batchlog, which P19 keeps as undecodable with the ERROR of
  a view batch (P20), and its hints, which P08's conversion drops and counts among the hints of an unknown column; so
  that both are replayed or delivered instead.
* Depends on: P08 (the conversion of DSE's hints files), P19 (the replay of DSE's batches), P20 (`DseViewWireFormat`,
  the catalog of P07 through it). Base P20; merges after P00, as P20.
* Gate: new unit tests for a DSE batch and a DSE hint that write to a view (from DSE-written fixtures where they exist),
  with `DseBatchlogReplayTest`, `DseHintsConversionTest` and `DseViewWireFormatTest`; in-JVM
  `MixedModeMaterializedViewTest`; the texts that say such updates are not translated (`DseViewWireFormat`, the ERROR
  of a view batch, the runbook's entry on a batch that cannot be decoded) change with it, on the integration branch
  too.
* Behaviour outside `DSE_6`: to state when it is cut (P19's replay and P08's conversion run in every mode). *Stated
  as opened (decision 3dz), below: none; P19's replay runs in every mode, but P08's conversion of DSE's hints files
  runs in `DSE_6` only (`HintsService`), so "P08's conversion runs in every mode" was wrong.*
* Cleanup: to state when it is cut. *Stated as opened (decision 3dz), below: none needed.*
* The planned gate's texts (decision 3dz): `DseViewWireFormat`'s javadoc and the runbook's entry changed; the ERROR of
  a view batch did not, since a batch is still kept with it when the translation is not certain, and its advice
  (P20's follow-up) still applies then.
* As opened (draft PR #104, `HCD-608: [P26] DSE 6 compatibility: view updates DSE stored on its own disk`, label
  `dse6-split`, branch `dse6/p26-view-stored-updates` on `dse6/p20-view-wire` at `8bce824c5b`, one commit,
  `7c43bffe6e`, opened on 2026-10-30, decision 3dz; three review rounds, clean; its body says "merges after #75"): 12
  files, +1 164/−42, of which 6 production files (+211/−37) and 6 test files (+953/−5).
  * The design: DSE 6.8 and 6.9 store the update of a materialized view, for a paired view replica, in their own
    layout, in the batches of their batchlog, in hints for a view replica that is down and in their commit log
    segments, which this software decodes at `MessagingService.VERSION_DSE_68` (168), a version it never sends data at.
    In `DSE_6`, the rows of such an update that name DSE's hidden column of the view are translated as the inbound rows
    of a DSE 6 peer are (`DseViewWireFormat.translatesStored`, `inboundHiddenColumn`, `resolveStoredHiddenColumn`; the
    overload of `Columns.deserialize` taking `storedByDse`; `SerializationHeader.deserializeForMessaging`): they get the
    liveness of their hidden cells and the column is dropped, so the batch is replayed, the hint converted and
    delivered, the commit log mutation replayed; sent on to a DSE 6 peer, the update carries the hidden cells again.
  * Data safety: only when the catalog lists exactly that column for the view, as for the wire. When the catalog cannot
    be read, refuses the view, lists no hidden column for it or lists another one, the column is not translated, a WARN
    once per view says why ("DSE 6 compatibility mode: a view update DSE 6 stored on the disk of this node before the
    upgrade (in a batch of its batchlog, a hint of its hints files or a mutation of its commit log) names the column
    <column> of materialized view <view>, which is not translated: <reason>. The update is read as one naming a column
    unknown here (a batch is kept in the batchlog, a hint is dropped, a mutation of the commit log fails its replay),
    rather than written as view rows that may be wrong; this is logged once per view"), and the update fails to decode
    as before; such a case is not counted as a refusal of view data in `compatstatus`
    (`DseViewHiddenColumnCatalog.readableInstance`, `loadFailure` and `storedTranslatedColumn`, package-private): no
    DSE 6 node is involved. DSE 6.0's batches, decoded at `VERSION_40` (12), are not translated (views with hidden
    columns came with DSE 6.7). A batch is replayed or kept as before, so none is replayed twice and nothing kept before
    is dropped. The startup order was already right: on a node with views the check of the views reads the catalog
    before the commit log replay, the hints conversion and the batchlog replay (on a node without views no view update
    can decode, its table being unknown).
  * Beyond the plan: the commit log too (the plan named the batchlog and the hints only), with
    `DseCommitLogReplayTest`; `DseFixtures` (P01's file) gains `dse68Mutation`, checked to reproduce byte for byte the
    mutations of the DSE 6.8.65 and 6.9.26 hints fixtures, `dseHint`, `writeDseHintsFile` with given hints and
    `dseViewUpdate`, since no DSE-written fixture holds a stored view update; the new in-JVM
    `dsecompat/Dse6StoredViewUpdatesTest` (a DSE batch kept without the mode, then the batch and a DSE hints file
    translated at the first start in `DSE_6`; two nodes of this software, since the HCD 1.2 stand-in has no hidden view
    columns); the javadocs of `SerializationHeader`, `UnfilteredSerializer` (comments only), `DseHintsConverter` and
    `DseViewHiddenColumnCatalog` (the class javadoc, after the sentence of the sibling rule, 1.8).
  * Files: `db/view/DseViewWireFormat.java`, `db/view/DseViewHiddenColumnCatalog.java`, `db/Columns.java`,
    `db/SerializationHeader.java`, `db/rows/UnfilteredSerializer.java`, `hints/DseHintsConverter.java`; tests
    `DseViewWireFormatTest`, `DseBatchlogReplayTest`, `DseHintsConversionTest`, `DseCommitLogReplayTest`, `DseFixtures`,
    in-JVM `Dse6StoredViewUpdatesTest`.
  * Behaviour outside `DSE_6`: none (1.2's row).
  * Cleanup: none needed (C1 clean).
  * Gate as run, green (JDK 17): `DseViewWireFormatTest` (16), `DseBatchlogReplayTest` (24), `BatchlogManagerTest` (9),
    `DseHintsConversionTest` (63), `DseHintsFileTest` (8), `DseCommitLogReplayTest` (18),
    `DseViewHiddenColumnCatalogTest` (7); in-JVM `Dse6StoredViewUpdatesTest` (1), `MixedModeMaterializedViewTest` (1),
    `MixedModeDseBatchlogTest` (1); checkstyle, checkstyle-test and `ant rat-check`. A mixed-version test of the
    translation is not feasible (the HCD 1.2 stand-in has no hidden view columns).
  * On the integration branch: `a19d77fdaa` on `dse-to-cc5-split-fixes`, built on `a47965428c` (P18's follow-up), the
    integration branch fast-forwarded to it. The texts that said such updates are not translated changed with it:
    `DseViewWireFormat`'s javadoc in the patch, the runbook's entry on a batch that cannot be decoded and the
    reference's hints paragraph in the documents (decision 3dz).
  * For the collection (no answer yet): a real DSE hints file, and a `system.batches` row, holding the update of a
    materialized view, written by DSE 6.8.65 or 6.9.26, to check the translation on DSE's own bytes rather than on the
    layout `DseFixtures.dse68Mutation` reproduces.
* Ported to origin (found when decision 3dz was recorded): `datastax/cassandra#2764`, draft, base
  `dse6/p20-view-wire`, label `dse-to-hcd2`.

### Shared files: which hunk goes where

| File | Patches |
|---|---|
| `net/Message.java` | P10 (all) |
| `service/StartupChecks.java` | P05 (walk rewrite, artefacts, marker and `writeUpgradeMarker`, record, EC2, `getPreFlightChecks`), P09 (SAI pin), P12 (gossiped DSE version), P15 (`checkLostNodeSilence`, its follow-up, decision 3dz) |
| `service/DsePeersRecord.java` | P05 (all the code), P11 and P12 (the class javadoc, extended in turn, listed under P05), P15 (the final write at drain, `persistAtDrain`, 7.1.15; done, decision 3dx) |
| `net/DsePeers.java`, `net/DseDialectVersions.java` | P11 (the identification by a handshake, the seed), P12 (the gossip parts, the presumption of seeded peers, and in `DsePeers` the WARN of a `DSE_6` node with no DSE peer known, `warnIfNoneKnownAtStartup`, 7.1.14), P15 (the mentions of `DseUpgradeGuards` in `DsePeers`, and the accessor `presumedSnapshot`, decision 3dx; in `DseDialectVersions`, `gossipedVersion40OrLater` public with a clause of its javadoc, its follow-up, decision 3dz); listed under P11 and P12 (decision 3dw) |
| `config/DatabaseDescriptor.java` | P02 (all the code), P11 (the WARN of the mode, the javadocs of `applyInternodeCompatibilityMode` and `isDse6CompatibilityMode`), P15 (the end of the `isDse6CompatibilityMode` javadoc); texts of 1.8, listed under P02 |
| `config/Config.java` | P02 (all the code), P11 (the javadoc of `internode_compatibility_mode`) |
| `config/InternodeCompatibilityMode.java` | P02, P11, P12, P15 (the class javadoc, extended in turn; P11 also the first line and `NONE`) |
| `config/CassandraRelevantProperties.java` | P02, P05, P09, P16, P17 (section 1.6); P12 and P15 (the javadocs of `…_DSE_VERSION` and `…_ALLOW_DDL`, listed under P02); P15 (`…_LOST_NODE_SILENCE_SECONDS`, its follow-up, decision 3dz) |
| `net/DseCompat.java` | P02 (all the code; its texts per 1.8), P11 and P12 (javadocs; P12 also the message of the `dse_version` refusal), listed under P02 |
| `net/DseCompatRefusals.java` | P02 (all the code), P10 and P15 (the class javadoc, extended in turn) |
| `auth/CassandraAuthorizer.java` | P06 (all the code but the branches of `loneDseWriteGrantsSource`), P14, P15 and P23 (javadocs; P23 where the plan said P22, decision 3dy), P16 (the branches of `loneDseWriteGrantsSource`, a field comment and javadocs); listed under P06 |
| `service/StorageService.java` | P03 (keyspace call sites, `getEffectiveOwnership`), P12 (`NET_VERSION`, `addDseState`), P14 (`setUpSystemKeyspace`), P15 (guards; `DEFAULT_RING_DELAY_MILLIS`, its follow-up, decision 3dz) |
| `gms/Gossiper.java` | P12, P15 (`assassinate`) |
| `gms/EndpointState.java` | P12 (all) |
| `net/HandshakeProtocol.java` | P11 (all) |
| `net/InboundConnectionInitiator.java`, `net/OutboundConnectionInitiator.java` | P11 (all the code), P12 (comments on the gossip ordinals, listed under P11; decision 3dw) |
| `net/OutboundConnection.java` | P10 (pre-4.0 sizes, refusals), P11 (`initiateMessaging` hunk, version and dialect), P18 (`withLegacyPortIfNecessary` call; the `DseTlsPorts.sslFallback` call, its follow-up, decision 3dz) |
| `locator/InetAddressAndPort.java` | P10 (all the code), P11 ("handshake and" in a comment of `Serializer.serialize`, listed under P10) |
| `net/EndpointMessagingVersions.java` | P02 (`snapshot`), P05 (the rest but `assume`), P11 (`assume`) |
| `net/MessagingService.java` | P05 (`EndpointMessagingVersions(!testOnly)`), P10 (refusal), P11 (seed, the accessor `inboundSockets()`), P15 (`isInstantiated`) |
| `net/MessagingServiceMBean*.java`, `tools/NodeProbe.java`, `tools/nodetool/CompatStatus.java` | P02, P05, P06, P09, P11, P16, P17 (one section each; each also extends the `compatstatus` description, a shared text of 1.8; since the restack of decision 3dx all on one chain, so they no longer conflict); in `CompatStatus` also P12 (a comment, a javadoc and the note of a DSE node known from gossip only, listed under P02, and the "gossip ordinals: …" wording of the DSE peers, listed under P11), in the MBean and its implementation also P12 (the javadoc and the gossip ordinals of `getDsePeers`, listed under P11) |
| `nodes/CC4UpgradeNodesPersistence.java` | P04 (all) |
| `nodes/CC4NodesFileReader.java`, `nodes/DseNodeWorkloads.java` | P04 (all the code), P17 (two field comments of `CC4NodesFileReader` and the class javadoc of `DseNodeWorkloads`, listed under P04) |
| `batchlog/BatchlogManager.java` | P19 (all but the advice for a view), P20 (`describeRepair`: the advice of the ERROR for a batch that writes to a view, decision 3dx; the repair of the view first, its follow-up, decision 3dz); P15's clause on the repair refusal in the ending of `DSE_6`, by the sibling rule of 1.8 |
| `batchlog/DseBatchlogReplayTest` | P19 (the tests), P20 (the methods of the view advice), P26 (the methods of a DSE batch of a view, decision 3dz); the text P15's clause changes, by the sibling rule |
| `service/DseUpgradeGuards.java` | P15 (all but the access-control recheck), P16 (the recheck, its scheduling and its javadoc; listed under P15, decision 3dx) |
| `schema/DefaultSchemaUpdateHandler.java`, `schema/MigrationCoordinator.java`, `schema/DseSystemKeyspaces.java`, `schema/Dse6SchemaExchangeTest` | P14 (all the code), P15 (the texts of the schema freeze; listed under P14, decision 3dx) |
| `db/view/DseViewHiddenColumnCatalog.java` | P07 (all the code), P15 (the clause of its javadoc on the schema freeze), P20 (its texts on the view data exchanged with DSE 6 nodes; `REFUSED_VIEW` made public), P26 (`readableInstance`, `loadFailure`, `storedTranslatedColumn`, and the class javadoc's sentences on the view updates DSE stored, after the sentence of the sibling rule; decision 3dz); P15 and P20 extend the same sentence of its javadoc and conflict there when merged (the sibling rule of 1.8; decision 3dx), P26 another one, without a conflict of its own |
| `db/view/DseViewHiddenColumnsTest`, `db/view/DseViewHiddenColumnCatalogTest`, `db/view/DseViewUpdatesFixtureTest` | P07 (the tests), P15 (the class comment on the freeze, the switch of the mode around `importInto`), P20 (the messages of P07's restore, the null check of `restoreDdlFreeze`); decision 3dx |
| `db/filter/ColumnFilter.java`, `db/ReadCommand.java`, `db/ReadResponse.java`, `db/rows/UnfilteredRowIteratorSerializer.java` | P10 (pre-4.0; in `ReadResponse` and `UnfilteredRowIteratorSerializer` also its follow-up, decision 3eh), P20 (views) |
| `db/SerializationHeader.java`, `db/rows/UnfilteredSerializer.java` | P07 (sstables), P10 (`UnfilteredSerializer` deletion times; its follow-up, decision 3eh: the overloads of `writeDeletionTime` and `deletionTimeSerializedSize` that take the version, `checkPre40DeletionTime` public, the version passed by `UnfilteredSerializer`), P20 (messaging), P26 (the view updates DSE stored: `deserializeForMessaging`, javadocs, and comments only in `UnfilteredSerializer`; decision 3dz) |
| `db/Columns.java` | P20 (the overload of `deserialize` with `dseViewHiddenColumns`), P26 (the overload with `storedByDse`, decision 3dz) |
| `hints/DseHintsConverter.java`, `hints/DseHintsConversionTest` | P08 (all), P26 (a clause of the converter's class javadoc, the methods of a DSE hint of a view; decision 3dz) |
| `dsecompat/DseFixtures` | P01 (all), P26 (`dse68Mutation`, `dseHint`, `writeDseHintsFile` with given hints, `dseViewUpdate`; decision 3dz) |
| `dsecompat/DseCommitLogReplayTest` | P08 (the tests), P13 and P15 (texts, listed under P08), P26 (the methods of a view update in a DSE segment, decision 3dz) |
| `db/partitions/PartitionUpdate.java` | P19 (`isEmpty`), P20 (`forPeer`) |
| `db/filter/RowFilter.java` | P10 (`kindCode`), P20 (refusal) |
| `index/SecondaryIndexManager.java`, `schema/IndexMetadata.java` | P06, P17 (search index; the end of the `NONE` refusal) |
| `index/NoopIndex.java` | P06 (all the code), P17 (a clause of the class javadoc, listed under P06, and the remedy of its warning, decision 3dx) |
| `service/Dse6NonCoreTraces.java` | P17 (all but `nonCoreKeyspaceFeature`), P23 (`nonCoreKeyspaceFeature`, decision 3dx) |
| `service/CassandraDaemon.java`, `test/…/impl/Instance.java` | P07, P16, P17 (`Instance`: also P00; `CassandraDaemon`: also P12, the call of `DsePeers.warnIfNoneKnownAtStartup`, decision 3dw); P20 (the comment of P07's call on the view data, decision 3dx; P16 and P20 by the sibling rule of 1.8) |
| `service/StorageProxy.java` | P10 (read guard), P15 (Paxos variant) |
| `conf/cassandra.yaml`, `conf/cassandra_latest.yaml` | P02 (the mode), P09 (the SAI sentence of its comment), P11 (the dialect sentence of its comment): a shared text of 1.8, listed under P02, on which P09 and P11 conflict when merged; P18 (TLS comment); exclusions (1.7) |
| `dsecompat/DseDialectTestBase.java` | P13, P20 (`hidden_columns`); listed under P13 |
| `net/DseTlsPorts.java` | P18 (all), P22 (a clause of the class javadoc, listed under P18) |
| `net/DseHandshakeTest`, `net/DseDialectVersionsTest` | P11 (the tests), P12 (the gossip test of `DseHandshakeTest`, the presumption and restart methods of `DseDialectVersionsTest`, their javadocs), P18 (`DseHandshakeTest.legacySslPortOnlyForPre40PeersInDse6Mode`); listed under P11 (decision 3dw) |
| `tools/nodetool/CompatStatusTest` | P02, P05, P06, P09, P11, P12, P16, P17: one `DSE_6` method each for P02, P05, P09, P16 and P17 (`printsTheDialectPeersAndTheRefusalsInDse6Mode`, `printsTheRecordInDse6Mode`, `printsTheSaiVersionPinInDse6Mode`, `printsTheAccessControlCheckInDse6Mode`, `printsTheNonCoreTracesInDse6Mode`), the other methods as listed per patch; three methods of 1.8 (`printsModesAndPeerVersions`, `printsTheRefusalsByReason`, `attributesOfAnEarlierServerBuildAreUnknown`) are extended by several patches, along one chain since the restack of decision 3dx; `aDseNodeKnownFromGossipOnlyWithoutTheMode` is extended along one chain (P05, P11, P12, P16) |
| `dsecompat/Dse6ModeSmokeTest` | P02 (the tests), P09 (the SAI property, the call of `assertSaiVersionPinned(cluster, out)` and its helpers), P11 (the assertion of the mode's WARN), P15 (the class javadoc) |
| `net/DseCompatTest` | P02, P12 (the assertion of the `dse_version` refusal) |
| `io/sstable/metadata/MetadataCollectorDse6Test` | P02, P15 (a comment) |
| `auth/CassandraAuthorizerDse6Test`, `auth/CassandraAuthorizerDseRowsTest`, `auth/CassandraAuthorizerDseNamesTest` | P06 (the tests); P14 and P15 (`CassandraAuthorizerDse6Test`: the class javadoc, comments), P16 (`CassandraAuthorizerDseRowsTest`: source strings and javadocs), P23 (`CassandraAuthorizerDseNamesTest`: the class javadoc; P23 where the plan said P22, decision 3dy), listed under P06 |
| `service/Dse6StartupChecksTest` and `service/DsePeersRecordTest` (their class javadocs too, listed under P05), `dsecompat/Dse6GuardsTest`, `dsecompat/Dse6GossipTest` (its comments and the javadoc of `formerDseNodes` too, P15's, listed under P13), `nodes/CC4NodesFileReaderDseTest`, `net/V11SerializationAuditTest` and `net/Dse6RefusedVerbTest` (their class javadocs and comments too, listed under P10), `db/filter/ColumnFilterTest`, `index/Dse6IndexClassesTest` | split by method, as listed per patch |
| `service/reads/repair/BlockingReadRepairTest` | P10 (the tests), P13 (a sentence, listed under P10) |
| `dsecompat/Dse6RollbackArtefactsTest` | P13 (the test), P15 (the clause on the repair refusal, listed under P13; decision 3dx) |
| `dsecompat/DseBatchlogStateTest`, `dsecompat/DsePaxosStateTest`, `service/paxos/uncommitted/DsePaxosRowsTest` | P19 (the tests), P15 (the repair refusal and the guard comments, by the sibling rule of 1.8; listed under P19, decision 3dx) |
| `db/view/DseViewWireFormatTest` | P20 (the tests), P15 (the comment on `allowDdl` and the switch of the mode around `importInto`, by the sibling rule of 1.8; decision 3dx), P26 (the methods of the view updates DSE stored, decision 3dz) |
| `tools/dsepreflight/NodeInspector.java`, `tools/dsepreflight/NodeReport.java` | P22 (all but what follows), P23 (the schema inspection, `access_controls`, the `Materialized views` step), P24 (`DEFAULT_STORAGE_PORT`, `AGGREGATE`, the aggregate's wording of the steps and javadocs); decision 3dy |
| `tools/dsepreflight/DsePreflight.java` | P22 (node mode), P23 (the quieting of `StatsMetadata`), P24 (`--aggregate`, `printAggregate`, the aggregate's misuse), P25 (`--paxos-rollback` and its options, the misuse order, the error prefix, the help header and footer); decision 3dy |
| `tools/dsepreflight/DseTableReader.java` | P22 (the table directories, the table from the sstable headers), P23 (the reading of rows, the refusal of a `big` sstable there), P25 (the read of a snapshot, `readSSTable`, `sstablesIn`, `isTableDirectoryName`, the refusal of a `big` sstable in `readSSTable`); decision 3dy |
| `tools/dsepreflight/SchemaInspector.java` | P23 (all), P24 (the end of the `AUTH_REPLICA` note); decision 3dy |
| `tools/dsepreflight/ClusterAggregate.java` | P24 (all but the skip of rollback reports), P25 (the skip of `PaxosRollbackReport.KIND`, `PAXOS_ROLLBACK_REPORT_SKIPPED`); decision 3dy |
| `tools/bin/dsepreflight` | P22 (all), P25 (a sentence of its header); decision 3dy |
| `tools/dsepreflight/DseNodeFixture`, `DsePreflightTest`, `DsePreflightToolTest` | P22 (the node methods), P23 (the schema, view, access-control and non-core methods, `writeRows`, `deletePartitions`, `write`), P24 (the aggregate's usage and helpers made package-visible), P25 (the misuse with `--paxos-rollback`, its help lines, the guard against document references); decision 3dy |

## 3. Dependencies

```mermaid
flowchart TB
    M[main-5.0]
    M --> P00[P00 dtest stop fix]
    M --> P01[P01 fixtures]
    P01 --> P02[P02 flag, on-disk output, compatstatus]
    P02 --> P04[P04 nodes files import]
    P04 --> P05[P05 startup checks, marker, record]
    P05 --> P09[P09 SAI pin]
    P09 --> P08[P08 commit log and hints of DSE]
    P08 --> P10[P10 codec, serializers, read guard]
    P10 --> P11[P11 handshake, framing]
    P11 --> P12[P12 gossip]
    P12 --> P03[P03 DSE local keyspaces]
    P03 --> P06[P06 DSE grants, index classes]
    P06 --> P07[P07 view sstables]
    P07 --> P13[P13 mixed-cluster harness]
    P00 -.-> P13
    P13 --> P14[P14 schema exchange, system keyspaces]
    P14 --> P15[P15 guards, schema freeze]
    P15 --> P16[P16 access-control check]
    P16 --> P17[P17 non-core DSE features]
    P11 --> P18[P18 TLS ports]
    P13 --> P19[P19 batchlog, Paxos state]
    P19 --> P20[P20 view data on the wire]
    P20 --> P26[P26 view updates DSE stored]
    M --> PV[preview branch: main-5.0 + the stack tops]
    PV --> P21[P21 two-DC mixed tests]
    P17 -.-> P21
    P20 -.-> P21
    P18 -.-> P21
    PV --> P22[P22 preflight: node]
    P21 -.-> P22
    P22 --> P23[P23 preflight: schema]
    P23 --> P24[P24 preflight: aggregate]
    P24 --> P25[P25 preflight: Paxos rollback]
```

Solid arrow: the PR's base (stacked). Dotted arrow: must be merged first (join). P05 is on P04 since 2026-10-29
(decision 3du), so that P09, which needs both, has one base; P09 and P11 then have P04 below them, and their joins on
P04 are gone. P08 is on P09 since 2026-10-29 (decision 3dv), so that P10, which needs P08 and continues the chain above
P05, has one base; P10's join on P08 is gone. Since the restack of decision 3dx (the owner: "move them into the chain";
7.2.9 and 7.2.10 decided: (b)), P03, P06 and P07 are in the chain below P13: the chain is P01 → P02 → P04 → P05 → P09 →
P08 → P10 → P11 → P12 → P03 → P06 → P07 → P13 → P14 → P15 → P16 → P17, with P19 on P13, P20 on P19 (decided while the
patches were being prepared, not by the owner, who can overrule it: the owner's wording of the view-batch ERROR changes
P19's code), P18 on P11 and P00 on `main-5.0`. P13 to P17, P19 and P20 merge after P00: without it the in-JVM
`Dse6RollbackArtefactsTest` fails at times on those branches (P00's entry); the graph draws P13's join only, since
nothing above P13 can merge before it (P19 included). The preview branch `dse-to-hcd-server-side-preview` (section 4) is
the base of P21 and P22 (P21's per 7.2.17, decided: (a)), P23 to P25 stacking
on P22; its arrows from the stack tops are merges into it, not drawn. In
merge waves:

1. P00 and P01 (on `main-5.0`), then P02 (on P01).
2. P04, then P05, P09 and P08, in that order, each on the one before.
3. The chain P10 → P11 → P12, and P18 (side, on P11).
4. P03 → P06 → P07 (on P12), then P13 (after P00).
5. On P13, two branches in parallel: P14 → P15 → P16 → P17, and P19 → P20; the sibling rule of 1.8 between P15 or P16
   and P19 or P20. P26 on P20 (decision 3dy), after it.
6. P21; then P22 → P23 → P24 → P25, retargeted from the preview branch to `main-5.0` once every server patch is
   merged.

Before the first PR of the chain P10–P13 is opened, the whole chain is built, and P13's in-JVM tests run on P12's tip
plus P13: the wire code of P10–P12 has no mixed-cluster test until P13. *Met after the fact (decision 3dw): P10, P11
and P12 were opened before that run; the first run of P13's tests on P12's tip plus P13, and on that merged with P00,
P03, P06 and P07, found no failure (P13's entry).*

A dotted arrow is a merge order, not code below the branch (decision 3dw): a patch cut on the chain does not hold P03,
P06 or P07 until they are merged into `main-5.0` and the chain is rebased on it. So P16 and P17 (P06's code, and P03's
for P17's `DseSchemaLoadTest`) and P20 (P07's catalog) cannot be cut on their bases before that, and neither can the
restores of P06's and P07's texts planned for P14 and P15 (7.2.9, 7.2.10). *Solved by the restack (decision 3dx): P03,
P06 and P07 are below P13, so P14 to P17 and P20 hold their code and their texts. The restack (three review rounds)
rebased PR #79 on P12, #82 on P03, #83 on P06 and #91 on P07, and P14 and P19 on the new P13; its one conflict was P06's
first commit against the `compatstatus` sections of P05, P09, P11 and P12 (1.8). The cost: P03, P06 and P07 merge only
after P12, and the chain from P04 to P16 is fourteen deep (risk 7.3.5).*

## 4. Branches and pull requests

* Before cutting: sync `eolivelli/main-5.0` with `origin/main-5.0`, merge `origin/main-5.0` into
  `dse-to-cc5-integration` (as in stage 15 (a)), refresh the code-only view on that base, and cut the patches from it.
  The patches then start from the same `main-5.0` as their PRs, and the one textual conflict (`BatchlogManager`,
  DB-1314) is resolved once, on the integration branch. *Done 2026-10-27 (decision 3dn, recorded 2026-10-28):* the
  fourth sync with `main-5.0` (fork PR #76, stage 15 (a)) merged `eolivelli/main-5.0` at `b8bdd16490`, the new merge
  base (it was `8cccc5f3ed9`); the `BatchlogManager` conflict was in the imports only, both kept. The code-only view was
  not refreshed (it is refreshed only when the owner asks): the patches are cut on `main-5.0` at `b8bdd16490` from the
  code of `dse-to-cc5-integration` (P00's and P01's files equal the integration branch's at `cacea6614f`, except
  `Instance`, which there also carries the DSE 6 startup calls of later patches).
* Branches: `dse6/pNN-<topic>` on github.com/eolivelli/cassandra, for example `dse6/p01-fixtures`, `dse6/p02-flag`,
  `dse6/p11-handshake`, `dse6/p22-preflight-node`. Each is cut in its own worktree from its base.
* One PR per patch, base `main-5.0` or the branch of the patch it stacks on (section 2). Several commits inside a PR are
  allowed (for example the patch, then the review fixes); the PR title is `HCD-608: ` followed by the patch title (the
  next item). Commit messages and PR bodies follow the project's rules; each PR body lists its behaviour outside
  `DSE_6` (1.2), its gate, its cleanups and its joins.
* `HCD-608: ` starts the title of every PR of the series and the subject of every commit of those PRs (decision 3dt; the
  owner, on 2026-10-28: "All the PR titles and commit messages should start with HCD-608, because that's the umbrella
  ticket for the initiative, when you have time please fix all the current dse6-split patches and follow this pattern
  for all the patches related to this initiative"): `HCD-608: <patch title>` (section 2). The commits of
  `dse-to-cc5-split-fixes` are not PR commits and keep their form ("DSE 6 compatibility, split Pnn: …"), as do the other
  commits of the integration branch (documents merges, the owner's own commits). The same day every PR of the series was
  retitled and its commits rewritten with the same trees (P00 `4769ec8a41`, P01 `76f1ba1b2e`, P02 `e55812f7b5`, P03
  `93d626976f`, P04 `bbb3661e1b`, P05 `f199f07b5c`; P06 was opened with that subject). Check before each push:
  `git log --format=%s <base>..<branch>` prints only subjects that start with `HCD-608: `.
* The PR title also carries the patch number, the commit subjects do not (decision 3du; the owner, on 2026-10-29: "let's
  add to the PR title also the sequence number of the patch (P01, P02...), not in the commit message. please update them
  now"): the PR title is `HCD-608: [Pnn] <patch title>`, the subject of each of its commits stays
  `HCD-608: <patch title>`. The nine open PRs were retitled the same day: #75 `[P00]`, #77 `[P01]`, #78 `[P02]`, #79
  `[P03]`, #80 `[P04]`, #81 `[P05]`, #82 `[P06]`, #83 `[P07]`, #84 `[P08]`; each later PR is opened so (P09: #85,
  `HCD-608: [P09] …`; P10: #86, `HCD-608: [P10] …`; decision 3dw: P11 #88, P12 #89, P18 #90, P13 #91, each
  `HCD-608: [Pnn] …`; decision 3dx: P14 #92, P19 #93, P15 #95, P20 #96, P16 #97, P17 #98, and the mock PR of the preview
  branch, #94, `HCD-608: [PREVIEW] …`; decision 3dy: P22 #99, P23 #100, P24 #101, P25 #102, P21 #103; decision 3dz:
  P26 #104). The title of
  P00's port, `datastax/cassandra#2733`, was not changed (the owner ports with the skill, which matches an origin PR by
  its head branch before its title; not checked, the gh token not being authorized for the datastax organization's
  single sign-on). Check before each push: `gh pr view <n> -R eolivelli/cassandra --json title` starts with
  `HCD-608: [Pnn] `.
* Every commit of a PR of the series has the author `Enrico Olivelli <enrico.olivelli@ibm.com>` (decision 3ds; the
  owner, on 2026-10-28: "Please amend all the dse6-split commits so that the git author is enrico.olivelli@ibm.com").
  P00 to P04 were rewritten that day with the same trees, the committer unchanged and a trailing blank line added to
  each message by the rewrite: P00 `024e4b5ff7`, P01 `6ee0b0901e`, P02 `995026f296`, P03 `ae25dee2ce`, P04
  `26c0f352e5`. The `HCD-608: ` rewrite (the item above) left trailing blank lines too; later the same day the messages
  of P00 to P06 went through `git stripspace`, the same trees, and no message ends with an empty line any more (3ds's
  note that each ends with one is outdated, decision 3dt). The heads since: P00 `86c8705c39`, P01 `db3552a989`, P02
  `3f8cc78756`, P03 `ee9089be56`, P04 `244879399b`, P05 `e24b7f7efd`, P06 `2ab06cc0f8`, each force-pushed with a lease.
  Check before each push: `git log --format='%an <%ae>' <base>..<branch> | sort -u` prints that author only. Since
  then (decision 3du): P06 got its second commit, `dd4e0e3e85`; P05 was restacked on P04 as `6e0f8fc39e`; P07 was
  opened with two commits (head `3265fd93e0`), P08 with one (`122f18c75a`) and P09 with one (`ac5c1a2c3f`), each with
  that author and the subject `HCD-608: …`. Then (decision 3dv): P08 was restacked on P09 as `01722bd817`; P07 got its
  third commit, `33233102af`; P10 was opened with one commit, `4cc064840c`; the same author and subject prefix. Then
  (decision 3dw): P11 (`874b36252f`), P12 (`ad0fe66942`), P18 (`7dd3453655`) and P13 (`b2bd37d202`) were opened with
  one commit each, the same author and subject prefix. Then (decision 3dx): the restack (below) rewrote P03, P06, P07,
  P13, P14 and P19, and P15 (`be1fd14788`), P20 (`7255ad8d9e`), P16 (`fdb49d804d`) and P17 (`6e1d0ee6ef`) were opened
  with one commit each,
  the same author and subject prefix, committed with the IBM address too. Then (decision 3dy): P22 (`ba13ced3d3`), P23
  (`49e59dc403`), P24 (`35094ffb65`), P25 (`52af03c110`) and P21 (`9d13ffbccc`), one commit each, the same author,
  committer and subject prefix. Noted when the restack was checked: the
  commits of P00, P01, P02, P04 and P05 have the IBM author but the owner's personal address as committer (the
  rewrites of 3ds and 3dt kept the committer); the rule of 3ds names the author only, and whether the skill should
  check the committer is not settled.
* The port to `datastax/cassandra` (`origin`) is done with the owner's Bob skill `.bob/skills/dse6-pr-sync` (on
  `dse-to-cc5-integration`, `3f7e444818`, decision 3ds; the owner: "FYI I have pushed a new Bob skill in the
  integration branch that will allow me to sync the PRs in eolivelli with datastax/cassandra"): it lists the PRs with
  the label `dse6-split` and their counterparts on `origin`, ports them and marks the ported ones. Fixed at the owner's
  request ("please fix the skill and push"; decision 3dt): `fa9a69efa5` on `dse-to-cc5-integration` (author
  `enrico.olivelli@ibm.com`, seven review rounds): base `main-5.0`; the author checked on the PR's own commits only
  (`--check <n>`); the next step of each PR decided by its script (`PORT`, `UPDATE`, `LABEL`, `RETARGET`, `WAIT`,
  `OWNER`, `STOP`, `DONE`); stacked PRs ported only while the lower one is open on `origin`, with its branch as base;
  the matching of origin PRs in every state, a merged one counting as ported; a rebase onto `origin/main-5.0` once the
  lower origin PR is merged, the skill's one force-push. The owner confirmed its three choices (2026-10-28), verbatim:
  "1. yes drafts stay draft 2. yes 3. yes": a draft eolivelli PR opens a draft origin PR; new commits on top of an
  open origin PR are pushed as a fast-forward after consent (`UPDATE`); the restack of an origin PR after a lower
  branch changed is left to the owner (an `OWNER` line, which the skill never runs; reversed by 3dv at the owner's
  request, the next item). Porting needs the gh token authorized for the datastax organization's SAML single sign-on:
  without it the skill reads `datastax/cassandra` through unauthenticated REST and refuses `PORT`, `UPDATE` and
  `RETARGET`.
* The skill ports the whole series and handles the stacking (decision 3dv; done, decision 3dw, the next item). The
  owner, on 2026-10-29, verbatim: "can you please update the skill that syncs the PRs from eolivelli to datastax to
  allow to port all the PRs and handle the stacking ?", then "I also want PRs on datastax/cassandra to be labeled with a
  dse-to-hcd2 label", and "I have already created the label in datastax/cassandra" (the label `dse-to-hcd2` exists
  there). The design: the eolivelli fork is the source of truth, and the `dse6/*` branches on `datastax/cassandra` and
  the bases of the origin PRs mirror it; the skill shows one plan for the whole series and asks for one consent for it;
  it restacks the `dse6/*` branches on `datastax/cassandra` with `--force-with-lease` when a lower branch changed or
  moved on the fork (a restack such as P08's on P09); after a lower PR is squash-merged on `datastax/cassandra`, it
  rebases the stack above it and pushes it to `datastax/cassandra` and to the eolivelli fork; every origin PR of the
  series gets the label `dse-to-hcd2`, the ones already ported included (P00's `datastax/cassandra#2733` among them).
  This reverses the owner's earlier answer 3 of 3dt ("the restack of an origin PR after a lower branch changed is left
  to the owner"), at the owner's request. When this round was recorded the new skill was not on the integration branch
  yet (its last change there is still `fa9a69efa5`), while the origin PRs already had the label (the ports, below).
* The skill as pushed (decision 3dw). The owner, on 2026-10-29, verbatim: "You can push the skill, I will test it from
  Bob". On `dse-to-cc5-integration`: `bbd29b2307`, "Extend dse6-pr-sync Bob skill: sync the whole series in one plan,
  restack origin branches" (the integration branch fast-forwarded from `3c5c9f9a52`; one review round, 23 findings fixed
  or answered; a second round and a fresh run against the real repositories skipped at the owner's request), then
  `629b55a21a`, "Add the mock test suite of the dse6-pr-sync Bob skill", both with the author `enrico.olivelli@ibm.com`.
  The design as implemented: each PR's next step is a set of actions joined by `+` (`PORT`, `UPDATE`, `RESTACK`, `BASE`,
  `ORIGIN_LABEL`, `LABEL`, `RETARGET`), and `SKIP` marks the PRs above a `STOP` or an `OWNER`; the PRs are evaluated in
  topological order, base before upper; `--plan` writes one plan script for the whole series under
  `~/.cache/dse6-pr-sync/` (`plan-<id>.sh`), with one consent line, which runs once, expires after two hours and
  re-checks every SHA, base and state it read before it writes; `RESTACK` force-pushes the eolivelli head to the origin
  `dse6/*` branch with a lease, `BASE` changes an origin PR's base; `RETARGET` rebases the whole stack above a PR
  squash-merged on `origin` in a temporary worktree, fast-forwards the fork's `main-5.0`, pushes the rebased branches to
  the fork, retargets the fork's first PR to `main-5.0`, then pushes them to `origin` and retargets the origin PR, one
  atomic push per repository with leases; `PORT` opens the origin PR with the label `dse-to-hcd2`, a missing label there
  being a `STOP`. Four questions were put to the owner, who answered, verbatim, on 2026-10-29: "1. OK 2. OK 3. it's
  fine, no change to the skill 4. please commit the tests for the skill" (7.1.24): (1) the fast-forward push of the
  fork's `main-5.0` in `RETARGET`: kept; (2) a stop between the push to the fork and the base change of the fork's PR
  ends in an `OWNER` line with the command to run: kept; (3) a `STOP` PR inside a stack that a `RETARGET` rebases,
  whether to restack it later or skip the whole stack: no change to the skill; (4) whether to commit the mock harness,
  kept out of the repository until then: committed. The suite is `629b55a21a`: `.bob/skills/dse6-pr-sync/test/`
  (`test.py`, `fakegh.py`, `README.md`), 23 scenarios (169 checks as last run) against two local bare repositories and a
  fake `gh` and `curl`, never GitHub, each run of the status script checked to be read-only; the skill never runs it.
  The same commit prints the author problem in the status table as it is (`BAD AUTHORS: …` and/or `MISMATCH: …`), where
  it printed "BAD: BAD AUTHORS". The owner tests the skill from Bob.
* The preview branch (decision 3dx). The owner, on 2026-10-29, verbatim: "we need some dse-to-hcd-server-side-preview
  branch so that you can send the preflight tool PR against it" (7.1.26), and on Q5 of the expanded questions: "b (you
  can have a mock PR to help keeping the branch in sync)" (7.1.31). `dse-to-hcd-server-side-preview` is `main-5.0` plus
  a `--no-ff` merge of the top of each server-side stack, with the author and committer
  `Enrico Olivelli <enrico.olivelli@ibm.com>` (merge commits of the preview must use the IBM address); it is rebuilt and
  force-pushed whenever a merged stack changes, to the eolivelli fork and to the IBM mirror, and kept in sync on
  `datastax/cassandra` by the skill. First built as `71560ee3eb` (merges of P00, P14, P18 and P19); rebuilt as
  `5db14273ea` (P00, P15, P18, P19) once P15 was open, then as `9650ef15fb` (P00, P15, P18, P20), and, once P17 was
  open, as `f228cb324a` on `main-5.0` at `b8bdd16490`: merges of `dse6/p00-dtest-instance-stop`, `dse6/p17-non-core`
  (the chain P01 to P17), `dse6/p18-tls-ports` and `dse6/p20-view-wire` (P19 and P20); P21 is not in it. The mock PR is
  fork PR #94, `HCD-608: [PREVIEW] DSE 6 compatibility: server-side patches, base of the preflight tool PRs (do not
  merge)`, draft, label `dse6-split`, base `main-5.0`, head the preview branch; it is never merged, its body lists what
  the branch merges, and it is closed once the server-side PRs are in `main-5.0` and the preflight PRs are retargeted
  there. P22 to P25 target the preview branch on both repositories, P21 too if the owner agrees (7.2.17). *Opened
  (decision 3dy): P22 (#99) and P21 (#103) on the preview branch at `f228cb324a`, P23 (#100) on P22, P24 (#101) on P23,
  P25 (#102) on P24; P21 per 7.2.17's recommendation, which the owner then chose (7.1.38). The preview branch was not
  rebuilt in this round: `f228cb324a` differs from the integration branch by P21 to P25, the excluded files of 1.7 and
  the six files of the sibling rule not restored yet (section 5).* *Rebuilt (decision 3dz), after the follow-ups of
  P15, P18 and P20, the restack of P16 and P17 and P26: `a7b7c2fcf5`, on `main-5.0` at `b8bdd16490`, merges of
  `dse6/p00-dtest-instance-stop`, `dse6/p17-non-core` (the chain P01 to P17), `dse6/p18-tls-ports` and
  `dse6/p26-view-stored-updates` (P19, P20 and P26), author and committer the IBM address; the body of the mock PR #94
  updated. P21 (`17ac3d75af`) and P22 to P25 (`180569f3ab`, `b8a9327335`, `2af97becd5`, `bb7eb312ad`) rebased on it,
  P22 amended for 7.2.19, the others the same patches.* Open, for the owner: whether the origin PR of the
  preview carries the label `dse-to-hcd2`, which every origin PR of the series has (7.2.15). *Decided (decision 3dy,
  "7.2.15: let's keep it", 7.1.36): it keeps the label; no change to the skill.*
* The skill and the preview branch (decision 3dx): `0111d9ac94` on `dse-to-cc5-integration`, "Teach the dse6-pr-sync
  Bob skill the server-side preview branch" (author `enrico.olivelli@ibm.com`; the mock suite now 25 scenarios, 205
  checks): the preview branch is accepted, besides `dse6/*`, as a head and as a base; after a rebuild it is a `RESTACK`
  with a lease, under the same consent rules; it is never rebased by a `RETARGET` nor taken for a merged lower PR; a PR
  stacked on it keeps it as base until the owner rebases it and changes the base on the fork, the skill then mirroring
  the `BASE` change; only the preview PR may have merge commits among its own commits; `STOP` when the preview PR is not
  a draft, lacks the title prefix or is not on `main-5.0`, when a PR merged into the preview has it as base, when an
  origin PR was retargeted onto it by someone else, or when a PR has more commits than GitHub lists; nothing is synced
  when the origin preview PR shows merged.
* The restack (decision 3dx, 2026-10-29; the owner: "move them into the chain", 7.1.25): P03 (`2ada826a20`), P06
  (`a5800076ca`, two commits), P07 (`071c060034`, three commits) and P13 (`fa38d73192`) rebased into the chain, and P14
  (`ded2a3386f`) and P19 (`dc096521d7`) on the new P13; the fork PRs' bases changed (#79 to `dse6/p12-gossip`, #82 to
  `dse6/p03-dse-local-keyspaces`, #83 to `dse6/p06-auth-index`, #91 to `dse6/p07-view-sstables`). The origin ports of
  P03, P06 and P07 (`datastax/cassandra` #2738, #2741, #2742) still have their earlier heads and bases: the skill
  restacks them (`RESTACK`, `BASE`), with P13, P14 and P19 once they are ported. Three review rounds. The PR bodies of
  P13 to P16 and P20 say "merges after #75". *Done (decision 3dz): the three origin ports restacked, P13, P14 and P19
  ported (above); P26's PR body says "merges after #75" too.*
* The first port (decision 3dt): P00 is `datastax/cassandra#2733` (same title, head `86c8705c39`, base `main-5.0`),
  opened on 2026-10-28 and marked ready for review by the owner the same day. The fork PR #75 has the comment "Ported to
  datastax/cassandra: https://github.com/datastax/cassandra/pull/2733" and the label `dse6-ported-to-origin`, which the
  skill adds to every ported PR (`gh pr list -R eolivelli/cassandra --label dse6-ported-to-origin` lists them).
* The next ports (decision 3dv, found when this round was recorded): on 2026-10-29 the owner ported P01 to P10, as
  draft origin PRs with the fork PR's title and head, each on the origin branch of its base: `datastax/cassandra` #2736
  (P01, base `main-5.0`), #2737 (P02, base `dse6/p01-fixtures`), #2738 (P03, `main-5.0`), #2739 (P04, `dse6/p02-flag`),
  #2740 (P05, `dse6/p04-nodes-import`), #2741 (P06, `dse6/p02-flag`), #2742 (P07, `dse6/p02-flag`, head `33233102af`,
  its third commit included), #2743 (P09, `dse6/p05-startup-checks`), #2744 (P08, `dse6/p09-sai-pin`, head
  `01722bd817`) and #2745 (P10, `dse6/p08-commitlog-hints`). The fork PRs have the comment "Ported to
  datastax/cassandra: <link>" and the label `dse6-ported-to-origin`. Every origin PR of the series, P00's #2733
  included, carries the label `dse-to-hcd2` (checked through the unauthenticated REST API at the end of this round).
  Then (decision 3dw, found when that round was recorded): P11 as `datastax/cassandra#2748` (base `dse6/p10-codec`),
  P12 as #2749 (base `dse6/p11-handshake`) and P18 as #2750 (base `dse6/p11-handshake`), drafts with the fork PR's
  title and head, label `dse-to-hcd2`; the fork PRs #88, #89 and #90 have the comment and the label
  `dse6-ported-to-origin`. P13 (#91) is not ported yet. *Then (decision 3dz, found when that round was recorded): on
  2026-10-30 the owner ported every other PR of the series, P13 as `datastax/cassandra#2751`, P14 #2752, P19 #2753, the
  preview's mock PR #2754, P15 #2755, P20 #2756, P16 #2757, P17 #2758, P22 #2759, P23 #2760, P24 #2761, P25 #2762,
  P21 #2763 and P26 #2764, drafts with the fork PR's title, head and base, label `dse-to-hcd2`; the fork PRs have the
  comment and the label `dse6-ported-to-origin`. The origin ports of P03, P06 and P07 now have the restacked heads and
  bases (#2738 on `dse6/p12-gossip`, #2741 on `dse6/p03-dse-local-keyspaces`, #2742 on `dse6/p06-auth-index`), and
  every origin head equalled its fork PR's (checked through the unauthenticated REST API when this round was
  recorded), but those of the preview branch and of P21 to P25, which their rebuild and rebase then moved on the fork:
  on `datastax/cassandra` they are still at `f228cb324a`, `9d13ffbccc`, `ba13ced3d3`, `49e59dc403`, `35094ffb65` and
  `52af03c110` (`git ls-remote`), for the skill to sync.*
* Every PR of the series carries the GitHub label `dse6-split` (decision 3dp; the owner, on 2026-10-28: "can you please
  mark each PR of this series with a GH label ? I will use that label to check the status of the porting to origin").
  The label exists on github.com/eolivelli/cassandra; #75, #77, #78, #79, #80, #81, #82, #83, #84, #85, #86, #88, #89,
  #90, #91, #92, #93, #95, #96, #97, #98, #99, #100, #101, #102, #103 and #104 carry it, as does the mock PR #94 of the
  preview branch (decision 3dx), and
  each later PR gets it when it is opened (`gh pr create … --label dse6-split`, or `gh pr edit <n> --add-label
  dse6-split`). The series at a glance: `gh pr list -R eolivelli/cassandra --label dse6-split --state all`.
* A lower patch changes (review fixes): rebase every branch above it, lowest first, `git rebase --onto dse6/p10-codec
  <old tip of p10> dse6/p11-handshake`, then push with `--force-with-lease`. Keep the old tips (`git rev-parse` before
  the rebase) in the PR conversation or a local note; never merge a lower branch into an upper one.
* A lower patch is merged into `main-5.0`: retarget the upper PR to `main-5.0`, then `git rebase --onto origin/main-5.0
  <tip of the merged branch> dse6/p11-handshake` (with a squash merge the merged branch's commits are not in `main-5.0`,
  so the `--onto` form is required). Join patches are rebased the same way once their joins are merged.
* `main-5.0` moves during the review: rebase the bottom of each stack, then the rest as above. Merge `origin/main-5.0`
  into the integration branch at the same time (section 6).

## 5. Completeness check

The union of the patches must equal the code of the integration branch, minus the exclusions of 1.7. Since every
cleanup and every piece of new code (7.1.4) is also made on the integration branch (section 6), the allowed difference
is the exclusions and nothing else.

Script, run after each patch is opened or changed, in a scratch worktree:

```sh
S=<scratch directory>; PATHS="src test conf build.xml tools .build ide .gitignore"
git fetch --multiple eolivelli origin
git worktree add --detach $S/split-check origin/main-5.0 && cd $S/split-check
# the top of every stack contains its bases: merging the tops is the union
# a conflict stops the loop. If it is only on what 1.8 lets sibling branches extend side by side, resolve it with the
# integration branch's content, `git commit --no-edit`, and run the loop again over the tops not merged yet; any other
# conflict is a split error
for b in $(cat $S/patch-tops.txt); do git merge --no-ff --no-edit "eolivelli/$b" || exit 1; done
git diff --stat eolivelli/dse-to-cc5-integration HEAD -- $PATHS
git diff eolivelli/dse-to-cc5-integration HEAD -- $PATHS > $S/split-check.diff
cd - && git worktree remove --force $S/split-check
```

* The conflicts 1.8 allows are on the shared texts and on the `compatstatus` code of sibling branches, and in
  `CompatStatusTest` on three methods only (`printsModesAndPeerVersions`, `printsTheRefusalsByReason`,
  `attributesOfAnEarlierServerBuildAreUnknown`), and in `Dse6ModeSmokeTest` between P09's SAI lines and P11's WARN
  assertion. The `DSE_6` methods of `CompatStatusTest` are one per patch: two sibling branches that add theirs at the
  same place meet there, and both methods are kept, in the integration branch's order; a difference inside one of them,
  or a method named `printsTheRecordAndTheRefusalsInDse6Mode` (gone from the integration branch, decision 3dp), is a
  split error. *Since the restack of decision 3dx those patches are on one chain and no longer meet there; the tops are
  P17's (or P16's while P17 is not open), P20's, P18's and P00's, and the conflicts left are those of the sibling rule
  of 1.8: P15's and P20's sentence of the javadoc of `DseViewHiddenColumnCatalog`, and any other text the sibling
  rule names (the startup calls of `CassandraDaemon` and `Instance`, which P16 and P20 both touch, for example), each
  resolved with the integration branch's content.*
* Run with every patch open (decision 3dy, 2026-10-30): `main-5.0` at `b8bdd16490` and the tops of P00, P17, P18,
  P20, P25 and P21, against the integration branch at `612b479b15`. One conflict, the sibling rule's: P15's and P20's
  sentence of the javadoc of `DseViewHiddenColumnCatalog`, resolved with the integration branch's content. The diff
  then holds 12 files and no split error: the six of the exclusions of 1.7 (the `bdp/` entry of `.gitignore`,
  `conf/cassandra.yaml`, `conf/cassandra_latest.yaml`, `test/conf/latest_diff.yaml`,
  `DefaultMemtableConfigurationTest`, `MixedModeReadWriteTest`), and six of the sibling rule, restored by whichever of
  the two patches of each pair merges second (listed under P15, P19 and P20): P15 and P19, the suffix
  ": repair is refused while it is in progress" of `repairWhen` in `BatchlogManager` with `DseBatchlogReplayTest`, the
  guard comments of `DseBatchlogStateTest`, in `DsePaxosStateTest` the javadoc, the guard comments and the assertions of
  the repair refusal with the import of `NodeToolResult`, and the clause ": DSE_6 refuses DDL and import" of
  `DsePaxosRowsTest`; P15 and P20, the comment on `allowDdl` of `DseViewWireFormatTest` and the switch of the mode to
  `NONE` around its import.
* Run again with the follow-ups and P26 (decision 3dz, 2026-10-30), with `git merge-tree` in place of the worktree
  (the same merges, no checkout): `main-5.0` at `b8bdd16490` and the tops of P00, P17 (`bdc0f8c00e`), P18
  (`c840621f9c`), P26 (`7c43bffe6e`, which holds P19 and P20), P25 and P21, against the integration branch at
  `c033c63435`. P26's top conflicts on the sibling rule's sentence of `DseViewHiddenColumnCatalog` alone (P26's own
  sentences merge cleanly); P25's top, on the preview branch at `f228cb324a`, which still holds P15 and P16 as they
  were before the follow-up and the restack, conflicts on `Dse6GuardsTest`, `Dse6UpgradeGuardsTest` and
  `Dse6NonCoreTraces`, a stale base the rebuild of the preview settles; each resolved with the integration branch's
  content. Within `PATHS` the diff then holds the same 12 files as above (the six exclusions and the six texts of the
  sibling rule, none of them new), and no split error. Run again once the preview branch was rebuilt (`a7b7c2fcf5`)
  and P21 to P25 rebased, against the integration branch at `2b49cfe285` (P22's remedy ported): the one conflict is
  the sibling rule's sentence of `DseViewHiddenColumnCatalog` (P26's top); the same 12 files, no item of P15 and P26
  for the sibling rule, no split error.
* `patch-tops.txt` lists the open branches that no other branch stacks on, plus nothing for merged patches (they are in
  `origin/main-5.0` already). The integration branch must contain the same `origin/main-5.0` (section 4, first item).
* Expected `--stat`: only `conf/cassandra.yaml`, `conf/cassandra_latest.yaml`, `test/conf/latest_diff.yaml`,
  `test/unit/org/apache/cassandra/schema/DefaultMemtableConfigurationTest.java`,
  `test/distributed/…/dsecompat/MixedModeReadWriteTest.java` and `.gitignore` (the `bdp/` entry), with the hunks of 1.7
  only. Anything else is a missing piece, a stray change or a cleanup not yet ported to the integration branch, but,
  while their follow-up commits are not made, the six files of the sibling rule named above (decision 3dy).
* Per patch: `git diff --name-only <base>...dse6/pNN-<topic>` against the file list of section 2, and a check that no
  file outside `PATHS` changes.
* When every patch is merged: `git diff origin/main-5.0 eolivelli/dse-to-cc5-integration -- $PATHS` shows the
  exclusions only.
* Before P21–P25 merge, and once at the end: the full `NONE` invariance suite (`plan/gate-3ch-unit-classes.txt` and the
  in-JVM classes of `plan/stages.md` section 4) on the top of the stacks.

## 6. Documents and the integration branch

* No document is in a patch (decision 3dm: "Only code changes"). RUNBOOK.md, RUNBOOK-REFERENCE.md, PREFLIGHT.md,
  SECURITY.md, OVERVIEW.md, README.md and the design notes stay on `dse-to-cc5` and
  `dse-to-cc5-integration`. Comments that point at them are cleanups (C2); runtime messages lose their references (C6).
* This plan lives in `docs/dse-to-cc5/plan/patches.md` on `dse-to-cc5`, merged into `dse-to-cc5-integration` as usual.
  The status table (section 8) is updated there as patches move.
* The integration branch stays the reference, equal to the union of the patches (section 5):
  * every cleanup, review fix or new code made in a patch is made on the integration branch too, on a branch
    `dse-to-cc5-split-fixes` (one commit per patch, message naming the patch) merged into `dse-to-cc5-integration`;
  * the order: fix in the patch, port to the integration branch, run section 5; the port is part of "done" for each
    review round;
  * `origin/main-5.0` is merged into the integration branch whenever the patches are rebased on a newer `main-5.0`, and
    as patches merge (their content is then identical on both sides, so the merge is clean);
  * the code-only view is refreshed only when the owner asks.
* On `dse-to-cc5-split-fixes` so far (2026-10-28): `357e1c5f0c` (P00: its review fixes) and `14868e32a0` (P01: its
  cleanups and review fixes), merged into `dse-to-cc5-integration` as `cacea6614f`. The branch started from
  `dse-to-cc5-s14-multidc` at `7821686b8e` (the fourth sync) and was merged into the integration branch directly, not
  through `dse-to-cc5-s14-multidc`. Then `32dad18ee3` (P02: C5 with its callers updated, `DseCompatTest`, the
  `CompatStatus` line for a server without the attributes), built on the integration branch at `212662f107`, which
  the integration branch fast-forwarded to. Then `f7ea1c46e7` (P02: `CompatStatusTest` split into one `DSE_6` method
  per patch, the SAI assertions of `Dse6ModeSmokeTest` in a helper; 1.8), built on the integration branch at
  `6a7280c6e4`, which fast-forwarded to it. Then `031262ddbe` (P03: the new `DseLocalKeyspacesTest`,
  `StorageService.getEffectiveOwnership`, the rewordings of two javadocs and a comment), built on the integration branch
  at `623eb5b853`, which fast-forwarded to it (decision 3dq). Then `d5d5c0e7c3` (P04: the two marker names of C7,
  C1, the review fixes of the nodes import and the messages they reword, with `Dse6RollbackArtefactsTest`,
  `Dse6NonCoreTracesTest` and `Dse6SaiVersionPinTest`), built on the integration branch at `b6839b6281` (the merge of
  3dq's documents), which fast-forwarded to it (decision 3dr). Then `fcbe601220` (P05: C1, C6, the reworded refusals,
  the review fixes of the marker, the record and the startup checks, and P02's "chosen by the callers" in
  `DseCompatRefusals`), built on the integration branch at `fa9a69efa5` (the fix of the owner's skill), which
  fast-forwarded to it; then `3a0f434853` (P06: C1, C2, C6, the review fixes of the authorizer and the no-op index, the
  new tests, the two assertions of `printsDseLoneWriteGrants` dropped), built on the integration branch at
  `b4a137c694`, and merged into it as `ff43ae87d1`, a merge commit, since the owner had pushed `63b6c1d63d` there
  meanwhile (decision 3dt). Then (decision 3du) `13ff7f38fe` (P06: the texts on how DSE stores `MODIFY`, P06's second
  commit, with the javadoc and the two lone-grant warnings of `Dse6AccessControlCheck`), built on `ff43ae87d1` and
  merged into the integration branch as `888ed3cdd3`, a merge commit, the integration branch having merged 3dt's
  documents meanwhile (`abd5805b19`); `f0b3a45ce2` (P07: C1, its review fixes and tests), built on `888ed3cdd3`;
  `4afe9872c5` (P07: the DSE-written view fixture); `164fb26700` (P08: C1, C2, its review changes and tests), each
  built on the one before, the integration branch fast-forwarding to each; then `fe3d4a2b43` (P09: C6, its review
  fixes and tests), built on `164fb26700`, fast-forwarded too. Then (decision 3dv) `e7cffb093c` (P07: the comment of
  the SAI property of `Dse6ViewStartupTest`, made identical to P07's third commit), built on the integration branch at
  `072ec925ee` (the merge of 3du's documents), and `5cb1a69636` (P10: its cleanups and review fixes), built on
  `e7cffb093c`, the integration branch fast-forwarding to each: both branches were at `5cb1a69636`. Then (decision 3dw)
  the owner's skill on the integration branch, `bbd29b2307` and `629b55a21a` (section 4), on `3c5c9f9a52` (a merge of
  `dse-to-cc5`); then `c6debdf154` (P11), built on `629b55a21a`, `07c80efda5` (P12), `5c5f10067d` (P18) and
  `20d642a147` (P13), each built on the one before, the integration branch fast-forwarding to each: both branches were
  at `20d642a147`. Then (decision 3dx), after `3161511b97` (the merge of 3dw's documents): `e19fe7d865` (P19),
  `8893a373d2` (P14), the owner's skill change `0111d9ac94` (section 4), `1cb0c68c4b` (the restack: the reflow of the
  javadoc of `CassandraAuthorizer.maintainsResourceIndex`), `9bdd59de4d` (P15), `1751a64229` (P20) and `703b9d6d6f`
  (P16, which P16's worker pushed to the integration branch itself), each built on the one before, the integration
  branch fast-forwarding to each and mirrored to the IBM remote; then `c5f79d64e4` (P17), built on `703b9d6d6f`: both
  branches were at `c5f79d64e4`. Then (decision 3dy), after `4a6152399d` (the merge of 3dx's documents): `d040ecca9f`
  (P22: its cleanups, review fixes and the check of the hints compression), `84dc15e9ea` (P23), `74c0c885c7` (P24),
  `ed17b13c51` (P25) and `612b479b15` (P21: the comments of the two-DC tests), each built on the one before, the
  integration branch fast-forwarding to each and mirrored to the IBM remote: both branches are at `612b479b15`.
* On the integration branch only (decision 3dt): the owner's `63b6c1d63d`, "Add DSE 5.1 support feasibility report"
  (`docs/dse-to-cc5/REPORT-DSE51-SUPPORT.md`, author `enrico.olivelli@ibm.com`). It is not on `dse-to-cc5`, and it is
  not brought there: the report is the owner's, and it stays where the owner put it. A merge of `dse-to-cc5` into the
  integration branch leaves it in place (`dse-to-cc5` does not touch that path). It is in no patch (a document) and
  not in `OVERVIEW.md` §8's counts (`docs/` is left out).
* Closed (decisions 3dq, 3dr, 3dt): the class javadoc of `DseCompatRefusals` on the integration branch said "chosen
  by the guards"; it takes P02's "chosen by the callers" (7.2.2, decided 2026-10-28: (b)). An exception to the rule of
  one commit per patch: P05's commit on `dse-to-cc5-split-fixes`, `fcbe601220`, ports it and names P02 and the
  decided wording in its message.
* Known, not in any patch: `ant rat-check` on the integration branch fails on this project's own files without a
  license header, which are not product files: every such file of `docs/dse-to-cc5/` (over 4 000 "Unknown Licenses" in
  RAT's report), `AGENTS.md` and the `.bob` skills. The ant output names only the first few (the `.bob` skills'
  `SKILL.md` files, `AGENTS.md`). The patches carry none of them, and the `ant rat-check` of each patch
  opened so far is green.
* Open items (decision 3ds; kept by 3dt, in the entries of P05 and P17 too), texts of the code that the copy of DSE's
  `nodes/` makes inaccurate, for the patch that owns each, then the integration branch. P05's PR is open, so its part
  is a follow-up commit on that PR, with its port on `dse-to-cc5-split-fixes`; P17's is made when P17 is cut. The
  javadoc of the `StartupChecks.checkDse6Artefacts` check (P05) says that a
  run without the mode that wrote Paxos v2 state also wrote trie sstables newer than `bb`, which the `bb` pin outside
  the mode makes false, and its message says "Restore the node from its pre-upgrade snapshot", which holds no `nodes/`
  (the copy of section 3b step 1 does); the message of `Dse6NonCoreTraces` when DSE's node files cannot be read (P17)
  says to "restore them from the pre-upgrade snapshot if they are damaged", which holds no `nodes/`: the copy of the
  runbook's section 3b step 1 does.
* The lab and P08 (decision 3du): the lab's `upgrade-cluster-node.yml` reads the summary line of the hints conversion in
  both forms, the one the HCD 2.0 tarballs it runs write and P08's, with "…, N gone before their conversion, …" and "N
  for an unknown column, " (a regular expression with the two counts optional, an old line giving 0 for them); hints
  dropped for an unknown column count as lost writes, with those of a host not in the ring and of an unknown table; with
  `-e lab_accept_dropped_hints=true` the two WARNs of P08 naming dropped hints are left out of its WARN check, the lost
  hints being accepted (without it they fail the gate, which also catches hints dropped by a start that stopped before
  its summary). Lab commit `c0dbad7`, tested on sample lines of both forms (14 cases), not on a lab cluster; the
  submodule points at it. Once the lab runs only builds with P08, the old form can go, as for the marker names below.
* Open item (decision 3dr): the lab's `rollback-node.yml` removes the import marker under its old names too
  (`.imported-by-cc5-*`, `.cc5-import-marker.tmp`), since the HCD 2.0 tarballs it runs still write them. Once the lab
  runs a build with the rename (P04's), a lab commit drops the old names and the submodule pointer moves here; this
  item is then closed.
* When the integration branch has changed since the split-fixes branch was last merged into it, the next split-fixes
  commit may be built on the integration tip instead, and the integration branch fast-forwarded to it (as for P02);
  the two branches then point at the same commit. The split-fixes branch then also holds the integration branch's
  history, its documents included (since `32dad18ee3`), so its fixes are reviewed commit by commit, not as a diff of
  the branch against `dse-to-cc5-s14-multidc`.
* The renames of C7 land everywhere at the same time, in the patch that owns the name: the patch, the integration code
  (`dse-to-cc5-split-fixes`), RUNBOOK.md and RUNBOOK-REFERENCE.md (the `pre-cc5-` snapshot tag 34 times as of 3ds,
  and the `<copies>/pre-cc5-<timestamp>` directories of the copy of DSE's `nodes/`, which section 4 step 5 finds by the
  tag, so a node upgraded before the rename keeps its copy under the old name;
  `.imported-by-cc5-`, `.cc5-import-marker.tmp`), PREFLIGHT.md, and the lab (its own repository, the submodule
  `docs/dse-to-cc5/lab`: the snapshot tag and marker checks of `upgrade-node.yml`, `rollback-node.yml`,
  `paxos-rounds.yml`, `files/paxos_rounds.py` and its `README.md`, which also names "the cc5 service", then the pinned
  commit moved here). No node in production carries the
  old names; lab clusters upgraded with them are rebuilt from DSE rather than restarted on the renamed code. *The
  marker names, with P04 (decision 3dr):* the runbook and its reference name `.imported-by-hcd-*` and
  `.hcd-import-marker.tmp` (once each in the files removed by a rollback); PREFLIGHT.md names neither marker file;
  in the lab only `rollback-node.yml` names them, and it now removes both the new and the old names, since the HCD 2.0
  tarballs the lab runs still write the old ones (its comment says to keep both until none does); the submodule
  points at that lab commit. The `pre-cc5-` snapshot tag stays until P22 and P25. *The snapshot tag and the
  quarantine, with P22 and P25 (decision 3dy):* the runbook, its reference and PREFLIGHT.md name
  `pre-hcd-<timestamp>` (the snapshot, the copy of the node metadata directory under its name, the quarantine of the
  restore); OVERVIEW.md and SECURITY.md name neither. In the lab, lab commit `cccb5ff`: `upgrade-node.yml` takes
  `pre-hcd-<timestamp>`; `rollback-node.yml` finds this upgrade's tag, `pre-hcd-<timestamp>`, or `pre-cc5-<timestamp>`
  on a node upgraded by an earlier lab commit, and passes it with `--snapshot`, which every build of the tool takes as
  it is, so the lab works with builds from before and after the rename; the lab names its own quarantine,
  `hcd-written-quarantine/<timestamp>`, and reads `cc5-written-quarantine/<timestamp>` instead when an earlier lab
  commit already restored that rollback there (the tool names no quarantine directory); the comments of
  `paxos-rounds.yml` and `files/paxos_rounds.py` and the lab's README follow. Not run on a lab cluster: the playbooks'
  syntax checked, the choice of the tag tried on sample directories. The submodule points at it.
* C6 changes what the documents can rely on: the code no longer cites runbook sections, so check (a) of
  `tools/check-runbook-split.sh` (every citation in `src/java` and `test` maps to an anchor) has nothing left to check
  in the code and is reduced to SECURITY.md and PREFLIGHT.md; check (e) (backticked runbook texts found in `src/java`)
  flags the runbook's quotes of the messages C6 rewords, which the runbook takes over word for word; RUNBOOK.md (once),
  RUNBOOK-REFERENCE.md (four times) and PREFLIGHT.md name `runbook_steps`, which becomes `upgrade_steps`; the citation
  map of `check-runbook-split.sh`, which names it too, empties. The documents
  change with each patch's cleanup, on `dse-to-cc5`. *Done for the tool (decision 3dy): the documents name
  `upgrade_steps` and the step labels, quote the tool's texts as it now words them, and no longer say that the tool
  cites the runbook; `check-runbook-split.sh` accepts the javadoc of `DsePreflightTest`'s guard against document
  references, the one place of the code that still says "runbook", and its citation map keeps its entries, which the
  check now reports as no longer cited.*

## 7. Decisions, risks and open questions

### 7.1 Decisions (3dm, 3do, 3dp, 3dq, 3dr, 3ds, 3dt, 3du, 3dv, 3dw, 3dx, 3dy)

The owner, on this plan's open questions:

1. The fixtures: "Yes, as they are". P01 publishes `test/data/dse-compat` unchanged.
2. Runtime messages that cite the runbook or SECURITY.md: "Drop the references". Cleanup C6.
3. The codename in user-visible names: "Rename to hcd". Cleanup C7, with the documents and the lab (section 6).
4. `optimizer_options` towards DSE 6 peers: "Yes refuse it" (answered on the draft's statement that they were dropped
   silently at version 11). In `DSE_6` the read guard refuses a read that carries them, as it refuses index hints,
   with the DSE-specific message and a count in `compatstatus`. New code in P10. The facts, checked since: CNDB-19234's
   own check refuses such a read already, in generic words and uncounted, whenever the node has a connection pool
   below `VERSION_DS_20`, established or not, to a node of the keyspace's ring, and it runs before the guard; the
   guard acts only for a DSE 6 peer with no pool yet, and once no DSE 6 peer is left while the mode is still `DSE_6`.
   Its form is 7.2.1; option (a) is implemented on the integration branch (`70e73478bd`), for P10, and confirmed
   (7.1.5).
5. The form of that refusal (7.2.1), on 2026-10-28 (decision 3do): "Confirm (a)". The refusal stays in `DseReadGuard`,
   as `70e73478bd` implements it; `main-5.0`'s `OptimizerOptions` is not changed.
6. The texts of each patch, on 2026-10-28 (decision 3do): "Accurate per patch". Rule 1.8.
7. A label on the pull requests, on 2026-10-28 (decision 3dp): "can you please mark each PR of this series with a GH
   label ? I will use that label to check the status of the porting to origin". The label `dse6-split` (section 4).
8. A DSE node started on HCD 2.0 without `internode_compatibility_mode: DSE_6` (P04, on 2026-10-28, decision 3dr), asked
   whether such a start, which imports DSE's node metadata and archives `nodes/` to `nodes.migrated` so that a rollback
   to DSE no longer finds it there, should be refused: "Leave as is". No refusal; the runbook and its reference
   document the effect (section 3b step 3, section 4 step 5, appendix A.2), and P04's PR lists it among its behaviour
   outside `DSE_6` (1.2). A follow-up question is 7.2.3.
9. A copy of DSE's node metadata before the first start (7.2.3, on 2026-10-28, decision 3ds), asked "DSE's nodes/
   directory is not in the pre-upgrade snapshot, so a rollback can end up with no copy of it. Should section 3b, step 1
   also copy nodes/ aside before the first HCD 2.0 start?": "yes". The runbook's section 3b step 1 copies
   `<metadata_directory>/nodes` with `cp -a` to `<copies>/pre-cc5-<timestamp>/nodes`, under the snapshot's name, and
   checks the copy; section 4 step 5 puts it back when `nodes/local` is missing (what HCD 2.0 left moved next to the
   copy) and stops and reports without a copy; the lab's `upgrade-node.yml` and `rollback-node.yml` do the same (not
   validated). Beyond the answer, put to the owner (7.2.4) and approved (item 11): the check at every rollback
   for files DSE cannot read, and appendix A.2 always stopped and reported. The snapshot tag is not renamed in this
   round (C7, with P22 and P25). The owner also approved the runbook corrections of 3dr ("yes").
10. The author of the PR commits, on 2026-10-28 (decision 3ds): "Please amend all the dse6-split commits so that the
    git author is enrico.olivelli@ibm.com". Section 4.
11. The check at every rollback and appendix A.2 always stopped (7.2.4, on 2026-10-28, decision 3dt): "Approve both"
    ((a)). Section 4 step 5 of the runbook runs `dsepreflight` at every rollback and stops and reports on a file DSE
    cannot read; appendix A.2's refusal of a node that already ran without the mode is always stopped and reported.
    The runbook's notes that both awaited approval are gone (not validated, as before).
12. The prefix of PR titles and commit subjects, on 2026-10-28 (decision 3dt): "All the PR titles and commit messages
    should start with HCD-608, because that's the umbrella ticket for the initiative, when you have time please fix
    all the current dse6-split patches and follow this pattern for all the patches related to this initiative".
    `HCD-608: <patch title>` (section 4, section 2's summary); P00 to P05 retitled and rewritten, P06 opened so; the
    messages of P00 to P06 then cleaned with `git stripspace`.
13. The fix of the owner's skill `dse6-pr-sync` (decision 3dt), asked as "please fix the skill and push", and its three
    choices: "1. yes drafts stay draft 2. yes 3. yes" (section 4).
14. The WARN of a `DSE_6` start with no DSE peer known ("no DSE peers found, the mode can be dropped", `plan/stages.md`
    stage 2), found missing when P05 was cut (decision 3dt): "P12 is fine". New code of P12, on both sides.
15. The drain window of the record of DSE peers (P05, decision 3dt), whether P05 should add a final write at drain: "a
    later patch is okay". An open item of P15, the patch that holds the operational code above P05 (P03, the only
    patch that changes `StorageService.drain`, is on `main-5.0` and cannot call `DsePeersRecord`).
16. Whether P06 writes a literal `MODIFY` in `DSE_6` or keeps the pair `UPDATE` + `TRUNCATE`, asked after the
    experiment of 7.2.5 (decision 3dt): "Keep the pair". P06's entry says what follows for a revoke.
17. The corrected texts on how DSE stores `MODIFY` and how to revoke one granted in `DSE_6` (7.2.6, on 2026-10-28,
    decision 3du): "Approve" ((a)). The notes that they awaited approval are gone from `SECURITY.md`, the reference's
    "Security first" item 2 and its Header history, `RUNBOOK.md`'s status block, `OVERVIEW.md` §6 and `README.md`.
18. The wording of the warning of a lone `UPDATE` after the DSE experiment (P06, on 2026-10-28, decision 3du): "no need
    to change the docs to add that level of detail, INSERTs are not much different than UPDATE or DELETE". The warning
    keeps "inserts, updates and deletes"; the documents say "writes", without the detail that the experiment tried
    inserts only.
19. A new DSE-written fixture for P07's facts about DSE (on 2026-10-28, decision 3du), asked whether the four facts the
    first commit assumed should be checked on sstables written by DSE: "Yes, local DSE fixture". P07's second commit;
    P07's entry has the results.
20. A DSE hints file cut short (P08, on 2026-10-29, decision 3du), asked whether to convert its hints up to the cut, as
    a reviewer proposed: "Keep all-or-nothing". Such a file is converted whole or not at all.
21. The patch number in the PR titles (on 2026-10-29, decision 3du): "let's add to the PR title also the sequence number
    of the patch (P01, P02...), not in the commit message. please update them now". `HCD-608: [Pnn] <patch title>`
    (section 4); the nine open PRs retitled.
22. The hints conversion lines in the runbook (7.2.7, on 2026-10-29, decision 3dv): "Approve + add the check" ((b)).
    The notes that they awaited approval are gone from `RUNBOOK.md`'s status block, the reference (its opening note,
    its inline marks, its Header history), `OVERVIEW.md` §6, `README.md` and `plan/runbook-sources.md`; the runbook's
    section 1 ("Required DSE release") checks that DSE's `cassandra.yaml` does not set `hints_compression` and has it
    removed with the restarts of step 2b of the order of work if it does (that step's list names it; the reference has
    the detail, `PREFLIGHT.md` section 6 a row; not validated), and, the key removed, waits until the hints files DSE
    wrote before that restart are delivered. The preflight finding named by (b) is new code of P22.
23. The skill `dse6-pr-sync` for the whole series (on 2026-10-29, decision 3dv): "can you please update the skill that
    syncs the PRs from eolivelli to datastax to allow to port all the PRs and handle the stacking ?", "I also want PRs
    on datastax/cassandra to be labeled with a dse-to-hcd2 label" and "I have already created the label in
    datastax/cassandra". In progress; the design in section 4. It reverses the owner's answer 3 of item 13 (the restack
    of origin PRs left to the owner), at the owner's request. *Done (decision 3dw): the owner, "You can push the skill,
    I will test it from Bob"; `bbd29b2307` on the integration branch (section 4).*
24. The four questions on the skill of item 23 (on 2026-10-29, decision 3dw): "1. OK 2. OK 3. it's fine, no change to
    the skill 4. please commit the tests for the skill". (1) The fast-forward push of the fork's `main-5.0` in
    `RETARGET`, and (2) the `OWNER` line with its command after a stop between the push to the fork and the base change
    of the fork's PR, stay as implemented; (3) a `STOP` PR inside a stack that `RETARGET` rebases: no change to the
    skill; (4) the mock test suite is committed, `629b55a21a`, under `.bob/skills/dse6-pr-sync/test/` (section 4).
25. The restores of P06's and P07's texts and the bases of P16, P17 and P20 (7.2.9 and 7.2.10, on 2026-10-29, decision
    3dx): "1. move them into the chain". Option (b) of 7.2.10, and with it (b) of 7.2.9: P03, P06 and P07 restacked
    into the chain below P13 (the insertion point below P13 was the option as written, chosen while the patches were
    being prepared), P12 → P03 → P06 → P07 → P13; P14 and P15 restore P06's and P07's texts on their own bases; P16, P17
    and P20 hold their code (sections 2 and 3, section 4).
26. A base for the preflight tool PRs (on 2026-10-29, decision 3dx): "2. we need some dse-to-hcd-server-side-preview
    branch so that you can send the preflight tool PR against it". The branch `dse-to-hcd-server-side-preview`,
    `main-5.0` plus merges of the stack tops (section 4); P22 to P25 target it.
27. The advice of a kept DSE batch that writes to a view (Q1 of the expanded questions, on 2026-10-29, decision 3dx; the
    owner, verbatim, for the five: "Q1: b Q2: a Q3: a Q4: a Q5: b (you can have a mock PR to help keeping the branch in
    sync)"): (b), P20 rewords it as new code, in every mode, on both sides (P20's entry); P19 keeps "repair the tables
    it writes to". Two questions follow from P20 (7.2.13, 7.2.14).
28. The SSL fallback with optional internode encryption (Q2, 7.2.11): (a), no code change; the runbook's section 1 and
    `PREFLIGHT.md` to say that with `dc` or `rack` internode encryption `optional: false` is set explicitly in
    `server_encryption_options` on the HCD 2.0 nodes. *Not applied (decision 3dx): with `dc` or `rack` the setting has
    no effect (7.2.11, reopened).*
29. P12's startup WARN with no DSE peer known (Q3, 7.2.12): (a), keep both P12's WARN at startup and P15's periodic
    status line.
30. The preflight finding of `hints_compression` (Q4): (a), approved; whether it blocks was not answered explicitly, and
    the recommendation was to block: P22 blocks and its PR body asks the owner to confirm (P22's entry).
31. How the preview branch is kept in sync (Q5): (b), on `datastax/cassandra` too, by the owner's skill, through a mock
    draft PR that is never merged (fork PR #94; section 4); the skill extended for it (`0111d9ac94`). The label
    `dse-to-hcd2` on the origin PR of the preview is 7.2.15.
32. A DSE 6 node lost for good during the upgrade (a blocker of P15's review, F1, on 2026-10-29, decision 3dx), asked
    with three options (a minimal fix in `NONE` and a runbook procedure; a runbook procedure only; a fix in `DSE_6`
    too): "Fix in DSE_6 too". P15's design (P15's entry), the runbook's procedure "A DSE node lost for good during the
    upgrade" (section 6 of `RUNBOOK.md` and of the reference, appendix A.7; not validated until the lab check planned
    as answer A62, whose prompt the owner has, to run; 7.2.18 for what it does not cover). *Update (2026-10-31, A62 and
    A63): A62, 2026-10-30, a DSE node validated on DSE 6.9.26 in one data center up to its assassination; A63,
    2026-10-31, an HCD 2.0 node validated the same way, with the property of the silence threshold (30 seconds refused
    at startup, 120 taken); step 4 onwards, several data centers, DSE 6.8, the moment a silent node starts to count
    as lost and `NONE` mode (every run in `DSE_6`) still not validated.*
33. The plain fallback of optional internode encryption (7.2.11, reopened by decision 3dx; on 2026-10-30, decision 3dy;
    the owner, verbatim, for 7.1.33 to 7.1.40: "7.2.11: b", "7.2.18: yes", "7.2.17: yes", "7.2.13: yes", "7.2.14:
    translate as a follow-up", "7.2.15: let's keep it", "7.2.16: ye", "P22: block", "P24: yes"): (b), in `DSE_6`
    `OutboundConnection` refuses its plain (non-TLS) fallback towards a peer at a pre-4.0 or unknown version; new code
    of P18 (a follow-up commit on its PR) and of the integration branch, in progress. *Done (decision 3dz): P18's
    `c840621f9c`, the integration branch's `a47965428c`; streaming too, beyond the decision (7.2.21), kept by the owner
    (7.1.41).*
34. "Or repair the view" in the advice of a kept view batch (7.2.13): (b), added; a follow-up commit on P20's PR and on
    the integration branch, in progress. *Done (decision 3dz): P20's `8bce824c5b`, the integration branch's
    `cdfe5b5737`; the repair of the view comes first, on every node.*
35. The view mutations DSE stored on its own disk (7.2.14): translated, as a follow-up: a new patch, P26, "DSE 6
    compatibility: view updates DSE stored on its own disk", on P20 (P26's entry), planned. *Done (decision 3dz): PR
    #104, `7c43bffe6e`; the integration branch's `a19d77fdaa`.*
36. The label `dse-to-hcd2` on the origin PR of the preview (7.2.15): kept ("let's keep it"); the skill unchanged.
37. The silence threshold of a lost DSE node (7.2.16): "ye", read as yes: a system property, named by the worker of
    P15's follow-up commit (1.6 records it once known), documented in the runbook; in progress. *Done (decision 3dz):
    `cassandra.internode_compatibility_mode.lost_node_silence_seconds` (1.6), P15's `8a4b6c9b18`, the integration
    branch's `c033c63435`; the runbook's section 6.*
38. P21's base (7.2.17): (a), the preview branch, where P21 is open.
39. What the removal of a lost node does not cover (7.2.18): (b), the exception extended to an HCD 2.0 node lost during
    the upgrade, and the refusal of a replacement reworded to the removal; a follow-up commit on P15's PR and on the
    integration branch, in progress; the runbook's section 6 entry follows once the code lands, with its texts. *Done
    (decision 3dz): the same commits as 7.1.37; the runbook's section 6 entry is "A node lost for good during the
    upgrade".*
40. P22's `HINTS_COMPRESSION` and P24's `STALE_REPORT` (7.2.19, 7.2.20): "P22: block": blocking, with the check of
    the headers, as recommended; "P24: yes": blocking, 24 hours and 10 minutes. Done in the patches as opened; the
    user-facing documents say both are confirmed.
41. The refusal of the plain fallback in streaming (7.2.21), decided on 2026-10-30: (a), keep P18's refusal of the
    plain-text retry on streaming connections too; no code change, since no streaming with a DSE 6 node works with
    this software anyway.
42. The texts of the preflight's TDE findings (7.2.22), decided on 2026-10-30, the owner, verbatim: "yes, fix; let's not
    spend too much time on TDE, as TDE support will come soon and we will have to remove those gates": (a), the texts
    fixed, with their tests, and no new detection. Done: P22's `d99b74159b` (P23 to P25 rebased) and `57a86d1e49` for
    the integration branch (P22's entry).

43. The follow-ups of P22 and P23 from L06 (2026-10-30), the owner's request: the remedies keep the whole
    `system_key_directory`, its `system/system_table_keytab` included, and the schema's `TDE_TABLE` leaves out the
    four tables `system_info_encryption` encrypts, pointing to the restart and the rewrite when they are still
    encrypted with the setting off; "keep TDE work small; TDE support comes soon and its gates will be removed. Texts
    only, no new detection code." The four tables' finding of their own is taken as within it: it splits an existing
    finding by table name, on the schema rows the tool already read, and reads nothing new. Done (P22's and P23's
    entries).
44. The preflight check of the replication of `system_auth` (7.2.23), decided on 2026-10-31, the owner: (a), add the
    check, blocking, as the runbook's section 1 item 7 requires the replication before the first node. Done (P23's
    entry): the finding `SYSTEM_AUTH_REPLICATION` of the schema inspection, a follow-up commit on P23's PR (P24 and P25
    restacked on it) and on the integration branch; blocking, in the mixed phase too, when the replication can no longer
    be changed, with the remedy to upgrade no further node and report to the upgrade owner, as for DSE's legacy TLS port
    (decided while implementing, not by the owner, who can overrule it); the runbook's section 1 items 0 and 7, the
    reference and `PREFLIGHT.md` say the tool checks it. Also decided while implementing, the same way: the check covers
    `system_auth` only, as the owner's instruction for it names (option (a) of 7.2.23 also named the other keyspaces of
    item 7 with several data centers; they stay a check by hand, and the tool says so; *superseded on 2026-11-01,
    7.1.47*); every data center the nodes files record is held to three replicas, or its nodes, not only the node's own,
    as item 7 asks of each; "keep a higher replication factor" read as up to the nodes of the data center, since more
    replicas than nodes can raise `LOCAL_QUORUM` (five on three nodes need all three up): the tool blocks such a factor
    where it raises the quorum, its `ALTER` lowers any such factor to the nodes when they are all counted, and item 7 of
    both runbook files says so. With them, the nodes counted taken as a lower bound when the data centers of the nodes
    are not all known. *The owner's answers to these five choices, 2026-10-31: (1) blocking in the mixed phase, with the
    remedy to upgrade no further node: yes. (2) Every data center held to three replicas, or its nodes: no, "we should
    support also upgrading single nodes installations (or datacenters with 1 node), like small development clusters. I
    would not focus too much on the number 3". (3) `system_auth` only: yes (superseded on 2026-11-01, 7.1.47). (4) A
    factor above the nodes flagged and lowered to them: okay. (5) The data centers not all known handled as a lower
    bound: okay. Done for (2) (P23's third follow-up `29b83b5df5`, integration `2ea81d5c5e`, P23's entry): the finding
    is graded by what stops an upgraded node from starting, not by the number three. Blocking only where the upgrade
    cannot work: a data center with nodes not listed, or at 0 replicas; `NetworkTopologyStrategy` listing no data center
    with a replica; `SimpleStrategy` (or `EverywhereStrategy`) while the nodes files name several data centers; a class
    other than the three (with DSE's `EverywhereStrategy`), or none, or replicas that are no number (or a
    `SimpleStrategy` factor missing or 0); more replicas in a data center than its nodes can make a `LOCAL_QUORUM` of
    (two on one node, four on two, six on three), which is (4)'s flag kept blocking, since no supported setup has such a
    factor; the schema with no `system_auth`. No finding for one data center whose replication meets `LOCAL_QUORUM` with
    every node up: DSE's default, `SimpleStrategy` with one replica, passes on a single node. A warning, its `ALTER` and
    repair optional (in the mixed phase, no change, only the risk: keep every node of that data center up while an
    upgraded node there starts), where an upgraded node cannot start while another node of its data center is down and
    the recommended replicas would let it. Decided while implementing, not by the owner, who can overrule it: no warning
    in a data center of one or two nodes (on two nodes `LOCAL_QUORUM` needs both whatever the factor, so more replicas
    would not let a node be down; so one replica on two nodes passes); a factor above the nodes whose quorum the nodes
    still meet but that needs every node (four or five on three nodes) a warning, not blocking; with the data centers
    not all known, `SimpleStrategy` no longer blocks (they may be one), only what blocks whatever the other nodes are;
    the `ALTER` still moves every data center to `NetworkTopologyStrategy` at the recommended replicas; with several
    data centers the other keyspaces of item 7 keep their requirement of three replicas, or the nodes, in every data
    center (the answer named `system_auth`) (superseded on 2026-11-01 by the owner's answer, 7.1.47: they follow the
    rule of `system_auth`, replicas in every data center, three recommended, and the preflight checks them,
    `KEYSPACE_REPLICATION`). Also while implementing, from the review: DSE's `EverywhereStrategy`, which HCD 2.0 has,
    graded by the quorum of the whole ring (`LOCAL_QUORUM` counts it for any class but `NetworkTopologyStrategy`): it
    passes in one data center and always blocks over several (only a data center holding more than half of the nodes
    meets that quorum, and at most one can), its replicas not carried into the `ALTER`; the texts name `LOCAL_QUORUM` as
    HCD 2.0's default `auth_read_consistency_level`. Item 7 of both runbook files now requires replicas of `system_auth`
    in every data center and recommends three, or as many as the nodes, single-node and small development clusters
    upgraded as they are.*
45. The sstables of the four tables `system_info_encryption` encrypted (7.2.24), decided on 2026-10-31, the owner:
    confirmed, no code; the deferral stands, TDE support coming soon. The reference, `PREFLIGHT.md` and the remedies
    keep saying that the tool does not check the rewrite.
46. The WARN `hints not acknowledged by DSE 6 node` and NodeSync (7.2.25), decided on 2026-10-31, the owner: (b), leave
    the WARN's text: NodeSync is turned off as part of the upgrade procedure, so there is no need for it. No code; the
    runbook's section 1 item 3 and section 3b keep covering the case.
47. The preflight check of the replication of the other replicated system keyspaces (choice (3) of 7.1.44 and its note
    on the other keyspaces of item 7, 7.2.23), decided on 2026-11-01, the owner: the other keyspaces follow the same
    rule as `system_auth`, "replicas in every data center, 3 recommended", and the preflight checks them: "yes, please
    add that to the preflight"; with it, the severities follow what each keyspace breaks: blocking only if it really
    breaks the upgrade or the operation of upgraded nodes, otherwise a warning, a low count at most a warning and never
    one in a single node, a data center of one node, or one of two where more replicas would change nothing; small
    clusters pass as they are (the owner's request of the same day). Done (P23's entry): P23's fourth follow-up
    `681ce4c6ce`, P24 and P25 restacked on it (`152b56eb85`, `5310e5c2cd`) with a second commit each (`d669269300`,
    `a79c1783f5`, their entries), `752d025a58`, `8277572289` and `b7b3ed7e31` for the integration branch, on
    `dse-to-cc5-split-fixes`; the runbook's section 1 items 0 and 7, section 3b ("Starting an upgraded node while other
    replicas are down", step 4), section 3a (P0), section 5 (F2), the Validated and Not validated lists of both files
    (with the opening sentences of the Validated paragraphs), the reference's Scope row, `RUNBOOK.md`'s status block,
    the reference's change log, `OVERVIEW.md`, `README.md` and `PREFLIGHT.md` (the rows of `SYSTEM_AUTH_REPLICATION`,
    `KEYSPACE_REPLICATION`, `INSPECTION_ERROR`, `UNREADABLE_INPUT`, `NO_PEERS_FILE` and `PENDING_HINTS`, the labels of
    `upgrade_steps`, the header of the screen report, the aggregate's `NO_PEERS_RECORDED`, the rollback's
    `NEEDS_ATTENTION` and the table of what the tool does not check). The new warning `KEYSPACE_REPLICATION` of the
    schema inspection, one per keyspace, graded by the code `SYSTEM_AUTH_REPLICATION` now shares
    (`SchemaInspector.grade` and `change`; `SYSTEM_AUTH_REPLICATION`'s texts byte for byte as before, but for its clause
    on the other keyspaces, the reason the nodes counted are a lower bound, the mixed-phase caveat when `nodes/peers`
    cannot be read or trusted, and the caveat and the step note of a missing `nodes/peers`), for `system_distributed`,
    `system_traces`, `dse_security`, `dse_leases`, `dse_perf`, any other `system_*` or `dse_*` keyspace and `solr_admin`
    on `SimpleStrategy` or `NetworkTopologyStrategy`; its remedy item 7's `ALTER KEYSPACE <keyspace>` and `nodetool
    repair -full <keyspace>`, not optional where a data center lacks replicas (the rule asks for replicas in every data
    center), optional for a low count only, and in the mixed phase no change; at P0 of section 3a the warnings written
    down at item 7 are expected. Decided while implementing, not by the owner, who can overrule it:
    * never blocking, by the owner's rule above, as read in the code: an upgraded node needs none of these keyspaces to
      start or to work. HCD 2.0 writes the build status of materialized views to `system_distributed` at `ONE` and reads
      it at `ONE`, writes the traces of queries to `system_traces` at `ANY`, refuses repairs during the upgrade
      (afterwards writing the repair history at `ANY` and the repair traces, read back at `ONE`), does not use DSE's
      keyspaces, and keeps the partition denylist, which reads `system_distributed` at `denylist_consistency_level`, off
      in `DSE_6`; F3's `nodetool repair -full -pr system_distributed` takes the primary ranges from the replicas, so a
      data center without replicas repairs nothing and fails nothing. So no blocking case, and no "upgrade no further
      node" text, for these keyspaces, as the owner's instruction for them asks (blocking only where a keyspace really
      breaks the upgrade or the upgraded nodes); the runbook's requirement of `NetworkTopologyStrategy` for them with
      several data centers (decision 3ai) is unchanged, the tool only grading it as a warning;
    * a new finding name rather than `SYSTEM_AUTH_REPLICATION`, which names one keyspace and blocks, so that a script or
      the aggregate's `warnings_by_code` keeps the two apart; one finding per keyspace, each with its own replication,
      `ALTER` and repair, as `TDE_TABLE` and `UNREADABLE_SCHEMA` repeat per case (the aggregate lists a node once per
      warning it has, so a node with several `KEYSPACE_REPLICATION` warnings is listed several times under that code:
      P24's behaviour, left as it is);
    * graded in full only when `nodes/local` and `nodes/peers` name several data centers, as item 7 keeps these
      keyspaces as they are with one (so DSE's defaults, `system_distributed` at 3, `system_traces` at 2 and DSE's
      keyspaces at 1 on `SimpleStrategy`, give nothing on a single node or in one data center), but for a replication
      that gives no node a replica, said with one data center too (the data center of every node known), a broken
      setting whatever the data centers; with the data centers of some nodes not known, the data centers known are
      checked against the nodes counted when two or more are known, and with one at most only for a replication that
      gives no node a replica, `SYSTEM_AUTH_REPLICATION`'s remedy then ending with one of three clauses on the other
      keyspaces; with `nodes/peers` not read or not trusted, so that the mixed phase cannot be told, the blocking remedy
      of `SYSTEM_AUTH_REPLICATION` and its check by hand end "; only if no peer already runs HCD 2.0, which this tool
      cannot tell while nodes/peers cannot be read or trusted (in the mixed phase, no schema change and no repair; if
      one does, upgrade no further node and report to the upgrade owner)" (`KEYSPACE_REPLICATION`, graded then for a
      replication that gives no node a replica only, the same way);
    * a low count graded as for `system_auth`: a warning below three in a data center of three nodes or more ("dc1 has 1
      replica and 3 nodes, fewer than the 3 recommended"), none in a data center of one or two nodes, although with
      several data centers HCD 2.0's `ANY` and `ONE` are served by any data center, so no count costs it anything: the
      warning follows the recommendation, which the message says; nothing for more replicas than nodes, which nothing of
      HCD 2.0 reads at `LOCAL_QUORUM` (the `ALTER` still lowers such a factor to the nodes); `SimpleStrategy` over
      several data centers no problem when its factor is at least the nodes, all counted (a replica on every node: DSE's
      defaults on two data centers of one node); the consequences: ", so dc2 holds no replica of <keyspace>" for a data
      center of the nodes not listed, at 0 or with no number, ", so a data center of the nodes may hold no replica of
      part of <keyspace>" for `SimpleStrategy` over several data centers, ", so no node holds a replica of <keyspace>"
      where no data center of the nodes has a replica (a factor missing, 0 or no number, no data center listed with a
      replica, or none of the nodes' listed, the nodes all counted), and a data center of no node listed with no number
      an item without a consequence;
    * the message names what HCD 2.0 does with the keyspace: the consistency levels above for `system_distributed` and
      `system_traces` (the repair history and the repair traces "once repairs are allowed again after the upgrade",
      since repairs are refused in `DSE_6`), "HCD 2.0 does not read or write <keyspace>, which only DSE uses" for DSE
      core's own (`dse_security`, `dse_leases`, `dse_perf`, `dse_system`, `dse_insights`, `dse_audit`, `solr_admin`,
      `system_backups`), "HCD 2.0 itself does not use <keyspace> (its clients may)" for another keyspace chosen by its
      name (a user keyspace named `system_*` or `dse_*` is checked too); the keyspaces of `NON_CORE_KEYSPACE` (a DSEFS
      keyspace named in `dse.yaml` among them), Graph keyspaces and keyspaces on `EverywhereStrategy` or `LocalStrategy`
      left out; a keyspace absent from the schema read gives nothing, one whose replication cannot be read is named in
      the upgrade step ("not checked (its replication cannot be read, see UNLOADABLE_KEYSPACE)");
    * a failure of the check is a warning `INSPECTION_ERROR`, not blocking as the other guards are, since the check
      never blocks (untested: nothing in the inputs makes it throw); the check runs before the one of `system_auth`,
      whose remedy then says when it did not complete; the upgrade step "Replication of the other system keyspaces".
    From the local run L07 (2026-11-01, DSE 6.9.26: a single node and a data center of three nodes at one replica of
    `system_auth` upgraded as they are), the owner asking for the fix in this change: DSE writes no `nodes/peers` on a
    node that never had a peer, which `NodeInspector` took for a file not read (a line of P23's second follow-up
    `5e367f2e3f`, whose message's "DSE always writes both" this corrects), so a single node on DSE's defaults got a
    `SYSTEM_AUTH_REPLICATION` warning. Now a missing `nodes/peers` is no peer, with an info `NO_PEERS_FILE` and a caveat
    on the remedies of `SYSTEM_AUTH_REPLICATION` and `KEYSPACE_REPLICATION`, since a lost file would count the node
    alone (the fixtures also hold DSE's empty map for a node with no peer: both forms exist), decided while
    implementing, the same way: the peers not trusted, with a blocking `UNREADABLE_INPUT` as for a `nodes/peers` that
    cannot be read (the releases and workloads of the peers, and the mixed phase, cannot be checked without them), when
    a `nodes/peers.old` is left, which DSE and HCD 2.0's import put back in place of `nodes/peers` at the next start,
    whether `nodes/peers` is there or not; when `nodes/peers` is missing with a `nodes/peers.txn` left (a first write in
    progress or interrupted, which nothing recovers); when it changed while it was read (its existence, file key, size
    and modification time looked at before and after the read: a running DSE rewriting it, a read failing because the
    file was moved away in between included); and when its attributes cannot be read; in each its peers not used and the
    nodes counted a lower bound, and DSE hints files for host ids of no known node an info `PENDING_HINTS` in place of
    the warning (also with `nodes/local` missing); the decision `NodeInspector.peersFileProblem`, tested on its own; run
    with `--nodetool`, a missing `nodes/peers` while `nodetool status` lists more than one node is a lost file, a
    blocking `UNREADABLE_INPUT` in place of the info ("cannot read nodes/peers: it is missing, but nodetool status lists
    <n> nodes, so the file is lost …", its remedy to restart DSE on the node, wait until `nodetool status` shows its
    peers and run the tool again, then to report to the upgrade owner if the file is still missing), and DSE's empty map
    then a stale file, blocking the same way, also when `nodes/local` records no data center, not with `nodes/local`
    missing or unreadable (the tool may then not look at DSE's metadata directory at all), with peers recorded the count
    not compared, as nodes joining or leaving make it differ for a while, and without `--nodetool` DSE's empty map
    trusted as before, being what DSE writes for a node without a peer, from the review, so that the tool checks itself
    what the info asks of the operator; the check of `nodes/local` (P22's, `local.old` only) left as it is. The
    documents, from L07: with one replica of `system_auth` every other node of the data center must be up while an
    upgraded node starts, even one with no row of `role_permissions`, and with two nodes down they start together
    (section 1 item 7, section 3b); the single node and the three nodes at one replica in the Validated list, what L07
    did not run left in the Not validated list; the WARNs `No DSE peers found, the mode can be dropped …` (section 3b
    step 4) and `No CC4 peer metadata found to migrate, falling back to system tables` (section 5, F2). From the review
    of the restack of P24 and P25 on it, decided while implementing, the same way: the aggregate blocks on a ready
    report that records no peer beside the reports of other nodes (P24's second commit, `NO_PEERS_RECORDED`), and
    `--paxos-rollback` trusts `nodes/peers` by the same rules, with a remedy of its own that never starts DSE (P25's
    second commit); a missing `nodes/peers` still leaves the rollback's data centers unknown, as the consistency of its
    reads depends on them. The info `NO_PEERS_FILE`, without proof that the file is lost, asks the operator to report to
    the upgrade owner if `nodetool status` lists other nodes, while the blocking findings, which have that proof, first
    ask for a restart of DSE and a new run, then for the report if the file is still missing: kept as they are, for the
    owner to confirm or overrule. *Confirmed on 2026-11-02, the owner: the two remedies stay as they are. The comments
    that still say DSE always writes `nodes/peers` (`CC4UpgradeNodesPersistence`, `DseNodesFiles`, `CC4NodesFileReader`,
    `Dse6NonCoreTracesTest`) are left as they are: "the lack of the nodes file is unrealistic in production".*

Also decided: the generic in-JVM dtest fix (`Instance`, `WithProperties`) is its own PR off `main-5.0`, P00, merged
before P13; `DseCompat` lands whole in P02 (its texts per 1.8: P11 and P12 extend them). The six restored legacy framing
files keep their ASF header (decision of 2026-09-25, section 1.3). On 7.2.2, decided on 2026-10-28 while the patches
were being prepared, not by the owner, who can overrule it (decision 3dq): option (b), "chosen by the callers" on both
sides (P07, P10 and P14 also count refusals and are not guards); P15 does not restore "chosen by the guards", and the
integration branch takes P02's word (section 6; done by P05's commit there, decision 3dt). Decided on 2026-10-28 and
2026-10-29 while the patches were being prepared, not by the owner, who can overrule them (decision 3du): P07's texts
describe only P07, the exchange of view data being P20's (1.8; P07's entry lists what P20 restores); P07 carries its own
DSE fixtures rather than P01, so that the opened patches stacked on P01 are not restacked; P05 is restacked on P04, so
that P09 has one base (section 3). Decided on 2026-10-29 the same way (decision 3dv): P08 is restacked on P09, so that
P10, which continues the chain above P05 and needs P08, has one base (section 3); 7.2.8 is closed with (c), P07 setting
the SAI property of `Dse6ViewStartupTest` itself with a neutral comment. Decided on 2026-10-29 the same way (decision
3dw): P13 keeps all its tests and merges after P00, P03, P06 and P07, none of which it needs to compile or pass (P13's
entry); `Dse6GossipTest`, which starts no HCD 1.2 node, is a plain in-JVM dtest run by the `jvm-dtest` split, and P16's
additions go there. Decided on 2026-10-29 the same way (decision 3dx): P20 is cut on P19, not on P13, since the owner's
wording of the view-batch ERROR (7.1.27) changes P19's code; P03, P06 and P07 go below P13 (the option of 7.2.10 as
written); the sibling rule of 1.8 for P15, P16, P19 and P20; the preview branch is built with merge commits of the IBM
identity and mirrored to the IBM remote. Decided on 2026-10-30 the same way (decision 3dy): P21 is opened on the preview
branch, as 7.2.17 recommends (the owner then agreed, 7.1.38); the three
javadocs of `CassandraAuthorizer` and the class javadoc of `CassandraAuthorizerDseNamesTest` are restored by P23, whose
schema inspection alone calls those methods, not by P22; P22's `HINTS_COMPRESSION` also checks the headers of the DSE
hints files left on the node, at its reviewer's request and beyond the owner's approval (7.2.19); P24's `STALE_REPORT`
blocks (7.2.20); both confirmed by the owner the same day (7.1.40).

### 7.2 Open questions

1. **Where the `optimizer_options` refusal goes** (7.1.4). (a) In the read guard only, as planned: a fallback for a DSE
   peer the node has no connection to yet; in the normal mixed cluster the user sees CNDB-19234's "not supported in
   clusters below DS 20." and nothing is counted. (b) Also, in `DSE_6`, a DSE-specific refusal with the count where
   CNDB-19234's check runs (`OptimizerOptions.validate`, reached from `validateSelectOptions`), which touches a
   `main-5.0` file outside this work. To confirm with the owner before P10's PR. *Option (a) implemented on the
   integration branch on 2026-10-27 (`70e73478bd`, decision 3dn), awaiting the owner's confirmation:* the count is
   `read with an SAI optimizer option`; besides a DSE 6 peer with no connection pool yet, the guard also refuses such a
   read once every node is upgraded while the mode is still `DSE_6`. *Decided 2026-10-28 (decision 3do), the owner:
   "Confirm (a)" (7.1.5). Nothing open is left in this question.*
2. **"Chosen by the guards" or "chosen by the callers"** (P15's restore in the class javadoc of `DseCompatRefusals`,
   P02's "Texts restored by later patches"). The integration branch says the reasons are chosen "by the guards"; P02
   says "by the callers". The callers are not only P15's guards: P07's view refusal, P10's verb and read refusals and
   P14's schema pull and push count there too, so P02's word is the more accurate. To ask the owner before P15 is cut:
   (a) P15 restores "the guards" as planned; (b) P15 keeps "the callers" and the integration branch takes it (on
   `dse-to-cc5-split-fixes`), as P12 does for the `dse_version` refusal. *Decided 2026-10-28: (b), while the patches
   were being prepared, not by the owner, who can overrule it (decision 3dq, 7.1). The port to the integration branch
   is an open item of section 6, now owed by P05's commit there (decision 3dr).* *Ported by that commit,
   `fcbe601220` (decision 3dt). Nothing open is left in this question.*

3. **A copy of DSE's node metadata before the upgrade** (decision 3dr, after 7.1.8). The snapshot of the runbook's
   section 3b step 1 holds only the tables' sstables, not `<metadata_directory>/nodes`; after a start without `DSE_6`
   has moved it to `nodes.migrated`, and the move back is not possible (both directories, or no `local`), the rollback
   has no copy. The lab keeps one (`rollback-node.yml` copies it from its rollback point). To ask the owner: (a) leave
   the runbook as it is (a rollback of such a node stops and is reported anyway); (b) have section 3b step 1 also copy
   `<metadata_directory>/nodes/` aside, all its files (a `.old` backup of an interrupted DSE write included), and
   section 4 step 5 name that copy. *Decided 2026-10-28 (decision 3ds), the owner: "yes" (7.1.9): (b), the copy taken
   whole with `cp -a` under the snapshot's name, and section 4 step 5 puts it back, stopping only without a copy.
   Nothing open is left in this question.*
4. **A check at every rollback for files DSE cannot read, and appendix A.2 always stopped** (decision 3ds, after
   7.1.9). Written beyond the owner's "yes" to 7.2.3, since a rollback that only puts `nodes/` back would start DSE on
   files it cannot read when the start without the mode wrote some: section 4 step 5 runs `dsepreflight` in its default
   mode at every rollback (not only when `nodes/local` is missing: a failed move of `nodes/` leaves it in place) and
   stops and reports on an `SSTABLE_FORMAT` or a `COMMITLOG_VERSION` other than 7; and appendix A.2's refusal of a node
   that already ran without the mode, whose files that check stops on, is always stopped and reported, where 3dr's
   approved text rolled back a node whose `nodes/local` was present and whose list held no commit log segment (that
   rollback left the listed sstables of other keyspaces in place). Both are marked not validated; a node in `DSE_6`
   passes the check by the code, and the lab's `rollback-node.yml` now runs the check as a report only, so its next
   rollback confirms it. To ask the owner: (a) approve both; (b) drop the check from the rollback of a node whose
   `nodes/local` is present, and restore A.2's "otherwise roll it back" (this reopens the gap described above: a node
   whose `nodes/local` is present can be rolled back with sstables DSE cannot read in other keyspaces, and so can a node
   whose move of `nodes/` failed); (c) other. *Decided 2026-10-28 (decision 3dt), the owner: "Approve both" (7.1.11):
   (a). Nothing open is left in this question.*
5. **What a DSE node's `REVOKE MODIFY` removes from a row that holds `UPDATE` and `TRUNCATE`** (decision 3dt, P06).
   Not observed when P06 was opened: the javadoc of `CassandraAuthorizer.grant` says that if DSE leaves the two names,
   the role keeps `MODIFY` here and on the DSE nodes, so that `MODIFY` granted in the mode is to be revoked on a node of
   this software. *Answered the same day by an experiment on one DSE 6.8.65 node and one DSE 6.9.26 node (decision
   3dt): it removes nothing of the pair; `GRANT MODIFY` stores a literal `MODIFY` on both releases (P06's entry has the
   facts). So the documents' "DSE 6.8.65 stores `GRANT MODIFY` as `UPDATE` + `TRUNCATE`" is wrong: the pair seen on
   the first DSE 6.8.65 lab cluster came from the creator's permissions, `GRANT ALL` or two separate grants. The owner
   then chose to keep writing the pair in `DSE_6` ("Keep the pair", 7.1.16). The user-facing texts are corrected in this
   round and await the upgrade owner's approval (7.2.6); the earlier records (`plan/stages.md` decision 3f and the lab
   M1 notes of stage 9, `HISTORY.md` of 2026-09-26, `collect/REVIEW-ROUND3.md`) stay as written. Nothing else is open
   in this question.*
6. **The corrected texts on how DSE stores `MODIFY`, and how to revoke one granted in `DSE_6`** (decision 3dt, after
   7.2.5). Written in this round, marked as awaiting the upgrade owner's approval: `SECURITY.md`, section 2's table (the
   row of the pair, whose former text also said that a revoke on either product revokes everywhere: DSE's
   `REVOKE MODIFY` leaves the pair; the row's "What to do" now says how to revoke and narrow, framed below), and the
   "Known" list of its open items (its "Still open" on `GRANT UPDATE` alone answered: it exists on both releases);
   `RUNBOOK-REFERENCE.md`, "Security first", item 2, with a line of its Header history; the status block of `RUNBOOK.md`
   names it; `plan/runbook-sources.md` gives the sources. The revoke advice is framed by the runbook's ban on `GRANT`
   and `REVOKE` during the upgrade ("Security first", item 4): it is for a `GRANT MODIFY` run on an upgraded node all
   the same, once the upgrade is complete (`REVOKE MODIFY`) or after a rollback to DSE (`REVOKE UPDATE` and
   `REVOKE TRUNCATE`); the narrowing of a literal `MODIFY` is for DSE before the upgrade. Only the table level was
   tested (`GRANT ALL` and the creator's permissions on a table; the creator's permissions on a keyspace as P01's DSE
   6.8.65 fixture holds them); the texts claim no more. `RUNBOOK.md` is left unchanged on purpose: it says only that the
   pair is read as `MODIFY`, which holds, and item 4 forbids the revokes. To ask the owner: (a) approve; (b) also a
   pointer in `RUNBOOK.md`'s item 2; (c) other. *Decided 2026-10-28 (decision 3du), the owner: "Approve" (7.1.17): (a).
   Nothing open is left in this question.*
7. **The hints conversion lines in the runbook** (decision 3du, P08). The runbook's section 3b step 4 and appendix A.10,
   and the reference's section 3b steps 3b and 4 and appendix A.10, quote the summary line and the WARNs of the
   conversion of DSE's hints files. P08 changed them in review: the summary has the count of the hints dropped for an
   unknown column (and, earlier in it, of the files gone before their conversion), and there are new WARNs (the hints
   dropped for a host not in the ring and for an unknown column, a file whose content cannot be converted and fails the
   same way at every start, an empty DSE file or a companion file that could not be deleted, a hints directory that
   could not be listed). Written in this round as P08 logs them, marked as awaiting the upgrade owner's approval (the
   status block of `RUNBOOK.md`, the reference's Header history): hints dropped for an unknown column are writes for F3,
   as those of a host not in the ring and of an unknown table; for a file whose content cannot be converted, a restart
   does not help, and the runbook says to stop the upgrade and report it (P7 fails while the file is there). Among the
   causes of such a file is a compressed DSE hints file (DSE's `hints_compression` set), which the converter refuses as
   it did before P08's review and which neither section 1 nor the preflight looks for; an encrypted one comes only with
   TDE, which section 0 of the runbook requires disabled and the preflight blocks on (`TDE_COMMITLOG`) (*wrong, decision
   3dz: DSE encrypts its hints with `dse.yaml`'s `system_info_encryption`, on which the preflight blocks as
   `TDE_TABLE`; 7.2.19*). Also in this
   correction: the reference's appendix A.3 quotes the WARN of lone `UPDATE` or `TRUNCATE` grants as `13ff7f38fe` words
   it ("…, DataStax Enterprise permissions: this software has MODIFY only, …"). None of it is validated: the lab's
   builds log the earlier lines. To ask the owner: (a) approve; (b) approve, and also have section 1 check that DSE's
   `cassandra.yaml` does not set `hints_compression` (or that the hints are delivered before the switch), with a
   preflight finding in a later patch; (c) other. *Decided 2026-10-29 (decision 3dv), the owner: "Approve + add the
   check" (7.1.22): (b). The check is in the runbook's section 1, "Required DSE release": `hints_compression` left unset
   in DSE's `cassandra.yaml`, found with `grep`, and if it is set, removed with the restarts of step 2b of the order of
   work, so that DSE writes uncompressed hints files from then on; the files written before keep their compression (a
   DSE hints file records it in its header), so before item 0, with every node up, the runbook waits on such a node
   until no DSE hints file older than the restart is left (`find … ! -newer` a file touched between DSE's stop and its
   start). Section 3b step 0 alone would not do: it waits only for the files for DSE nodes on the node being upgraded,
   and a compressed file still held for a node upgraded meanwhile would be left for HCD 2.0. Not validated: DSE was not
   run with the setting. The preflight finding is new code of P22. Nothing else is open in this question.*
8. **The SAI property of `Dse6ViewStartupTest` before P22** (decision 3du, P07 and P09). The integration branch's
   in-JVM `Dse6ViewStartupTest` (P07) sets `cassandra.sai.latest.version` to `aa`, since P09's pin refuses a start in
   `DSE_6` without it; P07 leaves it out (P09 is not below it). P09 is not on P07's chain either, so the first patch
   that has both below it, in the graph of section 3, is P22 (merged after P02–P21), which restores the property
   (P07's and P22's entries). But in the merge waves P07 (wave 2) is merged before P09 (wave 3): from P09's merge to
   P22's, `main-5.0` holds both without the property, and the test fails there (and on P09's branch once it is rebased
   on a `main-5.0` holding P07). To ask the owner: (a) keep the restore in P22 and accept that window; (b) make P07 a
   join of P09 ("After"), and P09 restores the property, rebased on a `main-5.0` that holds P07; (c) P07 sets the
   property already (harmless without P09's check, but a text that names a later patch's need, against 1.8). *Decided
   2026-10-29 (decision 3dv) while the patches were being prepared, not by the owner, who can overrule it: (c), with a
   neutral comment that names no later patch ("the SAI on-disk version is pinned to aa, the one DSE 6.8 writes, as on a
   node upgraded from DSE 6.8"; `cassandra.sai.latest.version` is an existing property of `main-5.0`): P07's third
   commit, `33233102af`, on PR #83, and `e7cffb093c` on `dse-to-cc5-split-fixes`, which makes the integration branch's
   comment identical. Nothing is restored in P22. Nothing open is left in this question.*

9. **The restores of P06's and P07's texts planned for P14 and P15** (decision 3dw). P14 is to restore, in the javadoc
   of `CassandraAuthorizer.maintainsResourceIndex` and the class javadoc of `CassandraAuthorizerDse6Test`, what P06
   left out; P15 "(with `allow_ddl`)" in `CassandraAuthorizer.grant` and the freeze comments of
   `CassandraAuthorizerDse6Test` and `Dse6IndexClassesTest` (P06), and the schema freeze in `DseViewHiddenColumnCatalog`
   and in three view tests, with the switch of the mode around their import (P07). Neither can be done on their bases:
   P06 and P07 are on P02, not on the chain, so P14's and P15's branches hold neither those files as P06 and P07 wrote
   them nor their texts (section 3). P14 is in progress, and no choice of its own was recorded. To ask the owner: (a)
   P16 restores P06's part, P16 needing P06 below it anyway (7.2.10), and P22 (on `main-5.0` once every server patch is
   merged) P07's part, or P16 if P07 is in `main-5.0` when P16 is cut; (b) P14 and P15 are cut only once P06 and P07
   are merged and the chain is rebased on them, and keep their items. Proposed: (a), which does not hold up the chain.
   *Decided 2026-10-29 (decision 3dx), with 7.2.10: the owner chose to "move them into the chain" (7.1.25), so P06 and
   P07 are below P14 and P15, which restore their items themselves (P14 P06's, P15 P06's and P07's, but for the part of
   P07's catalog sentence that P20 also extends, the sibling rule of 1.8). Nothing open is left in this question.*
10. **P20's base, and P16's and P17's** (decision 3dw). P20 needs P07's catalog code (`DseViewHiddenColumnCatalog`,
    `DseViewHiddenColumns`), and its base P13 does not hold P07, which is on P02; the "After" column orders the merges
    and puts no code below the branch. The same holds for P16 (P06's lone grants of `CassandraAuthorizer`) and P17
    (P06's index lines, P03's `DseSchemaLoadTest`). P20 is blocked meanwhile (section 8). To ask the owner: (a) cut P20
    only once P07 is merged into `main-5.0` and the chain is rebased on it (section 4, "`main-5.0` moves"), and P16 and
    P17 once P06 (and P03) are. PR #83 is not moved: P07 stays reviewable and mergeable on its own in the second wave as
    planned, and P20 is in the fourth wave anyway. Its cost: P20 waits for P07's merge, and P07 for P01 and P02 below
    it; and the rebase is a restack all the same, every PR of the chain still open, from its bottom up to P13, rebased
    on a `main-5.0` that holds P07 and force-pushed on both repositories (or P20 waits until P13 itself is merged);
    meanwhile P20 can be built and tested on a local merge of P13 and P07, as P13's combined run was, and opened once
    the chain is rebased; (b) restack P07 into the chain below P13 (P12 → P07 → P13), so that P13 and everything above
    hold it: PR #83 and its origin port are rebased on P12 and the origin branch restacked, P13 and every patch above it
    are rebased, P07 can merge only after P12, and the chain from P04 grows from ten to eleven deep (risk 7.3.5),
    thirteen if P06 and P03 go the same way for P16 and P17; it would also let P15 restore P07's texts (7.2.9).
    Recommended: (a). *Decided 2026-10-29 (decision 3dx), the owner: "1. move them into the chain" (7.1.25): (b), with
    P03 and P06 as well, below P13. Done the same day (sections 2 to 4): P20 was then cut, on P19. Nothing open is left
    in this question.*
11. **The SSL fallback with optional encryption** (decision 3dw, an existing behaviour found by P18's review, not
    changed by P18; its PR body raises it). With `optional` internode encryption (implied by `dc` and `rack`), the SSL
    fallback of `OutboundConnection` can retry a failed TLS connection without TLS. Against a DSE peer below 6.9.7 the
    retry reaches its TLS-only `ssl_storage_port` and fails; against a DSE 6.9.7 or later peer's optional
    `storage_port`, or a peer whose DSE version is not known, it can open a plain connection across data centers, as it
    can on P18's base. To ask the owner: (a) leave it as it is; (b) a follow-up patch that refuses the fallback in
    `DSE_6` towards a peer at a pre-4.0 version; (c) other. Not decided here. *Answered 2026-10-29 (decision 3dx), on Q2
    of the expanded questions, whose (a) read: no code change; the runbook's section 1 and `PREFLIGHT.md` say that with
    `dc` or `rack` internode encryption `optional: false` is set explicitly in `server_encryption_options` on the HCD
    2.0 side; the owner: "a" (7.1.28).* *Not applied, reopened (decision 3dx): the code makes that setting ineffective.
    `ServerEncryptionOptions.applyConfigInternal` sets `isOptional = super.isOptional || internode_encryption == rack ||
    internode_encryption == dc` ("regardless of the optional flag, if the internode encryption is set to rack or dc it
    must be optional so that unencrypted connections within the rack or dc can be established"), so `getOptional()` is
    true with `dc` or `rack` whatever `optional` says, and `OutboundConnection` cycles its fallbacks (`SERVER_CONFIG`,
    `MTLS`, `SSL`, `NO_SSL`) after a TLS failure as before; `EncryptionOptionsTest` asserts the policy `OPTIONAL` for
    `optional: false` with `dc` and `rack`. Neither the runbook nor `PREFLIGHT.md` was changed. To ask the owner again:
    (a') leave it as it is and document the risk (a plain cross-DC connection after a failed TLS handshake towards a DSE
    6.9.7 or later peer, or a peer of unknown version, under `dc` or `rack`); (b) the follow-up patch of the first
    question: refuse the `NO_SSL` fallback in `DSE_6` towards a peer at a pre-4.0 version, or whose version is not known
    yet; (c) require `internode_encryption: all` during the upgrade for clusters that use `dc` or `rack` (a DSE change
    before item 0, with its own rolling restart). Recommended: (b), a small, `DSE_6`-only change; until it lands, the
    runbook says nothing new.* *Decided 2026-10-30 (decision 3dy), the owner, verbatim: "7.2.11: b" (7.1.33): in
    `DSE_6`, `OutboundConnection` refuses its plain (non-TLS) fallback towards a peer at a pre-4.0 or unknown version;
    new code of P18, in a follow-up commit on its PR, and on the integration branch, in progress. Until it lands, the
    runbook says nothing new.* *Implemented (decision 3dz), as the owner decided ("7.2.11: b"): P18's second commit
    `c840621f9c` and the integration branch's `a47965428c` (P18's entry): in `DSE_6`, for a connection the configuration
    encrypts to a peer not known at 4.0 or later, `NO_SSL` is replaced by the configured TLS connection in messaging and
    not tried in streaming, with a WARN once per peer. Streaming is beyond the decision, the reviewer's suggestion:
    7.2.21. The runbook's section 1 ("Internode TLS: no plain-text retry towards DSE nodes"), appendix A.9 and
    `SECURITY.md` section 4 say what it does, that `optional` has no effect with `dc` or `rack`, that TLS must work
    between the upgraded nodes and every DSE node they encrypt to, and the edge case of `all` without `optional: false`
    (unset counts as `true` when a keystore is set: `EncryptionOptions.applyConfig`; `DseTlsFallbackTest` covers the
    unset case only without a keystore, where it is not optional) and a DSE node that accepts only plain text, which
    stays unreachable until it accepts TLS.*
12. **P12's startup WARN with no DSE peer known** (decision 3dw; 7.1.14). P12 adds it with the words of its entry; P15's
    periodic status line says, once no DSE peer is left, to drop the mode and delete the marker once every node runs
    this software, and the two agree. Shown to the owner with P12's PR (#89's body): (a) keep it; (b) drop it, P15's
    status line being enough. *Decided 2026-10-29 (decision 3dx), the owner, on Q3 of the expanded questions: "a"
    (7.1.29): both stay. Nothing open is left in this question.*
13. **"Or repair the view" in the advice of a kept view batch** (decision 3dx, from P20). P20's advice for a batch that
    writes to a view says to repair the base table (which restores the view rows only where the replicas of the base
    table differ) or to rebuild the view. A repair of the base table finds no difference when the base write reached
    every base replica and only the view update was lost. To ask the owner: (a) leave it; (b) add "or repair the view"
    (a repair of the view table itself, which compares the view's replicas), in P20 and on the integration branch.
    *Decided 2026-10-30 (decision 3dy), the owner, verbatim: "7.2.13: yes" (7.1.34): (b), "or repair the view" added to
    the advice, in a follow-up commit on P20's PR and on the integration branch, in progress; the runbook's quote of the
    advice follows once it lands.* *Implemented (decision 3dz), as the owner decided ("7.2.13: yes"): P20's second
    commit `8bce824c5b`, the integration branch's `cdfe5b5737`; the repair of the view, on every node, comes first, then
    the repair of the base table, then the rebuild (P20's entry); the runbook's section 6 and its reference quote it.*
14. **The view mutations DSE stored on its own disk** (decision 3dx, from P20). `DseViewWireFormat` translates the
    hidden column of DSE views on the wire only. A view update in DSE's batchlog or hints, written before the upgrade
    and decoded at DSE's own messaging version, names the hidden column: such a batch is kept as undecodable, with the
    ERROR of 7.1.27, and such a hint is dropped by the hints conversion and counted among the hints of an unknown column
    (documented in `DseViewWireFormat`). To ask the owner: (a) leave it as documented (the base table's repair or the
    view's rebuild restores the rows); (b) translate them too, new code of P19 (batchlog) and P08 (hints), or of a later
    patch.
    *Decided 2026-10-30 (decision 3dy), the owner, verbatim: "7.2.14: translate as a follow-up" (7.1.35): (b), as a new
    patch, P26, on P20 (P26's entry), planned.* *Implemented (decision 3dz), as the owner decided ("7.2.14: translate
    as a follow-up"): P26, PR #104 at `7c43bffe6e`, and the integration branch's `a19d77fdaa`; also the view updates of
    DSE's commit log segments, beyond the plan; only when the translation is certain, else a WARN once per view and the
    behaviour of before. The runbook's section 6 entry on a batch that cannot be decoded, the reference's hints
    paragraph and appendix A.10 say so.*
15. **The label `dse-to-hcd2` on the origin PR of the preview** (decision 3dx). Every origin PR of the series carries it
    (7.1.23); the preview's mock PR is never merged. To ask the owner: (a) leave it off, so that a listing of the label
    shows only PRs meant to merge (recommended); (b) put it on, so that the label lists everything the skill syncs.
    *Decided 2026-10-30 (decision 3dy), the owner, verbatim: "7.2.15: let's keep it" (7.1.36): (b), the origin PR of the
    preview keeps the label `dse-to-hcd2`, as every origin PR of the series; no change to the skill.*
16. **The silence threshold of a lost DSE node as a system property** (decision 3dx, P15). The threshold is the largest
    of 30 minutes, `max_hint_window` and twice the ring delay, changed only by the test hook of 1.5. To ask the owner:
    (a) no property (recommended: the threshold is the margin that keeps a slow restart from looking lost, and waiting
    it out costs only time); (b) a property under `cassandra.internode_compatibility_mode.`, documented in the
    runbook.
    *Decided 2026-10-30 (decision 3dy), the owner, verbatim: "7.2.16: ye" (meaning yes; 7.1.37): (b), a system property
    under `cassandra.internode_compatibility_mode.`, documented in the runbook; a follow-up commit on P15's PR and on
    the integration branch, in progress, whose worker names it (1.6 records it once known).* *Implemented (decision
    3dz), as the owner decided ("7.2.16: ye"): `cassandra.internode_compatibility_mode.lost_node_silence_seconds`,
    unset by default (the old rule), at least the larger of one minute and twice the ring delay, a lower value or one
    that is not a whole number refused at startup in every mode, a value taken logged at INFO (1.6; P15's second commit
    `8a4b6c9b18`, the integration branch's `c033c63435`); the runbook's section 6 step 2 and appendix A.7.*
17. **P21's base** (decision 3dx). P21's tests need P16 and P17 (`MixedModeMultiDcAccessControlTest`) and P20
    (`MixedModeMultiDcViewTest`), which are on the two branches of P13 (P14 → … → P17 and P19 → P20); no branch holds
    both. To ask the owner: (a) open P21 on the preview branch, like P22 to P25, now that P17 is in it (a test-only PR
    whose diff against the preview is P21's alone; it is retargeted to `main-5.0` with the preflight PRs); (b) restack
    P19 and P20 on P17, one chain again, which rebases P19 and P20 and holds them until P17 is merged; (c) wait until
    one of the two branches is merged into `main-5.0` and cut P21 on the other. Recommended: (a), which moves no open
    PR. *P21 opened on the preview branch (decision 3dy), as recommended, decided while the patches were being prepared:
    PR #103 at `9d13ffbccc`, on `f228cb324a`. Still open for the owner, who can choose (b) or (c), which would change
    its base.*
    *Decided 2026-10-30 (decision 3dy), the owner, verbatim: "7.2.17: yes" (7.1.38): (a), P21 stays on the preview
    branch.*
18. **What the removal of a lost node does not cover** (decision 3dx, the review of the runbook's procedure). (1) An
    HCD 2.0 node lost for good during the upgrade: `DseUpgradeGuards.isLostDsePeer` counts only DSE nodes, so its
    `assassinate`, `removenode` and `removenode force` are refused while the upgrade is in progress, and the flag drop
    cannot pass F1 while it is `DN` in the ring (P1): the runbook says to report it. (2) The replacement's refusal in
    `DSE_6` (`REPLACE_REMEDY`) names a replacement "once every node runs internode_compatibility_mode NONE and no other
    DSE 6 node is in gossip, as can a node of this software lost during the upgrade", which section 5 does not reach
    while the lost node is in the ring (F1 requires every node `UN` and no node at the dialect); the runbook tells the
    operator to remove the node instead. To ask the owner: (a) leave the code, the runbook as written; (b) extend the
    exception to a lost HCD 2.0 node, in P15 and on the integration branch, and reword `REPLACE_REMEDY` to the removal;
    (c) an exception of F1 and P1 for a node being replaced. Recommended: (b).
    *Decided 2026-10-30 (decision 3dy), the owner, verbatim: "7.2.18: yes" (7.1.39): (b), the exception of the removal
    extended to an HCD 2.0 node lost during the upgrade, and `REPLACE_REMEDY` reworded to the removal, in a follow-up
    commit on P15's PR and on the integration branch, in progress; the runbook's section 6 entry follows once the code
    lands.* *Implemented (decision 3dz), as the owner decided ("7.2.18: yes"): in the same commits as 7.2.16, a node of
    this software lost for good is removed like a lost DSE 6 node, `removenode` once every DSE 6 node still in the
    cluster is lost, and `REPLACE_REMEDY` names only the removal (P15's entry); the runbook's section 6 entry, "A node
    lost for good during the upgrade", and appendix A.7 quote the new texts, still not validated until the lab check
    planned as answer A62.* *Update (2026-10-31, A62 and A63): A62, 2026-10-30, a DSE node validated on DSE 6.9.26 in
    one data center up to its assassination; A63, 2026-10-31, an HCD 2.0 node validated the same way, with the property
    of the silence threshold (30 seconds refused at startup, 120 taken); step 4 onwards, several data centers, DSE 6.8,
    the moment a silent node starts to count as lost and `NONE` mode (every run in `DSE_6`) still not
    validated.*
19. **`HINTS_COMPRESSION`: blocking or a warning, and the check of the hints files' headers** (decision 3dy, P22). The
    owner approved the finding on DSE's `hints_compression` (7.1.22, 7.1.30) without saying whether it blocks; P22
    blocks, as recommended: the hints of a compressed DSE hints file are lost after the upgrade (HCD 2.0 keeps the file
    and does not deliver them), and a warning would let the operator accept that loss. At its reviewer's request, beyond
    what the owner approved, P22 also blocks when a DSE hints file still on the node records parameters (a compression
    or an encryption) in its header, naming each file with the names of its parameters, never their values, so that a
    run after the key is removed shows whether the files written before are gone; a header it cannot read is the warning
    `HINTS_UNREADABLE`. `PREFLIGHT.md` and the runbook's reference said both awaited the owner's confirmation (now:
    confirmed). To ask the owner: (a) keep both as they are (recommended); (b) a warning instead of blocking, with or
    without the check of the headers; (c) block on the key only, without the check of the headers. PR #99's body asks
    only whether it blocks; the check of the headers is asked here. A gap of the remedy, for P22 and the integration
    branch whatever the answer: it names `hints_compression` only, while an encrypted DSE hints file comes from
    `transparent_data_encryption_options` (`PREFLIGHT.md` and the runbook's appendix B add the remedy for it). *Decided
    2026-10-30 (decision 3dy), the owner, verbatim: "P22: block" (7.1.40): (a), `HINTS_COMPRESSION` blocks, with the
    check of the headers, as recommended. The gap of the remedy for an encrypted file stays a follow-up for P22 and the
    integration branch.* *Corrected and implemented (decision 3dz). Read in DSE 6.9.26's code: DSE encrypts its hints
    files while `dse.yaml` sets `enabled: true` under `system_info_encryption`, not through
    `transparent_data_encryption_options` as written above: it writes them through its encrypting compressor
    (`EncryptingLZ4Compressor`), which the file's header records as the hints compression, and reads the key back from
    the header and its key provider, so the key must stay in place while the old files drain. P22 amended (one commit,
    `180569f3ab`; 17 files, +6 012/−3) and the integration branch's `2b49cfe285`: the remedy of the finding on the hints
    files' headers now reads "DSE writes such files while its cassandra.yaml sets hints_compression, or while dse.yaml
    sets enabled: true under system_info_encryption, with which DSE encrypts its hints files through their compression
    (the header records the encryption as a compression): remove hints_compression from DSE's cassandra.yaml and set
    enabled: false under system_info_encryption in dse.yaml, each one that is set, and restart DSE on this node, so that
    the hints files it writes from then on are neither compressed nor encrypted; the files written before keep their
    compression or encryption: with every node up, and the key DSE encrypted them with still in place, wait until DSE
    has delivered them and they are gone, before the first node of the cluster is upgraded, then run this tool again";
    the upgrade step `Hints:` and the message of `HINTS_UNREADABLE` say "compressed or encrypted"; `DsePreflightTest`
    asserts the whole remedy and a file whose header records DSE's encrypting compressor. `PREFLIGHT.md`, the runbook's
    section 1 and appendix B and the reference follow, where they named `transparent_data_encryption_options` for the
    hints. The finding on the key `hints_compression` keeps its remedy, which names that key only;
    `system_info_encryption` itself is `TDE_TABLE`'s. The evidence is a reading of DSE 6.9.26's code, not recorded as a
    collection answer yet, and DSE 6.8 was not checked; the collection's A06 (Q06.08, medium confidence) had named
    transparent data encryption for the hints, and is annotated. For the collection: the class and method that build a
    hints file's header parameters in DSE 6.8.65 and 6.9.26, whether `transparent_data_encryption_options` adds any, and
    whether DSE applies `system_info_encryption` only at its start. Left: the tool's `TDE_COMMITLOG` and `TDE_TABLE`
    texts (7.2.22).* *Done (7.1.42): P22's `d99b74159b` and `57a86d1e49` for the integration branch; the code of DSE
    6.8.65, read in review, does the same as 6.9.26 for the hints files. The three questions for the collection are
    answered by that reading of DSE 6.8.65 and 6.9.26 (P22's entry): `HintsService.createDescriptorParams` builds the
    header's parameters, `compression` only, in both; `transparent_data_encryption_options` adds none; `DseDaemon`
    applies `system_info_encryption` to the commit log, hints and saved caches at its start. A collection answer of its
    own is still owed, A06 annotated meanwhile.*
20. **`STALE_REPORT`: blocking, and its limits** (decision 3dy, P24, a change of its review). The aggregate blocks on a
    node report written more than 24 hours before the aggregate, or more than 10 minutes after it (a clock skew), so
    that it never declares a cluster ready on reports older than the state they describe. To ask the owner: (a) keep it,
    blocking, 24 hours and 10 minutes (recommended: the runbook's section 1 item 0 makes the node reports and their
    aggregate together, and a report a day old may no longer describe its node); (b) other limits; (c) a warning
    instead. `PREFLIGHT.md` and the runbook's reference said it awaited the owner's confirmation (now: confirmed). PR
    #101's body does not ask it: it is asked here. *Decided 2026-10-30 (decision 3dy), the owner, verbatim: "P24: yes"
    (7.1.40): (a), `STALE_REPORT` stays blocking, with 24 hours and 10 minutes.*

21. **The refusal of the plain fallback in streaming** (decision 3dz, P18's follow-up). The owner's decision (7.1.33)
    named `OutboundConnection`, the messaging connections. At its reviewer's suggestion, P18's follow-up also stops the
    streaming connection factory (`NettyStreamingConnectionFactory`) before `NO_SSL` for the same peers, so that a
    stream to a peer not known at 4.0 or later is never opened in plain text where the configuration encrypts it. To
    ask the owner: (a) keep it (recommended: no streaming with a DSE 6 node works with this software, so it costs
    nothing there, and towards a peer of unknown version it keeps data from being streamed unencrypted to another data
    center or rack); (b) messaging only, as decided, the streaming hunk dropped from P18 and the integration branch.
    Until answered, the documents describe the code as it is (streaming included). *Decided 2026-10-30, the owner
    (7.1.41): (a), kept, no code change: no streaming with a DSE 6 node works with this software anyway.*

22. **The texts of the preflight's TDE findings** (decision 3dz, from 7.2.19's finding in DSE 6.9.26's code). P22's
    `TDE_COMMITLOG` says that with `transparent_data_encryption_options` "the commit log and hints DSE writes are
    encrypted" and that its remedy makes "the segments and hints it writes from then on" unencrypted; DSE encrypts its
    hints with `system_info_encryption` instead. The node-level `TDE_TABLE` for `system_info_encryption` (P22) says to
    turn it off and rewrite the system tables, but names neither the restart of DSE nor the hints files encrypted
    before, which need the key in place until they are delivered (`HINTS_COMPRESSION` says both, for the files it
    finds); the finding on the key `hints_compression` names neither `system_info_encryption` nor the key; and
    `TDE_TABLE`'s "turn it off on DSE and rewrite the system tables" gives no order, while the rewrite has to follow the
    restart of DSE (DSE is taken to read `dse.yaml` at its start, not checked: a collection item of 7.2.19), and nothing
    detects system sstables still encrypted once the setting is off (found in review). To ask the owner: (a) fix the
    texts, a small follow-up of P22 (both findings are in `NodeInspector`) and of the integration branch, with
    `DsePreflightTest` (recommended: the texts are wrong, not just incomplete); (b) leave them, TDE being out of scope
    of this version. Until answered, `PREFLIGHT.md` describes what DSE does and says what the tool's texts lack.
    *Decided 2026-10-30, the owner (7.1.42): (a), fix the texts, no new detection. Done: P22's `d99b74159b` (P23 to P25
    rebased) and `57a86d1e49` for the integration branch (P22's entry); the remedy of `TDE_TABLE` says that the tool
    does not check the rewrite. The remedy of the finding on the key `hints_compression` still names that key only, the
    finding on the files' headers naming both settings and the key. `PREFLIGHT.md`, the runbook's section 0, section 1
    and appendix B and the reference follow, with the four tables the setting encrypts. Read in DSE's code, it applies
    the setting to its commit log, hints files and saved caches at its start (`DseDaemon`), which closes that part of
    7.2.19's collection item.*

23. **A preflight check of the replication of `system_auth`** (from L05, 2026-10-30). The runbook's section 1 item 7
    asked for `system_auth` on `NetworkTopologyStrategy` only with several data centers; with one data center it left
    DSE's default, `SimpleStrategy` with one replica, with which an upgraded node cannot start while the node holding
    that replica is down (L05: `internode_compatibility_mode DSE_6 refused: unable to read system_auth.role_permissions
    at LOCAL_QUORUM …`). The runbook now asks it with one data center too (three replicas, or as many as the nodes, then
    the repair of `system_auth`, before the first node; with fewer than three nodes an upgraded node still cannot start
    while another node is down). The preflight does not check the replication of any keyspace (the runbook's item 0 says
    so). To ask the owner: (a) a check in the schema inspection (P23): a blocking or warning finding when `system_auth`
    is not on `NetworkTopologyStrategy` with the node's data center at three replicas or more, or as many as the nodes
    `nodes/peers` lists there, and, with several data centers, every data center listed for the keyspaces of item 7
    (recommended: the keyspace rows are already read, and the failure comes at the start of an upgraded node, late); (b)
    leave it to the check by hand. No code until answered. *Decided 2026-10-31, the owner (7.1.44): (a), add the check,
    blocking. Done: `SYSTEM_AUTH_REPLICATION`, P23's follow-up and the integration branch's commit (P23's entry);
    every data center that `nodes/local` and `nodes/peers` record is held to three replicas, or as many as its nodes,
    as the runbook's item 7 asks of each, not only the node's own; blocking in the mixed phase too (7.1.44); with
    several data centers the other keyspaces of item 7 stay a check by hand. Revised the same day by the owner's
    answers to 7.1.44's choices: replicas of `system_auth` required in every data center, three recommended, a warning
    below them, single-node and small development clusters upgraded as they are (P23's third follow-up). On
    2026-11-01 the other keyspaces of item 7 too, with the same rule, checked by the new warning
    `KEYSPACE_REPLICATION` with several data centers (7.1.47, P23's fourth follow-up), and a missing `nodes/peers` read
    as no peer, from L07.*
24. **The sstables of the four tables `system_info_encryption` encrypted, left encrypted after the restart** (from L06,
    2026-10-30; a reminder of 7.2.22's deferral). Once the setting is off and DSE restarted, their schema is
    `LZ4Compressor` again, the tool no longer reports `TDE_TABLE`, and their sstables stay encrypted until the two
    `upgradesstables` commands run; nothing checks that they ran. With TDE support due soon (the owner, 7.1.42), no code
    is proposed: the runbook and the remedies say the tool does not check the rewrite. *Decided 2026-10-31, the owner
    (7.1.45): confirmed, no code; the deferral stands, TDE support coming soon.*
25. **The WARN `hints not acknowledged by DSE 6 node` and NodeSync** (from L05, 2026-10-30). The WARN of
    `HintsDispatcher` advises `nodetool truncatehints` when it repeats for the same file. When the cause is NodeSync
    left on, on a DSE node (it closes the connection that carries the hint acknowledgements), the hints are applied and
    the remedy is to turn NodeSync off, not to give the hints up. The runbook's section 1 item 3 and section 3b say so,
    and that the WARN's own advice does not apply then. To ask the owner: (a) add to the WARN "if that node runs
    NodeSync (nodetool nodesyncservice status), turn it off instead", a text change of the patch that adds the WARN and
    of the integration branch (recommended: the operator sees the WARN before the runbook); (b) leave the text, the
    runbook covering it. No code until answered. *Decided 2026-10-31, the owner (7.1.46): (b), leave the text:
    NodeSync is turned off as part of the upgrade procedure, so there is no need for it. No code.*
26. **The LIVE complex deletion in trie `bb` sstables, and a lab check of P10's follow-up** (decision 3eh, 2026-11-04).
    P10's follow-up writes a LIVE complex deletion as DSE 6 reads it only in messages; the trie `bb` sstables a node
    writes in `DSE_6` keep the zero delta, so after a rollback to DSE 6 their LIVE complex deletions read as deletions
    that are not LIVE (digest mismatches, no data lost) for as long as those files live; and the DSE side of the
    follow-up's tests is a model of the 32-bit reader, not a DSE capture. To ask the owner: (a) give `bb` the same
    encoding in `DSE_6` (a follow-up of P02, its sstables then differing from those of `main-5.0`'s trie writer;
    recommended: the mechanism P34 needs for `me` anyway, sized there at ~20–40 lines, and after a rollback DSE 6 reads
    a LIVE complex deletion as LIVE, as in what it wrote itself) or (b) accept the gap, the runbook advising a repair of
    the affected tables after a rollback; and whether the lab adds a check (a row with an assigned and an appended
    collection written through an HCD 2.0 node, then read and compared by digest on DSE 6.8 and 6.9 nodes), as a prompt
    for the lab (recommended: yes, the tests model the reader but do not prove it). No code until answered.

New ones are added here; answered ones are recorded in 7.1 and keep their number here.

### 7.3 Risks

1. **Behaviour outside `DSE_6`** (1.2): the authorizer's tolerance, the batchlog's kept batches, the `LocalStrategy`
   keyspaces, the join refusal in every mode. Reviewers will ask; each PR body must state it and its test.
2. **Split errors**: a test method in the wrong patch, a hunk left out. Compile tests at every patch (`ant build-test`),
   and run section 5 after each change.
3. **No mixed-cluster test before P13**: P10–P12 are covered by unit tests against captured DSE bytes only. Mitigation
   in section 3 (run P13's tests on the chain before the first PR). *P13's first run, on P12's tip, found no failure
   (decision 3dw), after P10 to P12 were opened.*
4. **`origin/main-5.0` drift.** The 10 commits that were ahead of the merge base were merged on 2026-10-27 (the
   fourth sync, decision 3dn; the new merge base is CNDB-19552 `b8bdd16490`, which touches no file of the patches).
   Three touched our files: HCD-632 (`0aa0be94d4`: `Config`, `DatabaseDescriptor`, `conf/cassandra.yaml`) merged
   cleanly, and the sync's gate ran its Config tests (`ConfigCompatibilityTest`, `YamlConfigurationLoaderTest`,
   `LoadOldYAMLBackwardCompatibilityTest`, `DatabaseDescriptorTest` among them); DB-1314 (`1144368d67`:
   `BatchlogManager`, `BatchlogManagerInterceptorTest`) had its textual conflict in the imports only, resolved by
   keeping both; CNDB-19234 (`22e36b32aa`: `RowFilter` and `CassandraRelevantProperties`) merged cleanly, its
   `optimizer_options` handled by decision 7.1.4. The sync's follow-ups adapted the DSE code to them:
   `Dse6ReadGuardTest` passes `OptimizerOptions.NONE` to `RowFilter` (CNDB-19234), the in-JVM harness drops HCD 1.2's
   `enable_uuid_sstable_identifiers` before setting the new name (HCD-632), `DseBatchlogReplayTest` asserts the DB-1314
   replay meters on DSE 6 batches. More will come during the review.
5. **Stack depth**: P10 → P15 is six deep, and since the restacks of P05 on P04 (decision 3du) and of P08 on P09
   (decision 3dv) the chain from P04 to P15 is ten deep: a change in P04 means a rebase of P05, P09, P08, P10 and every
   patch above, a change in P10 five rebases. Keep the reviews of the chain short and land them in order. *Since the
   restack of decision 3dx (P03, P06 and P07 below P13) the chain from P04 to P16 is fourteen deep, P17 making fifteen,
   with P19 and P20 on P13 and P18 on P11; P03, P06 and P07, mergeable on their own before, now wait for P12, and a
   change in any of them rebases P13 and every patch above it (P14 to P17, P19, P20) on both repositories.*
6. **P22 size**: about 3 600 production lines, `NodeInspector` alone 2 000, in one class. Splitting it further means
   refactoring the tool; propose it to the reviewers first. *As opened (decision 3dy): 3 539 production lines,
   `NodeInspector` 2 029; its schema inspection is P23's, so the reviewers of P22 can leave the schema aside.*
7. **CI**: the `jvm-dtest-dse` target needs the HCD 1.2 dtest jar, built with JDK 11 from `origin/hcd-1.2.3` by
   `test/bin/build-hcd12-dtest-jar.sh`. If CI does not build it, the in-JVM gates are local runs only. *As P13 is
   opened (decision 3dw), no CI stage runs `jvm-dtest-dse`: its gate is a local run; the in-JVM dtests of `dsecompat`
   that start no HCD 1.2 node (at P13's tip: P02's `Dse6ModeSmokeTest` and P13's `Dse6GossipTest`) run in the
   `jvm-dtest` split.*

### 7.4 Could not be determined without building

* Whether every test method is in the right patch: the method lists above come from imports and calls; methods that use
  code of a later patch only indirectly (through a node start, a dtest) show up when the patch's gate runs.
* Whether P08's commit log tests and P13's harness smoke tests pass with exactly the patches below them (the history
  ran them with a different order of stages). *P08's: green on its first base, P02 (decision 3du); P10's worker ran
  `DseHintsConversionTest`, `DseCommitLogReplayTest` and `DseHintsFileTest` again on P08 restacked on P09, green
  (decision 3dv). P13's: green on P12's tip plus P13, without P00, P03, P06 and P07 (decision 3dw).*
* The exact split of `Dse6IndexClassesTest` and `V11SerializationAuditTest`. (`CompatStatusTest`'s is settled: one
  `DSE_6` method per patch on the integration branch, 1.8, decision 3dp.)

## 8. Status

Every PR in the table carries the label `dse6-split` (section 4); the owner follows the port to `origin` with
`gh pr list -R eolivelli/cassandra --label dse6-split --state all`. Every PR title is `HCD-608: [Pnn] <patch title>`
(section 4, decision 3du).

| # | Branch | Base | PR | Status | Moved methods, cleanups, notes |
|---|---|---|---|---|---|
| P00 | `dse6/p00-dtest-instance-stop` | main-5.0 | #75 (draft) | PR open; ported to origin (`datastax/cassandra#2733`, ready for review; label `dse6-ported-to-origin`, 3dt; label `dse-to-hcd2` on the origin PR, 3dv) | at `86c8705c39` (rewritten with the author of section 4, 3ds, then with the subject `HCD-608: …` and without trailing blank lines, 3dt; the same tree); new tests `InstanceStopDeletesObsoleteSSTablesTest`, `WithPropertiesTest`; review fixes ported to the integration branch (`357e1c5f0c`); P13 to P17, P19 and P20 merge after it (3dx) |
| P01 | `dse6/p01-fixtures` | main-5.0 | #77 (draft) | PR open; ported to origin (`datastax/cassandra#2736`, draft, label `dse-to-hcd2`, 3dv) | at `db3552a989` (rewritten with the author of section 4, 3ds, 3dr having recorded it as a re-push; then with the subject `HCD-608: …` and without trailing blank lines, 3dt; the same tree); C1; RAT also excludes `test/**/*.tsv`; cleanups and review fixes ported to the integration branch (`14868e32a0`) |
| P02 | `dse6/p02-flag` | P01 | #78 (draft) | PR open; ported to origin (`datastax/cassandra#2737`, draft, label `dse-to-hcd2`, 3dv) | at `3f8cc78756` (one commit, the text fixes squashed in; `ddc2303024` rewritten with the author of section 4, 3ds, then with the subject `HCD-608: …` and without trailing blank lines, 3dt; the same tree); C1, C3, C5; new test `DseCompatTest` (the release-version test moved from `DseDialectVersionsTest`); `CompatStatusTest` trimmed (`printsTheDialectPeersAndTheRefusalsInDse6Mode`, taken over by the integration branch; the `DSE_6` methods of P05, P09, P16 and P17 added by them; new `aServerWithoutTheAttributesHasNoCompatibilityStatus`; `requireAuthentication()` back in P06); `CompatStatus` with P02's lines only, P05, P06, P09, P11, P12, P16 and P17 restore the rest; texts per 1.8, what P09, P10, P11, P12 and P15 restore listed under P02; cleanups and review fixes ported to the integration branch (`32dad18ee3`, then the split of `CompatStatusTest`, `f7ea1c46e7`) |
| P03 | `dse6/p03-dse-local-keyspaces` | P12 | #79 (draft) | PR open; ported to origin (`datastax/cassandra#2738`, draft, label `dse-to-hcd2`, 3dv) | at `4fc67b4a22` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `2ada826a20`, restacked on P12, the same content, 3dx; before: `ee9089be56`, one commit; `ef9ab28d88` rewritten with the author of section 4, 3ds, then with the subject `HCD-608: …` and without trailing blank lines, 3dt; the same tree); new test `DseLocalKeyspacesTest`; new code: `StorageService.getEffectiveOwnership(null)` on the keyspaces that own token ranges (a 13th call site, 1.2); two javadocs and a comment reworded; nothing to restore (1.8); ported to the integration branch (`031262ddbe`); merges after P12; the origin port restacked (3dz) |
| P04 | `dse6/p04-nodes-import` | P02 | #80 (draft) | PR open; ported to origin (`datastax/cassandra#2739`, draft, label `dse-to-hcd2`, 3dv) | at `244879399b` (one commit; first pushed as `7b3f0f804b`, rewritten with the author of section 4, 3ds, then with the subject `HCD-608: …` and without trailing blank lines, 3dt; the same tree); C1, C7 (the import marker names `.imported-by-hcd-<host id>`, `.hcd-import-marker.tmp`); new method `dse6ModeImportsTheMixedPhaseFilesOfOneDataCenter`, `readsPeersOfBothVersions` split in two; two methods of `CC4NodesFileReaderDseTest` and its network imports join P11; review fixes of the nodes import; behaviour outside `DSE_6` (1.2), kept as it is by the owner ("Leave as is", 7.1.8); texts P17 restores listed under P04; ported to the integration branch (`d5d5c0e7c3`) |
| P05 | `dse6/p05-startup-checks` | P04 | #81 (draft) | PR open; ported to origin (`datastax/cassandra#2740`, draft, label `dse-to-hcd2`, 3dv) | at `6e0f8fc39e` (one commit; first pushed as `ca39c518a0`, then rewritten with the subject `HCD-608: …` and without trailing blank lines as `e24b7f7efd`, the same tree, 3dt; restacked on P04 on 2026-10-29, the same content, 3du); C1, C6; `EndpointMessagingVersions.assume` joins P11; `DsePeersRecordTest`'s one `DsePeers` method joins P12, none P11; review-added code (`DsePeersRecord.parseEntry`, `unparsedEntries`, `persistOn`, `StartupChecks.writeUpgradeMarker`); texts P11 and P12 restore listed under P05; the WARN with no DSE peer known goes to P12, the final write at drain to P15; open item: the `checkDse6Artefacts` javadoc and message (a follow-up commit on the PR); ported to the integration branch (`fcbe601220`, which also ports P02's "chosen by the callers") |
| P06 | `dse6/p06-auth-index` | P03 | #82 (draft) | PR open; ported to origin (`datastax/cassandra#2741`, draft, label `dse-to-hcd2`, 3dv) | at `65a18e1191` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `a5800076ca`, restacked on P03, 3dx: `63d9ae43cb` and `a5800076ca`, the one conflict of the restack resolved in the first, against the `compatstatus` sections of P05, P09, P11 and P12; before: `dd4e0e3e85`, two commits: `2ab06cc0f8`, opened as `47c1dab625` with the subject `HCD-608: …` and rebased on P02's rewritten head, the same tree, 3dt; then the texts on how DSE stores `MODIFY`, 3du); C1, C2, C6; `ResourcesTest` touched (`unknownResourceTypesAreNullNotErrors`); `Dse6IndexClassesTest`'s search method joins P17; the branches of `loneDseWriteGrantsSource` join P16; review-added code (a literal `MODIFY` revoked in `DSE_6`, the statement read, multi-part `NoopIndex` targets, foreign resource names fail closed) and five tests; texts P14, P15, P16, P17 and P22 restore listed under P06; the two assertions of `printsDseLoneWriteGrants` dropped on the integration branch too (3dp); 7.2.5 answered, the pair kept (7.1.16); the follow-up commit on P06's code texts and PR body done, and the corrected `SECURITY.md` and reference texts approved (7.1.17; 3du); the warning of a lone `UPDATE` keeps "inserts, updates and deletes" (7.1.18); ported to the integration branch (`3a0f434853`, merged as `ff43ae87d1`; the second commit as `13ff7f38fe`, merged as `888ed3cdd3`; the restack's reflow of a javadoc as `1cb0c68c4b`); P14 and P15 restore its texts, P16 its branches of `loneDseWriteGrantsSource` (done, 3dx); P14 needs it below (data safety, 3dx); merges after P12; the origin port restacked (3dz) |
| P07 | `dse6/p07-view-sstables` | P06 | #83 (draft) | PR open; ported to origin (`datastax/cassandra#2742`, draft, label `dse-to-hcd2`, 3dv) | at `bedd4b2797` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `071c060034`, restacked on P06, 3dx: `64ae90683d`, `8d77a951ef`, `071c060034`; before: `33233102af`, three commits: the patch, `37ead6fb6f`, and a DSE-written view fixture, `3265fd93e0`, 3du; the SAI property of `Dse6ViewStartupTest`, 3dv); C1, C8; new tests `DseViewHiddenColumnCatalogTest`, in-JVM `Dse6ViewStartupTest`, `DseViewUpdatesFixtureTest`; the fixtures of DSE 6.8.65 and 6.9.26 in P07, not P01 (no restack); review-added code (`LIVENESS_WITHOUT_HIDDEN_CELL`, DSE's table id only, `FSError` and `AssertionError` at the catalog's load, no DSE path for static rows); the four facts checked: (c) false in the safe direction, no code change; texts P15, P20, P22 and P23 restore listed under P07; the SAI property of `Dse6ViewStartupTest` set by P07 itself, nothing restored in P22 (7.2.8, decided: (c), 3dv); the `NullPointerException` of `restoreDdlFreeze` (3dv) closed by P20's null check (3dx); P15 and P20 restore its texts (done, 3dx); ported to the integration branch (`f0b3a45ce2`, `4afe9872c5`; the comment of the third commit, `e7cffb093c`); merges after P12; the origin port restacked (3dz) |
| P08 | `dse6/p08-commitlog-hints` | P09 | #84 (draft) | PR open; ported to origin (`datastax/cassandra#2744`, draft, base `dse6/p09-sai-pin`, label `dse-to-hcd2`, 3dv) | at `01722bd817` (one commit, opened as `122f18c75a` on P02, 3du; restacked on P09 with the same content, 3dv); C1, C2; review-added conversion behaviour (hints of an unknown column dropped and counted, distinct WARNs for content that cannot be converted, hints of a host not in the ring, empty files and orphan companions deleted, files gone before their conversion counted); a cut file kept all or nothing (7.1.20); `DseHintsAcknowledgementTest` and `HintMessages` join P10; texts P13 and P15 restore listed under P08; the runbook's hints lines approved, with the check of `hints_compression` in section 1 (7.1.22, 3dv); ported to the integration branch (`164fb26700`) |
| P09 | `dse6/p09-sai-pin` | P05 | #85 (draft) | PR open; ported to origin (`datastax/cassandra#2743`, draft, label `dse-to-hcd2`, 3dv) | at `ac5c1a2c3f` (one commit, 3du); C1, C6, C8; on `dse6/p05-startup-checks`, which is on P04; the rollback to DSE 6.9.26 with `ca` recorded as observed; texts P11 and P15 restore listed under P09; does not restore P07's SAI property (P07 sets it, 7.2.8: (c), 3dv); P08 stacked on it (3dv); ported to the integration branch (`fe3d4a2b43`) |
| P10 | `dse6/p10-codec` | P08 | #86 (draft) | PR open; ported to origin (`datastax/cassandra#2745`, draft, base `dse6/p08-commitlog-hints`, label `dse-to-hcd2`, 3dv) | at `b8e6d955d4` (two commits: `4cc064840c` and the follow-up `b8e6d955d4`, a LIVE complex deletion sent to a DSE 6 peer read as LIVE, 2026-11-04, 3eh; before: one commit, 3dv); C1, C2, new code 7.1.4 (on the integration branch already, `70e73478bd`); uses P02 and P08 only; 1.2's row (none on the wire or in behaviour; the differences on paths unreachable without the mode in the PR body); the `ReadResponse` hunk with `DseViewWireFormat.columnFilterFor` and the `dseViewHiddenColumns` argument of `ColumnFilter` join P20, `refusedWhenSerializedOnAConnectionAtVersion11` (the test of `OutboundConnection.onRefusedForPre40Peer`) P11, the gossip verbs of `V11SerializationAuditTest` P12; texts P11, P12, P13 and P15 restore listed under P10; review fixes (`DataLimits` errors outside the dialect, the pre-4.0 size inference, the guard loop with the mode off), three new tests and two extended; ported to the integration branch (`5cb1a69636`; the follow-up `08175bae45`); P11 to P26 not restacked on the follow-up yet, origin's #2745 still at `4cc064840c` |
| P11 | `dse6/p11-handshake` | P10 | #88 (draft) | PR open; ported to origin (`datastax/cassandra#2748`, draft, base `dse6/p10-codec`, label `dse-to-hcd2`, 3dw) | at `52cc593e3e` (two commits: `874b36252f` and the follow-up `52cc593e3e`, a DSE version answering the pre-4.0 first message, 2026-10-30; before: one commit, 3dw; C1, C2; C8 does not apply (no link to `DseTlsPorts`); `refusedWhenSerializedOnAConnectionAtVersion11` also tests P10's `OutboundConnection.onRefusedForPre40Peer`; restores texts of P02, P05, P09 and P10; `DsePeers` cut to the identification by a handshake, its gossip methods, the presumption and three test methods join P12, `legacySslPortOnlyForPre40PeersInDse6Mode` P18; `MessagingService.inboundSockets()`; 1.2's row (visible with `NONE`: the handshake timeout, a debug and a trace line, the `DsePeers` attribute, a `compatstatus` line); review fixes (the third message's address, the exact echo, relaxed for DSE 6.8.65 by the follow-up, a short LZ4 block, the reconnection after a raised version); texts P12, P15 and P18 restore listed under P11; ported to the integration branch (`c6debdf154`) |
| P12 | `dse6/p12-gossip` | P11 | #89 (draft) | PR open; ported to origin (`datastax/cassandra#2749`, draft, base `dse6/p11-handshake`, label `dse-to-hcd2`, 3dw) | at `dc6a70bc13` (restacked on P11's follow-up, 2026-10-30, with its texts on DSE 6.8.65's answer to the pre-4.0 first message, which ends the presumption, and the presumption assertions of `knownDsePeerIsFirstSentThePre40MessageNeverTheProbe`; before: `ad0fe66942`, one commit, 3dw); C1, C2; restores texts of P02, P05, P10 and P11; the `dse_version` refusal reworded on both sides (3dp), asserted whole; new code: the WARN of a `DSE_6` start with no DSE peer known (7.1.14), shown to the owner with the PR (7.2.12); `NET_VERSION` re-read in `onRestart`; a state of a non-DSE sender with a value at ordinal 21 dropped; 1.2's row (the HCD-241 translation removed, a `compatstatus` note); texts P15 restores listed under P12; ported to the integration branch (`07c80efda5`) |
| P13 | `dse6/p13-dtest-harness` | P07 | #91 (draft) | PR open (3dw); ported to origin (`datastax/cassandra#2751`, draft, label `dse-to-hcd2`, 3dz) | at `007521dfc8` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `fa38d73192`, restacked on P07, 3dx; opened as `b2bd37d202` on P12, one commit, 3dw; the branch name was planned as `dse6/p13-harness`); C1, C7; restores texts of P08 and P10; no production change; merges after P00 (`Dse6RollbackArtefactsTest` fails at times without it), its joins on P03, P06 and P07 gone with the restack; `Dse6GossipTest` a plain in-JVM dtest (P16's additions there), its HCD 1.2 test moved to `Dse6DialectSmokeTest`; the first mixed-cluster run of P10–P12: no failure; no CI stage runs `jvm-dtest-dse` yet; its comment slip on the repair refusal left out by the restack, P15 restores it; texts P15, P16, P19 and P20 restore listed under P13 (all done, 3dx); ported to the integration branch (`20d642a147`) |
| P14 | `dse6/p14-schema-exchange` | P13 | #92 (draft) | PR open (3dx); ported to origin (`datastax/cassandra#2752`, draft, label `dse-to-hcd2`, 3dz) | at `4ce1e363c8` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `ded2a3386f`, one commit; opened as `7711ae8756`, restacked on the new P13 with P06's texts restored, 3dx); C1; four review rounds, data safety clean; needs P06 below it (no `resource_role_permissons_index` in DSE 6.9.26's `system_auth`), and merges after P00; only a DSE 6 peer gets the empty schema answer, other peers a failure response; new tests `DseSystemKeyspacesTest`, `StorageServiceDse6SystemKeyspacesTest`; restores P06's texts (7.2.9: (b)); 1.2's row: none; texts P15 restores listed under P14; ported to the integration branch (`8893a373d2`) |
| P15 | `dse6/p15-guards` | P14 | #95 (draft) | PR open (3dx); ported to origin (`datastax/cassandra#2755`, draft, label `dse-to-hcd2`, 3dz) | at `b46631c953` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `8a4b6c9b18`, two commits, 3dz; before: `be1fd14788`, one commit, 3dx); C1, C2, C3, C8; eight review rounds; merges after P00; restores texts of P02, P06, P07 (but the part P20 also extends), P09, P10, P11, P12, P13 and P14; keeps "chosen by the callers" (7.2.2: (b)); the final write of the record at drain done (7.1.15); a lost DSE 6 node can be removed (assassinate; removenode force; removenode once every other DSE 6 node is lost), a replacement refused in `DSE_6` (7.1.32), the test hook `setLostPeerSilenceMillis` (1.5), the lab check to run (A62), the threshold as a property (7.2.16, decided: a follow-up); new refusal of `join`; new `Dse6LostDseNodeTest`, `DseUpgradeGuardsWithoutMessagingTest`, `DsePeersRecordDrainTest`; `knownAtStartup` not reused (the plan was wrong); 1.2's row rewritten; texts P16, P17 and P20 restore listed under P15, the sibling rule with P19 and P20; ported to the integration branch (`9bdd59de4d`); follow-up commits decided (3dy): the silence threshold as a property (7.2.16) and the removal of a lost HCD 2.0 node with the replacement refusal reworded (7.2.18), done (3dz): the property `cassandra.internode_compatibility_mode.lost_node_silence_seconds` (1.6) with the startup check `checkLostNodeSilence`, the hook of 1.5 gone, a lost node of this software removable, `REPLACE_REMEDY` naming the removal only, new in-JVM `Dse6LostNodeOfThisSoftwareTest`; ported to the integration branch (`c033c63435`) |
| P16 | `dse6/p16-access-controls` | P15 | #97 (draft) | PR open (3dx); ported to origin (`datastax/cassandra#2757`, draft, label `dse-to-hcd2`, 3dz) | at `1b07bb1940` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `9a9b2aead8`, one commit, restacked on P15's follow-up, 3dz; before: `fdb49d804d`, 3dx; the branch was planned as `dse6/p16-access-control`); C1, C2, C6, C8; five review rounds; merges after P00; P06 in the chain below it; restores texts of P06, P13 and P15; `Dse6UpgradeGuardsTest` touched, `Dse6GuardsTest` kept whole; review changes ported to the integration branch, P21's `MixedModeMultiDcAccessControlTest` among them; 1.2's row (a `compatstatus` line, an MBean attribute, the source of the lone grants); its proposed restores of P14's and P15's items obsolete (7.2.9: (b)); texts P17, P20 (sibling rule), P21 and P22 restore listed under P16; ported to the integration branch (`703b9d6d6f`, pushed by its worker); restacked on P15's follow-up (a javadoc and an import of its tests, 3dz) |
| P17 | `dse6/p17-non-core` | P16 | #98 (draft) | PR open (3dx); ported to origin (`datastax/cassandra#2758`, draft, label `dse-to-hcd2`, 3dz) | at `c723d4aa74` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `bdc0f8c00e`, one commit, restacked, the same patch, 3dz; before: `6e1d0ee6ef`, 3dx); C1, C6; three review rounds; P03 and P06 in the chain below it; merges after P00; the remedies for a DSE-only index aligned on "dropped on DSE before the upgrade" (3dt), the `NONE` refusal's ending reworded; the open item of the node files' message closed (the copy of the nodes directory, 3ds); `nonCoreKeyspaceFeature` left to P23; 1.2's row (a `compatstatus` line, an MBean attribute, the `NONE` refusal's text); restores texts of P04, P06, P15 and P16; ported to the integration branch (`c5f79d64e4`) |
| P18 | `dse6/p18-tls-ports` | P11 | #90 (draft) | PR open; ported to origin (`datastax/cassandra#2750`, draft, base `dse6/p11-handshake`, label `dse-to-hcd2`, 3dw) | at `160ac8dc9a` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `c840621f9c`, two commits, 3dz; before: `7dd3453655`, one commit, 3dw); C1; C8 does not apply; `legacySslPortOnlyForPre40PeersInDse6Mode` moved from P11; needs nothing of P12; 1.2's row: none; the SSL fallback with optional encryption, an existing behaviour (7.2.11, decided: (b), a follow-up); a text P22 restores listed under P18; ported to the integration branch (`5c5f10067d`); follow-up commit decided (3dy): the plain fallback refused in `DSE_6` towards a pre-4.0 or unknown peer (7.2.11: (b)), done (3dz): `DseTlsPorts.sslFallback` for messaging and, beyond the decision, streaming (kept by the owner, 7.2.21, 7.1.41), the WARN once per peer, new `DseTlsFallbackTest`; the origin port at the same head; ported to the integration branch (`a47965428c`) |
| P19 | `dse6/p19-batchlog-paxos` | P13 | #93 (draft) | PR open (3dx); ported to origin (`datastax/cassandra#2753`, draft, label `dse-to-hcd2`, 3dz) | at `46d7da79d9` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `dc096521d7`, one commit; opened as `4826faa3fc`, restacked on the new P13, 3dx); C1; four review rounds; the fixture schema of P13 used by its two in-JVM tests; review changes (kept-batch ERRORs capped, a lenient version read, the repair timing only in `DSE_6`, new tests); 1.2's row (rows that already failed); texts of the sibling P15 left out, restored by whichever merges second; ported to the integration branch (`e19fe7d865`) |
| P20 | `dse6/p20-view-wire` | P19 | #96 (draft) | PR open (3dx); ported to origin (`datastax/cassandra#2756`, draft, label `dse-to-hcd2`, 3dz) | at `8a2390b74c` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `8bce824c5b`, two commits, 3dz; before: `7255ad8d9e`, one commit, 3dx); C1, C8; two review rounds; on P19 (decided while preparing: the owner's view-batch wording changes P19's code); merges after P00; new code: the advice of a kept view batch (7.1.27); adds the view hunks P10 left out; restores the texts of P07 and the `hidden_columns` lines of P13; closes P07's `restoreDdlFreeze` item; the sibling rule with P15 and P16; 7.2.13 and 7.2.14 decided (a follow-up, P26); 1.2's row (the view-batch ERROR only); ported to the integration branch (`1751a64229`); follow-up commit decided (3dy): "or repair the view" (7.2.13), done (3dz): the repair of the view on every node first; ported to the integration branch (`cdfe5b5737`); P26 on it (7.2.14) |
| P21 | `dse6/p21-multi-dc-tests` | preview | #103 (draft) | PR open (3dy); ported to origin (`datastax/cassandra#2763`, draft, label `dse-to-hcd2`, 3dz; the origin head still the one before the rebase) | at `c6b83197dc` (rebased on the rebuilt preview branch, the same patch, 2026-10-30; before: `17ac3d75af`, one commit, rebased on the rebuilt preview branch, the same patch, 3dz; before: `9d13ffbccc`, 3dy; the branch was planned as `dse6/p21-two-dc-tests`); C1, C6; two review rounds; on the preview branch, per 7.2.17: (a), the owner's choice (7.1.38); test-only, 1.2's row: none; takes the integration branch's wording of `MixedModeMultiDcAccessControlTest` (P16's port, 3dx); ported to the integration branch (`612b479b15`) |
| P22 | `dse6/p22-preflight-node` | preview | #99 (draft) | PR open (3dy); ported to origin (`datastax/cassandra#2759`, draft, label `dse-to-hcd2`, 3dz; the origin head still the one before the rebase) | at `b580893480` (the second follow-up, the whole key directory and its keytab in the TDE remedies, from L06, 2026-10-30, five review rounds, ported to the integration branch with P23's as `02dfb47dcb` on `dse-to-cc5-split-fixes`, 7.1.43; before: `671bbffd3d`, rebased on the rebuilt preview branch, the same patch, 2026-10-30; before: `d99b74159b`, two commits: `180569f3ab`, amended with the remedy for encrypted DSE hints files, 7.2.19, and rebased on the rebuilt preview branch, 3dz; on it the follow-up `d99b74159b` of the TDE texts, 7.2.22; before: `ba13ced3d3`, 3dy); C1, C4, C6, C7; three review rounds, five for the follow-up; restores a text of P18 (3dw); the javadocs of `CassandraAuthorizer` restored by P23 instead (3dy); `DseTableReader` and `DseNodeFixture` cut, their other parts in P23 and P25; new test helper `HintsDescriptorBytes`; new code: `HINTS_COMPRESSION`, blocking, on the key and on the headers of DSE hints files (7.1.22, 7.1.30; the header check beyond the approval, 7.2.19), and `HINTS_UNREADABLE`; `upgrade_steps`, `pre-hcd-`; 1.2's row: none in the server; texts P23, P24 and P25 restore listed under P22; ported to the integration branch (`d040ecca9f`; the remedy for encrypted hints files `2b49cfe285`, 3dz; the TDE texts `57a86d1e49`, 7.2.22, on `dse-to-cc5-split-fixes` and the integration branch, built on `f8502591f8`, fast-forwarded, merged as `e3750a9afb`; it replaces `ccfdbce99b`) |
| P23 | `dse6/p23-preflight-schema` | P22 | #100 (draft) | PR open (3dy); ported to origin (`datastax/cassandra#2760`, draft, label `dse-to-hcd2`, 3dz; the origin head still the one before the rebase) | at `681ce4c6ce` (five commits: the fourth follow-up, `KEYSPACE_REPLICATION` for the other replicated system keyspaces with several data centers after the owner's answer of 7.1.47, and a missing `nodes/peers` read as no peer, from L07, 2026-11-01, twenty review rounds and three of the restack, ported to the integration branch as `752d025a58`; before: `29b83b5df5`, four commits: the third follow-up, `SYSTEM_AUTH_REPLICATION` graded for small clusters after the owner's answers to 7.1.44's choices, 2026-10-31, twelve review rounds, ported to the integration branch as `2ea81d5c5e`; before: `5e367f2e3f`, three commits: the second follow-up, `SYSTEM_AUTH_REPLICATION`, 2026-10-31, 7.1.44, twelve review rounds, ported to the integration branch as `36d3cf24ad`; before: `1dbacc0242`, two commits: the PR's commit rebased on P22's second follow-up and the follow-up, the system tables of `TDE_TABLE`, from L06, 2026-10-30, five review rounds, ported to the integration branch with P22's as `02dfb47dcb`, 7.1.43; before: `7d3e51000c`, restacked on P11's follow-up, the same patch, 2026-10-30; before: `4500dfd9af`, one commit, rebased on P22's follow-up, 7.2.22, its `encryptedTablesBlock` taking the new texts; before: `b8a9327335`, rebased, 3dz; `49e59dc403`, 3dy); C1, C6; four review rounds, five for the follow-up, twelve for the second, twelve for the third, twenty (and three of the restack) for the fourth; restores P07's, P06's (the javadocs of `CassandraAuthorizer`, planned for P22) and P22's texts; `big` sstables refused before they are opened; names escaped; `access_controls`; 1.2's row: none in the server; texts P24 and P25 restore listed under P23; ported to the integration branch (`84dc15e9ea`) |
| P24 | `dse6/p24-preflight-aggregate` | P23 | #101 (draft) | PR open (3dy); ported to origin (`datastax/cassandra#2761`, draft, label `dse-to-hcd2`, 3dz; the origin head still the one before the rebase) | at `d669269300` (two commits: the PR's commit restacked on P23's fourth follow-up, `152b56eb85`, and the second commit, `NO_PEERS_RECORDED`, 2026-11-01, ported to the integration branch as `8277572289`; before: `312b7555ca`, restacked on P23's third follow-up, the same patch, 2026-10-31; before: `04cd3147a1`, restacked on P23's second follow-up, the same patch, 2026-10-31; before: `828bbb6c7a`, rebased on P23's follow-up, the same patch, 2026-10-30; before: `ca843622e6`, restacked on P11's follow-up, the same patch, 2026-10-30; before: `86155e3946`, one commit, rebased on P22's follow-up, the same patch, 7.2.22; before: `2af97becd5`, rebased, 3dz; `35094ffb65`, 3dy); C4, C6; four review rounds; restores P22's and P23's texts; strict reading of the reports, `NOT_A_FILE_SKIPPED`, `--aggregate` with `--json` and `--help` only; new `STALE_REPORT`, blocking, 24 hours and 10 minutes (7.2.20); 1.2's row: none; texts P25 restores listed under P24; ported to the integration branch (`74c0c885c7`) |
| P25 | `dse6/p25-preflight-paxos-rollback` | P24 | #102 (draft) | PR open (3dy); ported to origin (`datastax/cassandra#2762`, draft, label `dse-to-hcd2`, 3dz; the origin head still the one before the rebase) | at `a79c1783f5` (two commits: the PR's commit restacked on P24, `5310e5c2cd`, and the second commit, `nodes/peers` trusted by the node inspection's rules, 2026-11-01, ported to the integration branch as `b7b3ed7e31`; before: `541f05160c`, restacked on P24, the same patch, after P23's third follow-up, 2026-10-31; before: `8730071e04`, restacked on P24, the same patch, 2026-10-31; before: `98e58446ae`, rebased on P24, the same patch, 2026-10-30; before: `ce5283134f`, restacked on P11's follow-up, the same patch, 2026-10-30; before: `9c3ecca631`, one commit, rebased on P22's follow-up, the same patch, 7.2.22; before: `bb7eb312ad`, rebased, 3dz; `52af03c110`, 3dy; the branch was planned as `dse6/p25-preflight-paxos`); C1, C2, C4, C6, C7 (`pre-hcd-`, `hcd-written-quarantine`); four review rounds; restores P22's, P23's and P24's texts; non-trie sstables refused before they are opened (P23's risk, confirmed); a data directory without `system.paxos` a problem (a review blocker); `valid_until`; the guard `DOCUMENT_REFERENCE`; 1.2's row: none; its tool sources equal the integration branch's; ported to the integration branch (`ed17b13c51`) |
| P26 | `dse6/p26-view-stored-updates` | P20 | #104 (draft) | PR open (3dz); ported to origin (`datastax/cassandra#2764`, draft, base `dse6/p20-view-wire`, label `dse-to-hcd2`, 3dz) | at `fbf0335bbd` (restacked on P11's follow-up, the same patch, 2026-10-30; before: `7c43bffe6e`, one commit, 3dz); new code decided by the owner (7.2.14: translate as a follow-up, 7.1.35); three review rounds, clean; merges after P00 (its PR body: "merges after #75"); translates the view updates of DSE's batchlog, hints and, beyond the plan, commit log segments, only when the catalog lists exactly the column (else a WARN once per view and the behaviour of before); 1.2's row: none; `DseFixtures` (P01's) gains the DSE layout helpers, no DSE-written fixture holding such an update (a collection item); the class javadoc of `DseViewHiddenColumnCatalog` extended after the sentence of the sibling rule, no conflict of its own; new in-JVM `Dse6StoredViewUpdatesTest`; ported to the integration branch (`a19d77fdaa`) |
| P27 | `dse51/p27-fixtures` | P25 | #114 (draft) | PR open (3ei) | at `7cb5455bbd` (one commit, on P25 at `a79c1783f5`); four review rounds; test-only: 316 files, +11 232/−3 (one build line, the RAT exclusion of the transaction logs; 1 096 test lines in the new `Dse51Fixtures` and in `DseFixtures` and `DseFixturesTest`; 311 fixture files and the fixtures' `README.md`); captured locally on real DSE 5.1.51 nodes on Java 8, three clusters on the loopback interface, the internode bytes through a user-space relay since no packet capture was available; beyond the entry as planned: the accessors in a class of their own reached by `DseFixtures.dse51()`, the lab playbooks given no 5.1.51 run (their steps run by hand), `system_auth.roles` left out (it holds password hashes); what the capture confirms and contradicts corrects the plan (section 9's introduction); P28 to P30 restacked on it (2026-11-06), the patch unchanged, `Dse6StartupChecksTest.theFilesDseWroteAreNotFlagged` red on it alone (P28's restack commit fixes it); ported to the integration branch (`b5740e52b9`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `5d34e5c3cb`) |
| P28 | `dse51/p28-mode-peer-identity` | P27 (P25 until the restack, 9.3) | #112 (draft) | PR open (3ei) | at `b8f9e486ea` (six commits, on P27 at `7cb5455bbd`: the five of the review rebased unchanged, `a2467fbbb6` to `a1a3330838`, and a test-only commit on the fixtures; before the restack, `d9b82a302f`, five commits on P25 at `a79c1783f5`); the first patch of the DSE 5.1 series, opened on P25 while P27 waited on its capture (9.3); five review rounds, and three on the sixth commit; 25 files, +2 035/−84 (production and configuration 13 files, +586/−76, unchanged by the restack; the sixth commit 3 files, +142/−2: the 5.1 peer rule on the captured gossip and handshakes, and `Dse6StartupChecksTest.theFilesDseWroteAreNotFlagged` fixed for P27's fixtures); beyond the entry as planned: the new `schema/Dse51Compressors` (a table compressor DSE 5.1 cannot read refuses the start; called from `CassandraDaemon` and the in-JVM `Instance`), `big` selected for a client with an INFO line, the unknown-value text of the mode in every mode (one assertion of `InternodeCompatibilityModeTest`), `checkDsePeersWithoutFlag` naming the mode (a `DSE_5_1` case in `Dse6StartupChecksTest`), `CassandraRelevantProperties` and `conf/cassandra_latest.yaml`; carries to P29 and P34 the advice of the compressor refusal, to P31 the refusal at DDL and schema-apply time, and to P29, P31 and P34 the texts of the mode each makes false; ported to the integration branch (`e0d9a21864`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `1c7c2a37d5`; the restack's test commits as `46b5ec446b`) |
| P29 | `dse51/p29-startup-disk` | P28 | #113 (draft) | PR open (3ei) | at `c5decbcd2f` (three commits, on P28 at `b8f9e486ea`: the commit of the review rebased unchanged, `71e538988a`, a test-only commit on the fixtures, `bef4734878`, and the commit of decision 3ek; before the restack, `f1ffccfcd8` on P28 at `d9b82a302f`); six review rounds, three on the second commit and four on the third; 37 files, +2 817/−228 (production and configuration 18 files, +646/−219, 17 files, +650/−218 before the third commit, unchanged by the restack on P27; the second commit 8 files, +513/−75; the third 6 files, +168/−67); beyond the entry as planned: big sstables accepted up to `oa`, not `me`, until P34; the 5.1 marker and record are files of their own (`dse51-upgrade-in-progress`, `dse51-peers-seen`), not a source field in the DSE 6 ones; the transaction logs named with the version written (`nb`); their records as DSE 5.1.51 writes them (the path without the trailing `-`; remove-record times cut to the second until the third commit, as the files give them, in milliseconds, since), which corrects A64 Q64.10 item 2 on the path, and their files found by the record's URI at start; files not in the entry: `DseFixtures`, `DseHintsContentTest`, `DseHintsAcknowledgementTest`, the three `Dse51Mode*Test` classes, the new `LogTransactionDse51Test` and the `Config` javadoc; its tests' generated DSE 5.1 artefacts checked against P27's or replaced by them at the restack; points decided by 3ek (9.7, items 16, 17, 19 and 23; applied here in the third commit: items 19 and 23, a hints file without its statistics companion loaded with the WARN in every mode); carries to P31 the 5.1 record and the texts it makes reachable, to P34 the limit `me` and the advice of the compressor refusal, to P35 and P37 the two file names; ported to the integration branch (`28fb442eea`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `62c5462355`; the restack's test commits as `46b5ec446b`; the changes of 3ek, with P29's, P31's and P33's, as `b771bc4cd0` on both, built on `597ba37c07`) |
| P30 | `dse51/p30-system-tables` | P29 | #115 (draft) | PR open (3ei) | at `c7c57bbdb1` (two commits, on P29 at `c5decbcd2f`: the commit of the review, `17a28c284b`, and a test-only commit on the fixtures, both rebased without conflicts and unchanged at the restack of 3ek; before it, `2666543dd1` on P29 at `bef4734878`, its first commit `d9e96453df`, a conflict in a test javadoc resolved; before the restack on P27, `1df79b6138` on P29 at `f1ffccfcd8`); ten review rounds, and three on the second commit; 14 files, +3 267/−24 (production 8 files, +836/−3, unchanged by the restack; the second commit 3 files, +744/−66); beyond the entry as planned: the five DSE 5.1 columns recorded as dropped system columns of `system.local` and `system.peers` in every mode, as `system.local` already records `thrift_version`, not a rule in `SerializationHeader` (the table definitions, `DESCRIBE … WITH INTERNALS` and ten rows of `system_schema.dropped_columns` change in every mode, `NONE` included), and the values read at the first start kept in a durable record, `<metadata_directory>/dse51-system-columns`, both signed off by 3ek (9.7, items 21 and 22); the replay flag from the messaging version, mutations counted, `system.local`, `workload` and `graph` read too; files not in the entry: `SystemKeyspace`, `TableMetadata`, `StartupChecks`, `CassandraDaemon`, the in-JVM `Instance`, `Dse51StartupChecksTest`, `Dse51ModeSmokeTest`; since the restack, tests on the captured `system.local` and `system.peers` sstables and commit log segments, an in-JVM start on DSE-written sstables among them; the lab cell not run; carries to P32 and P33 `Dse51SystemTables.stored()`, to P35, P37 and the runbook the record, its `.tmp` file and its `.unreadable-*` copies, deleted with the 5.1 marker at the flag drop, and to P37 and the runbook a rollback that does not keep both the 5.1 marker and the record; ported to the integration branch (`79f8458d4f`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `8e4dd6257c`; the restack's test commits as `46b5ec446b`) |
| P31 | `dse51/p31-messaging-peers-schema` | P30 | #117 (draft) | PR open (3ei) | at `0d12f3403e` (two commits, on P30 at `c7c57bbdb1`: the commit of the review rebased unchanged, `ad339acd38`, and the commit of decision 3ek; before the restack of 3ek, `2ee596bb12` on P30 at `2666543dd1`); eight review rounds, and four on the second commit; opened with a title lacking the `[P31]` of 9.1 and section 4, since retitled with it; 100 files, +4 502/−514 before the second commit (production and configuration 69 files, +1 426/−440; tests 31 files, +3 076/−74), 101 files, +4 748/−561 with it (production and configuration 70 files, +1 484/−471; tests 31 files, +3 264/−90); `DseCompat.enabled()` true in `DSE_5_1`: the pre-4.0 dialect with DSE 5.1 nodes, the guards and the schema freeze of `DSE_6`, repair messages and Thrift reads answered with a failure response, DSE 5.1 peers identified and recorded, compressors DSE 5.1 does not read refused at DDL, schema-apply and JMX time; beyond the entry as planned: the compressor check as a wrapper in `AlterSchemaStatement`, the JMX override checked, sites pinned to `DSE_6`, skipped or opened beyond 9.2.1's table, "held back" for pulls only, the texts naming the release of the mode only, signed off by 3ek with the `NONE` expectation of `DsePaxosRowsTest.decodingVersions` and the `NONE` texts naming DSE 6 (9.7, items 24 to 30); item 16, decided by 3ek, applied in the second commit: a start in `DSE_6` refused while the DSE 5.1 marker is present or the record of DSE 5.1 peers lists a peer or cannot be read (`Files.exists`, so a metadata directory that is not a directory or cannot be searched refuses nothing), the record's remedy that of `NONE`, the override applying in `DSE_6` with a WARN of its own; `DseViewWireFormatTest.rowsOfTheDseFixtureGoBackToDseAsDseWroteThem` red on it as on its base (the sibling rule of P15 and P20, 1.8); the lab cells 2, 4, 5 and 9 not run; carries to P32 the DSE-flagged handshake in `DSE_5_1`, to P33 the rest of `CassandraAuthorizer`, to P37 the decoding of DSE 5.1 Paxos rows by the Paxos rollback (the PR body names P35); ported to the integration branch (`65841acc52`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `5cadcb78f9`; the changes of 3ek, with P29's, P31's and P33's, as `b771bc4cd0` on both, built on `597ba37c07`) |
| P32 | `dse51/p32-handshake-gossip-tls` | P31 | #118 (draft) | PR open (3ei) | at `9ecbc11bb4` (one commit, on P31 at `0d12f3403e`, rebased at the restack of 3ek, one conflict in `Dse51StartupChecksTest`'s imports and class javadoc merged with P31's `DSE_6` cases, nothing else changed; before it, `16909884d3` on P31 at `2ee596bb12`); four review rounds; 34 files, +1 721/−125 (production and configuration 23 files, +540/−109; tests 11 files, +1 181/−16; −124 and −15 before the restack of 3ek); in `DSE_5_1` the gossip, handshake and TLS sites take DSE 5.1.51's rules: delta gossip to DSE 5.1 nodes, the DSE state in DSE 5.1's form with `dse_version` `5.1.51` (the only value of the property in the mode, `none` refused), no state above ordinal 24 to them, the saved DSE 5.1 peers seeded at 11, a DSE 5.1 node at 10 refused both ways, DSE 6's handshakes refused, the TLS port rule of Apache Cassandra 3.11; beyond the entry as planned: `NET_VERSION` unchanged, `GossipDigestAck` and `Ack2`, `DsePeers.presume` and `refutePresumption` kept on `DSE_6`, the refusals outbound too, the inbound refusal of a pre-4.0 first message requesting 12, the ordinal filter, the release first in the seeding, the names kept, the in-JVM test with the native transport, the new `Dse51GossipStates`, streaming's TLS fallback refused, all signed off by 3ek (9.7, items 31 to 37); the lab cells 3, 4 and 10 not run; carries to P33 `Dse51GossipStates.gossipedWorkloads`; ported to the integration branch (`637fe8c563`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `c05fd7e708`) |
| P33 | `dse51/p33-grants-access-controls-indexes` | P32 | #119 (draft) | PR open (3ei) | at `31e51deb81` (two commits, on P32 at `9ecbc11bb4`: the commit of the review rebased as `d74287dcab`, one conflict in the class javadoc of `InternodeCompatibilityMode` merged with P31's "`NONE` or `DSE_6`", and the commit of decision 3ek; before the restack of 3ek, `d037a90a62` on P32 at `16909884d3`); three review rounds, and four on the second commit; 38 files, +2 774/−181 as opened (production and configuration 21 files, +915/−167; tests 17 files, +1 859/−14), +2 777/−184 for the rebased first commit, 39 files, +3 293/−202 with the second (production and configuration 22 files, +1 059/−188; tests 17 files, +2 234/−14); in `DSE_5_1` the grant, access-control, non-core and index sites take DSE 5.1.51's rules: only DSE 5.1's permissions written, `MODIFY` as one name; `rows/` grants and the `DSE_RLACA` key of a table or a view refuse the start, the access controls checked again periodically; the row a failed `UNRESTRICT ROWS` on a view leaves refused before the schema load, nothing repaired (9.7, item 18); DSE 5.1's RLAC expression refused, counted and answered with a failure; the non-core traces read from the raw rows of `system_schema` and the stored workloads before the schema load, the gossiped workloads once gossip has settled and periodically; DSE 5.1's Search classes refused, SASI as a no-op index, no SAI index created; beyond the entry as planned: the checks on raw rows, the gossiped workloads after the join, `DseViewWireFormat` and `writesDseModify` kept on `DSE_6`, the recheck scheduled, no proxy check, the version-0 view at unit level, the rollback's deletion of the marker and record, the wait of the cluster-wide pass with replicas of `system_auth` down, `NoopIndex`'s names, the serializer's refusal of a user expression and the SAI refusal under `default_secondary_index`, all decided by 3ek (9.7, items 38 to 43; item 43's change taken); `DateTieredCompactionStrategy` refused, decided by 3ek (9.7, item 44); applied here in the second commit: items 43 and 44 (in `DSE_5_1`, a cluster-wide read still failing on the request at the end of the wait falls back to this node's replica with a WARN, unless its `role_permissions` has DSE 6's columns, a guardrail abort or another error still refusing; tables and views on `DateTieredCompactionStrategy` refused before the schema load, with the remedy, the compaction of views read too); `DseViewWireFormatTest.rowsOfTheDseFixtureGoBackToDseAsDseWroteThem` red, as on its base (9.1's 1.1); the lab cells 13 and 14 not run; carries to the runbook the notes of deviations 9 and 10 (the start after the wait on this node's replica, with the WARN) and the switch of tables and views on `DateTieredCompactionStrategy` to `TimeWindowCompactionStrategy` on DSE 5.1 before the first node, and the `REVOKE` of a table's `rows/` grants; to P36 the blocking check of `rows/` grants, the warning of proxy grants (item 41, 3ek) and the remedies of item 18; to P37 the files the rollback deletes; ported to the integration branch (`72d3029bf6`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `7824730b76`; the changes of 3ek, with P29's, P31's and P33's, as `b771bc4cd0` on both, built on `597ba37c07`) |
| P34 | `dse51/p34-me-writer-storage-mode` | P33 | #120 (draft) | PR open (3ei) | at `7a8cae0db6` (two commits, on P33 at `31e51deb81`: the commit of the review, `8f2fd7ed36`, rebased at the restack of 3ek, conflicts in the yaml comment of the mode, the class javadoc of `InternodeCompatibilityMode` and the imports of `Dse51ModeSmokeTest` resolved with P31's and P33's 3ek texts merged in, `Dse51ModeSmokeTest` started without `dse_restrictions_local_check_only`; before it, `fffafcfbe9` on P33 at `d037a90a62`; and the follow-up commit `7a8cae0db6`); twelve review rounds, and a review of the restack, whose findings on texts that predate it (the guards sentence of `InternodeCompatibilityMode`, the remedies of the start refusals on the DSE 5.1 files naming `storage_compatibility_mode: DSE_5_1` and the big format, `nb` for `me` in `DseTransactionLogsTest`) the follow-up commit addresses; 63 files, +4 740/−472 as opened (production and configuration 36 files, +1 595/−228; tests 27 files, +3 145/−244), +4 735/−465 restacked (production +1 590/−221), 64 files, +4 775/−490 with the follow-up commit (production and configuration 36 files, +1 605/−228; tests 28 files, +3 170/−262); in `DSE_5_1` the node writes big `me` through the new `storage_compatibility_mode: DSE_5_1`, the two settings requiring each other: flush, compaction, scrub and `upgradesstables`, the offline tools run with its configuration and the clients in the mode too (their version tested, no write through them); the components of `me` byte for byte DSE 5.1.51's on P27's sstables but for the order of `TOC.txt`; refused in the mode: column types DSE 5.1 cannot read, another checksum type, transient replication, incremental repair, entire-sstable streams of other versions, a table's `min_compress_ratio`, sstables left on disk with a compressor DSE 5.1 does not read; the advice of the compressor refusals inside the mode (`ignore_dse51_compression`, `allow_ddl`, `upgradesstables -a`); big sstables newer than `me` refused at a start in the mode; outside `DSE_5_1`, the rebuilt bloom filter of a legacy sstable saved in its old layout and the memtable text naming `DSE_5_1`; beyond the entry as planned: the rewrites let run in the mode, the index table's compression, the two changes of `Statistics.db`, the every-mode bloom filter and text, the start check of the sstables on disk, the place of the `min_compress_ratio` refusal, the wider column-type refusals, the import, repair and gate points covered otherwise and the refusal of an entire-sstable stream, and the size, open to the owner (9.7, items 45 to 53), with the declined `sstableupgrade` remedy (item 54); the lab cell 11 not run; a side bug outside the series (`Row.toString` of a non-frozen UDT, 9.5); carries to the runbook the compressor remedy, the rewrite of the `me` sstables after the flag drop before any incremental repair and `stream_entire_sstables: false` on the nodes without the mode while some are in it; ported to the integration branch (`1284bd80f8`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `3be7e12672`, conflicts resolved in `SerializationHeader`, `UnfilteredSerializer` and `SerializationHeaderTest`; after the restack of 3ek, `b771bc4cd0`, the changes of P29, P31 and P33, makes the integration branch P34's tip at `8f2fd7ed36` for the 20 files it touches, but for the integration branch's memtable pin in the two yaml files; the follow-up commit, squashed with P35, as `9c4245cb00` on both, built on `33069ae4e5`) |
| P35 | `dse51/p35-preflight-node-inspection` | P34 | #121 (draft) | PR open (3ei) | at `7cb24f201a` (one commit, on P34 at `7a8cae0db6`); eleven review rounds; 16 files, +3 968/−162 (production 10 files, +2 513/−160; tests 6 files, +1 455/−2); `dsepreflight` inspects a DSE 5.1.51 node as well as a DSE 6 one, read-only, the inspection chosen from the node's release (DSE 6's `nodes/local`, else `ds_version.txt`, else a `system.local` in big 3.x sstables): the new sibling `Dse51NodeInspector`, the checks both inspections make moved unchanged to package-private helpers of `NodeInspector`; the big sstables of `system.local`, `system.peers` and `system_schema` read from a scratch copy, the node's files unchanged; the report at `FORMAT_VERSION` 1 with a new `dse51` section; blocking: another release, sstables other than big `me`, Thrift on, the two refused JVM options, a second native port, P33's markers (`DateTieredCompactionStrategy` among them), `system_info_encryption`, encrypted or compressed hints and unknown header parameters, hints and commit log segments of other versions, DSE 6's files (fail-closed); reported: whether RLAC is enforced, the TLS settings, the tool's JDK, the snitch; the aggregate refuses DSE 5.1 reports until P36 (`DSE51_REPORT`); the new option `--jvm-options`; no change of behaviour in the server; open to the owner (9.7, items 57 to 62): the Thrift clients gauge named, not read, `jvm.options` read with Apache Cassandra 3.11's rule and `ds_version.txt` looked for in the installation directory only, TLS never blocking, the additions beyond the entry, the size, and the departures not among the PR body's deviations; DSE's Java 8 not checked (item 55); the lab cell 15 not run; carries to the runbook Thrift off, one native port, the remedy for a restricted view after its trial and `--jvm-options`; to P36 `DSE51_REPORT` and the `dse51` section; ported to the integration branch (`9c4245cb00`, squashed with P34's follow-up commit, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `33069ae4e5`) |
| P36 | `dse51/p36-preflight-schema-inspection` | P35 | #122 (draft) | PR open (3ei) | at `c0b7521732` (one commit, on P35 at `7cb24f201a`); five review rounds; 11 files, +1 864/−182, no new file (production 6 files, +924/−134; tests 5 files, +940/−48); `dsepreflight` checks the schema and the access controls of a DSE 5.1.51 node, read offline from the big `me` sstables of `system_schema` and `system_auth.role_permissions` (`SchemaInspector.forDse51`, DSE 6's parsers with what DSE 5.1 has and lacks), and aggregates DSE 5.1 reports (`DSE51_REPORT` lifted); blocking: SASI indexes, views restricted to rows in a node's schema (the remedy, the view dropped and created again, marked as not validated), the row a failed `UNRESTRICT ROWS` on a view leaves (no repair given), tables restricted to rows and `rows/` grants, COMPACT STORAGE with its DSE 5.1 remedy, and DSE 6's other schema checks, graded as for DSE 6; a warning: proxy grants; the aggregate names the nodes of each restricted view and leftover row, and refuses other DSE 5.1 releases and DSE 6 reports beside DSE 5.1 ones; the report at `FORMAT_VERSION` 1, its `dse51` section with the two view lists; no replication check for DSE 5.1; no change of behaviour in the server; open to the owner (9.7, items 63 to 67): the replication of `system_auth`, the tool's and P33's texts on restricted views, the additions beyond the entry, the size and the points the tests do not reach; the local trial of item 18 done (2026-11-07: the remedy for a restricted view validated, the repair of the leftover row chosen, the follow-ups of P33's and P36's texts proposed in item 64); the lab cell 16 not run; carries to the runbook the schema changes on DSE 5.1, the `REVOKE` after `UNRESTRICT ROWS`, the flush of `system_auth` and the aggregate of every node's report; ported to the integration branch (`9b85bf3f6d`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `3593a4c847`) |
| P37 | `dse51/p37-preflight-paxos-rollback` | P36 | #123 (draft) | PR open (3ei) | at `cd79abe8f2` (one commit, on P36 at `c0b7521732`); seven review rounds; 18 files, +3 252/−118, four new (production 10 files, +1 497/−110; tests 8 files, +1 755/−8); `dsepreflight`'s Paxos rollback (`--paxos-rollback`) reads a node going back to DSE 5.1, told apart as the node inspection tells a DSE 5.1 node: its big sstables from scratch copies, its data centers from `system.local` and `system.peers` of the `pre-hcd-<timestamp>` snapshot, the proposals DSE 5.1 stored at 10 or 11 decoded through P31's mapping, the report with `rollback_to: DSE 5.1`; the new rollback check (`--rollback-check`, `Dse51RollbackInspection`), on a drained HCD 2.0 node before the restore, blocking: sstables other than big `me` with a numeric generation, a transaction log, a commit log segment that holds an entry, hints files of another version or with an empty or damaged descriptor, the snapshot of the system tables missing, ambiguous or without sstables, a metadata directory without the 5.1 marker, inputs that cannot be read; version-1 hints accepted and listed by target, warnings for targets `system.peers` does not show running DSE 5.1 (waiting on A67) or does not know, and for SAI files; what the rollback removes, may remove and keeps listed; the aggregate skips its reports; items 22 and 39 applied: the rollback keeps the 5.1 marker and removes P30's record and its `.tmp` (listed for removal), P35's node inspection blocks a record beside the marker, P33's workloads refusal names the record only; no change of behaviour in the server; open to the owner (9.7, items 68 to 76): the new Paxos test class, the marker kept with the change to P35, the refusals and additions beyond the entry, two readings of the entry, the size, the texts every run of the tool shows, P35's `DSE6_UPGRADE_FILES` text, the points the tests do not reach and the saved caches directory no option sets; the lab cells 6 and 7 not run; carries to P38 the warning of hints for HCD 2.0 targets and the hints by target, to the runbook the DSE 5.1 rollback steps; ported to the integration branch (`4bdfda255d`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on `74ff5ab272`) |

Status values: planned, in progress, blocked, PR open, merged.

The preview branch (section 4, decision 3dx): `dse-to-hcd-server-side-preview` at `f228cb324a`, `main-5.0` at
`b8bdd16490` with merges of P00, P17 (the chain P01 to P17), P18 and P20 (P19 and P20), on the eolivelli fork and the
IBM mirror; mock PR #94 (draft, label `dse6-split`, never merged); not on `datastax/cassandra` yet (the skill's next
plan). With P17 in it, P22 to P25 (and P21, if the owner agrees, 7.2.17; the owner agreed, 7.1.38) can be opened on it.
*Opened (decision 3dy): P22 (#99) and P21 (#103) on it, P23 to P25 stacked on P22; the branch was not rebuilt.*
*Decision 3dz: on `datastax/cassandra` as the mock PR's port, #2754 (label `dse-to-hcd2`, still at `f228cb324a`
there). Rebuilt as `a7b7c2fcf5`: merges of P00, P17 (the chain P01 to P17), P18 and P26 (P19, P20 and P26); P21 to P25
rebased on it (section 4).*

All 26 patches, P00 to P25, are open (decision 3dy), as draft PRs with the label `dse6-split`, and P26 is planned
(7.2.14); follow-up commits on P15, P18 and P20 are in progress (7.2.11, 7.2.13, 7.2.16, 7.2.18); P00 to P12 and P18 are
ported to origin; the completeness check of section 5 finds no split error. *Decision 3dz: all 27 patches, P00 to P26,
are open (P26 as #104, on P20, merging after #75); the follow-up commits of P15 (`8a4b6c9b18`), P18 (`c840621f9c`)
and P20 (`8bce824c5b`) are done, P16 and P17 restacked (`9a9b2aead8`, `bdc0f8c00e`); every PR of the series, and the
preview's mock PR, is ported to origin (the preview's and P21 to P25's new heads not synced there yet); the preview
branch is rebuilt (`a7b7c2fcf5`) and P21 to P25 rebased on it, P22 amended with the remedy for encrypted DSE hints
files (7.2.19, done); the completeness check finds no split error; open for the owner: streaming in P18's refusal
(7.2.21) and the texts of the tool's TDE findings (7.2.22).* *Both decided on 2026-10-30: streaming kept, no code
change (7.1.41); the TDE texts fixed (7.1.42): P22's follow-up `d99b74159b`, P23 to P25 rebased on it, `57a86d1e49` for
the integration branch.* *On 2026-10-30, P11's follow-up (`52cc593e3e`, a DSE version answering the pre-4.0 first
message, DSE 6.8.65's 1024): P12 to P26 restacked on it (P12 with its texts on the presumption), the preview branch
rebuilt as `a3f162688d` (the merge of P00 kept, `53c2805598`; P17, P18 and P26 merged again, P26's conflict in
`DseViewHiddenColumnCatalog` resolved as before), P21 to P25 rebased on it; `3feefa9dcc` for the integration branch.*
*On 2026-10-31, P23's second follow-up (`5e367f2e3f`, `SYSTEM_AUTH_REPLICATION`, 7.1.44): P24 and P25 restacked on it
(`04cd3147a1`, `8730071e04`); `36d3cf24ad` for the integration branch, on `dse-to-cc5-split-fixes`. The owner's
answers to 7.2.24 and 7.2.25 need no code (7.1.45, 7.1.46). The lab answer A63 (2026-10-31, `912bb42570`): the
procedure for an HCD 2.0 node lost for good and the property of the silence threshold validated on DSE 6.9.26, the
runbook's section 6, its header lists and the reference marked so. The owner's answers to the choices of 7.1.44
(2026-10-31): P23's third follow-up (`29b83b5df5`, `SYSTEM_AUTH_REPLICATION` graded for small clusters), P24 and P25
restacked on it (`312b7555ca`, `541f05160c`); `2ea81d5c5e` for the integration branch, on `dse-to-cc5-split-fixes`.*
*On 2026-11-01, the owner's answer on the other replicated system keyspaces (7.1.47) and the local run L07 (a single
node and a data center of three nodes at one replica of `system_auth` upgraded as they are on DSE 6.9.26): P23's fourth
follow-up (`681ce4c6ce`, `KEYSPACE_REPLICATION`, and a missing `nodes/peers` read as no peer), P24 and P25 restacked on
it (`152b56eb85`, `5310e5c2cd`), each with a second commit (`d669269300`: `NO_PEERS_RECORDED`; `a79c1783f5`:
`nodes/peers` trusted by the Paxos rollback as by the node inspection); `752d025a58`, `8277572289` and `b7b3ed7e31` for
the integration branch, on `dse-to-cc5-split-fixes`.*
*On 2026-11-04, P10's follow-up (`b8e6d955d4`, a LIVE complex deletion sent to a DSE 6 peer read as LIVE, decision 3eh):
P11 to P26 not restacked on it yet, and the preview branch not rebuilt; `08175bae45` for the integration branch, on
`dse-to-cc5-split-fixes`.*
*On 2026-11-06, the DSE 5.1 series opened (decision 3ei; section 9): P28 as #112, on P25 until P27's capture exists,
`e0d9a21864` for the integration branch, on `dse-to-cc5-split-fixes`; P29 in progress on P28; P27 and P30 to P38
planned (9.3).*
*Later on 2026-11-06: P29 opened as #113 on P28, `28fb442eea` for the integration branch, on `dse-to-cc5-split-fixes`;
P30 in progress on P29; P27's capture in progress, run locally on real DSE 5.1.51 nodes (P27's entry); P31 to P38
planned (9.3).*
*Later on 2026-11-06: P27 opened as #114 on P25, its capture done locally on real DSE 5.1.51 nodes, `b5740e52b9` for
the integration branch, on `dse-to-cc5-split-fixes`; P28 and P29 to be restacked on it next, so that the chain is P25,
P27, P28, P29, P30; P30 in progress on P29; P31 to P38 planned (9.3).*
*Later on 2026-11-06: P30 opened as #115 on P29, `79f8458d4f` for the integration branch, on `dse-to-cc5-split-fixes`;
two of its deviations open to the owner (9.7, items 21 and 22); P28 to P30 to be restacked on P27 next; P31 to P38
planned (9.3).*
*Later on 2026-11-06: P28 to P30 restacked on P27, so that the chain is P25, P27, P28, P29, P30: #112 rebased onto
`dse51/p27-fixtures`, the commits of each PR unchanged (P30's with a conflict in a test javadoc resolved), each PR given
a test-only commit that reads the fixtures; the production code unchanged; `46b5ec446b` for the integration branch, on
`dse-to-cc5-split-fixes` and `dse-to-cc5-integration`; 9.7 gains item 23; P31 to P38 planned (9.3).*
*On 2026-11-07, P31 opened as #117 on P30, `65841acc52` for the integration branch, on `dse-to-cc5-split-fixes` and
`dse-to-cc5-integration`; five of its deviations and two other points open to the owner (9.7, items 24 to 30), item 16
left out of it and still open; P32 to P38 planned (9.3).*
*Later on 2026-11-07, P32 opened as #118 on P31, `637fe8c563` for the integration branch, on `dse-to-cc5-split-fixes`
and `dse-to-cc5-integration`; its ten deviations and the refusal of a pre-4.0 first message requesting 12 open to the
owner (9.7, items 31 to 37); P33 to P38 planned (9.3).*
*Later on 2026-11-07, P33 opened as #119 on P32, `72d3029bf6` for the integration branch, on `dse-to-cc5-split-fixes`
and `dse-to-cc5-integration`; its eleven deviations open to the owner (9.7, items 38 to 43), item 18 still open, and
`DateTieredCompactionStrategy` raised (9.7, item 44); P34 to P38 planned (9.3).*
*Later on 2026-11-07, the owner decided every open item of 9.7 (decision 3ek: "Item 23: ok / Item 43: fall back /
Section 9.7: yes to all"), each as the plan recommends; the changes to apply to P29 (items 19 and 23), P31 (item 16)
and P33 (items 43 and 44) are listed in 9.7's table; P34 to P38 planned (9.3).*
*Later on 2026-11-07, P34 opened as #120 on P33, `1284bd80f8` for the integration branch, on `dse-to-cc5-split-fixes`
and `dse-to-cc5-integration`; its eleven deviations and three other points open to the owner (9.7, items 45 to 54); the
restack of 3ek (P29, P31 and P33 changed, P30 to P34 rebased) in progress, which changes P34's SHAs; P35 to P38 planned
(9.3).*
*Later on 2026-11-07, decision 3ek applied: P29 (#113, at `c5decbcd2f`), P31 (#117, at `0d12f3403e`) and P33 (#119, at
`31e51deb81`) gained a commit each with the changes of 9.7's table (items 19 and 23, item 16, items 43 and 44), P30
(`c7c57bbdb1`), P32 (`9ecbc11bb4`) and P34 (`8f2fd7ed36`) rebased; `b771bc4cd0` for the integration branch, on
`dse-to-cc5-split-fixes` and `dse-to-cc5-integration`; 9.7 gains items 55 and 56, raised by the commits of 3ek in P29
and P31; P35 to P38 planned (9.3).*
*Later on 2026-11-07, P34 gained its follow-up commit `7a8cae0db6` (the three texts the review of its restack found),
and P35 opened as #121 on it; `9c4245cb00` for the integration branch, the two squashed, on `dse-to-cc5-split-fixes` and
`dse-to-cc5-integration`; P35's deviations and the departures not among its PR body's deviations open to the owner (9.7,
items 57 to 62), its deviation 1 under item 55; P36 to P38 planned (9.3).*
*Later on 2026-11-07, P36 opened as #122 on P35; `9b85bf3f6d` for the integration branch, on `dse-to-cc5-split-fixes`
and `dse-to-cc5-integration`; its four deviations and the points its tests do not reach open to the owner (9.7, items
63 to 67); P36 waits on the local trial of 9.7's item 18, now running; P37 and P38 planned (9.3).*
*Later on 2026-11-07, the local trial of 9.7's item 18 done, run (decision 3bz) on a local three-node DSE 5.1.51 cluster
(9.5): the remedy for a view restricted to rows validated as P36 states it, the repair of the row a failed `UNRESTRICT
ROWS` on a view leaves chosen, and a `RESTRICT ROWS` on a view found to spread to every node at the next restart of the
node that ran it (9.7, item 18); the follow-ups of P33's and P36's texts proposed, open to the owner (9.7, item 64), no
code changed; P37 and P38 planned (9.3).*
*On 2026-11-08, P37 opened as #123 on P36; `4bdfda255d` for the integration branch, on `dse-to-cc5-split-fixes` and
`dse-to-cc5-integration`; items 22 and 39 applied in it (the rollback keeps the 5.1 marker and removes P30's record);
its seven deviations, the texts the tool shows in every run, a text of P35 left as it is, the points its tests do not
reach and the saved caches directory open to the owner (9.7, items 68 to 76); P38 planned (9.3).*

## 9. The DSE 5.1 series (P27 onward, decision 3ee)

This section plans the patches that add DSE 5.1.51 as a source of the in-place upgrade to HCD 2.0. Inputs: decisions 3eb
to 3ek of `plan/stages.md` (3ec: every sstable at big `me` before the first node, one hop, rolling; 3ed: a writer of big
`me` for the rollback, needed while DSE 5.1 nodes remain; 3ee: a later series, P27 onward, above P00 to P26, which do
not change; 3ef: DSE 5.1.51 only, and a single-node cluster rolls back keeping its data through the writer of `me`, as a
node of a larger cluster does, its rollback window not closed by the node running HCD 2.0; 3eg: the IBM header on a DSE
file copied into P34; 3eh: P10's LIVE encoding of a complex deletion, which the writer of `me` needs too; 3ei: the
owner's answers to 9.7, among them a writer of hints version 1, P38; 3ej: the IBM header on every file the series adds
other than a fixture, a copied DSE file included whatever its header; 3ek: the owner's answers to the rest of 9.7, items
16 to 44), the analysis in issue #109 of github.com/eolivelli/cassandra ("the analysis" below: its section 0 gives the
facts 0.1 to 0.6, section 1 the per-patch table, section 2 the work outside the patches, section 3 the proposed P27 to
P37, section 4 the follow-up questions F1 to F11), the answer A64 (`collect/answers/A64-dse-51.md`, cited as `Q64.n`),
the questionnaire Q65 (`collect/round2/Q65-me-writer-sources.md`) and its answer A65
(`collect/answers/A65-me-writer-sources.md`, cited as `Q65.n`), and a sizing study of the writer of `me` (2026-11-04:
the fork's source at `b035278ef9` read against the DSE 5.1.51 copy on the branch `dse-me-writer-sources`, and the test
sstables parsed; "the study" below, its results in 9.2.4 and P34). The questionnaire Q66
(`collect/round2/Q66-dse-51-followups.md`) asked F2 to F8, F10 and F11, and the contradictions C1 to C3 of A64; its
answer A66 (`collect/answers/A66-dse-51-followups.md`, cited as `Q66.n`; 2026-11-04, the ten questions answered from the
DSE 5.1.51 source, nothing from a running node) answers them all, and corrects A64 in Q64.9 (a citation), Q64.20 (row
7), Q64.35, Q64.37, Q64.45, Q64.54, Q64.56 (item 1.1) and Q64.57 (item 3); F9, which 3ee sent to Q65, is answered by A65
(Q65.3) and the study (9.2.4). P29's reading of DSE 5.1.51's `LogRecord` and `LogFile` (on `dse-me-writer-sources`)
corrects A64 in Q64.10 item 2: a record names the sstable by its path without the trailing component separator `-`
(P29's entry; the answer file is not edited). P27's capture (2026-11-06, on real DSE 5.1.51 nodes, run locally; P27's
entry) observes what A64 and A66 read in the source. It confirms the headers of `system.local` and `system.peers`
(Q66.1), the `RELEASE_VERSION` `3.11.3.5151` and `NET_VERSION` 11 (Q66.2, no longer MEDIUM), the `DSE_RLACA` bytes
(Q66.8 item 2), `start_rpc: true` as installed (Q66.7), Java 8 and no netty-tcnative (Q66.9), the three repair message
types that carry `CAL_BAC` (Q66.6), the DSE state at ordinal 9 with `workloads` the workload names concatenated and a
`health` key written on a change (Q64.49 item 1), and the full repair as the default of `nodetool repair` (Q64.6, the
5.1.3 row). It contradicts them where this section relied on them: `active` is gossiped as the JSON string `"true"`, not
the boolean of Q64.49 item 1 (9.2.3, P32), and `workloads` in `system.local` and `system.peers` is `frozen<set<text>>`,
where Q64.15 item 1 and Q66.1 item 4 give a non-frozen set (P30). It also settles assumptions of the plan's own: the
default repair is full, where P27's procedure assumed incremental by Apache 3.11's rule (P31), and the update time of a
remove record is in milliseconds on the Java 8 of the capture, where P29 assumed a second's resolution (9.7, item 19;
P29 writes milliseconds since 3ek). And it shows what A66 did not trace: what `RESTRICT ROWS` and `UNRESTRICT ROWS` do
on a view (P33, P36, the runbook; 9.7, item 18). The answer files are not edited. The code citations are on
`eolivelli/dse-to-cc5-integration`. Paths are as in section 2: relative to `src/java/org/apache/cassandra/` (production)
and `test/unit/org/apache/cassandra/` (tests); `dsecompat/` names the in-JVM tests under
`test/distributed/org/apache/cassandra/distributed/test/dsecompat/`, except `dsecompat/DseFixtures`, `DseFixturesTest`
and `DseCommitLogReplayTest`, which are unit tests under `test/unit/org/apache/cassandra/dsecompat/`.

**Waits on** marks every point of a patch that depends on an answer not yet given. Every owner's choice of 9.7 up to
item 44 is decided: items 1 to 15 by decision 3ei of `plan/stages.md` (2026-11-06: item 7, the writer of `me` online;
item 6, a writer of hints version 1, the new P38) and 3eg and 3ej (item 11), item 20 by the owner (2026-11-06), and
items 16 to 19 and 21 to 44, raised by P27's capture, P29 to P33 and the restack of P28 to P30 on P27, and 3ej's reading
of item 11, by decision 3ek (2026-11-07), each as the plan recommends; items 45 to 54, raised by P34 (2026-11-07), 55
and 56, raised by the commits of 3ek in P29 and P31 (2026-11-07), 57 to 62, raised by P35 (2026-11-07), and 63 to 67,
raised by P36 (2026-11-07), and 68 to 76, raised by P37 (2026-11-08), are open, so P34 to P37 wait on the owner's
sign-off of their deviations, and P29 and P31 on the owner's choice of items 55 and 56 (P35 too, for a check of DSE's
Java 8, item 55). Five of 3ek's decisions change opened patches, P29 (items 19 and 23), P31 (item 16) and P33 (items 43
and 44), listed in 9.7's table with their tests, all applied (2026-11-07), item 19 with its condition reopened as
item 55. The local trial of item 18, run on a local three-node DSE 5.1.51 cluster (9.5), is done (2026-11-07): it
validated the remedy for a view restricted to rows, stated by P36 as not validated yet, and chose the repair of the row
a failed `UNRESTRICT ROWS` on a view leaves, which P36 reports only; P33's and P36's texts follow once the owner takes
item 64. P38, and P37's warning about hints for HCD 2.0 targets, wait on the questionnaire Q67
(`collect/round2/Q67-dse51-hints.md`, answer `collect/answers/A67-dse51-hints.md`, cited as `Q67.n`); P27's capture is
done (9.5, cell 1). F2 to F11 no longer wait: F9 is answered by A65, the others by A66 (9.6). A66 read the source only:
where this section relies on one of its MEDIUM points or on what it leaves to a later lab task, the point is marked
MEDIUM where it is used and checked in a cell of the lab matrix (9.5), named in the gate of the patch it feeds, and the
points P27's capture settles are no longer marked; the points no cell can settle (negative searches over the source) are
marked as such, and so are those no cell needs, because the series keeps them from arising (each with the reason).
Nothing waits on Q65 since A65, nor on Q66 since A66 (9.6). A patch can be opened before its waits are answered only
when its PR body lists them as open.

### 9.1 Rules

Section 1 applies to every patch of the series, with these changes:

* **1.1 Self-contained.** As written. Each patch is checked with JDK 17 on top of its base (9.3). One known failure:
  `DseViewWireFormatTest.rowsOfTheDseFixtureGoBackToDseAsDseWroteThem` fails on the branches of the series (seen on
  P30's to P33's, P31's and P33's entries), since it imports sstables in `DSE_6`, which P15's guards refuse; the switch
  of the mode around that import is restored by whichever of P15 and P20 merges second (1.8's sibling rule, decision
  3dx), and the integration branch imports with the mode off. A gate of P31 to P38 counts it as known, not as a
  regression.
* **1.2 Default behaviour unchanged.** The 5.1 behaviour is off unless `internode_compatibility_mode: DSE_5_1` is set
  (9.2.1). Two modes stay as they are: `NONE`, and `DSE_6`, whose behaviour and tests P27 to P38 do not change (3ee);
  any change to a `DSE_6` test in this series is a review blocker, unless it only adds a `DSE_5_1` case beside it. Code
  that reads what DSE 5.1 left on disk runs in `NONE` too where the rows outlive the flag (P30, P31), as P07 and P19 do
  for DSE 6; P30 does it by recording DSE 5.1's five columns as dropped columns of `system.local` and `system.peers`,
  which changes the definitions of those tables in every mode (its entry; 9.7, item 21, signed off by 3ek). Each patch's
  entry (9.4) says what it changes outside `DSE_5_1`. One exception, in P28: a text that lists the values of
  `internode_compatibility_mode` (the error of an unknown value) lists `DSE_5_1` in every mode, and the existing
  assertion on it changes; keeping the old list would be wrong. A `DSE_6` test class whose javadoc describes the modes
  it covers may have that javadoc extended with the `DSE_5_1` case it gains (P28's `Dse6StartupChecksTest`). A start
  refusal in `NONE` on files that only DSE 5.1 or a node in `DSE_5_1` mode writes is allowed, as the plan approved by
  3ei has it (P29's 5.1 marker and record, P38's version-1 hints files), and each such refusal is listed under the
  entry's "Outside `DSE_5_1`"; a node that never ran DSE 5.1 or the mode is not affected. The refusal of a `DSE_6` start
  on P29's files that 9.7's item 16 recommends for P31 is such a refusal in `DSE_6`, an exception the owner grants (3ek;
  applied in P31, 9.7's table). P31 changes the `NONE` expectation of the DSE 6 test `DsePaxosRowsTest.decodingVersions`
  (the stored versions 10 and 11 decoded at `VERSION_40`, the mapping outside `DSE_6` that P31's entry plans), beyond an
  added `DSE_5_1` case: an exception to the blocker above that the owner grants (9.7, item 29, 3ek). The fix of 9.7's
  item 23 in P29 changes a log level in every mode, from ERROR to the intended WARN for a hints file without its
  statistics companion: an exception to this rule the owner grants too (3ek; applied in P29). P34 changes two things in
  every mode, declared in its PR body: the rebuilt bloom filter of a legacy big `m*` or trie `a*` sstable is saved in
  the old layout its version reads, and the refusal of a sharded memtable names `DSE_5_1`; an exception to this rule for
  the owner to grant (9.7, item 47).
* **1.3 Headers.** As written: IBM header on every new file. No DSE file is copied into a patch except into P34, and
  only from the branch `dse-me-writer-sources` (3ed: "it's fine to copy code from DSE in this case"). Every file the
  series adds to the tree other than a fixture carries the IBM header, as new code (3eg, 3ej): a copied DSE source file
  too, in place of its DataStax or ASF header, or where it has none. Fixture files carry none, as 1.3 says (P27's DSE
  5.1.51 artefacts included). A file already in the tree keeps its header when DSE code is merged into it (1.3; 3ej's
  reading of the owner's words, taken by 3ek). The six ASF files of 1.3 belong to P00 to P26 and are not touched
  (3ee). The branch `dse-me-writer-sources` keeps DSE's headers.
* **1.4 Cleanups.** C1, C2 and C6 apply to new code from the start: no plan, collection, question or lab ids (no
  `Q64`, `F2`, `A65`) in comments, test names or runtime texts. C7 too: no `cc5` in a user-visible name. C8 too: a
  javadoc names a class of a later patch of the series with `{@code}`, and the patch that adds the class turns it into a
  link.
* **1.6 System properties.** Each new property is added to 1.6's table by the patch that adds it.
* **1.7 Exclusions.** As written. No TDE, docker or scale work in the series (out of scope for the first version).
* **1.8 Texts accurate per patch.** As written. A patch that opens a `DSE_6`-only gate to `DSE_5_1` extends that gate's
  texts (javadoc, yaml comment, log lines) in the same patch.
* **New names.** No new public name makes "DSE" mean DSE 6 (3ee): a class, method or constant for both sources says
  `Dse`, one for DSE 6 only says `Dse6`, one for DSE 5.1 only says `Dse51`. Tables such as `DSE_OPERATION_TYPES` stay
  data, with a 5.1 table beside the DSE 6 one. Existing classes keep their names (3ee: P00 to P26 unchanged), so a
  `Dse6` class that gains a `DSE_5_1` case keeps its name.
* **Titles and branches.** PR title `HCD-608: [Pnn] DSE 5.1 compatibility: <topic>`, commit subjects
  `HCD-608: DSE 5.1 compatibility: <topic>` (section 4); branches `dse51/pNN-<topic>` on github.com/eolivelli/cassandra;
  the label `dse6-split`, as P00 to P26 (decision 3ei; 9.7, item 12: no `dse51-split` label, so the owner's skill
  `.bob/skills/dse6-pr-sync`, which selects pull requests by `dse6-split`, needs no change), and on origin the label
  `dse-to-hcd2`, as for P00 to P26. The code is written on the patch branches and each opened patch is ported to
  `dse-to-cc5-integration` (section 6), as P26 was.
* **Sections 5 and 8.** The completeness check of section 5 runs over P00 to P38 once the series is opened: the merge of
  the tops must equal the integration branch, which here receives each patch after it is written. Section 8's status
  table gains a row per patch when it is opened (P27 to P34 so far); until then 9.3's summary is the status (planned).

### 9.2 Choices this plan makes

#### 9.2.1 The source selector: `internode_compatibility_mode: DSE_5_1`

The analysis proposes a new value of `internode_compatibility_mode`, `DSE_5`. This plan takes a new value, named
`DSE_5_1`. Reasons:

1. **One setting per node, cluster-wide by construction.** By 3ec no cluster holds DSE 5.1 and DSE 6 nodes at once
   (fact 0.3), so the source is a property of the cluster and can be one value of the node's setting. Peer-by-peer
   detection of the two families is not needed, and a cluster-wide value keeps a node from choosing the `DataLimits`
   ordinals of the wrong family (fact 0.2), which a peer-by-peer rule could not tell apart: both families speak
   messaging version 11.
2. **The DSE 6 path stays untouched.** `InternodeCompatibilityMode` has `NONE` and `DSE_6`
   (`config/InternodeCompatibilityMode.java`). A third value keeps every `isDse6()` branch as it is; a 5.1 regression
   shows up in a `DSE_5_1` test, never in a `DSE_6` one (analysis section 3, reason 3).
3. **Rejected: a separate source property next to `DSE_6`** (for example `DSE_6` plus `dse_source_release: 5.1`). It
   would make `DSE_6` mean two dialects, and every one of the 35 `isDse6CompatibilityMode()` call sites (19 files) and
   the 5 `isDse6SSTableOutput()` call sites (3 files) would need a second look under a name that no longer says what it
   means.
4. **Rejected: detection from the data directory or from gossip.** The node must choose its dialect and its on-disk
   output before it reads gossip, and the setting is what the runbook and the preflight tool check.
5. **The name.** `DSE_5_1`, not `DSE_5`: only DSE 5.1.51 is supported (3ef). DSE 5.0 is a 3.0-based release with its
   own schema-version and `cdc` rules (Q64.50 item 2, `anyEndpointOn30`), which `DSE_5` would seem to include. (`DSE_6`
   covers two minor releases, 6.8 and 6.9, of one dialect; the 5.x line is not one dialect.)

`DatabaseDescriptor` gains `isDseCompatibilityMode()` (any DSE source) and `isDse51CompatibilityMode()`, and `DseCompat`
gains `isDse6()` and `isDse51()`. Every existing gate stays DSE 6 only until a patch of the series opens it to
`DSE_5_1`, with tests, in the patch that owns its feature. The gates and where each opens:

| Gate | Call sites (files) | Opened to `DSE_5_1` in | Stays DSE 6 only |
|---|---|---|---|
| `isDse6CompatibilityMode()`, configuration | `DatabaseDescriptor` (`checkPaxosVariantAllowed`), `StorageProxy` (`setPaxosVariant`), `AuthConfig` (`checkDse6CompatibilityMode`) | P28 (the Paxos variant at start, in `applyInternodeCompatibilityMode` with `isDsePaxosVariant`, and at run time, in `checkPaxosVariantAllowed` and `setPaxosVariant`, gated on `isDseCompatibilityMode()`; the authenticators that need tables 5.1 lacks, Q64.55: a sibling `checkDse51CompatibilityMode`, gated on `isDse51CompatibilityMode()`) | `AuthConfig.checkDse6CompatibilityMode` (unchanged; its DSE 5.1 counterpart is the sibling) |
| `isDse6CompatibilityMode()`, startup and disk | `StartupChecks` (artefacts, marker `postAction`, record, EC2), `CommitLog` (move-aside) | P29 (P28 already makes the refusal of `checkDsePeersWithoutFlag` name the mode the node runs in, its `NONE` text unchanged; opened in P29: `checkDse6Artefacts` with the rules of the mode, its post action writing the 5.1 marker, the 5.1 marker and record counted by `checkDsePeersWithoutFlag` in `NONE` only (P31, 3ek, 9.7's item 16: also in `DSE_6`, by `Files.exists`), `checkDse6Ec2NamingScheme`, the move-aside of version-6 segments) | `Dse6SaiVersionPin` and the MBean's `getDseSaiVersionPin` (5.1 skips the pin), `DseHintsConverter` (5.1 hints need no conversion), `CC4NodesFileReader`, `CC4UpgradeNodesPersistence` (no nodes files in 5.1) |
| `isDse6CompatibilityMode()`, gossip | `StartupChecks` (`checkDse6GossipedDseVersion`) | P32 (through `isDseCompatibilityMode()`, the name kept: in `DSE_5_1` only `5.1.51`, `none` refused) | – |
| `isDse6CompatibilityMode()`, auth, indexes, views, non-core | `CassandraAuthorizer` (3; 2 after P31), `SecondaryIndexManager` (2), `IndexMetadata` (2), `NoopIndex` (2), `CreateIndexStatement`, `Dse6NonCoreTraces`, the MBean's `getDseNonCoreTraces` (`MessagingServiceMBeanImpl`) | P33 (P31 opens `CassandraAuthorizer.maintainsResourceIndex`, through `isDseCompatibilityMode()`: the reverse index maintained only when DSE's `system_auth` has it, which a fresh DSE 5.1.51 install does not; GRANT would otherwise write to a table DSE 5.1.51 lacks; P33 opens the rest through `isDseCompatibilityMode()`: the new `CassandraAuthorizer.writesDsePermissionsOnly`, the permission subset written on data resources, the index classes of `SecondaryIndexManager`, `IndexMetadata`, `NoopIndex` and `CreateIndexStatement`, with no SAI index created in `DSE_5_1`, `Dse6NonCoreTraces` through its DSE 5.1 methods, and `getDseNonCoreTraces`) | `DseViewHiddenColumnCatalog` (5.1 views have no hidden column, Q64.24); kept by P33 (9.7, item 40): `CassandraAuthorizer.writesDseModify` (DSE 5.1 writes `MODIFY` as one name, not DSE 6's `UPDATE` and `TRUNCATE`) |
| `isDse6CompatibilityMode()`, batchlog text | `BatchlogManager` (the repair advice of a kept batch, which names the repair refusal of the guards) | P31 | – |
| `isDse6SSTableOutput()` | `LogFile` (3), `LogRecord`, `MetadataCollector` | P29, through a new `isDseSSTableOutput()`, with `isDse51SSTableOutput()` where the two sources differ (the operation types, `dseOperationType`; the record path; the remove-record time; the lookup of a record's files by its URI; the source the DEBUG line of a remove record names); `DseTransactionLogs.isDse6RemoveRecord`, which serves both, renamed `isDseRemoveRecord` | – |
| `DseCompat.enabled()` (31 files; its own body, `DseCompat.enabled`, is P31's change), the codec, the connections, the guards and the schema | `Mutation`, `CounterMutation`, `MutationVerbHandler`, `InetAddressAndPort`, `Message`, `MessagingService`, `EndpointMessagingVersions`, `OutboundConnection`, `HandshakeProtocol`, `InboundConnectionInitiator`, `OutboundConnectionInitiator`, `DseReadGuard`, `RangeCommandIterator`, `PartitionDenylist`, `TraceKeyspace`, `DseUpgradeGuards` (the guards and the schema freeze), `PrepareMessage`, `BlockingPartitionRepair`, `DefaultSchemaUpdateHandler` (no schema exchange), `StorageService.setUpSystemKeyspace` (the definitions of the replicated system keyspaces kept); the identification of peers, which the guards read: `DsePeers`, `DsePeersRecord`, `StorageService` (the `NET_VERSION` handling: the unparsable value and the peer's identity; the record at restart), the MBean's `getDsePeers` (`MessagingServiceMBeanImpl`) | P31 | – |
| `DseCompat.enabled()`, gossip and TLS | `DseGossipStates`, `EndpointState` (an ordinal beyond the enum), `Gossiper` (the echo retries, 4 sites), `VersionedValue` (`networkVersion`), `StorageService` (`addDseState`), `DseTlsPorts`, `OutboundConnectionSettings`; added by P31 (pinned to `DSE_6` there): `GossipDigestAck` and `GossipDigestAck2` (`received`), `DsePeers` (`presume`, `refutePresumption`), `MessagingService` (`seedDseDialectPeers`); added by P32: `OutboundConnectionInitiator` (a DSE 5.1 node at 10 and DSE 6's answers refused), `OutboundConnection` (the text of an incompatible peer), `InboundSockets` (the extra TLS socket and its INFO line), `EndpointMessagingVersions` (the javadoc of `assume`), `NettyStreamingConnectionFactory` (a comment: it takes `DseTlsPorts.sslFallback`) | P32 (`DseGossipStates.sendsAllOwnStates`, with the DSE 5.1 form of the DSE state in the new `Dse51GossipStates`, `publishedDseState` keeping DSE 6's; `EndpointState`, the unknown ordinal dropped and no state above 24 sent; the echo retries; `addDseState`; `DseTlsPorts`; `OutboundConnectionSettings`; `seedDseDialectPeers`, with `DseDialectVersions.seedDse51`; and the sites it added) | `Gossiper` (`DseGossipStates.deriveAddressesAndPorts`: DSE 6 gossips its addresses and ports as separate states, 5.1 gossips the 3.11 ones, Q64.52); kept by P32 (9.7, item 31): `VersionedValue.networkVersion` (this software's messaging version, a javadoc only), `GossipDigestAck.received` and `GossipDigestAck2.received` (5.1 shares the ordinals 0 to 14: nothing to translate), `DsePeers.presume` and `refutePresumption` (5.1 reads this software's states: nothing withheld) |
| `DseCompat.enabled()`, views and access controls | `DseViewWireFormat`, `Dse6AccessControlCheck`; added by P31: `DseUpgradeGuards.schedulePeriodicTasks` (the access-control recheck, skipped in `DSE_5_1` with `!isDse51()`, since `isDse6()` would break the unchanged DSE 6 test, which runs with `NONE`) | P33 (`Dse6AccessControlCheck`, both startup passes and the periodic check; `schedulePeriodicTasks`, the skip removed) | kept by P33 (9.7, item 40): `DseViewWireFormat` (a javadoc: DSE 5.1's views have no hidden column, so their data is exchanged as it is) |
| tool and client paths of `applyInternodeCompatibilityMode` (`isClientOrToolInitialized`: offline tools inherit the on-disk half; a client, which does not read `cassandra.yaml`, gets the `big` format selected) | `DatabaseDescriptor` | P28 (the checks; for a client, `big` selected with an INFO line), P29 (the transaction logs and the 114-bucket histogram of the mode), P34 (the writer: `me` for the node, the offline tools run with its configuration and the clients in the mode; the storage mode `DSE_5_1` refused without the internode mode, for a tool too, from the configuration it reads; the checksum type and the early format refused) | – |

`DseCompat.enabled()` becomes true for `DSE_5_1` in P31, with the 5.1 `DataLimits` ordinals, so that no patch of the
series lets a node in `DSE_5_1` mode speak the pre-4.0 dialect with DSE 6's GROUP BY ordinals. Until P31,
`MessagingService.minimum_version` stays 40 in `DSE_5_1` mode and a 5.1 peer cannot connect. P31 also opens the guards,
the schema freeze, the refusal of schema exchange and the kept definitions of the replicated system keyspaces, so that
from the first patch in which a 5.1 peer can connect, a `DSE_5_1` node neither merges a schema push from it nor rewrites
those definitions, and the guards see the 5.1 peers (P31 identifies them by 9.2.2's rule from gossip and the handshake).
In the same patch every site of the rows "gossip and TLS" and "views and access controls" is pinned to DSE 6
(`DseCompat.isDse6()`), so that between P31 and P33 a `DSE_5_1` node takes, for gossip and TLS, the Apache 4.0 path
toward 3.x peers (which the analysis, rows P11 and P12, finds to work), and for views and access controls no DSE 6 rule;
P32 and P33 open them. A site found in review that the table misses is added to it in that review. *Update (2026-11-07,
P31 opened): `DseCompat.enabled()` is true in `DSE_5_1`, and the row "the codec, the connections, the guards and the
schema" is open; the sites P31 pinned, skipped or opened beyond the table are in it now: `GossipDigestAck` and
`GossipDigestAck2`, `DsePeers.presume` and `refutePresumption` and `MessagingService.seedDseDialectPeers` pinned to
`DSE_6` (row "gossip and TLS"), the access-control recheck of `DseUpgradeGuards` skipped in `DSE_5_1` (row "views and
access controls"), and `CassandraAuthorizer.maintainsResourceIndex` opened (row "auth, indexes, views, non-core"); their
sign-off is the owner's (9.7, item 26). The DSE-flagged handshake in `DSE_5_1` is not refused by P31; P32 takes it.*
*Update (2026-11-07, P32 opened): the rows of `isDse6CompatibilityMode()` for gossip and of `DseCompat.enabled()` for
gossip and TLS are open, but for the sites P32 keeps on `DSE_6`, which the row "gossip and TLS" now lists beside
`deriveAddressesAndPorts`: `VersionedValue.networkVersion` (unchanged, a javadoc only), `GossipDigestAck.received` and
`GossipDigestAck2.received`, `DsePeers.presume` and `refutePresumption`; `MessagingService.seedDseDialectPeers` is
opened. The sites P32 touched beyond the table are in that row too: `OutboundConnectionInitiator`, `OutboundConnection`,
`InboundSockets`, `EndpointMessagingVersions` and `NettyStreamingConnectionFactory`; `GossipDigestAckVerbHandler` and
`Gossiper.examineGossiper`, whose comments only change, point at `sendsAllOwnStates` and stay under the row's
`DseGossipStates`. The sign-off of the kept and added sites is the owner's (9.7, item 31; streaming's refusal of the
plain-text fallback, item 37). The DSE-flagged first message that P31 left to P32 is refused in `DSE_5_1`, and with it a
pre-4.0 first message requesting 12 and, outbound, an answer with a DSE 6 version (9.7, item 32).*
*Update (2026-11-07, P33 opened): the rows of `isDse6CompatibilityMode()` for auth, indexes, views and non-core, and of
`DseCompat.enabled()` for views and access controls, are open, but for `CassandraAuthorizer.writesDseModify` and
`DseViewWireFormat`, which stay on `DSE_6` (9.7, item 40); the access-control recheck of `DseUpgradeGuards` is scheduled
in `DSE_5_1`, P31's skip removed (item 26). The sites P33 added beyond the table, each in `DSE_5_1` only:
`SchemaKeyspace` (the refusal of the row a failed `UNRESTRICT ROWS` on a view leaves), `CassandraDaemon` (the checks
before the schema load and once gossip has settled), `RowFilter` (DSE 5.1's RLAC expression),
`DseUpgradeGuards.logStatus` (the periodic check of the gossiped workloads) and `CompatStatus` (the access controls and
the traces in the mode); with javadocs only, `InternodeCompatibilityMode`, `Dse51GossipStates` and
`MessagingServiceMBean`. Their sign-off is the owner's (9.7, items 38 to 40, `logStatus` with item 39; `RowFilter` is
the entry's own, and `CompatStatus` reports what the entry plans, the MBean's `getDseNonCoreTraces`).*
*Update (2026-11-07, decision 3ek): the owner signed off the kept, skipped and added sites of the three updates
above, as recommended (9.7, items 26, 31, 32 and 37 to 40).*
*Update (2026-11-07, P34 opened): the row of the tool and client paths is open for the writer: the node, the offline
tools run with its configuration and the clients in the mode write `me`, and the storage mode `DSE_5_1` is refused
without the internode mode, for a tool too, from the configuration it reads. The sites P34 added beyond the table, each
in `DSE_5_1` only: `StorageService.refuseSSTableRewriteWhileUpgrading` (the guards let `upgradesstables` and
`recompress_sstables` run in the mode, with a javadoc of `DseUpgradeGuards`; 9.7, item 45),
`CassandraIndex.getMetadataReloadTask` (the index table's compression; item 46), `CassandraDaemon` and the in-JVM
`Instance` (the start checks of the column types and of the sstables on disk; items 49 and 51), `AlterSchemaStatement`
and `DefaultSchemaUpdateHandler` (the column types and `min_compress_ratio` at DDL and in received changes; items 50 and
51), `RepairMessageVerbHandler` (the participant's refusal of an incremental repair; item 52) and
`CassandraEntireSSTableStreamReader` (the refusal of an entire-sstable stream of another version; item 52); the writer's
own sites, which the row of the tool and client paths covers: on `isDse51SSTableOutput()`, `BigFormat`
(`current_version`), `CellData`, `TombstoneHistogram.getSerializer` and `SerializationHeader`, on `hasPre40Encoding()`,
`DataComponent`, `CompressedSequentialWriter` and `SSTableWriter`, and the text of `AuthConfig` on the mode; and, in
every mode, `BloomFilterSerializer` and `MemtableParams` (item 47). Their sign-off is the owner's.*

#### 9.2.2 One rule for a DSE 5.1 peer

Shared by the extensions of P05 (the record of DSE peers), P11 (the seeding from saved peers), P12 (the states sent)
and P18 (the TLS ports), and added in P28 as pure functions of `DseCompat` (`isDse51ReleaseVersion(CassandraVersion)`,
`isDse51DseVersion`, `isDse51Peer(...)`, `dse51Patch`), next to `isDse6ReleaseVersion`; in `isDse51Peer` a known
messaging version decides alone, and the release or the `dse_version` only while it is unknown:

* **In `DSE_5_1` mode a peer is a DSE 5.1 node** when it gossips a `NET_VERSION` of 10 or 11, or answers or opens a
  handshake at 10 or 11. 3ec guarantees that a pre-4.0 peer of such a cluster is a 5.1 node; the preflight tool checks
  that no other release is in the cluster (P35, P36).
* **A release `3.11.3.<build>`** (`system.peers.release_version` or the gossiped `RELEASE_VERSION`), or a `dse_version`
  `5.1.<patch>` (the `dse_version` column, or the `DSE_GOSSIP_STATE` map), identifies a 5.1 node before any gossip or
  handshake: it is what P11's seeding and P18's dialling read. A 5.1.51 node gossips `3.11.3.5151`: A66 reads it in the
  Gradle files (Q66.2, MEDIUM, no build run), the version `3.11.3` of the `dse-db` project followed by a dot and the DSE
  version without its dots, taken when the project is configured, with no suffix even in a build that is not a release;
  the string is written nowhere in the 5.1.51 tree. So the rule matches a release of major 3 with four numeric parts,
  `3.11.3.` and digits, as Q66.2 recommends, and P27's capture confirms the string: every node whose gossip it took
  gossips `3.11.3.5151` and `NET_VERSION` 11, and `nodetool version` prints `3.11.3.5151` (9.5, cell 1; no longer
  MEDIUM). On the 5.1 side three readers of a peer's release are known: `Gossiper.anyEndpointOn30` (`is30`, how 5.1
  tells a DSE 5.0 peer), which an HCD 2.0 release of major 5 does not match; the serial echo (`SERIAL_ECHO_VERSION_51`,
  `3.11.3.5118`, and the `4.0.0.678` floor, Q64.51 item 1.2), so, by the plan's reading, an HCD 2.0 release of major 5,
  above the floor, gets one echo in flight at a time (cell 4); and `AnticompactionTask`, which sends a reply-expecting
  `ANTICOMPACTION_REQUEST` only to a peer above 2.1.5 (Q66.6 item 1), as HCD 2.0 is. A66's search for other readers
  covers the 6.8.65 and 6.9.26 trees, not 5.1.51, so the list may be incomplete (the lab sees what 5.1 logs about HCD's
  release, cell 4); DSE 6's readers of the string (`ProductVersion`, NodeSync proxying refused below major 4) never meet
  a 5.1 node, by 3ec. A node started with `-Denable-old-dse-state=true` gossips a bare workload name and no
  `dse_version` (Q64.49 item 1.4): the rule then rests on `NET_VERSION` and the release, and the preflight tool blocks
  the property (P35).
* **Not 5.1.51.** A peer identified as 5.1 with another `<build>` or `dse_version` is logged at WARN once per peer (P31,
  which identifies the peers, reading P28's `dse51Patch`) and not refused (a refusal in the middle of a rolling upgrade
  would partition the cluster); the preflight tool blocks it before the first node (P35, P36). (9.7, item 3.)
* The DSE 6 rule (`NET_VERSION` of 256 or more, a DSE-flagged first message, a `4.0.0.<build>` release; `DsePeers`,
  `DseDialectVersions.seed`) is not used in `DSE_5_1` mode, and the 5.1 rule is not used in `DSE_6` mode.

#### 9.2.3 The `dse_version` an HCD node gossips to DSE 5.1 nodes

In `DSE_5_1` mode the node gossips `5.1.51` in its `DSE_GOSSIP_STATE`, with `workloads` `Cassandra`, `workload`
`Cassandra`, `graph` false, `server_id` null and `active` the JSON string `"true"`: the keys and types DSE 5.1.51
writes, but for `health`, left out (below), and `server_id`, sent as null where a 5.1.51 node sends a string. P27's
capture corrects Q64.49 item 1, which gave `active` as a JSON boolean: a 5.1.51 node gossips the string `"true"`. It
confirms the rest of that item: `graph` the JSON boolean, `workloads` the names of the node's workloads concatenated
into one string (`"Cassandra"`, `"SearchGraphCassandra"` on a node started with Search and Graph), a `health` key, a
number, written on a change (the nodes of the three-node cluster gossip one, the Search and Graph node, just started,
none), and the state at ordinal 9, as DSE 6's is, the ordinal of this software's `X_11_PADDING`, the name the nodetool
of DSE 5.1.51 prints it under. The node leaves out DSE 6's `cluster_name` and `partitioner_name`, which 5.1.51 never
reads (Q64.49 item 2.3), so leaving them out has no effect but keeps the state the form 5.1.51 knows. The property
`cassandra.internode_compatibility_mode.dse_version` (1.6) keeps its DSE 6 meaning; in `DSE_5_1` mode its only accepted
value is `5.1.51`, which is also its default there, and `none` is refused at start. A66's facts support the choice
(Q66.3). A `dse_version` that does not parse throws `Invalid version value` in 5.1's `updateState` on every gossip round
that carries the state, logged at error (the route to the log MEDIUM; no cell, see below), and skips the remaining
subscribers and states of that gossip message and its remaining endpoints; the start check of P32 makes such a value
impossible. A peer with no DSE state is counted as DSE 4.8.0 by a 5.1.51 node (Q64.49 item 2.2, Q66.3 item 2), unless a
saved `system.peers` row of that peer holds a `dse_version`, which then counts for as long as the row exists. In a
rolling upgrade every HCD node ran 5.1.51 before, so the 5.1 nodes hold such a row for it, and `none` would change
little there; by the plan's reading it matters for a 5.1 node with no saved row for an HCD node (one bootstrapped or
replaced during the mixed phase, or after a `removenode`): since the cluster minimum that its version gates read
(`DseRoleManager`, `DigestTokensManager`, RLAC V2 from 5.1.21; Q64.49 item 2.5, Q64.57.5) starts at 0.0.0 at each start
and only rises, that node would keep its minimum at 4.8.0 at most, its gates closed and its RLAC expression at V1 while
the other 5.1 nodes write V2 (Q66.8 item 4). The JSON form of `active` does not matter to a 5.1.51 reader (the string
`"true"` and the boolean both read as true, Q66.3), so the node sends the string, the form 5.1.51 sends (before the
capture, the plan kept the boolean; the change stays within 9.7's item 4, whose recommendation rested on the two forms
reading the same). `health` is left out: a 5.1.51 node reads a missing one as 0 (Q64.49 item 2.4, Q66.3 item 5), and the
workload checks and the search routing read it (Q64.49 item 2.5); a health of 0 for an HCD node matters to the search
routing only among Search nodes, which no node of the cluster runs once the preflight tool blocks non-core workloads
(P35); what the workload checks do with it is not traced (MEDIUM; lab cell 4). The state above logs nothing at info or
above on a 5.1.51 node, and a null `server_id` is fine (the rack check that reads it runs only when it is present).
Gossiping the version the 5.1 nodes run keeps every gate as in an all-5.1 cluster; 6.8.x would not change the minimum
either, but was never run against 5.1. P32 implements it; the lab checks the 5.1 logs and `system.peers` with HCD nodes
(9.5, cell 4). (9.7, item 4.)

#### 9.2.4 The writer of big `me`: online, with a storage compatibility mode

**Decided: write `me` online** (decision 3ei, 2026-11-06; 9.7, item 7), for every sstable the node writes while it runs
in `DSE_5_1` mode (flush, compaction, scrub, streaming in, offline tools run with the node's configuration), selected by
a new `storage_compatibility_mode: DSE_5_1`. The two settings go together both ways:
`internode_compatibility_mode: DSE_5_1` requires `storage_compatibility_mode: DSE_5_1` (as `DSE_6` requires `HCD_1`,
`config/DatabaseDescriptor.java`), and `storage_compatibility_mode: DSE_5_1` is refused without
`internode_compatibility_mode: DSE_5_1`, so that the writer runs exactly while the node is in `DSE_5_1` mode (9.2.5).
The check reads the requested internode mode, as `sstableOutputMode` (`isDseSSTableOutput()`) does, since an offline
tool runs with the internode mode forced to `NONE`. 3ed left online or offline open until A65; the study, on A65's
facts, supported online (below), and the owner took it (3ei).

* Why online. An offline conversion at rollback rewrites every sstable the node wrote on HCD 2.0 while the node is
  down, and that competes with the 3-hour hint window of the rollback (the runbook's time limit); its time grows with
  the data written during the upgrade, so it is longest on the large clusters 3ec was decided for. Online, the rollback
  needs only the checks of P37 and the steps of the runbook, and its time does not depend on the data.
* Cost of online. `me` has no pending-repair or transient fields and no metadata checksum (`BigFormat.BigVersion`:
  `hasPendingRepair`, `hasIsTransient`, `hasMetadataChecksum` are `n` and later), so P34 refuses incremental repair,
  anticompaction and transient replication whenever the storage mode is `DSE_5_1` (P15's guards refuse repair only
  while a pre-4.0 peer is recorded, and the writer runs longer than that, 9.2.5). The older bloom filter serialization
  is written (`hasOldBfFormat`). Compaction keeps writing `me` until the flag is dropped.
* Why a storage compatibility mode. `BigFormat.BigVersion.current_version` is chosen once from the storage compatibility
  mode (`isBefore(5) ? "nb" : "oa"`, `io/sstable/format/big/BigFormat.java`), and it is the version every writer takes
  (`getLatestVersion()`; this plan cited an `isCompatibleForWriting`, which the fork does not have: the first-letter
  equality is `isCompatibleForStreaming`'s). `current_version` is a static final, set when the class is loaded, so P34
  makes sure the storage mode is applied before `BigFormat` loads (the caveat of the class initialisation order that the
  DSE 6 trie property's check, `verifyDse6SSTableFormat`, has). P34 makes a mode of major 3 give `me` there. The read
  side changes with it: `isCompatible` accepts a version whose first letter is not above the current version's, so with
  `me` current every `n*` and `o*` sstable would become unreadable (an import, a stream from a node of another cluster,
  an `nb` written before the mode); P34 keeps reading up to `oa` while writing `me` (`isCompatible` gains a rule: up to
  `o` when the current version is `me`), and refuses, in `DSE_5_1` mode, an `n*` or `o*` sstable offered by
  `nodetool import` or `sstableloader` and an entire-sstable stream of one, so that no such file reaches the data
  directories, where P29's startup check (once P34 tightens its limit from `oa` to `me`) and P37's rollback check would
  refuse it. Every rule of `main-5.0` keyed on a storage mode before 5.0 then applies as it does for `HCD_1`:
  `isBefore(5)` in `CellData` (the expiration cap), `TableParams`, `PartitionerDefinedOrder`, `CassandraIndex`,
  `CreateRoleStatement`, `DropRoleStatement`, `StorageService`; `isBefore(CASSANDRA_5_0.major)` in `AuthKeyspace`,
  `SystemKeyspace` (the compaction history), `SystemKeyspaceMigrator41`, `MigrationCoordinator`, `SchemaKeyspace`;
  `major >= 5` in `CassandraRoleManager` and `AlterRoleStatement`; `validateSstableFormat` (`bti` refused) gets a
  `DSE_5_1` case, and the message of `MemtableParams`, which names `HCD_1` and `CASSANDRA_4`, names `DSE_5_1` too (1.8).
  P34 adds a `DSE_5_1` case to `storageMessagingVersion()` (whose `default` would otherwise give `current_version`),
  `VERSION_40` as for `HCD_1`: the commit log, the batchlog and the Paxos rows the node writes are not read by DSE 5.1
  after a rollback (9.2.6). The hints are: P38 gives them a version of their own, hints version 1 with the mutations at
  11, which 5.1.51 reads, and takes their write version off `storageMessagingVersion()` (9.2.6, P38). Rejected name:
  `CASSANDRA_3`, which would promise an Apache 3.x downgrade nobody validates.
* The row layout. Every big version below `oa` already corresponds to messaging `VERSION_30`
  (`correspondingMessagingVersion` in `BigFormat.BigVersion`), `nb` included, so the rows and the partition index HCD
  writes for `nb` are close to `me`'s; what differs is in the next bullet (A65 Q65.3 and the study).
* What the study found. DSE 5.1.51's `me` is Apache's `me` on disk but for the length of the cell-count histogram. The
  fork already has version-gated write code for every `me` component. Ready as it is: `Statistics.db` (the field set and
  its order match; 8 DSE and 11 Apache `me` `Statistics.db` files of the test data parsed), the partition index
  (`RowIndexEntry`, `IndexInfo`), `Summary.db`, `CRC.db` and `TOC.txt` (its order differs, which no reader minds). Gaps,
  with their production lines: `Filter.db`, where `BloomFilterSerializer.serialize` asserts `!oldFormat` though
  `FilterComponent.save` passes `hasOldBfFormat`, and `OffHeapBitSet.serializeOldBfFormat` (test-only today) writes
  DSE's layout (~10); `CompressionInfo.db`, where `CompressionMetadata.Writer.writeHeader` always writes
  `maxCompressedLength`, which `me` does not have, and an uncompressed chunk must be impossible in `me` (the default
  `min_compress_ratio` 0.0 already gives that; a table's own ratio is refused) (~25); the cell-count histogram of
  `Statistics.db`, 118 buckets in the fork and 114 in DSE 5.1, so the DSE 6 bucket switch of `MetadataCollector` applies
  in `DSE_5_1` too (~5; done in P29, for every sstable a node or a tool in the mode writes); `Data.db`, P10's LIVE
  encoding of a complex deletion (decision 3eh) with its sstable exclusion lifted for `me` (~20–40); the type names of
  the serialization header, where the vector type and any type 5.1.51 cannot parse are refused, frozen tuples are
  written as `FrozenType(TupleType(...))` where Apache's `me` has a bare `TupleType(...)`, and DSE's geo and date-range
  class names need a lab check (~40); the digest, `Digest.crc32`, written when `cassandra.sstable.checksums.type` is
  CRC32 (the default), any other checksum type refused (the study gives no separate estimate: the checksum writer
  exists). The rest of P34's ~500–800 lines is the storage mode, `BigFormat`'s version and read rule, the refusals of a
  table's `min_compress_ratio` and of the checksum type (next bullet), the repair and transient refusals, and the texts
  (1.8). Found for the lab, not for code (9.5, cell 11): the legacy minimum and maximum clustering values of
  `Statistics.db` (written by the existing code, no change found; wrong values would make 5.1 skip rows), the column
  names in a compact table's header, and the type names on a real 5.1.51. **F9 is answered** (A65 Q65.3, the study): the
  digest of `me` is `Digest.crc32`, not `adler32`.
* What else the study found for P34. UUID sstable identifiers: P28 forces them off as `DSE_6` does
  (`applyDse51SSTableOutput` beside `applyDse6SSTableOutput`, the WARN "forces uuid_sstable_identifiers_enabled off";
  9.2.6). Refused in `DSE_5_1`: P28 already refuses, in `applyDse51SSTableOutput`, BTI, a compression selector other
  than the default, and `flush_compression` adaptive or none, and, at start (`schema/Dse51Compressors.java`), a table
  compressed with any compressor but LZ4, Snappy and Deflate (so Zstd, Noop and Adaptive) or encrypted (P31 adds the
  refusal at DDL, schema-apply and JMX time); P34 adds the refusal of a table's `min_compress_ratio` and of a
  `cassandra.sstable.checksums.type` other than CRC32. Incremental repair: a pending anticompaction already fails on
  sstables before `n`; transient replication and the pending-repair id need an explicit refusal. Zero-copy streaming is
  already off for the old bloom-filter format.
* Rejected for now: an offline tool. DSE 6.8 and 6.9 have one, `sstabledowngrade` (A65 Q65.1: an offline `Regrader`
  through compaction that keeps tombstones, takes no snapshot, checks no column type and writes SAI files too). The
  study finds about as much code either way (offline ~600 production lines, online ~500–800); an offline tool would
  follow the fork's `StandaloneUpgrader` and `Upgrader`, not DSE 6.8's `StandaloneRegrader` (which carries the DataStax
  header). It recommends online, as this plan does: the rollback's time does not depend on the data volume, and the
  writer is exercised during the whole mixed phase. The owner chose online (3ei; 9.7, item 7).

*Update (2026-11-07, P34 opened): the writer is written as this section plans, with these departures (P34's entry, its
deviations; 9.7, items 45 to 54): `Statistics.db` needed two changes the study did not find, the tombstone histogram's
maximum bin size 100 and the compression ratio without the chunk checksums, both found by the byte comparison with P27's
sstables (item 48); the refusal of a table's `min_compress_ratio` is in `Dse51Compressors`, beside the compressors, not
in `DatabaseDescriptor` (item 50); the refusal at `nodetool import` and refresh is that of the guards of the mode, which
refuse every import and refresh, and a partial stream (`sstableloader` included) is written at `me` on arrival (no test
writes through it), while an entire one of another version than the big 3.x ones is refused, `stream_entire_sstables:
false` on the sender (item 52); incremental repair is refused by a participant in storage `DSE_5_1`, and a `me` writer
refuses a pending repair id; the online rewrites include `upgradesstables` and `recompress_sstables`, which the guards
now let run in the mode (item 45); and a start in the mode checks the sstables on disk, not only the schema, for a
compressor DSE 5.1 does not read (item 49). The column types refused go beyond the vector type (item 51). The
serialization header names the clustering of a secondary index table (`PartitionerDefinedOrder`) by its partitioner
alone, as 3.x does.*

#### 9.2.5 When the rollback window ends

3ed: the rollback is needed only during the upgrade, while DSE 5.1 nodes remain. 3ef: a single-node cluster must also
roll back keeping its data, through the writer of `me`, as a node of a larger cluster does; for a single-node cluster
the window is not closed when the node runs HCD 2.0, and when it ends is for this plan to propose. For larger clusters
3ed's window stands.

**Decided (3ei; 9.7, item 8): the window of a single-node cluster ends at the flag drop**, the operator's explicit step
that already ends the rollback for DSE 6 (the runbook's section 4 rolls a node back "at any time before the flag drop").
For 5.1 the flag drop sets both settings in one restart: `internode_compatibility_mode: NONE` and
`storage_compatibility_mode: HCD_1` (9.2.4: neither `DSE_5_1` value is accepted without the other). From then on the
node writes big `nb` (or `bti`, if selected), as a node after the DSE 6 flag drop does, and a rollback is no longer
possible; the `isBefore(5)` rules of 9.2.4 do not change at that step, since `HCD_1` is before 5.0 too, and the later
moves to `UPGRADING` and `NONE` are `main-5.0`'s own. Until the drop the node keeps the writer, the schema freeze (P31)
and the refusal of incremental repair (P34). No time limit is imposed by the code; the runbook advises one. A
transaction log written in `DSE_5_1` mode and left at the drop is completed at the next start without the check of its
update times, unless its last record is corrupt (P29), as any log naming plain paths was before; a drained node normally
leaves none, and the runbook checks for `*_txn_*.log` files before the flag drop.

For larger clusters nothing changes: the rollback is supported while DSE 5.1 nodes remain (3ed), and the runbook
drops the flag after the last DSE 5.1 node runs HCD 2.0. The writer runs until that drop, a little longer than the
window, which keeps the rule "`me` exactly while the node is in `DSE_5_1` mode" the same for both cases.

#### 9.2.6 The other rollback blockers of 3ed

What a DSE 5.1.51 node refuses at start, beyond the sstable versions, and how the series handles it:

| Blocker | DSE 5.1.51 | Handled by |
|---|---|---|
| sstable generations that are not integers | refused (Q64.7, Q64.8 item 1); `main-5.0` enables `uuid_sstable_identifiers_enabled` by default (`conf/cassandra.yaml`, `Config`) | P28: `DSE_5_1` forces it off, as `DSE_6` does (`DatabaseDescriptor.applyDse51SSTableOutput`, the WARN "internode_compatibility_mode DSE_5_1 forces uuid_sstable_identifiers_enabled off"); P37 refuses a rollback with a non-numeric generation |
| commit log segments of a version other than 6 | start fails, except for the newest segment, which is skipped (Q64.13 item 3) | no writer of version 6: the runbook drains the node and removes its commit log before DSE 5.1 starts; P37 refuses a rollback while a segment holds any entry, which a drain does not leave (9.7, item 71) |
| transaction logs | an unknown operation name fails the start; 20 names, no `restore` (Q64.10 items 3 and 4) | P29: in `DSE_5_1` mode the logs are named and typed for 5.1 (`DseTransactionLogs.DSE_51_OPERATION_TYPES` beside `DSE_OPERATION_TYPES`; the name starts with the version written, `nb` until P34 and `oa` for tools, which 5.1.51 does not read), and their records are written as 5.1.51 writes them: the path without the trailing component separator `-` (which corrects Q64.10 item 2), the update time of a remove record as the files give it, in milliseconds, since 5.1.51 compares it exactly with the files' times and P27's captured logs, written by 5.1.51 on Java 8 update 512, hold millisecond times (9.7, item 19, decided by 3ek and applied in P29's third commit; before it the time was cut to the second, P29 having taken the files' times as read on Java 8 at a second's resolution; a Java 8 build without the fix of JDK-8177809 reads whole seconds, 9.7, item 55); P37 refuses a rollback with any transaction log left |
| SAI component files | 5.1 has no SAI (Q64.23); an unknown component file next to a `me` sstable is ignored at start, with no warning, carried as a custom component and removed with the sstable (A65 Q65.4; the removal MEDIUM, unverified beyond the transaction log record), and `TOC.txt` is not read at start; once no transaction log is left (P37), only the Data file's version refuses a start | P33 refuses `CREATE INDEX ... USING 'sai'` in `DSE_5_1` mode, `allow_ddl` or not: an SAI index created on an HCD node would split the schema between the two families (P31: an HCD node never sends its schema to a 5.1 node); P37 warns about any `SAI+` component file left, does not refuse, and lists the files, which the runbook may remove before DSE 5.1 starts (decision 3ei; 9.7, item 9) |
| hints files of a version other than 1 | loaded, then never delivered (Q64.13 item 4, Q64.27 item 4) | P38 (decision 3ei; 9.7, item 6): in `DSE_5_1` mode every hints file is written at version 1, with its mutations at messaging version 11, as 5.1.51 writes its own (Q64.27), so that 5.1.51 delivers them after a rollback; P37 accepts version-1 files and refuses a rollback while a hints file of any other version is left; it warns about a version-1 file for a target that runs HCD 2.0, which 5.1.51 does not deliver while the schema versions differ (Q64.28 item 2.2; P38); the runbook waits for the delivery of the hints for HCD 2.0 targets before the drain (`nodetool listpendinghints`); with such a target down, the rollback goes on with P37's warning, and those hints wait for the target's rollback or this node's next upgrade, or are removed and the tables repaired |
| `system` and `system_schema` written by HCD 2.0 | restored from the `pre-hcd-<timestamp>` snapshot, as for DSE 6 | runbook; P37 checks the snapshot is there |
| SASI indexes | 5.1 has SASI (Q64.23 item 2); this fork has no SASI (`Config.sasi_indexes_enabled`: "SASI has been removed altogether"), so HCD 2.0 writes no SASI component and a 5.1 SASI index would be incomplete after a rollback | P36 blocks the upgrade while a SASI index exists: it is dropped on DSE 5.1 before the first node (runbook) |

### 9.3 Stacking and summary

All the series is one chain on **P25** (`dse6/p25-preflight-paxos-rollback`). P25 sits on the preview branch
`dse-to-hcd-server-side-preview` (section 4), so its tip holds every patch the series extends: P00 to P20 and P26
(server), P22 to P25 (the preflight tool); P21 (tests only) is not needed. One chain avoids a join between the server
patches (which need P02, P05, P10 to P12, P15 to P19) and the preflight patches (which need P22 to P25 and the server
patches of the series), and avoids a second preview branch: the "After" column is empty. The cost: no patch of the
series merges before P25; 3ee puts the series above P00 to P26 anyway. (9.7, item 2; decided, 3ei.)

**Opening order (decision 3ei).** Code work starts with P28, opened directly on P25
(`dse6/p25-preflight-paxos-rollback`), because P27 waits on its capture on real DSE 5.1.51 nodes (9.5, cell 1). Once the
capture exists, P27 is opened on P25 and inserted below P28: P28 is rebased onto P27, and the patches above it follow.
P27's files are new test data, a new section of the fixtures' `README.md`, a new class of accessors reached from
`DseFixtures`, new methods of `DseFixturesTest` and one RAT exclusion; P29 also adds to `DseFixtures`, in other lines,
and a trial merge of P27 with P29 is clean, so the rebase is expected free of conflicts. Until then, a test of P28 or of
a later patch that reads a P27 fixture is named as open in its PR body and added to its patch when P27 is inserted. The
writer of hints version 1 (decision 3ei) is P38, at the end of the chain on P37 (its entry gives the reasons). *Opened
(2026-11-06): P28 as draft PR #112 on P25, with no test that reads a P27 fixture; P29 in progress on P28 (their
entries).* *Later on 2026-11-06: P29 opened as draft PR #113 on P28, its tests on DSE 5.1 artefacts generated by the
test code until P27 is inserted (its entry); P30 in progress on P29; P27's capture in progress, run locally on real DSE
5.1.51 nodes (its entry).* *Later on 2026-11-06: P27 opened as draft PR #114 on P25, its capture done locally on real
DSE 5.1.51 nodes (its entry); P28 and P29 not restacked on it yet, which comes next, their PRs rebased so that the chain
is P25, P27, P28, P29, P30; P30 in progress on P29.* *Later on 2026-11-06: P30 opened as draft PR #115 on P29, its tests
on DSE 5.1 artefacts generated by the test code until the restack on P27 (its entry); P28 to P30 to be restacked on P27
next.* *Later on 2026-11-06: P28 to P30 restacked on P27, so that the chain is P25, P27, P28, P29, P30; each gained a
test-only commit that reads the fixtures, the production code unchanged (their entries).* *On 2026-11-07: P31 opened as
draft PR #117 on P30, one commit, its tests on P27's fixtures where the capture holds the case (its entry); P32 to P38
planned.* *Later on 2026-11-07: P32 opened as draft PR #118 on P31, one commit, its tests on P27's fixtures where the
capture holds the case (its entry); P33 to P38 planned.* *Later on 2026-11-07: P33 opened as draft PR #119 on P32, one
commit, its tests on P27's fixtures where the capture holds the case (its entry); P34 to P38 planned.* *Later on
2026-11-07: every open item of 9.7 decided (decision 3ek); P29, P31 and P33 are to gain the changes of 9.7's table, the
patches above each restacked.* *Later on 2026-11-07: P34 opened as draft PR #120 on P33, one commit, its byte comparison
on P27's fixtures (its entry); the restack of 3ek in progress, which rebases P34 on the changed P33; P35 to P38
planned.* *Later on 2026-11-07: the restack of 3ek done: P29, P31 and P33 gained a commit each, P30 to P34 were rebased
(P31's and P33's first commits under their new ones), the chain unchanged (their entries); P35 to P38 planned.* *Later
on 2026-11-07: P34 gained a follow-up commit of three texts the review of its restack found, and P35 opened as draft PR
#121 on it, one commit, its tests on P27's fixtures where the capture holds the case (their entries); P36 to P38
planned.* *Later on 2026-11-07: P36 opened as draft PR #122 on P35, one commit, its tests on P27's fixtures where the
capture holds the case (its entry); P37 and P38 planned.* *On 2026-11-08: P37 opened as draft PR #123 on P36, one
commit, its tests on P27's fixtures where the capture holds the case (its entry); P38 planned.*

| # | Title (PR title: `HCD-608: [Pnn] <title>`) | Base | After | Waits on | Prod | Tests |
|---|---|---|---|---|---|---|
| P27 | DSE 5.1 compatibility: test fixtures written by DSE 5.1.51 | P25 | – | – | 1 (build; opened; 2 planned) | 1 096 + 311 fixture files (opened; ~900 planned) |
| P28 | DSE 5.1 compatibility: the `DSE_5_1` mode and the 5.1 peer identity | P27 | – | – | 586 (opened; ~600 planned) | 1 449 (restacked; 1 307 opened; ~900 planned) |
| P29 | DSE 5.1 compatibility: startup checks, upgrade marker, commit log, hints and transaction logs | P28 | – | the owner (9.7, item 55; 3ek applied: items 19 and 23) | 646 (3ek; 650 opened; ~500 planned) | 2 171 (3ek; 2 065 restacked; 1 625 opened; ~1 000 planned) |
| P30 | DSE 5.1 compatibility: `system.local` and `system.peers` written by DSE 5.1 | P29 | – | – | 836 (opened; ~450 planned) | 2 431 (restacked; 1 738 opened; ~800 planned) |
| P31 | DSE 5.1 compatibility: messaging, peers, guards and schema with DSE 5.1 nodes | P30 | – | the owner (9.7, item 56; 3ek applied: item 16) | 1 484 (3ek; 1 426 opened; ~950 planned) | 3 264 (3ek; 3 076 opened; ~2 000 planned) |
| P32 | DSE 5.1 compatibility: handshake, gossip and TLS ports with DSE 5.1 nodes | P31 | – | – | 540 (opened; ~350 planned) | 1 181 (opened; ~950 planned) |
| P33 | DSE 5.1 compatibility: grants, access controls, non-core features and indexes | P32 | – | – (3ek applied: 9.7, items 43 and 44) | 1 059 (3ek; 915 opened; ~450 planned) | 2 234 (3ek; 1 859 opened; ~900 planned) |
| P34 | DSE 5.1 compatibility: the writer of big `me` and its storage compatibility mode | P33 | – | the owner (9.7, items 45 to 54) | 1 605 (follow-up; 1 590 restacked; 1 595 opened; ~500–800 planned) | 3 170 (follow-up; 3 145 opened; ~1 100–1 500 planned) |
| P35 | DSE 5.1 compatibility: preflight tool, node inspection | P34 | – | the owner (9.7, items 57 to 62; item 55 for a check of DSE's Java 8) | 2 513 (opened; ~1 700 planned) | 1 455 (opened; ~1 700 planned) |
| P36 | DSE 5.1 compatibility: preflight tool, schema inspection and cluster aggregate | P35 | – | the owner (9.7, items 63 to 67; item 64 with the follow-up texts proposed after the local trial of item 18, 9.5) | 924 (opened; ~650 planned) | 940 (opened; ~850 planned) |
| P37 | DSE 5.1 compatibility: preflight tool, Paxos rollback and rollback inspection | P36 | – | A67 (one warning); the owner (9.7, items 68 to 76) | 1 497 (opened; ~950 planned) | 1 755 (opened; ~1 400 planned) |
| P38 | DSE 5.1 compatibility: the writer of hints version 1 | P37 | – | A67 | ~300 | ~900 |

Sizes as section 2 counts them (added lines, comments included), estimates before any code, P27's to P37's as opened and
restacked, P34's with its follow-up commit: production about 12 000 lines, P35 and P34 the largest shares, and tests
about 22 050 (rounded to 50), summed from the rows of the table since P32 was opened (before, each opened patch's growth
was added to the rounded total, which had drifted about 50 lines above the rows' sum), above the analysis's "5 000–8 000
production lines plus the writer": without the writer the series is at about 10 400, above that range since P32 was
opened (at about 8 100 then). P37, opened (decision 3ei), has 1 497 production lines and 1 755 test lines (~950 and
~1 400 planned; the PR body gives about 1 470, below the count, and about 1 760; the production grew with the refusals
and warnings beyond the entry, the snapshot and the metadata directory read fail-closed and the texts of every failure
path: 931 lines in the new `Dse51RollbackInspection`, 231 in `PaxosRollback`, 107 in `DsePreflight`; 908 of the test
lines are in the new `Dse51RollbackInspectionTest`, 579 in the new `Dse51PaxosRollbackTest`); what it carries forward
goes to P38 (the warning of hints for HCD 2.0 targets, which waits on A67), the runbook and the owner (before P37 was
opened, production about 11 450, 9 850 without the writer, and tests about 21 700). P36, opened (decision 3ei), has 924
production lines and 940 test lines (~650 and ~850 planned; the production grew with the leftover row checked over every
keyspace, the keyspaces left out of the schema checks, the failure paths and the aggregate's DSE 5.1 texts: 507 lines in
`SchemaInspector`, 177 in `ClusterAggregate`, 169 in `Dse51NodeInspector`; 582 of the test lines are in
`Dse51PreflightTest`, 261 in `ClusterAggregateTest`); what it carries forward goes to the runbook, the local trial of
9.7's item 18 and the owner (before P36 was opened, production about 11 150, 9 550 without the writer, and tests about
21 600). The commits of 3ek changed the production and test lines of P29 by −4 and +106, of P31 by +58 and +188 and of
P33 by +144 and +375, and the restack P34's production by −5, in the merged texts (before: production about 10 150,
8 550 without the writer, and tests about 21 150). P34's follow-up commit grows P34's counted lines by 15 production and
25 test lines, and P35, opened (decision 3ei), has 2 513 production lines and 1 455 test lines (~1 700 and ~1 700
planned; the production grew with the DSE 6 checks shared with DSE 5.1 and the helpers moved for them, the hints header
kinds, the files of the metadata directory, DSE 6's files checked fail-closed and the scratch reader of big sstables,
the new `Dse51NodeInspector` holding 1 751 lines; 1 075 of the test lines are in the new `Dse51PreflightTest`, 240 in
its fixture `Dse51NodeFixture`); what P35 carries forward goes to P36 (the aggregate's `DSE51_REPORT` and the report's
`dse51` section), the runbook and the next questionnaire (before P34's follow-up and P35, production about 10 350, 8 750
without the writer, and tests about 21 800). P34, opened (decision 3ei), has 1 595 production and configuration lines
and 3 145 test lines (~500–800 and ~1 100–1 500 planned, the study; the PR body rounds them to about 1 590 and 3 130;
the production grew with the column-type refusals at five points, 404 lines in the new `Dse51ColumnTypes`, the start
check of the sstables on disk and the new advice of the compressor refusals in `Dse51Compressors`, the two changes of
`Statistics.db`, the refusals of repair, streaming and the settings, and the yaml and javadoc texts, the tests with
them: 597 of the test lines are in the new `BigMeWriterTest`, 828 in the three other new test classes); what it carries
forward goes to the runbook and the lab, and, if the owner takes 9.7's item 54, to a follow-up commit on P34 (before P34
was opened, production 9 050 to 9 350 and tests 19 100 to 19 500). P33, opened (decision 3ei), has 915 production and
configuration lines and 1 859 test lines (~450 and ~900 planned; the production grew with the checks on the raw rows of
`system_schema` before the schema load, the gossiped workloads and their periodic check, the refusal of the leftover row
with its backstop in `SchemaKeyspace`, and the yaml and javadoc texts, the tests with them: 422 of the test lines are in
the new `Dse51RlacExpressionTest`, 157 in the new helper `Dse51SchemaRows`); what it carries forward goes to the
runbook, to P36 (the check of `rows/` grants, and the warning of 9.7's item 41) and to P37 (item 39), and, by 9.7's
items 43 and 44, to P33 itself (3ek), the patch grown by 144 production and 375 test lines with its second commit, which
adds 171 and 385 (before P33 was opened, production 8 600 to 8 900 and tests 18 150 to 18 550). P32, opened (decision
3ei), has 540 production and configuration lines and 1 181 test lines (~350 and ~950 planned; the production grew with
the refusals outbound of a DSE 5.1 node at 10 and of DSE 6's handshakes, the ordinal filter, the seeding from the stored
`dse_version`, the TLS rules for a peer not known yet and the yaml comments, the tests with them: 151 of the production
lines are in the new `Dse51GossipStates`, 57 of the test lines in the new helper `Dse51SystemTablesRecords`); what it
carries forward fits within the estimate of P33 (before P32 was opened, production 8 450 to 8 750 and tests
17 950 to 18 350, within that range with the writer counted, at its top). P31, opened (decision 3ei), has 1 426
production and configuration lines and 3 076 test lines (~950 and ~2 000 planned; the production grew with the repair
messages skipped over the frames of a large message, the exception of the Thrift refusals, the identification of DSE 5.1
peers and its WARN, the texts that name the release of the mode, and the compressor checks as a wrapper of the
statements and at JMX time, the tests with them: 1 485 of the test lines are in the five new test classes); what it
carries forward fits within the estimates of P32, P33 and P37 (before P31 was opened, production 7 950 to 8 250 and
tests 16 850 to 17 250). The restack of P28 to P30 on P27 (2026-11-06) adds test lines only, counted on each patch's
diff against its base, where a test commit replaces some lines of the commit below it: 142 to P28 (1 307 to 1 449), 440
to P29 (1 625 to 2 065) and 693 to P30 (1 738 to 2 431); the production lines are unchanged (before the restack, tests
15 550 to 15 950). P27, opened (decision 3ei), has one build line (2 planned), the RAT exclusion of the transaction
logs, and 1 096 test lines (~900 planned: 490 in the new `Dse51Fixtures`, 9 in `DseFixtures`, 597 in `DseFixturesTest`,
which checks each capture's framing, versions and checksums beyond the presence and the versions the entry named), with
311 fixture files and 305 lines of the fixtures' `README.md` (before P27 was opened, tests 14 400 to 14 800). P30,
opened (decision 3ei), has 836 production lines and 1 738 test lines (~450 and ~800 planned; the production grew with
the dropped system columns and the durable record of the values with its failure handling, the tests with them: 1 216 of
the test lines are in the new `Dse51SystemTablesTest`); what it carries forward fits within the estimates of P32, P33,
P35 and P37 (before P30 was opened, production 7 550 to 7 850 and tests 14 600 to 15 000). P29, opened (decision 3ei),
has 650 production and configuration lines and 1 625 test lines (~500 and ~1 000 planned; the production grew with the
5.1 marker and record as files of their own and the transaction log records as DSE 5.1.51 writes them, the tests with
`LogTransactionDse51Test`, which runs every test of `LogTransactionTest` in `DSE_5_1`, the builders of the generated DSE
5.1 artefacts and the `DSE_5_1` cases of five test classes the entry did not name; 691 of the test lines are in the
three new test classes); what it carries forward fits within the estimates of P31, P34, P35 and P37 (before P29 was
opened, production 7 400 to 7 700 and tests 13 800 to 14 200). P28, opened (decision 3ei), has 586 production and
configuration lines and 1 307 test lines (~600 and ~900 planned; the tests grew with three test classes of the mode, one
per initialisation path, and the tests of the compressors at start: 1 069 lines in the five new test classes), and
carries ~50 production and ~100 test lines to P31, the compressors at DDL and schema-apply time, and ~20 and ~50 to P29,
the advice of the compressor refusal (before P28 was opened, production 7 350 to 7 650 and tests 13 300 to 13 700).
Decision 3ei (2026-11-06) adds P38, ~300 production and ~900 test lines, and grows P37 by ~50 and ~100 (version-1 hints
accepted and listed by target, the three warnings; before 3ei, production 7 000 to 7 300 and tests 12 300 to 12 700);
the owner's other answers of 3ei change no size. Six patches grew with A66 (2026-11-04; before it, production
6 750 to 7 050 and tests 11 800 to 12 200): P30 by ~50 production and ~100 test lines, the replay of the commit log
mutations of DSE's persister (Q66.1); P31 by ~100 test lines, the schema exchange with 5.1 nodes tested on its own
(Q66.5); P32 by ~50 test lines, the delta gossip and the states drivers need (Q66.4, Q66.10); P33 by ~50 and ~100, the
refusal of DSE's RLAC filter expression (Q66.8); P35 by ~100 and ~100, the reads of `start_rpc` and its property, of
`dse.yaml` and of `statusthrift`, the native ports and the TLS report, less the check of the `DSE_RLACA` key
(Q66.7 to Q66.10); P36 by ~50 and ~50, that check, moved from P35 since it reads `system_schema` (Q66.8). A66 makes the
other patches' points precise without widening them. S/M/L as the analysis uses them: P27 M (data), P28 M, P29 M, P30 M,
P31 L (M planned; opened at 1 426 production and 3 076 test lines), P32 M, P33 M (opened at 915 production and 1 859
test lines), P34 L (M planned; opened at 1 595 production and 3 145 test lines), P35 L (opened at 2 513 production and
1 455 test lines), P36 M (opened at 924 production and 940 test lines), P37 L (M planned; opened at 1 497 production and
1 755 test lines), P38 S. P34 is not split (the study: at its new size one patch is enough; as opened, at about twice
the study's estimate, still one patch unless the owner decides otherwise, 9.7's item 53, open); P35, L at about one and
a half times its estimate, is not split either unless the owner decides otherwise (9.7's item 61, open); nor is P36, M
at about 1.4 times its production estimate (9.7's item 66, open), nor P37, L at about 1.6 times its production estimate
(9.7's item 72, open).

The rest of the series is outside the patches (9.5): the 5.1 lab matrix, which replaces the in-JVM harness of P13 and
P21 for 5.1, and the 5.1 runbook.

### 9.4 The patches

Each entry gives the scope (production and tests, with the classes touched), what it implements (A64 question ids;
the analysis's items, by section), its waits, its gate and its behaviour outside `DSE_5_1`. "Lab" in a gate names a
cell of the matrix of 9.5: in-JVM tests cannot hold a DSE 5.1 node (no DSE jar in the in-JVM framework, and no
upstream 3.11 jar under the scope rules), so whatever needs one is checked there.

#### P27 — DSE 5.1 compatibility: test fixtures written by DSE 5.1.51

* Base: P25. Test-only, as P01.
* Status: opened (decision 3ei), draft PR #114 (`HCD-608: [P27] DSE 5.1 compatibility: test fixtures written by DSE
  5.1.51`, label `dse6-split`), branch `dse51/p27-fixtures` at `7cb5455bbd` (one commit) on
  `dse6/p25-preflight-paxos-rollback` at `a79c1783f5`; four review rounds. Ported to the integration branch as
  `b5740e52b9` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on the integration branch at
  `5d34e5c3cb`. 316 files, +11 232/−3: one build line, 1 096 test lines, 311 fixture files and the fixtures'
  `README.md`. P28, P29 and P30 are restacked on it (2026-11-06), their PRs rebased so that the chain is P25, P27, P28,
  P29, P30 (9.3), and their tests read its fixtures where they cover the case (their entries); this patch is unchanged
  by the restack. On this branch alone `Dse6StartupChecksTest.theFilesDseWroteAreNotFlagged` fails: it asserts that
  every commit log segment among the fixtures is DSE 6's 680, and the 5.1.51 segments are of version 6; P28's restack
  commit fixes it, at the owner's request (2026-11-06, in conversation, not quoted) that this patch be left as it is.
  The entry describes the patch as written; the points where it departs from the entry as planned are listed under
  "Deviations" below.
* How it was captured: locally, on real DSE 5.1.51 nodes (decision 3bz of `plan/stages.md`, 2026-10-19: what does not
  need DSE's code runs locally), not by the lab, on Java 8 (Temurin `1.8.0_512`), with DSE's own `nodetool`, `cqlsh` and
  `sstablemetadata`. Three clusters on the loopback interface, each with DSE's default snitch and one token per node: a
  three-node cluster with only the Cassandra workload, which wrote every fixture but those below; a separate one-node
  cluster started with Search and Graph (`dse cassandra -s -g`; DSE requires one workload per data center, so a cluster
  of its own rather than a second data center), for `system.local`, `system.peers` and gossip; and a one-node cluster
  with only the Cassandra workload, for the transaction logs. No packet capture was available, so the internode bytes
  were taken by a user-space relay: each node of the three-node cluster had its `broadcast_address` on the relay, which
  forwarded each connection to the node's listen address and logged every byte of each direction, so every
  storage-port connection was recorded from its first byte; the messages were cut at their own Apache 3.11 framing. Each
  file's provenance is in the fixtures' `README.md`, in a new DSE 5.1.51 section: the clusters, the nodes, the order of
  the run, the statements, and the edits made (the paths of the `sstablemetadata` dumps and of one `cqlsh` input cut,
  node separators added, the node directories of the running configuration replaced by a placeholder).
* Files:
  * Fixtures, `test/data/dse-compat/**/dse-5.1.51*` (311 files, no header, 1.3): `gossip/` (`nodetool gossipinfo` of
    each node of both workloads); `system/` (`system.local` and `system.peers` of both workloads, flushed and
    compacted, with their `sstablemetadata` dumps and the `cqlsh` selects); `sstables/dse-5.1.51-user/` (the
    collection table of the DSE 6 fixtures without its SAI index, a view, a SASI index, a dense and a static compact
    table, with their dumps); `commitlog/` (the active segment at version 6, and the segments of a node killed without
    a drain after a peer's restart, the writes of DSE's persister to `system.peers` in the tail); `hints/` (a version-1
    file of 203 hints); `txn/` (the transaction log of a compaction, in progress and committed); `schema/`
    (`system_schema` and `system_auth.role_permissions` with DSE 5.1 grants and row-level access control on a table
    and on a view, the `extensions` selects); `batches/` and `paxos/` (rows at messaging version 11); `handshake/` (two
    storage-port connections); `messages/` (incremental and full sequential repair, the reads carrying DSE's RLAC
    expression, a gossip ACK); `conf/dse-5.1.51/{installed,running}/` (`cassandra.yaml`, `jvm.options`,
    `cassandra-rackdc.properties`, `dse.yaml`; under the existing RAT exclusion of `conf/**`). The transaction logs are
    force-added, since `.gitignore` ignores `*.log`.
  * `test/data/dse-compat/README.md`: the DSE 5.1.51 section, a sentence of its introduction and a row of its table of
    versions.
  * `dsecompat/Dse51Fixtures` (new, IBM header): the 5.1.51 accessors, reached by `DseFixtures.dse51()`, not a value
    of the `DseVersion` enum, which the DSE 6 tests iterate with their relative messaging versions (3ee).
  * `.build/build-rat.xml`: excludes `test/data/dse-compat/**/*_txn_*.log`.
* Tests: `dsecompat/DseFixturesTest` gains 12 `dse51*` methods: every fixture present; every sstable a complete big
  `me` set with a numeric generation, its TOC and digest matching; the versions 11 (messaging), 6 (commit log) and 1
  (hints); the framing of each message; the checksums of the transaction logs; what the `README.md` says of them. The
  DSE 6 tests and accessors are unchanged.
* Implements: analysis section 1, P01 row; Q64.65 (no 5.1 capture existed). A65 Q65.5: DSE 5.1.51's own test data (64
  `me` sstable files on `dse-me-writer-sources`) complements the capture, not replaces it.
* What the capture confirms (by observation, what A64 and A66 read in the source): a flushed sstable of `system.local`
  names in its header only the columns its rows wrote, a compacted one all five DSE columns (Q66.1); `RELEASE_VERSION`
  `3.11.3.5151` (`nodetool version` too) and `NET_VERSION` 11 (Q66.2, no longer MEDIUM); `DSE_RLACA` holds the bytes of
  the restricted column's name (Q66.8 item 2); `start_rpc: true` as installed (Q66.7); Java 8, and no netty-tcnative
  among the installed libraries, the server's netty carrying only the epoll transport's native library (Q66.9); the
  repair types 0 to 6, `CAL_BAC` on `PREPARE_MESSAGE`, `SNAPSHOT` and `ANTICOMPACTION_REQUEST` only, and `CLEANUP` (7)
  never sent (Q66.6); the full repair as the default of `nodetool repair` (Q64.6, the 5.1.3 row); the DSE state at
  ordinal 9, which DSE 5.1's nodetool prints as `X_11_PADDING`, with `workloads` the workload names concatenated into
  one string (`"SearchGraphCassandra"` on the Search and Graph node) and a `health` key, a number, written on a change
  (gossiped by the three-node cluster, not yet by the Search and Graph node; Q64.49 item 1); the third handshake message
  carrying the version and the address only, no DSE parameter (Apache 3.11's); no `resource_role_permissons_index` in
  the `system_auth` of a fresh 5.1.51 install (unused since 5.1.3, Q64.6, Q64.55; a cluster upgraded from an earlier 5.x
  may still hold it).
* What the capture contradicts, settles or adds (each carried to the patches that relied on it):
  1. The DSE state 5.1.51 gossips `active` as the JSON string `"true"`, not the boolean of Q64.49 item 1 (9.2.3, P32).
  2. `workloads` in `system.local` and `system.peers` is `frozen<set<text>>`, where Q64.15 item 1 and Q66.1 item 4 give
     a non-frozen set (P30, P35).
  3. `nodetool repair` on 5.1.51 is a full repair by default (`incremental: false`), as Q64.6 says, not the incremental
     one that step 7a below assumed by Apache 3.11's rule; a full repair sends `ANTICOMPACTION_REQUEST` too (P31; 9.5,
     cell 5 and the runbook).
  4. Row-level access control on a view: `RESTRICT ROWS` on a view stays on the coordinator, the other nodes never get
     the view's extension (corrected by the local trial of item 18, below: until the next restart of that node);
     `UNRESTRICT ROWS` on a view fails with an `AssertionError` (`Schema.addTable`, from DSE's
     `UnRestrictRowsStatement`) and leaves on that node a row of `system_schema.tables` named after the view, beside the
     view, after which the node cannot start again ("Attempting to load already loaded view"). The schema fixture holds
     that state (P33, P36, the runbook; 9.7, item 18). *The local trial of item 18 (2026-11-07, on a local three-node
     DSE 5.1.51 cluster, run locally as this capture was) corrects and adds: the other nodes get the view's key at the
     next restart of the node that ran `RESTRICT ROWS` (the schema versions split for about 60 s, then agree, and every
     node then enforces it), so the key stays on one node only until that restart; `UnRestrictRowsStatement` merges the
     schema on that node only, which is also why a view's `RESTRICT ROWS` stays local; the leftover row never reaches
     the other nodes.*
  5. The RLAC read: a user expression of kind 4, the receiver's class registry id 0 (DSE registers the class first), an
     18-byte body naming the role and its authentication scheme, as the only expression of the row filter, and the
     parameter `CAL_BAC` on the message; V2 by Q66.8 item 4's rule (an all-5.1.51 cluster), which the bytes alone do not
     tell (P33).
  6. The remove records of the transaction log carry their update times in milliseconds, where P29 took the files'
     times as read on Java 8 at a second's resolution; the records name the sstable by its path without the trailing
     `-`, as P29 writes them (P29; 9.7, item 19; since 3ek P29 writes the times in milliseconds too).
  7. Not observed: the `.crc32` and statistics companions of the hints file, which was copied while still open; P29's
     generated fixture assumes both and P38's tests named them, neither confirmed nor refuted (P29, P37, P38). Without
     its statistics companion, this software logged an ERROR with a stack trace at each load of the file (seen at P29's
     restack; 9.7, item 23; since 3ek P29 logs the WARN meant for that case, in every mode).
* Gaps: the lab playbooks of the DSE 6 fixtures (`dse-write-t-sstable.yml`, `dse-fetch-commitlog-hints.yml`,
  `capture-handshake.yml`) were given no 5.1.51 run: their steps were run by hand, as the `README.md` describes;
  `system_auth.roles` is left out, since it holds password hashes (`role_members` held no sstable); the transaction logs
  hold the absolute data path DSE wrote into their records (a neutral directory was used), and a test that hands them to
  this software's code moves the paths to its own directory and computes the checksums again, as the `README.md` says;
  the fixtures carry the `server_id` DSE derives from a network interface of the host that ran the nodes (a MAC
  address), as the DSE 6.9.26 fixtures already do; kept as captured, as the owner decided (9.7, item 20: "option a, keep
  the values as collected from local machine").
* Capture procedure, as planned, summarised (the full planned text is in the history of this file; run as the
  `README.md` describes, the deviations below). As the DSE 6 fixtures were taken (P01; stage 0 of `plan/stages.md`), on
  real nodes, never by hand, each file's provenance in the fixtures' `README.md`: a three-node DSE 5.1.51 cluster on
  Java 8 (update 40 or later, Q66.9) with only the Cassandra workload, and a separate run with Search or Graph enabled,
  then:
  1. Identity: `nodetool gossipinfo` and `nodetool version` on each node; `system.local` and `system.peers` selected
     with `cqlsh`.
  2. `system.local` and `system.peers`: `nodetool flush system`, the flushed sstables copied with an `sstablemetadata`
     dump of each; then `nodetool compact system local` and `nodetool compact system peers`, the compacted sstables
     copied with their dumps.
  3. User data: the collection data set of the DSE 6 fixtures without its SAI index, plus a view, a SASI index and a
     compact table; `nodetool flush`, the user sstables copied with their dumps.
  4. Commit log and hints: the collection data set written again with the last node down, the active segment and the
     hints file copied; then a peer restarted, so that the persister writes its DSE columns to `system.peers`, and the
     node killed without a drain, its segments copied.
  5. Transaction logs: a `*_txn_*.log` copied while a compaction runs.
  6. Grants and RLAC: `RESTRICT ROWS ON` a table and a `rows/` grant, the same on a view, then `UNRESTRICT ROWS` on the
     view; `system_schema` and `system_auth` flushed and copied, and the `extensions` selected; `system.batches` and
     `system.paxos` rows after a logged batch and an LWT.
  7. Internode bytes: the handshake around a restart of a 5.1.51 node; the `REPAIR_MESSAGE` frames of (a) an
     incremental repair (planned as `nodetool repair`, taken to be 5.1's default; taken with `nodetool repair -inc`,
     since the default is full) and (b) `nodetool repair -full -seq`; (c) a read carrying DSE's RLAC expression, with
     authentication, authorization and `allow_row_level_security` on.
  8. Configuration: the four files as installed and as running; `java -version` and the library listing in the
     `README.md`.
* Deviations from the entry as planned (each folded in above): (1) captured locally, not by the lab, and the lab
  playbooks given no 5.1.51 run; (2) the internode bytes through a user-space relay, not `tcpdump`, every byte of each
  connection logged (so no snap length cuts a frame); (3) the transaction logs on a one-node cluster of their own, with
  a neutral data directory, since DSE writes absolute paths into the records; (4) the accessors in a new class,
  `Dse51Fixtures`, reached by `DseFixtures.dse51()`, rather than accessors in `DseFixtures` itself; (5) one build line,
  not two; (6) `system_auth.roles` left out; (7) step 7a with `-inc`, since 5.1.51's default repair is full; its default
  repair was run first, and its messages, the types of the full sequential repair but `SNAPSHOT`, are not kept; (8)
  `DseFixturesTest` checks more than the entry named: the framing of each message, the transaction log checksums and the
  `README.md`.
* Gate as run, green on the patch branch (JDK 17): `DseFixturesTest` (35: 23 DSE 6 and 12 DSE 5.1.51), `ant
  rat-check` (no unknown licence), `ant checkstyle-test`; on the integration branch `DseFixturesTest` (35), `ant
  rat-check` there reporting only its known unknowns (the project documentation files that the integration branch
  carries).
* Outside `DSE_5_1`: none (test data, test classes and a RAT exclusion; the DSE 6 tests and accessors unchanged).
* Decided by the owner (9.7, item 20, 2026-11-06): the `server_id` the fixtures carry is kept as captured, "option a,
  keep the values as collected from local machine"; nothing of the patch is open.
* Carried forward: to P28, P29 and P30, the restack onto P27, done (2026-11-06: each patch gained a test-only commit
  that reads the fixtures, their entries), P29's generated artefacts checked against the captured ones or replaced by
  them (the commit log segment, the hints file, the transaction logs), 9.7's item 19 decided by 3ek (the times as the
  files give them, applied in P29's third commit); to P30, the type of `workloads` and the persister's segments, both
  taken (the frozen set as opened, the captured segments since the restack, its entry); to P31, the repair frames of
  both files and the default full repair; to P32, the DSE state as 5.1.51 gossips it; to P33, the RLAC reads and the
  view's extension on one node only; to P35, the configuration as installed; to P36 and the runbook, the views
  restricted to rows and the row `UNRESTRICT ROWS` leaves (9.7, item 18); to P37 and P38, the hints file without
  companions.
* Size: M (data); 2 build lines and ~900 test lines planned; as opened one build line, 1 096 test lines and 311 fixture
  files (9.3).

#### P28 — DSE 5.1 compatibility: the `DSE_5_1` mode and the 5.1 peer identity

* Base: P27; opened on P25 until P27's capture existed, then rebased onto P27 (9.3, decision 3ei): rebased on
  2026-11-06, the PR's base now `dse51/p27-fixtures`.
* Status: opened (decision 3ei), draft PR #112 (`HCD-608: [P28] DSE 5.1 compatibility: the DSE_5_1 mode and the 5.1 peer
  identity`, label `dse6-split`), branch `dse51/p28-mode-peer-identity` at `b8f9e486ea` (six commits: the five of the
  review, rebased unchanged as `a2467fbbb6` to `a1a3330838`, and a test-only commit on P27's fixtures) on
  `dse51/p27-fixtures` at `7cb5455bbd`; five review rounds, and three on the sixth commit. Before the restack:
  `d9b82a302f` (the five commits) on `dse6/p25-preflight-paxos-rollback` at `a79c1783f5`. Ported to the integration
  branch as `e0d9a21864` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on the integration branch at
  `1c7c2a37d5`; the sixth commit, with the restack's other test commits, as `46b5ec446b` on both, built on the
  integration branch at `9bb2c2c306`. 25 files, +2 035/−84; production and configuration 13 files, +586/−76, unchanged
  by the restack; the sixth commit 3 files, +142/−2. The entry describes the patch as written; the points where it
  departs from the entry as planned are listed under "Deviations" below.
* Production: `config/InternodeCompatibilityMode.java` (value `DSE_5_1`, `isDse51()`, `isDse()`, and `source()`, the
  DSE release the texts name), `config/DatabaseDescriptor.java` (`applyInternodeCompatibilityMode`, the node, tool and
  client paths: the checks below; `isDseCompatibilityMode()`, `isDse51CompatibilityMode()`, `isDsePaxosVariant()`;
  `checkPaxosVariantAllowed` for both sources; `announceDse51Mode()`, the WARN of a node started in the mode),
  `service/StorageProxy.java` (`setPaxosVariant`), `auth/AuthConfig.java` (`checkDse51CompatibilityMode`: the
  authorizers and authenticators that read tables 5.1's `system_auth` lacks, Q64.55, refused as in `DSE_6`: the network
  authorizer, the CIDR authorizer and the mutual TLS authenticators), a new `schema/Dse51Compressors.java` (the table
  compressors at start, below), called in `DSE_5_1` only from `service/CassandraDaemon.java` (`setup`) and from the
  in-JVM `test/distributed/org/apache/cassandra/distributed/impl/Instance.java` (a test-tree file, counted with the
  tests), `net/DseCompat.java` (`isDse6()`,
  `isDse51()`, `isDse51ReleaseVersion`, `isDse51DseVersion`, `isDse51Peer`, `dse51Patch`; 9.2.2),
  `service/StartupChecks.java` (`checkDsePeersWithoutFlag`: the refusal names the mode the node runs in, the text in
  `NONE` unchanged), and the texts of the mode (1.8): the comment of `internode_compatibility_mode` in
  `config/Config.java`, `conf/cassandra.yaml` and `conf/cassandra_latest.yaml`, the javadoc of the property
  `cassandra.internode_compatibility_mode` (`config/CassandraRelevantProperties.java`) and the javadoc of
  `net/MessagingServiceMBean.java`. `tools/nodetool/CompatStatus.java`, `tools/NodeProbe.java` and
  `net/MessagingServiceMBeanImpl.java` are unchanged: the mode line prints the enum's name, so `DSE_5_1` already.
* The checks of `DSE_5_1` (beside `DSE_6`'s in `applyInternodeCompatibilityMode`; `applyDse51SSTableOutput` beside
  `applyDse6SSTableOutput`, the compressor checks and the forcing of numeric generations shared by both and naming the
  source, the `DSE_6` texts unchanged): `storage_compatibility_mode: HCD_1` until P34 replaces it with `DSE_5_1` (1.8:
  the texts say so); `sstable.selected_format: big`, `bti` refused, also as the default (Q64.7); for a client, which
  does not read `cassandra.yaml` and cannot set the format, `big` selected with an INFO line instead of the refusal;
  `uuid_sstable_identifiers_enabled` forced off, the DSE 6 WARN worded for both sources (INFO for a client; Q64.8 item
  1); `paxos_variant: v1` at start and at run time (Q64.62 item 7); the compressors DSE 5.1 reads (Q64.9: LZ4, Snappy
  and Deflate, the encrypting variants out of scope): `flush_compression` `fast` or `table` only (`adaptive` and `none`
  would write `AdaptiveCompressor` or `NoopCompressor`) and the default compression selector only, as for `DSE_6`;
  offline tools inherit these on-disk checks. Once the schema is loaded, `Dse51Compressors.verifyAtStartup` refuses the
  start while a table or view is compressed with another compressor (named with its class) or is encrypted (named
  apart); the refusal's advice is to start without the mode, keeping `selected_format: big` and
  `uuid_sstable_identifiers_enabled: false`, change the compression of the tables named, rewrite their sstables
  (`nodetool upgradesstables -a`) and start in the mode again (P29 and P34 correct that advice). Only the start checks a
  table's compressor: a `CREATE` or `ALTER TABLE` with another one is accepted until the next restart, which refuses the
  start (P31 refuses it at DDL and schema-apply time). The commit log's compression is not checked, since the commit
  log is removed before DSE 5.1 starts (9.2.6). `DseCompat.enabled()` stays false in `DSE_5_1` until P31 (9.2.1), so
  `minimum_version` stays 40; the WARN of `announceDse51Mode` says so ("the node writes big nb sstables, which DSE 5.1
  does not read, with numeric generations, and requires paxos_variant v1; it does not connect to DSE 5.1 nodes"), and
  P31 and P34 reword it.
* The 5.1 peer rule (9.2.2), as pure functions: `isDse51ReleaseVersion` (`3.11.3.<build>`), `isDse51DseVersion`
  (`5.1.<patch>`), `isDse51Peer` (a messaging version of 10 or 11; only while the version is unknown, a 5.1 release or
  `dse_version`), `dse51Patch`.
* Tests: new `config/Dse51ModeConfigTest` (each check on the node path, both sources, the WARN, the announcement), new
  `config/Dse51ModeToolTest` and `config/Dse51ModeClientTest` (the tool and client paths, each in its own class, since
  the initialisation runs once per JVM), new `schema/Dse51CompressorsTest` and in-JVM
  `dsecompat/Dse51CompressorsStartupTest` (a table compressed with Zstd refuses the start in the mode; tables compressed
  as DSE 5.1 reads start); `DSE_5_1` cases beside the DSE 6 ones in `auth/AuthConfigDse6Test`, `net/DseCompatTest` (the
  5.1 rule: the releases `3.11.3.5151` and `3.11.3.5118` against `3.11.11`, `4.0.0.6926`, `5.1.51` and `6.8.1`; the
  `dse_version` values, a patch of one or two digits, leading zeros refused; `isDse51Peer`; `dse51Patch`;
  `theModeGatesOfDse51`, the gates `isDse6()` and `isDse51()`), `tools/nodetool/CompatStatusTest`
  (`printsTheModeInDse51Mode`) and `service/Dse6StartupChecksTest` (`dse51IsRefusedWhileTheMarkerExists`: a `DSE_5_1`
  node is refused while the DSE 6 marker exists, as `NONE` is; the class javadoc names `DSE_5_1` too);
  `config/InternodeCompatibilityModeTest` (the unknown-value assertion, below). `config/DatabaseDescriptorTest` is
  unchanged. Of the 1 449 test lines (1 307 before the restack), 1 069 are in the five new test classes.
* Tests on P27's fixtures (the sixth commit, at the restack on P27):
  `DseCompatTest.theRuleRecognisesTheCapturedDse51NodesByTheirGossipAndHandshakes` (new): each node of the three-node
  cluster, as the `nodetool gossipinfo` of each node shows it, and the Search and Graph node is a 5.1 peer by its
  `NET_VERSION` 11, by its `RELEASE_VERSION` `3.11.3.5151` and by the `dse_version` `5.1.51` of its DSE state, each
  alone, `dse51Patch` giving 51 from either, every endpoint of each file checked; both captured handshakes are Apache
  3.11's (the first message byte for byte: no flag, version 11; the second and the third at version 11); the DSE 6.9.26
  node of the DSE 6 fixtures is no 5.1 peer. The other tests of the rule stay on literals: they cover other 5.1
  releases, Apache 3.11, DSE 6, this software and the values refused, which no capture holds; no other test of the patch
  needs a DSE 5.1 input (the settings checks need none, and P27's `conf/dse-5.1.51/` holds DSE's configuration, not this
  software's). `Dse6StartupChecksTest.theFilesDseWroteAreNotFlagged` leaves out the `dse-5.1.51*` fixtures
  (`Dse51Fixtures.isDse51Fixture`, new), which `DSE_6` does not read: it asserts that every commit log segment among the
  fixtures is DSE 6's 680, so it is red on P27 alone and through this patch's first five commits; it is fixed here
  rather than in P27, which the owner asked (2026-11-06, not quoted) to leave as it is, and rather than in P29, so that
  this patch's gate is green on its own (P29 adds the 5.1 counterpart,
  `Dse51StartupChecksTest.theFilesDse51WroteAreNotFlagged`).
* Implements: analysis section 2, "Source selector" and "5.1 peer identity"; facts 0.3 and 0.4; Q64.3, Q64.7, Q64.8,
  Q64.9, Q64.35, Q64.42 item 3, Q64.55, Q64.62; Q66.2 (the release `3.11.3.5151`); 3ef (5.1.51 only).
* Waits on: nothing. F11 is answered (Q66.2, MEDIUM: from the Gradle files): the rule matches `3.11.3.` and digits, and
  only the WARN of 9.2.2 depends on the exact build (logged by P31, which reads this patch's `dse51Patch`), which P27's
  capture confirms: `3.11.3.5151` on every node (9.5, cell 1). Since the restack, `DseCompatTest` checks the rule on the
  captured gossip and handshakes (above).
* Gate as run, green on the patch branch and on the integration branch (JDK 17): `Dse51ModeConfigTest` (12),
  `Dse51ModeToolTest` (1), `Dse51ModeClientTest` (1), `Dse51CompressorsTest` (6), in-JVM `Dse51CompressorsStartupTest`
  (2); with their `DSE_5_1` cases `DseCompatTest` (13; 14 since the restack, one test on P27's fixtures),
  `AuthConfigDse6Test` (7), `CompatStatusTest` (17), `Dse6StartupChecksTest` (38); `InternodeCompatibilityModeTest`,
  `InternodeCompatibilityModeToolTest`, `InternodeCompatibilityModeClientTest`, `Dse6TrieVersionInitialisedEarlyTest`,
  `DatabaseDescriptorTest`, `StartupChecksTest`; on the patch branch also `Dse6UpgradeGuardsTest`, `StorageProxyTest`,
  `DsePaxosRowsTest`, `DsePreflightTest` and the tests that loop over the modes, which run `DSE_5_1` too without edits
  (`CassandraAuthorizerDseRowsTest`, `DseSchemaLoadTest`, `MigrationCoordinatorTest`, `DseCommitLogReplayTest`,
  `LegacyLZ4FramingTest`, `DseHandshakeTest`); in-JVM `dsecompat/Dse6ModeSmokeTest` unchanged and green; checkstyle,
  checkstyle-test, `ant rat-check`. `Dse6StartupChecksTest` gains one `DSE_5_1` case beside the DSE 6 ones and its class
  javadoc names it, which 9.1's 1.2 allows; its DSE 6 tests are unchanged, and its
  `theLostNodeSilenceIsCheckedInBothModes`, which loops over the modes, now runs `DSE_5_1` too. After the restack the
  same gate is green on the patch branch, `Dse6StartupChecksTest.theFilesDseWroteAreNotFlagged` fixed for P27's
  fixtures; on the integration branch the restack's port, `46b5ec446b`, ran the tests its commit message lists, green,
  `DseCompatTest` (14) and `Dse6StartupChecksTest` (38) among them. A flaky test, untouched by the restack:
  `DsePaxosRowsTest.unknownDseVersionIsRefusedInNone`, of this gate, failed once in a batch run of the restack's gates
  (the run that failed is not recorded), with a `NoSuchElementException`, and passed standalone three times (noted here,
  since the plan keeps no list of flaky tests).
* Outside `DSE_5_1`: one text in every mode: the unknown value of `internode_compatibility_mode` reads "expected NONE,
  DSE_6 or DSE_5_1" (before, "expected NONE or DSE_6"), and the one assertion of `InternodeCompatibilityModeTest` on it
  is updated; keeping the old text would be wrong. Every other check and text of `NONE` and `DSE_6` is unchanged.
* Deviations from the entry as planned (each folded in above): (1) the refusal of a table's compressor at start is the
  new class `schema/Dse51Compressors`, called from `CassandraDaemon` and the in-JVM `Instance`, with the new in-JVM
  `Dse51CompressorsStartupTest`; (2) a client gets `big` selected with an INFO line instead of a refusal, since it
  cannot set the format; (3) the unknown-value text changes in every mode, so the patch is not "none" outside
  `DSE_5_1`; (4) `CompatStatus`, `NodeProbe` and `MessagingServiceMBeanImpl` are unchanged, only the MBean's javadoc
  changes, and `DatabaseDescriptorTest` is unchanged, the tool and client paths having their own test classes; (5)
  `StartupChecks.checkDsePeersWithoutFlag` (P29's file by this plan) names the mode, and `Dse6StartupChecksTest`, which
  the gate said is unchanged, gains `dse51IsRefusedWhileTheMarkerExists`; (6) `CassandraRelevantProperties` (a javadoc)
  and `conf/cassandra_latest.yaml` change too.
* Carried forward: to P29, the advice of the compressor refusal, which must name a working remedy once the 5.1 marker
  and record refuse a start without the mode, and to P34 the same advice again, once a start without the mode writes
  `nb` where the rollback needs `me`; to P31, the refusal at DDL and schema-apply time of a table compressor DSE 5.1
  cannot read; to P29, P31 and P34, the texts of the mode that P28 wrote and each of them makes false (their entries).
* Size: M; ~600 production, ~900 test lines planned; as opened 586 production and configuration lines and 1 307 test
  lines (the three new test classes of the mode and the two of the compressors); 1 449 test lines after the restack (the
  sixth commit adds 142 and removes 2).

#### P29 — DSE 5.1 compatibility: startup checks, upgrade marker, commit log, hints and transaction logs

* Base: P28.
* Status: opened (decision 3ei), draft PR #113 (`HCD-608: [P29] DSE 5.1 compatibility: startup checks, upgrade marker,
  commit log, hints and transaction logs`, label `dse6-split`), branch `dse51/p29-startup-disk` at `c5decbcd2f` (three
  commits: the commit of the review, rebased unchanged as `71e538988a`, a test-only commit on P27's fixtures,
  `bef4734878`, and the commit of decision 3ek, 2026-11-07, below) on `dse51/p28-mode-peer-identity` at `b8f9e486ea`;
  six review rounds, three on the second commit and four on the third. Before the restack: `f1ffccfcd8` (one commit) on
  P28 at `d9b82a302f`. Ported to the integration branch as `28fb442eea` on `dse-to-cc5-split-fixes` and
  `dse-to-cc5-integration`, built on the integration branch at `62c5462355`; the second commit, with the restack's other
  test commits, as `46b5ec446b` on both, built on the integration branch at `9bb2c2c306`; the third, with the commits of
  3ek of P31 and P33, as `b771bc4cd0` on both, built on the integration branch at `597ba37c07`. 37 files, +2 817/−228;
  production and configuration 18 files, +646/−219 (17 files, +650/−218 before the third commit; unchanged by the
  restack on P27); the second commit 8 files, +513/−75; the third 6 files, +168/−67. The entry describes the patch as
  written; the points where it departs from the entry as planned are listed under "Deviations" below. The patch was
  written before P27's capture existed, so its tests generated the DSE 5.1.51 artefacts they needed; the second commit
  checks each generated artefact against the captured one, or replaces it (below).
* Production:
  * `service/StartupChecks.java`: `checkDse6Artefacts` runs in `DSE_5_1` too, with the rules of the mode
    (`isSSTableWrittenWithoutDse51Mode`, `isCommitLogSegmentWrittenWithoutDse51Mode`): it refuses `bti` sstables, any
    format but `big`, big versions newer than `oa` (`DSE_51_MODE_MAX_BIG_VERSION`; P34 tightens it to `me`),
    non-numeric generations and commit log segments above version 7 (DSE 6's 680 included), the refusal naming the
    mode; its post action writes the 5.1 marker. `checkDsePeersWithoutFlag` refuses a start with `NONE` while the 5.1
    marker or record exists, checked after the DSE 6 files and only when none of them is found; a start in `DSE_5_1`
    is not refused by its own files, and a start in `DSE_6` reads neither here (9.7, item 17; P31 refuses it on them,
    item 16). `checkDse6SaiVersionPin` changes in its javadoc only (the check does nothing in `DSE_5_1`, which has no
    SAI, Q64.23 item 2). `checkDse6Ec2NamingScheme` applies to `DSE_5_1`, naming DSE 5.1 (5.1.51 has only the legacy EC2
    names, Q64.17 item 3). `loadDsePeersRecord`: its refusal names the record of the mode.
  * `service/DseUpgradeMarker.java` and `service/DsePeersRecord.java`: the marker and the record of the upgrade from
    DSE 5.1 are files of their own, `<metadata_directory>/dse51-upgrade-in-progress` and
    `<metadata_directory>/dse51-peers-seen`, their content naming DSE 5.1, with methods taking the mode beside the
    existing ones, which stay those of the DSE 6 files. Nothing maintains the 5.1 record yet (the record is maintained
    only while `DseCompat.enabled()`, false in `DSE_5_1` until P31); only the check of a start with `NONE` reads it.
    The DSE 6 files and their bytes are unchanged (`theRecordWrittenInDse6ModeHasTheseBytes` pins them).
  * `service/Dse6SaiVersionPin.java`: the javadoc of the skip; the MBean's `getDseSaiVersionPin` stays DSE 6 only.
  * `db/commitlog/CommitLog.java`: in `DSE_5_1` the move-aside of a replayed segment takes version 6, DSE 5.1's, as
    `DSE_6` takes 680 (Q64.26); the replay of a `system.local` or `system.peers` mutation naming a DSE column is P30's
    (Q66.1).
  * `hints/HintsCatalog.java` (its javadoc only: DSE 5.1's hints files are plain version 1, without DSE 6's prefix, and
    load as this software's, so nothing converts them, Q64.27; each hint is decoded at 10, 11 in `DSE_5_1` mode from
    P38) and `hints/HintsDispatcher.java` (the WARN of hints a DSE node did not acknowledge has a DSE 5.1 text,
    `unacknowledgedHintsWarning`, Q64.28; not reachable before P31, since no hint reaches a DSE 5.1 node before it).
  * `config/DatabaseDescriptor.java`: `isDseSSTableOutput()` and `isDse51SSTableOutput()`, for the node and for tools
    alike, from the requested mode (the field `dse6SSTableOutput` becomes `sstableOutputMode`); the call sites of
    `isDse6SSTableOutput()` in `LogFile`, `LogRecord` and `MetadataCollector` take `DSE_5_1` through them.
  * `db/lifecycle/DseTransactionLogs.java`, `LogFile.java` and `LogRecord.java`: in `DSE_5_1` the logs are named and
    their remove records written as in `DSE_6` (`isDse6RemoveRecord`, which now serves both, is renamed
    `isDseRemoveRecord`), typed from `DSE_51_OPERATION_TYPES`, the 20 types DSE 5.1.51 knows, DSE 6's without `restore`
    (Q64.10 items 3 and 4); a log's name starts with the version the node writes (`nb_txn_<type>_<id>.log`; `oa` for
    tools; `me` from P34), two characters DSE 5.1.51 does not read (Q64.10 item 1). As DSE 5.1.51's own `LogRecord`
    and `LogFile` write and read them (read on `dse-me-writer-sources`): a record names the sstable by its path without
    the trailing component separator `-` (`recordPath`), where this software writes a URI with it; the update time of a
    remove record is written as the files give it, in milliseconds, since DSE 5.1 compares it exactly with the files'
    times and wrote milliseconds on the Java 8 of P27's capture (the third commit, decision 3ek, 9.7's item 19; before
    it the time was cut to the second by `removeRecordTime`, now removed, P29 having taken the times as read on Java 8
    at a second's resolution; the javadoc of `DseTransactionLogs` names the caveat of JDK-8177809, 9.7's item 55); and
    at start the files of such a record are found by its URI (`uriOfRecordPath`, in `LogFile.verify`), so that a log DSE
    5.1 left, or one the mode wrote, is checked against its files as this software's own logs are. Without the mode such
    records are not matched to their files, as before the patch, and their log is completed without the check of the
    update time, unless its last record is corrupt.
  * `io/sstable/metadata/MetadataCollector.java`: the 114-bucket cell-count histogram in `DSE_5_1` too (Q64.8 item 3).
  * `hints/HintsDescriptor.java` (the third commit, decision 3ek, 9.7's item 23): `loadStatsComponent` catches
    `NoSuchFileException`, which `Files.newInputStream` throws for an absent file, as it catches the
    `FileNotFoundException` it never gets, so that a hints file without its `-Statistics.hints` companion is loaded and
    dispatched with the WARN `Cannot find stats component …` in place of the ERROR `Cannot read stats component …` with
    a stack trace, in every mode; the statistics only feed metrics.
  * `schema/Dse51Compressors.java` (carried forward from P28): the advice of the refusal of a table compressor DSE 5.1
    cannot read now starts the node without the mode with
    `-Dcassandra.internode_compatibility_mode.ignore_dse_peers=true` (the 5.1 marker the node wrote at its start in the
    mode refuses that start otherwise), keeping `storage_compatibility_mode: HCD_1`, `sstable.selected_format: big` and
    `uuid_sstable_identifiers_enabled: false`, then has the compression of the tables named changed, their sstables
    rewritten (`nodetool upgradesstables -a`) and the node started in the mode again without the property (P34 changes
    it again).
  * The texts of the mode that P28 wrote and this patch makes false, per 1.8: the comment of
    `internode_compatibility_mode` (`conf/cassandra.yaml`, `conf/cassandra_latest.yaml`), the javadoc of
    `Config.internode_compatibility_mode`, the class javadoc of `InternodeCompatibilityMode` and the javadoc of
    `DatabaseDescriptor.applyInternodeCompatibilityMode` no longer say the mode only checks the settings; they name the
    5.1 marker, the files a start in the mode refuses, the move-aside of replayed segments, and the transaction logs and
    statistics written as DSE 5.1 reads them.
* Texts: the DSE 6 texts this patch extends name the mode or DSE 5.1 (the refusal of the artefacts, the INFO, WARN and
  ERROR of the marker, the WARN of the EC2 names, the WARN of a replayed segment), and every one of them comes out byte
  for byte the same in `DSE_6`; new are the content of the 5.1 marker, the header of the 5.1 record, and the refusals of
  a `NONE` start on the 5.1 marker and record, whose remedies name `DSE_5_1`, the removal of the file and the override
  property, without the DSE 6 record's "the record empties itself", since nothing maintains the 5.1 record before P31.
  Not reachable before P31: the WARN of unacknowledged hints and the texts of the 5.1 record (the ERROR of an entry that
  is not an address with port, the INFO of the peers on record, the ERROR of a failed write and the refusal of an
  unreadable record); the texts of the 5.1 record get their tests in P31, while the text of the hints WARN is pinned
  here (`DseHintsAcknowledgementTest.theWarningNamesTheDseReleaseOfTheMode`), its dispatch path in P31. New too, at
  DEBUG: "Found a log record ... with updateTime based on the stats file, as DSE 5.1, and this software in DSE 5.1
  compatibility mode, write it", DSE 6's DEBUG line now naming the source.
* Tests: new `service/Dse51StartupChecksTest` (the rules of the mode, the 5.1 marker, the refusals of a `NONE` start,
  the override, the EC2 WARN), new `db/lifecycle/LogTransactionDse51Test` (every test of `LogTransactionTest` in
  `DSE_5_1` on big sstables, and the layout of their records), new in-JVM `dsecompat/Dse51ModeSmokeTest` (a cluster of
  HCD 2.0 nodes in `DSE_5_1` mode starts, writes, flushes and restarts, its own segments not moved aside at the
  restart; its later methods come with P31, P33 and P34); `DSE_5_1` cases in `service/DsePeersRecordTest` (the
  `DSE_6` bytes unchanged), `db/commitlog/DseReplayedSegmentTest`, `dsecompat/DseCommitLogReplayTest`,
  `hints/DseHintsFileTest`, `hints/DseHintsContentTest`, `hints/DseHintsAcknowledgementTest`,
  `db/lifecycle/DseTransactionLogsTest`, `io/sstable/metadata/MetadataCollectorDse6Test`,
  `service/Dse6SaiVersionPinTest` (the skip), P28's `config/Dse51ModeConfigTest`, `config/Dse51ModeToolTest`,
  `config/Dse51ModeClientTest` and `schema/Dse51CompressorsTest` (the advice), and in-JVM
  `dsecompat/Dse51CompressorsStartupTest` (`theAdviceOfTheRefusalLeadsBackToTheMode`: the state after the refusal,
  the 5.1 marker present and a table compressed with Zstd, reproduced, since an in-JVM instance cannot start again
  after a failed start; the refusal of a start without the mode and without the override is in
  `Dse51StartupChecksTest`); `dsecompat/DseFixtures` gains `writeDse51HintsFile` and `mutation40`. The DSE 6 tests and
  their helpers are unchanged; the 5.1 cases have helpers of their own beside them. Of the 2 065 test lines (1 625
  before the restack), 727 are in the three new test classes (691 before).
* Tests on P27's fixtures (the second commit, at the restack on P27): the tests were written before the capture and
  generated the artefacts they needed at run time, in the Apache Cassandra 3.x layout DSE 5.1.51 writes by its source,
  with no DSE-specific bytes invented and no file kept as test data. The second commit checks each generated artefact
  against the captured one, or replaces it (new helpers: `Dse51Fixtures.fixtureSchema()` and
  `DseFixtures.fixtureSchema(UUID)`, the DSE 6 one unchanged in output):
  * transaction logs (`DseTransactionLogsTest`): `theRecordsOfTheLogsDse51WroteAreTheOnesBuiltHere`, the builder of the
    records (`dse51Record`) gives both captured logs line for line, checksums included, and this software parses each as
    a valid record; it pinned both facts of 9.7's item 19, the captured millisecond times and the cut the mode wrote,
    and since the third commit checks the captured logs only, never skipped (the records the mode writes are checked by
    the new `theRemoveRecordsTheModeWritesCarryTheCapturedTimes`, decision 3ek, below). The three tests on a generated
    log (`aCommittedLogAsDse51WritesItIsCompletedInDse51Mode`,
    `aLogAsDse51WritesItWhoseFilesChangedStopsTheStartInDse51Mode` and
    `aLogAsDse51WritesItIsCompletedUncheckedInTheOtherModes`) are replaced by the same tests on the captured committed
    log (`aCommittedLogDse51WroteIsCompletedInDse51Mode`, `aLogDse51WroteWhoseFilesChangedStopsTheStartInDse51Mode` and
    `aLogDse51WroteIsCompletedUncheckedInTheOtherModes`), moved into a test directory as P27's `README.md` says (paths
    rewritten, checksums computed again, update times kept), the input files given the record's millisecond times, the
    statistics file the newest; with the data file the newest the log is completed
    (`aCommittedLogDse51WroteWhoseDataFileIsTheNewestIsCompletedInDse51Mode`), with it a second newer than the record
    the start is refused (`aCommittedLogDse51WroteWhoseDataFileIsNewerThanTheRecordStopsTheStartInDse51Mode`); the
    refusals name the record, and the other modes complete the log unchecked, files changed or not. New:
    `aLogDse51LeftWhileItsCompactionRanIsRolledBackInEveryMode`, the in-progress log rolled back in every mode, the
    output deleted, the input kept. Still generated: the logs the mode writes
    (`startOnACommittedMajorCompactionWrittenInDse51`), this software's own, checked against the builder, itself now
    checked against the capture;
  * commit log (`DseCommitLogReplayTest`): `theHeaderOfTheSegmentsDse51WroteIsTheOneBuiltHere`, the version-6 header
    built byte by byte is the first 20 bytes of the three captured segments, read as version 6, messaging version 10;
    `segmentVersion6MapsToMessagingVersion10` uses a captured name. Still generated:
    `dse51ModeReplaysADse51SegmentAndMovesItAside` and `noneModeKeepsADse51SegmentWithUnknownTableMutations`, since the
    captured segments hold the persister's writes to `system.local` and `system.peers`, whose DSE columns stop their
    replay before P30 (P30 moves the first to the captured active segment);
  * hints (`DseHintsFileTest`, `DseHintsContentTest`): `theHintsFileDse51WroteIsTheOneGeneratedAndIsLoadedInEveryMode`,
    `writeDse51HintsFile` gives the captured file byte for byte for its host id, timestamp and 203 hints, and the
    captured file, alone, is loaded by the catalog in every mode and left as it is;
    `theHintsDse51WroteAreReadAsTheDispatcherReadsThemAndGiveBackTheFixtureRows`, its hints, read at messaging version
    10 as the dispatcher reads them, give back the fixture data set. Still generated:
    `dse51HintsFileIsLoadedAsAHintsFileOfThisSoftwareInEveryMode` and
    `theHintsOfADse51FileAreReadAsTheDispatcherReadsThem`, for the `.crc32` and `-Statistics.hints` companions, which
    the capture (a file copied while open) does not show; without its statistics companion the captured file logged an
    ERROR at each load, which the test pinned until the third commit, and logs the WARN since, with no ERROR, in every
    mode (9.7, item 23, decision 3ek, below);
  * startup checks (`Dse51StartupChecksTest`): new `theFilesDse51WroteAreNotFlagged`, no file name of the 5.1.51
    fixtures (sstables, segments) taken for one written without the mode, the same names as trie sstables or DSE 6
    segments taken (a positive control); the other cases, and the 5.1 cases of `DseReplayedSegmentTest`, use file names
    only, as before;
  * histograms (`MetadataCollectorDse6Test`): `theCellCountHistogramHasDsesBucketsInDse51Mode`, the 34 sstables DSE
    5.1.51 wrote among the fixtures have the 114-bucket cell count histogram and the 150-bucket partition size one that
    the mode writes.
* Implements: analysis section 1, rows P02 (transaction logs, histograms), P05, P08, P09; section 2, the rollback
  items for transaction logs; Q64.7, Q64.8, Q64.10 (item 2 corrected, below), Q64.13, Q64.17, Q64.23, Q64.26, Q64.27,
  Q64.28.
* Waits on: the owner's choice of 9.7's item 55 (the Java 8 builds without the fix of JDK-8177809), raised by the third
  commit, which is recommended without a change to the patch. The owner decided 9.7's items 17, 19 and 23 as the plan
  recommends (decision 3ek, 2026-11-07): item 17 keeps the patch as it is, items 19 and 23 change it, applied in the
  third commit (below). The restack on P27 is done (2026-11-06).
* Gate as run, green on the patch branch after the restack (JDK 17; the PR body's table): `Dse51StartupChecksTest` (14),
  `LogTransactionDse51Test` (50), in-JVM `Dse51ModeSmokeTest` (1); with their `DSE_5_1` cases `DsePeersRecordTest` (17),
  `DseReplayedSegmentTest` (12), `DseCommitLogReplayTest` (23), `DseHintsFileTest` (11), `DseHintsContentTest` (5),
  `DseHintsAcknowledgementTest` (9), `DseTransactionLogsTest` (25), `MetadataCollectorDse6Test` (4),
  `Dse6SaiVersionPinTest` (21), `Dse51CompressorsTest` (6), `Dse51ModeConfigTest` (12), `Dse51ModeToolTest` (1),
  `Dse51ModeClientTest` (1), in-JVM `Dse51CompressorsStartupTest` (3); unchanged here, `Dse6StartupChecksTest` (38;
  fixed for P27's fixtures in P28), `DseFixturesTest` (35), `DseCompatTest` (14), `StartupChecksTest` (15),
  `HintsCatalogTest` (5), `LogTransactionTest` (49), `DseHintsConversionTest` (63), `DsePeersRecordDrainTest` (1),
  `InternodeCompatibilityModeTest` (21), `InternodeCompatibilityModeToolTest` (1), `BatchCommitLogTest` (1 440) and
  `GroupCommitLogTest` (1 332), the concrete classes of `CommitLogTest` (6 skipped each, as on the base), in-JVM
  `dsecompat/Dse6RollbackArtefactsTest` (1) and `dsecompat/Dse6ModeSmokeTest` (2); checkstyle, checkstyle-test, `ant
  rat-check`. Before the restack, `Dse51StartupChecksTest` (13), `DseCommitLogReplayTest` (22), `DseHintsFileTest` (10),
  `DseHintsContentTest` (4) and `DseTransactionLogsTest` (21), with no run reported on the integration branch; there,
  the restack's port, `46b5ec446b`, ran the tests its commit message lists, green, this patch's test classes on the
  fixtures among them. The third commit (3ek), on the patch branch: `DseTransactionLogsTest` (26),
  `LogTransactionDse51Test` (50), `LogTransactionTest` (49), `DseHintsFileTest` (12), `HintsDescriptorTest` (11), all
  green, checkstyle clean; on the integration branch, `b771bc4cd0` ran the tests its commit message lists, green. The
  lab check of the first start on a 5.1.51 node is in P30's gate, since that start reads `system.local` (fact 0.6).
* Outside `DSE_5_1`: `DSE_6` unchanged: every text refactored to name the source comes out byte for byte the same (the
  existing DSE 6 tests pin them), and a `DSE_6` start reads neither 5.1 file here (P31 refuses it on them, 9.7, item
  16). In every mode, since the third commit, a hints file without its `-Statistics.hints` companion (one whose writer
  was killed before the companion was written) is loaded and dispatched with the WARN `Cannot find stats component …`,
  no longer the ERROR `Cannot read stats component …` with a stack trace, at each load and dispatch: the exception to
  9.1's 1.2 the owner granted (3ek; 9.7, item 23), recorded in the PR body. In `NONE` a start is also refused while
  `dse51-upgrade-in-progress` or `dse51-peers-seen` exists, files that only `DSE_5_1` writes, so a node that never ran
  in `DSE_5_1` sees no change but two more file-existence checks at start, with no log line (9.1's 1.2); the DSE 6
  refusal and its texts are unchanged. After the flag drop a transaction log written in `DSE_5_1` is completed without
  the check of its update times, unless its last record is corrupt, as any log naming plain paths was before (9.2.5); a
  drained node normally leaves none, and the runbook checks for such files before the flag drop. Offline tools with a
  `DSE_5_1` configuration write the transaction logs and the 114-bucket histogram of the mode (they inherited its other
  on-disk checks in P28).
* Deviations from the entry as planned (each folded in above): (1) big sstables are accepted up to `oa`, not `me`, until
  P34: before P34 the node writes `nb` in the mode and offline tools `oa`, so refusing them would refuse the node's own
  files and advise a snapshot restore; P34 tightens `DSE_51_MODE_MAX_BIG_VERSION` to `me` and updates the `nb` assertion
  of `Dse51ModeSmokeTest`; (2) the 5.1 marker and record are files of their own (`dse51-upgrade-in-progress`,
  `dse51-peers-seen`), their content naming DSE 5.1, rather than a source field in the DSE 6 ones: an empty or partial
  marker, whose existence alone counts, could not carry a field, and a field would change the DSE 6 bytes; P35 and P37
  read the two new names; (3) a transaction log's name starts with the version written (`nb`), not `me`: DSE 5.1 ignores
  those two characters; (4) beyond "the remove record rule checked against 5.1's", the transaction log records change in
  three more ways: the record path without the trailing `-`, the remove-record times as DSE 5.1 writes them (it compares
  them exactly; cut to the second until the third commit, written in milliseconds since, as the files give them, 9.7's
  item 19) and the lookup of a record's files by its URI at start. Reading the 5.1.51 source showed all three are
  needed, and that A64 Q64.10 item 2 is wrong on the path: it gives "absolute path of the sstable base name, followed by
  the component separator `-`", while 5.1.51 writes the path without the separator (CASSANDRA-13294) and adds it back on
  read (the answer file is not edited; the correction is recorded here, in section 9's introduction and in 9.2.6); (5)
  files not in the entry: `dsecompat/DseFixtures` (two helpers), `hints/DseHintsContentTest`,
  `hints/DseHintsAcknowledgementTest`, the three `config/Dse51Mode*Test` classes of P28, the new
  `db/lifecycle/LogTransactionDse51Test`, and `config/Config.java`, whose javadoc the entry named among the texts but
  not among its files; (6) `Dse6SaiVersionPin`, `checkDse6SaiVersionPin` and `HintsCatalog` change in their javadocs
  only: the DSE 6 gate already skips a `DSE_5_1` node, and nothing needs to convert a 5.1 hints file; (7) the in-JVM
  remedy test does not restart a node after its refused start, which an in-JVM instance cannot do (the next start reuses
  the half-started instance, and stopping it first ended the test JVM): it reproduces the state after the refusal, and
  the refusal itself is tested in `Dse51StartupChecksTest`. The PR body numbers its deviations 1 to 9: its 1 to 4 are
  (1) to (4) here, its 8 is (5) (without `LogTransactionDse51Test`), its 9 is (7), its 5 and 6 are 9.7's items 16 and
  17, and its 7, the DSE 6 tests and their helpers unchanged, is under Tests above.
* Decided (3ek; 9.7): item 16, a `DSE_6` start refused on the 5.1 files, in P31, not here (P31's entry); item 17, the
  WARN of the override left as it is; item 19, the remove-record time written as the files give it; item 23, the fix of
  the ERROR in this patch, in every mode, the exception to 9.1's 1.2 granted.
* Decided (3ek), applied in the third commit (9.7's table; 2026-11-07, four review rounds): (1) item 19:
  `DseTransactionLogs.removeRecordTime` is removed, and the remove record in `DSE_5_1` carries the update time as the
  files give it, in milliseconds, as DSE 5.1.51 wrote it in the capture; the javadocs of `DseTransactionLogs` and
  `LogRecord`, and deviation (4) above, follow. One point differs from the table: the check of the millisecond times is
  the new `DseTransactionLogsTest.theRemoveRecordsTheModeWritesCarryTheCapturedTimes` (the record the mode writes for
  files carrying each captured time carries it, with the path and the number of files), and
  `theRecordsOfTheLogsDse51WroteAreTheOnesBuiltHere`, named by the table, now checks the captured logs only, never
  skipped; the DSE 5.1 start tests run with a statistics file time off a whole second; `LogTransactionDse51Test`
  follows. The table's condition ("unless the review finds a Java 8 update that DSE 5.1.51 supports and that reads file
  times at a second's resolution") is met by every Java 8 build without the fix of JDK-8177809 on Linux; the commit
  keeps milliseconds and the point goes to the owner as 9.7's item 55; (2) item 23: `HintsDescriptor.loadStatsComponent`
  catches `NoSuchFileException` as an absent companion, and logs the intended WARN, in every mode ("Outside `DSE_5_1`"
  above), the exception to 9.1's 1.2 recorded in the PR body; tests: `DseHintsFileTest`, P27's captured file loaded with
  the WARN and no ERROR in every mode, with empty statistics (the pin of the ERROR replaced), and the new
  `aHintsFileOfThisSoftwareWithoutItsStatisticsIsLoadedWithAWarningWithNone` (a file of one hint: its statistics read
  with the companion, the WARN and empty statistics without it); `HintsDescriptorTest` unchanged; the runbook note that
  the line is harmless (9.5). P30 to P34 restacked (their entries).
* Carried forward: to P31, the 5.1 record, which P31 feeds, making the texts of the record and the WARN of
  unacknowledged hints reachable, with their tests, and the refusal of a `DSE_6` start on the 5.1 files, decided by 3ek
  (9.7, item 16) and applied in P31's second commit; to the runbook, the note that the hints WARN is harmless (9.5) and,
  if the owner takes 9.7's item 55 as recommended, the Java 8 requirement for the DSE 5.1 nodes; to P34, the limit `me`
  of `DSE_51_MODE_MAX_BIG_VERSION`, the `nb` assertion of `Dse51ModeSmokeTest`, the texts that name `oa` as the newest
  big version a start accepts, and the advice of the compressor refusal again; to P35 and P37, the names
  `dse51-upgrade-in-progress` and `dse51-peers-seen`. The generated artefacts it carried to P27 are checked against the
  captured ones, or replaced by them, since the restack (above).
* Size: M; ~500 production, ~1 000 test lines planned; as opened 650 production and configuration lines and 1 625 test
  lines (9.3); 2 065 test lines after the restack, counted on the patch's diff against its base (the second commit adds
  513 and removes 75, partly lines of the first); 646 production and configuration lines and 2 171 test lines after the
  third commit (3ek), counted the same way.

#### P30 — DSE 5.1 compatibility: `system.local` and `system.peers` written by DSE 5.1

* Base: P29. The sibling of P04 the analysis calls for; P04 is not changed. Restacked with P28 and P29 on P27
  (2026-11-06; 9.3).
* Status: opened (decision 3ei), draft PR #115 (`HCD-608: [P30] DSE 5.1 compatibility: system.local and system.peers
  written by DSE 5.1`, label `dse6-split`), branch `dse51/p30-system-tables` at `c7c57bbdb1` (two commits: the commit of
  the review, `17a28c284b`, and a test-only commit on P27's fixtures) on `dse51/p29-startup-disk` at `c5decbcd2f`; ten
  review rounds, and three on the second commit. Restacked (2026-11-07) on P29's commit of decision 3ek: both commits
  rebased without conflicts and unchanged; rerun on the head, green: `Dse51SystemTablesTest` (29),
  `SerializationHeaderTest` (7), `DseCommitLogReplayTest` (28), `Dse51StartupChecksTest` (16), and P29's
  `DseTransactionLogsTest` (26) and `DseHintsFileTest` (12). Before that restack: `2666543dd1` on P29 at `bef4734878`,
  the commit of the review rebased as `d9e96453df` with a conflict in the class javadoc of `DseCommitLogReplayTest`
  resolved. Before the restack on P27: `1df79b6138` (one commit) on P29 at `f1ffccfcd8`. Ported to the integration
  branch as `79f8458d4f` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on the integration branch at
  `8e4dd6257c`; the second commit and the resolved javadoc, with the restack's other test commits, as `46b5ec446b` on
  both, built on the integration branch at `9bb2c2c306`. 14 files, +3 267/−24; production 8 files, +836/−3, unchanged by
  the restack; the second commit 3 files, +744/−66. The entry describes the patch as written; the points where it
  departs from the entry as planned are listed under "Deviations" below, and two of them waited on the owner's sign-off,
  given by decision 3ek (9.7, items 21 and 22). The patch was written before the restack, so its tests generated the DSE
  5.1 artefacts they needed; the second commit adds the captured ones (below).
* Production:
  * A new `db/Dse51SystemTables.java`: the five names and types, `workload` text, `workloads` a frozen set of text,
    `graph` boolean, `dse_version` text, `server_id` text (Q64.15 item 1 and Q66.1 item 4 give a non-frozen set; P27's
    `sstablemetadata` dumps show `FrozenType(SetType(UTF8Type))` in the headers of both tables, and the patch takes the
    frozen set); `hasDse51Columns` and `isDse51Column`; `readsStoredDse51Columns(metadata, version)`, the gate of the
    replay: true in `DSE_5_1`, at messaging version 10 (that of DSE 5.1's version-6 segments), for those two tables
    only, which are local, so no peer sends them and no hint or batch holds them; `dse51ColumnsOf(update)`, the columns
    the replay counts; `withDse51Columns(metadata)`, DSE 5.1's definition of a table, with the same id;
    `partitions(sstable, metadata)`, a sequential read of a big sstable through its open reader that changes none of its
    files; `loadOrReadAtStart()`, `stored()`, `deleteRecordOfAnEarlierUpgrade()` and the record of the values (below).
    `stored()` returns the values as `StoredColumns`, whose `nodeWorkloads()` gives P04's `DseNodeWorkloads`, unchanged;
    `server_id` is not kept.
  * In every mode, the sstables: `db/SystemKeyspace.java` makes `Local` and `LegacyPeers` record the five as dropped
    system columns, dropped after any timestamp, as `system.local` already records 3.x's `thrift_version`, through a new
    `TableMetadata.Builder.recordDeprecatedSystemColumns(Map)` (`schema/TableMetadata.java`). The sstables of both
    tables are then read through the existing dropped-column path of `SerializationHeader.Component.toHeader` and
    `DeserializationHelper`, the cells of the five skipped: the rows outlive the flag until a compaction rewrites them,
    and before the patch such a header threw `UnknownColumnException` (fact 0.6). This part is required (Q66.1): a
    flushed sstable names a DSE column only if a row of its memtable wrote it, but a 5.1.51 compaction builds the header
    from the table definition (`SerializationHeader.make`), not from the input headers, so every compacted sstable of
    these tables names all five; P27's capture confirms both headers.
  * In `DSE_5_1` only, the replay of the commit log: `db/SerializationHeader.java` (a comment in `toHeader`;
    `deserializeForMessaging` passes `readsStoredDse51Columns` to `Columns.deserialize`, as it passes P26's
    `translatesStored`), `db/Columns.java` (an overload of `Serializer.deserialize` with `storedByDse51`: a dropped
    column that is one of the five is refused as an unknown column unless the flag is set) and
    `db/commitlog/CommitLogReader.java` (one INFO line per segment counting the mutations handed to the replay that name
    the five). So a `system.local` or `system.peers` mutation of a DSE 5.1 segment is applied without the five values
    and the replay goes on; a mutation naming another unknown column still stops the start, and without the mode such a
    mutation fails the replay as before ("Unexpected error deserializing mutation", unless
    `cassandra.commitlog.ignorereplayerrors` is set). DSE's persister writes the five with plain inserts through the
    commit log, never a null, for the local node and every live peer; after a drain at most the last segment, often
    none, holds such a write (Q66.1 item 5, MEDIUM), and a node stopped without a drain can hold several.
  * In `DSE_5_1` only, the values at start: `service/CassandraDaemon.java` and the in-JVM
    `test/distributed/org/apache/cassandra/distributed/impl/Instance.java` (a test-tree file, counted with the tests)
    call `loadOrReadAtStart()` after the startup checks and before `persistLocalMetadata`, the first write of this
    software to `system.local`, whose flush can start a compaction of that table that rewrites the rows without the
    values; a `StartupException` from it stops the start. At the first start in the mode it reads `workloads`,
    `workload`, `graph` and `dse_version` for the node's own row and every peer from the live sstables of both tables,
    referenced during the read and merged as a read merges them (newest value, partition and row deletions, TTLs), and
    writes them to `<metadata_directory>/dse51-system-columns`: a header line, then one line per row, tab-separated
    fields (node, `dse_version`, `workload`, `graph`, `workloads`; `-` when absent), written to a temporary file,
    synced, moved atomically, the directory synced. The later starts load the values from that record, since by then a
    compaction of this software may have rewritten some of those sstables without them. A record that cannot be read is
    renamed aside (`.unreadable-<millis>`) with a WARN, and the values are read again and recorded; a record that cannot
    be renamed aside or written, and a value the record cannot hold (empty, `-`, or holding a tab, a line break or a
    comma; DSE writes none), are an ERROR each; an sstable that cannot be read is a WARN, and nothing is recorded, so
    that the next start, the cause removed, reads again (a `CorruptSSTableException` or an `FSError` also goes to
    `disk_failure_policy`, whose `cassandra.yaml` default `stop` stops the start); a partition whose values cannot be
    decoded is a WARN and is left out, also of the record. Values only the commit log holds (the persister's writes
    after the last flush, when DSE 5.1 was stopped without a drain) are not captured, since the replay skips them; for
    the live peers P32 and P33 have gossip.
  * `service/StartupChecks.java`, the post action of `checkDse6Artefacts` in `DSE_5_1`: when the 5.1 marker does not
    exist yet (a new upgrade), it first deletes the record of an earlier upgrade; when that record cannot be deleted, it
    does not write the marker, and the start is refused, so that the next start tries again. The `DSE_6` and `NONE`
    lines are unchanged; the ERROR of a 5.1 marker that cannot be written gains, in `DSE_5_1` only, a sentence about the
    record.
  * The texts of the mode (the comment of `internode_compatibility_mode` in `conf/cassandra.yaml`, `Config`,
    `InternodeCompatibilityMode`) are unchanged (1.8): they do not claim to list everything the mode does, and nothing
    in them becomes false.
* Texts, all new and in `DSE_5_1` only; the log lines start with "DSE 5.1 compatibility mode:": the INFO of the replay,
  one per segment (the mutations of `system.local` or `system.peers` naming the five, counted, those not yet in an
  sstable replayed without the values of those columns, read as dropped columns); at start, a summary INFO (the four
  values read from the sstables or loaded from the record, and the rows holding one), an INFO per row (DEBUG when
  loaded), the INFO of the record written and of an earlier upgrade's record deleted; the WARNs of an sstable skipped,
  of a partition left out, of values not recorded because some could not be read, of an unreadable record renamed aside,
  and of a temporary file that cannot be deleted; the ERRORs of a record that can be neither read nor renamed aside, of
  values that cannot be recorded (the cause, or the value refused), and of an earlier upgrade's record that cannot be
  deleted; also new: its refusal (`StartupException`: "cannot start in DSE_5_1 compatibility mode: <record>, … cannot be
  deleted (the error is logged above); delete it by hand and start the node again"); the header line of the record; and
  the sentence the ERROR of a 5.1 marker that cannot be written gains ("Until it exists, every start also discards the
  record of the values of DSE 5.1's columns of system.local and system.peers"). The texts whose cause the operator
  removes advise a restart now, before any compaction of the two tables, or a start again once the file is deleted by
  hand. The PR body gives each text in full.
* Tests: new `db/Dse51SystemTablesTest` (25: the five and their types, both tables recording them as dropped, `DESCRIBE
  … WITH INTERNALS` listing them; a compacted `system.peers` sstable naming all five, a flushed one naming some, one
  naming none and a `system.local` one, read in every mode, the compacted one migrated to `peers_v2` with
  `release_version` copied by `SystemKeyspaceMigrator41.migratePeers`, unchanged; the values read merged, the local
  row's, an expired value not read; an unreadable sstable or value skipped with a WARN, a non-big sstable holding none,
  a corrupt sstable stopping the start under `disk_failure_policy: stop`, an `FSReadError` injected with Byteman; the
  start reading and recording in `DSE_5_1` only, the record read back as written, renamed aside when unreadable, the
  ERRORs of a record that cannot be renamed or written and of a value that cannot be recorded, the record of an earlier
  upgrade deleted, or refusing the start when it cannot be; a compaction of this software rewriting the rows without the
  values); `DSE_5_1` cases in `db/SerializationHeaderTest` (the five read as dropped for those two tables only, any
  other unknown column still refused, in every mode; an update naming one read in `DSE_5_1` only),
  `dsecompat/DseCommitLogReplayTest` (`dse51ModeReplaysThePersisterWritesWithoutTheColumnsDse51Adds`, with the INFO line
  and the flushed sstable after the replay; `theOtherModesFailTheReplayOfThePersisterWritesAsBefore`, without the INFO
  line; `dse51ModeStopsTheReplayOnAnotherUnknownColumnOfSystemPeers`, the JVM kill recorded) and
  `service/Dse51StartupChecksTest` (the record of an earlier upgrade deleted when the 5.1 marker is written, and the
  marker not written when it cannot be); in-JVM `dsecompat/Dse51ModeSmokeTest` (the record at the first start, its load
  at the restart, the ten rows of `system_schema.dropped_columns`). `db/SystemKeyspaceMigrator41Test` is unchanged: the
  migration is tested in `Dse51SystemTablesTest`, beside the generator it needs. Of the 2 431 test lines (1 738 before
  the restack), 1 519 are in the new test class (1 216 before).
* Tests on P27's fixtures (the second commit, at the restack on P27): the patch was written on P29 without P27, so its
  tests generated the artefacts with this software from DSE 5.1's definition of the tables (`withDse51Columns`), with no
  DSE-specific bytes invented, the captured artefacts having been checked locally on P27's branch with probes not
  committed. The second commit adds them, through `DseFixtures.dse51()`:
  * `Dse51SystemTablesTest.theFlushedSSTablesDse51WroteAreReadInEveryModeWithTheirValuesAndMigrated` and
    `theCompactedSSTablesDse51WroteAreReadInEveryModeWithTheirValuesAndMigrated` (new): node 1's `system.local` and
    `system.peers` sstables, copied into the test server's tables as `me` sstables of a new generation, each header the
    one the `sstablemetadata` dump prints for its source, every compacted one naming the five; read in every mode with
    the five skipped, both peers' rows as written (release `3.11.3.5151`); `read` gives `workloads [Cassandra]`,
    `workload Cassandra`, `graph false` and `dse_version 5.1.51` for the local row and both peers; `migratePeers` copies
    them to `peers_v2` with their release; the only unit test of `partitions()` on big `me` input, which this software
    cannot write before P34;
  * `Dse51SystemTablesTest.theSSTablesOfTheSearchAndGraphNodeHoldItsWorkloads` (new): its local row, flushed and
    compacted, `[Cassandra, Graph, Search]`, `Search` and `true`; its flushed peers sstable holds only a partition
    deletion of its own address, so no peer and no value;
  * `Dse51SystemTablesTest.theTypesOfTheFiveAreThoseOfTheHeadersDse51Wrote` (new): the types of
    `Dse51SystemTables.COLUMNS`, from which the generated sstables take their header, are those of the 40 occurrences of
    the five in the three dumps (`workloads` a frozen set);
  * `DseCommitLogReplayTest.dse51ModeReplaysADse51SegmentAndMovesItAside` (P29's, now on the capture): node 1's active
    segment replayed in `DSE_5_1`, the fixture data set read back, the INFO line counting 146 persister mutations, both
    peers' rows written, the server's own local row kept, the segment moved aside;
    `dse51ModeReplaysTheSegmentsOfAKilledDse51Node` (new): the killed node's two segments replayed in `DSE_5_1`, 166
    persister mutations counted, both segments moved aside;
    `theOtherModesStopTheReplayOfTheSegmentsOfAKilledDse51NodeAsBefore` (new): in `NONE` and `DSE_6` the replay stops as
    before, on `Unknown column dse_version during deserialization of system.local`, the JVM kill recorded, the segments
    kept. These replays first remove the truncation record of `system.peers` that a `TRUNCATE` of an earlier test
    leaves;
  * in-JVM `Dse51ModeSmokeTest.aNodeInTheModeStartsOnTheSystemSSTablesDse51Wrote` (new): a node in the mode, stopped,
    given the captured compacted `system.local` and `system.peers` sstables, its 5.1 marker and record deleted, starts:
    the per-row INFO lines, the summary `rows holding a value: 3`, the record (its header and three rows), both peers in
    `system.peers` and, migrated at the start, in `peers_v2` with their tokens;
  * still generated, where the capture does not hold the case: deleted, expired or merged values, unreadable sstables
    and partitions, a non-big sstable, a compaction of this software and the record's failure paths
    (`Dse51SystemTablesTest`); a mutation naming another unknown column, the persister's writes checked through an
    sstable written from them, and the replay without the mode that completes (`DseCommitLogReplayTest`);
    `SerializationHeaderTest` stays on generated headers: it tests the rule, not the capture.
* Implements: fact 0.6; analysis section 1, P04 row; section 2, "`system.local`/`peers` as tables"; Q64.13 item 2,
  Q64.15, Q64.16; Q66.1.
* Waits on: nothing. The owner signed off 9.7's items 21 (the dropped system columns in every mode) and 22 (the record
  of the values) as the patch has them (decision 3ek, 2026-11-07); the restack on P27 is done (2026-11-06). F2 is
  answered (Q66.1), and P27's capture confirms the headers (a flushed `system.local` naming only the columns written,
  the compacted ones all five; 9.5, cell 1) and corrects the type of `workloads` (above).
* Gate as run, green on the patch branch (JDK 17, on the final commit, after the restack): `Dse51SystemTablesTest` (29),
  `SerializationHeaderTest` (7), `DseCommitLogReplayTest` (28), `Dse51StartupChecksTest` (16), in-JVM
  `Dse51ModeSmokeTest` (2); unchanged, `StartupChecksTest` (15), `SystemKeyspaceTest` (7), `DseFixturesTest` (35),
  `TableMetadataTest` (4), `ColumnsTest` (8), `CommitLogReaderTest` (8), `Dse6StartupChecksTest` (38),
  `SystemKeyspaceMigrator41Test` (6), `DseViewHiddenColumnsTest` (10, P07's path through `SerializationHeader`),
  `BatchCommitLogTest` (1 440) and `GroupCommitLogTest` (1 332), the concrete classes of `CommitLogTest` (6 skipped
  each, as on the base), in-JVM `Dse51CompressorsStartupTest` (3) and `Dse6ModeSmokeTest` (2); checkstyle,
  checkstyle-test, `ant rat-check`. Before the restack, `Dse51SystemTablesTest` (25), `DseCommitLogReplayTest` (25),
  `Dse51StartupChecksTest` (15), `Dse51ModeSmokeTest` (1) and `DseFixturesTest` (23). On the integration branch, at the
  port, the subset its commit message lists, green (`Dse51SystemTablesTest`, `SerializationHeaderTest`,
  `DseCommitLogReplayTest`, `Dse51StartupChecksTest`, `StartupChecksTest`, `SystemKeyspaceTest`,
  `SystemKeyspaceMigrator41Test`, `DseFixturesTest`, `ColumnsTest`, `CommitLogReaderTest`, `TableMetadataTest`, in-JVM
  `Dse51ModeSmokeTest`, `Dse51CompressorsStartupTest` and `Dse6ModeSmokeTest`, checkstyle and checkstyle-test), and
  `Dse6StartupChecksTest` 37 of 38, `theFilesDseWroteAreNotFlagged` failing as on the base of the port, since it listed
  P27's DSE 5.1.51 commit log fixtures among the files DSE 6 wrote; the restack's port, `46b5ec446b`, fixes it there too
  and ran the tests its commit message lists, green, `Dse6StartupChecksTest` (38) and this patch's test classes on the
  fixtures among them. Not run: the lab cell of the entry, the first start of HCD 2.0 on a 5.1.51 node (commit log,
  hints, transaction logs, `system.local`), with Search or Graph enabled earlier on another node, after a drain and,
  once, after a stop without a drain (9.5, cell 2).
* Outside `DSE_5_1`, in every mode, `NONE` included: `system.local` and `system.peers` record the five as dropped
  columns, as `system.local` records `thrift_version`, so their sstables naming the five, written by DSE 5.1 and by no
  other software, are read with the cells skipped, where before they failed the start. Visible: the definitions of both
  tables change (`TableMetadata` and its `equals`; `DESCRIBE … WITH INTERNALS` shows the five as dropped); the
  definitions of the local system keyspaces that every start saves in `system_schema` gain ten rows of
  `system_schema.dropped_columns`, outside the schema digest, since local keyspaces are not in it; `system.peers`, which
  had no dropped column, now takes the dropped-column path of its row filters; a compaction of such sstables keeps
  naming the five as dropped in its header, as for any dropped column. These are the mechanism and the visibility of
  `thrift_version`, signed off by the owner (3ek; 9.7, item 21). In `NONE` and `DSE_6`: the replay of a mutation
  naming the five fails with the same text as before; nothing is read or recorded at start, and the record is never
  deleted; the texts of the DSE 6 marker are unchanged; no other log line or byte changes, the cost being a test of the
  version first for each decoded update, a test of the name on each dropped-column lookup in `Columns.deserialize`, and
  a call that does nothing at start. The DSE 6 tests are unchanged.
* Deviations from the entry as planned (each folded in above): (1) the five are dropped system columns of both tables,
  not a rule in `SerializationHeader.toHeader`: a rule in the header alone would let the cells through, since
  `DeserializationHelper` skips the cells of a dropped column by the table's dropped columns, not by the header; hence
  the effects in every mode above, and `SerializationHeader` gains only a comment and the replay flag (signed off by
  3ek; 9.7, item 21); (2) the replay flag comes from the version, not from the replay: as P26's `translatesStored`, it
  is computed in `deserializeForMessaging` (`DSE_5_1`, messaging version 10, one of the two tables), which for those
  local tables means the same, so the commit log reader needs no new path to the column decoder; a mutation naming
  another unknown column still stops the replay, and in `NONE` and `DSE_6` such a mutation fails as before, as the entry
  asks; (3) the INFO line counts mutations, not cells, and names the columns: the cells of dropped columns are skipped
  inside the row deserializer, which does not count them, and the persister writes one column per insert; (4) the read
  covers `system.local` too and keeps `workload` and `graph`, where the entry asked for each peer's `workloads` and
  `dse_version`: the node's own row and the two other workload fields are what P33's non-core check reads; (5) a durable
  record instead of a read "once at the first start": reading again at every start would return values a partial
  compaction of this software has made stale, and reading once without a record would lose them after a failed first
  start; the record belongs to one upgrade, deleted by the startup checks before they write the 5.1 marker, the start
  refused if it cannot be, and deleted by hand with the marker at the flag drop, the node stopped and set to `NONE`, as
  the DSE 6 files are deleted then (signed off by 3ek; 9.7, item 22); (6) `SystemKeyspaceMigrator41Test` is unchanged,
  the migration tested in `Dse51SystemTablesTest`; (7) files not in the entry: `SystemKeyspace`, `TableMetadata`,
  `StartupChecks`, `CassandraDaemon`, the in-JVM `Instance`, `Dse51StartupChecksTest` and `Dse51ModeSmokeTest`. The PR
  body numbers its deviations 1 to 9: its 1 to 7 are (1) to (7) here, its 8, the texts of the mode unchanged, is under
  Production above, and its 9, the in-JVM start on sstables DSE wrote, came with the restack on P27 (above).
* Decided (3ek; 9.7): item 21, the five as dropped system columns in every mode, with the `system_schema` rows
  (deviation 1), and item 22, the record of the values (deviation 5), kept as the patch has them; nothing to apply.
* Carried forward: to P32 and P33, the values `Dse51SystemTables.stored()` returns, for the identity of the peers and
  the non-core check (P33 through `StoredColumns.nodeWorkloads()`, which gives P04's `DseNodeWorkloads`); to P35, P37
  and the runbook, the record `dse51-system-columns`, its `.tmp` file and its `.unreadable-*` copies, files of the
  upgrade deleted with the 5.1 marker at the flag drop, the node stopped and set to `NONE`, as the DSE 6 files are
  deleted then (a restart in `DSE_5_1` after their deletion must not happen: it writes the marker again and records the
  values from sstables this software has compacted by then); to P37 and the runbook, the rule that a rollback to DSE 5.1
  must not keep both the 5.1 marker and the record, or a later upgrade of the node keeps and loads the earlier record:
  it removes the marker, or keeps the marker and removes the record (P37's entry keeps the marker through a rollback
  while any node runs HCD 2.0, as for DSE 6, and settles which); to the lab, cell 2, not run here.
* Size: M; ~450 production, ~800 test lines planned (with A66, the replay of the persister's writes; ~400 and ~700
  before); as opened 836 production lines and 1 738 test lines (9.3), grown with the dropped system columns, the record
  of the values and its failure handling, and their tests; 2 431 test lines after the restack, counted on the patch's
  diff against its base (the second commit adds 744 and removes 66, partly lines of the first); unchanged by the restack
  of 3ek.

#### P31 — DSE 5.1 compatibility: messaging, peers, guards and schema with DSE 5.1 nodes

* Base: P30.
* Status: opened (decision 3ei), draft PR #117 (`HCD-608: [P31] DSE 5.1 compatibility: messaging, peers, guards and
  schema with DSE 5.1 nodes`, label `dse6-split`; opened with a title lacking `[P31]`, since retitled with it, section
  8), branch `dse51/p31-messaging-peers-schema` at `0d12f3403e` (two commits: the commit of the review, rebased
  unchanged as `ad339acd38`, and the commit of decision 3ek, 2026-11-07, below) on `dse51/p30-system-tables` at
  `c7c57bbdb1`; eight review rounds, and four on the second commit. Before the restack of 3ek: `2ee596bb12` (one commit)
  on P30 at `2666543dd1`. Ported to the integration branch as `65841acc52` on `dse-to-cc5-split-fixes` and
  `dse-to-cc5-integration`, built on the integration branch at `5cadcb78f9`, with two conflicts resolved against that
  branch (the suffix of `BatchlogManager.repairWhen` kept, with the source of the mode; the integration branch's
  sentence on read responses kept in the javadoc of `UnfilteredSerializer.checkPre40DeletionTime`) and one assertion of
  `V11SerializationAuditTest` that names the release of the mode added there; the second commit, with the commits of 3ek
  of P29 and P33, as `b771bc4cd0` on both, built on the integration branch at `597ba37c07`. 100 files, +4 502/−514
  before the second commit; production and configuration 69 files, +1 426/−440 (comments and javadocs included); tests
  31 files, +3 076/−74; with the second commit (8 files, +259/−60) 101 files, +4 748/−561, production and configuration
  70 files, +1 484/−471, tests 31 files, +3 264/−90. The entry describes the patch as written; the points where it
  departs from the entry as planned are listed under "Deviations" below, and five of them, with two other points of the
  PR body, waited on the owner's sign-off, given by decision 3ek (9.7, items 24 to 30). Item 16 was left out of the
  patch; decided by 3ek, it is added by the second commit (below).
* Production:
  * `net/DseCompat.java`: `enabled()` true in `DSE_5_1` too; `source()` ("DSE 5.1" in `DSE_5_1`, "DSE 6" otherwise,
    `NONE` included) and `textMode()` (`DSE_5_1` or `DSE_6` on the same rule, not the node's mode) for the texts;
    `isPre40Layout` unchanged in form; the reasons `REFUSED_DSE51_THRIFT_READ` and `REFUSED_DSE51_REPAIR_MESSAGE`.
    `storedDecodingVersion` maps the stored versions 10 and 11 to `VERSION_40` outside `DSE_6` (`NONE` and `DSE_5_1`),
    as it maps DSE 6.0's, since 5.1 stores batches and Paxos rows at 11 (or 10) with the 3.0 layout of a partition
    update, which is 4.0's (Q64.31 item 1, Q64.61 item 2, Q64.62 item 2); in `DSE_6` they keep the pre-4.0 layout they
    take today (3ee). `batchlog/BatchlogManager.java` and `service/paxos/uncommitted/PaxosRows.java` take the mapping. A
    batch stored at versions 1 to 9 (the legacy `system.batchlog` of 2.x, Q64.61 item 2.5) is kept and reported, with,
    in `DSE_5_1`, a reason of its own (stored before Apache Cassandra 3.0); a DSE 5.1 batch of a table this software
    does not have is dropped with a WARN naming DSE 5.1, the stored version and the tables. A `system.paxos` row without
    a version keeps the default it is read with today, `VERSION_40`.
  * `db/filter/DataLimits.java`: in `DSE_5_1` mode the pre-4.0 layout writes and reads Apache Cassandra 3.11's ordinals,
    GROUP BY at 4 and 5; the kinds 2 and 3 arriving from a 5.1 coordinator (Thrift's `THRIFT_LIMIT` and
    `SUPER_COLUMN_COUNTING_LIMIT`) are refused as Thrift traffic and counted (fact 0.2, Q64.32 item 4), an unknown
    ordinal at a pre-4.0 version is an `IOException`. `DSE_6` keeps DSE's ordinals. Q66.10 confirms 4 and 5, and that
    continuous paging sends ordinary `READ` and `RANGE_SLICE` pages with the kinds 0, 1, 4 and 5 only (the kinds of
    later pages MEDIUM, read in the pager code); no capture holds a read with GROUP BY, so the ordinals rest on the
    source reading and cell 2, not run, is their only live check (the unit tests check that they are written and read
    back alike).
  * `net/Message.java`, `net/InboundMessageHandler.java`, `net/Verb.java`: an inbound `REPAIR_MESSAGE` (id 32), which a
    5.1 coordinator sends (Q64.33), no longer meets the `IllegalArgumentException` of `Verb.fromId` that closes the
    whole inbound connection: it is skipped, in one frame or over the frames of a large message (refused on its first
    frame, the bytes of the others consumed without holding capacity, `SkippedRepairMessage`), the connection stays open
    and the next message is read (`Serializer.pre40RepairMessage`, `Pre40RepairMessage`). A request that carries
    `CAL_BAC`, which 5.1.51 sets on exactly three repair message types, `ANTICOMPACTION_REQUEST` (4), `PREPARE_MESSAGE`
    (5) and `SNAPSHOT` (6), is answered with a failure response (`pre40FailureResponse`): an `INTERNAL_RESPONSE` (verb
    id 23 in 3.x) with the request's id, `FAIL` and `FAIL_REASON` `UNKNOWN`, and no payload (Q64.30 item 3, Q66.6 items
    1 and 2.8); it expires after the repair timeout, `REPAIR_RSP`'s, since `FAILURE_RSP` has none of its own. The other
    types (0 to 3, and 7, which 5.1.51 never sends) get no reply, which 5.1 would drop anyway. All are counted, with a
    WARN at most once a minute. P27's capture confirms the three types and that the others carry no parameter, and shows
    that `nodetool repair` on 5.1.51 is a full repair by default (`incremental: false`), where the plan had assumed
    incremental: a full repair sends `PREPARE_MESSAGE` and `ANTICOMPACTION_REQUEST` too, so the default repair meets the
    failure response as the incremental one does. On the failure response the coordinator stops at once ("Got negative
    replies from endpoints", `nodetool repair` exits with status 2; Q66.6 item 2). It sends no cleanup, so the parent
    session stays on the 5.1 replicas that prepared until the coordinator or the replica restarts (Q66.6 item 4; the
    runbook: restart the 5.1 node that started the repair, or wait for the replicas' own restarts in the upgrade).
  * `db/ReadCommand.java`, `db/filter/RowFilter.java` and the new `net/DseRefusedMessageException.java` (a message
    refused on purpose by a DSE mode, a name kept for both sources): a command with the Thrift flag (0x02), gated on the
    pre-4.0 layout, or a row filter with Thrift's dynamic column expression (kind 2), from a 5.1 coordinator at a
    pre-4.0 version, throws the exception when it is read; `InboundMessageHandler` catches it in the small and large
    message paths, answers with a failure response when the request asks for one, counts it and logs a WARN at most once
    a minute; the connection stays open (Q64.32, Q64.34). Apache's refusal of the Thrift flag gains, in `DSE_5_1` only,
    the remedy of stopping the Thrift clients. F8 is answered (Q66.7 item 6): such a command reaches an HCD replica from
    a Thrift client of a 5.1 coordinator, or from CFS (Analytics nodes), the one DSE feature A66 found that reads
    through Thrift (MEDIUM: a negative search over the source, which no lab cell settles); the preflight blocks Thrift
    on (P35) and P33 refuses CFS, so the refusal is a safety net, kept.
  * `service/DseReadGuard.java`: the 5.1 rules: no ANN, no operator above 14, no multi-range read, no index hints sent
    to a 5.1 replica (Q64.34).
  * `net/DseCompatRefusals.java`: the new refusals counted per reason; `nodetool compatstatus` prints them, and in the
    mode the DSE 5.1 peers (release, `NET_VERSION`, DSE version) and a `DSE 5.1 peers on record` line
    (`tools/nodetool/CompatStatus.java`; its help text, the same in every mode, unchanged; deviation 5).
  * The sites of 9.2.1's row "the codec, the connections, the guards and the schema" opened to `DSE_5_1`:
    `service/DseUpgradeGuards.java` (the guards and the schema freeze of `DSE_6`, the single-node cluster included,
    since the rollback restores `system_schema`, 9.2.5: P15's list refused, bootstrap, replace, decommission,
    removenode, move, rebuild, repair, refresh, import, assassinate, upgradesstables, resetlocalschema and Paxos-variant
    changes, as for `DSE_6`, and join and bootstrap resume, the freeze lifted by `allow_ddl`, a lost DSE 5.1 node
    removable as a lost DSE 6 node is, its silence named for DSE 5.1; the periodic status line runs, the access-control
    recheck does not), `repair/messages/PrepareMessage.java`, `service/reads/repair/BlockingPartitionRepair.java`,
    `schema/DefaultSchemaUpdateHandler.java` (no schema exchange with a 5.1 peer, as with DSE 6; the next item),
    `schema/PartitionDenylist.java`, `tracing/TraceKeyspace.java`, `service/StorageService.java`
    (`setUpSystemKeyspace`), `schema/DseSystemKeyspaces.java` (5.1's narrower `system_auth`, Q64.55: the definitions on
    disk are kept, as for DSE 6), `batchlog/BatchlogManager.java` (the repair advice of a kept batch),
    `net/DsePeers.java`, `service/DsePeersRecord.java` (with the record of DSE 5.1 peers, below),
    `service/StorageService.java` (the `NET_VERSION` handling, the record at restart) and
    `net/MessagingServiceMBeanImpl.java` (`getDsePeers`); and the codec and connection classes (`MessagingService`,
    `MessagingServiceMBean`, `OutboundConnection`, `InboundConnectionInitiator`, `DseDialectVersions`,
    `HandshakeProtocol`, `FrameDecoder` and the others of the row), whose comments now say "a DSE compatibility mode" or
    "DSE modes", those about DSE 6's own handshake bytes, seeding and TLS still naming DSE 6.
  * The identification of DSE 5.1 peers (`net/DsePeers.java`), by 9.2.2's rule: a gossiped `NET_VERSION` of 10 or 11, or
    a pre-4.0 handshake requesting or answering 10 or 11, logged at INFO with its evidence; an unparsable `NET_VERSION`
    ignored with a WARN, as in `DSE_6`. The WARN once per peer of a 5.1 peer whose `RELEASE_VERSION` or `dse_version` is
    not 5.1.51 (9.2.2), reading P28's `dse51Patch` (`warnIfNotDse5151`, `dse51ReleaseChanged`, `gossipedDseRelease`,
    `gossipsDseVersion`), whether the release is known when the peer is identified or arrives later in gossip
    (`RELEASE_VERSION` or `X_11_PADDING`); a peer forgotten and seen again is warned of again; the peer is not refused.
    The startup WARN of the mode when no DSE peer is found: the mode can be dropped once every node runs this software.
  * Schema exchange with 5.1 nodes (`schema/DefaultSchemaUpdateHandler.java`, `schema/MigrationCoordinator.java`). A66
    corrects A64 here (Q66.5, on Q64.35, Q64.37, Q64.45, Q64.54 and Q64.57): 5.1.51 stores a peer's raw messaging
    version from three places, the gossiped `NET_VERSION` (12 for HCD 2.0), the answer to its own first message and the
    peer's third message (11 for HCD 2.0), so the value flip-flops between 12 and 11, and 5.1 pushes
    `DEFINITIONS_UPDATE` and sends `MIGRATION_REQUEST` to an HCD 2.0 node whenever a handshake stored 11 last; the patch
    assumes 5.1 pushes and pulls at any time. A66 assumes a later gossip round delivers `NET_VERSION` again; by the
    plan's reading, with HCD's delta gossip (P32) a round carries `NET_VERSION` only when the receiver lacks it, so the
    window may last long (cell 4 measures it; not run by P31). A push from a 5.1 node is never applied: it is ignored,
    counted as `schema push (ignored)`, with the WARN at most once every ten minutes; a pull is answered with no schema,
    counted, with its INFO line, as for DSE 6 (`ignoreSchemaPush`, `schemaMutationsForPull`), their texts naming the
    release of the mode (deviation 10); 5.1 is expected to merge the empty answer as no change and to pull again at its
    next trigger (not read by A66; cell 4 checks it, not run by P31). This node never pulls from or pushes to a 5.1 node
    (`MigrationCoordinator.exchangesSchemaWith`). The runbook's schema freeze cannot rest on 5.1's own version check
    (the runbook, 9.5; 9.7, item 15).
  * Table compressors at DDL, schema-apply and JMX time (carried forward from P28, whose `schema/Dse51Compressors.java`
    checks them only at start). In `DSE_5_1` mode a `CREATE TABLE`, `ALTER TABLE`, `CREATE MATERIALIZED VIEW` or `ALTER
    MATERIALIZED VIEW` that would compress a table or a view with a compressor other than `LZ4Compressor`,
    `SnappyCompressor` or `DeflateCompressor`, or encrypt it, is refused, with `allow_ddl` too, by a wrapper
    transformation in `cql3/statements/schema/AlterSchemaStatement.java` that compares the compression of every table
    and view before and after the statement (deviation 1); the schema announcement events take the wrapped statement
    (`AlterSchemaStatement.statementOf`, `schema/SchemaAnnouncementEvent.java`); the refusal names every table, its
    compressor and the ones DSE 5.1 reads; the schema freeze refuses first when `allow_ddl` is not set. So are such
    parameters set by JMX (`db/ColumnFamilyStore.java`, `setCompressionParameters`, a local override the start check
    does not see; deviation 2). An encrypted table is told by its class, resolved without initialising it, an
    `Encryptor` subclass treated as encrypted, without loading its key provider. A schema change carrying such a table
    that reaches a node in the mode, pushed or answering a pull (which can only come from a node not in the mode: a
    configuration mistake, or the flag drop under way), is not applied: counted in `nodetool compatstatus`, logged at
    WARN at most once every ten minutes, the stored maps parsed as stored schemas are. The schema then disagrees with
    the sending node until the change is reverted there, which the WARN says. A later push from that node that does not
    carry the offending table is applied; the pull of its whole schema, which does, is not, so the disagreement of
    versions makes this node pull again and again, each answer dropped and counted (deviation 4; the WARN's limit bounds
    the log). `schema/Dse51Compressors.java` gains the check of one table's parameters, which the start check, the
    statements, the apply path and the JMX override share.
  * `auth/CassandraAuthorizer.java`: `maintainsResourceIndex` opened to `DSE_5_1` (deviation 3): the reverse index
    `resource_role_permissons_index` is maintained only when DSE's `system_auth` has it, which a fresh DSE 5.1.51
    install does not (P27's capture), while a cluster upgraded from an earlier 5.x may (Q64.6); without it, GRANT would
    write to a table DSE 5.1.51 does not have. The rest of the class stays `DSE_6` only until P33.
  * The sites of 9.2.1's rows "gossip and TLS" and "views and access controls" pinned to `DSE_6` with `isDse6()`:
    `DseGossipStates`, `EndpointState`, `VersionedValue.networkVersion`, the echo retries of `Gossiper`,
    `StorageService.addDseState`, `DseTlsPorts`, `OutboundConnectionSettings`, `DseViewWireFormat`,
    `Dse6AccessControlCheck`; and beyond the table (deviation 3; the table gains them): `GossipDigestAck.received` and
    `GossipDigestAck2.received`, `DsePeers.presume` and `refutePresumption`, `MessagingService.seedDseDialectPeers`, and
    the access-control recheck of `DseUpgradeGuards.schedulePeriodicTasks`, skipped in `DSE_5_1` (`!isDse51()`, since
    `isDse6()` would break the unchanged DSE 6 test, which runs with `NONE`).
  * The texts of the mode that P28 wrote and this patch makes false, per 1.8: the startup WARN of
    `DatabaseDescriptor.announceDse51Mode` (now: it speaks the pre-4.0 dialect with DSE 5.1 nodes, with the schema
    frozen unless `allow_ddl` is set, a compressor DSE 5.1 does not read refused even then, and repair and topology
    changes refused), the comment of `internode_compatibility_mode` in `conf/cassandra.yaml` and
    `conf/cassandra_latest.yaml`, the javadocs of `InternodeCompatibilityMode`, of
    `DatabaseDescriptor.applyInternodeCompatibilityMode` and of `allow_ddl` (`config/Config.java`,
    `config/CassandraRelevantProperties.java`) no longer say the mode does not connect to DSE 5.1 nodes.
  * The record of DSE 5.1 peers (carried forward from P29, `<metadata_directory>/dse51-peers-seen`):
    `service/DsePeersRecord.java` maintains it from this patch on, a 5.1 peer recorded by 9.2.2's rule, so the texts P29
    wrote for it become reachable, and so does the WARN of hints a DSE 5.1 node did not acknowledge
    (`hints/HintsDispatcher.java`, `unacknowledgedHintsWarning`), since hints now reach DSE 5.1 nodes; each is tested
    here. The refusal of a `NONE` start on the 5.1 record says again, as the DSE 6 one does, that the record empties
    itself.
  * The second commit (decision 3ek, 9.7's item 16; the first commit left it out, with the PR body's sketch):
    `service/StartupChecks.java`, `checkDsePeersWithoutFlag` refuses a start in `DSE_6` while P29's DSE 5.1 marker
    `dse51-upgrade-in-progress` is present, or the record of DSE 5.1 peers `dse51-peers-seen` lists a peer or is there
    and cannot be read: such a node took part in the upgrade from DSE 5.1, and in `DSE_6` it would speak DSE 6's
    dialect, with DSE 6's GROUP BY ordinals, to its DSE 5.1 peers. Only files known to be there count (`Files.exists`),
    so a `DSE_6` node that never ran in `DSE_5_1` is not affected, nor one whose metadata directory is not a directory
    or cannot be searched; the DSE 6 files are not read in `DSE_6`, as before.
    `-Dcassandra.internode_compatibility_mode.ignore_dse_peers=true` lets the start go on, with a WARN of its own (`...
    DSE 5.1 peers, if any, will be spoken to as DSE 6 nodes`); the start then writes the DSE 6 marker, as every `DSE_6`
    start does, which refuses a later start in `DSE_5_1` until deleted. The refusal's remedies are those of the `NONE`
    refusal (P29): for the marker, `Set internode_compatibility_mode: DSE_5_1`, or delete it once every node runs this
    software, or the override; for the record, the record empties itself once this node has seen every listed peer at
    4.0 or later, run once more with `DSE_5_1`, deleted by hand only after checking. In `DSE_5_1`, the ERROR and the
    WARN of a DSE 5.1 marker that cannot be written say "a later start with internode_compatibility_mode NONE or DSE_6"
    (the DSE 6 texts unchanged). The javadocs of `checkDsePeersWithoutFlag`, `checkDse6Artefacts`,
    `InternodeCompatibilityMode`, the `ignore_dse_peers` property, `DseUpgradeMarker` and `DsePeersRecord`, and the yaml
    comment of the mode, follow.
* Texts, all new or reworded in `DSE_5_1` only, but for the refusal of a `NONE` start on the DSE 5.1 record and, since
  the second commit, the refusal of a `DSE_6` start on the DSE 5.1 files and the WARN of its override (Production above;
  "Outside `DSE_5_1`", below; the PR body gives each in full): the WARNs of a repair message answered with a failure or
  skipped (`<TYPE>` "of unknown type" when the type was not read) and of a refused message, at most once a minute; the
  texts of `DseRefusedMessageException` for the Thrift limits, the row filter of kind 2 and the Thrift flag (Apache's
  text with the remedy `start_rpc: false` on the DSE 5.1 nodes; Apache's alone in `NONE` and `DSE_6`); the `IOException`
  of an unknown `DataLimits` ordinal; the INFO lines of a peer identified as a DSE 5.1 node, or not, with the evidence;
  the WARN once per peer of a DSE 5.1 node not of DSE 5.1.51; the startup WARN when no DSE peer is found; the compressor
  refusals (the WARN of a schema change not applied, the `InvalidRequestException` of a statement, the
  `IllegalArgumentException` of the JMX override); the WARN of a DSE 5.1 batch of an unknown table and the reason of a
  kept batch stored at versions 1 to 9; the INFO of the period of the DSE 5.1 upgrade status; the end of the startup
  WARN of the mode; `nodetool compatstatus`'s DSE 5.1 lines and reasons (`repair message from a DSE 5.1 peer`, `Thrift
  read from a DSE 5.1 peer`, `schema change with a compressor DSE 5.1 does not read`). The texts of the guards and
  refusals, the lost-node silence, the schema exchange, the read guard, the denylist, `setUpSystemKeyspace`, the
  connections and the record take `DseCompat.source()` and `textMode()`: "DSE 5.1" and `DSE_5_1` in the mode, byte for
  byte the DSE 6 texts in `NONE` and `DSE_6` (deviation 10).
* Tests: new `net/Dse51RepairMessageTest` (8), `net/Dse51PeersTest` (9), `schema/Dse51SchemaExchangeTest` (4),
  `service/Dse51UpgradeGuardsTest` (7, `aLostDse51NodeCanBeRemoved` among them; deviation 7) and
  `gms/Dse51GossipDigestAckTest` (1), 1 485 of the test lines; `DSE_5_1` cases in `db/filter/DataLimitsTest` (both
  sources, every kind, every pre-4.0 version, the round trips of the ordinals), `db/ReadCommandTest` (the Thrift flag
  and the row filter of kind 2 refused in the mode, read as before in `NONE` and `DSE_6`),
  `net/V11SerializationAuditTest` (a `DSE_5_1` pass over every audit), `net/DseCompatTest` (`storedDecodingVersion` 10
  and 11 in every mode; the `DSE_6` results unchanged), `net/DseCompatRefusalsTest`, `batchlog/DseBatchlogReplayTest`
  (versions 9 and 0 among the kept batches), `service/paxos/uncommitted/DsePaxosRowsTest`, `schema/Dse51CompressorsTest`
  (the statements, the JMX override, the schema changes, the announcement events, the encrypted and unloadable classes),
  `cql3/statements/schema/Dse6SchemaFreezeTest`, `schema/DseSystemKeyspacesTest`, `auth/CassandraAuthorizerDse6Test`
  (the reverse index in `DSE_5_1`), `service/DsePeersRecordTest` (a 5.1 peer recorded, the texts of the 5.1 record,
  P29's; the `DSE_6` bytes unchanged), `service/Dse51StartupChecksTest`, `service/Dse6StartupChecksTest` (its loop over
  every mode expects "DSE 5.1" in `DSE_5_1`), `service/Dse6ReadGuardTest`, `service/PartitionDenylistTest`,
  `service/StorageServiceDse6SystemKeyspacesTest`, `service/reads/range/Dse6EndpointGroupingTest`,
  `service/reads/repair/BlockingReadRepairTest`, `tracing/TraceKeyspaceDse6Test`, `hints/DseHintsAcknowledgementTest`
  (the WARN of unacknowledged hints on the dispatch to a DSE 5.1 node), `tools/nodetool/CompatStatusTest` and
  `config/Dse51ModeConfigTest` (the WARN); in-JVM `dsecompat/Dse6GuardsTest` (the freeze and the refusals in `DSE_5_1`),
  `dsecompat/Dse51CompressorsStartupTest` (a `CREATE TABLE` with Zstd refused with `allow_ddl`) and
  `dsecompat/Dse51ModeSmokeTest` (messaging between HCD nodes in the mode: GROUP BY queries, batches, LWT; DDL refused,
  `allow_ddl` lifting it). The `DSE_6` test classes are unchanged but for added `DSE_5_1` cases, with one exception
  (9.7, item 29): `DsePaxosRowsTest.decodingVersions` changes its `NONE` expectation, 10 and 11 now decoded at 4.0.
* Tests on P27's fixtures: `Dse51RepairMessageTest`'s incremental and full sequential repairs (`repair-incremental.txt`
  and `repair-full-sequential.txt` in one frame, with the captured gossip ACK after them: the ids taken from the bytes,
  the three `CAL_BAC` messages answered with their `FAIL` and `FAIL_REASON` bytes checked, the others not answered, the
  ACK read and handed on) and `aThriftReadIsAnsweredWithAFailure` (`rlac-read.txt` with the Thrift flag set);
  `Dse51GossipDigestAckTest` (`gossip-digest-ack.txt` decoded at 11: the three states with `3.11.3.5151`, `NET_VERSION`
  11 and `dse_version` 5.1.51); `Dse51PeersTest` (node 1's gossip states);
  `DseBatchlogReplayTest.replaysDse5151Batches*` and `DsePaxosRowsTest.loadsDse5151PaxosSSTable*` (the `system.batches`
  and `system.paxos` sstables, in the mode and after the flag drop). Generated, where no capture holds the case (5.1.51
  never sends some of them, the capture ran without Thrift, and there is no DSE 5.1 schema message): from the captured
  repair messages a `CLEANUP` (type 7), a type 9, an empty payload and a message split over the frames of a large
  message; the Thrift flag on the captured read and a row filter of kind 2; the `DataLimits` kinds 2 and 3 and the GROUP
  BY kinds, from this software's serializer; a DSE 5.1 batch of a table this software does not have, a DSE 6 mutation
  standing for it; the schema pushes and pulls of `Dse51SchemaExchangeTest`, from this software's schema serializer. The
  Thrift refusals of the row filter and of the limits are tested at their deserializers (`ReadCommandTest`,
  `DataLimitsTest`), not through the inbound handler, which catches their exception type: a handler-level case would
  need a schema holding the captured read's table.
* Implements: facts 0.2 and 0.4; analysis section 1, rows P05 (the record), P10 (a) to (d), P14, P15, P19; section 2,
  "Repair id 32", the codec half of "Thrift" and the use of "5.1 peer identity"; Q64.29 to Q64.35, Q64.45 item 2,
  Q64.54, Q64.55, Q64.57, Q64.61, Q64.62; Q64.9 (the compressors at DDL, schema-apply and JMX time); Q66.2, Q66.5,
  Q66.6, Q66.7, Q66.10.
* Waits on: the owner's choice of 9.7's item 56 (the first remedy of the `DSE_6` refusal on the DSE 5.1 files), raised
  by the second commit and recommended as a rewording of that refusal. The owner signed off 9.7's items 24 to 30 and
  decided item 16 as the plan recommends (decision 3ek, 2026-11-07); item 16 changes the patch, applied in the second
  commit (below). F5 is answered (Q66.6: the failure response stops the coordinator at once), F8 (Q66.7: the refusal is
  kept as a safety net) and F11 (Q66.2: the release a 5.1 peer is recorded with, `3.11.3.5151`; the identification
  itself rests on the messaging version).
* Gate as run on the patch branch (JDK 17): the full gate on the commit before the last review round's fixes, and the
  classes those fixes touch again on the final commit, `2ee596bb12` (`Dse51CompressorsTest`, `Dse51SchemaExchangeTest`,
  `DseSchemaLoadTest`, `DseDialectVersionsTest`, `Dse6UpgradeGuardsTest`, in-JVM `Dse51CompressorsStartupTest` and
  `Dse51ModeSmokeTest`), green. The new classes (above); `DataLimitsTest` (6), `ReadCommandTest` (25),
  `V11SerializationAuditTest` (19), `DseCompatTest` (15), `DseCompatRefusalsTest` (4), `DseBatchlogReplayTest` (28),
  `BatchlogManagerTest` (9), `DsePaxosRowsTest` (19), `PaxosStateTest` (6), `Dse51CompressorsTest` (14),
  `Dse6SchemaFreezeTest` (7), `DseSystemKeyspacesTest` (5), `Dse6SchemaExchangeTest` (7, unchanged),
  `MigrationCoordinatorTest` (15), `ColumnFamilyStoreTest` (19), `CassandraAuthorizerDse6Test` (6), `DsePeersRecordTest`
  (20), `Dse51StartupChecksTest` (16), `Dse6StartupChecksTest` (38), `StartupChecksTest` (15), `Dse6ReadGuardTest` (11),
  `Dse6UpgradeGuardsTest` (27, unchanged), `Dse6EndpointGroupingTest` (2), `BlockingReadRepairTest` (14),
  `PartitionDenylistTest` (26), `StorageServiceDse6SystemKeyspacesTest` (2), `TraceKeyspaceDse6Test` (3),
  `DseHintsAcknowledgementTest` (10), `CompatStatusTest` (17), `Dse51ModeConfigTest` (12), `MessagingServiceTest` (23),
  `Dse6RefusedVerbTest` (3, unchanged), `GossiperTest` (15); in all 81 unit classes, the above and the other DSE classes
  of the touched packages (gossip, TLS, handshake, hints, views, nodes, preflight, auth), 1 275 tests, one error
  (below); in-JVM `Dse51ModeSmokeTest` (3), `Dse51CompressorsStartupTest` (4), `Dse6GuardsTest` (9), and unchanged
  `Dse6DialectSmokeTest` (4, one skipped as on the base), `Dse6SystemKeyspacesTest` (1) and `Dse6ModeSmokeTest` (2);
  checkstyle and checkstyle-test. The error, `DseViewWireFormatTest.rowsOfTheDseFixtureGoBackToDseAsDseWroteThem`, fails
  the same way on the base `2666543dd1`: it imports sstables in `DSE_6`, which P15's guards refuse; the integration
  branch imports with the mode off. The plan tracks it already: the switch of the mode around the import of
  `DseViewWireFormatTest`, restored by whichever of P15 and P20 merges second (1.8's sibling rule, decision 3dx; P20's
  entry, the shared files of section 2 and section 5). Some classes failed in earlier runs to bind port 7012 while
  another test run on the machine held it, and passed when run again; the final runs had none. On the integration
  branch, at the port: the 81 unit classes of the gate, 1 277 tests, green (`V11SerializationAuditTest` run again after
  the added assertion: 20), and the in-JVM classes above, green, with checkstyle and checkstyle-test. Not run: the lab
  cells of the entry, 9.5 cells 2 (mixed reads and writes with GROUP BY and paging, the only live check of 5.1's `READ`
  and GROUP BY bytes), 4 (schema push and pull, and how long the stored 11 lasts), 5 (repair from a DSE 5.1 node, full
  and `-inc`) and 9 (the flag drop). The second commit (3ek) and the restack, on `0d12f3403e`: the 28 unit classes the
  patch touches, green (`Dse51StartupChecksTest` (20), `Dse6StartupChecksTest` (38, unchanged), `DsePeersRecordTest`
  (20), `CompatStatusTest` (17), `DsePaxosRowsTest` (19), `DseHintsAcknowledgementTest` (10) among them), and
  `StartupChecksTest` (15) on the second commit before its last review round, which changed tests and a javadoc only;
  checkstyle clean; the in-JVM classes on the series' tip (P33's gate: `Dse51ModeSmokeTest` (3), `Dse6GuardsTest` (9),
  green); on the integration branch, `b771bc4cd0` ran the tests its commit message lists, green.
* Outside `DSE_5_1`: in `NONE`, `storedDecodingVersion` maps 10 and 11 to `VERSION_40` (before, a row at those versions
  threw), safe since this software stores 12 and later and only a row DSE 5.1 (or Apache 3.x) stored has 10 or 11; the
  DSE 6 test `DsePaxosRowsTest.decodingVersions` expects it (9.7, item 29). `dsepreflight`'s Paxos rollback still stops
  below `VERSION_40` and lists such a proposal as "neither DSE 6 nor HCD 2.0" (carried forward). The refusal of a `NONE`
  start on the record of DSE 5.1 peers, which only a node that ran in the mode has, says again that the record empties
  itself (9.1's 1.2 exception for those files). Nothing else: every new branch is gated, and the texts that take
  `DseCompat.source()` and `textMode()` give the DSE 6 texts, so with `NONE` the guards name DSE 6 even when DSE 5.1
  nodes are in gossip (9.7, item 30). `CassandraAuthorizer.maintainsResourceIndex` reads `system_auth` in `DSE_6` as
  before. `DSE_6`: behaviour and texts unchanged byte for byte but for one refusal, since the second commit: a start is
  refused while the DSE 5.1 marker is present or the record of DSE 5.1 peers lists a peer or cannot be read, files only
  `DSE_5_1` writes, so a node that never ran in the mode sees no change but the existence checks (the exception to 9.1's
  1.2 for `DSE_6` the owner granted, 3ek; 9.7, item 16; recorded in the PR body); stored 10 and 11 keep the pre-4.0
  layout they take today; the DSE 6 tests unchanged but for added `DSE_5_1` expectations.
* Deviations from the entry as planned (each folded in above; the PR body's numbers): (1) the compressor check at DDL is
  a wrapper transformation in `AlterSchemaStatement`, not a check in each of the four statements: `CREATE TABLE`, `ALTER
  TABLE` and both view statements share it, and so will a statement this software adds later; the schema announcement
  events take the wrapped statement (9.7, item 24); (2) the JMX compression override is checked too, where the entry
  listed the statements and the schema changes only (9.7, item 25); (3) sites pinned to `DSE_6` beyond 9.2.1's table,
  `GossipDigestAck.received`, `GossipDigestAck2.received`, `DsePeers.presume` and `refutePresumption`,
  `MessagingService.seedDseDialectPeers`, and the access-control recheck of `DseUpgradeGuards.schedulePeriodicTasks`
  skipped in `DSE_5_1`; and opened to `DSE_5_1` beyond it, `CassandraAuthorizer.maintainsResourceIndex`; the table gains
  them (9.2.1; 9.7, item 26); (4) the entry's "held back" holds for pulls only: a later push from the sender that does
  not carry the offending table is applied, the pull of its whole schema is not, and the WARN says so;
  `Dse51CompressorsTest` checks both, an unrelated table of the keyspace held back with the pull and applied by such a
  push (9.7, item 27); (5) `nodetool compatstatus` prints the DSE 5.1 peers and a `DSE 5.1 peers on record` line in the
  mode, its help text, the same in every mode, still speaking of the DSE 6 peers on record, the class javadoc covering
  DSE 5.1; (6) the DSE-flagged handshake in `DSE_5_1` (a peer sending DSE 6's version byte) is not refused here, since
  P32 reworks the handshake; (7) the lost DSE 5.1 node is tested in the unit test
  `Dse51UpgradeGuardsTest.aLostDse51NodeCanBeRemoved`, not in-JVM, which cannot simulate a peer gossiping 11;
  `Dse6GuardsTest` covers the freeze and the refusals in `DSE_5_1`; (10) the texts name the release of the mode the node
  runs in, through `DseCompat.source()`, not both sources as the entry, reading 9.1's 1.8, had it for
  `UnfilteredSerializer.checkPre40DeletionTime` and the schema-exchange texts, which keeps the `DSE_6` and `NONE` texts
  byte for byte (9.7, item 28). The PR body's 8 (the expiry of the failure response, the repair timeout), 9 (the generic
  name `DseRefusedMessageException`) and 11 (the Thrift refusals of the row filter and the limits tested at their
  deserializers) are under Production and Tests above. Files not in the entry: with code, `AlterSchemaStatement`,
  `SchemaAnnouncementEvent`, `ColumnFamilyStore`, `CassandraAuthorizer`, `RowFilter`, `GossipDigestAck`,
  `GossipDigestAck2`, `CompatStatus`, `Config`, `CassandraRelevantProperties`, `StartupChecks` (named by the entry only
  for item 16: the remedy of the `NONE` refusal on the 5.1 record and the texts that take the source),
  `DseDialectVersions` (its INFO and DEBUG lines take the source) and the new `DseRefusedMessageException`; with
  comments only, the codec and messaging classes whose comments now say "a DSE compatibility mode" or "DSE modes"
  (`ForwardingInfo`, `LegacyFlag`, `ParamType`, `RequestCallbacks`, `PagingState`, `SSTableImporter`, `ColumnFilter`,
  among others).
* Decided (3ek; 9.7): items 24 to 28, deviations 1 to 4 and 10, and item 30, the guards' texts naming DSE 6 with `NONE`,
  kept as the patch has them; item 29, the `NONE` expectation of the DSE 6 test `DsePaxosRowsTest.decodingVersions`, the
  exception to 9.1's 1.2 granted; item 16, the refusal of a `DSE_6` start on P29's 5.1 files, in this patch.
* Decided (3ek), applied in the second commit (9.7's table; 2026-11-07, four review rounds): item 16, a start in `DSE_6`
  refused on the DSE 5.1 files, as described under Production above, the exception to 9.1's 1.2 for `DSE_6` recorded in
  the PR body. Four points differ from the table: the files are checked with `Files.exists`, not with
  `DseUpgradeMarker.exists(DSE_5_1)`, which counts a marker it cannot check as present and would refuse every `DSE_6`
  node whose metadata directory cannot be read; a record that is there and cannot be read refuses too; the record's
  remedy is the one of the `NONE` refusal (the record empties itself; delete it by hand only after checking), not
  "delete them"; and the override applies in `DSE_6` too, with a WARN of its own. Tests: `Dse51StartupChecksTest` (20):
  a `DSE_6` start refused with the marker present, with the record listing a peer, unreadable, and with both, each text
  and return code asserted; the override's WARN for the marker and for the record (listed and unreadable), the DSE 6
  marker then written, the DSE 5.1 one left byte for byte, and the `DSE_5_1` start then refused by the DSE 6 marker; a
  `DSE_6` start accepted with neither file, with a record listing no peer, with a metadata directory that is a file, and
  with one that cannot be searched (skipped where the permissions do not apply); the WARN of a DSE 5.1 marker whose
  content cannot be written; `Dse6StartupChecksTest` unchanged. Raised by the commit, for the owner: the first remedy of
  the refusal fits a cluster still in the DSE 5.1 upgrade only (9.7, item 56). P32 to P34 restacked (their entries).
* Carried forward: to P32, the DSE-flagged handshake in `DSE_5_1` (deviation 6), and the sites of the gossip and
  handshake pinned here (`GossipDigestAck` and `Ack2`, `DsePeers.presume` and `refutePresumption`,
  `MessagingService.seedDseDialectPeers`) with the rest of 9.2.1's row "gossip and TLS"; to P33, the rest of
  `CassandraAuthorizer` in `DSE_5_1` (the DSE 6 permission names stay gated to `DSE_6`) and the access-control recheck
  with the row "views and access controls"; to P37, the decoding of DSE 5.1 rows stored at 10 and 11 by `dsepreflight`'s
  Paxos rollback, which still stops below `VERSION_40` (P37's entry plans them through this patch's mapping; the PR body
  leaves the question to P35, but the Paxos rollback is P37's); to the lab, cells 2, 4, 5 and 9, not run. Accepted cost
  (PR body): every gossip change of an identified DSE 5.1 peer's `X_11_PADDING` (its `health` field changes often)
  parses its release and `dse_version` again on the gossip stage, until the peer has been warned of, a short regex on a
  short JSON value that logs nothing. *Update (2026-11-07, P32 opened): the items carried to P32 are resolved: P32
  refuses, inbound, the DSE-flagged first message carried from P31, and with it a pre-4.0 one requesting 12; outbound,
  an answer with a DSE 6 version (its deviation 4); it opens `MessagingService.seedDseDialectPeers`, and keeps
  `GossipDigestAck` and `Ack2`, `DsePeers.presume` and `refutePresumption` on `DSE_6` (its deviation 2; 9.7, items 31
  and 32).*
* Size: L (M planned); ~950 production, ~2 000 test lines planned (what P29 carries forward fits within it; with the
  compressors at DDL and schema-apply time carried forward from P28, ~50 and ~100; before, ~900 and ~1 900; with A66,
  `Dse51SchemaExchangeTest`; ~1 800 test lines before A66); as opened 1 426 production and configuration lines and 3 076
  test lines (9.3), grown with the repair messages over several frames, the Thrift refusals' exception, the
  identification of DSE 5.1 peers and its WARN, the texts that name the release of the mode, the compressor checks at
  JMX time and the wrapper, and their tests (1 485 test lines in the five new classes); 1 484 production and
  configuration lines and 3 264 test lines with the second commit (3ek), counted on the patch's diff against its base.

#### P32 — DSE 5.1 compatibility: handshake, gossip and TLS ports with DSE 5.1 nodes

* Base: P31.
* Status: opened (decision 3ei), draft PR #118 (`HCD-608: [P32] DSE 5.1 compatibility: handshake, gossip and TLS ports
  with DSE 5.1 nodes`, label `dse6-split`), branch `dse51/p32-handshake-gossip-tls` at `9ecbc11bb4` (one commit) on
  `dse51/p31-messaging-peers-schema` at `0d12f3403e`; four review rounds. Restacked (2026-11-07) on P31's commit of
  decision 3ek, after P29's: one conflict, in `Dse51StartupChecksTest` (the imports and the class javadoc, merged with
  P31's `DSE_6` cases), nothing else changed; rerun on the head, green: `Dse51GossipDigestAckTest` (2),
  `DseEchoRetryTest` (18), `DseGossipTest` (21), `DsePeerGossipTest` (17), `DseCompatTest` (17),
  `DseDialectVersionsTest` (18), `DseHandshakeTest` (48), `DseTlsPortsTest` (14), `Dse51StartupChecksTest` (22), and
  in-JVM `Dse51ModeSmokeTest` on P33's and P34's heads. Before that restack: `16909884d3` on P31 at `2ee596bb12`. Ported
  to the integration branch as `637fe8c563` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on the
  integration branch at `c05fd7e708`, without conflict. 34 files, +1 721/−125; production and configuration 23 files (21
  Java files and the two yaml files), +540/−109 (comments and javadocs included); tests 11 files, +1 181/−16 (−124 and
  −15 before the restack of 3ek). The entry describes the patch as written; the points where it departs from the entry
  as planned are listed under "Deviations" below, and all of them, the ten of the PR body and the refusal of a pre-4.0
  first message requesting 12, waited on the owner's sign-off, given by decision 3ek (9.7, items 31 to 37).
* Carried from P31 (its entry, 2026-11-07): the DSE-flagged handshake in `DSE_5_1` (a peer sending DSE 6's version
  byte), which P31 does not refuse, since this patch reworks the handshake; and the gossip and handshake sites P31
  pinned to `DSE_6` beyond 9.2.1's table (`GossipDigestAck.received` and `GossipDigestAck2.received`, `DsePeers.presume`
  and `refutePresumption`, `MessagingService.seedDseDialectPeers`), opened here or kept with the rest of the row "gossip
  and TLS". *Resolved (P32 opened): DSE 6's handshakes are refused in `DSE_5_1`, inbound and outbound (below);
  `seedDseDialectPeers` is opened, with the seeding of DSE 5.1 peers; `GossipDigestAck` and `Ack2`, `DsePeers.presume`
  and `refutePresumption` stay on `DSE_6` (deviation 2; 9.7, item 31).*
* Production:
  * Delta gossip to DSE 5.1 nodes (`gms/DseGossipStates.java`, `sendsAllOwnStates`). F4 is answered (Q66.4): 5.1.51 does
    not have CASSANDRA-15097, so every state it receives fires its listeners, unchanged or not: `handleStateNormal` for
    `STATUS` (the `system.peers` refresh, the token write and a pending-range recalculation, with the INFO "Node <x>
    state jump to NORMAL"), `updateTopology` for `DC` and `RACK` (the INFO "Updating topology for <x>" and a dropped
    ring cache), the schema-pull check for `SCHEMA`, and the persister's `system.peers` writes. In `DSE_5_1` a peer
    identified as a DSE 5.1 node (`DsePeers`), or whose stored `NET_VERSION` is 10 or 11, is sent only the states above
    the version its digest asks for, in the answer to its syn and in the ack2 answering its ack, as DSE 5.1 nodes gossip
    among themselves; a node of this software still gets all of this node's states (CASSANDRA-19983).
    `GossipDigestAckVerbHandler` and `Gossiper.examineGossiper` change in comments only.
  * The DSE state in DSE 5.1's form (the new `gms/Dse51GossipStates.java`, `publishedState`, through
    `VersionedValue.dse51State`; `service/StorageService.java`, `addDseState`), at ordinal 9 (`X_11_PADDING`), as P27's
    capture shows 5.1.51 gossiping it, the keys in its order: `dse_version` `"5.1.51"`, `workloads` and `workload`
    `"Cassandra"`, `active` `"true"`, `server_id` null and `graph` false. `active` is the JSON string `"true"`;
    `server_id` is null (5.1 reads it only when it is not null); `health` is left out (5.1 reads a missing one as 0);
    DSE 6's `cluster_name` and `partitioner_name` are left out (9.2.3). `DseGossipStates.publishedDseState` keeps DSE
    6's form (deviation 9).
  * A DSE 5.1 node's workloads (`Dse51GossipStates.gossipedWorkloads`, `splitWorkloads`): read from the workload names
    concatenated in its state, `SearchGraphCassandra` giving `[Cassandra, Graph, Search]`, sorted as the `workloads`
    sets of its system tables, as P04's `DseNodeWorkloads`; `graph` a boolean or its text; the old form of the state (a
    bare workload name, `-Denable-old-dse-state=true`) read too. P33's non-core check is the reader; nothing reads it
    here.
  * Ordinals (`gms/EndpointState.java`). DSE 5.1 knows ordinals 0 to 24 (`Dse51GossipStates.DSE51_MAX_ORDINAL`, Q64.50
    item 1); a state above 24 is never sent to a peer at a pre-4.0 version in `DSE_5_1`, with a WARN at most once a
    minute, since 5.1 would fail on the whole message and close the connection (deviation 5). This software publishes
    none: its states end at `INDEX_STATUS`, 20, which a test pins. An unknown ordinal received is dropped, as in `DSE_6`
    (`DseCompat.enabled()`). For drivers on 5.1 nodes to learn an HCD node (Q66.10 item 5), `STATUS`, `RPC_ADDRESS` (the
    broadcast native address, never the any-address) and `RPC_READY` are published at 5.1's ordinals 0, 8 and 14, as
    this software publishes them anyway; the in-JVM test pins them (deviation 8).
  * `NET_VERSION` unchanged (`gms/VersionedValue.java`, `networkVersion`, a javadoc only; deviation 1): this software's
    messaging version, as without a mode. DSE 5.1 parses any number there, speaks 11 to a peer gossiping more, and
    exchanges no schema with a peer stored at anything but 10 or 11.
  * The echo retries of `gms/Gossiper.java` (4 sites) and `gms/DseEchoRetries.java` apply to DSE 5.1 nodes too
    (`DseCompat.enabled()`), with texts that take `DseCompat.source()`. A 5.1.51 node answers every echo request and
    never with a failure, so a retry there covers a lost request or answer only. By DSE 5.1.51's source, 5.1 has the
    serial echo from 5.1.18 on (Q64.51): one echo request in flight to an HCD node at a time; not observed (9.5, cell
    4).
  * `cassandra.internode_compatibility_mode.dse_version` (`net/DseCompat.java`, `gossipedDseVersion`,
    `DSE51_GOSSIPED_DSE_VERSION`; `config/CassandraRelevantProperties.java`, the javadoc; 1.6): in `DSE_5_1` `5.1.51`
    only, also the default in the mode; `none` and any other value refuse the start (`service/StartupChecks.java`,
    `checkDse6GossipedDseVersion`, opened through `isDseCompatibilityMode()`, its name kept, deviation 7), so the node
    never gossips a value 5.1 cannot parse, nor none (9.2.3, Q66.3; 9.7, item 4).
  * The seeding of saved peers (`net/DseDialectVersions.java`, `seedDse51`; `net/MessagingService.java`,
    `seedDseDialectPeers` opened to both modes; `net/EndpointMessagingVersions.java`, the javadoc of `assume`). At
    start, before the node listens, a saved peer is assumed at 11, not probed with the 4.0-style first message that 5.1
    answers with 11 and then closes (Q64.38), when its stored release is `3.11.3.<build>`, or when it has no stored
    release and DSE 5.1 stored a `5.1.<patch>` `dse_version` for it (`Dse51SystemTables.stored()`, carried forward from
    P30). The release decides when there is one, since the stored `dse_version` stays `5.1.51` for a peer already
    upgraded (deviation 6). A seeded peer is not presumed to be a DSE node (`DsePeers.presume` stays on `DSE_6`,
    deviation 2), and is not entered in the record of DSE 5.1 peers.
  * A DSE 5.1 node at 10, started with `-Dcassandra.force_3_0_protocol_version=true`, is refused both ways (Q64.35 item
    2, Q64.43 item 3; 9.7, item 5): inbound, as before, its third message at 10 closes the connection, and in `DSE_5_1`
    the WARN names the property (`net/InboundConnectionInitiator.java`, `DseCompat.dse51Version10Advice`); outbound, a
    pre-4.0 request below 11 is made at 11 (`net/OutboundConnectionInitiator.java`, `dse51RequestedVersion`), so such a
    node answers 10 and is incompatible, the failure naming the property (`net/OutboundConnection.java`,
    `incompatiblePeerMessage`; deviation 3).
  * DSE 6's handshakes refused in `DSE_5_1`, since no DSE 6 node can be in a cluster under the DSE 5.1 upgrade (3ec):
    inbound, a DSE-flagged first message, or, new with this patch, a pre-4.0 one requesting 12, is closed without an
    answer, with a WARN (`InboundConnectionInitiator`); outbound, an answer with a DSE 6 messaging version, to the
    pre-4.0 first message or to the 4.0-style probe, is incompatible (`OutboundConnectionInitiator`,
    `OutboundConnection`; deviation 4). The inbound refusal of the DSE-flagged first message takes over P31's deviation
    6.
  * TLS ports (`net/DseTlsPorts.java`, `net/OutboundConnectionSettings.java`, `net/InboundSockets.java`), the Apache
    3.11 rule that 5.1 has (Q64.41): with internode encryption on, `legacy_ssl_storage_port_enabled` false and
    `ssl_storage_port` different from `storage_port`, the node also listens, TLS only, on `ssl_storage_port`, where 5.1
    dials, with an INFO line of the mode; it dials every encrypted connection at a pre-4.0 version, that is to a 5.1
    node, on `ssl_storage_port`; such a connection is never retried in plain text, for messaging and for streaming
    (`streaming/async/NettyStreamingConnectionFactory.java`, a comment; it takes `DseTlsPorts.sslFallback`, deviation
    10). A 5.1 node not known yet gets the 4.0-style TLS probe on `storage_port`, where 5.1 does not accept TLS, until
    gossip or its own connection records 11 (saved peers are seeded); the connection then requests 11 and moves to
    `ssl_storage_port`. F6 is answered (Q66.9): no TLS protocol or suite is set, as 5.1.51 sets none, and the lab
    records what the JDKs negotiate (9.5, cell 3).
  * The texts of the mode that this patch makes false, per 1.8: the comments of `legacy_ssl_storage_port_enabled` and
    `internode_compatibility_mode` in `conf/cassandra.yaml` and `conf/cassandra_latest.yaml` describe the `DSE_5_1`
    rules (the DSE state with `5.1.51`, the states sent, the TLS port); the javadocs of `DseGossipStates`,
    `EndpointState.withLegacyIndexStatus`, `DseCompat.enabled` and the TLS classes name both modes.
  * Kept on `DSE_6` (deviation 2): `GossipDigestAck.received` and `GossipDigestAck2.received` (5.1 shares this
    software's ordinals 0 to 14, so there is nothing to translate), `DsePeers.presume` and `refutePresumption` (5.1
    reads this software's states, so nothing is withheld), and `DseGossipStates.deriveAddressesAndPorts` (as 9.2.1 has
    it).
* Texts, all new or reworded in `DSE_5_1` only (the PR body gives each in full): the start refusal of a `dse_version`
  other than `5.1.51` (`StartupException`); the WARN, at most once a minute, of a gossip state not sent above ordinal
  24; the INFO of the saved peers seeded at 11; the WARN of a DSE 5.1 node confirming at 10 and the failure of an
  outbound connection to one, both with the advice that names `-Dcassandra.force_3_0_protocol_version`; the failure of
  an outbound connection answered with a DSE 6 version and the WARN of DSE 6's first messages; the INFO of the extra TLS
  socket. The texts shared with `DSE_6` take `DseCompat.source()`: the echo retries (DEBUG and INFO), the unreadable
  saved peers (WARN), the TLS fallback refusal (WARN) and its reasons (`it may be a DSE 5.1 node`, `DSE 5.1 nodes are at
  11`) name DSE 5.1 in the mode, byte for byte the DSE 6 texts in `NONE` and `DSE_6`.
* Tests: `DSE_5_1` cases in `net/DseCompatTest` (the gossiped version, the advice), `service/Dse51StartupChecksTest`
  (every refused value, the published state compared byte for byte with P27's), `gms/DsePeerGossipTest` (only the states
  asked for), `gms/DseGossipTest` (the published `NET_VERSION`, P27's states and workloads, an unknown ordinal dropped,
  the ordinals sent pinned up to `INDEX_STATUS`, and the filter: a state at ordinal 27 left out with one WARN, still
  sent at 4.0 and later and in `DSE_6`), `gms/Dse51GossipDigestAckTest`, `gms/DseEchoRetryTest`,
  `net/DseDialectVersionsTest` (both seeding rules, the release deciding, the record of `Dse51SystemTables.stored()`),
  `net/DseHandshakeTest` (P27's handshakes, a DSE 5.1 node at 10 refused both ways, DSE 6's handshakes refused, through
  the fake storage port of the class), `net/DseTlsPortsTest` (the extra socket, the port dialled, the fallback refused
  with one WARN, the move to `ssl_storage_port` of a connection made before the peer was known), and in-JVM
  `dsecompat/Dse51ModeSmokeTest` (the states published, deviation 8); a new test helper, `db/Dse51SystemTablesRecords`,
  writes the record of `Dse51SystemTables` through its own writer. The `DSE_6` test classes are unchanged but for added
  `DSE_5_1` cases; two shared helpers widen without changing a `DSE_6` result:
  `DseEchoRetryTest.asksForAFailureResponse` checks the `CAL_BAC` parameter in either DSE mode, and
  `DseHandshakeTest.FakeDse` gains a `mayCloseBeforeTheThirdMessage` flag, false by default.
* Tests on P27's fixtures: `DseHandshakeTest.theCapturedDse51HandshakesCompleteAt11` (`handshake/dse-5.1.51.txt`, both
  captured handshakes against this node's inbound side: the first message at 11 answered with exactly the captured
  second message, the third completing the handshake and identifying the peer) and `weConnectToADse51NodeAsDse51NodesDo`
  (the version byte and length of the first message and the layout of the third, version and address only, as captured);
  `Dse51GossipDigestAckTest.theCapturedAckCarriesTheDseStateOfEachNodeAtOrdinal9`
  (`messages/dse-5.1.51/gossip-digest-ack.txt`: the DSE state of the three nodes at ordinal 9, `active` a string,
  `"false"` for the node just restarted, the workloads read);
  `DseGossipTest.capturedDse51StatesAreReadWithThisSoftwaresOrdinals` (node 1's and the Search and Graph node's gossip
  fixtures: the states read at 11, the workloads `Cassandra` and `SearchGraphCassandra`);
  `Dse51StartupChecksTest.dse51StartsGossipingTheDse51FormOfTheDseState` (node 1's captured DSE state, with `server_id`
  null and no `health`, is the state published). Generated, where no capture holds the case: a DSE 5.1 node at 10 (no
  node of the capture ran with the property); DSE 6's handshakes in the mode (a DSE 6.9.26 flagged first message from
  P01's fixtures, the others built); an outbound peer answering 11, 10 or a DSE 6 version; the old form of the DSE state
  and `graph` as text; the delta-gossip digests; the seeding of saved peers; the TLS cases.
* Implements: fact 0.4; analysis section 1, rows P11, P12, P18; section 2, "Messaging 10/11 handshake"; Q64.35 to
  Q64.41, Q64.48 to Q64.52, Q64.57 item 5; Q66.2, Q66.3, Q66.4, Q66.9, Q66.10.
* Waits on: nothing. The owner signed off 9.7's items 31 to 37 (the ten deviations and the refusal of a pre-4.0 first
  message requesting 12) as the patch has them (decision 3ek, 2026-11-07). F3 is answered (Q66.3, 9.2.3; `active` sent
  as the string P27's capture shows), F4 (Q66.4: delta gossip is the guard), F6 (Q66.9: the JDKs negotiate; the lab
  records it, Q64.41 item 4; no netty-tcnative, confirmed by P27's capture) and F11 (Q66.2: `3.11.3.5151`, the release
  string of the seeding, confirmed by P27's capture).
* Gate as run on the patch branch (JDK 17): every unit class on the final production code (the last review round changed
  tests and yaml comments only), and the classes that round changed, `DseDialectVersionsTest`, `DseTlsPortsTest`,
  `Dse51StartupChecksTest` and the in-JVM `Dse51ModeSmokeTest`, again on the final commit, green: `DseCompatTest` (17),
  `Dse51StartupChecksTest` (18), `DsePeerGossipTest` (17), `DseGossipTest` (21), `Dse51GossipDigestAckTest` (2),
  `DseEchoRetryTest` (18), `DseDialectVersionsTest` (18), `DseHandshakeTest` (48), `DseTlsPortsTest` (14); unchanged
  `Dse51ModeConfigTest` (12), `DseTlsFallbackTest` (4), `GossiperTest` (15), `DseLegacyLZ4ConnectionTest` (2),
  `Dse6StartupChecksTest` (38), `Dse51PeersTest` (9), `MessagingServiceTest` (23); in-JVM `Dse51ModeSmokeTest` (3), and
  unchanged `Dse6GossipTest` (4), `Dse6InternodeTlsPortTest` (1) and `GossipTest` (7), these three on the production
  code of the second review round (the later rounds changed production code in javadocs and comments only); checkstyle
  and checkstyle-test. On the integration branch, at the port: the same unit and in-JVM classes, green, with checkstyle
  and checkstyle-test. Not run: the lab cells of the entry, 9.5 cells 3 (internode TLS with the protocol and suite
  negotiated, and `internode_compression: all`, the 16 KiB and 32 KiB LZ4 blocks, the analysis's W2), 4 (gossip between
  5.1.51 and HCD 2.0 nodes: no `Invalid version value`, no "did not send a value for the graph field" error; no repeated
  "state jump to NORMAL" or "Updating topology" INFO line for an HCD node after its join; `dse_version` `5.1.51` in the
  5.1 nodes' `system.peers`; the HCD node shown with health 0 in `dsetool status` and `dsetool ring`, Q64.66 item 6, and
  the 5.1 nodes still sending it reads and writes, its DSE state having no `health`, 9.2.3; the serial echo, read in
  5.1.51's source only) and 10 (the HCD node announced to drivers on 5.1 nodes).
* Outside `DSE_5_1`: none. Every new branch is behind `DseCompat.isDse51()`,
  `DatabaseDescriptor.isDseCompatibilityMode()` (the start check), or `DseCompat.enabled()` where `DSE_6` keeps its
  rule; with `NONE` the texts that take `DseCompat.source()` give the DSE 6 texts, and
  `OutboundConnection.incompatiblePeerMessage` the text of before; the refusal of version 10 keeps its text in `NONE`
  and `DSE_6`. `DSE_6`: behaviour and texts unchanged byte for byte, the DSE 6 tests unchanged but for added `DSE_5_1`
  cases.
* Deviations from the entry as planned (each folded in above; the PR body's numbers): (1)
  `VersionedValue.networkVersion`, which 9.2.1 lists under this patch, is unchanged, a javadoc only (9.7, item 31); (2)
  the sites kept on `DSE_6`, `GossipDigestAck.received`, `GossipDigestAck2.received`, `DsePeers.presume` and
  `refutePresumption`, while `MessagingService.seedDseDialectPeers` is opened (9.7, item 31); (3) the refusal of a DSE
  5.1 node at 10 is outbound too, where the entry asks for the inbound text only: without it a node known at 10, which
  gossips 10, would be connected to at 10 (9.7, item 32); (4) DSE 6's handshakes refused outbound too, an answer with a
  DSE 6 version, beside the inbound DSE-flagged first message of P31's deviation 6 (9.7, item 32); (5) the ordinal
  filter: no state above 24 sent to a pre-4.0 peer in `DSE_5_1`, where the entry asks only for a test that pins what is
  published (9.7, item 33); (6) the seeding reads the release first, the stored `dse_version` counting only for a peer
  stored without a release (9.7, item 34); (7) names kept by 9.1's rule: `StartupChecks.checkDse6GossipedDseVersion`
  checks `DSE_5_1` too, as `checkDse6Artefacts` and `checkDse6Ec2NamingScheme` do, and the `DSE_6` test
  `DseDialectVersionsTest.theSavedDsePeersAreSeededOnlyInDse6Mode` keeps its name, with a javadoc pointing to the
  `DSE_5_1` test (9.7, item 35); (8) the in-JVM `Dse51ModeSmokeTest` runs with the native transport, `rpc_address:
  0.0.0.0` and a `broadcast_rpc_address` distinct from the internode address, so that `RPC_READY` is published and
  `RPC_ADDRESS` shown to carry the broadcast native address, not the any-address nor the internode one (9.7, item 36);
  (9) DSE 5.1's form of the DSE state is in the new `Dse51GossipStates.publishedState`, with
  `VersionedValue.dse51State`, not in `DseGossipStates.publishedDseState` as the entry has it: 9.1's naming (`Dse51` for
  DSE 5.1 only), and the DSE 6 form stays as it is (9.7, item 35); (10) streaming takes the TLS fallback refusal in
  `DSE_5_1` too, as in `DSE_6`, though streaming with a DSE 5.1 node is refused anyway (9.7, item 37). Not among the PR
  body's deviations, nor in the entry: inbound, a pre-4.0 first message requesting 12, which only DSE 6 sends, closed
  with a WARN (9.7, item 32). Files not in the entry: with code, `OutboundConnectionInitiator`, `OutboundConnection`,
  `InboundSockets` and the new `Dse51GossipStates`; with comments and javadocs only, `EndpointMessagingVersions`,
  `NettyStreamingConnectionFactory`, `GossipDigestAckVerbHandler` and `CassandraRelevantProperties`; the yaml files; in
  tests, `DseCompatTest`, `DseEchoRetryTest`, `Dse51GossipDigestAckTest`, the in-JVM `Dse51ModeSmokeTest` and the new
  helper `Dse51SystemTablesRecords`.
* Decided (3ek; 9.7): items 31 to 37, deviations 1 to 10 and the refusal of a pre-4.0 first message requesting 12 (items
  31 and 35 two each, item 32 three), kept as the patch has them; nothing to apply.
* Carried forward: to P33, `Dse51GossipStates.gossipedWorkloads`, which its non-core check reads beside
  `Dse51SystemTables.StoredColumns.nodeWorkloads()` (P33's entry); to the lab, cells 3, 4 and 10, not run, the serial
  echo of 5.1 among what cell 4 confirms.
* Size: M; ~350 production, ~950 test lines planned (with A66, the gossip tests; ~900 before); as opened 540 production
  and configuration lines and 1 181 test lines (9.3), grown with the refusals outbound of a DSE 5.1 node at 10 and of
  DSE 6's handshakes, the ordinal filter, the seeding from the stored `dse_version`, the TLS rules for a peer not known
  yet, the yaml comments, and their tests (the in-JVM check of the published states, the move to `ssl_storage_port`, the
  seeding from the record).

#### P33 — DSE 5.1 compatibility: grants, access controls, non-core features and indexes

* Base: P32.
* Status: opened (decision 3ei), draft PR #119 (`HCD-608: [P33] DSE 5.1 compatibility: grants, access controls, non-core
  features and indexes`, label `dse6-split`), branch `dse51/p33-grants-access-controls-indexes` at `31e51deb81` (two
  commits: the commit of the review, rebased as `d74287dcab` with one conflict, the class javadoc of
  `InternodeCompatibilityMode`, merged with P31's "`NONE` or `DSE_6`", and the commit of decision 3ek, 2026-11-07,
  below) on `dse51/p32-handshake-gossip-tls` at `9ecbc11bb4`; three review rounds, and four on the second commit. Before
  the restack of 3ek: `d037a90a62` (one commit) on P32 at `16909884d3`. Ported to the integration branch as `72d3029bf6`
  on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on the integration branch at `7824730b76`, with the
  patch's diff unchanged; the second commit, with the commits of 3ek of P29 and P31, as `b771bc4cd0` on both, built on
  the integration branch at `597ba37c07`. 38 files, +2 774/−181 as opened (+2 777/−184 for the rebased first commit);
  production and configuration 21 files (19 Java files and the two yaml files), +915/−167 (comments and javadocs
  included); tests 17 files, +1 859/−14; with the second commit (10 files, +556/−58) 39 files, +3 293/−202, production
  and configuration 22 files, +1 059/−188, tests 17 files, +2 234/−14. The entry describes the patch as written; the
  points where it departs from the entry as planned are listed under "Deviations" below, and the eleven of the PR body
  waited on the owner's sign-off, given by decision 3ek (9.7, items 38 to 43; deviation 10 in an item of its own, 43,
  whose change the owner took, applied in the second commit, below).
* Carried from P31 (its entry, 2026-11-07): the rest of `CassandraAuthorizer` in `DSE_5_1`, P31 having opened only
  `maintainsResourceIndex` (the DSE 6 permission names stay gated to `DSE_6` until this patch); and the access-control
  recheck of `DseUpgradeGuards.schedulePeriodicTasks`, which P31 skips in `DSE_5_1`, with the rest of the row "views and
  access controls". *Resolved (P33 opened): `CassandraAuthorizer` writes DSE 5.1's permissions in `DSE_5_1`, with
  `writesDseModify` kept on `DSE_6` (deviation 5); the recheck is scheduled in `DSE_5_1`, P31's `!isDse51()` skip
  removed (deviation 6; 9.7, items 26 and 40).*
* Carried from P32 (its entry, 2026-11-07): the workloads a DSE 5.1 node gossips, which
  `Dse51GossipStates.gossipedWorkloads` reads from its DSE state (the names concatenated, `SearchGraphCassandra` giving
  `[Cassandra, Graph, Search]`, the old form of the state, a bare workload name, read too) as a `DseNodeWorkloads`, in
  the form of `Dse51SystemTables.StoredColumns.nodeWorkloads()`; the non-core check below reads it next to
  `nodeWorkloads()`, and nothing reads it before this patch. *Resolved (P33 opened): read once gossip has settled at the
  start, and then periodically (deviation 3), the stored workloads before the schema load.*
* Production:
  * Grants (`auth/CassandraAuthorizer.java`; Q64.19, Q64.20). In `DSE_5_1` only the permissions DSE 5.1 has are written
    on data resources (the new `writesDsePermissionsOnly`, through `isDseCompatibilityMode()`): a `GRANT` naming
    `UNMASK` or `SELECT_MASKED` is refused and `GRANT ALL` leaves them out with a WARN, as in `DSE_6`, the texts naming
    the mode (`DseCompat.textMode()`). `MODIFY` is written as the one name DSE 5.1 writes, not as DSE 6's `UPDATE` and
    `TRUNCATE`: `writesDseModify` stays `DSE_6` only (deviation 5). The lone `UPDATE` or `TRUNCATE` grants are not
    looked for, DSE 5.1 having neither, and the source of compatstatus's lone grants says so in the mode. `PROXY.*`,
    `SEARCH.*`, `rows/`, `rpc/`, `authentication_schemes/`, work-pool and submission resources read as no grant with the
    existing WARN, in every mode, unchanged (P06; in `rows/<target>/data/<keyspace>/<table>` the second part is the row
    target, the filtering value of the grant, not a column, Q66.8 correcting Q64.20 row 7, which does not change that
    reading); no proxy check at start, as in `DSE_6` (deviation 7).
  * Access controls (`service/Dse6AccessControlCheck.java`; Q64.21; Q66.8, which answers F10). The two startup passes
    and the periodic check run in `DSE_5_1` (`DseCompat.enabled()`), on what DSE 5.1 has: its `role_permissions` has
    neither `restricted` nor `grantables` (no `RESTRICT`, `GrantMode` or delegation). `rows/` grants and the key
    `DSE_RLACA` (the bare bytes of the restricted column's name, in the `extensions` of `system_schema.tables` and
    `system_schema.views`) refuse the start, whatever `authorization_options.allow_row_level_security`, a `dse.yaml`
    setting this node does not read; A66 found no other DSE extension (MEDIUM: a negative search over the Java and Scala
    source, which no lab cell settles). The key on a materialized view refuses too: P27's capture shows that `RESTRICT
    ROWS` on a view stays on the node that ran it, so the view's key refuses the start of that node only, where the key
    of a table, which every node gets, refuses them all. No remedy is given for a view (9.7, item 18: decided by 3ek,
    the view dropped on 5.1 and created again, a remedy of the runbook and P36): the refusal says not to run `UNRESTRICT
    ROWS` on a view. `service/DseUpgradeGuards.java` schedules the recheck in `DSE_5_1` too, its INFO naming the source
    (deviation 6). A `DSE_5_1` node started while replicas of `system_auth` are down now waits in the cluster-wide pass,
    as a `DSE_6` node does; since the second commit (deviation 10; 9.7, item 43, changed by 3ek, below), when the read
    still fails on the request at the end of `dse_restrictions_check_wait_seconds` (unavailable replicas, a timeout, a
    read failure: the kind the wait retries), it checks its own replica and starts with a WARN, unless that replica's
    `role_permissions` has `restricted` or `grantables` (a table of DSE 6's shape, read from this node's loaded schema),
    which keeps the refusal with its reason; a read aborted by the guardrails or failing otherwise still refuses the
    start, which `dse_restrictions_local_check_only` still covers.
  * The row `UNRESTRICT ROWS` leaves (`Dse6AccessControlCheck.verifyDse51SchemaRowsAtStartup`, called from
    `service/CassandraDaemon.java` and the in-JVM `Instance`; `schema/SchemaKeyspace.java`,
    `refuseDse51TableRowsOfViews`). P27's schema fixture holds it: a row of `system_schema.tables` named after the view,
    with the view's id. Without the mode, and in `DSE_6`, this software's schema load fails on the shared id with
    `IllegalArgumentException: Multiple entries with same key: <id>=…`, which names no cause. In `DSE_5_1` the raw rows
    of `system_schema.tables` and `system_schema.views` are read before the schema load, and such a row refuses the
    start with a text naming the table row and the view with their ids, and saying that no repair is validated and not
    to run `UNRESTRICT ROWS` on a view (deviation 1); `SchemaKeyspace` keeps the same refusal, a
    `ConfigurationException`, for every other read of the schema. No repair is attempted (9.7, item 18).
  * The refusal of DSE's RLAC filter expression (`db/filter/RowFilter.java`; `net/DseCompat.java`, the reason;
    `net/DseCompatRefusals.java`). A user expression (kind 4) from a DSE 5.1 coordinator at a pre-4.0 version is refused
    before its bytes are read, with no need of the id of DSE's user-expression registry or of the version, V1 or V2
    (Q66.8 item 4), counted (`row-level access control read from a DSE 5.1 peer`) and answered with a failure response
    through P31's path (`DseRefusedMessageException`), the connection open: this node cannot apply row-level access
    control, and a failed read is better than rows the user may not see. Before the patch the read died on the assertion
    of `RowFilter.UserExpression.deserialize`, an ERROR with a stack trace per read. The serializer refuses to send a
    user expression to a DSE 5.1 node, an invariant check (`IllegalStateException`) behind `DseReadGuard`. The case
    arises only if rows are restricted on a 5.1 node during the upgrade, against the runbook, since the start check
    refuses a restricted table.
  * Non-core traces (`service/Dse6NonCoreTraces.java`, `verifyDse51AtStartup`; Q64.59), right after
    `Dse51SystemTables.loadOrReadAtStart` and before the first write to `system.local` and the schema load, which fails
    on some of them without naming them (a compaction class of DSE, a keyspace of `LocalStrategy` of DSE Graph), so the
    rows of `system_schema` are read raw (deviation 2): the workloads DSE 5.1 stored in `system.local` and
    `system.peers` (`Dse51SystemTables.stored()`, P30; `StoredColumns.nodeWorkloads()` gives P04's `DseNodeWorkloads`),
    with DSE 6's rule, `ignore_dse_peer_workloads` covering the peers' entries (1.6); the keyspaces of DSE 6's list
    (`cfs` and `cfs_archive`, which hold the Thrift-defined CFS tables, `HiveMetaStore`, `dsefs`, `dse_advrep` among
    them), `spark_system`, and `solr_admin`, which DSE Search creates on DSE 5.1; the three keyspaces of a graph (`<g>`,
    `<g>_system`, `<g>_pvt`) and a `<g>_pvt` of `LocalStrategy` (DSE 5.1 has no `graph_engine`); the DSE Search index
    classes and `solr.data`; the compaction classes `TieredCompactionStrategy` and `MemoryOnlyStrategy` (DSE tiered
    storage and in-memory tables), of tables and, since the second commit, of views (9.7, item 44, below); and, since
    the second commit, a table or view compacted by `DateTieredCompactionStrategy`, which DSE 5.1.51 has (Apache
    Cassandra 3.11's) and this software no longer has, in a sentence of its own with the remedy (`ALTER TABLE` or `ALTER
    MATERIALIZED VIEW` to `TimeWindowCompactionStrategy` on DSE 5.1). One refusal lists them by feature with their
    remedies (that of `solr_admin` for that keyspace only; the tables altered to a compaction strategy of Apache
    Cassandra); when the stored workloads refuse, it tells the rollback to delete the 5.1 marker and P30's record,
    without which the next start reads the same workloads again (deviation 9). With no trace, one INFO line. CFS, used
    by Analytics nodes, is the one DSE feature A66 found that reads through Thrift (Q66.7 item 6, MEDIUM).
  * Gossiped workloads (`Dse6NonCoreTraces.verifyDse51GossipedWorkloads`, from `CassandraDaemon` and the in-JVM
    `Instance` once gossip has settled; `recheckDse51GossipedWorkloads`, from the status task of `DseUpgradeGuards`): a
    DSE 5.1 peer gossiping a workload other than `Cassandra` (`Dse51GossipStates.gossipedWorkloads`, P32) refuses the
    start, the remedy on the peer (restarted with `dse cassandra` without `-s`, `-k`, `-c` or `-g`); the status task
    checks again every ten minutes, an ERROR and compatstatus, no refusal (deviation 3). Live values, which
    `ignore_dse_peer_workloads` does not cover.
  * Indexes (`index/SecondaryIndexManager.java`, `schema/IndexMetadata.java`, `index/NoopIndex.java`,
    `cql3/statements/schema/CreateIndexStatement.java`; Q64.23). The two DSE Search class names of DSE 5.1 are refused,
    as DSE 6's are; other unknown classes (SASI) load as no-op indexes, the texts naming the mode (`NoopIndex`'s field
    and constant renamed `dseCompatibility` and `DSE_UNSUPPORTED_MESSAGE`, deviation 11); a new custom index must name a
    class that exists, the check of `DSE_6`; and no SAI index is created, `allow_ddl` or not, a `CREATE INDEX` without
    `USING` under `default_secondary_index: sai` included, counted (`SAI index with DSE 5.1 nodes`): DSE 5.1 has no SAI,
    and an SAI index created on an HCD node would split the schema between the two families, since an HCD node never
    sends its schema to a 5.1 node (P31; decision 3ei, 9.7 item 9, 9.2.6).
  * Views (`db/view/DseViewWireFormat.java`, javadocs only): `DSE_6` only, where the entry opened it as a no-op
    (deviation 4): DSE 5.1's views have no hidden column (Q64.24 item 2), so their data is exchanged as it is, which a
    test checks.
  * `schema/Schema.java` unchanged, as the entry expected: `dse_insights_local` is the only DSE local keyspace of DSE
    5.1 (Q64.14 item 3), which a test checks.
  * compatstatus and the MBean (`tools/nodetool/CompatStatus.java`; `net/MessagingServiceMBeanImpl.java`,
    `getDseNonCoreTraces`; `net/MessagingServiceMBean.java`, javadocs): the non-core traces, with what the periodic
    gossip check finds, and the access controls reported in `DSE_5_1`.
  * The texts of the mode that this patch makes false, per 1.8: the comment of `internode_compatibility_mode` in
    `conf/cassandra.yaml` and `conf/cassandra_latest.yaml` and the javadoc of `config/InternodeCompatibilityMode.java`
    (the refusals of the access controls and of the traces, no SAI index, the RLAC reads refused); the javadoc of
    `Dse51GossipStates.gossipedWorkloads`, which names its readers.
* Texts, all new or reworded in `DSE_5_1` only (the PR body gives each in full): the start refusal of the leftover row
  (`internode_compatibility_mode DSE_5_1 refused: system_schema.tables holds rows of materialized views of
  system_schema.views: …`, the same text from `SchemaKeyspace`); the access-control refusal, the DSE 6 text with
  `DSE_5_1`, with the restricted views and the advice that no remedy is validated for them; the refusal of an RLAC read
  (`DseRefusedMessageException`); the SAI refusal, which names `allow_ddl` and `default_secondary_index`; the non-core
  refusal, with the group of tiered storage and in-memory tables, the entries of `system.local`, `system.peers` and
  gossip, the remedies of `solr_admin`, of the compaction classes and of the gossiped workloads, the deletion of the 5.1
  marker and of P30's record by the rollback, its INFO when nothing is found, and the ERROR of the periodic gossip
  check; the grant texts with `DSE_5_1`; compatstatus's lone-grant source and non-core status in the mode. The texts
  shared with `DSE_6` take the mode (`DseCompat.textMode()`, `DseCompat.source()`) and come out byte for byte as before
  in `NONE` and `DSE_6`: the refusal prefix, the periodic ERROR, the INFO of the periodic tasks, the texts of
  `NoopIndex` and `SecondaryIndexManager` and the grant texts.
* Tests: `DSE_5_1` cases in `auth/CassandraAuthorizerDseNamesTest` (DSE 5.1's names read as no grant),
  `auth/CassandraAuthorizerDseRowsTest` (P27's rows; the grants written in the mode), `index/Dse6IndexClassesTest` (the
  Search names refused, SASI as a no-op index), `service/Dse6AccessControlCheckTest` (the `DSE_RLACA` keys of P27's
  restricted table and of its view, the view's key on the node that ran the statement only; P27's schema with the row
  `UNRESTRICT ROWS` left, both refusals, the `NONE` and `DSE_6` failure pinned; the view of version 0),
  `service/Dse6NonCoreTracesTest` (the stored and gossiped workloads, the raw schema rows, the keyspaces of a graph, the
  periodic check), `cql3/statements/schema/Dse6SchemaFreezeTest` (no SAI index, with `allow_ddl` and by
  `default_secondary_index`), `schema/DseLocalKeyspacesTest`, `db/view/DseViewWireFormatTest` (a 5.1 view's data
  exchanged as it is), `service/Dse51UpgradeGuardsTest` (the recheck scheduled, the gossip check of the status task) and
  `tools/nodetool/CompatStatusTest`; new `net/Dse51RlacExpressionTest`; in-JVM `dsecompat/Dse51ModeSmokeTest` (an SAI
  index refused with `allow_ddl`; its start on DSE 5.1's `system.peers` with `dse_restrictions_local_check_only`,
  deviation 10), `dsecompat/Dse6ViewStartupTest` (a `DSE_5_1` node starting with its views without DSE 6's
  `hidden_columns`, deviation 8) and `dsecompat/Dse6GuardsTest` (the checks and the recheck in `DSE_5_1`). A new test
  helper, `schema/Dse51SchemaRows`, applies P27's `system_schema` sstables to a test node; `db/Dse51SystemTablesRecords`
  gains the writer of a record of workloads; the in-JVM `Instance` runs the new startup checks as `CassandraDaemon`
  does. The classes keep their names (3ee); the `DSE_6` tests are unchanged but for added `DSE_5_1` cases.
* Tests on P27's fixtures: `Dse51RlacExpressionTest` (6; `messages/dse-5.1.51/rlac-read.txt`: the captured `READ` and
  `RANGE_SLICE`, kind 4, id 0, `CAL_BAC`, taken as V2, each answered with a failure response and counted, the captured
  gossip ACK read after it); `Dse6AccessControlCheckTest`'s `dse51` methods (`schema/dse-5.1.51/sstables/system_schema`:
  the leftover row, the `DSE_RLACA` keys of `rlac` and `rlac_by_v` on node 1, the view without its key on nodes 2 and 3,
  the view of version 0); `CassandraAuthorizerDseRowsTest.rowsWrittenByDse5151`
  (`schema/dse-5.1.51/sstables/system_auth/role_permissions`, node 1's replica, the `cassandra` partition, and
  `select-system-auth.txt`); `Dse6IndexClassesTest`'s `dse51` methods (the SASI class of the fixture's
  `system_schema.indexes`); `DseLocalKeyspacesTest` (the fixture's `system_schema.keyspaces`: `dse_insights_local` the
  only DSE local keyspace); `Dse6NonCoreTracesTest` and `Dse51UpgradeGuardsTest` (the Search and Graph node's
  `select-local-peers.txt` and `gossipinfo.txt`, node 1's gossip). Generated, where no capture holds the case: a V1 RLAC
  expression (from the captured `READ`, the value replaced by the role alone); the DSE 5.1 graph, compaction,
  `spark_system`, `solr_admin` and CFS keyspaces and the Search index rows, written to `system_schema`; the record of
  stored workloads (the fixture's values, written by `Dse51SystemTables`' writer); the gossip entries of a left peer, of
  a peer without state and of a node of this software.
* Implements: analysis section 1, rows P03, P06, P07, P16, P17, P20, P26 (P07 and P20 through the tests above,
  "unchanged" in the analysis; P26 needs nothing: 5.1's view updates are plain mutations, Q64.25, which P29's commit log
  tests and P31's batch tests replay); Q64.14, Q64.19 to Q64.25, Q64.59; Q66.7, Q66.8.
* Waits on: nothing. The owner decided 9.7's item 18 (P33 refuses both states and repairs nothing, as the patch has it;
  the remedy for a restricted view and the repair of the leftover row are P36's and the runbook's), signed off items 38
  to 42 and took the changes of items 43 and 44 (decision 3ek, 2026-11-07; below). F10 is answered (Q66.8); P27's
  capture confirms the bytes of `DSE_RLACA` (9.5, cell 1). Pending outside the patch (3ek): whether DSE 6.8 or 6.9 keeps
  `DateTieredCompactionStrategy`, and a sweep of what this tree's `NEWS.txt` removes after Apache Cassandra 3.11 that a
  DSE 5.1.51 schema can still name, both for the next questionnaire.
* Gate as run on the patch branch (JDK 17), green: `CassandraAuthorizerDseNamesTest` (4),
  `CassandraAuthorizerDseRowsTest` (20), `CassandraAuthorizerDse6Test` (6, unchanged), `Dse6AccessControlCheckTest`
  (35), `Dse6NonCoreTracesTest` (22), `Dse51RlacExpressionTest` (6), `Dse6IndexClassesTest` (8), `Dse6SchemaFreezeTest`
  (8), `DseLocalKeyspacesTest` (4), `CompatStatusTest` (17), `Dse6UpgradeGuardsTest` (27, unchanged),
  `Dse51UpgradeGuardsTest` (9), `DseSchemaLoadTest` (4), `SchemaKeyspaceTest` (11), `Dse51RepairMessageTest` (8),
  `ReadCommandTest` (25), `Dse6ReadGuardTest` (11), `DseCompatRefusalsTest` (4), `Dse51SystemTablesTest` (29),
  `Dse51CompressorsTest` (14), `DseGossipTest` (21); `DseViewWireFormatTest` (17) but for the known failure of 9.1's
  1.1, `rowsOfTheDseFixtureGoBackToDseAsDseWroteThem`, red on the base too; in-JVM `Dse51ModeSmokeTest` (3),
  `Dse6ViewStartupTest` (2) and `Dse6GuardsTest` (9); checkstyle and checkstyle-test. The last review round changed
  javadocs, test texts, the graph rule and two test assertions; the classes it touched ran again on the final code, the
  in-JVM classes before that round's comment and text changes. On the integration branch, at the port: no run reported.
  The second commit (3ek) and the restack, on `23f87ca51e` (the classes the last review round touched,
  `Dse6AccessControlCheckTest` and `CompatStatusTest`, again on `31e51deb81`): the 11 unit classes the patch touches,
  green but the known failure (`Dse6AccessControlCheckTest` (39), `Dse6NonCoreTracesTest` (24), `CompatStatusTest` (19),
  `CassandraAuthorizerDseRowsTest` (20), `Dse51UpgradeGuardsTest` (9), `Dse51RlacExpressionTest` (6) among them); in-JVM
  `Dse51ModeSmokeTest` (3; started without `dse_restrictions_local_check_only`, the wait lowered to 6 s, the new WARN
  asserted) and `Dse6GuardsTest` (9) on `fb66a791fe` (the later changes: a javadoc, a test javadoc, a redundant
  condition); checkstyle clean; on the integration branch, `b771bc4cd0` ran the tests its commit message lists, green.
  Not run: the lab cells of the entry, 9.5 cells 13 (a 5.1.51 cluster with RLAC and proxy grants: the startup check) and
  14 (one with a non-core trace: refused).
* Outside `DSE_5_1`: none beyond the existing every-mode reading of grant rows (P06), which already reads DSE 5.1's
  names as no grant. Every new branch is behind `DatabaseDescriptor.isDse51CompatibilityMode()` or
  `DseCompat.isDse51()`, or behind `isDseCompatibilityMode()` or `DseCompat.enabled()` where `DSE_6` keeps its rule;
  with `NONE` the texts that take the mode give the DSE 6 texts. `DSE_6`: behaviour and texts unchanged byte for byte,
  the DSE 6 tests unchanged but for added `DSE_5_1` cases; in `DSE_6` the leftover row still fails the schema load with
  the error that names no cause, which a test pins (a `DSE_6` node never meets DSE 5.1's schema, 3ec).
* Deviations from the entry as planned (each folded in above; the PR body's numbers): (1) the leftover row refused
  before the schema load by `Dse6AccessControlCheck.verifyDse51SchemaRowsAtStartup`, on raw rows, wired in
  `CassandraDaemon` and the in-JVM `Instance`, with `SchemaKeyspace` as a backstop, where the entry put the refusal in
  `Dse6AccessControlCheck` without saying where in the start (9.7, item 38); (2) the non-core check reads the raw rows
  of `system_schema` before the schema load, not the loaded schema, since the load fails on DSE's compaction classes and
  on Graph's `LocalStrategy` keyspaces without naming them (9.7, item 38); (3) the gossiped workloads checked once
  gossip has settled and then periodically, a new refusal point after the join, as the access check's second pass, and a
  new periodic ERROR (9.7, item 39); (4) `DseViewWireFormat` stays `DSE_6` only, a javadoc, where the entry opened it as
  a no-op: equivalent (9.7, item 40); (5) `CassandraAuthorizer.writesDseModify` stays `DSE_6` only, the new
  `writesDsePermissionsOnly` opening the permission subset (9.7, item 40); (6) the recheck of `DseUpgradeGuards`
  scheduled in `DSE_5_1`, P31's `!isDse51()` skip removed, its INFO naming the source (9.7, items 26 and 40); (7) proxy
  grants: `PROXY.*` read as no grant, which fails closed, and no proxy check at start, as in `DSE_6`, where the entry
  named "the RLAC and proxy checks for 5.1" (9.7, item 41); (8) "a 5.1 view of version 0 accepted" checked at unit level
  on P27's view, the in-JVM test starting on a view of this software (9.7, item 42); (9) the refusal of the stored
  workloads tells the rollback to delete the 5.1 marker and P30's record, without which the next start loads the same
  workloads again (9.7, item 39; a runbook note, 9.5); (10) a `DSE_5_1` node started while replicas of `system_auth` are
  down (the PR body: its DSE 5.1 peers) waits up to 120 s in the access check's cluster-wide pass and refuses the start
  unless `dse_restrictions_local_check_only` is set, as in `DSE_6`; `Dse51ModeSmokeTest` set it for its start on DSE
  5.1's `system.peers` (9.7, item 43, changed by 3ek and applied in the second commit: the fallback to this node's
  replica after the wait, the smoke test started without the property; a runbook note, 9.5); (11) `NoopIndex`'s private
  field and constant renamed, `dseCompatibility` and `DSE_UNSUPPORTED_MESSAGE`, since they cover both modes (9.7, item
  42). Not among the PR body's deviations, nor in the entry (9.7, item 42): the serializer's refusal to send a user
  expression to a DSE 5.1 node, in production, where the entry asked for a test; and the SAI refusal covering a `CREATE
  INDEX` without `USING` under `default_secondary_index: sai`. Files not in the entry: with code, `SchemaKeyspace`,
  `CassandraDaemon`, `DseUpgradeGuards`, `CompatStatus` and `DseCompat`; with comments and javadocs only,
  `InternodeCompatibilityMode`, `Dse51GossipStates` and `MessagingServiceMBean`; the yaml files; in tests,
  `Dse51UpgradeGuardsTest`, `CompatStatusTest`, the in-JVM `Dse6GuardsTest` (`Dse51ModeSmokeTest` beyond its planned
  case, its start with `dse_restrictions_local_check_only` until the second commit), the in-JVM `Instance`, the new
  helper `Dse51SchemaRows` and `Dse51SystemTablesRecords`. In the entry and not changed: `schema/Schema.java` (as
  expected).
* Decided (3ek; 9.7): item 18, which P33 follows (refused, nothing repaired); items 38 to 42, deviations 1 to 9 and 11
  (item 38 two, item 39 two, item 40 three, item 42 two, with the two refusals beyond the entry that the PR body does
  not list), kept as the patch has them; item 43, deviation 10, changed ("fall back"); item 44, raised by the patch
  outside its deviations, `DateTieredCompactionStrategy` refused here and the compaction of views read.
* Decided (3ek), applied in the second commit (9.7's table; 2026-11-07, four review rounds): (1) item 43: in
  `Dse6AccessControlCheck.verifyAfterJoin`, in `DSE_5_1` only, the fallback described under Production above, with the
  new WARN (`The startup check of the DSE access controls could not read system_auth.role_permissions at <level>
  (<reason>) after <n> attempts in <s> s; with internode_compatibility_mode DSE_5_1 only this node's replica was
  checked, …`) and the compatstatus source `this node's replica only: the cluster-wide read failed (<reason>)`; the
  refusal kept on a table of DSE 6's shape adds its reason; `DSE_6` unchanged; the class javadoc and the javadocs of
  `dse_restrictions_check_wait_seconds` and `dse_restrictions_local_check_only` in `CassandraRelevantProperties`, and
  1.6's rows, follow. One point differs from the table: the fallback covers a read failing on the request only
  (unavailable replicas, a timeout, a read failure, the kind the wait retries); a read aborted by the guardrails or
  failing otherwise still refuses the start, as in `DSE_6`. Tests: `Dse6AccessControlCheckTest` (39): the start on this
  node's replica after the wait (three attempts in 10 s) and after a single attempt, with the WARN and the source; a
  grant on the replica still refused; the refusal kept, with its reason, with `restricted` alone, `grantables` alone and
  both; the cluster-wide read taken when it succeeds; a guardrail abort and another error refused; `DSE_6` refusing on a
  table of DSE 5.1's shape, only the retry WARNs logged; the `DSE_6` cases unchanged; `CompatStatusTest`, the source of
  the fallback on a ring with a replica down; in-JVM `Dse51ModeSmokeTest` started on DSE 5.1's `system.peers` without
  `dse_restrictions_local_check_only`, the wait lowered, the WARN asserted; `Dse6GuardsTest` unchanged and green; (2)
  item 44: `Dse6NonCoreTraces.verifyDse51AtStartup` refuses, before the schema load, a table or view compacted by
  `DateTieredCompactionStrategy`, `found tables or materialized views on a compaction strategy this software no longer
  has: …` alone or `Also found …` after the DSE groups, with the remedy (`alter the tables and materialized views
  compacted by DateTieredCompactionStrategy to TimeWindowCompactionStrategy …`), and reads the compaction of views too,
  for that class and for `TieredCompactionStrategy` and `MemoryOnlyStrategy`; the remedies start `Roll this node back to
  DSE, alter them there (` when only compaction strategies are refused; the INFO of a clean check adds `nor a compaction
  strategy this software no longer has`; the class javadoc and `InternodeCompatibilityMode`'s follow, and the yaml
  comment of the mode names the refused strategy. Tests: `Dse6NonCoreTracesTest` (24): a table and a view on
  `DateTieredCompactionStrategy` refused with the remedy (long and short class names), a view on
  `TieredCompactionStrategy` and one on `MemoryOnlyStrategy` refused as tables are, both groups together, the classes by
  name, nothing read with `NONE` and `DSE_6`; `CompatStatusTest`, the line of non-core traces in `DSE_5_1`. P34 rebased
  on the changed P33 (its entry).
* Carried forward: to P36, the warning of proxy grants (item 41); to P37, the text of the rollback's deletion of the 5.1
  marker and record if P37 settles on keeping the marker (item 39); to the runbook (9.5), the rollback's deletion of the
  5.1 marker and of P30's record when the stored workloads refuse (deviation 9), the start of a node while replicas of
  `system_auth` are down, after the wait, on its own replica, with the WARN (deviation 10, as item 43 decides and the
  second commit applies), and the switch to `TimeWindowCompactionStrategy` on 5.1 before the first node (item 44); to
  P36 and the runbook, the remedies of item 18 (the view dropped and created again on 5.1; the repair of the leftover
  row, chosen by the local trial, 2026-11-07) and, for a table, the `REVOKE` of its `rows/` grants after `UNRESTRICT
  ROWS`, which does not revoke them and whose leftovers P33 refuses (P36 blocks on them, as P23 does for DSE 6); to the
  lab, cells 13 and 14, not run.
* Proposed after the local trial of item 18 (2026-11-07; 9.7, item 64, open to the owner; no code changed yet): a
  follow-up commit on this patch that rewords `Dse6AccessControlCheck.restrictedViewsAdvice`, "No remedy is validated
  yet", and its javadoc ("no remedy, since none has been validated") to the validated remedy (the `REVOKE` of the view's
  `rows/` grants, the view dropped on 5.1 and created again without the restriction, `DROP MATERIALIZED VIEW` also
  removing the view's `rows/` grants), says that a `RESTRICT ROWS` on a view stays in the schema of the node that ran it
  only until that node restarts, after which the other nodes take it from that node's schema, and gives the refusal of
  the leftover row (`SchemaKeyspace.dse51TableRowsOfViewsRefusal`, "no repair is validated yet") the repair the trial
  chose for a running node (the `DELETE` of the row of `system_schema.tables`, a drain, a restart, `nodetool
  describecluster`, then the remedy for the view), pointing to the runbook for a node already down, never `UNRESTRICT
  ROWS` on a view; the tests' expected texts (`Dse6AccessControlCheckTest.DSE51_VIEW_ADVICE` among them) with them.
* Size: M; ~450 production, ~900 test lines planned (with A66, the refusal of the RLAC expression; ~400 and ~800
  before); as opened 915 production and configuration lines and 1 859 test lines (9.3), grown with the checks on the raw
  rows of `system_schema` before the schema load, the gossiped workloads and their periodic check, the leftover row and
  its backstop, the yaml and javadoc texts, and their tests (the new `Dse51RlacExpressionTest`, 422 lines, and the
  helper `Dse51SchemaRows`, 157 lines); 1 059 production and configuration lines and 2 234 test lines with the second
  commit (3ek), counted on the patch's diff against its base.

#### P34 — DSE 5.1 compatibility: the writer of big `me` and its storage compatibility mode

* Base: P33. Online, as the owner decided (decision 3ei; 9.2.4; 9.7, item 7).
* Status: opened (decision 3ei), draft PR #120 (`HCD-608: [P34] DSE 5.1 compatibility: the writer of big me and its
  storage compatibility mode`, label `dse6-split`), branch `dse51/p34-me-writer-storage-mode` at `7a8cae0db6` (two
  commits: the commit of the review, `8f2fd7ed36`, and the follow-up commit of its texts, below) on
  `dse51/p33-grants-access-controls-indexes` at `31e51deb81`; twelve review rounds. Ported to the integration branch as
  `1284bd80f8` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on the integration branch at
  `3be7e12672`, with conflicts resolved in `SerializationHeader` (the pre-4.0 messaging encoding of P10's follow-up
  kept, its LIVE delta now shared with the `me` sstables), `UnfilteredSerializer` (a javadoc) and
  `SerializationHeaderTest` (both tests kept). 63 files, +4 740/−472; production and configuration 36 files (34 Java
  files and the two yaml files), +1 595/−228 (comments and javadocs included); tests 27 files, +3 145/−244, as opened.
  Restacked (2026-11-07) on P33's commit of decision 3ek, after P29's and P31's: the commit rebased as `8f2fd7ed36` (it
  was `fffafcfbe9`, on P33 at `d037a90a62`), with conflicts in the yaml comment of the mode (both files), the class
  javadoc of `InternodeCompatibilityMode` and the imports of `Dse51ModeSmokeTest`, resolved with this patch's text and,
  merged in, P31's "a later start with `NONE` or `DSE_6`" and P33's refusal of a table or view on a compaction strategy
  this software no longer has; the yaml paragraph rewrapped at 100 columns; `Dse51ModeSmokeTest` now starts its node on
  DSE 5.1's `system.peers` without `dse_restrictions_local_check_only` (P33's 3ek change), its import of that property
  dropped. Production and configuration since, 36 files, +1 590/−221; tests unchanged in size. The integration branch
  holds the restack through `b771bc4cd0` (the changes of 3ek of P29, P31 and P33, built on `597ba37c07`), which makes it
  this patch's tip for the 20 files those changes touch, but for the integration branch's memtable pin in the two yaml
  files. The review of the restack found three texts of this patch that predate it, which the follow-up commit
  `7a8cae0db6` (2026-11-07; three review rounds; 4 files, +50/−35: production 2 files, +25/−17, tests 2 files, +25/−18)
  rewords: the class javadoc of `InternodeCompatibilityMode` said the mode applies the guards of `DSE_6`, and now says
  that `upgradesstables` and `recompress_sstables` run in `DSE_5_1`, every rewrite writing big `me`; the refusal of a
  start on the DSE 5.1 files (with `NONE`, and in `DSE_6` since P31's commit of 3ek; `service/StartupChecks.java`)
  advised `Set internode_compatibility_mode: DSE_5_1`, which this patch makes require `storage_compatibility_mode:
  DSE_5_1` and the big format too, and now names among its remedies `DSE_5_1 with storage_compatibility_mode: DSE_5_1
  and sstable.selected_format: big`, a text built for the DSE 5.1 files only, the refusals of the DSE 6 files with
  `NONE` and `DSE_6` keeping their bytes (`Dse51StartupChecksTest` asserts it); and
  `DseTransactionLogsTest.theNameHasNoFormatAndATypeDse51KnowsInDse51Mode` names the `DSE_5_1` logs with `me`, the
  version the mode writes, not `nb`, and the `DSE_6` case with `bb`. The follow-up commit is ported with P35, the two
  squashed, as `9c4245cb00` on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on the integration branch at
  `33069ae4e5` (P35's entry). With it, 64 files, +4 775/−490; production and configuration 36 files, +1 605/−228; tests
  28 files, +3 170/−262. The entry describes the patch as written; the points where it departs from the entry as planned
  are listed under "Deviations" below, and the eleven deviations of the PR body and its three other points for the owner
  wait on the owner's sign-off (9.7, items 45 to 54).
* Carried from P28 and P29 (their entries, 2026-11-06): the advice of the compressor refusal, which after P29's
  correction still starts the node without the mode and rewrites the tables named, writing `nb` where the rollback needs
  every sstable at `me`; the texts of the mode that P28 and P29 wrote and this patch makes false (the node writing `nb`,
  the offline tools `oa`, `oa` the newest big version a start in the mode accepts); and P29's limit
  `DSE_51_MODE_MAX_BIG_VERSION`, `oa`, with the `nb` assertion of `Dse51ModeSmokeTest`. *Resolved (P34 opened): the
  advice keeps every sstable at `me` (below), the texts are reworded for `me`, the limit is `me`, and
  `Dse51ModeSmokeTest` asserts `me` in the mode and `nb` after the flag drop.*
* Production:
  * The storage mode (`utils/StorageCompatibilityMode.java`): `DSE_5_1`, major 3, so every rule of a storage mode before
    5.0 applies to it as to `HCD_1`, and a rule of a mode before 4.0, which no other mode is, to it alone;
    `validateSstableFormat` refuses `bti`, as for `CASSANDRA_4`; `storageMessagingVersion()` gives `VERSION_40`, as for
    `HCD_1` (the hints leave it in P38). The comment of `storage_compatibility_mode` in the two yaml files lists it.
  * Configuration (`config/DatabaseDescriptor.java`; 9.2.4): internode `DSE_5_1` requires storage `DSE_5_1`, in place of
    P28's `HCD_1`, with a new text; storage `DSE_5_1` is refused without internode `DSE_5_1`, for the node and, from the
    configuration it reads, for a tool, which runs with the storage mode `NONE`; a checksum type other than CRC32
    (`cassandra.sstable.checksums.type`) is refused before anything of a client's configuration is changed, since the
    digest of `me` is `Digest.crc32`; `transient_replication_enabled` is refused; and the new `verifyDse51SSTableFormat`
    refuses a `BigFormat` loaded before the mode was applied (the class-initialisation caveat of 9.2.4). The WARN of
    `announceDse51Mode` names `me` through the new constant `InternodeCompatibilityMode.DSE_51_BIG_VERSION`.
  * The version written (`io/sstable/format/big/BigFormat.java`): `current_version` is `me` with a storage mode of major
    3, and for the tools and clients of the internode mode (`isDse51SSTableOutput()`), which run without the storage
    mode; `isCompatible` reads up to `o` while `me` is written; `Version.hasPre40Encoding()`
    (`io/sstable/format/Version.java`) marks the 3.x versions. In `service/StartupChecks.java`
    `DSE_51_MODE_MAX_BIG_VERSION` is `me`, so a start in the mode refuses `nb` and `oa`, with P29's text unchanged (9.7,
    item 54, on its remedies).
  * The components of `me`, which this software's `me` writer did not write as DSE 5.1.51 does: the old bloom filter
    layout (`utils/BloomFilterSerializer.java`, its assertion against the old layout gone;
    `utils/obs/IBitSet.serializeOldBfFormat`, a default method that refuses, so that implementations outside this tree
    still compile; `OffHeapBitSet`'s implementation, no longer test-only, now reading eight bytes at a time); a
    `CompressionInfo.db` without `maxCompressedLength` (`io/compress/CompressionMetadata.java`) and with every chunk
    compressed (`schema/CompressionParams.withEveryChunkCompressed`, applied to the 3.x versions by
    `io/sstable/format/DataComponent.java`, which checks that their compression layout matches), so a table's
    `min_compress_ratio` does not apply; the compression ratio of `Statistics.db` without the 4-byte chunk checksums, as
    3.x computes it (`io/compress/CompressedSequentialWriter.java`); P10's LIVE encoding of a complex deletion (decision
    3eh) in `me`, the local deletion time a 32-bit reader takes for LIVE, computed in 32 bits as such a reader adds it
    (`db/SerializationHeader.forSSTableVersion`, applied by `SSTableWriter.Builder`); the 3.x type names of the
    serialization header, a frozen tuple named without `FrozenType` and the clustering of a secondary index table by its
    partitioner alone (`Dse51ColumnTypes.sstableTypeName`); the tombstone histogram of `Statistics.db` with the maximum
    bin size 100 (`utils/streamhist/TombstoneHistogram.java`, a serializer of its own for the 3.x versions in the mode);
    and the deletion times capped in 2038 for the tools and clients of the mode too (`db/rows/CellData.java`; a javadoc
    of `db/rows/UnfilteredSerializer.java`). The ratio and the bin size are deviation 3.
  * Column types (new `schema/Dse51ColumnTypes.java`): a type DSE 5.1.51 cannot read (a vector, a non-frozen tuple, a
    class outside the types of Apache Cassandra 3.11 and DSE's geo and date-range types) is refused at DDL, in a table,
    a view or a user type (`cql3/statements/schema/AlterSchemaStatement.java`, P31's wrapper renamed
    `Dse51SSTableOutputCheck`, a statement refused for both its compression and a column type naming both after one
    prefix); in a received schema change, not applied, counted and logged at WARN
    (`schema/DefaultSchemaUpdateHandler.java`), a received type that does not parse refused by its text; at start,
    before the compressors, since its only remedy, the flag drop, ends the compressor check too
    (`service/CassandraDaemon.java` and the in-JVM `Instance`); and when the header is written, as a last line of
    defence (deviation 9).
  * Compression (`schema/Dse51Compressors.java`): a table's `min_compress_ratio` is refused at start, at DDL, in a
    received schema change and by JMX (deviation 6); at start, after `scrubDataDirectories` has removed the leftovers of
    unfinished transactions (`verifySSTablesAtStartup`, from `CassandraDaemon` and the in-JVM `Instance`), an sstable
    left on disk compressed with a compressor DSE 5.1 does not read, or encrypted, refuses the start, whatever its
    table's schema now says: only the tables and indexes of the schema are walked, symbolic links followed, the files
    named by table, three per table at most; a compression info file or a directory that cannot be read is logged at
    WARN, ten paths at most, and not refused (deviation 5). The advice of the refusals no longer starts the node without
    the mode: one more start in the mode with the new property
    `cassandra.internode_compatibility_mode.ignore_dse51_compression` (1.6), which turns the start refusals into WARNs;
    the compression changed with `allow_ddl`; `nodetool upgradesstables -a <keyspace> <table>`, which rewrites the
    sstables of the table and of its secondary indexes; and a restart in the mode without the property. A table named
    for its `min_compress_ratio` alone needs no rewrite.
  * Sstable rewrites (`service/StorageService.java`; a javadoc of `service/DseUpgradeGuards.java`): `upgradesstables`
    and `recompress_sstables` are no longer refused in `DSE_5_1`, where every rewrite writes `me` and they are the
    remedy of the compressor refusals; they stay refused in `DSE_6` and, outside the modes, while DSE peers remain
    (deviation 1).
  * Legacy secondary indexes (`index/internal/CassandraIndex.java`): in the mode, when the base table changes, the index
    table takes the new compression of its base at once, as a node-local override of the compression alone, as the
    compression set by JMX is, which the writers read; without it the index table keeps its old compression until a
    restart, and `upgradesstables -a` would rewrite its sstables with it (deviation 2).
  * Repair (`repair/RepairMessageVerbHandler.java`): an incremental repair prepare on a node in storage `DSE_5_1` is
    refused before the pending-compaction check, whoever coordinates it, logged at WARN with the session and the
    coordinator, counted, and answered with a failure response; full and preview repairs are prepared (deviation 8).
    `io/sstable/format/SSTableWriter.java` refuses a pending repair id for a 3.x version.
  * Streaming (`db/streaming/CassandraEntireSSTableStreamReader.java`): an entire-sstable stream of any version other
    than the big 3.x ones is refused before anything is written, and counted.
  * The texts of the mode that P28 and P29 wrote and this patch makes false, per 1.8: the comment of
    `internode_compatibility_mode` in `conf/cassandra.yaml` and `conf/cassandra_latest.yaml`, the javadocs of
    `InternodeCompatibilityMode`, of `Config.internode_compatibility_mode` and of `applyInternodeCompatibilityMode`, the
    WARN of `announceDse51Mode`, the javadocs of `StartupChecks`, and a comment of `db/lifecycle/LogRecord.java`
    (`me-11-big`); with them the texts the storage mode reaches: the refusal of the CIDR authorizer and of the mutual
    TLS authenticators (`auth/AuthConfig.java`, naming `storage_compatibility_mode DSE_5_1`), the javadoc of `allow_ddl`
    in `config/CassandraRelevantProperties.java`, a javadoc of `schema/DseSystemKeyspaces.java`, and the javadoc and the
    refusal of a sharded memtable in `schema/MemtableParams.java`, which name `DSE_5_1` beside `HCD_1` and
    `CASSANDRA_4`.
  * No file of `dse-me-writer-sources` is added: the fork's version-gated write code is used, as the study expected
    (9.2.4). The new files, `Dse51ColumnTypes` and the five of the tests, carry the IBM header (9.1's 1.3; 3eg, 3ej).
* Texts, all new or reworded in `DSE_5_1` only but for the memtable refusal (the PR body gives each in full): the two
  refusals of the settings that require each other (`internode_compatibility_mode DSE_5_1 requires
  storage_compatibility_mode DSE_5_1, found %s: …` and `storage_compatibility_mode DSE_5_1 requires
  internode_compatibility_mode DSE_5_1, found %s: …`, with a middle part of its own for `DSE_6`); the refusals of
  transient replication, of another checksum type and of a `BigFormat` loaded before the mode; the announcing WARN (`…
  the node writes big me sstables, which DSE 5.1 reads, …`); the column-type refusals at DDL, at start (the flag drop,
  with `ignore_dse_peers`, its only remedy), of a received change (a WARN) and of the header; the compressor refusals
  and WARNs with the new advice; the refusal of the sstables on disk, its WARN when the property is set (naming
  `allow_ddl`), and the WARN of a path that cannot be read; the repair refusal (`incremental repair is refused in
  storage_compatibility_mode DSE_5_1: …`, which advises a full repair coordinated by a node without the mode, with
  `stream_entire_sstables: false` on every node without the mode, until the flag is dropped and the `me` sstables
  rewritten) and its WARN line; the streaming refusal, which advises `stream_entire_sstables: false` on the sender; the
  writer's `sstable version me cannot hold the pending repair session <id>`; compatstatus's two new counters (`schema
  change with a column type DSE 5.1 does not read`, `entire sstable stream of a version DSE 5.1 does not read`).
* Tests: new `io/sstable/format/big/BigMeWriterTest` (P27's sstables rewritten byte for byte, below; flush, compaction,
  scrub and `upgradesstables` writing `me`; a LIVE complex deletion written for a 32-bit reader; a wide partition
  written with its row index, a round trip; `nb` and `oa` still read; a pending repair refused),
  `schema/Dse51ColumnTypesTest` (the types of Apache Cassandra 3.11 and DSE read, the others named; the names of a
  frozen tuple and of `PartitionerDefinedOrder`; DDL, user types, pushed changes and the start),
  `repair/RepairMessageVerbHandlerDse51Test` (the refusal, before the pending-compaction check; the other storage modes
  prepared), `db/streaming/CassandraEntireSSTableStreamReaderDse51Test` (only the 3.x versions streamed entire; the
  refusal before anything is written) and the in-JVM helper `dsecompat/Dse51NewNodes`, which starts the nodes of the
  `DSE_5_1` in-JVM tests in the mode from their first start; `DSE_5_1` cases in `io/sstable/LegacySSTableTest` (a `me`
  round trip through the writer; the rebuilt filter of `me` and of trie `aa` saved in its layout),
  `io/sstable/metadata/MetadataSerializerTest` (the fields of DSE 5.1's `me`),
  `io/compress/CompressedSequentialWriterTest` (every chunk compressed, no maximum compressed length, the ratio of 3.x
  asserted independently of LZ4), `db/SerializationHeaderTest` (the LIVE encoding, the type names, the refused types),
  `utils/BloomFilterTest` (the old layout from the serializer), `utils/StorageCompatibilityModeTest`,
  `config/Dse51ModeConfigTest`, `Dse51ModeToolTest` and `Dse51ModeClientTest` (the two settings, the checksum type,
  transient replication, the format loaded early, the version in the WARN), `schema/Dse51CompressorsTest`
  (`min_compress_ratio`, the start passed once with the property, the sstables left on disk named, an sstable not
  rewritten refusing the start, a directory that cannot be listed named apart, the compression of an index table),
  `service/Dse51StartupChecksTest` (`nb` and `oa` refused, `me` accepted), and in-JVM
  `dsecompat/Dse51CompressorsStartupTest` (the new advice followed, every sstable of the table and of its index at `me`
  after it; a column type refused before the compressors), `Dse51ModeSmokeTest` (its nodes in the mode from their first
  start; flush and compaction at `me`, every repair refused by the guards; after the flag drop the `me` sstables kept
  beside a new `nb`), `Dse6GuardsTest` (its `DSE_5_1` nodes on the new helper; `upgradesstables -a` and
  `recompress_sstables` run and write `me`, one refused request fewer) and `Dse6ViewStartupTest` (its `DSE_5_1` nodes on
  the new helper). The `DSE_5_1` cases of `db/commitlog/CommitLogDescriptorTest`, `hints/HintsDescriptorTest`,
  `auth/AuthConfigDse6Test` and `dsecompat/DseCommitLogReplayTest` take the new storage mode and its texts;
  `utils/SerializationsTest` and the microbench `BloomFilterSerializerBench` use the serializer in place of a test
  helper that was removed; the in-JVM `Instance` runs the new start checks as `CassandraDaemon` does. In the `DSE_6`
  test classes only their `DSE_5_1` cases change.
* Tests on P27's fixtures: `BigMeWriterTest` reads the six user sstables of P27's capture (`test_ks.t`, `wide`,
  `wide_by_v`, `sasi_t`, `compact_dense`, `compact_static`) and rewrites them, from the rows read in them, with this
  software's `me` writer, taking the host id and the commit log intervals of DSE's `Statistics.db`, which depend on the
  node: `Data.db`, `CompressionInfo.db`, `Digest.crc32` and `Statistics.db` are byte for byte identical for all six
  tables where the native LZ4 library loads, as on the machine of the gate (DSE 5.1.51 compressed with it); `Filter.db`,
  `Index.db` and `Summary.db` byte for byte everywhere; `TOC.txt` the same lines in another order, since this software
  writes its component set in its own order and readers, DSE 5.1 among them, take it as a set. Not compared, since no
  fixture holds them: an uncompressed table (`CRC.db`), a counter table, the row index blocks of a wide partition (no
  fixture partition is large enough: a round trip only), and the sstables of a secondary index.
* Implements: decisions 3ed, 3eg, 3eh (the LIVE encoding in `me`) and 3ej; analysis section 2, "`me` writer"; Q64.7,
  Q64.8, Q64.47 item 6; Q65.3.
* Waits on: the owner's sign-off of 9.7, items 45 to 54 (the PR body's deviations and its three other points); nothing
  else. The owner chose online (3ei); Q65 is answered (A65), F9 included (9.2.4).
* Gate as run on the patch branch (JDK 17), green: `BigMeWriterTest` (6; the byte comparison ran),
  `Dse51ColumnTypesTest` (11), `RepairMessageVerbHandlerDse51Test` (3), `CassandraEntireSSTableStreamReaderDse51Test`
  (2), `LegacySSTableTest` (17, 1 skipped, unchanged), `Dse51CompressorsTest` (19), `Dse51ModeConfigTest` (16),
  `Dse51ModeToolTest` (1), `Dse51ModeClientTest` (1), `Dse51StartupChecksTest` (18), `SerializationHeaderTest` (10),
  `MetadataSerializerTest` (9), `CompressedSequentialWriterTest` (15), `BloomFilterTest` (21, 2 skipped, unchanged),
  `StorageCompatibilityModeTest` (4), `CommitLogDescriptorTest` (22), `HintsDescriptorTest` (11), `AuthConfigDse6Test`
  (7), `DseCommitLogReplayTest` (28); the entry's `SSTableWriterTest` (5), `ScrubTest` (24, 2 skipped), `VerifyTest`
  (31, 1 skipped) and `StandaloneUpgraderTest` (5); `MetadataCollectorDse6Test` (4, unchanged),
  `InternodeCompatibilityModeTest` (21), `SerializationsTest` (gms 2, service 4, utils 3), `OffHeapBitSetTest` (6),
  `RepairMessageVerbHandlerOutOfRangeTest` (6), `StreamingTombstoneHistogramBuilderTest` (11), `CompressionMetadataTest`
  (28), `CassandraEntireSSTableStreamWriterTest` (2), `SchemaKeyspaceTest` (11), `CompressionParamsEncryptionTest` (13),
  `DseCompatRefusalsTest` (4), `Dse6UpgradeGuardsTest` (27), `Dse51UpgradeGuardsTest` (9), `CassandraIndexTest` (28);
  in-JVM `Dse51CompressorsStartupTest` (5), `Dse51ModeSmokeTest` (4), `Dse6GuardsTest` (9) and `Dse6ViewStartupTest`
  (2); `ant realclean` then `ant jar`, once (deviation 11); checkstyle and checkstyle-test. The unit classes ran on an
  earlier state of the commit, and those the last two review rounds touched again on the final commit; the in-JVM
  classes ran before the last rounds, and `Dse51CompressorsStartupTest` again on the final commit, whose last changes
  are texts and tests. On the integration branch, at the port: no run reported. The restack of 3ek (on `6a9457d797`,
  which differs from the head only in the merged texts and in a null guard of P33): the 20 unit classes the patch
  touches and `DseTransactionLogsTest`, `LogTransactionDse51Test`, `DseHintsFileTest`, `Dse6AccessControlCheckTest`,
  `Dse6NonCoreTracesTest`, green; in-JVM `Dse51ModeSmokeTest` (4), `Dse51CompressorsStartupTest` (5), `Dse6GuardsTest`
  (9), `Dse6ViewStartupTest` (2), green; on the head, `Dse51StartupChecksTest` (22), `Dse6AccessControlCheckTest` (39),
  `Dse51ModeConfigTest` (16), `CompatStatusTest` (19) and checkstyle, green. The follow-up commit, green:
  `Dse51StartupChecksTest` (22), `Dse6StartupChecksTest` (38) and `DseTransactionLogsTest` (26), and checkstyle (PR
  #120's body; its commit message names checkstyle-test too); on the integration branch, at the port with P35
  (`9c4245cb00`), the three again, green (P35's entry). Not run: the lab (9.5, cell 11); a write through the offline
  tools and a partial stream in at `me` (the tools' version is tested, no test writes through them); the two-node
  incremental repair case (deviation 8).
* Outside `DSE_5_1`: two changes, declared in the PR body (deviation 4; 9.7, item 47, an exception to 9.1's 1.2 for the
  owner to grant). (1) The bloom filter of a legacy big `m*` or trie `a*` (DSE 6.0, 6.7) sstable rebuilt when it is
  opened (its `Filter.db` missing, or its fp chance changed) is now saved in the old layout its version reads, in every
  mode, `NONE` and `DSE_6` included: before the patch it hit the serializer's assertion with `-ea`, and without `-ea` it
  was written in the new layout into an old-format file and misread at the next open; every node that ran the mode keeps
  `me` sstables after the flag drop, so the fix is not gated on the mode. (2) The refusal of a sharded memtable under a
  storage mode before 5.0 names `DSE_5_1` beside `HCD_1` and `CASSANDRA_4`. Every other new path is behind the `DSE_5_1`
  storage or internode mode (`isDse51CompatibilityMode()`, `isDse51SSTableOutput()`, the storage mode), or behind a 3.x
  version (`hasPre40Encoding()`), which nothing writes outside the mode; `HCD_1`, `CASSANDRA_4`, `UPGRADING` and `NONE`
  keep their versions and their reads. `DSE_6`: behaviour and texts unchanged but for (1); its tests unchanged but for
  their `DSE_5_1` cases.
* Deviations from the entry as planned (each folded in above; the PR body's numbers): (1) the guards of the mode let
  `upgradesstables` and `recompress_sstables` run in `DSE_5_1`, which the advice the entry planned needs (9.7, item 45);
  (2) the table of a legacy secondary index takes the base table's new compression at once in the mode, so that
  `upgradesstables -a` rewrites the index sstables with it, not in the entry (9.7, item 46); (3) `Statistics.db` needed
  two changes where the plan expected none, the tombstone histogram's maximum bin size and the compression ratio without
  the chunk checksums (9.7, item 48); (4) the bloom filter fix in every mode, for `m*` and trie `a*`, and the memtable
  text, where the entry said "Outside `DSE_5_1`: none" (9.7, item 47); (5) a new start check of the sstables on disk:
  without it, a table altered to LZ4 after a compaction wrote Zstd would start in the mode with an sstable DSE 5.1
  cannot open (9.7, item 49); (6) the refusal of a table's `min_compress_ratio` in `Dse51Compressors`, tested in
  `Dse51CompressorsTest`, not in `DatabaseDescriptor` and `Dse51ModeConfigTest` (9.7, item 50); (7) the entry's refusal
  of `nb` and `oa` sstables at import and refresh is covered by the guards of the mode, which refuse every import and
  refresh (9.7, item 52); (8) incremental repair: the guards already refuse repair throughout the mode on its nodes, and
  the new refusal is the participant's, whoever coordinates; its in-JVM case (a node past the flag drop coordinating) is
  left out, the refusal unit-tested (9.7, item 52); (9) the column-type refusals (vectors and more, at DDL, in received
  changes and at start) are wider than "the refusal of the vector type" (9.7, item 51); (10) the size, about twice the
  estimate (9.7, item 53); (11) the gate's "`ant realclean && ant jar` with each storage mode" run once, since the build
  does not read the storage mode, a setting of `cassandra.yaml` (9.7, item 52). Not among the PR body's deviations (its
  "Open" list): the start refusal of an unreadable column type offers only the flag drop (9.7, item 51); a compression
  info file that cannot be read is a WARN, not a refusal (9.7, item 49); the refusal of an entire-sstable stream of
  another version (9.7, item 52); and the review's proposal to name `sstableupgrade`, run with the node's configuration,
  as a remedy of P29's start refusal of `nb` and `oa`, declined by the patch as outside its scope and untested (9.7,
  item 54). Files not in the entry: with code, `AuthConfig` (a text), `AlterSchemaStatement`,
  `DefaultSchemaUpdateHandler`, `CassandraDaemon`, `CassandraIndex`, `CassandraEntireSSTableStreamReader`,
  `RepairMessageVerbHandler`, `StorageService`, `SSTableWriter`, `DataComponent`, `Version`,
  `CompressedSequentialWriter`, `CompressionParams`, `TombstoneHistogram`, `CellData`, `IBitSet`,
  `CassandraRelevantProperties` (the new property) and the new `Dse51ColumnTypes`; with comments and javadocs only,
  `Config`, `LogRecord`, `UnfilteredSerializer`, `DseSystemKeyspaces` and `DseUpgradeGuards`; in tests,
  `Dse51ModeToolTest`, `Dse51ModeClientTest`, the three new test classes `Dse51ColumnTypesTest`,
  `RepairMessageVerbHandlerDse51Test` and `CassandraEntireSSTableStreamReaderDse51Test`, the helper `Dse51NewNodes`, the
  in-JVM `Instance`, `Dse6GuardsTest`, `Dse6ViewStartupTest`, `CommitLogDescriptorTest`, `HintsDescriptorTest`,
  `AuthConfigDse6Test`, `DseCommitLogReplayTest`, `SerializationsTest` and the microbench `BloomFilterSerializerBench`.
  In the entry and not changed: `MetadataCollectorDse6Test` (as expected) and `StatsMetadata`, `MetadataSerializer`, the
  partition index, `Summary.db`, `CRC.db` and `TOC.txt` (no change needed, as the study found, but for the two fields of
  deviation 3, written by other classes).
* Found outside P34: `Row.toString` of a row with a non-frozen UDT ran out of memory in a test of the patch; the tests
  compare `Unfiltered` objects instead. A candidate issue, outside the series, not filed.
* Carried forward: to the runbook (9.5), the compressor remedy (one more start in the mode with
  `ignore_dse51_compression`, the `ALTER` with `allow_ddl`, `nodetool upgradesstables -a`), the rewrite of the `me`
  sstables after the flag drop before any incremental repair, and `stream_entire_sstables: false` on the nodes without
  the mode while some nodes are still in it; to the lab, cell 11, and P34's parts of cells 6 and 9, not run; to the
  owner, 9.7's items 45 to 54, item 54 with a follow-up commit on this patch if taken. The follow-up commit on the three
  texts the review of the restack found is done (`7a8cae0db6`, Status above), and so is the restack of 3ek.
* Size: M planned; ~500–800 production, ~1 100–1 500 test lines (the study); as opened 1 595 production and
  configuration lines and 3 145 test lines (9.3; the PR body rounds them to about 1 590 and 3 130), about twice the
  estimate, grown with the column-type refusals at five points (the new `Dse51ColumnTypes`, 404 lines), the start check
  of the sstables on disk and the new advice (`Dse51Compressors`, +414/−36), the two changes of `Statistics.db`, the
  refusals of repair, streaming and the settings, the yaml and javadoc texts (80 lines in the two yaml files), and their
  tests (the new `BigMeWriterTest`, 597 lines, `Dse51ColumnTypesTest` 391, `RepairMessageVerbHandlerDse51Test` 229 and
  `CassandraEntireSSTableStreamReaderDse51Test` 208); L as opened; not split (9.3; 9.7, item 53); 1 590 production and
  configuration lines after the restack of 3ek, and 1 605 production and configuration lines and 3 170 test lines with
  the follow-up commit, counted on the patch's diff against its base.

#### P35 — DSE 5.1 compatibility: preflight tool, node inspection

* Base: P34, at its follow-up commit `7a8cae0db6` (P34's entry). P22's design rests on DSE 6's layout
  (`metadata_directory`, the nodes files, the SAI pin, NodeSync); for 5.1 it is redesigned beside it, not in it.
* Status: opened (decision 3ei), draft PR #121 (`HCD-608: [P35] DSE 5.1 compatibility: preflight tool, node inspection`,
  label `dse6-split`), branch `dse51/p35-preflight-node-inspection` at `7cb24f201a` (one commit) on
  `dse51/p34-me-writer-storage-mode` at `7a8cae0db6`; eleven review rounds. Ported to the integration branch as
  `9c4245cb00`, squashed with P34's follow-up commit, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`, built on
  the integration branch at `33069ae4e5`. 16 files, +3 968/−162; production 10 files, +2 513/−160 (comments and javadocs
  included); tests 6 files, +1 455/−2. The entry describes the patch as written; the points where it departs from the
  entry as planned are listed under "Deviations" below, and the six deviations of the PR body wait on the owner's
  sign-off (9.7, items 57 to 60, deviations 3 and 6 in item 58, deviation 1 under item 55), with the size (item 61) and
  the departures not among the PR body's deviations (item 62).
* Carried from P27, P29, P30 and P33 (their entries): the configuration of DSE 5.1.51 as installed (P27); the names of
  the 5.1 marker and record, `dse51-upgrade-in-progress` and `dse51-peers-seen` (P29); P30's record
  `dse51-system-columns`, its `.tmp` file and its `.unreadable-*` copies, files of the upgrade deleted with the 5.1
  marker at the flag drop (P30); P33's markers of the features this software does not support, with the compaction
  strategy it no longer has (9.7, item 44, 3ek). *Resolved (P35 opened): the configuration read from P27's capture, as
  installed and as running; the 5.1 marker and record and P30's record with its `.tmp` file and `.unreadable-*` copies
  reported by their names (`MIXED_PHASE_MARKER`, `NODE_RAN_HCD`, `DSE51_SYSTEM_COLUMNS`), not blocking; the markers
  gathered with the rules of P33's start check, below.*
* Production:
  * The source choice (`tools/dsepreflight/DsePreflight.java`, `isDse51Node`): DSE 6's `nodes/local` (or `local.old`) in
    the metadata directory means DSE 6, as before; otherwise a `ds_version.txt` of the installation naming a release
    before DSE 6 means DSE 5.1 (a release other than 5.1.51 then refused by the inspection); otherwise, with no
    `ds_version.txt`, a `system.local` in big 3.x (`m*`) sstables means DSE 5.1; every other node takes the DSE 6
    inspection, unchanged. The usage and the help name DSE 5.1; the new option `--jvm-options <file>` names DSE 5.1's
    `jvm.options` (by default next to `cassandra.yaml`), refused on a node inspected as DSE 6 and with
    `--paxos-rollback`; the WARN of a big sstable opened offline without its bloom filter is quieted
    (`BigSSTableReaderLoadingBuilder`), as P23 quieted `StatsMetadata`; a DSE 5.1 report is printed with its identity
    from `system.local` and no SAI version to pin.
  * The inspection (new `tools/dsepreflight/Dse51NodeInspector.java`, 1 751 lines), the sibling of P22's
    `NodeInspector`, which is kept (risk 7.3.6): it reads `system.local`, `system.peers` and `system_schema` from their
    big sstables, the configuration (`cassandra.yaml`, `dse.yaml`, `jvm.options`) and the data, hints, commit log and
    metadata directories, and makes the checks below. The checks both inspections make are package-private helpers of
    `NodeInspector`, moved unchanged: the scan of the data and table directories, with the sstable classifier as a
    parameter; `transactionLogsUnreadable` and `checkDiskSpace`; `checkLiveCommands`, `checkLiveStatus`,
    `checkLiveSchema`, `checkLiveCompactions`, `checkLiveStreams` and `output`; `checkAuthentication`,
    `checkPartitioner` and `checkDseYamlFeatures`; `rootCause`, `isDseClass`, `loadable`, `withoutTocNames`,
    `compressorOf`, `seedsOf`, `string` and `address` widened to package-private; DSE 6's checks of the encrypted commit
    log, `hints_compression` and `system_info_encryption` split into private methods in place, DSE 5.1 having its own
    texts for them.
  * The reader (`tools/dsepreflight/DseTableReader.java`, `readBig`): opening a big sstable can delete a `Summary.db` it
    cannot load and write its `TOC.txt`, even offline (P25's entry), so each sstable is opened from a scratch copy in a
    new temporary directory: the small components copied, `Data.db` and `Index.db` linked symbolically; the copy is
    deleted without following the links, a failed deletion logged at WARN. The table is described by the serialization
    headers of its sstables, as for the trie reader, so the five DSE columns a compacted sstable names (Q66.1) are read
    as written; the trie reader of DSE 6 is unchanged.
  * `tools/dsepreflight/NodeLayout.java`: DSE 5.1 keeps its files where DSE 6 does (`/etc/dse/cassandra` and
    `/etc/dse/dse.yaml` for a package install, `resources/cassandra/conf` and `resources/dse/conf` for a tarball), so
    only `jvm.options` is added, read with Apache Cassandra 3.11's rule (`readJvmOptions`: the lines starting with `-`,
    split at whitespace).
  * The report (`tools/dsepreflight/NodeReport.java`): `FORMAT_VERSION` stays 1; a DSE 5.1 node's report has the fields
    of a DSE 6 node's, filled from `system.local` and `system.peers`, and a new section `dse51` (`source`, `DSE 5.1`;
    `start_rpc`, its JVM option, whether Thrift is on, `statusthrift` with `--nodetool`, the native ports, whether RLAC
    is enforced, the tool's Java, the TLS settings), absent from a DSE 6 report.
  * The live state (`tools/dsepreflight/LiveState.java`, `DSE51_COMMANDS`): `listendpointspendinghints`, `statusthrift`,
    no `nodesync` (Q64.66, Q66.7 item 5).
  * The aggregate (`tools/dsepreflight/ClusterAggregate.java`): a report with a `dse51` section is refused,
    `DSE51_REPORT`, blocking, until P36; DSE 6 reports are aggregated as before.
  * The server, no change of behaviour in any mode: `service/Dse6NonCoreTraces.java` gains the public `Dse51Markers`,
    the per-row rules of `verifyDse51AtStartup` through two extracted helpers, its `Feature` enum public;
    `db/Dse51SystemTables.java` makes the names of its record public and uses a constant for `.tmp`.
  * The new files, `Dse51NodeInspector` and the two of the tests, carry the IBM header (9.1's 1.3; 3ej).
* Checks (blocking unless said; the codes of the report):
  * the release (`DSE_RELEASE`, `INSTALLED_RELEASE_MISMATCH`, `INSTALLED_RELEASE_UNKNOWN` a warning): DSE 5.1.51 only,
    from `release_version` (`3.11.3.5151`) and `dse_version` of `system.local` and the installation's `ds_version.txt`
    (3ef; 9.7, item 3); the peers of `system.peers` (`MIXED_RELEASES`, `PEER_RELEASE`; `UPGRADED_PEERS` and `NO_PEERS`
    notes, `PEER_RELEASE_UNKNOWN` a warning);
  * every sstable big `me` with a numeric generation (`SSTABLE_FORMAT`; `SSTABLE_WITHOUT_TOC` a warning): older big
    versions, names from before Cassandra 2.2 included, need `upgradesstables` on 5.1 first (3ec);
  * Thrift (`THRIFT`): on unless `-Dcassandra.start_rpc` (read with `Boolean.parseBoolean`), or without it `start_rpc`
    (true by default and as installed, Q64.5, Q66.7), turns it off; with `--nodetool`, `nodetool statusthrift` is shown
    beside it, and Thrift running although off at start is a warning; the `connectedThriftClients` gauge is named, not
    read (deviation 2);
  * `-Dcassandra.force_3_0_protocol_version` and `-Denable-old-dse-state` set true (`JVM_OPTIONS`; 9.2.2; 9.7, item 5),
    from `jvm.options` (`JVM_OPTIONS_READ`, a note, names the other places to check; deviation 3); `-Ddse.solr.data.dir`
    and `solr_data_dir` of `dse.yaml` (`SOLR_DATA`);
  * the Java (`JAVA`, a note, or a warning when not 17): the JDK the tool, and so HCD 2.0, runs on; DSE's Java 8 is not
    seen (deviation 1; 9.7, item 55);
  * the snitch (`SNITCH`, `EC2_NAMING`, `IDENTITY_MISMATCH`, warnings): `DseSimpleSnitch`, `DseDelegateSnitch` and any
    other DSE class map to `GossipingPropertyFileSnitch` with the data center and rack of `system.local`
    (Q64.17 item 2);
  * RLAC (`ROW_LEVEL_ACCESS`, a warning when enforced, a note when `allow_row_level_security` is set but not enforced,
    nothing otherwise or when `cassandra.yaml` or `dse.yaml` cannot be read): whether DSE enforced it (`DseAuthorizer`,
    `authorization_options.enabled`, `allow_row_level_security`; Q66.8 item 6), reported beside P36's blocking check of
    the `DSE_RLACA` key, which it does not replace; never `UNRESTRICT ROWS` on a view, the remedy for a restricted view
    left to the upgrade owner until its trial (9.7, item 18, 3ek);
  * the native ports (`NATIVE_PORTS`): reported, and blocking while `native_transport_port_ssl` names a second port
    (Q66.10 item 4; 9.7, item 14);
  * non-core traces (`NON_CORE_WORKLOAD`, `SEARCH_INDEX`, `GRAPH_KEYSPACE`, `NON_CORE_KEYSPACE`, `ADVANCED_REPLICATION`,
    `TIERED_STORAGE`, `REMOVED_COMPACTION`, `UNREADABLE_SCHEMA`): P33's markers, gathered with the rules of the
    `DSE_5_1` start check (`Dse6NonCoreTraces.Dse51Markers`), over the workloads of `system.local` and `system.peers`,
    the keyspaces, the indexes and the compaction of the tables and views of `system_schema`, and `solr.data`;
    `DateTieredCompactionStrategy` in a group of its own, `REMOVED_COMPACTION`, its remedy the `ALTER` to
    `TimeWindowCompactionStrategy` on 5.1 before the first node (9.7, item 44, 3ek);
  * DSE 6's checks that apply to DSE 5.1 too, through the shared helpers (`AUTH_SCHEME`, `AUTH_CONFIG_CHANGE`,
    `SCHEME_PERMISSIONS`, `TRANSITIONAL_MODE`, `UNSUPPORTED_AUTH_CLASS`, `UNLOADABLE_CLASS`, `CONFIG_ENCRYPTION`,
    `AUDIT_LOGGING`, `DSEFS`; deviation 5);
  * encryption (`TDE_TABLE`, `TDE_COMMITLOG`, `HINTS_COMPRESSION`): `system_info_encryption` on, with P22's remedy, for
    DSE 5.1's two tables (`system.batches`, `system.paxos`; Q64.12 notes; TDE support itself out of scope);
    `transparent_data_encryption_options`, which in 5.1 encrypts the hints files too; `hints_compression`;
  * hints of version 1 only (`NON_DSE_HINTS`; `HINTS_UNREADABLE` and `PENDING_HINTS` warnings): a file whose header
    records an encryption (`EncryptingLZ4Compressor`, `EncryptingSnappyCompressor`, `EncryptingDeflateCompressor`, or an
    `encryption` section), a compression, a compressor HCD 2.0 does not have, or another parameter is blocking
    (`HINTS_COMPRESSION`), with the setting to change for each kind, only the names of parameters shown, never their
    values; commit log segments of version 6 only (`COMMITLOG_VERSION`; `COMMITLOG` a note), segment names whose version
    cannot be read included;
  * the files of the upgrade (`MIXED_PHASE_MARKER`, `NODE_RAN_HCD`, `DSE51_SYSTEM_COLUMNS`,
    `METADATA_DIRECTORY_ASSUMED`, notes): P29's `dse51-upgrade-in-progress` and `dse51-peers-seen` and P30's
    `dse51-system-columns` with its `.tmp` file and its `.unreadable-*` copies, read by their names, either a sign of an
    earlier run of HCD 2.0 on the node, rolled back; DSE 6's marker, or a record of DSE 6 peers that lists a peer or
    cannot be read, which refuse a start in `DSE_5_1` (`DSE6_UPGRADE_FILES`), checked fail-closed as the start check is
    (deviation 5);
  * the TLS settings (`TLS`, a note): the internode and client encryption, `protocol`, `algorithm` and `cipher_suites`
    reported, never blocking (Q66.9; deviation 4);
  * disk space for the `pre-hcd-<timestamp>` snapshot (`LOW_DISK_SPACE`), transaction logs that cannot be read
    (`TXN_LOG_UNREADABLE`) and the live state (`LIVE_*`), as for DSE 6, with DSE 5.1's commands;
  * the inputs and the run: `UNREADABLE_INPUT`, blocking for `jvm.options` (its remedy names `--jvm-options`) and the
    other inputs the blocking checks need, a warning or a note otherwise; `NOT_A_DSE_NODE` and `INSPECTION_ERROR`,
    blocking; `SSTABLES_ONLY`, a note: `system.local`, `system.peers` and `system_schema` are read from their sstables,
    so changes DSE has not flushed are not seen (the runbook flushes `system` and `system_schema` right before the
    tool); `DEFAULTS_ASSUMED` and `HINTS`, notes.
* Upgrade path: the report carries `internode_compatibility_mode: DSE_5_1`, `storage_compatibility_mode: DSE_5_1`,
  `paxos_variant: v1`, `sstable.selected_format: big` and `uuid_sstable_identifiers_enabled: false`;
  `native_transport_port`, marked required; the cluster name, `num_tokens` (from `system.local` when the yaml sets none)
  and the token settings, the partitioner, the seeds, the addresses and the storage ports; the snitch and
  `cassandra-rackdc.properties` mapped as above; the directories, `saved_caches_directory`, `cdc_raw_directory` and
  `internode_compression`; the encryption switches; and the authentication classes mapped.
* Texts, all new, the findings of the tool, given with their codes (the PR body quotes `THRIFT`, `REMOVED_COMPACTION`
  and `DSE51_REPORT` in full); none names a plan id or a document, which
  `DsePreflightTest.noTextOfTheToolHoldsAPlanDecisionId` checks over every literal of the package. The DSE 6
  inspection's findings, texts and order, the Paxos rollback's and those of the aggregate of DSE 6 reports are
  unchanged.
* Tests: new `tools/dsepreflight/Dse51PreflightTest` (32: each check, the node files unchanged, a damaged `Summary.db`
  and no `TOC.txt` included; the source choice; the report's `dse51` section; the hints header kinds, the IV of an
  encrypted header kept out of stdout, stderr and the JSON; `--jvm-options` refused with `--paxos-rollback`) and its
  fixture `Dse51NodeFixture`; `tools/dsepreflight/DsePreflightTest` (149: a new method of the source choice,
  `theInspectionIsChosenFromTheReleaseOfTheNode`, with `--jvm-options` refused on a DSE 6 node; `wrongUsageExitsWithTwo`
  changed, comparing the help with whitespace normalised, since the help names DSE 5.1), `DsePreflightToolTest` (4, one
  new: a DSE 5.1 node through `main` in a JVM without the mode), `DseNodeFixture` (a shared fingerprint) and
  `service/Dse6NonCoreTracesTest` (24, two extended: the schema traces of the markers matched against the start check in
  two scenarios). The DSE 6 tests keep their assertions but for `wrongUsageExitsWithTwo`.
* Tests on P27's fixtures: the configuration as installed and as running (`conf/dse-5.1.51/`); the compacted and flushed
  `system.local` and `system.peers` of node 1 and of the Search and Graph node (`workloads` a frozen set);
  `system_schema` and `system_auth`; the hints file and the commit log segment. Generated, where no capture holds the
  case: `ds_version.txt` (`DSVersion=5.1.51`), not captured; the rows of a table on `DateTieredCompactionStrategy` and
  of a view on `TieredCompactionStrategy`; other releases in `system.local` and `system.peers`; the keyspaces of
  Analytics and Graph and an index of DSE Search; a DSE 5.1 flush in progress; written as big `me` by the test JVM, a
  client in the DSE 5.1 mode (P34), and read back both there and through `tools/bin/dsepreflight` in a JVM without the
  mode; the hints headers with compressions and encryptions written by hand in DSE 5.1's layout.
* Implements: analysis section 1, P22 row (redesign); section 2, "Preflight for 5.1" and the preflight half of "Thrift";
  Q64.4, Q64.5, Q64.12, Q64.15, Q64.17, Q64.49, Q64.56, Q64.60, Q64.66; Q66.1, Q66.2, Q66.7, Q66.8, Q66.9, Q66.10.
* Waits on: the owner's sign-off of 9.7, items 57 to 62 (the PR body's deviations 2 to 6, the size and the departures
  not among its deviations), and the owner's choice of item 55 for a check of DSE's Java 8 (deviation 1); nothing else.
  F2, F6, F8, F10 and F11 are answered by A66 (9.6), and P27's capture confirms what it observed of them.
* Gate as run on the patch branch (JDK 17), green: `Dse51PreflightTest` (32), `DsePreflightTest` (149),
  `DsePreflightToolTest` (4), `ClusterAggregateTest` (36), `PaxosRollbackTest` (29), `Dse6NonCoreTracesTest` (24),
  `Dse51SystemTablesTest` (29); in-JVM `Dse51ModeSmokeTest` (4), run after the server-side refactor; `ant artifacts`,
  then `tools/bin/dsepreflight --help` from the tarball (exit 0); checkstyle and checkstyle-test. On the integration
  branch, at the port (`9c4245cb00`, with P34's follow-up), green: the touched tests (`Dse51PreflightTest`,
  `DsePreflightTest`, `DsePreflightToolTest`, `ClusterAggregateTest`, `PaxosRollbackTest`, `Dse6NonCoreTracesTest`,
  `Dse51SystemTablesTest`, `Dse51StartupChecksTest`, `Dse6StartupChecksTest`, `DseTransactionLogsTest`), in-JVM
  `Dse51ModeSmokeTest`, `ant artifacts` and the tarball's `--help`, checkstyle and checkstyle-test. Not run: the lab
  (9.5, cell 15: the tool on each 5.1.51 node of the matrix before the upgrade, with `DSE_HOME` set and not).
* Outside `DSE_5_1`: none in the server (the extracted helpers of `Dse6NonCoreTraces` and the public names of
  `Dse51SystemTables` change no behaviour in any mode); the tool is offline and read-only, and its DSE 6 inspection, the
  Paxos rollback and the aggregate of DSE 6 reports keep their findings, texts and order. One DSE 6 test changed,
  `wrongUsageExitsWithTwo` (Tests above).
* Deviations from the entry as planned (each folded in above; the PR body's numbers): (1) DSE's Java 8 is not checked:
  the tool runs on HCD 2.0's JDK and reports that one; a check of a Java 8 build without the fix of JDK-8177809, if the
  owner takes 9.7's item 55, would go in `Dse51NodeInspector.checkJava` and needs a new input for DSE's JDK (item 55);
  (2) the `connectedThriftClients` gauge is named, not read, since reading it needs a JMX client (9.7, item 57); (3)
  only `jvm.options` is read, with Apache Cassandra 3.11's rule, which DSE 5.1.51's `cassandra-env.sh` is taken to
  share, unrecorded by the collection (9.7, item 58); (4) TLS reported, never blocking, until the lab (cell 3) shows
  what JDK 17 and Java 8 cannot negotiate (9.7, item 59); (5) beyond the entry: DSE 6's checks applied to DSE 5.1
  (authentication, partitioner and `dse.yaml` features through the shared helpers; `TDE_COMMITLOG` and
  `hints_compression` with DSE 5.1's own code), DSE 6's marker and record blocking, fail-closed, unknown hints header
  parameters blocking, and the aggregate's `DSE51_REPORT` until P36 (9.7, item 60); (6) `ds_version.txt` looked for in
  the installation directory only, its place in a 5.1.51 package install not verified; without it the source choice
  falls back on `system.local`, and `INSTALLED_RELEASE_UNKNOWN` warns (9.7, item 58). Not among the PR body's
  deviations: `COMMITLOG_VERSION` and `NON_DSE_HINTS` blocking, as the entry's "blocking unless said" reads, where DSE
  6's inspection warns, `COMMITLOG_VERSION` extended to segment names whose version cannot be read (9.7, item 60); and
  (9.7, item 62) the snitch and JDK 17 checks warnings, as P22's are for DSE 6, where the same rule of the entry made
  them blocking; the DSE columns of `system.local` read through the sstables' serialization headers, not through P30's
  dropped system columns or `Dse51SystemTables.partitions()`; `NodeLayout` gains `jvm.options` only, DSE 5.1's paths
  being DSE 6's; and `DsePreflightTest.wrongUsageExitsWithTwo` changed, where the entry said "the DSE 6 methods
  unchanged". The size (9.7, item 61). Files not in the entry: with code, `ClusterAggregate`, `Dse6NonCoreTraces` and
  `Dse51SystemTables`; in tests, `Dse51NodeFixture`, `DseNodeFixture` and `Dse6NonCoreTracesTest`.
* Carried forward: to P36, the aggregate's `DSE51_REPORT`, which P36 lifts (P36's entry), and the report's `dse51`
  section with the identity from `system.local` and `system.peers` and the RLAC enforcement that words P36's remedy; to
  the runbook (9.5), Thrift off on every 5.1 node before the first node, one native port, the remedy for a restricted
  view still waiting on its trial, and `--jvm-options` for an installation that keeps `jvm.options` elsewhere; to the
  next questionnaire (9.5), the loop of DSE 5.1.51's `cassandra-env.sh` over `jvm.options` and the place of
  `ds_version.txt` in a package install; to the owner, 9.7's items 57 to 62, and item 55 with its landing spot; to the
  lab, cell 15, not run.
* Size: L; ~1 700 production, ~1 700 test lines planned (with A66; ~1 600 and ~1 600 before; the two file names carried
  from P29 and the record carried from P30 fit within it); as opened 2 513 production lines and 1 455 test lines (9.3),
  the production about half again the estimate and the tests below it, grown with the DSE 6 checks shared with DSE 5.1
  and the helpers moved for them (`NodeInspector`, +272/−116), the hints header kinds, the metadata files, the
  fail-closed DSE 6 files and the scratch reader (`DseTableReader`, +134/−1); the new `Dse51NodeInspector` holds 1 751
  of the production lines, the new `Dse51PreflightTest` 1 075 and `Dse51NodeFixture` 240 of the test lines; not split
  (9.7, item 61).

#### P36 — DSE 5.1 compatibility: preflight tool, schema inspection and cluster aggregate

* Base: P35, at `7cb24f201a` (P35's entry).
* Status: opened (decision 3ei), draft PR #122 (`HCD-608: [P36] DSE 5.1 compatibility: preflight tool, schema inspection
  and cluster aggregate`, label `dse6-split`), branch `dse51/p36-preflight-schema-inspection` at `c0b7521732` (one
  commit) on `dse51/p35-preflight-node-inspection` at `7cb24f201a`; five review rounds. Ported to the integration branch
  as `9b85bf3f6d`, on `3593a4c847`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`. 11 files, +1 864/−182, no
  new file; production 6 files, +924/−134 (comments and javadocs included); tests 5 files, +940/−48. The entry describes
  the patch as written; the points where it departs from the entry as planned are listed under "Deviations" below, and
  the four deviations of the PR body wait on the owner's sign-off (9.7, items 63 to 66), with the points the tests do
  not reach (item 67).
* Carried from P35 (its entry, 2026-11-07): the aggregate refuses every report of a DSE 5.1 node, `DSE51_REPORT`,
  blocking, until this patch aggregates them; the DSE 5.1 reports keep `FORMAT_VERSION` 1, their fields those of a DSE 6
  node's report, filled from `system.local` and `system.peers` (identity, release, peers), with their `dse51` section
  (`start_rpc` and Thrift, the native ports, whether RLAC is enforced, the tool's Java, the TLS settings). *Resolved
  (P36 opened): `DSE51_REPORT` lifted (9.7, item 60, point 4), the case of `Dse51PreflightTest` that pinned it now
  `theAggregateChecksTheReportsOfDse51Nodes`; the DSE 5.1 reports aggregated by DSE 6's rules and three more (below);
  whether RLAC is enforced words the remedies of the tables and views restricted to rows; DSE 6 reports aggregated as
  before.*
* Carried from P33 (its entry): the warning of proxy grants (9.7, item 41); the remedies of item 18; for a table, the
  `REVOKE` of its `rows/` grants after `UNRESTRICT ROWS`, which does not revoke them and whose leftovers P33 refuses.
  *Resolved (P36 opened): `PROXY_GRANT` a warning; the `rows/` grants blocking; the remedy for a restricted view stated,
  marked as not validated; the leftover row reported, with no repair (below).* *Since the local trial of item 18
  (2026-11-07): the remedy validated as stated, the repair of the leftover row chosen; the texts' follow-up proposed
  (9.7, item 64; below).*
* Production:
  * The schema inspection (`tools/dsepreflight/SchemaInspector.java`, +507/−37): a DSE 5.1 flavour,
    `SchemaInspector.forDse51`, beside DSE 6's, with the same parsers (types, table parameters, columns, views, dropped
    columns, functions, triggers, access controls) on the rows of `system_schema` and `system_auth.role_permissions`
    read from their big `me` sstables through P35's scratch reader, and with what DSE 5.1 has and lacks: no
    `hidden_columns`, `graph_engine`, `vertices` or `edges` (Q64.53), so a view needs no hidden column (views at version
    0, Q64.24); Geo and `DateRange` types as for DSE 6 (Q64.56 item 2); the keyspaces `system` and `system_schema`,
    which DSE 5.1 lists in its schema (DSE's compact `system.IndexInfo` among them), left out, as HCD 2.0's schema load
    skips them; the keyspaces P35's markers report (DSE Analytics, Search, Graph, Advanced Replication, and the DSEFS
    keyspace `dse.yaml` names) left out too, since their remedy drops the keyspace, so that their tables get no second
    remedy; `DateTieredCompactionStrategy`, tiered storage and in-memory tables left to the markers, not reported again
    as classes HCD 2.0 cannot load (9.7, item 44, 3ek); no check of the replication (deviation 1). Every new branch is
    gated by the DSE 5.1 flavour; an `AssertionError` or `FSError` of the reader is caught for DSE 5.1 only
    (`UNREADABLE_SCHEMA`), DSE 6 still rethrowing it.
  * The node inspection (`tools/dsepreflight/Dse51NodeInspector.java`, +169/−61): the schema inspection runs after the
    configuration, whose settings tell whether DSE enforces RLAC; P35's markers take the rows it read
    (`SchemaInspector.rowsOf`), so `system_schema` is read once, and P35's own reads of `system_schema` and its
    `UNREADABLE_SCHEMA` of the markers are gone, now one finding of the schema inspection; three new steps of the
    upgrade path, `Schema`, `Materialized views` (with "a RESTRICT ROWS on a view is in the schema of the node that ran
    it only: aggregate the reports of every node") and `Security`, each saying "not checked completely" when a table
    could not be read or the inspection failed; `SSTABLES_ONLY` names `system_auth` too, with a third flush, `nodetool
    flush system_auth`; the catch of the inspection widened to `FSError`; a DSE 5.1 report gains `inputs.schema`, DSE
    6's summary of the schema (`keyspaces`, `tables`, `views`, `keyspace_names`) and `keyspaces_left_out` (`system`,
    `system_schema` and the keyspaces of the markers), which a DSE 6 report does not have.
  * The report (`tools/dsepreflight/NodeReport.java`, +14/−0): `FORMAT_VERSION` stays 1; `NodeReport.Dse51` gains
    `restricted_views` and `view_table_rows`, null when the schema or its views could not be read, or the inspection
    failed.
  * The aggregate (`tools/dsepreflight/ClusterAggregate.java`, +177/−26): `DSE51_REPORT` lifted; DSE 5.1 reports
    aggregated by the same rules as DSE 6's, their identity from `system.local` and `system.peers`, which the texts name
    when every report is of a DSE 5.1 node, with DSE 5.1 remedies for `MIXED_RELEASES`, `NO_PEERS_RECORDED`,
    `MISSING_REPORT`, `INTERNODE_TLS` and `NO_GRANTS_READ`; new: `DSE_RELEASE`, a DSE 5.1 node not at 5.1.51;
    `MIXED_SOURCES`, DSE 5.1 reports beside DSE 6 ones, blocking; `RESTRICTED_VIEW` and `VIEW_TABLE_ROW`, each view or
    row named with the nodes whose schema holds it; `VIEWS_NOT_KNOWN`, an info, blocked DSE 5.1 reports without their
    views; a ready DSE 5.1 report without `restricted_views` or `view_table_rows` unreadable, so that it is never taken
    for none.
  * `tools/dsepreflight/NodeInspector.java` (+5/−5): `partitioner`, `authorizationEnabled` and `dsefsKeyspace` made
    package-private static helpers that take the layout, their bodies unchanged.
  * The server, no change of behaviour in any mode: `service/Dse6NonCoreTraces.java` (+52/−5) gains
    `isDse51CompactionTrace`, `dse51TracedKeyspaces` and `Dse51Markers.dsefsKeyspace`, for the tool, and its check of a
    graph's private keyspace is moved to a helper, unchanged.
* Checks of the schema of a DSE 5.1 node (blocking unless said; the codes of the report):
  * `SASI_INDEX`: an index of `org.apache.cassandra.index.sasi.SASIIndex`: HCD 2.0 has no SASI, so an upgraded node
    loads it as an index that does nothing, the queries using it fail there, and it writes no SASI file for the data it
    stores, which a node rolled back to DSE 5.1 then misses (9.2.6, Q64.23 item 2); remedy `DROP INDEX` on DSE 5.1;
  * `RESTRICTED_VIEW`: a view whose `extensions` hold the key `DSE_RLACA` in this node's schema, named with its tenant
    column (DSE 5.1 keeps a `RESTRICT ROWS` on a view on the node that ran it only, P27's capture); remedy, as 9.7's
    item 18 decides (3ek): `REVOKE` of its `rows/` grants, the view dropped and created again without the restriction,
    marked "this remedy is not validated on DSE 5.1.51 nodes yet: confirm it with the upgrade owner before running it"
    (`SchemaInspector.VIEW_REMEDY_NOT_VALIDATED`), and never `UNRESTRICT ROWS` on a view; a restricted view with a
    leftover row beside it is not to be dropped before that row's repair is chosen;
  * `VIEW_TABLE_ROW`: a row of `system_schema.tables` with the name or the id of a view of its keyspace, the row a
    failed `UNRESTRICT ROWS` on the view leaves, by the rule of P33's start refusal, over every keyspace, the left-out
    ones included; no repair is given, none being validated: the node is not to be upgraded, and the upgrade owner is
    told before DSE is stopped on it;
  * `ROW_LEVEL_ACCESS`, DSE 6's code with DSE 5.1 remedies: a table whose `extensions` hold `DSE_RLACA` (Q66.8 items 2
    and 6), remedy `UNRESTRICT ROWS` on DSE 5.1, then the `REVOKE` of its `rows/` grants; the `rows/` grants of
    `system_auth.role_permissions`, blocking whether or not a table is still restricted, since P33 refuses them at start
    and `UNRESTRICT ROWS` leaves them (Q66.8, the statement's item 3), remedy `REVOKE` of each on DSE 5.1; the remedies
    of tables and views restricted to rows worded by P35's report of whether the node enforces RLAC (the access of the
    readers by rows given first, where it is enforced or unknown);
  * `PROXY_GRANT`, a warning, as P23's for DSE 6 (9.7, item 41): the `PROXY.LOGIN` and `PROXY.EXECUTE` grants;
  * DSE 6's checks on DSE 5.1's rows: `COMPACT_STORAGE`, its remedy `DROP COMPACT STORAGE` on DSE 5.1, which needs every
    sstable at `me` and has no gate (Q64.56 item 1.4); `UNLOADABLE_*`, `TDE_TABLE`, `LEGACY_AUTH_TABLES`,
    `JAVASCRIPT_UDF`, `UDF_LANGUAGE`; `TRIGGER` and `DSE_ONLY_*`, warnings;
  * `UNREADABLE_SCHEMA`: a table of `system_schema` or `role_permissions` that cannot be read, a damaged big sstable
    included.
* Not checked here: a table or view compacted by `DateTieredCompactionStrategy`, which P33 refuses at start and P35
  reports through P33's markers (9.7, item 44, 3ek).
* Texts, all new but for the DSE 6 codes whose remedies they word for DSE 5.1, the findings of the tool and the steps of
  its upgrade path (the PR body quotes `SASI_INDEX`, `RESTRICTED_VIEW`, `VIEW_TABLE_ROW`, `ROW_LEVEL_ACCESS`,
  `MIXED_SOURCES` and `DSE_RELEASE`); none names a plan id, which `DsePreflightTest.noTextOfTheToolHoldsAPlanDecisionId`
  checks over every literal of the package. P35's texts changed: its `ROW_LEVEL_ACCESS` of the settings names the
  decided remedy for a view (dropped and created again, not validated yet) instead of "ask the upgrade owner"; its
  `UNREADABLE_SCHEMA` of the markers is now the schema inspection's; its `SSTABLES_ONLY` names `system_auth` and three
  flushes. The DSE 6 inspection's findings, texts and order and those of the aggregate of DSE 6 reports are unchanged.
* Tests: `tools/dsepreflight/Dse51PreflightTest` (42, 10 new: P27's schema as DSE 5.1.51 left it, blocking; the `rows/`
  grants; the remedies following whether DSE enforces RLAC; a table row with the id of a view; the tables of the
  markers' keyspaces left to them; names that need quotes; an encrypted table; a DSEFS keyspace named in `dse.yaml`; the
  geo and date range types, with a type this software does not have as the negative control; a failed inspection of the
  schema, no all-clear; P35's case of the aggregate now `theAggregateChecksTheReportsOfDse51Nodes`, and P35's
  `SSTABLE_FORMAT` case of an `mc` sstable in `role_permissions` moved to a user table, which the tool checks by its
  file names only), `tools/dsepreflight/ClusterAggregateTest` (43, 7 new: DSE 5.1 reports aggregated; a view restricted
  on one node named for that node; other releases and DSE 6 reports refused; the texts naming `system.local` and
  `system.peers`; incomplete DSE 5.1 reports not taken for none; a missing report in the mixed phase; no grant read,
  warned of), `service/Dse6NonCoreTracesTest` (25, one new, `dse51TheDsefsKeyspaceOfDseYaml`, two extended), the fixture
  `Dse51NodeFixture` (`deleteRows`, timestamps above the sstables' own) and `DsePreflightToolTest` (4, its DSE 5.1 case
  now expecting the schema findings beside `THRIFT`). No DSE 6 test assertion changed.
* Tests on P27's fixtures: node 1's `system_schema` as DSE 5.1.51 left it (its two compact tables, its SASI index, its
  table `rlac` and view `rlac_by_v` restricted to rows, and the leftover row `rlac_by_v` of `system_schema.tables`);
  node 1's `system_auth.role_permissions`, with its proxy grants; node 1's configuration, which enforces RLAC.
  Generated, where no capture holds the case, written as big `me` by the test JVM, a client in the DSE 5.1 mode (P34):
  the `rows/` grants of the role `reader` (listed by the capture, but its partition is not in node 1's replica); node 1
  with its schema changes made, for the tests that need a ready node (the compact tables and the SASI index dropped, the
  restrictions removed, the leftover row deleted), as row deletions and rewrites timestamped above the sstables' own
  cells; a view with the id of a table, an encrypted table, CFS's compact table, a DSEFS keyspace named in `dse.yaml`,
  geo and date range columns, mixed-case names and a replication that cannot be read; the reports of nodes 2 and 3 for
  the aggregate, made from node 1's with their identity from its `system.peers`.
* Implements: analysis section 1, rows P23 and P24; section 2, "COMPACT STORAGE"; Q64.21, Q64.23, Q64.24, Q64.53,
  Q64.56; Q66.8.
* Waits on: the owner's sign-off of 9.7, items 63 to 67 (the PR body's deviations 1 to 4 and the points the tests do not
  reach), item 64 now with the follow-up texts proposed after the local trial of item 18 (below). Items 45 to 62, open,
  change none of P36's code as written. The local trial of 9.7's item 18, run locally as P27's capture was (decision
  3bz; 9.5), on a local three-node DSE 5.1.51 cluster, is done (2026-11-07).
* Validated by the local trial of item 18 (2026-11-07; 9.7, item 18, its results): the remedy `RESTRICTED_VIEW` states
  works as written, and `DROP MATERIALIZED VIEW` alone also removes the view's `rows/` grants; the repair of the row
  `VIEW_TABLE_ROW` reports, on a node still running, is the `DELETE` of that row of `system_schema.tables` as a
  superuser on that node, a drain, a restart, `nodetool describecluster`, then the remedy for the view, the runbook
  carrying the repairs of a node already down; after a restart of the node that ran `RESTRICT ROWS` on a view, the other
  nodes hold the view's key too, so any node's report may show it. Proposed, open to the owner (item 64; no code changed
  yet): a follow-up commit on this patch that removes `SchemaInspector.VIEW_REMEDY_NOT_VALIDATED` and its javadoc, and
  the marker of every text that carries it (`RESTRICTED_VIEW`, the aggregate's `RESTRICTED_VIEW`, the `Materialized
  views` step of the upgrade path and P35's `ROW_LEVEL_ACCESS` of the settings), and adds that `DROP MATERIALIZED VIEW`
  also removes the view's `rows/` grants; words "keeps a RESTRICT ROWS on a view in the schema of the node that ran it
  only" (`SchemaInspector`, `ClusterAggregate`; "is in the schema of the node that ran it only" in the `Materialized
  views` step) as "… only until that node restarts; after it, the other nodes take it from that node's schema"; gives
  `VIEW_TABLE_ROW` the repair of a running node in place of "no repair is validated yet", pointing to the runbook for a
  node already down, and never `UNRESTRICT ROWS` on a view; and replaces `RESTRICTED_VIEW`'s "do not drop <view> before
  the upgrade owner has chosen the repair…" by "repair the row VIEW_TABLE_ROW names beside it first (a DROP MATERIALIZED
  VIEW on that node fails and leaves the row without columns)", and the same wait in the aggregate's `RESTRICTED_VIEW`
  and in the `Materialized views` step reworded alike; the tests' expected texts with them.
* Decided (3ek; 9.7, items 18, 41 and 44), applied as the patch is written: the blocking checks of a view's `DSE_RLACA`
  key and of the leftover row on every node, the aggregate naming the nodes; the remedy for a restricted view (dropped
  on 5.1 and created again without the restriction), stated before the trial and marked as not validated; the repair of
  the leftover row left to the trial; the warning of proxy grants, as P23's `PROXY_GRANT` for DSE 6; no check of
  `DateTieredCompactionStrategy` here.
* Gate as run on the patch branch (JDK 17) and at the port (`9b85bf3f6d`), green: `Dse51PreflightTest` (42),
  `ClusterAggregateTest` (43), `DsePreflightTest` (149), `DsePreflightToolTest` (4), `PaxosRollbackTest` (29),
  `Dse6NonCoreTracesTest` (25); checkstyle and checkstyle-test. Not run: the lab (9.5, cell 16: the aggregate of the
  reports of the matrix's nodes).
* Outside `DSE_5_1`: none in the server (the new public helpers of `Dse6NonCoreTraces` and its moved check change no
  behaviour in any mode); the tool is offline and read-only, and its DSE 6 inspection and the aggregate of DSE 6 reports
  keep their findings, texts and order: every new branch of `SchemaInspector` is gated by its DSE 5.1 flavour, and the
  aggregate uses DSE 6's texts unless every report is of a DSE 5.1 node.
* Deviations from the entry as planned (each folded in above; the PR body's numbers): (1) no check of the replication
  for DSE 5.1 (`SYSTEM_AUTH_REPLICATION`, `KEYSPACE_REPLICATION`): DSE 6's checks and texts rest on the nodes files, and
  a node started in `DSE_5_1` mode falls back to its own replica of `system_auth` after the wait (9.7, item 43); the
  review noted that this does not cover client authentication during the mixed phase (9.7, item 63); (2) the remedy for
  a view restricted to rows stated before the local trial, as 3ek decides, marked as not validated, while P33's start
  refusal (`Dse6AccessControlCheck.restrictedViewsAdvice`) still says "No remedy is validated yet" for the same views
  (9.7, item 64); (3) beyond the entry: the keyspaces of the markers and the DSEFS keyspace of `dse.yaml` left out of
  the schema checks and reported once; the aggregate's `MIXED_SOURCES`, `VIEWS_NOT_KNOWN` and the refusal of a ready DSE
  5.1 report without its view lists; the DSE 5.1 remedies of the aggregate's texts; P35's `ROW_LEVEL_ACCESS` text and
  its `UNREADABLE_SCHEMA` of the markers, now one finding of the schema inspection; P35's `SSTABLE_FORMAT` test of an
  `mc` sstable in `role_permissions` moved to a user table (9.7, item 65); (4) the size (9.7, item 66). Not among the PR
  body's deviations: P35's `SSTABLES_ONLY` text, which names `system_auth` and a third flush (9.7, item 65); the
  leftover row reported with no repair, where the entry planned "the repair the local trial chooses", which waited on
  the trial (the repair since chosen by the trial, 2026-11-07, the text proposed under item 64); and the points the
  tests do not reach (9.7, item 67). Files not in the entry: with code, `Dse51NodeInspector`, `NodeInspector`,
  `NodeReport` and `Dse6NonCoreTraces`; in tests, `Dse6NonCoreTracesTest`, `Dse51NodeFixture` and
  `DsePreflightToolTest`.
* Carried forward: to the runbook (9.5), `DROP COMPACT STORAGE` and the drop of every SASI index on DSE 5.1, the
  `REVOKE` of a table's `rows/` grants after `UNRESTRICT ROWS`, the remedy for a restricted view marked as not validated
  until the trial, the flush of `system_auth` before the tool, and the aggregate of every node's report to find the
  views restricted on one node only; to the local trial (9.7, item 18), the remedy for a restricted view and the repair
  of the leftover row, after which P33's text and P36's marker are aligned (item 64): the trial done (2026-11-07), the
  remedy validated and the repair chosen, the alignment proposed under item 64; to the runbook too, since the trial, the
  repairs of the leftover row and the ban on `nodetool resetlocalschema` (9.5); to the owner, 9.7's items 63 to 67; to
  the lab, cell 16, not run. Nothing to P37.
* Size: M; ~650 production, ~850 test lines planned (with A66, the check of the `DSE_RLACA` key; ~600 and ~800 before);
  as opened 924 production lines and 940 test lines (9.3), the production about 1.4 times the estimate, grown with the
  leftover row checked over every keyspace, the keyspaces left out, the failure paths and the aggregate's DSE 5.1 texts
  (`SchemaInspector`, +507/−37; `ClusterAggregate`, +177/−26; `Dse51NodeInspector`, +169/−61), the tests about 10% above
  theirs (`Dse51PreflightTest`, +582/−30; `ClusterAggregateTest`, +261); not split (9.7, item 66).

#### P37 — DSE 5.1 compatibility: preflight tool, Paxos rollback and rollback inspection

* Base: P36, at `c0b7521732` (P36's entry).
* Status: opened (decision 3ei), draft PR #123 (`HCD-608: [P37] DSE 5.1 compatibility: preflight tool, Paxos rollback
  and rollback inspection`, label `dse6-split`), branch `dse51/p37-preflight-paxos-rollback` at `cd79abe8f2` (one
  commit) on `dse51/p36-preflight-schema-inspection` at `c0b7521732`; seven review rounds. Ported to the integration
  branch as `4bdfda255d`, on `74ff5ab272`, on `dse-to-cc5-split-fixes` and `dse-to-cc5-integration`. 18 files,
  +3 252/−118, four of them new; production 10 files, +1 497/−110 (comments and javadocs included; the PR body gives
  about +1 470/−110, below the count); tests 8 files, +1 755/−8. The entry describes the patch as written; the points
  where it departs from the entry as planned are listed under "Deviations" below, and the seven deviations of the PR
  body wait on the owner's sign-off (9.7, items 68 to 72), with the texts the tool shows in every run (item 73), a text
  of P35 left as it is (item 74), the points the tests do not reach (item 75) and the saved caches directory, which no
  option sets (item 76).
* Carried from P31 (its entry, 2026-11-07): after P31 `dsepreflight`'s Paxos rollback still stops below `VERSION_40` and
  lists a proposal stored at 10 or 11 as "neither DSE 6 nor HCD 2.0"; this patch makes it decode the DSE 5.1 rows with
  P31's mapping (P31's PR body names P35, but the Paxos rollback is this patch's). *Resolved (P37 opened): a proposal
  stored at 10 or 11 on a node going back to DSE 5.1 is DSE 5.1's, decoded through `DseCompat.storedDecodingVersion`
  (below).*
* Carried from P29 and P30 (their entries): the names of the 5.1 marker and record, `dse51-upgrade-in-progress` and
  `dse51-peers-seen` (not DSE 6's); P30's record `dse51-system-columns`, its `.tmp` file and its `.unreadable-*` copies,
  files of the upgrade deleted with the 5.1 marker at the flag drop; and P30's rule that a node gone back to DSE 5.1
  must not keep both the 5.1 marker and the record, or its next upgrade keeps and loads the earlier record, this patch
  settling which the rollback removes (9.7, item 22, 3ek). *Resolved (P37 opened): the rollback keeps the 5.1 marker, as
  for DSE 6, and removes the record and its `.tmp` file; the check lists the record for removal, and P35's node
  inspection blocks a node that kept both (below; 9.7, item 69).*
* Carried from P33 (its entry): the sentence of the refusal of the workloads DSE 5.1 stored, which tells the rollback to
  delete the 5.1 marker and P30's record, reworded to the record only if this patch keeps the marker (9.7, item 39,
  3ek). *Resolved (P37 opened): reworded (below).*
* Production:
  * The rollback check (`tools/dsepreflight/Dse51RollbackInspection.java`, new, 931 lines; the option
    `--rollback-check`): on a drained HCD 2.0 node in `DSE_5_1` mode about to go back to DSE 5.1.51, before the restore
    of `system` and `system_schema` and before DSE 5.1 starts. It reads file names, the descriptors of the hints files,
    the entries of the commit log segments (counted through a `CommitLogReader` subclass, never decoded) and the
    sstables of `system.local` and `system.peers` of the data directories, from scratch copies
    (`DseTableReader.readBig`), and never writes to the node's files; the directories come from DSE's `cassandra.yaml`,
    or from `--commitlog-dir`, `--hints-dir` and `--metadata-dir` where HCD 2.0's `cassandra.yaml` sets others, the
    saved caches directory from DSE's `cassandra.yaml` or DSE's default only, no option setting HCD 2.0's (9.7,
    item 76); the snapshot is the one `--snapshot` names, whatever its tag, else the only complete `pre-hcd-*` one. Its
    report (`kind` `dse51_rollback_check`, `FORMAT_VERSION` 1, written with `--json`) holds, beside the findings, the
    version-1 hints files by the host their descriptor names (`hints_by_target`), what the rollback removes
    (`to_remove`: the commit log segments, the saved caches, which DSE 5.1 ignores anyway, Q64.11 item 2,
    `dse51-system-columns` and its `.tmp`), what it may remove (`may_remove`: the SAI component files) and what it keeps
    (`kept`: `dse51-upgrade-in-progress`, `dse51-peers-seen`, the `.unreadable-*` copies of the record, the version-1
    hints files with their `.crc32` and `-Statistics.hints` companions, the snapshot). Exit codes: 0 when the node can
    go back to DSE 5.1 (warnings allowed), 1 on a blocking finding, 2 on a usage or inspection error. The printed report
    states its precondition, not verified by the tool: HCD 2.0 stopped after a successful drain, `system` and
    `system_schema` not restored yet, DSE 5.1 not started.
  * The Paxos rollback (`tools/dsepreflight/PaxosRollback.java`, +231/−37; `PaxosRollbackReport.java`, +10/−1):
    `--paxos-rollback` tells a node going back to DSE 5.1 as the node inspection tells a DSE 5.1 node
    (`DsePreflight.isDse51Node`: DSE 6's `nodes/local` first, then `ds_version.txt`, then big `m*` sstables of
    `system.local`); on such a node the big sstables, DSE 5.1's `me` and HCD 2.0's `me` in `DSE_5_1` mode, are read from
    scratch copies (`DseTableReader.readBig` with a snapshot, and the new `readBigSSTable`); the data centers come from
    `system.local` and `system.peers` of the `pre-hcd-<timestamp>` snapshot, DSE 5.1 having no nodes files, and the
    texts that name "the nodes files" name those tables instead (`--dc` checked against `system.local`,
    `EverywhereStrategy` counted from them); a proposal stored at 10 or 11 is DSE 5.1's (`written_by` `DSE 5.1`),
    decoded through P31's `DseCompat.storedDecodingVersion` (the 3.0 layout read at `VERSION_40`), one at `VERSION_40`
    HCD 2.0's, and one at a DSE 6 version or below 3.0 listed without being decoded, with a note; the open-round rule
    unchanged (Q64.62 notes); the report gains `rollback_to: DSE 5.1`, absent for DSE 6, and its title names DSE 5.1.
  * The command line (`tools/dsepreflight/DsePreflight.java`, +107/−10): the new mode `--rollback-check`, which takes
    only its own options (`ROLLBACK_CHECK_OPTIONS`) and refuses a node inspected as a DSE 6 node; `--snapshot` taken by
    both rollback modes; `--paxos-rollback --rollback-check` refused; the usage, the help and the descriptions of `--dc`
    and `--snapshot` name the new mode and DSE 5.1's source in every run (9.7, item 73).
  * The node inspection (`tools/dsepreflight/Dse51NodeInspector.java`, +75/−23): the files HCD 2.0 writes in the
    metadata directory read by its listing first, then by name, a marker that cannot be seen counted as there, as the
    start of HCD 2.0 counts it; P30's record beside the 5.1 marker now blocking (`DSE51_SYSTEM_COLUMNS`), the safety net
    of a rollback made without the check, worded for a directory only partly readable ("or may hold it: its presence
    cannot be checked", "not listed, but HCD 2.0's start cannot check it and counts it as there", "may have kept"), its
    remedy the deletion of the record and its `.tmp`, the marker kept; the record without the marker, its `.tmp` and its
    `.unreadable-*` copies still an info.
  * Shared helpers (`tools/dsepreflight/NodeInspector.java`, +49/−9; `DseTableReader.java`, +58/−9):
    `NodeInspector.hintsFileHeader` (version, host id, parameters; `hintsFileParameters` delegates to it),
    `NodeInspector.RUN_AS_DSE_USER` and `POINT_AT_DATA_DIRECTORIES` (the same bytes as the literals they replace),
    `PaxosRollback.notASnapshotTag`; `DseTableReader.readBig` with a snapshot, and `readBigSSTable`.
  * The aggregate (`tools/dsepreflight/ClusterAggregate.java`, +20/−8): the reports of the check skipped
    (`ROLLBACK_CHECK_REPORT_SKIPPED`, an info), as Paxos rollback reports are.
  * The server, no change of behaviour in any mode: `service/Dse6NonCoreTraces.java` (+6/−5), in `DSE_5_1` only, the
    sentence of the refusal of the workloads DSE 5.1 stored now "The rollback must delete <record>, which holds what
    this node read of system.local and system.peers at its first start in DSE_5_1 mode, or the next start, with <marker>
    kept as the rollback keeps it, reads the same workloads again" (before: "must delete <marker> and <record>");
    `db/Dse51SystemTables.java` (+10/−8), a javadoc: the record deleted with the marker at the flag drop, and alone at a
    rollback.
* Checks of the rollback check (blocking unless said; the codes of the report):
  * `SSTABLE_FORMAT`: an sstable that is not big `me` with a numeric generation (P35's `sstableProblem`);
    `SSTABLE_WITHOUT_TOC`, a warning;
  * `TRANSACTION_LOG`: any `*_txn_*.log` left;
  * `COMMITLOG_UNFLUSHED`: a segment that holds an entry, since a drain leaves none (deviation 5), its remedy a start of
    HCD 2.0 in `DSE_5_1` mode, a drain that exits 0 and logs `DRAINED`, a stop and the check again; a
    `CommitLog-*.log.replayed` segment, which HCD 2.0 replayed and set aside, listed for removal and not read;
    `COMMITLOG_UNREADABLE`: a segment that cannot be read to its end, or a directory that cannot be listed;
    `COMMITLOG_DIRECTORY_MISSING`, a warning;
  * `HINTS_VERSION`: a hints file of a version other than 1, by its name or by its descriptor;
    `HINTS_DESCRIPTOR_UNREADABLE`: an empty or damaged descriptor; `HINTS_UNREADABLE`: a directory that cannot be
    listed; `HINTS_DIRECTORY_MISSING`, a warning;
  * `SNAPSHOT_MISSING` and `SNAPSHOT_AMBIGUOUS`: the snapshot of `system.local`, `system.peers` and DSE 5.1's ten
    `system_schema` tables, with sstables of `system.local` and `system_schema.keyspaces`: none, or several complete
    `pre-hcd-*` ones without `--snapshot`;
  * `MARKER_NOT_FOUND` and `METADATA_UNREADABLE`: a metadata directory without `dse51-upgrade-in-progress`, which HCD
    2.0 writes at its first start in `DSE_5_1` mode (the directory read is then not HCD 2.0's), or that cannot be
    listed;
  * `UNREADABLE_INPUT`: DSE's `cassandra.yaml` that cannot be read, a data or table directory that is missing or cannot
    be listed; `INSPECTION_ERROR`: an unexpected error of a part of the check (9.7, item 75);
  * warnings, none of which refuses: `HINTS_FOR_HCD`, a version-1 hints file for a target that `system.peers` does not
    show running DSE 5.1 (HCD 2.0, or no release recorded, deviation 4): DSE 5.1.51 dispatches a hints file only to a
    peer that gossips its own schema version (Q64.28 item 2.2), which an HCD 2.0 node does not (P31), so these hints
    wait for the target's own rollback or for this node's next upgrade (A67, Q67.7); `HINTS_FOR_UNKNOWN_TARGET`, a
    target in neither `system.local` nor `system.peers` (a host that left, or one never saved: DSE 5.1.51 deletes the
    files of a host removed from the ring and rewrites for the current replicas a file whose host id it cannot map,
    Q64.28 items 2.3 and 2.4); `HINTS_TARGETS_UNKNOWN`, the two tables unreadable, the targets not checked; `SAI_FILES`,
    the `SAI+` component files left, listed (decision 3ei; 9.7, item 9: DSE 5.1.51 ignores them and removes them with
    their sstable, A65 Q65.4); `SAVED_CACHES_UNREADABLE`;
  * infos: `DSE51_SYSTEM_COLUMNS`, the record and its `.tmp` listed for removal (deviation 2);
    `DSE51_SYSTEM_COLUMNS_COPIES`; `MIXED_PHASE_MARKER`; `HINTS`, the version-1 files kept by target; `SNAPSHOT`;
    `DEFAULTS_ASSUMED`; `ROLLBACK_REMOVES` and `ROLLBACK_KEEPS`.
* Texts, all new but for P35's `DSE51_SYSTEM_COLUMNS`, now blocking beside the marker, P33's reworded sentence, the
  Paxos rollback's texts that name the source of the data centers, and the usage and help (the PR body quotes
  `DSE51_SYSTEM_COLUMNS` of both, `COMMITLOG_UNFLUSHED`, `HINTS_FOR_HCD`, `HINTS_DESCRIPTOR_UNREADABLE`,
  `MARKER_NOT_FOUND`, three of the Paxos rollback and the usage error); none names a plan id, which
  `DsePreflightTest.noTextOfTheToolHoldsAPlanDecisionId` checks over every literal of the package. The DSE 6 runs of the
  tool keep their findings, texts and order.
* Tests: new `tools/dsepreflight/Dse51RollbackInspectionTest` (22: a node written by HCD 2.0 in `DSE_5_1` mode ready;
  each refusal, the sstables, a transaction log, the commit log (a segment that holds mutations, one that cannot be
  read, a directory that cannot be listed), hints files of another version or with a damaged descriptor, a hints
  directory missing or that cannot be listed, the snapshot (missing, incomplete, several, copies without sstables,
  several data directories), the metadata directory (the files of the upgrade by their names, read by the names listed,
  one that cannot be listed, no marker), the inputs, a table directory that cannot be listed; the companions of the
  hints files kept; the warnings, each with its own text: `SAI_FILES`, `HINTS_FOR_HCD`, `HINTS_FOR_UNKNOWN_TARGET`, an
  unlistable saved caches directory; the aggregate skipping the report; a DSE 6 node refused), new
  `tools/dsepreflight/Dse51PaxosRollbackTest` (5: the rows DSE 5.1 stored decoded and the snapshot's system tables read;
  those tables unreadable; the data center from the options or `cassandra-rackdc.properties`; `EverywhereStrategy`
  counted from the snapshot; a DSE 6 node kept on the DSE 6 path, `aDse6NodeKeepsTheDse6Path`), new
  `tools/dsepreflight/Dse51RollbackCommitLogTest` (1, `aDrainLeavesNoMutationInTheCommitLog`: real segments written
  through this software's commit log in a `CQLTester`, their entries counted, none left once every table is flushed, the
  segments recycled and the commit log shut down, as `nodetool drain` does), `tools/dsepreflight/Dse51PreflightTest`
  (43: one new case, `theRecordBesideTheMarkerBlocksInADirectoryOnlyPartlyReadable`, and
  `theFilesOfAnEarlierRunOfHcdAreReportedByTheirNames` extended: the record beside the marker blocking, an info again
  once the marker is gone), `tools/dsepreflight/DsePreflightTest` (150: one new case,
  `theRollbackCheckTakesOnlyItsOptions`), `tools/dsepreflight/DsePreflightToolTest` (5: one new case,
  `theRollbackCheckRunsAsAnOfflineClientThroughMain`), `service/Dse6NonCoreTracesTest` (25: the expected text of the
  reworded sentence), and the fixture `Dse51NodeFixture` (`rollbackCheckArgs`). `PaxosRollbackTest` untouched (deviation
  1); no DSE 6 test assertion changed. The permission cases run when the tests do not run as root, and are skipped as
  root.
* Tests on P27's fixtures: DSE 5.1.51's `system.paxos` sstable (`me-1-big`, two committed rounds at 11) in the snapshot,
  and the update of its first commit (`select-paxos.txt`, at 11) as a DSE 5.1 proposal; node 1's `system.local`,
  `system.peers` and `system_schema` (the data centers, the targets of the hints, the schema of `test_ks.lwt`), its
  configuration, its hints file for node 3 (no `.crc32` or statistics companion, since it was copied while DSE had it
  open, accepted as it is), its commit log segment (holding mutations, the refusal) and its transaction log of a
  compaction (the refusal). Generated, where no capture holds the case, as big `me` by the test JVM, a client in the DSE
  5.1 mode (P34), or by hand: open proposals at 11 and 10 (the capture holds committed rounds only), HCD 2.0's proposals
  at `VERSION_40`, one at a DSE 6 version and one below 3.0, an empty DSE 5.1 proposal serialized at `VERSION_40`, whose
  layout is the 3.0 one DSE 5.1 writes at 10 and 11; the `pre-hcd-*` snapshots (copies of the captured system tables),
  the marker, `dse51-peers-seen`, the record, its `.tmp` and an `.unreadable-*` copy, an empty commit log segment of HCD
  2.0's version (its header only), a saved cache; sstable names of other versions and with a UUID generation, hints
  files of version 2, a `v`-named one and damaged descriptors, SAI component names, a keyspace on `EverywhereStrategy`,
  `system.peers` rows with HCD 2.0's release, directories with partial permissions.
* Implements: decision 3ed's "the writer is not the whole rollback", 3ef and 3ei (items 6 and 9); analysis section 1,
  P25 row; section 2, "Rollback for 5.1"; Q64.10, Q64.11, Q64.13, Q64.27, Q64.28, Q64.47, Q64.62; Q65.4.
* Waits on: A67 (Q67.7), for `HINTS_FOR_HCD` only, which rests on A64's reading of the dispatch rule (Q64.28 item 2.2,
  HIGH); if A67 differs, P38 changes the warning (`Dse51RollbackInspection.java`); the owner's sign-off of 9.7,
  items 68 to 76 (the PR body's deviations 1 to 7, the texts in every run, P35's text left as it is, the points the
  tests do not reach and the saved caches directory); the lab (below). Q65.4 is answered (A65): DSE 5.1.51 ignores SAI
  component files next to a `me` sstable, with no warning, and removes them with the sstable (MEDIUM in A65, unverified
  beyond the transaction log record), and does not read `TOC.txt` at start; so the check warns about an `SAI+` component
  and does not refuse (decision 3ei; 9.7, item 9; with P33's refusal of SAI indexes such a file is not expected at all).
  Items 45 to 67, open, change none of P37's code as written; items 57 to 62 concern P35's inspection, which P37 changes
  only for the record beside the marker (item 69); item 56 now has the case it names (its update).
* Decided (3ek; 9.7, items 22 and 39), applied as the patch is written: P30's record and P33's refusal of the stored
  workloads stay as they are; the rollback keeps the 5.1 marker, as for DSE 6, and removes P30's record and its `.tmp`
  file, so P33's text, which told the rollback to delete both, names the record only, the marker kept.
* Gate as run on the patch branch (JDK 17) and at the port (`4bdfda255d`), green: `Dse51PaxosRollbackTest` (5),
  `Dse51RollbackInspectionTest` (22), `Dse51RollbackCommitLogTest` (1), `DsePreflightTest` (150), `DsePreflightToolTest`
  (5), `Dse51PreflightTest` (43), `ClusterAggregateTest` (43), `PaxosRollbackTest` (29), `Dse6NonCoreTracesTest` (25);
  checkstyle and checkstyle-test. Not run: the lab (9.5, cells 6 and 7: the rollback of one HCD 2.0 node to 5.1.51 in
  the middle of a rolling upgrade, and of a single-node cluster, each keeping what clients wrote on HCD 2.0, the rows
  counted before and after, the check run before each).
* Outside `DSE_5_1`: none in the server (the reworded sentence is built in `DSE_5_1` only; a javadoc). The tool is
  offline and read-only, and its DSE 6 runs keep their findings, texts and order, but for the texts every run shows
  (9.7, item 73): the usage and `--help` name `--rollback-check`, the description of `--dc` names DSE 5.1's source,
  `--snapshot`'s description and its misuse text ("applies only to --paxos-rollback and --rollback-check") name both
  rollback modes, and `--paxos-rollback --rollback-check` is refused; `--paxos-rollback` routes by `isDse51Node`, which
  on a DSE 6 node returns false from its `nodes/local` or its `ds_version.txt`
  (`Dse51PaxosRollbackTest.aDse6NodeKeepsTheDse6Path`); the aggregate's new skip changes nothing for DSE 6 reports.
* Deviations from the entry as planned (each folded in above; the PR body's numbers): (1) the DSE 5.1 Paxos cases in a
  new `Dse51PaxosRollbackTest`, not in `PaxosRollbackTest`, which initialises its JVM with DSE 6's trie version `bb` in
  `NONE`, while the DSE 5.1 sstables are big `me`, which only a client in `DSE_5_1` mode writes (9.7, item 68); (2) the
  record does not refuse the rollback check, listed for removal as an info, and the refusal of a node that kept both is
  P35's node inspection at the next upgrade, a change to P35 (item 69); (3) refused beyond the entry: an empty or
  damaged hints descriptor, a missing marker or a metadata directory that cannot be listed, several complete snapshots
  without `--snapshot`, which the check takes too, and a snapshot copy of `system.local` or `system_schema.keyspaces`
  without an sstable (item 70); (4) a peer with no release recorded counts as HCD 2.0 for `HINTS_FOR_HCD`, only
  `3.11.3.<build>` being DSE 5.1 (9.2.2), and (5) "unflushed data" is any entry in a segment, since a drain leaves none
  (item 71); (6) beyond the entry: the aggregate's `ROLLBACK_CHECK_REPORT_SKIPPED`, the warnings of a missing commit log
  or hints directory and of a saved caches directory that cannot be listed, the hints grouped by the host id of their
  descriptor, and `--snapshot` for the check (item 70); (7) the size (item 72). Not among the PR body's deviations: the
  texts of the tool every run shows, which the PR body lists under its paths outside 5.1 (item 73); P35's
  `DSE6_UPGRADE_FILES` text, left as P35 has it (item 74); the points the tests do not reach, `INSPECTION_ERROR` among
  them (item 75); and the saved caches directory, which no option sets (item 76). Files not in the entry: with code,
  `DsePreflight`, `Dse51NodeInspector`, `DseTableReader`, `NodeInspector`, `ClusterAggregate`, `Dse6NonCoreTraces` and
  `Dse51SystemTables`; in tests, `Dse51PaxosRollbackTest`, `Dse51RollbackCommitLogTest`, `Dse51PreflightTest`,
  `DsePreflightToolTest`, `Dse6NonCoreTracesTest` and `Dse51NodeFixture`.
* Carried forward: to P38, the warning `HINTS_FOR_HCD`, which waits on A67 (Q67.7) and which P38 changes if A67 differs,
  and the version-1 hints files listed by target (`hints_by_target`), the files P38 writes to be accepted by the check
  (P38's entry); to the runbook (9.5), the DSE 5.1 rollback steps: `--paxos-rollback` and `--rollback-check` run before
  the restore, the record and its `.tmp` deleted and the marker kept, the commit log and the saved caches removed, the
  SAI files if the operator chooses; to the owner, 9.7's items 68 to 76, and item 56, which now has the case it names
  (its update); to the lab, cells 6 and 7, not run.
* Size: L (M planned); ~950 production, ~1 400 test lines planned (with 3ei, the version-1 hints and the three warnings;
  ~900 and ~1 300 before; the two file names carried from P29 and the record and the rollback rule carried from P30 fit
  within it); as opened 1 497 production lines and 1 755 test lines (9.3), the production about 1.6 times the estimate,
  grown with the refusals and warnings beyond the entry, the snapshot and metadata directory read fail-closed and the
  texts of every failure path (`Dse51RollbackInspection`, 931 lines; `PaxosRollback`, +231/−37; `DsePreflight`,
  +107/−10), the tests about a quarter above theirs (`Dse51RollbackInspectionTest`, 908; `Dse51PaxosRollbackTest`, 579);
  not split (9.7, item 72).

#### P38 — DSE 5.1 compatibility: the writer of hints version 1

* Base: P37. Decision 3ei (9.7, item 6): in place of "no writer of hints version 1", a node in `DSE_5_1` mode writes
  the hints files DSE 5.1.51 reads, so that a node rolled back to DSE 5.1.51 delivers the hints it stored while it ran
  HCD 2.0 (9.2.6).
* Carried from P37 (its entry, 2026-11-08): the rollback check accepts any hints file of version 1, lists the files by
  the host their descriptor names (`hints_by_target`) and keeps them with their `.crc32` and `-Statistics.hints`
  companions; it refuses a hints file of another version, by its name or its descriptor, and one with an empty or
  damaged descriptor; its warning `HINTS_FOR_HCD`, a version-1 file for a target that `system.peers` does not show
  running DSE 5.1 (a peer with no release recorded counted with them, 9.7, item 71), waits on A67 (Q67.7), and this
  patch changes it if A67 differs (`Dse51RollbackInspection.java`).
* Placement: a patch of its own at the end of the chain, not part of P34 and not a renumbered patch beside it. Reasons:
  (1) it needs P31, which opens the pre-4.0 codec to `DSE_5_1` (`Mutation.serializedSize` at 10 or 11 throws while
  `DseCompat.enabled()` is false), and P34, whose storage compatibility mode `DSE_5_1` selects it, so it cannot come
  before P34; (2) P34 is about sstables, at ~500–800 production lines already, and its review (each component compared
  with DSE 5.1.51's, field by field) has nothing in common with the hints path; (3) P37 needs nothing from it: P37's
  check accepts any hints file of version 1, whoever wrote it, since that is the format 5.1.51 reads, so P38 adds a test
  there, and changes P37's warning about hints for HCD 2.0 targets only if A67 requires it (P37); (4) P35 to P37 keep
  their numbers, which the plan, the analysis and A66's citations use. The cost: the writer comes last; until P38 a node
  in `DSE_5_1` mode writes hints at version 2 (`storageMessagingVersion()`, `VERSION_40`, 9.2.4), and P37 refuses a
  rollback while they are left, as the plan had it before 3ei.
* When it is active: whenever the storage compatibility mode is `DSE_5_1`, so exactly while the node is in `DSE_5_1`
  mode (9.2.4), every hints file the node writes is at version 1, for every target, DSE 5.1 or HCD 2.0. Reasons: a hint
  is serialized once into the shared buffer for all its targets (`HintsBufferPool.write`, `HintsBuffer.Allocation`), so
  a version per target would serialize it twice when its targets are of both families; and a target's family can change
  while its file waits (a 5.1 target upgraded, an HCD target rolled back), which the version chosen at write time could
  not follow. Rejected: version 1 only for 5.1 targets (both reasons), and a converter of version-2 files at rollback
  time (an offline step whose time grows with the hints held, the reason 9.2.4 gives against an offline `me`).
* The version of the mutations: 11, `VERSION_3014`. DSE 5.1.51 writes the mutations of its version-1 files at 11, and at
  10 only with `cassandra.force_3_0_protocol_version` (Q64.27 item 2), which the series refuses (9.7, item 5); a
  mutation's bytes are the same at 10 and 11 (in the fork the two differ only in `ColumnFilter`, which no mutation
  carries; Q67 asks to confirm it for 5.1.51's source), so 11 changes nothing for a reader at 10 and lets a hint go to a
  5.1 target as stored (below).
* Production:
  * `hints/HintsDescriptor.java`: `currentStorageVersion()` gives `VERSION_30` (1) for the storage mode `DSE_5_1`
    (today it maps `storageMessagingVersion()`, which stays `VERSION_40` for the commit log, the batchlog and the Paxos
    rows, 9.2.4); in `DSE_5_1` mode `messagingVersion()` of a version-1 file is 11, in every other mode 10 as today,
    so P29's reading of DSE 5.1.51's own files decodes them at the version 5.1.51 wrote them at; a new
    `currentWriteMessagingVersion()`, the messaging version of the files the node writes.
  * `hints/HintsBuffer.java`, `hints/HintsBufferPool.java`: the hint sized and serialized at
    `currentWriteMessagingVersion()` in place of `storageMessagingVersion()`, so the buffer and the descriptor of the
    file it is flushed to always agree (both come from the storage mode, which does not change while the node runs).
  * `hints/HintsService.java` (`write`) and `db/rows/UnfilteredSerializer.java`: in `DSE_5_1` mode, before the buffer
    sizes and allocates the record, a new check walks the mutation as the pre-4.0 codec would write it at 11 (each
    partition update's deletion, its static row, rows, cells and range tombstone markers, through
    `UnfilteredSerializer.checkPre40DeletionTime`), whatever its size: the mutation's cache of serialized bytes does not
    serve, since it holds only mutations below `cassandra.cacheable_mutation_size_limit_bytes` (1 MB by default), and
    the codec checks the deletion times only while it writes. A mutation it refuses, one with a local deletion or
    expiration time past 2038 (rare, since the storage mode, of major 3, keeps the 2038 expiration cap of `CellData`,
    9.2.4), or one whose size at 11 is above the largest hint the buffer takes while it fits at 12 (the LIVE delta of
    3eh takes up to 5 bytes per complex column where 12 takes 1; the client's write is validated at
    `storageMessagingVersion()`, 12), is not stored as a hint: counted in `net/DseCompatRefusals.java` (a new reason,
    printed by `nodetool compatstatus`), with a WARN at most once a minute naming the keyspace and the table and
    advising a repair of the table. The refusal's text names the release of the mode, DSE 5.1, as P31's texts do (P31's
    deviation 10, 1.8; 9.7, item 28, decided by 3ek). A column of a type 5.1.51 does not have (the vector type) cannot
    reach a hint: no table of a 5.1 cluster has one, and the schema freeze (P31) refuses the DDL that would add one.
    Checked first because the codec's own refusal would come from inside `HintsBuffer.Allocation.write`: the record
    would not be registered for any host, so nothing broken reaches a file, but the exception would end the hint's task,
    uncounted, and leave an `ANY` write unanswered.
  * The callers of `HintsService.write`, which now tells whether the hint was stored: `service/StorageProxy.java`
    (`submitHint`) counts a created hint and, at consistency level `ANY`, takes the hint as the write only when it was
    stored (otherwise an `ANY` write with no replica alive times out, as no write took place);
    `batchlog/BatchlogManager.java` (the hints of a replayed batch's undelivered mutations, and of a batch replayed
    after its window) deletes the batch as today when a hint is refused, the refusal counted and logged with the repair
    advice: a refused mutation is refused again at every replay, so keeping the batch would only replay it, and re-apply
    its delivered mutations, until the flag drop; `hints/HintVerbHandler.java` (a hint received for another host, or for
    a range this node no longer owns, stored again) still acknowledges it, since the sender could not send it better,
    and counts and logs the refusal; `HintsService.writeForAllReplicas` (a hint of a host that left) counts and logs it,
    as the others.
  * `config/DatabaseDescriptor.java`: in `DSE_5_1` mode `hints_compression` is refused at start unless its class is
    `LZ4Compressor`, `SnappyCompressor` or `DeflateCompressor`, the compressors P28 allows for tables (Q64.9; Q67 asks
    to confirm them for the hints and how 5.1.51 resolves the class name it reads in the descriptor). The writer never
    encrypts a hints file (`HintsService.createDescriptorParams` builds only the compression parameter), as 5.1.51's
    writer does not (Q64.27 item 3.3): nothing to refuse there (TDE is out of scope, 1.7).
  * `service/StartupChecks.java`: at a start with `internode_compatibility_mode: NONE` (after the flag drop), a hints
    file of version 1 left in the hints directory refuses the start, naming the files and the remedy: start once more in
    `DSE_5_1` mode and wait for their delivery (`nodetool listpendinghints`), or remove them and repair the tables they
    held. In `NONE` the fork has no reader of version 1 (`Mutation` at 10 or 11 needs `DseCompat.enabled()`, false
    there), so without the check such a file would fail at every dispatch; the test pins what happens today and the
    refusal replaces it. The startup checks run before the hints catalog is loaded, so the check lists the hints
    directory itself, once per start in `NONE`, by file name only (no descriptor read). `DSE_6` is left out: its
    behaviour does not change (9.1, 1.2), and a DSE 6 node never holds a version-1 file.
  * `conf/cassandra.yaml` (the comments of `hints_compression` and of the two `DSE_5_1` settings, 1.8).
  * No change: `HintsWriter`, `CompressedHintsWriter` (the 8-byte block header of Q64.27 item 3.2), the `.crc32`
    companion (hexadecimal text, as Q64.27 item 1 reads 5.1.51's) and `-Statistics.hints` (a single long in both, Q64.27
    item 1), the file name `<host id>-<timestamp>-1.hints`, the descriptor layout and its two CRCs, and
    `HintsDispatchExecutor`'s rule, the dispatch version the lower of the target's version and
    `storageMessagingVersion()`: a 5.1 target at 11 gets the stored bytes (`HintMessage.Encoded`, the file's version
    equal to the target's), an HCD 2.0 target, whose dispatch version the storage mode caps at 12 (its own is 110), gets
    each hint decoded at 11 and encoded again, one deserialization per hint, as for the hints sent to DSE 6 nodes.
    `Hint.Serializer.getKeyspaceFromBuffer` reads the same bytes at 11 (the modification count, then the table id),
    which a test pins. `DseHintsConverter` stays DSE 6 only (9.2.1).
* After a rollback. The rolled-back node holds version-1 files for the targets that were down or not yet answered at its
  drain. On DSE 5.1.51 a file is dispatched when its target is alive, the store is not in its back-off and the target
  gossips the node's own schema version (Q64.28 item 2.2): a 5.1 target gets the hints as stored (both at 11), the
  purpose of the writer. An HCD 2.0 target gossips another schema version (P31: no schema exchange between the
  families), so its file waits: for the target's own rollback, or for this node's next upgrade, after which HCD 2.0
  delivers it (P29 reads version 1). So the runbook waits, before the drain, for the delivery of the hints for HCD 2.0
  targets (`nodetool listpendinghints`, the targets named), and P37 warns about any left; with such a target down, the
  rollback goes on with that warning, and its hints wait as above, or are removed and the tables repaired. A file for a
  host that has left the cluster is rewritten by 5.1.51 for the current replicas (Q64.28 item 2.4). What 5.1.51 does
  with a hint of a table or column it does not know (the HCD 2.0 replicated system tables that 5.1 lacks) is asked in
  Q67: A64 reads that the receiver skips a hint of an unknown table and acknowledges it (Q64.28 item 1.3), and the
  reading side of a file is asked too.
* Tests: new `hints/Dse51HintsWriterTest` (in `DSE_5_1` mode: the file name, the descriptor at version 1 with its
  parameters and CRCs, compared with P27's DSE 5.1.51 hints file field by field, and the `.crc32` and
  `-Statistics.hints` companions, which P27's capture does not hold (the file was copied while DSE had it open),
  compared with Q64.27's reading, which Q67 asks again, or with a closed file of a later local capture; each hint of
  P27's file decoded at 11 and encoded again at 11 byte for byte, and decoded at 10 to the same mutation; hints with
  collections and a LIVE complex deletion, whose delta decodes to `Integer.MAX_VALUE` (3eh), range tombstones, TTLs and
  a counter table; compressed files with each allowed compressor; a hint past 2038 not stored and counted, not taken as
  an `ANY` write, the buffer's other records intact; the same with a mutation above 1 MB, whose bytes are not cached; a
  mutation that fits at 12 and not at 11; the refusal's text), `hints/HintsDescriptorTest` (version 1 for `DSE_5_1`,
  every other mode's version unchanged; `messagingVersion()` of version 1 by mode), `hints/HintsBufferTest` and
  `hints/HintsBufferPoolTest` (sized and written at 11 in `DSE_5_1` mode),
  `hints/HintSerializerGetKeyspaceFromBufferTest` (a hint at 11), `hints/HintsDispatcherTest` (the stored bytes to a
  target at 11, decoded and encoded again for a target at 12), `hints/DseHintsFileTest` (P29's 5.1.51 files now decoded
  at 11), `config/Dse51ModeConfigTest` (the refused compressors), `service/Dse51StartupChecksTest` (a version-1 file in
  `NONE`, none in `DSE_6`), `net/DseCompatRefusalsTest`, `batchlog/BatchlogManagerTest` (a replayed batch with a refused
  hint deleted, the refusal counted), new `hints/Dse51HintVerbHandlerTest` (a hint received for another host and
  refused, still acknowledged), `hints/HintsServiceTest` (`writeForAllReplicas` with a refused hint),
  `tools/dsepreflight/Dse51RollbackInspectionTest` (the files this patch writes accepted by P37's check, a file for an
  HCD 2.0 target warned about), in-JVM `Dse51ModeSmokeTest` (a node down, writes at `ONE`, the hints files of the other
  nodes at version 1 and delivered at its restart; after the flag drop, a version-1 file refuses the start).
* Implements: decision 3ei (item 6); 9.2.6, the hints row; Q64.13 item 4, Q64.27, Q64.28; Q67.
* Waits on: A67 (Q67, `collect/round2/Q67-dse51-hints.md`): whether DSE 5.1.51's hints package and its serialization of
  a hint and a mutation at 10 and 11 differ from Apache Cassandra 3.11.3, the descriptor parameters it reads, the file
  name and CRC rules, and what it does with a file for an unknown host id or of an unexpected version and with a hint of
  a table or column it does not know. The code can be written before A67; its PR body lists the points open until then,
  and A67's answers become tests or changes of this patch.
* Gate: the tests above; `hints/HintsCatalogTest`, `HintsServiceTest`, `HintsCompressionTest`, `HintsReaderTest`,
  `HintsStoreTest`, `HintsUpgradeTest`; the `DSE_6` hints classes unchanged and green (unit
  `hints/DseHintsConversionTest`, `DseHintsContentTest`, `DseHintsAcknowledgementTest`; in-JVM
  `dsecompat/Dse6HintsConversionTest` and `dsecompat/MixedModeHintsTest`); `hints/HintMessageTest` (the encoded path)
  and `HintsEncryptionTest`. Lab: cell 12 (9.5).
* Outside `DSE_5_1`: one change, in `NONE` only: the start check that refuses a hints file of version 1. Safe: only DSE
  5.1 or a node in `DSE_5_1` mode writes such a file, and in `NONE` no reader of it exists. `DSE_6` is unchanged, and
  every other mode keeps its hints version and its bytes (the existing tests pin them).
* Size: S; ~300 production, ~900 test lines.

### 9.5 Work outside the patches

* **The 5.1 lab matrix** (the lab submodule, `docs/dse-to-cc5/lab`), in place of an in-JVM harness for 5.1. P13 and P21
  are not extended: HCD 1.2 nodes at messaging version 11 speak neither DSE 6's nor DSE 5.1's dialect exactly (the
  analysis, rows P13 and P21), no DSE jar runs in the in-JVM framework, and no upstream 3.11 jar is used. The in-JVM
  share of the series is HCD-only: P28's `Dse51CompressorsStartupTest`, which P29, P31 and P34 extend, and the
  `Dse51ModeSmokeTest` of P29 to P34 and P38. Cells, each on real DSE 5.1.51 nodes and HCD 2.0 built from the series:
  1. the fixtures of P27, captured first by the procedure in P27's entry: done (2026-11-06), locally on real DSE 5.1.51
     nodes (decision 3bz), the lab playbooks given no 5.1.51 run (their steps run by hand). The capture confirms by
     observation what A66 read in the source: the headers of `system.local` and `system.peers` after a flush and after a
     compaction, Q66.1; the `DSE_RLACA` bytes, Q66.8; the `RELEASE_VERSION` `3.11.3.5151` and `NET_VERSION` 11, Q66.2,
     no longer MEDIUM; `start_rpc: true` as installed, Q66.7; Java 8 and no netty-tcnative among the installed
     libraries, Q66.9; the repair types and their `CAL_BAC`, Q66.6. It shows what A66 did not trace or read otherwise:
     `RESTRICT ROWS` on a view kept on one node and `UNRESTRICT ROWS` on a view failing, with the row it leaves (Q66.8
     notes; 9.7, item 18); `active` gossiped as a string (9.2.3); `workloads` a frozen set (P30); the default repair
     full, as Q64.6 says (P31); the frames of P31's and P33's tests, `REPAIR_MESSAGE` and the reads carrying DSE's RLAC
     expression (V2 by Q66.8's rule, not told by the bytes); the remove-record times of the transaction logs in
     milliseconds (9.7, item 19). Since the restack of P28 to P30 on P27, their tests read it where it covers the case,
     P29's generated artefacts checked against it or replaced by it; the companions of the hints file were not observed
     (P27's entry), and without its statistics companion the file logged an ERROR at each load, a WARN since P29 took
     the fix of 9.7's item 23 (3ek, applied 2026-11-07);
  2. three nodes, one data center: rolling upgrade under mixed reads and writes, GROUP BY with paging from both
     families, logged batches, LWT, hints both ways (P29 to P31); the first start of each HCD node after a drain, and
     once after a stop without a drain, its last segments holding writes of DSE's persister (P30; Q66.1 item 5, MEDIUM),
     with the values of DSE 5.1's columns P30 logs and records at that start (not run by P30); GROUP BY with paging is
     the only live check of the ordinals 4 and 5 P31 writes and reads (not run by P31);
  3. the same with internode TLS and `internode_compression: all` (P32; W2): the protocol and cipher suite a 5.1.51 node
     on Java 8 and an HCD 2.0 node on JDK 17 negotiate, internode and client, with the shipped settings and with the
     suites the shipped yaml lists in its comment (P32, P35; Q66.9); a DSE 5.1 node not known yet probed on
     `storage_port` until its `NET_VERSION` or its own connection records 11, the connection then moved to
     `ssl_storage_port` (P32's entry); not run by P32; P35 reports the TLS settings and blocks none until this cell runs
     (9.7, item 59);
  4. gossip and schema (P31, P32): the 5.1 logs free of version and graph-field lines and of repeated "state jump to
     NORMAL" and "Updating topology" INFO lines for an HCD node after its join, and the HCD nodes' `dse_version`
     `5.1.51` in the 5.1 nodes' `system.peers` (Q66.3, Q66.4); a DDL on a 5.1 node right after a handshake and later:
     its push to the HCD nodes ignored and counted, its pulls answered with no schema and merged by 5.1 as no change,
     and how long the stored 11 lasts with HCD's delta gossip (Q66.5); a 5.1 node upgraded while it holds a DDL the HCD
     nodes ignored: whether the HCD nodes then take the change through their own schema exchange (9.7, item 15); what
     5.1 logs about an HCD node's release and `INTERNAL_IP` (Q66.4, MEDIUM for `INTERNAL_IP`), and the HCD node shown
     with health 0 in `dsetool status` and `dsetool ring` (Q64.66 item 6), and the 5.1 nodes still sending it reads and
     writes, its DSE state having no `health` (9.2.3); the serial echo of 5.1 towards an HCD node, one echo request in
     flight at a time, which P32 reads in 5.1.51's source only (9.2.2); the schema part not run by P31, the gossip part
     not run by P32;
  5. repair started on a 5.1 node during the mixed phase (P31), with 5.1.51's default, a full repair, and with `-inc`:
     it fails at once with "Got negative replies from endpoints" and status 2 from `nodetool repair`, and the parent
     session stays on the 5.1 replicas until the coordinator restarts (Q66.6); not run by P31;
  6. rollback of one HCD 2.0 node to 5.1.51 in the middle of the upgrade, keeping its data (P34, P37; its hints, cell
     12); P34's part not run by P34, P37's (the check and `--paxos-rollback` run before the restore, the rows counted
     before and after) not run by P37;
  7. a single-node cluster: upgrade, writes, rollback keeping the data; and, separately, the flag drop that ends its
     window (9.2.5); the rollback, with P37's check run before it and the rows counted, not run by P37;
  8. two data centers, one of them a single node at one replica (small clusters are supported);
  9. the flag drop after the last node: batches and Paxos rows stored by 5.1 read after it (P31; not run by P31), new
     sstables at `nb` (P34); an incremental repair coordinated by a node past the flag drop, refused by a participant
     still in the storage mode (P34; not run by P34);
  10. drivers during the mixed phase (Q66.10; runbook only): connected with `DSE_V1` to 5.1 nodes and V4 to HCD nodes,
      on the same native port everywhere, and a 5.1 cluster with two native ports (`native_transport_port_ssl` set),
      which HCD 2.0 deprecates (9.7, item 14); an HCD node announced to drivers on 5.1 nodes (`NEW_NODE` and `UP` events
      with its `RPC_ADDRESS`, which P32 publishes at 5.1's ordinal 8; not run by P32); a query paged across a 5.1 and an
      HCD coordinator (by the plan's reading, which A66 does not cover, HCD's reader refuses a paging state of the
      `DSE_V1` layout, with its trailing `inclusive` byte, at V4); `cqlsh` with V4 pinned in `cqlshrc`;
  11. the `me` sstables HCD 2.0 writes, read by a real 5.1.51 node (P34; risks the study found): the legacy minimum and
      maximum clustering values (wrong ones make 5.1 skip rows: range tombstones and static rows), the type names of the
      serialization header, the column names of a compact table's header, and the commit logs after a rollback (a `me`
      sstable carries the node's commit log intervals and host id, so the runbook drains the node and removes HCD 2.0's
      commit logs). Not run by P34, pending: P34's byte comparison covers what P27's fixtures hold (its entry); a real
      5.1.51 node adds `sstablemetadata` and `sstableverify` on the `me` sstables this software writes (wide partitions
      with `IndexInfo`, LIVE complex deletions, the type names of the geo and date-range types, compact and counter
      tables, an uncompressed table and its `CRC.db`), and a 5.1.51 node started on them; with them, a write through the
      offline tools run with the node's configuration and a partial stream in, at `me`, which no test of P34 makes;
  12. the hints HCD 2.0 writes, delivered by a real 5.1.51 node after a rollback (P38, decision 3ei): three 5.1.51
      nodes, one upgraded to HCD 2.0 in `DSE_5_1` mode, a second 5.1 node stopped, writes at `ONE` through the HCD node
      (once with `hints_compression` LZ4, once without), the HCD node's hints files checked at version 1; then the HCD
      node drained, P37's check run (the version-1 files accepted) and the node rolled back to 5.1.51, the stopped node
      started: the rows counted on it once the 5.1.51 node logs the end of the hinted handoff, and the files gone. Once
      more with an HCD 2.0 target down at the drain (a second node upgraded, then stopped): P37's warning, and what
      5.1.51 does with that file (expected: kept, not dispatched while the schema versions differ, Q64.28 item 2.2;
      A67). Once with a hint of an HCD 2.0 replicated system table that 5.1.51 lacks: P38's PR names the table (one HCD
      2.0 writes with hints), and Q67.6 says what 5.1.51 does with it.
  13. the access controls (P33): a 5.1.51 cluster with a table and a view restricted to rows (`RESTRICT ROWS`), `rows/`
      grants and proxy grants, its nodes upgraded one by one: each HCD node refused at start while the controls exist,
      the view's key refusing only the node that ran `RESTRICT ROWS` on it, the proxy grants read as no grant with their
      WARN; once the controls are removed on 5.1 (the view dropped and created again without the restriction, 9.7's item
      18), the start; a read of a table restricted on a 5.1 node after that, against the runbook, refused on the HCD
      replica and counted; and an HCD node restarted while a 5.1 node is down, started after the wait of the
      cluster-wide pass on its own replica, with the WARN (9.7, item 43); not run by P33;
  14. the non-core traces (P33): a 5.1.51 cluster with a trace of a feature this software does not support (a node
      started with Search or Graph, a keyspace of DSE Analytics, a table of tiered storage or of in-memory compaction, a
      table or view compacted by `DateTieredCompactionStrategy`, 9.7's item 44): the HCD node refused before the schema
      load, with the remedies, and, while a Search or Graph peer runs, refused once gossip has settled, then the
      periodic ERROR; not run by P33;
  15. the preflight tool (P35): run on each 5.1.51 node of the matrix before the upgrade, with `DSE_HOME` set and not,
      its findings and exit code checked against the node, once on a package install, where the place of
      `ds_version.txt` is not verified (9.7, item 58); not run by P35;
  16. the aggregate (P36): the reports of every 5.1.51 node of the matrix aggregated, among them a cluster with a view
      restricted to rows on one node and the row a failed `UNRESTRICT ROWS` on a view leaves, each named for the node
      that holds it, and a cluster with one node at another 5.1 release, refused; not run by P36.
* **Collection.** Q66 (F2 to F8, F10, F11, and C1 to C3), answered by A66 (2026-11-04, from the source; what it leaves
  to observation is in cells 1 to 5 and 10); A65, answered (2026-11-04; F9 included; with the study, 9.2.4); cell 1 done
  by P27's capture, run locally (decision 3bz). The local trial of 9.7's item 18 (3ek): done (2026-11-07), run (decision
  3bz) on a local three-node DSE 5.1.51 cluster (`DseAuthenticator`, `DseAuthorizer` and `DseRoleManager`,
  `allow_row_level_security: true`, `system_auth` at `SimpleStrategy` with three replicas); it ran the decided remedy
  for a view restricted to rows (dropped on 5.1 and created again without the restriction), which works as written,
  chose the repair of the row a failed `UNRESTRICT ROWS` on a view leaves, for a node still running and for a node
  already down, and found that a view's `RESTRICT ROWS` reaches every node at the next restart of the node that ran it
  (9.7, item 18, its results; the runbook below); P36 states the remedy marked as not validated and reports the row
  only, with no repair, until the owner takes the follow-ups of item 64. A closed hints file with its companions was not
  captured, still pending (P29, P38). Pending too (3ek; 9.7, item 44), for the next questionnaire: whether DSE 6.8 or
  6.9 keeps `DateTieredCompactionStrategy` (if so, P17's check has the same gap, outside this series, 3ee, and the owner
  decides a follow-up there), and a sweep of what this tree's `NEWS.txt` removes after Apache Cassandra 3.11 that a DSE
  5.1.51 schema can still name (strategies, types, table options); (3ek; 9.7, item 55) the first Java 8 update, per
  vendor, carrying the fix of JDK-8177809; and (P35; 9.7, item 58) the loop by which DSE 5.1.51's `cassandra-env.sh`
  reads `jvm.options`, which P35 takes to be Apache Cassandra 3.11's, the other places DSE 5.1.51 takes JVM options
  from, and where a package install of DSE 5.1.51 keeps `ds_version.txt`. Q67 (`collect/round2/Q67-dse51-hints.md`,
  2026-11-06, source only), for P38: DSE 5.1.51's hints path read against Apache Cassandra 3.11.3; what it leaves to
  observation goes to cell 12.
* **The 5.1 runbook** (a docs item, no code; `RUNBOOK.md` and `RUNBOOK-REFERENCE.md` gain 5.1 sections or a 5.1 sibling,
  decided when written; PREFLIGHT.md gains P35 to P37). Content: DSE 5.1.51 as the only source release;
  `upgradesstables` on 5.1 before the first node (3ec); `DROP COMPACT STORAGE` and the drop of every SASI index on 5.1
  before the first node (P36 blocks on both; `DROP COMPACT STORAGE` needs every sstable at `me`, so it follows
  `upgradesstables`, and has no gate); on 5.1, never `RESTRICT ROWS` or `UNRESTRICT ROWS` on a view (P27's capture: the
  first reaches only the node that runs it, the second fails and leaves a row of `system_schema.tables` named after the
  view, after which that node cannot start again), how to find that row (the preflight tool reports it, P36) and how to
  repair it, as the local trial of 9.7's item 18 chose: on a node still running, as a superuser on that node, `DELETE
  FROM system_schema.tables WHERE keyspace_name = '<keyspace>' AND table_name = '<view>'` (not the rows of
  `system_schema.columns`, which the view uses, unless a `DROP MATERIALIZED VIEW` was already run on that node, when its
  rows there are deleted too), a drain, a restart, schema agreement checked with `nodetool describecluster`, then the
  remedy for a restricted view below, needed anyway since the view's key spreads at the restart (where a `DROP
  MATERIALIZED VIEW` already ran, it reached the peers and the view is gone: the view created again without the
  restriction, and its `rows/` grants revoked if any is left); on a node already down and refused at start with
  `MissingColumns` or "No partition columns found" (a `DROP MATERIALIZED VIEW` run while the row was there), one start
  with `-Dcassandra.ignore_corrupted_schema_tables=true`, both `DELETE`s, a restart without the property, `nodetool
  describecluster`, then the view created again without the restriction, and its `rows/` grants revoked if any is left;
  on a node already down and refused with "Attempting to load already loaded view", where the property does not help,
  its `system_schema` sstables moved aside and kept, a start that pulls the schema from its peers, the `REVOKE` of the
  view's `rows/` grants, which the pulled schema leaves, and, if the node was not drained, a repair of it, since its
  unflushed writes are skipped at the commit log replay, then the preflight tool again on every node, and the remedy for
  a restricted view if `RESTRICTED_VIEW` still names the view (its key spread earlier, by a restart of the node that ran
  `RESTRICT ROWS`); never `nodetool resetlocalschema`, which works only after a restart and breaks the logins meanwhile,
  and no `DROP MATERIALIZED VIEW` of a view with the leftover row beside it before that row is repaired (it fails on
  that node and leaves the row without columns); and how to remove a view's restriction, validated by the same trial:
  `REVOKE` its `rows/` grants, then drop the view on 5.1 and create it again without the restriction (3ek; `DROP
  MATERIALIZED VIEW` alone removes the grants too, the `REVOKE` harmless), the view rebuilt under a new id, its build
  checked in `system.built_views` and `system_distributed.view_build_status`, the old view's directory left with its
  snapshots and backups only; a `RESTRICT ROWS` on a view is in the schema of the node that ran it only until that node
  restarts, after which every node takes it from that node's schema, so the reports of every node are aggregated to find
  the restricted views and the leftover rows (P36's aggregate names the nodes); `start_rpc` off and Thrift clients moved
  (the installed `cassandra.yaml` has `start_rpc: true`, Q66.7, so nearly every 5.1 node needs it set and a restart on
  5.1; P35 blocks while Thrift is on at start, and names the JMX gauge `connectedThriftClients`, which counts the Thrift
  clients still connected and which the tool does not read, 9.7, item 57); JDK 17 beside Java 8 (Q64.4 notes); the
  snitch with the same data center names (Q64.17); `internode_compatibility_mode: DSE_5_1` with
  `storage_compatibility_mode: DSE_5_1`; drivers on `DSE_V1` falling back to protocol V4, no continuous paging
  (`transport/ProtocolVersion.java`, Q64.63, Q66.10), `cqlsh` pinned to protocol V4 in `cqlshrc` (Q66.10 item 7: it
  negotiates `DSE_V1` with a 5.1 node and V4 with an HCD node, connection by connection), the HCD 2.0 nodes on the
  native port of the 5.1 nodes, and a single native port on 5.1 before the first node (Q66.10 item 4; 9.7, item 14; P35
  blocks while `native_transport_port_ssl` names a second port); no repair and no DDL from 5.1 nodes during the upgrade,
  both contained on the HCD side only: 5.1's version check does not stop its schema pushes to HCD nodes, which ignore
  them (Q66.5), so a DDL run on a 5.1 node reaches the other 5.1 nodes only (the runbook checks schema agreement among
  the 5.1 nodes, `nodetool describecluster`, before each node's upgrade), and a repair started on a 5.1 node, full by
  default on 5.1.51 or incremental, fails at once but leaves its parent session on the 5.1 replicas until the node that
  started it restarts (Q66.6); `dse cassandra-stop` drains (Q64.66 item 3), after which at most the last commit log
  segment holds a write of DSE's persister (Q66.1 item 5); a hints file a 5.1 node left open when it was killed has no
  `-Statistics.hints` companion, and HCD 2.0 logs a WARN at each load of it, harmless since the statistics serve only
  metrics (the ERROR with a stack trace logged before is fixed in P29, 9.7's item 23, 3ek, applied); if the owner takes
  9.7's item 55 as recommended, the DSE 5.1 nodes run a Java 8 build with the fix of JDK-8177809 (checked by hand: P35,
  run on HCD 2.0's JDK, does not see DSE's Java 8; item 55); port 8609 unused by HCD 2.0 (Q64.60); the rollback (before
  the drain, wait for the delivery of the hints for HCD 2.0 targets, `nodetool listpendinghints`, since DSE 5.1.51 does
  not deliver them, P38; with such a target down, go on with P37's warning: those hints wait for the target's rollback
  or this node's next upgrade, or are removed and the tables repaired; drain and stop HCD 2.0, then, before the restore,
  run `dsepreflight --paxos-rollback` (the open Paxos rounds and their serial reads) and `dsepreflight --rollback-check`
  (P37: it refuses while DSE 5.1.51 could not start on the files left or would lose what they hold, and lists what the
  rollback removes and keeps; with `--snapshot <tag>` when the node has several complete `pre-hcd-*` snapshots, or the
  snapshot taken before the upgrade has another tag, and `--commitlog-dir`, `--hints-dir` and `--metadata-dir` when HCD
  2.0's `cassandra.yaml` sets other directories than DSE's), restore `system` and `system_schema` from
  `pre-hcd-<timestamp>`, remove the commit log, whose intervals the `me` sstables carry, and HCD 2.0's saved caches (the
  check lists DSE's saved caches directory; one HCD 2.0's `cassandra.yaml` sets elsewhere is emptied by hand, 9.7,
  item 76), keep the hints files of version 1 with their companions, which DSE 5.1.51 delivers to its 5.1 targets,
  remove the `SAI+` component files P37 lists if the operator chooses, or leave them for DSE 5.1.51 to ignore, delete
  P30's record `dse51-system-columns` and its `.tmp` file, if there, and keep the 5.1 marker and `dse51-peers-seen`
  (P37: with the record and the marker both kept, the next upgrade would load the record of the upgrade rolled back,
  which P35 blocks), start DSE 5.1.51; no `nodes/` directory to put back); before the flag drop, wait for the delivery
  of the node's hints (P38's start check refuses a version-1 hints file after it); the flag drop, both settings in one
  restart on a drained node, after a check that no `*_txn_*.log` file is left (9.2.5), as the end of the rollback
  window, the node stopped for it with its 5.1 marker and record deleted, and with them P30's record
  `dse51-system-columns`, its `.tmp` file and its `.unreadable-*` copies, as the DSE 6 files are deleted at the DSE 6
  flag drop (no restart in `DSE_5_1` after their deletion: it would write the marker again and record the values from
  sstables this software has compacted); a node refused for the workloads DSE 5.1 stored goes back to DSE 5.1 by the
  rollback, which deletes P30's record and keeps the 5.1 marker (P37), or the next start reads the same workloads again
  (P33, its text reworded by P37); an upgraded node started while replicas of `system_auth` are down waits up to
  `dse_restrictions_check_wait_seconds` (120 s) and then, when the read still fails on the request (replicas
  unavailable, a timeout, a read failure), starts on the check of its own replica, with a WARN, when that replica holds
  DSE 5.1's table and nothing refused; a read aborted by the guardrails or failing otherwise still refuses the start,
  which `dse_restrictions_local_check_only` covers, as it covers a start at once on that check (P33; 9.7, item 43, 3ek,
  applied); with DSE 5.1's default of one replica of `system_auth`, the wait comes at every start while any other node
  is down. Tables and views compacted by `DateTieredCompactionStrategy` are altered on 5.1 to
  `TimeWindowCompactionStrategy` before the first node, since HCD 2.0 refuses the start on them (P33; 9.7, item 44, 3ek,
  applied); for a table restricted to rows, `UNRESTRICT ROWS` and then the `REVOKE` of its `rows/` grants, which
  `UNRESTRICT ROWS` leaves and HCD 2.0 refuses at start (P33, P36: the tool blocks on `rows/` grants whether or not a
  table is still restricted); applications log in as the role they need, as DSE 6's rule says, since HCD 2.0 reads DSE
  5.1's proxy grants as no grant (P33; 9.7, item 41). A node refused at a start in the mode for a table's compression (a
  compressor DSE 5.1 does not read, encryption, a `min_compress_ratio`) or for an sstable left on disk with such a
  compressor, or encrypted: one more start in the mode with
  `-Dcassandra.internode_compatibility_mode.ignore_dse51_compression=true`, which logs the refusals at WARN; the
  compression changed with `allow_ddl` to a compressor DSE 5.1 reads, or the ratio removed; `nodetool upgradesstables -a
  <keyspace> <table>`, which rewrites the sstables of the table and of its secondary indexes at `me` (not needed for a
  table named for its ratio alone); then a restart in the mode without the property (P34). After the flag drop the node
  keeps its `me` sstables, which cannot be marked pending repair: rewrite them (`nodetool upgradesstables`) before any
  incremental repair, and use a full repair until then (P34). While some nodes are still in the mode, the nodes without
  it set `stream_entire_sstables: false`, since a node in the mode refuses an entire-sstable stream of a version other
  than the big 3.x ones (P34). The preflight tool (P35) runs on every DSE 5.1 node before the first node, from the HCD
  2.0 tarball on JDK 17, right after `nodetool flush system`, `nodetool flush system_schema` and `nodetool flush
  system_auth`, since it reads those tables from their sstables (`system_auth` since P36); with `--jvm-options <file>`
  when the installation keeps `jvm.options` elsewhere than next to `cassandra.yaml`, and with the command line of the
  running DSE process checked for the JVM options set elsewhere (`cassandra-env.sh`, `JVM_OPTS`, `JVM_EXTRA_OPTS`,
  `/etc/default/dse`), which the tool does not read (9.7, item 58). The runbook rules hold: no plan, question, decision
  or test ids, no SHAs or PR numbers.
* **Found outside the series.** `Row.toString` of a row with a non-frozen UDT ran out of memory in a test of P34, whose
  tests compare `Unfiltered` objects instead (P34's entry): a candidate issue on github.com/eolivelli/cassandra, not
  filed, outside the series' scope.

### 9.6 What waited on Q65 and Q66, and what waits on Q67

A65 and A66 answered Q65 and Q66 (2026-11-04). Each row names the patches its answer now feeds; what an answer read in
the source but could not observe goes to the lab cell named (9.5); P27's capture (cell 1, done) observed what the rows
say, its confirmations and corrections in each row. Every owner's choice of 9.7 up to item 44 is decided (items 1 to 15
by 3ei, 3eg and 3ej, item 20 by the owner, items 16 to 19 and 21 to 44 by 3ek), and items 45 to 76, raised by P34
(45 to 54), the commits of 3ek in P29 and P31 (55 and 56), P35 (57 to 62), P36 (63 to 67) and P37 (68 to 76), are open;
and Q67 (2026-11-06) is open, for P38 and for P37's warning about hints for HCD 2.0 targets.

| Answer | Question | Patches and items it feeds |
|---|---|---|
| the owner (A65 answered) | online or offline `me`: online (decision 3ei; the study, on A65's facts, supported it); the DSE 5.1.51 write path (Q65.3) and a DSE tool that writes `me` (Q65.1, Q65.2), answered | P34 (online), 9.2.4 |
| A65, Q65.4 (answered) | SAI component files and unknown `TOC.txt` entries on a 5.1 start: ignored | P37 (a warning, not a refusal, decision 3ei); P33's refusal kept for the schema of the two families (9.7, item 9) |
| A65, F9 (answered) | `Digest.crc32`, not `adler32`; the CRC component of an uncompressed `me` | nothing (P34, 9.2.4) |
| A66, Q66.1 (F2, answered) | a flushed header names a DSE column only if a row wrote it, a compacted one names all five (`SerializationHeader.make`); the persister's writes are in the commit log | P30 (the read of DSE 5.1's sstables required, done as dropped system columns, 9.7, item 21; the replay of a persister write), P27 (the capture), P35 (the reader); P27's capture confirms the headers and corrects item 4: `workloads` is a frozen set |
| A66, Q66.2 (F11, answered; confirmed by P27's capture) | `RELEASE_VERSION` `3.11.3.5151`, from the Gradle files, no build run | P28 (9.2.2's rule: `3.11.3.` and digits; the WARN's build), P31, P32 (the seeding), P35; P27's capture confirms the string and `NET_VERSION` 11 |
| A66, Q66.3 (F3, answered) | `active` as a string reads as true; no DSE state counts as 4.8.0 unless a saved row has a `dse_version`; an unparsable `dse_version` throws on every gossip round that carries it | P32, 9.2.3 (`5.1.51`, `none` refused; 9.7, item 4; `active` sent as the string, which P27's capture shows 5.1.51 gossiping; `health` left out, read as 0); lab cell 4 |
| A66, Q66.4 (F4, answered) | 5.1.51 lacks CASSANDRA-15097: every state received fires the listeners | P32 (delta gossip to a 5.1 peer, pinned by a test); lab cell 4 |
| A66, Q66.5 (C2, C3, answered) | the stored raw version of an HCD peer flip-flops between 12 and 11: 5.1 pulls and pushes schema whenever a handshake stored 11 last | P31 (pushes ignored, pulls answered with no schema), the runbook (the schema freeze); lab cell 4; 9.7, item 15 |
| A66, Q66.6 (F5, answered) | a failure response to `PREPARE_MESSAGE` stops a 5.1 coordinator at once; the three types with `CAL_BAC` | P31 (the `REPAIR_MESSAGE` answer), the runbook (restart or wait); lab cell 5; P27's capture confirms the three types, and the default repair full, as Q64.6 says, `PREPARE_MESSAGE` and `ANTICOMPACTION_REQUEST` sent by it too |
| A66, Q66.7 (F8, C1, answered) | the installed `cassandra.yaml` has `start_rpc: true`; inside DSE only CFS reads through Thrift (MEDIUM, a negative search) | P35 (Thrift on reported, blocking), P31 (the refusal kept), P33 (CFS); the runbook; P27's capture confirms `start_rpc: true` |
| A66, Q66.8 (F10, answered) | `DSE_RLACA`: the column name's bytes; the `rows/` target is a filtering value; V1 or V2 by the cluster minimum | P33 (the start check, the expression refused), P35 (enforcement reported), P36 (the key blocking); P27's capture confirms the bytes, shows the expression on the wire (V2 by item 4's rule, not told by the bytes), and shows `RESTRICT ROWS` and `UNRESTRICT ROWS` on a view (9.7, item 18) |
| A66, Q66.9 (F6, answered) | no TLS protocol or suite pinned, the JDK engine, Java 8 update 40 or later, no netty-tcnative | P32 (no change expected), P35 (the settings reported); lab cell 3; P27's capture confirms Java 8 and no netty-tcnative |
| A66, Q66.10 (F7, answered) | no per-node native port; how 5.1 announces a peer to drivers; unknown `STARTUP` options ignored; the V5 beta frame is V4's; continuous paging on `READ` and `RANGE_SLICE`; GROUP BY at 4 and 5; `cqlsh` on `DSE_V1` or V4 | P31 (the ordinals), P32 (the states sent), P35 (the ports reported), the runbook; lab cell 10; 9.7, item 14 |
| A67 (open) | Q67: DSE 5.1.51's hints package and its serialization of a hint and a mutation at 10 and 11 against Apache Cassandra 3.11.3; the descriptor parameters it reads; the file name and CRC rules; a file for an unknown host id or of an unexpected version; a hint of a table or column it does not know; the dispatch rule | P38 (its tests, its compressors, its start check), P37 (the warning about hints for HCD 2.0 targets); lab cell 12 |

### 9.7 The owner's choices

Every item up to 44 is decided; items 45 to 54, raised by P34 (2026-11-07), 55 and 56, raised by the commits of 3ek in
P29 and P31 (2026-11-07), 57 to 62, raised by P35 (2026-11-07), 63 to 67, raised by P36 (2026-11-07), and 68 to 76,
raised by P37 (2026-11-08), are open, each with its recommendation. Items 1 to 15: item 11 by decisions 3eg and 3ej (the
IBM header on every file the series adds other than a fixture), the others by decision 3ei (2026-11-06; the owner: "keep
dse6-split / implement the writer for the old hint format / the rest is good, let's go"). Item 20, raised by P27's
capture, by the owner (2026-11-06). Items 16 to 19 and 21 to 44, raised by P29 (16 and 17), P27's capture (18 and 19),
P30 (21 and 22), the restack of P28 to P30 on P27 (23), P31 (24 to 30), P32 (31 to 37) and P33 (38 to 44), and 3ej's
reading of item 11, by decision 3ek (2026-11-07; the owner: "Item 23: ok / Item 43: fall back / Section 9.7: yes to
all"), each as the plan recommends: for item 23 the recommendation (c), for item 43 the change to P33 ("fall back").
Each item keeps its text, with the decision below it.

**Decided by 3ek, applied (2026-11-07).** The decisions that change code in an opened patch; each change was added to
the patch's pull request as a commit of its own (P29 at `c5decbcd2f`, P31 at `0d12f3403e`, P33 at `31e51deb81`), the
patches above it restacked (P30 at `c7c57bbdb1`, P32 at `9ecbc11bb4`, P34 at `8f2fd7ed36`), the three ported to the
integration branch as `b771bc4cd0`, and the patch's entry (9.4) carries a "Decided (3ek), applied" note. The table keeps
each change as decided; each row says how it was applied ("Applied …"):

| Item | Patch | Change | Tests |
|---|---|---|---|
| 16 | P31 | In `StartupChecks`, next to `checkDsePeersWithoutFlag`, a start in `DSE_6` refused while the 5.1 marker `dse51-upgrade-in-progress` exists (`DseUpgradeMarker.exists(DSE_5_1)`) or the record of DSE 5.1 peers `dse51-peers-seen` lists a peer, the refusal naming the files and the remedy (start with `DSE_5_1`, or delete them once every node runs this software); a `DSE_6` node that never ran in `DSE_5_1` sees no change; the exception to 9.1's 1.2 for `DSE_6` recorded in the PR body. Applied, with four differences: the files are checked with `Files.exists`, not `DseUpgradeMarker.exists(DSE_5_1)`, which counts a marker it cannot check as present and would refuse every `DSE_6` node whose metadata directory cannot be read; a record that is there and cannot be read refuses too; the record's remedy is the one of the `NONE` refusal (the record empties itself; delete it by hand only after checking), not "delete them"; and `ignore_dse_peers` lets the start go on in `DSE_6` too, with a WARN of its own (item 56 follows) | `Dse51StartupChecksTest`: a `DSE_6` start refused with the 5.1 marker present and with the record listing a peer, the text naming the files and the remedy, and accepted with neither; `Dse6StartupChecksTest` unchanged. Applied: also the record unreadable, both files, the override's WARN with the DSE 6 marker then written and the `DSE_5_1` start then refused by it, a record listing no peer and a metadata directory that is a file or cannot be searched accepted, and the WARN of a DSE 5.1 marker whose content cannot be written (the class at 20) |
| 19 | P29 | `DseTransactionLogs.removeRecordTime`: in `DSE_5_1` the update time of a remove record written as the files give it, in milliseconds, no longer cut to the second (kept cut only if the review finds a Java 8 update that DSE 5.1.51 supports and that reads file times at a second's resolution); the javadocs of `DseTransactionLogs` and `LogRecord`, and the entry's deviation (4). Applied: `removeRecordTime` removed, the times in milliseconds; the review found the Java 8 builds the condition names (every build without the fix of JDK-8177809, on Linux), and the commit keeps milliseconds, for the owner (item 55) | `DseTransactionLogsTest.theRecordsOfTheLogsDse51WroteAreTheOnesBuiltHere`: the records the mode writes carry the captured millisecond times, no longer the cut; `DseTransactionLogsTest`, `LogTransactionDse51Test` (the logs the mode writes checked against their files at start). Applied differently: the millisecond times of the records the mode writes are checked by a new test, `DseTransactionLogsTest.theRemoveRecordsTheModeWritesCarryTheCapturedTimes` (with the path and the number of files), and `theRecordsOfTheLogsDse51WroteAreTheOnesBuiltHere` now checks the captured logs only, never skipped |
| 23 | P29 | `HintsDescriptor.loadStatsComponent`: `NoSuchFileException` caught as an absent companion, as `FileNotFoundException` is, and logged at the intended WARN, in every mode; the exception to 9.1's 1.2 recorded in the PR body | `DseHintsFileTest`: P27's captured file, without its statistics companion, loaded with the WARN and no ERROR in every mode (the pin of the ERROR replaced); a hints file of this software without its companion, with `NONE`, the same WARN. Applied as written, empty statistics asserted (`aHintsFileOfThisSoftwareWithoutItsStatisticsIsLoadedWithAWarningWithNone`) |
| 43 | P33 | `Dse6AccessControlCheck`, in `DSE_5_1` only: the cluster-wide pass keeps its retry for up to `dse_restrictions_check_wait_seconds`; if the cluster-wide read still fails at the end of the wait, this node's replica is checked and the node starts, with the new WARN of item 43, as long as that replica's `role_permissions` has neither `restricted` nor `grantables`; compatstatus' source `this node's replica only: the cluster-wide read failed (…)`; `DSE_6` unchanged; the texts that describe the passes or the two properties: the class javadoc of `Dse6AccessControlCheck`, and the javadocs in `CassandraRelevantProperties` of `dse_restrictions_check_wait_seconds` ("the start is refused") and `dse_restrictions_local_check_only` ("a node in `DSE_6`"); 1.6's rows of the two properties. Applied, with one difference: the fallback covers a read failing on the request only (unavailable replicas, a timeout, a read failure, the kind the wait retries); a read aborted by the guardrails or failing otherwise still refuses the start, as in `DSE_6`, and `dse_restrictions_local_check_only` still covers it; the refusal kept on a table of DSE 6's shape gives its reason | `Dse6AccessControlCheckTest`, its `DSE_5_1` cases: the start on this node's replica after the wait, with the WARN and the source; the refusal kept when the replica's table has `restricted` or `grantables`; the cluster-wide read taken when it succeeds; its `DSE_6` cases unchanged; `CompatStatusTest` (the source); in-JVM `Dse51ModeSmokeTest` started without `dse_restrictions_local_check_only`, `dse_restrictions_check_wait_seconds` lowered to a few seconds so that the wait stays far below the fork timeout, the new WARN asserted; `Dse6GuardsTest` unchanged. Applied, with a single attempt, a grant on the replica, `restricted` and `grantables` alone and both, a guardrail abort and another error refused, and `DSE_6` on a table of DSE 5.1's shape (39 tests) |
| 44 | P33 | `Dse6NonCoreTraces.verifyDse51AtStartup`: a table or view compacted by `DateTieredCompactionStrategy` refused before the schema load, in a group of its own ("a compaction strategy this software no longer has"), with the remedy (`ALTER TABLE` or `ALTER MATERIALIZED VIEW` to `TimeWindowCompactionStrategy` on 5.1 before the first node); the compaction of `system_schema.views` read too, for that class and for `TieredCompactionStrategy` and `MemoryOnlyStrategy`; compatstatus reports it on its line of non-core traces; the class javadoc of `Dse6NonCoreTraces`, which names the two DSE classes on tables only. Applied as written, the yaml comment of the mode naming the refused strategy | `Dse6NonCoreTracesTest`: a table and a view compacted by `DateTieredCompactionStrategy` refused, with the remedy; a view compacted by `TieredCompactionStrategy` and one by `MemoryOnlyStrategy` refused as a table is; its `DSE_6` cases unchanged, and with `NONE` and `DSE_6` the compaction of views not read; `CompatStatusTest` (the line of non-core traces) |

Decided by 3ek for later patches and the runbook, taken when they are written: item 18 (P36's two blocking checks on
every node, a view's `DSE_RLACA` key and the leftover row; P36's remedy for a view restricted to rows, the view dropped
on 5.1 and created again without the restriction; and the runbook's ban on `RESTRICT ROWS` and `UNRESTRICT ROWS` on
views; the repair of the row a failed `UNRESTRICT ROWS` on a view leaves is decided after a local trial on real DSE
5.1.51 nodes, a pending task of 9.5, which also runs the drop and creation of a restricted view before P36 and the
runbook state either), item 41 (P36's warning of proxy grants, and the runbook's DSE 6 rule carried over: applications
log in as the role they need), item 44 (P36 does not check the class itself: the preflight reports it through P33's
markers, P35), items 22 and 39 (P37 settles which of the 5.1 marker and P30's record the rollback removes, and rewords
P33's text if it keeps the marker), item 28 (P38's refusal names DSE 5.1, the release of the mode), and the runbook
notes of items 23, 39, 43 and 44 (9.5). Pending beside them: the two questions item 44 leaves outside it, for the next
questionnaire (9.5). *Taken by P36 (2026-11-07): items 18, 41 and 44, as decided, the remedy for a restricted view
stated marked as not validated, the repair of the leftover row still waiting on the trial (item 18's update).*
*Validated by the local trial (2026-11-07): the remedy for a restricted view as P36 states it, and the repair of the
leftover row chosen, both for the runbook; P36's and P33's texts follow as item 64 proposes, open to the owner
(item 18's validation note).* *Taken by P37 (2026-11-08): items 22 and 39, the rollback keeping the 5.1 marker and
removing P30's record and its `.tmp` file, P33's text reworded to the record only, and P35's node inspection blocking a
node that kept both (items 22's and 39's updates; item 69).*

1. The source selector `internode_compatibility_mode: DSE_5_1` (9.2.1), and the storage mode of the same name, the two
   requiring each other (9.2.4). *Decided (3ei, the owner, 2026-11-06): as recommended.*
2. The base of the series: one chain on P25 (9.3). *Decided (3ei, the owner, 2026-11-06): as recommended; P28 is opened
   first, on P25, and P27 is inserted below it once its capture exists (9.3).*
3. DSE 5.1.51 only: the preflight tool blocks another 5.1.x before the first node; the server logs a WARN for a peer of
   another 5.1.x and does not refuse it (9.2.2). A66 (Q66.2) gives the string the WARN reads: a 5.1.51 node's release is
   `3.11.3.5151`, the `dse-db` version followed by the DSE version without its dots (MEDIUM, no build run; P27's capture
   confirms it); another 5.1.x is also told by its `dse_version` (9.2.2), whatever base version its `dse-db` has.
   *Decided (3ei, the owner, 2026-11-06): as recommended.*
4. The `dse_version` gossiped to 5.1 nodes: `5.1.51`, `none` refused (9.2.3). A66's facts (Q66.3) support it: a value
   5.1 cannot parse throws on every gossip round that carries it, logged at error, and skips the rest of that gossip
   message; `5.1.51` keeps every gate as in an all-5.1 cluster; and, by the plan's reading, with `none` a 5.1 node with
   no saved row for an HCD node (one bootstrapped or replaced during the mixed phase, or after a `removenode`) would
   count it as 4.8.0, keep its cluster minimum at 4.8.0 at most, its version gates closed, and write RLAC expressions at
   V1 while the other 5.1 nodes write V2 (the other 5.1 nodes keep the `dse_version` they saved while the HCD node ran
   5.1.51). `active` as a string or a boolean reads the same, and no `server_id` is needed. *Decided (3ei, the owner,
   2026-11-06): as recommended.* *Update (2026-11-06, P27's capture): DSE 5.1.51 gossips `active` as the string
   `"true"`, so the state sent takes the string (9.2.3), within this item's decision, which rested on the two forms
   reading the same; the choice of `5.1.51` is unchanged; `health`, which the capture shows as Q64.49 item 1 has it, is
   left out (9.2.3).*
5. `-Dcassandra.force_3_0_protocol_version=true` on a 5.1 node: refused (the handshake already refuses version 10, the
   preflight tool blocks the property), not accepted (P32, P35). *Decided (3ei, the owner, 2026-11-06): as recommended.*
   *Update (2026-11-07, P32 opened): refused both ways, the refusal naming the property in `DSE_5_1`: inbound as before,
   and outbound too, a pre-4.0 request below 11 made at 11 so that such a node answers 10 and is incompatible (item
   32).*
6. Hints at rollback: the check refuses while hints remain; the runbook waits for their delivery or removes them and
   repairs; no writer of hints version 1 (9.2.6). *Decided (3ei, the owner, 2026-11-06): not as proposed: "implement the
   writer for the old hint format". A new patch, P38 on P37, writes every hints file of a node in `DSE_5_1` mode at
   version 1, with the mutations at messaging version 11, as DSE 5.1.51 writes its own (Q64.27 item 2), so that a node
   rolled back to DSE 5.1.51 delivers them; P37 accepts version-1 files and still refuses any other version (9.2.6, P37,
   P38). P38 waits on Q67.*
7. The writer of `me`: online (9.2.4; the study, on A65's facts, supports it: offline costs about as much code, and
   online keeps the rollback's time independent of the data volume), with incremental repair, anticompaction and
   transient replication refused while it runs. *Decided (3ei, the owner, 2026-11-06): as recommended: online (9.2.4,
   P34).*
8. The end of the rollback window of a single-node cluster: the flag drop, which sets
   `internode_compatibility_mode: NONE` and `storage_compatibility_mode: HCD_1` together; for larger clusters 3ed's
   window stands (9.2.5). *Decided (3ei, the owner, 2026-11-06): as recommended.*
9. SAI indexes refused in `DSE_5_1` mode even with `allow_ddl` (P33), and a rollback refused while an `SAI+` component
   file is left (P37). A65 (Q65.4) bears on the two differently: DSE 5.1.51 ignores SAI component files next to a `me`
   sstable, with no warning, and removes them with the sstable (MEDIUM in A65, unverified beyond the transaction log
   record), and once no transaction log is left only the Data file's version refuses a start. So P37's refusal is
   stricter than needed (the runbook could remove the files instead), while P33's loses only one of its reasons, a
   rollback meeting the index's files: A65 says nothing of an SAI index in the schema of a mixed cluster with 5.1 nodes.
   P31's schema handling, which A66 (Q66.5) makes necessary, gives P33 a second reason: an HCD node never sends its
   schema to a 5.1 node (pushes not sent, pulls answered with no schema), so an SAI index created on an HCD node would
   exist in the schema of the HCD nodes only, and would split the cluster's schema until the last node runs HCD 2.0.
   *Decided (3ei, the owner, 2026-11-06): as recommended: P33 keeps its refusal of SAI indexes in `DSE_5_1` mode,
   `allow_ddl` or not (the second reason); P37 warns about leftover SAI component files and does not refuse, and the
   runbook may remove them (9.2.6, P37).*
10. SASI indexes dropped on DSE 5.1 before the first node, the preflight tool blocking (9.2.6, P36). A66 (Q66.5) adds a
    reason for "before the first node" rather than during the upgrade: a `DROP INDEX` run on a 5.1 node in the mixed
    phase reaches the other 5.1 nodes and is ignored by the HCD nodes (P31). *Decided (3ei, the owner, 2026-11-06): as
    recommended.*
11. The header of a DSE file copied into P34. *Decided (decision 3eg, the owner, 2026-11-04, and 3ej, 2026-11-06): the
    IBM header on every DSE source file new to the tree, whether DSE gave it the DataStax header, the ASF header or
    none, as on every new file (1.3); fixture files carry none; a file already in the tree keeps its own (3ej's reading,
    taken by 3ek).*
12. The branch prefix `dse51/`, the label `dse51-split` (the owner's skill `.bob/skills/dse6-pr-sync` of the integration
    branch selects pull requests by `dse6-split` and would need to learn the new label, and the origin label
    `dse-to-hcd2` to be applied as for P00 to P26), and HCD-608 as the umbrella ticket of the 5.1 series too (9.1).
    *Decided (3ei, the owner, 2026-11-06): "keep dse6-split": the pull requests of the series take the label
    `dse6-split`, no `dse51-split` label is made, and the skill needs no change; the prefix `dse51/` and HCD-608 as
    recommended (9.1).*
13. The lab matrix of 9.5 in place of an in-JVM harness for 5.1; P13 and P21 unchanged. With A66 the matrix also carries
    what A66 read in the source but could not observe: the captured headers, `RELEASE_VERSION` and `DSE_RLACA` bytes
    (cell 1), the first start after a stop without a drain (cell 2), the TLS negotiation (cell 3), how 5.1.51 reads the
    HCD nodes' gossip and schema traffic (cell 4), the refused repair (cell 5) and the drivers (cell 10); A66 adds no
    cell. *Decided (3ei, the owner, 2026-11-06): as recommended; item 6's writer adds cell 12 (9.5).* *Update
    (2026-11-06): cell 1 is done, by P27's capture, run locally; its lab playbooks were given no 5.1.51 run.*
14. The native port (new with A66). DSE 5.1.51 publishes no per-node native port, and the port in each event it sends to
    drivers is its own (Q66.10 item 4), so drivers use one port for every node: each HCD 2.0 node keeps the
    `native_transport_port` of the 5.1 nodes until the last of them is upgraded. A 5.1 cluster with two ports
    (`native_transport_port_ssl` set) is a harder case: HCD 2.0 deprecates `native_transport_port_ssl`
    (`config/Config.java`, CASSANDRA-19392), and by the plan's reading an HCD node, which sees no native port of a 5.1
    peer, would announce the plain port to a driver on its TLS port (cell 10 checks it). **Recommendation:** a runbook
    rule, with the ports reported by the preflight tool (P35) and no server check (an HCD node cannot see a 5.1 node's
    native port in gossip); for two ports, one port on 5.1 before the first node, with `optional` client encryption
    during the move (the option exists in 5.1.51, Q66.9), the preflight tool blocking while two ports are set; a change
    of port only after the flag drop. *Decided (3ei, the owner, 2026-11-06): as recommended.*
15. Schema changes made on a 5.1 node during the upgrade (new with A66). 5.1's version check does not keep it from
    pushing a schema change to an HCD 2.0 node (Q66.5), and P31 ignores such a push, as for DSE 6, so a DDL run on a 5.1
    node in the mixed phase reaches the other 5.1 nodes only, and the two families' schemas differ. By the plan's
    reading the change does not stay out: a 5.1 node upgraded while it holds it brings it in its own `system_schema`,
    and the HCD nodes, which exchange schema among themselves, then take it (or conflict on it) past the freeze of
    9.2.5, while a rollback restores the `pre-hcd-<timestamp>` snapshot without it (cell 4 checks what happens).
    **Recommendation:** keep the DSE 6 handling (the push ignored, counted and logged at WARN at most every ten minutes;
    the pull answered with no schema) and the runbook's ban on DDL from 5.1 nodes, with the counter of `nodetool
    compatstatus` as the operator's check and a check of schema agreement among the 5.1 nodes before each node's upgrade
    (`nodetool describecluster`; the cluster aggregate of P36 could report disagreeing schema versions too); applying a
    push from 5.1 is rejected, since the rollback restores `system_schema` and the freeze of 9.2.5 holds until the flag
    drop. *Decided (3ei, the owner, 2026-11-06): as recommended.*
16. A start in `DSE_6` on a node with the DSE 5.1 files (new with P29). P29 refuses a start with `NONE` while
    `dse51-upgrade-in-progress` or `dse51-peers-seen` exists, but not a start in `DSE_6`, which reads neither file, so
    that `DSE_6` stays as it is (9.1's 1.2). Such a start is a configuration mistake: a node of the 5.1 upgrade started
    in `DSE_6` speaks DSE 6's dialect, with DSE 6's GROUP BY ordinals, to its DSE 5.1 peers; P31, which lets DSE 5.1
    peers connect, is what makes the mistake reachable in a real upgrade. The mistake takes more than the internode mode
    changed: `DSE_6` requires `sstable.selected_format: bti` (`applyDse6SSTableOutput` refuses the start otherwise,
    before any startup check), where the 5.1 mode requires `big`, and from P34 on `storage_compatibility_mode` must go
    from `DSE_5_1` to `HCD_1` too. With those changed, until P34 the start is still refused by `checkDse6Artefacts` for
    any big `nb` sstable the mode wrote (`DSE_6` accepts big up to `me`); from P34 on the node writes `me`, and nothing
    refuses it. **Recommendation:** refuse it in P31, with a refusal that fires only while those DSE 5.1 files exist, so
    that a `DSE_6` node that never ran in `DSE_5_1` sees no change; an exception to 9.1's 1.2 for `DSE_6`, which the
    owner decides. *Update (2026-11-07, P31 opened): left out of P31 and still open. The PR body sketches it: in
    `StartupChecks`, next to `checkDsePeersWithoutFlag`, a start in `DSE_6` is refused when
    `DseUpgradeMarker.exists(DSE_5_1)` or the record of DSE 5.1 peers lists a peer, the refusal naming the files and the
    remedy (start with `DSE_5_1`, or delete them once every node runs this software); a `DSE_6` node that never ran in
    `DSE_5_1` sees no change; the tests, a `DSE_6` start refused with the DSE 5.1 files present in
    `Dse51StartupChecksTest`, `Dse6StartupChecksTest` unchanged. The recommendation is unchanged; if the owner takes it,
    it is added to P31's PR.* *Decided (3ek, the owner, 2026-11-07): as recommended: P31 refuses a start in `DSE_6`
    while the 5.1 marker exists or the record of DSE 5.1 peers lists a peer, as the PR body's sketch above has it, an
    exception to 9.1's 1.2 for `DSE_6` that the owner grants, recorded in P31's PR body; to apply (the table above).*
    *Applied (2026-11-07, P31's second commit, `0d12f3403e`), with four differences from the sketch (the table above):
    the files are checked with `Files.exists`, since `DseUpgradeMarker.exists(DSE_5_1)` counts a marker it cannot check
    as present and would refuse every `DSE_6` node whose metadata directory cannot be read; a record that is there and
    cannot be read refuses too; the record's remedy is the one of the `NONE` refusal; and the override applies in
    `DSE_6` too, with a WARN of its own. The first remedy of the refusal raises item 56.*
17. Both upgrades' files with the override (new with P29). With `NONE`,
    `-Dcassandra.internode_compatibility_mode.ignore_dse_peers=true` set and files of both upgrades present, the WARN
    names the DSE 6 files only: P29 checks the DSE 5.1 files only when no DSE 6 file is found. Listing both would change
    the DSE 6 WARN, which `Dse6StartupChecksTest.noneIsRefusedWhenTheMarkerCannotBeChecked` pins (where the metadata
    directory cannot be read, every file "may be present"); and a node of one upgrade has no file of the other.
    **Recommendation:** leave it as it is. *Decided (3ek, the owner, 2026-11-07): as recommended: as it is.*
18. Row-level access control on views (new with P27's capture). On DSE 5.1.51 `RESTRICT ROWS` on a view reaches only the
    node that runs it, and `UNRESTRICT ROWS` on a view fails with an `AssertionError`, leaving on that node a row of
    `system_schema.tables` named after the view, after which DSE 5.1.51 cannot start the node again (P27's schema
    fixture holds that state; what HCD 2.0 does with it P33 checks). So `UNRESTRICT ROWS`, P36's remedy for a table,
    cannot be the remedy for a view, and the leftover row needs a repair of its own. **Recommendation:** the runbook
    forbids `RESTRICT ROWS` and `UNRESTRICT ROWS` on views on 5.1; P36 looks for a view's `DSE_RLACA` key and for the
    leftover row on every node, both blocking, and P33 refuses the start of a node holding either in `DSE_5_1` mode with
    a text that names them; the remedy for a restricted view is to drop the view on 5.1 and create it again without the
    restriction, and the repair of the leftover row is chosen once a local run on real DSE 5.1.51 nodes has tried it;
    neither is written into P36 or the runbook before that run has validated it. *Update (2026-11-07, P33 opened): P33
    follows the recommendation's server half: in `DSE_5_1` a node holding a view's `DSE_RLACA` key, or the row a failed
    `UNRESTRICT ROWS` on a view leaves, refuses to start, with texts that name them and say not to run `UNRESTRICT ROWS`
    on a view; it repairs nothing and gives no remedy for a view, none being validated. The leftover row is refused
    before the schema load, on raw rows (item 38): without the mode, and in `DSE_6`, the load fails on the shared id
    with an error that names no cause. Still open: the remedy for a restricted view and the repair of the leftover row,
    chosen after a local run on real DSE 5.1.51 nodes; P36 and the runbook wait on them. For a table, `UNRESTRICT ROWS`
    does not revoke the `rows/` grants (Q66.8, the statement's item 3), which P33 refuses at start: the remedy for a
    table adds their `REVOKE`, in P36 and the runbook.* *Decided (3ek, the owner, 2026-11-07): as recommended: the
    runbook forbids `RESTRICT ROWS` and `UNRESTRICT ROWS` on views on 5.1; the remedy for a view restricted to rows is
    to drop the view on 5.1 and create it again without the restriction (the runbook, P36's text); the repair of the
    leftover row is decided after a local trial on real DSE 5.1.51 nodes (decision 3bz), a pending task (9.5) that also
    runs the drop and creation of a restricted view, before P36 and the runbook state either; P33 is unchanged, P36
    waits on the trial.* *Update (2026-11-07, P36 opened): P36 blocks on a view's `DSE_RLACA` key (`RESTRICTED_VIEW`)
    and on the leftover row (`VIEW_TABLE_ROW`), the aggregate naming the nodes whose schema holds each; it prints the
    decided remedy for a restricted view (the `REVOKE` of its `rows/` grants, the view dropped on 5.1 and created again
    without the restriction), marked as not validated (`SchemaInspector.VIEW_REMEDY_NOT_VALIDATED`: "this remedy is not
    validated on DSE 5.1.51 nodes yet: confirm it with the upgrade owner before running it"), and reports the leftover
    row only, with no repair, telling the operator not to upgrade the node and to report to the upgrade owner. A local
    trial on real DSE 5.1.51 nodes is now running, to validate the remedy and choose the repair; after it, P33's text
    and P36's marker are aligned (item 64).* *Validated (2026-11-07, the local trial, run locally as P27's capture was,
    decision 3bz, on a local three-node DSE 5.1.51 cluster with `DseAuthenticator`, `DseAuthorizer` and
    `DseRoleManager`, `allow_row_level_security: true` and `system_auth` at `SimpleStrategy` with three replicas): (1) a
    table's `RESTRICT ROWS` reaches every node with its `DSE_RLACA` key; a view's lands on the node that ran it only, as
    P27's capture found, the schema versions still agreeing; new: at the next restart of that node the view's key
    spreads to every node (the schema versions split for about 60 s, then agree, and every node then enforces it), so
    after any restart any node's report may show it; (2) the remedy 3ek decides works as written: the `REVOKE` of the
    view's `rows/` grants, `DROP MATERIALIZED VIEW`, then `CREATE MATERIALIZED VIEW` without the restriction, gives the
    view a new id, rebuilt with all its rows, listed in `system.built_views` and at `SUCCESS` for every host in
    `system_distributed.view_build_status`; after a drain and a restart of every node, no `DSE_RLACA` key, no stray row
    of `system_schema.tables` and no `rows/` row of `role_permissions` read at `ALL`; `DROP MATERIALIZED VIEW` alone
    also removes the view's `rows/` grants (the `REVOKE` redundant but harmless); the old view's directory remains, with
    its `snapshots` and `backups` only; for the table, `UNRESTRICT ROWS`, then the `REVOKE` of its `rows/` grants; (3)
    `UNRESTRICT ROWS` on a view fails with an `AssertionError` in `Schema.addTable`, from `UnRestrictRowsStatement`,
    which merges the schema on that node only (also why a view's `RESTRICT ROWS` stays local), and leaves on that node a
    row of `system_schema.tables` with the view's name and id, the schema versions still agreeing; after a drain the
    node does not start ("Attempting to load already loaded view"); the row never reached the other nodes. Repairs
    tried, each judged by whether the node starts, the schema agrees and the base table is intact ("it works": all
    three): (a) `DROP MATERIALIZED VIEW` on that node before its restart fails (`MissingColumns`), but the drop reaches
    the peers and leaves on that node a row of `system_schema.tables` without columns, so the node fails at start with
    "No partition columns found", Cassandra's error naming the repair (`-Dcassandra.ignore_corrupted_schema_tables=true`
    and the `DELETE`s); (b) the drop run from another node while that node is down: the node still does not start; (c)
    recommended, on the node still running: as a superuser on that node, `DELETE FROM system_schema.tables WHERE
    keyspace_name = '<keyspace>' AND table_name = '<view>'` (not the rows of `system_schema.columns`, which the view
    uses, unless a `DROP MATERIALIZED VIEW` was already run on that node, when its rows there are deleted too), a drain,
    a restart, `nodetool describecluster` checked, then the remedy for a restricted view, needed anyway since the key
    spreads at the restart: it works, nothing left (after (a), whose drop reached the peers, the runbook adds the
    creation of the view again without the restriction, a step the trial did not run); (d) a node already down after
    (a), refused with `MissingColumns` or "No partition columns found": one start with
    `-Dcassandra.ignore_corrupted_schema_tables=true`, both `DELETE`s, a restart without the property: it works (the
    runbook adds the creation of the view again without the restriction, which (a) dropped, a step the trial did not
    run); (e) a node already down, refused with "Attempting to load already loaded view": the property does not help;
    the node's `system_schema` sstables moved aside (kept), a start that pulls the schema from its peers, then the
    `REVOKE` of the view's `rows/` grants; if the node was not drained, its unflushed writes are skipped at the replay,
    so a repair follows: it works, with WARN lines only (the trial's record names no other line); moving aside only the
    sstable that holds the row also works, but only when the row sits alone in it (no DSE 5.1.51 tool deletes a row from
    an sstable), so not for the runbook; after (e) the runbook adds a run of the preflight tool on every node, not part
    of the trial, since a key spread earlier would stay in the pulled schema; (f) `nodetool resetlocalschema` works only
    after a restart and breaks the logins meanwhile: not to be used; (4) after the remedies nothing P33's start checks
    refuse is left (no `DSE_RLACA` key, no `rows/` row read at `ALL`, no row of `system_schema.tables` of a view, the
    same on every node), with one caveat: the repair (e) drops the view's restriction but keeps its `rows/` grants,
    which P33 refuses until they are revoked (hence the `REVOKE` in it). So the item is decided and validated where it
    waited on the trial: the remedy for a restricted view as decided and as P36 states it, with the drop alone removing
    the grants; the repair of the leftover row (c) on a running node, (d) and (e) in the runbook for a node already
    down, `nodetool resetlocalschema` not to be used, never `UNRESTRICT ROWS` on a view (the runbook's ban, 3ek). The
    texts of P33 and P36 change as item 64 proposes, follow-ups that wait on the owner.*
19. The update time of a remove record (new with P27's capture). P29 cuts the update time of a remove record written in
    `DSE_5_1` mode to the second, since DSE 5.1.51 compares it exactly with the files' times, which P29 took as read on
    Java 8 at a second's resolution. P27's transaction logs, written by DSE 5.1.51 on Java 8 update 512, contradict that
    premise. The committed log of the captured compaction (`txn/dse-5.1.51/committed/`, a `me_txn_compaction_<id>.log`)
    holds six lines, an `ADD`, four `REMOVE`s and a `COMMIT`, the `ADD` and `REMOVE` lines of the shape `TYPE:[<path of
    the sstable without the trailing ->,<update time>,<number of files>][<CRC32>]`, the `COMMIT` line
    `COMMIT:[,0,0][<CRC32>]`; the four remove times, 1793959727055, 1793959737286, 1793959731145 and 1793959734397, are
    in milliseconds, none of them on a whole second (the in-progress log holds the `ADD` line only). So Java 8 on that
    platform reads the files' times to the millisecond, and DSE 5.1.51, comparing exactly, would find a remove record
    written by P29, cut to the second, different from its files' times; this software accepts both, since it compares
    the times cut to the second. Since the restack of P28 to P30 on P27,
    `DseTransactionLogsTest.theRecordsOfTheLogsDse51WroteAreTheOnesBuiltHere` pins both facts, the captured millisecond
    times and the cut the mode writes; P29's behaviour is unchanged. It does not matter for a rollback, which P37
    refuses while any transaction log is left, nor, as P29's tests show, for this software's own start on the logs it
    wrote. **Recommendation:** write the update time as the files give it, in milliseconds, as DSE 5.1.51 does on the
    Java 8 of the capture (a change to P29's `removeRecordTime` and its tests); keep the cut only if the review finds a
    Java 8 update that 5.1.51 supports (update 40 or later, Q66.9) and that reads file times at a second's resolution.
    *Decided (3ek, the owner, 2026-11-07): as recommended: the update time as the files give it, in milliseconds, the
    cut kept only if P29's review finds a Java 8 update that 5.1.51 supports and that reads file times at a second's
    resolution; to apply (the table above).* *Applied (2026-11-07, P29's third commit, `c5decbcd2f`): the times in
    milliseconds, `removeRecordTime` removed; the cut is gone, and the remove records the mode writes carry the files'
    times as they are, which the new `DseTransactionLogsTest.theRemoveRecordsTheModeWritesCarryTheCapturedTimes` checks,
    while `theRecordsOfTheLogsDse51WroteAreTheOnesBuiltHere` now checks the captured logs only. The review found such
    Java 8 builds, every one without the fix of JDK-8177809 on Linux; the commit keeps milliseconds and the point goes
    to the owner as item 55.*
20. The `server_id` in P27's fixtures (new with P27's capture). DSE derives the `server_id` of a node from a network
    interface of its host (a MAC address); P27's fixtures carry the one of the host that ran the nodes: in the gossip
    fixtures, in the `system.local` and `system.peers` sstables and their `cqlsh` selects, in the gossip ACK of
    `messages/` (in hex) and in the commit log segments of the killed node (the persister's writes), as the DSE 6.9.26
    fixtures already do. **Recommendation:** keep it, as for DSE 6.9.26: the fixtures are what DSE wrote, and editing
    the bytes of their sstables would make them no longer so. *Decided (the owner, 2026-11-06): as recommended, "option
    a, keep the values as collected from local machine".*
21. DSE 5.1's columns as dropped system columns in every mode (new with P30). The entry planned a rule in
    `SerializationHeader.toHeader`; alone it would let the cells of the five columns through, since
    `DeserializationHelper` skips the cells of a dropped column by the table's dropped columns, not by the header. P30
    records `workload`, `workloads`, `graph`, `dse_version` and `server_id` as dropped system columns of `system.local`
    and `system.peers`, as `system.local` already records `thrift_version`, in every mode, `NONE` included, so the
    sstables DSE 5.1 wrote are read in every mode, as the rows outlive the flag. Visible in every mode: the definitions
    of both tables change (`TableMetadata` equality, `DESCRIBE … WITH INTERNALS` showing the five); the definitions of
    the local system keyspaces that every start saves hold ten more rows of `system_schema.dropped_columns`, which are
    outside the schema digest; `system.peers` takes the dropped-column path of its row filters; a compaction of such
    sstables names the five as dropped in its header. The alternative is a rule on the five names in both
    `SerializationHeader.toHeader` and `DeserializationHelper`, in every mode, which leaves `TableMetadata` and
    `system_schema` as they are, at the cost of two special cases on the read path in place of the dropped-column
    mechanism the tables already use. **Recommendation:** keep the dropped system columns, as P30 has them: they are the
    mechanism and the visibility `thrift_version` already has, and no software but DSE writes the five names. *Decided
    (3ek, the owner, 2026-11-07): as recommended: kept, as P30 has it.*
22. The record of the values of DSE 5.1's columns (new with P30). The entry planned a read once at the first start in
    `DSE_5_1` mode. P30 reads `workloads`, `workload`, `graph` and `dse_version` at the first start, before the first
    write to `system.local`, and keeps them in `<metadata_directory>/dse51-system-columns`, which the later starts load:
    reading again at every start would return values a partial compaction of this software has made stale, and reading
    once without a record would lose them after a failed first start. The record belongs to one upgrade: the startup
    checks delete it before they write the 5.1 marker, the start is refused if it cannot be deleted, and it is deleted
    by hand with the marker at the flag drop, the node stopped and set to `NONE`, as the DSE 6 files are deleted then,
    never followed by a restart in `DSE_5_1` (P35, P37 and the runbook name it, its `.tmp` file and its `.unreadable-*`
    copies); a node rolled back to DSE 5.1 must not keep both the 5.1 marker and the record, or a later upgrade keeps
    and loads the earlier record: the rollback removes the marker, or keeps the marker and removes the record, which P37
    settles. Values only the commit log holds are not captured. **Recommendation:** keep it, as P30 has it. *Decided
    (3ek, the owner, 2026-11-07): as recommended: kept, as P30 has it; P37 settles which of the 5.1 marker and the
    record the rollback removes.* *Applied (2026-11-08, P37 opened): the rollback keeps the 5.1 marker, as for DSE 6,
    and removes the record and its `.tmp` file; P37's check lists the record for removal, and P35's node inspection,
    changed by P37, blocks a node that kept both (item 69).*
23. A hints file without its statistics companion (new with the restack of P28 to P30 on P27). A DSE 5.1 hints file left
    open when the node was killed has no `-Statistics.hints` companion, as P27's captured file, copied while open. At
    each load of such a file `HintsDescriptor.loadStatsComponent` logs "Cannot read stats component `<path>` for hints
    descriptor, initialising with empty statistics." at ERROR, with a stack trace: `Files.newInputStream` throws
    `NoSuchFileException`, while the WARN meant for an absent companion catches `FileNotFoundException`. The statistics
    serve only metrics, so nothing else changes; the code path is this software's for any hints file, in every mode, and
    P29's tests pin its ERROR on the captured file. An operator sees the ERROR during the upgrade, once per load of each
    such file. Options: (a) a runbook note only; (b) the fix, `NoSuchFileException` caught as an absent companion and
    logged at the intended WARN, in `DSE_5_1` mode only; (c) the same fix in every mode, a change of a log level outside
    `DSE_5_1`, an exception to 9.1's 1.2 that the owner grants or refuses. (b) covers every DSE 5.1 file: after the flag
    drop P38's start check refuses a version-1 hints file, so none is loaded outside the mode; what (c) adds is narrow:
    a hints file of this software whose first write session had not closed when the node was killed (`HintsWriter`
    writes the companion at each session close and at file close, so a killed node's file usually has one, perhaps a
    session stale). The reasons for (c) are that the WARN, meant for an absent companion, is unreachable today in every
    mode, since `Files.newInputStream` never throws `FileNotFoundException`, so the ERROR is a defect of the base code;
    the fix is one catch clause, with no gate to keep; and the case it adds outside the mode is rare.
    **Recommendation:** (c), in P29, the patch that owns the loading of DSE 5.1's hints files, with a test in every
    mode, the exception to 1.2 recorded in P29's PR body when the fix is made, and a runbook note that the line is
    harmless (9.5); (b) if the owner keeps 1.2 strict. *Decided (3ek, the owner, 2026-11-07): "Item 23: ok": (c), as
    recommended: the fix in P29, in every mode, with its test in every mode; the exception to 9.1's 1.2 granted,
    recorded in P29's PR body; the runbook note that the line is harmless (9.5); to apply (the table above).*
    *Applied (2026-11-07, P29's third commit, `c5decbcd2f`), as written.*
24. The compressor check at DDL as a wrapper (new with P31, its deviation 1). The entry planned the check in the four
    statements, `CreateTableStatement`, `AlterTableStatement`, `CreateViewStatement` and `AlterViewStatement`. P31
    checks in `AlterSchemaStatement`: a wrapper transformation compares the compression of every table and view before
    and after the statement, so the four statements share it, and so will a statement this software adds later; the
    schema announcement events take the wrapped statement (`AlterSchemaStatement.statementOf`), so their listeners see
    the statement as before. **Recommendation:** keep it, as P31 has it. *Decided (3ek, the owner, 2026-11-07): as
    recommended: kept, as P31 has it.*
25. The JMX compression override checked (new with P31, its deviation 2). The entry listed the statements and the schema
    changes only. P31 also refuses, in `DSE_5_1`, compression parameters set by JMX
    (`ColumnFamilyStoreMBean.setCompressionParameters`) that DSE 5.1 does not read or that encrypt: a local override the
    start check of P28 does not see, after which the node writes sstables a DSE 5.1 node cannot open.
    **Recommendation:** keep it, as P31 has it. *Decided (3ek, the owner, 2026-11-07): as recommended: kept, as P31 has
    it.*
26. Sites pinned to `DSE_6`, skipped or opened beyond 9.2.1's table (new with P31, its deviation 3). Pinned to `DSE_6`
    with `isDse6()`: `GossipDigestAck.received` and `GossipDigestAck2.received` (the gossip a DSE 5.1 node sends read in
    Apache's layout, with the gossip and TLS row), `DsePeers.presume` and `refutePresumption` and
    `MessagingService.seedDseDialectPeers` (DSE 6's presumption and seeding, whose saved releases a DSE 5.1 cluster does
    not have; P32 reworks the handshake). Skipped in `DSE_5_1`: the access-control recheck of
    `DseUpgradeGuards.schedulePeriodicTasks`, since `Dse6AccessControlCheck` does nothing there until P33 (`!isDse51()`,
    since `isDse6()` would break the unchanged DSE 6 test, which runs with `NONE`). Opened to `DSE_5_1`:
    `CassandraAuthorizer.maintainsResourceIndex`, without which GRANT would write to a reverse index a fresh DSE 5.1.51
    install does not have. The table needs them, and 9.2.1 lets a review add a site the table misses; the table has them
    now. **Recommendation:** keep them, as P31 has them. *Decided (3ek, the owner, 2026-11-07): as recommended: kept, as
    P31 has them, with P32's and P33's updates below.* *Update (2026-11-07, P32 opened): P32 opens
    `MessagingService.seedDseDialectPeers`, with the seeding of DSE 5.1 peers, and keeps `GossipDigestAck.received`,
    `GossipDigestAck2.received`, `DsePeers.presume` and `refutePresumption` on `DSE_6` for good (item 31); the rest of
    this item is unchanged.* *Update (2026-11-07, P33 opened): P33 removes the skip: the access-control recheck is
    scheduled in `DSE_5_1` (item 40); the rest of this item is unchanged.*
27. "Held back" for pulls only (new with P31, its deviation 4). The entry said that a schema change carrying a
    compressor DSE 5.1 does not read holds back every later change from its sender to the keyspace. As written, a later
    push from that node that does not carry the offending table is applied; only the pull of the sender's whole schema,
    which carries it, is dropped, again at each pull while the versions disagree; the WARN says so, and
    `Dse51CompressorsTest` checks both. **Recommendation:** keep it, as P31 has it: the check refuses what would give a
    table the compressor, and such a push gives none. *Decided (3ek, the owner, 2026-11-07): as recommended: kept, as
    P31 has it.*
28. Texts naming the release of the mode only (new with P31, its deviation 10). The entry, reading 9.1's 1.8, had the
    pre-4.0 refusals (`UnfilteredSerializer.checkPre40DeletionTime`) and the schema-exchange texts name both sources.
    P31 has them take `DseCompat.source()`: "DSE 5.1" in `DSE_5_1`, "DSE 6" otherwise, `NONE` included, so the `DSE_6`
    and `NONE` texts stay byte for byte (9.1's 1.2) and the `DSE_5_1` ones name the one release the node can meet; P38's
    refusal takes the same rule and follows the owner's answer. **Recommendation:** keep it, as P31 has it. *Decided
    (3ek, the owner, 2026-11-07): as recommended: kept, as P31 has it; P38's refusal takes the same rule.*
29. A DSE 6 test changes its `NONE` expectation (new with P31). `DsePaxosRowsTest.decodingVersions`, a DSE 6 test that
    runs with `NONE`, expected every messaging version of this software to be decoded as itself, 10 and 11 included (a
    row at those versions then failed the check of the pre-4.0 layout); with P31's mapping outside `DSE_6`, as the entry
    plans it, 10 and 11 are decoded at `VERSION_40`, and the test expects it (`DseCompatTest` checks every mode), beyond
    the added DSE 5.1.51 cases of the class. 9.1's 1.2 makes any change to a `DSE_6` test beyond an added `DSE_5_1` case
    a review blocker; this one is the exception the plan's mapping implies: the alternative, the mapping in `DSE_5_1`
    only, would leave DSE 5.1's stored batches and Paxos rows unreadable after the flag drop. **Recommendation:** grant
    the exception, as P31 has it. *Decided (3ek, the owner, 2026-11-07): as recommended: the exception granted, as P31
    has it.*
30. With `NONE`, the guards name DSE 6 while DSE 5.1 nodes are in gossip (new with P31). The texts that take
    `DseCompat.source()` give "DSE 6" with `NONE`, so a `NONE` node that sees DSE 5.1 nodes in gossip (the flag dropped
    too early) refuses, for example, with "finish upgrading (or remove) the DSE 6 nodes first". That is the rule that
    `NONE` does not change; naming DSE 5.1 there would mean reading the DSE 5.1 marker or record in `NONE` for a text
    (9.1's 1.2). **Recommendation:** keep the DSE 6 texts with `NONE`, as P31 has them. *Decided (3ek, the owner,
    2026-11-07): as recommended: kept, as P31 has them.*
31. `NET_VERSION` and the sites kept on `DSE_6` (new with P32, its deviations 1 and 2). 9.2.1's row "gossip and TLS"
    listed `VersionedValue.networkVersion` under P32; P32 leaves it as it is, a javadoc only: in `DSE_5_1` the node
    gossips this software's messaging version, as without a mode, since DSE 5.1 parses any number there, speaks 11 to a
    peer gossiping more, and exchanges no schema with a peer stored at anything but 10 or 11 (DSE 6, which cannot parse
    it, is why `DSE_6` publishes another value); by the plan's reading, a gossiped 11 would keep 5.1 pushing and pulling
    schema with the node (P31's entry, Q66.5). P32 also keeps on `DSE_6` sites P31 pinned there (item 26):
    `GossipDigestAck.received` and `GossipDigestAck2.received`, which translate DSE 6's ordinals, where DSE 5.1 shares
    this software's ordinals 0 to 14, so there is nothing to translate; and `DsePeers.presume` and `refutePresumption`,
    which withhold the endpoint states from a peer presumed to be a DSE 6 node, where DSE 5.1 reads this software's
    states, so nothing is withheld; it opens `MessagingService.seedDseDialectPeers`. 9.2.1's table has them now.
    **Recommendation:** keep them, as P32 has them. *Decided (3ek, the owner, 2026-11-07): as recommended: kept, as P32
    has them.*
32. The handshake refusals made outbound too (new with P32, its deviations 3 and 4, and one inbound refusal the PR body
    does not list). The entry asked for the inbound refusal of a DSE 5.1 node at 10, its text naming
    `-Dcassandra.force_3_0_protocol_version` (item 5). P32 refuses it outbound too: a pre-4.0 request below 11 is made
    at 11 (`OutboundConnectionInitiator.dse51RequestedVersion`), so such a node answers 10 and the connection is
    incompatible, its failure naming the property; without it a node known at 10, which gossips 10, would be connected
    to at 10. And beside the DSE-flagged first message that P31's deviation 6 left to P32, closed inbound with a WARN,
    P32 closes in the same way, new with it, a pre-4.0 first message requesting 12, which only DSE 6 sends, and takes an
    answer with a DSE 6 messaging version, to the pre-4.0 first message or to the 4.0-style probe, as incompatible: no
    DSE 6 node can be in a cluster under the DSE 5.1 upgrade (3ec). **Recommendation:** keep the three, as P32 has them.
    *Decided (3ek, the owner, 2026-11-07): as recommended: the three kept, as P32 has them.*
33. The ordinal filter (new with P32, its deviation 5). The entry asked only for a test pinning that this software
    publishes no ordinal above 24, the last DSE 5.1 knows (Q64.50 item 1). P32 also leaves out, in `DSE_5_1`, any state
    above 24 sent to a peer at a pre-4.0 version, with a WARN at most once a minute
    (`EndpointStateSerializer.filterOutgoingStates`, in `gms/EndpointState.java`), since DSE 5.1 would fail on the whole
    gossip message and close the connection. None is published today (the states end at `INDEX_STATUS`, 20, which a test
    pins), so the filter guards against a state a later change adds; `DseGossipTest` tests it too, a state at ordinal 27
    left out with one WARN and still sent at 4.0 and later and in `DSE_6`. **Recommendation:** keep it, as P32 has it.
    *Decided (3ek, the owner, 2026-11-07): as recommended: kept, as P32 has it.*
34. The seeding reads the release first (new with P32, its deviation 6). A saved peer is assumed at 11 when its stored
    release is `3.11.3.<build>`; the `dse_version` DSE 5.1 stored for it (`Dse51SystemTables.stored()`, P30) counts only
    for a peer stored without a release. That value was read once, at the first start in the mode, and stays `5.1.51`
    for a peer that runs this software since, which gossips `5.1.51` to DSE 5.1 nodes: read first, it would seed every
    upgraded peer at 11, while the stored release is kept up to date by gossip. **Recommendation:** keep it, as P32 has
    it. *Decided (3ek, the owner, 2026-11-07): as recommended: kept, as P32 has it.*
35. Names (new with P32, its deviations 7 and 9). Existing names stay (9.1's naming rule):
    `StartupChecks.checkDse6GossipedDseVersion` checks `DSE_5_1` too, as `checkDse6Artefacts` and
    `checkDse6Ec2NamingScheme` do since P29, and the `DSE_6` test
    `DseDialectVersionsTest.theSavedDsePeersAreSeededOnlyInDse6Mode` keeps its name, with a javadoc pointing to the
    `DSE_5_1` test. A new name says `Dse51` for DSE 5.1 only: the DSE 5.1 form of the DSE state is in the new
    `gms/Dse51GossipStates` (`publishedState`, with `VersionedValue.dse51State`), not in
    `DseGossipStates.publishedDseState` as the entry had it, which keeps DSE 6's form as it is. **Recommendation:** keep
    both, as P32 has them. *Decided (3ek, the owner, 2026-11-07): as recommended: both kept, as P32 has them.*
36. The in-JVM test with the native transport (new with P32, its deviation 8). The entry had `STATUS`, `RPC_READY` and
    `RPC_ADDRESS` checked in the unit gossip tests. P32 checks them in the in-JVM `Dse51ModeSmokeTest`, whose nodes run
    with the native transport (`NATIVE_PROTOCOL`), `rpc_address: 0.0.0.0` and a `broadcast_rpc_address` distinct from
    the internode address (advertised only), so that `RPC_READY` is published and `RPC_ADDRESS` is shown to carry the
    broadcast native address, not the any-address nor the internode one, at DSE 5.1's ordinals 0, 8 and 14.
    **Recommendation:** keep it, as P32 has it. *Decided (3ek, the owner, 2026-11-07): as recommended: kept, as P32 has
    it.*
37. Streaming's TLS fallback (new with P32, its deviation 10). The refusal of the plain-text fallback
    (`DseTlsPorts.sslFallback`) applies in `DSE_5_1` to streaming connections too (`NettyStreamingConnectionFactory`),
    as in `DSE_6` (P18; 7.1.41): an encrypted streaming connection to a peer not known at 4.0 or later is never retried
    in plain text. Streaming with a DSE 5.1 node is refused anyway (P31's guards), so the rule keeps streaming and
    messaging alike, as in `DSE_6`. **Recommendation:** keep it, as P32 has it. *Decided (3ek, the owner, 2026-11-07):
    as recommended: kept, as P32 has it.*
38. The checks before the schema load, on raw rows (new with P33, its deviations 1 and 2). The entry put the refusal of
    the row a failed `UNRESTRICT ROWS` on a view leaves in `Dse6AccessControlCheck`, without saying where in the start,
    and had the non-core check read the loaded schema, as DSE 6's does. Both would come too late: the schema load fails
    first, on the leftover row's shared id (`IllegalArgumentException: Multiple entries with same key`), on a compaction
    class of DSE and on a Graph keyspace of `LocalStrategy`, with errors that name no DSE feature and no remedy. P33
    reads the raw rows of `system_schema` before the schema load and before the first write to `system.local`
    (`Dse6AccessControlCheck.verifyDse51SchemaRowsAtStartup`, `Dse6NonCoreTraces.verifyDse51AtStartup`), from
    `CassandraDaemon` and the in-JVM `Instance`, and `SchemaKeyspace` refuses the leftover row too for every other read
    of the schema. **Recommendation:** keep it, as P33 has it. *Decided (3ek, the owner, 2026-11-07): as recommended:
    kept, as P33 has it.*
39. The workloads after the join, and the rollback's files (new with P33, its deviations 3 and 9). The entry had the
    workloads read at the start, from P30's record or from gossip. A peer's gossiped workloads are known only once
    gossip has settled, after the node has joined: P33 checks them then, a new refusal point beside the access check's
    second pass, and again from the status task every ten minutes, with an ERROR and compatstatus and no refusal, since
    a peer can be restarted with a DSE workload after this node started. And the refusal of the workloads DSE 5.1 stored
    tells the rollback to delete the 5.1 marker and P30's record: without that the next start of the node, the marker
    still there, loads the same workloads from the record again (a runbook note, 9.5). That text takes, ahead of P37,
    one of the two ways P37's entry leaves open (the rollback removes the 5.1 marker, or keeps it and removes the
    record, against P37's rule of keeping the marker through a rollback), with the record removed too.
    **Recommendation:** keep both, as P33 has them; if P37 settles on keeping the marker, P37 rewords this text to
    remove the record only (carried forward to P37). *Decided (3ek, the owner, 2026-11-07): as recommended: both kept,
    as P33 has them; if P37 settles on keeping the marker, P37 rewords the text to remove the record only.* *Applied
    (2026-11-08, P37 opened): P37 keeps the marker, so the sentence of P33's refusal now tells the rollback to delete
    P30's record only, "with <marker> kept as the rollback keeps it" (`Dse6NonCoreTraces`, in `DSE_5_1` only; item 69).*
40. Sites kept on `DSE_6`, and the recheck scheduled (new with P33, its deviations 4 to 6). `DseViewWireFormat` stays
    `DSE_6` only, with a javadoc saying why, where the entry opened it as a no-op: the behaviour is the same, DSE 5.1's
    views having no hidden column (Q64.24 item 2), and no gate is opened for nothing.
    `CassandraAuthorizer.writesDseModify` stays `DSE_6` only: DSE 5.1 writes `MODIFY` as one name, not as DSE 6's
    `UPDATE` and `TRUNCATE` (Q64.19), while the new `writesDsePermissionsOnly` opens the permission subset to both
    modes. The access-control recheck of `DseUpgradeGuards.schedulePeriodicTasks` is scheduled in `DSE_5_1`, P31's
    `!isDse51()` skip removed (item 26), its INFO naming the source. 9.2.1's rows "auth, indexes, views, non-core" and
    "views and access controls" have them now. **Recommendation:** keep them, as P33 has them. *Decided (3ek, the owner,
    2026-11-07): as recommended: kept, as P33 has them.*
41. Proxy grants (new with P33, its deviation 7). The entry named "the RLAC and proxy checks for 5.1". P33 reads the
    `PROXY.LOGIN` and `PROXY.EXECUTE` grants DSE 5.1 writes (Q64.21 row 4) as no grant, with the existing WARN (P06,
    every mode), and adds no proxy check at start, as in `DSE_6`: a dropped proxy grant takes away a role's right to log
    in or to run queries as another role and grants nothing, so it fails closed. The runbook's DSE 6 rule (applications
    log in as the role they need) carries over to DSE 5.1; DSE 6's preflight warning of proxy grants (`PROXY_GRANT`,
    P23's schema inspection) has no DSE 5.1 counterpart in P35 or P36 as planned, so P36 gains it, a warning as for DSE
    6. **Recommendation:** keep P33 as it is, and add the warning to P36. *Decided (3ek, the owner, 2026-11-07): as
    recommended: P33 kept as it is; P36 gains the warning of proxy grants, as for DSE 6.*
42. A test, two names and two refusals beyond the entry (new with P33, its deviations 8 and 11, and two points the PR
    body does not list among them). "A 5.1 view of version 0 accepted", which the entry put in the in-JVM
    `Dse6ViewStartupTest`, is checked at unit level (`Dse6AccessControlCheckTest`), on the view of P27's schema fixture,
    stored by DSE 5.1.51 with no `version` column; the in-JVM test starts a `DSE_5_1` node on a view of this software,
    without DSE 6's `hidden_columns`. `NoopIndex`'s private field and constant are renamed `dseCompatibility` and
    `DSE_UNSUPPORTED_MESSAGE`, since they cover both modes (9.1's naming rule); the texts of `DSE_6` are unchanged.
    Beyond the entry and the PR body's deviations: the serializer refuses to send a user expression to a DSE 5.1 node
    (an `IllegalStateException` behind `DseReadGuard`), in production code, where the entry asked for a test that this
    node sends none; and the SAI refusal covers a `CREATE INDEX` without `USING` under `default_secondary_index: sai`,
    which the entry's "no SAI index created" implies but does not name. **Recommendation:** keep the four, as P33 has
    them. *Decided (3ek, the owner, 2026-11-07): as recommended: the four kept, as P33 has them.*
43. A `DSE_5_1` node started while replicas of `system_auth` are down (new with P33, its deviation 10; the PR body says
    "whose DSE 5.1 peers are down", but any replica counts, nodes of this software included). From P33 on, the access
    check's second pass runs in `DSE_5_1` as in `DSE_6`: once the node has joined, it reads the whole of
    `system_auth.role_permissions` at `auth_read_consistency_level` (`LOCAL_QUORUM` by default), retries every 5 s for
    up to `dse_restrictions_check_wait_seconds` (120 s), since right after the join the connections to the other
    replicas may not be up yet, and then refuses the start, unless `dse_restrictions_local_check_only` (this node's
    replica alone, with no retry) or `ignore_dse_restrictions` is set; before P33 a `DSE_5_1` node did not run the pass.
    The availability risk, during a rolling upgrade: a node of this software restarted while replicas of `system_auth`
    are down, DSE 5.1 nodes or nodes of this software, cannot start alone. With DSE 5.1's default, `SimpleStrategy` at
    one replica (Q64.14), every node holds a part of the table, so any other node down keeps the restarted node from
    starting, and with two nodes down neither starts alone (L07 saw both in `DSE_6`, on three nodes upgraded from DSE
    6.9.26); with the three replicas per data center of the runbook's section 1 item 7, a data center of three nodes
    tolerates one node down and one of two nodes none; a single-node data center reads its own replica when
    `system_auth` has one in each data center, and with `SimpleStrategy` and several data centers the read can fail at
    every start. Small clusters are supported (cells 7 and 8 of 9.5), and they are where one node down is already a
    majority of the replicas; a node that must come back during an incident, a rollback or a restart in parallel waits
    120 s and stops. By the plan's reading DSE 5.1 has no start check that reads `system_auth` across the cluster.
    `DSE_6` does what P33 does (P16; the runbook's "Starting an upgraded node while other replicas are down"), and there
    the pass guards what only it can see: DSE 6's `RESTRICT` rows are rows of the role's partition of
    `role_permissions`, which a node that does not replicate that partition never holds, and a dropped `RESTRICT` opens
    access (the `AUTHORIZE FOR` delegations it finds there are logged, not refused). DSE 5.1 has neither (Q64.21, MEDIUM
    for `RESTRICT`, a negative search): every row of its `role_permissions` is a grant, and a `rows/` grant matters only
    on a table or view that holds the key `DSE_RLACA` (Q66.8 item 6: a user with `SELECT` or `MODIFY` on the table, its
    keyspace or the root skips the row check, any other user sees only the rows its `rows/` grants name). The keys are
    in the schema, which the first pass reads on every node: a table's key reaches every node, and a view's stays on the
    node that ran `RESTRICT ROWS`, whose first pass finds it. So in `DSE_5_1` the cluster-wide read adds to the first
    pass only the `rows/` grants held on other replicas: of a table the first pass already refuses; of a table no longer
    restricted, since `UNRESTRICT ROWS` does not revoke them (Q66.8, the statement's item 3), which grant nothing and
    which both passes refuse; of a view restricted on another node only, which DSE 5.1 does not restrict on this node
    either; or of a table restricted on a 5.1 node after this node was upgraded, against the runbook (no schema reaches
    this node from a 5.1 node, P31), whose reads this node refuses as a replica (the RLAC expression) and, as a
    coordinator, denies to a user holding only `rows/` grants, read as no grant. The periodic recheck, cluster-wide,
    still reports those grants (an ERROR every ten minutes). **Recommendation:** change P33: in `DSE_5_1` only, when the
    cluster-wide read still fails at the end of the wait, check this node's replica and start, with a WARN of its own,
    instead of refusing, and only while this node's `role_permissions` has neither `restricted` nor `grantables`, DSE
    5.1's table, so that a DSE 6-shaped table, which Q64.21's negative search cannot rule out, keeps the refusal; the
    retry stays, so that with every node up the cluster-wide read is made once the connections are up; the cluster-wide
    read when it succeeds and the periodic recheck stay; `DSE_6` is unchanged, where the pass's reason stands. The cost:
    a leftover `rows/` grant of an unrestricted table, which grants nothing, held on another replica, refuses a node
    whose cluster-wide read succeeds and not one whose read fails; the periodic recheck reports it; one held on this
    node's replica is refused either way. The change touches: 1.6's rows of `dse_restrictions_check_wait_seconds` (in
    `DSE_5_1`, the wait before the fallback) and `dse_restrictions_local_check_only` (in `DSE_5_1`, the fallback with no
    wait); `ignore_dse_restrictions`, unchanged (no retry, what the replica and the schema hold listed and dropped
    knowingly); compatstatus, whose source is the local fallback's, `this node's replica only: the cluster-wide read
    failed (…)`; and a new WARN, since the existing one names `dse_restrictions_local_check_only=true`, which is not
    set: "The startup check of the DSE access controls could not read system_auth.role_permissions at <level> (<reason>)
    after <n> attempts in <s> s; with internode_compatibility_mode DSE_5_1 only this node's replica was checked, since
    DSE 5.1 has no RESTRICT and no delegation and the restrictions DSE 5.1 applies on this node are in the schema this
    node checked; the periodic check reads the whole table again every 10 minutes". `Dse51ModeSmokeTest` then starts
    without the property, after the wait, and the runbook says that in DSE 5.1's upgrade such a node starts after the
    wait (9.5). The alternative is P33 as written, the parity with `DSE_6`, at the availability cost above, with the
    runbook's DSE 6 section on starting a node while other replicas are down carried over to DSE 5.1. *Decided (3ek, the
    owner, 2026-11-07): "Item 43: fall back": the change, as recommended: in `DSE_5_1` only, the retry kept, then this
    node's replica checked and the start, with the new WARN above, while the replica's `role_permissions` has neither
    `restricted` nor `grantables`; `DSE_6` unchanged; the runbook says that such a node starts after the wait (9.5); to
    apply (the table above).* *Applied (2026-11-07, P33's second commit, `31e51deb81`), with one difference: the
    fallback covers a read failing on the request only (unavailable replicas, a timeout, a read failure, the kind the
    wait retries); a read aborted by the guardrails or failing otherwise still refuses the start, as in `DSE_6`, and
    `dse_restrictions_local_check_only` still covers it (1.6, 9.5).*
44. Tables and views compacted by `DateTieredCompactionStrategy` (new with P33, outside its deviations). DSE 5.1.51 has
    the class, Apache Cassandra 3.11's, beside `TimeWindowCompactionStrategy` (Q64.56 item 3.2); this software does not
    (its `NEWS.txt`: removed, the tables to be changed to `TimeWindowCompactionStrategy` before the upgrade). A
    `DSE_5_1` node whose schema holds such a table or materialized view fails the schema load with "Unable to find
    compaction strategy class", which names neither the table nor a remedy; no check of the series refuses it first. The
    same holds for a materialized view compacted by `TieredCompactionStrategy` or `MemoryOnlyStrategy`: P33's check of
    the raw rows reads the compaction class of `system_schema.tables` only, not of `system_schema.views`. The remedy is
    on DSE 5.1, before the first node: `ALTER TABLE … WITH compaction = {'class': 'TimeWindowCompactionStrategy', …}`
    (`ALTER MATERIALIZED VIEW` for a view); during the upgrade a DDL on a 5.1 node does not reach the HCD nodes (item
    15), and the schema freeze holds on them. Two places can refuse it with that remedy: P33's check of the raw rows of
    `system_schema` (`Dse6NonCoreTraces`), or the preflight tool (P35 lists P33's markers, P36 reads the schema).
    **Recommendation:** P33, with a runbook rule (switch to TWCS on 5.1 before the first node, 9.5): the start is where
    the failure happens, on every node whose schema holds the table, and P33 already reads the compaction class of every
    table before the schema load, so the refusal costs the class name, the read of `system_schema.views`' compaction for
    the three classes, a remedy, a few lines and a test; the preflight tool is run by the operator, and a table created
    or altered on 5.1 after its run would still stop every node with no remedy. The class is Apache Cassandra's, not a
    DSE feature, so the refusal lists it in a group of its own ("a compaction strategy this software no longer has"),
    not among DSE's tiered storage and in-memory tables, though compatstatus reports it on its line of non-core traces.
    The preflight then reports it too, at no cost of its own, through P33's markers, so the operator learns of it before
    the first node. Two points stay outside this item: whether DSE 6.8 or 6.9 keeps the class, which the plan has not
    asked (a source question for the next questionnaire; if they do, P17's check has the same gap, outside this series,
    3ee, and the owner decides a follow-up there); and a sweep of what this tree's `NEWS.txt` removes after Apache
    Cassandra 3.11 that a DSE 5.1.51 schema can still name (strategies, types, table options), which the same
    questionnaire can carry. *Decided (3ek, the owner, 2026-11-07): as recommended: P33 refuses the class with the
    remedy and reads the compaction of views, with the runbook rule (9.5); the preflight reports it through P33's
    markers (P35), and P36 does not check it itself; the two points outside the item go to the next questionnaire,
    pending (9.5); to apply (the table above).* *Applied (2026-11-07, P33's second commit, `31e51deb81`), as written.*
45. The sstable rewrites in `DSE_5_1` (new with P34, its deviation 1). P15's guards refuse `upgradesstables` and
    `recompress_sstables` while a DSE upgrade is in progress, and the advice the entry planned for the compressor
    refusals (`nodetool upgradesstables -a` inside the mode) needs them. P34 lets both run in `DSE_5_1`
    (`StorageService.refuseSSTableRewriteWhileUpgrading`), where every rewrite writes `me`, the version DSE 5.1 reads;
    they stay refused in `DSE_6` and, outside the modes, while DSE peers remain. The other rewrites (scrub,
    garbagecollect, relocatesstables, cleanup) were allowed already; an earlier state of P34 advised `garbagecollect`,
    which purges tombstones in unrepaired sstables, the blocker of its eighth review round. **Recommendation:** keep it,
    as P34 has it: like the sites of items 26, 31 and 40, it opens a site of the guards to `DSE_5_1`, here for a reason
    only the mode has; the guards' javadoc and `Dse6GuardsTest`'s `DSE_5_1` case say so.
46. The table of a legacy secondary index (new with P34, its deviation 2). The table of a legacy index
    (`CassandraIndex`) takes its base table's compression from the schema only at the next start, so after the `ALTER`
    of the compressor remedy it keeps the old compressor, and `upgradesstables -a` would rewrite its sstables with it.
    In the mode P34 sets the base table's new compression on the index table at once, a node-local override of the
    compression alone, as the compression set by JMX is, which the writers read; set before the reload of the index
    table, so that the reload and the writers after it see it. Not in the entry. **Recommendation:** keep it, as P34 has
    it: the remedy then takes one `upgradesstables -a` for the table and its indexes, where the alternative is one more
    restart in the mode between the `ALTER` and the rewrite, a step of the runbook easy to miss.
47. The rebuilt bloom filter of a legacy sstable in every mode, and one text (new with P34, its deviation 4; an
    exception to 9.1's 1.2). The bloom filter of a big `m*` or trie `a*` (DSE 6.0, 6.7) sstable rebuilt when it is
    opened (its `Filter.db` missing, or its fp chance changed) is saved in the old layout its version reads, in every
    mode, `NONE` and `DSE_6` included. Before P34 it hit the serializer's assertion with `-ea`, and without `-ea` it was
    written in the new layout into an old-format file and misread at the next open: a latent bug, reachable with any big
    `m*` or trie `a*` sstable this software reads before the series, that the flag drop makes reachable on every node
    that ran the mode, since such a node keeps its `me` sstables. And the refusal of a sharded memtable under a storage
    mode before 5.0 names `DSE_5_1` beside `HCD_1` and `CASSANDRA_4`, a list of values, as P28's exception for the
    unknown value of the mode. **Recommendation:** grant the exception and keep both, as P34 has them: gated on the
    mode, the fix would leave every node past the flag drop writing a filter it misreads.
48. `Statistics.db` and the compression ratio (new with P34, its deviation 3). The study found `Statistics.db` ready as
    it is (9.2.4); P34's byte comparison with P27's sstables found two differences: the tombstone histogram, which 3.x
    writes with the maximum bin size 100 (a serializer of its own in `TombstoneHistogram`, for the 3.x versions in the
    mode), and the compression ratio, which 3.x computes without the 4-byte chunk checksums
    (`CompressedSequentialWriter`, for the 3.x versions). With them `Data.db`, `CompressionInfo.db`, `Digest.crc32` and
    `Statistics.db` are byte for byte DSE 5.1.51's where the native LZ4 library loads. **Recommendation:** keep both, as
    P34 has them: each applies to the 3.x versions only, and each is checked byte for byte.
49. The start check of the sstables on disk (new with P34, its deviation 5, and an open point of its PR body). The entry
    checked the compression of the tables' schema at start; P34 also checks the sstables on disk
    (`Dse51Compressors.verifySSTablesAtStartup`), after `scrubDataDirectories` has removed the leftovers of unfinished
    transactions: an sstable compressed with a compressor DSE 5.1 does not read, or encrypted, refuses the start
    whatever its table's schema now says. Without it, a table altered to LZ4 after a compaction wrote Zstd would start
    in the mode with an sstable DSE 5.1 cannot open. Only the tables and indexes of the schema are walked, symbolic
    links followed; the files are named by table, three per table at most; the property `ignore_dse51_compression` turns
    the refusal into a WARN for the start of the remedy. A compression info file or a directory that cannot be read is
    logged at WARN, ten paths at most, and does not refuse the start. **Recommendation:** keep the check and the WARN,
    as P34 has them: a file that cannot be read cannot be classified, and a refusal would stop the node on an I/O error
    with no remedy in the mode, where the WARN names the paths to check before a rollback.
50. The refusal of a table's `min_compress_ratio` (new with P34, its deviation 6). The entry put it in
    `DatabaseDescriptor`, tested in `Dse51ModeConfigTest`; a table's ratio is a schema setting, known once the schema is
    loaded, so P34 refuses it with the compressors in `Dse51Compressors`, at start, at DDL, in a received schema change
    and by JMX, tested in `Dse51CompressorsTest`. A table named for its ratio alone needs no rewrite, since the `me`
    writer compresses every chunk whatever the ratio. **Recommendation:** keep it, as P34 has it.
51. The column-type refusals (new with P34, its deviation 9, and an open point of its PR body). The entry named the
    refusal of the vector type. P34 refuses every type DSE 5.1.51 cannot read (a vector, a non-frozen tuple, a class
    outside the types of Apache Cassandra 3.11 and DSE's geo and date-range types) at DDL, in a table, a view or a user
    type, in a received schema change, at start and when the header is written (`Dse51ColumnTypes`). The start refusal
    offers only the flag drop (with `ignore_dse_peers`): such a column enters the schema only while a node runs outside
    the mode, no sstable of its table can be written for DSE 5.1, and the node's rollback to DSE 5.1 is no longer
    possible. **Recommendation:** keep them, as P34 has them: a column of a type DSE 5.1 cannot read would make every
    flush of its table fail in the mode, and refusing it at each point where it can enter keeps that from happening.
52. Points covered otherwise, and the refusal of an entire-sstable stream (new with P34, its deviations 7, 8 and 11, and
    a refusal neither in the entry nor among the PR body's deviations). (7) The entry's refusal of `nb` and `oa`
    sstables at `nodetool import` and refresh: the guards of the mode refuse every import and refresh, so P34 adds none.
    (8) Incremental repair: the guards refuse repair throughout the mode on its nodes; P34's new refusal is the
    participant's, in storage `DSE_5_1`, whoever coordinates (a node past the flag drop included), unit-tested
    (`RepairMessageVerbHandlerDse51Test`), its in-JVM two-node case left out. (11) The gate's "`ant realclean && ant
    jar` with each storage mode" run once: the build does not read the storage mode, a setting of `cassandra.yaml`. And
    streaming: an entire-sstable stream of a version other than the big 3.x ones is refused before anything is written,
    counted, its text advising `stream_entire_sstables: false` on the sender (`CassandraEntireSSTableStreamReader`,
    tested in `CassandraEntireSSTableStreamReaderDse51Test`), while a partial stream (`sstableloader` included) is
    written at `me` on arrival, which no test of P34 writes through. **Recommendation:** keep the four, as P34 has them,
    the stream refusal keeping an `nb` or `oa` sstable out of the data directories, as 9.2.4 plans for import; the
    two-node incremental repair case goes to the lab (9.5, cell 9), with the flag drop.
53. The size (new with P34, its deviation 10). As opened, 1 595 production and configuration lines and 3 145 test lines,
    against the study's ~500–800 and ~1 100–1 500 (the PR body: about 1 590 and 3 130); the growth is in items 45 to 52
    and in the texts, and their tests (P34's entry). The series' production lines, summed from 9.3's table, were about
    10 150 when P34 opened (about 8 550 without the writer); about 10 350 and 8 750 since the commits of 3ek (9.3).
    **Recommendation:** keep P34 as one patch, as 9.3 plans: its parts serve one purpose, every sstable the node writes
    in the mode readable by DSE 5.1, and a split would add a patch, renumber or rebase the planned P35 to P38 and redo a
    finished review, for no review gain.
54. A remedy of P29's start refusal of `nb` and `oa` that keeps the data (new with P34, a review finding it declined).
    At a start in the mode, P29 refuses the files a node in the mode never writes, `nb` and `oa` sstables among them,
    with two remedies: restore the node from its pre-upgrade snapshot, or delete the files, which loses this node's copy
    of their data. Since P34, the offline `sstableupgrade` run with the node's configuration writes `me`, so it can
    rewrite those sstables, the node stopped, with no data lost by the review's reading. The review proposed naming it
    in the refusal; P34 declined, as outside its scope as the entry defines it (the limit and the texts naming `oa`) and
    untested. Options: (a) a follow-up commit on P34, which owns the limit and so, by 1.8, the text: the refusal names
    `sstableupgrade` run with the node's configuration as the first remedy, for the big `nb` and `oa` sstables, with a
    test (an `nb` sstable rewritten at `me` by the tool in the mode, the start then accepted) and a runbook note;
    `Upgrader` copies an sstable's pending repair session into its writer, which P34's `SSTableWriter` refuses for `me`,
    so an `nb` or `oa` sstable still pending repair (a node run outside the mode by mistake and repaired incrementally)
    is not rewritten: the text names that case with its remedy, run with the node stopped before `sstableupgrade`:
    `sstablerepairedset --really-set --is-unrepaired` on those sstables, which clears their pending repair session, the
    snapshot restore remaining the fallback; the test covers that step too; (b) the runbook and P37 only, the refusal
    unchanged; (c) nothing. **Recommendation:** (a): the case arises when a node is started without the mode by mistake,
    and it is the one remedy that keeps the node's data without a snapshot restore; P29's text stays as it is in P29,
    where the tools still write `oa`.
55. Remove-record times on a Java 8 build without the fix of JDK-8177809 (new with P29's commit of 3ek, item 19's
    condition). P29 now writes the update time of a remove record in `DSE_5_1` in milliseconds, as the files give it on
    the JDK this software runs on and as DSE 5.1.51 wrote it on the Java 8 of P27's capture. The review of that commit
    found that every Java 8 build without the fix of JDK-8177809, update 40 or later included, which DSE 5.1.51 accepts
    (Q66.9), reads the files' times in whole seconds on Linux. DSE 5.1.51 compares the record exactly with what its own
    JVM reads from the files, so a DSE 5.1.51 node on such a build would see a millisecond record as differing from its
    files at a start after a rollback, as one on the capture's Java 8 would have seen a record cut to the second. The
    exposure is narrow: DSE 5.1.51 reads these records only at a start after a rollback, which the runbook makes on a
    drained node and P37 refuses while any transaction log is left. Options: (a) keep milliseconds, as P29 has them, and
    the runbook requires a Java 8 build with the fix on the DSE 5.1 nodes, checked by hand, since P35, run on HCD 2.0's
    JDK, does not see DSE's Java 8 (below); the plan does not yet name the first Java 8 update carrying the fix, per
    vendor, which goes to the next questionnaire, before the runbook is written; (b) write what the DSE node's JVM would
    read, which this software cannot know: the DSE 5.1 nodes' Java build is not visible from an HCD node, and a
    rolled-back node starts on a JVM the mode never sees; (c) cut to the second only when the operator declares, through
    a new property, that the DSE 5.1 nodes run a build without the fix, code and a test for a case the runbook can rule
    out; (d) keep milliseconds with no requirement, extending to DSE 5.1 the owner's choice for the upgrade from DSE 6,
    to which P29's commit refers (3cz of `plan/stages.md` (2026-10-21; "do not care about the JDK-8177809, it does not
    affect our work. DSE users already run DSE on a supported JDK"), which removed the runbook's JDK requirement for DSE
    6). **Recommendation:** (a): keep milliseconds and the runbook requirement, checked by hand until a follow-up commit
    on P35 adds a new input for DSE's JDK and the check in `Dse51NodeInspector.checkJava`, since DSE 5.1.51 runs on Java
    8 only (Q66.9), where DSE 6.8 also runs on JDK 11, which never had the bug; if the owner extends 3cz to DSE 5.1,
    (d), the runbook names no Java build and P35 is unchanged. P29 is the same under (a) and (d). Since P35 (its
    deviation 1): the tool runs on HCD 2.0's JDK and cannot see DSE's Java 8, so it checks neither update 40 nor the fix
    and reports the JDK it runs on (`JAVA`); under (a) the report of a Java 8 build without the fix goes in
    `Dse51NodeInspector.checkJava`, with a new input for DSE's JDK (the `release` file of the JDK the running DSE
    process uses, or an option naming it), a follow-up commit on P35 with its test; under (d) nothing changes in P35,
    update 40 or later being what DSE 5.1.51's start script already requires.
56. The first remedy of the `DSE_6` refusal on the DSE 5.1 files (new with P31's commit of 3ek, item 16). The refusal
    takes the remedies of P29's `NONE` refusal: first `Set internode_compatibility_mode: DSE_5_1`, then the deletion of
    the marker once every node runs this software (for the record: it empties itself, deleted by hand only after
    checking), then the override. The first remedy suits a node of a cluster still in the DSE 5.1 upgrade, started in
    `DSE_6` by mistake. A node whose DSE 5.1 files survived a rollback to DSE 5.1 and a later upgrade of the cluster to
    DSE 6 (if P37 keeps the 5.1 marker through a rollback, items 22 and 39, open in P37, every rolled-back node of a
    cluster later upgraded to DSE 6 has it; otherwise only a rollback made without P37 leaves the files) can only take
    the deletion: its peers speak DSE 6's dialect, not DSE 5.1's. Options: (a) reword the `DSE_6` refusal to name both
    cases: a node of the DSE 5.1 upgrade starts with `DSE_5_1` again; a node of the DSE 6 upgrade whose DSE 5.1 files
    are left from an earlier upgrade from DSE 5.1 deletes them, once no DSE 5.1 node is left in the cluster; a follow-up
    commit on P31, with the assertions of `Dse51StartupChecksTest`, in `DSE_6` only, which the exception of item 16
    covers; (b) keep the text, the runbook explaining the second case. **Recommendation:** (a): the refusal is the only
    place the operator of such a node reads, and its first remedy would send that node into a mode its peers do not
    speak. P29's `NONE` refusal, which shares the first remedy, is left as it is unless the owner extends (a) to it; the
    follow-up commit on P34's texts (`7a8cae0db6`, P34's entry) made the same remedy name `storage_compatibility_mode:
    DSE_5_1` and the big format, and (a) is written to fit with it. *Update (2026-11-08, P37 opened): P37 keeps the 5.1
    marker through a rollback (items 22 and 39, applied; item 69), so every rolled-back node of a cluster later upgraded
    to DSE 6 still has it, the case this item names; this strengthens (a), whose rewording such a node needs. The
    recommendation is unchanged.*
57. The Thrift clients connected (new with P35, its deviation 2). The entry planned the `connectedThriftClients` gauge
    of `ClientMetrics` reported beside the Thrift check; reading it needs a JMX client, which the tool does not have
    (with `--nodetool` it runs read-only `nodetool` commands only), so `THRIFT` names the gauge
    (`org.apache.cassandra.metrics:type=Client,name=connectedThriftClients`) and shows `nodetool statusthrift` beside
    it. `THRIFT` blocks while Thrift is on at start whatever the count, so the gauge only tells the operator which
    clients still have to move. Options: (a) keep, the runbook naming the gauge and how to read it; (b) a JMX client in
    the tool, code and tests for a number the blocking finding does not need. **Recommendation:** (a): the block does
    not depend on the count, and the finding already names where to read it.
58. What the collection does not record: the JVM options and `ds_version.txt` (new with P35, its deviations 3 and 6).
    P35 reads only `jvm.options` (next to `cassandra.yaml`, or the file `--jvm-options` names), with the rule of Apache
    Cassandra 3.11's `cassandra-env.sh` (the lines starting with `-`, split at whitespace), which DSE 5.1.51's script is
    taken to share: A64 and A66 do not record its loop, nor the other places DSE 5.1.51 takes JVM options from;
    `JVM_OPTIONS_READ` names them for the operator to check (`cassandra-env.sh`, `JVM_OPTS`, `JVM_EXTRA_OPTS`,
    `/etc/default/dse`, and the command line of the running DSE process). And `ds_version.txt` is looked for in the
    installation directory only; its place in a 5.1.51 package install is not verified: without it the source choice
    falls back on `system.local`, and `INSTALLED_RELEASE_UNKNOWN` warns. Options: (a) keep, and add both to the next
    questionnaire (9.5): the loop of DSE 5.1.51's `cassandra-env.sh` over `jvm.options` and the other places of JVM
    options, and where a package install keeps `ds_version.txt`, with a follow-up commit on P35 if an answer differs
    from what P35 assumes; (b) leave both to the lab (cell 15). **Recommendation:** (a): two source questions, cheap to
    ask, while the tool already tells the operator where it did not look; cell 15 then observes them.
59. TLS reported, never blocking (new with P35, its deviation 4). The entry planned the internode and client TLS
    settings reported, blocking only what the lab finds JDK 17 cannot negotiate with Java 8 (9.5, cell 3). Cell 3 has
    not run, so P35 reports the settings (`TLS`, a note: `protocol`, `algorithm`, `cipher_suites`) and blocks none.
    Options: (a) keep until cell 3 runs, then a follow-up commit on P35 if the cell finds a protocol or suite that does
    not negotiate; (b) block a list chosen now, for example TLS 1.0 and 1.1, which JDK 17 disables by default, a rule
    the lab may contradict. **Recommendation:** (a): as the entry planned, a block rests on what the lab observes.
60. Checks beyond the entry (new with P35, its deviation 5, and two severities not among its PR body's deviations). (1)
    DSE 6's checks that apply to DSE 5.1 too: the authentication schemes and their configuration, the partitioner and
    the features named in `dse.yaml` through the shared helpers; `TDE_COMMITLOG` and `hints_compression` as DSE 6 has
    them, with DSE 5.1's own code and texts; (2) DSE 6's marker, or a record of DSE 6 peers that lists a peer or cannot
    be read (`DSE6_UPGRADE_FILES`), blocking, since they refuse a start in `DSE_5_1`, and checked fail-closed as that
    start check is (a file whose presence cannot be checked counts as present), where the entry planned the metadata
    directory as not blocking; (3) a hints file whose header records a parameter the tool does not know, blocking, as an
    encryption or a compression is; (4) the aggregate's `DSE51_REPORT`, blocking, which refuses DSE 5.1 reports until
    P36 aggregates them; (5) not in the PR body's deviations: `COMMITLOG_VERSION` and `NON_DSE_HINTS` blocking, as the
    entry's "blocking unless said" reads (commit log at version 6, hints at version 1), where DSE 6's inspection warns,
    `COMMITLOG_VERSION` extended to segment names whose version cannot be read: DSE 5.1 refuses to replay a segment of
    another version, and never delivers hints of another version. **Recommendation:** keep all five: (1) to (3) and (5)
    block what a node in `DSE_5_1`, or DSE 5.1 after a rollback, refuses or loses, and (4) keeps the aggregate from
    passing a cluster it has not checked. *Update (2026-11-07, P36 opened): point (4) resolved: P36 lifts `DSE51_REPORT`
    and aggregates the reports of DSE 5.1 nodes.*
61. The size (new with P35, the PR body's size). As opened, 2 513 production lines and 1 455 test lines, against ~1 700
    and ~1 700; the production grew with item 60's checks and the helpers moved for them, the hints header kinds, the
    metadata files and the scratch reader of big sstables, 1 751 lines in the new `Dse51NodeInspector` (P35's entry).
    The series' production lines, summed from 9.3's table, are about 11 150 since P35 opened (about 9 550 without the
    writer). **Recommendation:** keep P35 as one patch: one inspection, one new class with the helpers it shares with
    DSE 6's, and a split would add a patch, renumber or rebase P36 to P38 and redo a finished review, for no review
    gain.
62. Departures from the entry not among its PR body's deviations (new with P35). (1) The snitch (`SNITCH`, `EC2_NAMING`,
    `IDENTITY_MISMATCH`) and the JDK (`JAVA`) are warnings, as P22's snitch checks are for DSE 6, where the entry's
    "blocking unless said" made them blocking: the upgrade path carries the mapped snitch, and the JDK the tool runs on
    may not be the one HCD 2.0 is to run on; (2) the DSE columns of `system.local` and `system.peers` are read through
    the serialization headers of their sstables, as the trie reader reads DSE 6's tables, not through P30's dropped
    system columns or `Dse51SystemTables.partitions()`; (3) `NodeLayout` gains `jvm.options` only, DSE 5.1 keeping its
    files where DSE 6 does, where the entry planned 5.1's `/etc/dse/cassandra` paths; (4)
    `DsePreflightTest.wrongUsageExitsWithTwo`, a DSE 6 test, compares the help with whitespace normalised, since the
    help names DSE 5.1, where the entry said "the DSE 6 methods unchanged" (the PR body names it outside its
    deviations). **Recommendation:** keep all four: (1) as the DSE 6 inspection has it, the runbook carrying the snitch
    and JDK 17 as steps; (2) to (4) change no finding.
63. The replication of `system_auth` and the other replicated system keyspaces on a DSE 5.1 node (new with P36, its
    deviation 1). P23's `SYSTEM_AUTH_REPLICATION` and `KEYSPACE_REPLICATION` count the nodes of each data center from
    DSE 6's `nodes/local` and `nodes/peers`, and their texts name those files; P36 runs neither for DSE 5.1, since a
    node started in `DSE_5_1` mode falls back to its own replica of `system_auth` after the wait (item 43), so that the
    start does not need the cluster-wide read. The review noted that this does not cover client authentication during
    the mixed phase: with DSE 5.1's default, `system_auth` at one replica under `SimpleStrategy` (Q64.14), a node down
    means that the logins of the roles whose partitions it holds fail, on the DSE 5.1 nodes and the HCD 2.0 nodes alike,
    and every node goes down once in a rolling upgrade. Nothing in the plan keeps DSE 6's checks from a DSE 5.1 node:
    what they count, the nodes of each data center, is in the `system.local` and `system.peers` P35 reads (the report's
    identity, the snitch's data center), and the replication of each keyspace in the `system_schema.keyspaces` P36
    reads; only their source and their texts change. Options: (a) a follow-up commit on P36: a DSE 5.1 check of the
    replication of `system_auth`, and of the other replicated system keyspaces DSE 6's check covers
    (`system_distributed`, `system_traces` and the `dse_*` keyspaces, those of P35's markers left out), built from
    `system_schema.keyspaces` and the data centers of `system.local` and `system.peers`, graded as for DSE 6, which
    makes DSE 5.1's default (one replica, in a data center of three nodes or more) a warning, with the texts naming
    `system.local` and `system.peers` and the runbook's remedy: on DSE 5.1, before the first node, `ALTER KEYSPACE` to
    `NetworkTopologyStrategy` with the replicas of each data center, then a repair of the keyspace; (b) keep them out,
    the runbook alone carrying the step. **Recommendation:** (a), as a follow-up commit on P36: logins during the mixed
    phase depend on it, the check exists for DSE 6 and needs only its source changed, and the warning keeps small
    clusters passing as they are.
64. The tool's and P33's texts on a view restricted to rows (new with P36, its deviation 2). P36 states the remedy 3ek
    decides (the `REVOKE` of the view's `rows/` grants, the view dropped on 5.1 and created again without the
    restriction) in `RESTRICTED_VIEW`, in the aggregate's `RESTRICTED_VIEW` and in the `Materialized views` step of the
    upgrade path, and names the drop and the creation in P35's `ROW_LEVEL_ACCESS` of the settings, which said "ask the
    upgrade owner" before, each marked "this remedy is not validated on DSE 5.1.51 nodes yet: confirm it with the
    upgrade owner before running it"; P33's start refusal (`Dse6AccessControlCheck.restrictedViewsAdvice`) still says
    "No remedy is validated yet" for the same views, item 18 keeping P33 unchanged. So until the local trial an operator
    reads a remedy in the tool's report and none in the node's refusal. Options: (a) keep both until the trial, then one
    follow-up that rewords P33's text to the validated remedy and removes P36's marker (or, if the trial finds the
    remedy wrong, changes both texts); (b) reword P33's text now, before the trial. **Recommendation:** (a): only the
    trial can say what both texts should state, and one follow-up after it, P33's text with the removal of P36's marker,
    aligns them in one step. *Update (2026-11-07, the local trial done; item 18's validation note): the trial validated
    the remedy and chose the repair, so (a) becomes this proposal, still open to the owner, no code changed: (1)
    `SchemaInspector.VIEW_REMEDY_NOT_VALIDATED` and its javadoc removed, and with it the marker of every text that
    carries it (`RESTRICTED_VIEW`, the aggregate's `RESTRICTED_VIEW`, the `Materialized views` step of the upgrade path
    and P35's `ROW_LEVEL_ACCESS` of the settings, the tests' expected texts with them), the remedy adding "DROP
    MATERIALIZED VIEW also removes the view's rows/ grants", and P33's `restrictedViewsAdvice`, "No remedy is validated
    yet", replaced by the validated remedy; (2) "keeps a RESTRICT ROWS on a view in the schema of the node that ran it
    only" becomes "… only until that node restarts; after it, the other nodes take it from that node's schema", in
    `SchemaInspector`'s and `ClusterAggregate`'s texts, with its variants in the `Materialized views` step ("is in the
    schema of the node that ran it only") and P33's advice ("keeps a RESTRICT ROWS on a view on the node that ran it
    only"), and in the plan's text (9.5's runbook item says so already); (3) `VIEW_TABLE_ROW`'s "no repair is validated
    yet", and the same words in P33's refusal of the row (`SchemaKeyspace.dse51TableRowsOfViewsRefusal`), replaced by
    the repair of a running node (the `DELETE` of the row of `system_schema.tables`, a drain, a restart, `nodetool
    describecluster`, then the remedy for the view), with a pointer to the runbook for a node already down, and never
    `UNRESTRICT ROWS` on a view; (4) `RESTRICTED_VIEW`'s "do not drop <view> before the upgrade owner has chosen the
    repair…" becomes "repair the row VIEW_TABLE_ROW names beside it first (a DROP MATERIALIZED VIEW on that node fails
    and leaves the row without columns)", and so do the same wait in the aggregate's `RESTRICTED_VIEW` ("do not drop a
    view beside which VIEW_TABLE_ROW names a row before the upgrade owner has chosen the repair of that row") and in the
    `Materialized views` step ("only once the upgrade owner has chosen the repair of the row VIEW_TABLE_ROW names"); (5)
    the runbook gains the two procedures for a node already down and names `nodetool resetlocalschema` as not to be used
    (9.5). **Recommendation:** all five: (1) to (4) as one follow-up commit on P36 and one on P33 (P33's advice and
    refusal), their tests' expected texts with them, (5) when the runbook is written.*
65. Checks and texts beyond the entry (new with P36, its deviation 3, and one text not among its PR body's deviations).
    (1) The keyspaces of P35's markers and the DSEFS keyspace `dse.yaml` names left out of the schema checks, reported
    once by the markers (the DSEFS keyspace through the new `Dse51Markers.dsefsKeyspace`), since their remedy drops the
    keyspace; (2) the aggregate's `MIXED_SOURCES` (blocking), `VIEWS_NOT_KNOWN` (an info) and the refusal of a ready DSE
    5.1 report without `restricted_views` or `view_table_rows`, read as unreadable so that it is never taken for none;
    (3) the DSE 5.1 remedies of the aggregate's texts (`MIXED_RELEASES`, `NO_PEERS_RECORDED`, `MISSING_REPORT`,
    `INTERNODE_TLS`, `NO_GRANTS_READ`), which name `system.local` and `system.peers` when every report is of a DSE 5.1
    node; (4) P35's texts: its `ROW_LEVEL_ACCESS` of the settings names the decided remedy for a view (item 64), its
    `UNREADABLE_SCHEMA` of the markers is now one finding of the schema inspection, and, not among the PR body's
    deviations, its `SSTABLES_ONLY` names `system_auth` and a third flush, `nodetool flush system_auth`; (5) P35's
    `SSTABLE_FORMAT` test, which wrote an empty `mc` sstable into `role_permissions`, a table P36 now reads, writes it
    into a user table, which the tool checks by its file names only. **Recommendation:** keep all five: (1) gives a
    table of a keyspace to drop no second remedy; (2) keeps the aggregate from passing what it has not checked; (3) and
    (4) word for DSE 5.1 the texts its operator acts on; (5) keeps the test on what it was written for.
66. The size (new with P36, its deviation 4). As opened, 924 production lines and 940 test lines, against ~650 and ~850;
    the production grew with the leftover row checked over every keyspace, the keyspaces left out of the schema checks,
    the failure paths and the aggregate's DSE 5.1 texts (P36's entry). The series' production lines, summed from 9.3's
    table, are about 11 450 since P36 opened (about 9 850 without the writer), the tests about 21 700.
    **Recommendation:** keep P36 as one patch: one schema inspection and the aggregate that reads its findings, and a
    split would add a patch, renumber or rebase P37 and P38 and redo a finished review, for no review gain.
67. What the tests of P36 do not reach (new with P36). (1) The catch of an `AssertionError` or `FSError` of the big
    reader, DSE 5.1 only, reported as `UNREADABLE_SCHEMA`: no test makes the reader throw either; (2) the `RESTRICT`
    branch of the `Security` step: DSE 5.1's `role_permissions` has no `restricted` column (P27's capture: its columns
    are `role`, `resource` and `permissions`) and DSE 5.1 has no `RESTRICT` (Q64.21, MEDIUM, a negative search), so no
    DSE 5.1 node can hold the state the branch reports, and the branch is DSE 6's code on DSE 5.1's rows.
    **Recommendation:** keep both untested, as noted here: (1) guards against a reader failure no fixture provokes, and
    (2) reports a state DSE 5.1 does not write.
68. The DSE 5.1 Paxos cases in a new test class (new with P37, its deviation 1). The entry named `PaxosRollbackTest` for
    the cases of a DSE 5.1 snapshot and of rows at 11. That class initialises its JVM with DSE 6's trie version `bb` in
    `NONE`, and the DSE 5.1 sstables are big `me`, which only a client in `DSE_5_1` mode writes; so P37 puts the five
    cases in a new `Dse51PaxosRollbackTest`, one of them pinning that a DSE 6 node keeps the DSE 6 path, and leaves
    `PaxosRollbackTest` untouched, green at 29. **Recommendation:** keep it: one JVM cannot hold both initialisations,
    and the DSE 6 class stays as P25 has it, as 9.1's 1.2 asks of the `DSE_6` tests.
69. The rollback keeps the 5.1 marker and removes P30's record (new with P37, items 22 and 39 applied, and its deviation
    2, a change to P35). Items 22 and 39 left to P37 which of the two the rollback removes (3ek). P37 keeps the marker,
    as for DSE 6, and removes the record and its `.tmp` file: with both kept, the next start of HCD 2.0 on the node, the
    marker there, keeps and loads the record of the upgrade rolled back. Keeping the marker matches P35's
    `MIXED_PHASE_MARKER` text ("a rollback leaves it") and the DSE 6 rule, and keeps a start in `NONE` or `DSE_6`
    refused on a rolled-back node (P29, P31). So: (1) the rollback check lists the record for removal
    (`DSE51_SYSTEM_COLUMNS`, an info), as it lists the commit log, and does not refuse on it, since every node of HCD
    2.0 in the mode holds one; (2) P35's node inspection of a DSE 5.1 node blocks a record beside the marker
    (`DSE51_SYSTEM_COLUMNS`, blocking), the safety net of a rollback made without the check, at the next upgrade, the
    metadata directory read by its listing first and a marker it cannot see counted as there, as the start of HCD 2.0
    counts it; (3) P33's refusal of the workloads DSE 5.1 stored tells the rollback to delete the record, the marker
    kept (item 39's rewording). **Recommendation:** keep all three: the marker kept is the rule of the DSE 6 rollback
    and of P35's texts, the record is the only file whose survival breaks the next upgrade, and the block in P35 catches
    the node at the one tool every upgrade runs, before HCD 2.0 starts on it; item 56's rewording follows from it (its
    update).
70. Refusals, warnings and an option beyond the entry (new with P37, its deviations 3 and 6). (1) Refused: an empty or
    damaged hints descriptor (`HINTS_DESCRIPTOR_UNREADABLE`), whose hints cannot be delivered (HCD 2.0 deletes an empty
    one and sets a damaged one aside, or does not start on it, and what DSE 5.1.51 does with one is not known); a
    metadata directory without the 5.1 marker (`MARKER_NOT_FOUND`) or that cannot be listed (`METADATA_UNREADABLE`), in
    which the files of the upgrade listed may not be this node's; several complete `pre-hcd-*` snapshots without
    `--snapshot` (`SNAPSHOT_AMBIGUOUS`); a snapshot copy of `system.local` or `system_schema.keyspaces` with no sstable,
    as incomplete (`SNAPSHOT_MISSING`); (2) the new `--snapshot` of the check, which takes any tag, shared with the
    Paxos rollback; (3) the aggregate's `ROLLBACK_CHECK_REPORT_SKIPPED`, an info, as for the Paxos rollback reports; (4)
    warnings for a missing commit log or hints directory (it may not be HCD 2.0's) and for a saved caches directory that
    cannot be listed; (5) the hints grouped by the host id of their descriptor, not of their name. **Recommendation:**
    keep all five: (1) refuses what the check cannot vouch for, fail-closed, as P35 checks DSE 6's files (item 60, point
    2); (2) and (3) let the check run on a node with several snapshots and next to the aggregate; (4) and (5) report
    what the operator must look at without refusing what DSE 5.1 accepts, the descriptor naming the host DSE 5.1.51
    dispatches to.
71. Two readings of the entry's words (new with P37, its deviations 4 and 5). (1) The entry warned about a target "that
    the node's saved peers show running HCD 2.0"; P37 warns (`HINTS_FOR_HCD`) about a target that `system.peers` does
    not show running DSE 5.1, a peer with no release recorded counted with HCD 2.0, since only `3.11.3.` and digits is
    DSE 5.1 (9.2.2) and DSE 5.1.51 delivers to a peer only once it gossips the same schema version; (2) the entry
    refused "a commit log segment that holds unflushed data"; P37 refuses (`COMMITLOG_UNFLUSHED`) a segment that holds
    any entry: a drain leaves none (tested on real segments, `Dse51RollbackCommitLogTest`), so an entry means the node
    was not drained after it was written, whether or not the entry is already in an sstable; comparing with the
    sstables' commit log intervals would need the schema of every table, and the rollback removes the commit log
    whatever it holds. **Recommendation:** keep both: (1) warns when the dispatch cannot be known, a warning only, and
    (2) refuses on the evidence a drain gives, with the remedy of a start, a drain and the check again.
72. The size (new with P37, its deviation 7). As opened, 1 497 production lines and 1 755 test lines, against ~950 and
    ~1 400 (the PR body gives about 1 470, below the count, and about 1 760); the production grew with the refusals and
    warnings of item 70, the snapshot and the metadata directory read fail-closed, and the texts of every failure path,
    931 lines in the new `Dse51RollbackInspection` (P37's entry). The series' production lines, summed from 9.3's table,
    are about 12 000 since P37 opened (about 10 400 without the writer), the tests about 22 050. **Recommendation:**
    keep P37 as one patch: one rollback check and the Paxos rollback it runs beside, and a split would add a patch,
    renumber or rebase P38 and redo a finished review, for no review gain.
73. The tool's texts in every run (new with P37, outside its PR body's deviations: its paths outside 5.1). In every run
    of the tool, DSE 6 included: the usage and `--help` name `--rollback-check`, with its exit codes; the description of
    `--dc` names DSE 5.1's source (`system.local` of the snapshot); the description of `--snapshot` and its misuse text
    ("applies only to --paxos-rollback and --rollback-check") name both rollback modes; and `--paxos-rollback
    --rollback-check` is refused. No DSE 6 finding, text or order of an inspection changes, and no DSE 6 assertion:
    `DsePreflightTest` gains a case. So the DSE 6 runs of the tool show new texts, an exception to 9.1's 1.2 (`DSE_6`
    unchanged) as P35's help is (item 62, point 4). **Recommendation:** keep them: a help that leaves out a mode, or an
    option text that names one of the two modes that take it, would be wrong in every run, as P28's list of the mode's
    values is (9.1's 1.2).
74. P35's `DSE6_UPGRADE_FILES` in a metadata directory that can be listed but not searched (new with P37, a point its
    review left to P35, the reviewer accepting). P35 looks for DSE 6's marker by its path only (`Files.exists`,
    `Files.notExists`), so in a directory that can be listed but not searched it says "(or may hold it: its presence
    cannot be checked)" even where the listing shows the file; P37's `DSE51_SYSTEM_COLUMNS` reads the same directory by
    its listing first and says what the listing shows. The finding blocks either way, and only its words differ.
    Options: (a) DSE 6's marker read from the listing first, as P37 reads the DSE 5.1 files, with a test in a directory
    listed but not searched, as a change of P35's text in the follow-up commit on P36 that items 63 and 64 recommend;
    (b) leave it as P35 has it. **Recommendation:** (a), in the batch of P36's follow-ups: one finding of the same
    directory should not say "may" where another says what is there, and that commit already changes P35's texts, so the
    fix adds no restack of its own.
75. What the tests of P37 do not reach (new with P37; point 1 noted in its review's first round, points 2 to 4 found by
    the review of the plan). (1) `INSPECTION_ERROR`, the blocking finding of an unexpected error in a part of the check:
    every part catches its own errors and reports them under their own codes, so no input of the check reaches it, and
    its test was not written; (2) a peer with no release recorded, counted with HCD 2.0 for `HINTS_FOR_HCD` (deviation
    4, item 71): the only case of the warning has a peer with HCD 2.0's release; (3) the check's own
    `SSTABLE_WITHOUT_TOC` warning, with its remedy worded for HCD 2.0, covered only through P35's tests of the shared
    scan; (4) the text of `ROLLBACK_KEEPS`, never asserted (the `kept` list it prints is). **Recommendation:** keep (1)
    untested, as noted here: it guards against a failure of the check's own code, as the node inspection's catch of an
    unexpected error does; add (2) to (4) as tests in a follow-up commit on P37 (the one of item 76, if the owner takes
    (a)): (2) pins a deviation the owner signs off, and (3) and (4) are texts the operator acts on.
76. The saved caches directory (new with P37, found by the review of the plan). The check takes the saved caches
    directory from DSE's `cassandra.yaml`, else DSE's default, and lists it in `to_remove`; unlike the commit log, hints
    and metadata directories, no option sets it, so where HCD 2.0's `cassandra.yaml` sets another
    `saved_caches_directory`, the check lists DSE's and not the one HCD 2.0 wrote. Harmless for the start of DSE 5.1,
    which ignores HCD 2.0's saved caches (Q64.11 item 2), but the list of what the rollback removes is then wrong.
    Options: (a) a follow-up commit on P37: `--saved-caches-dir`, taken as `--commitlog-dir` is, with a test, and the
    tests of item 75's points 2 to 4; (b) the runbook only: a saved caches directory HCD 2.0's `cassandra.yaml` sets
    elsewhere emptied by hand. **Recommendation:** (a): the check takes every other directory HCD 2.0 can move, and its
    `to_remove` is what the runbook acts on; until it lands, the runbook says (b).
