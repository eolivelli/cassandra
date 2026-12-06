# Removal ticket: the DSE 6 compatibility code (`internode_compatibility_mode: DSE_6`)

Status: written for stage 12 (2026-10-06), from the code of umbrella `c0a51a67db` (branch `dse-to-cc5-integration` of
`eolivelli/cassandra`), against the `main-5.0` commit it branches from, `bd3b503745`. To file once DSE 6 support is
dropped; line numbers are those of `c0a51a67db` and move with later commits. *Since decision 3fv (2026-12-04)
materialized views are not supported: the view code once listed below (DSE's hidden view columns in sstables, on the
wire and in reads) is gone (its rows removed; the addendum at the end lists the new call sites); the start refusal of a
schema with a view and of `CREATE MATERIALIZED VIEW` goes with the mode.*

## When

The mode is transitional (README, ground rule 3). Remove it in a release after the one that supports the upgrade from
DSE 6, once no supported cluster can still be mixed. Some code reads data that DSE wrote and that outlives the flag
drop; it can go only when that data is gone too:

| Code | Runs in | DSE data it reads | Removable when |
|---|---|---|---|
| `PaxosRows` (DSE's versions in `system.paxos`) | every mode | rows DSE wrote, TTL = the table's `gc_grace_seconds` | the largest `gc_grace_seconds` of the LWT tables has passed since the last node left DSE |
| `BatchlogManager` (DSE's versions in `system.batches`) | every mode | batches DSE left | the same bound; a batch older than its tables' `gc_grace_seconds` is not replayed anyway |
| `CassandraAuthorizer` (DSE permission names, `UPDATE` + `TRUNCATE` read as `MODIFY`, DSE resources skipped) | every mode | rows of `system_auth.role_permissions` written by DSE | those rows are rewritten in this software's names (a one-time migration, not written yet), or the code is kept |
| `Schema.getNonLocalStrategyKeyspaces()` and its callers | every mode | DSE's `LocalStrategy` keyspaces (`dse_system_local`, `dse_insights_local`) left in the schema | the keyspaces are dropped, or the code is kept |
| `StartupChecks.checkDsePeersWithoutFlag`, `SecondaryIndexManager.dseOnlyIndexRefusal` | `NONE` | the upgrade marker, the record of DSE peers, a DSE-only index | every cluster has dropped the flag |
| `DseSystemKeyspaces` (keeps DSE's definitions of the replicated system keyspaces) | `DSE_6` | DSE's definitions of `system_auth`, `system_distributed`, `system_traces` | with the mode: the first `NONE` start adds the deferred tables with the standard code |
| `DseUpgradeGuards` (operations refused while a peer is at the pre-4.0 dialect), the `NONE` branch of `StorageProxy.setPaxosVariant` | `DSE_6`, and `NONE` while DSE nodes are in gossip | gossiped DSE `NET_VERSION`s | every cluster has dropped the flag |
| `DseUpgradeGuards.refuseJoinWithDsePeersInGossip` (new or replacing node) | every mode | the shadow round's gossip states | every cluster has dropped the flag |
| `Dse6UpgradeNodesPersistence` (`CC4UpgradeNodesPersistence` before decision 3fc), `CC4NodesFileReader` (DSE's import marker checked, DSE's `nodes/` archived into `nodes.migrated` at the first `NONE` start) | `DSE_6` and the first `NONE` start | DSE's `nodes/local` and `nodes/peers` | every cluster has started once in `NONE` (the CC4 reader predates the mode and stays) |
| `tools/dsepreflight` (node and aggregate modes on DSE nodes; `--paxos-rollback` on an upgraded node being rolled back during the mixed phase) | before and during the upgrade | DSE's files, `system.paxos` | DSE 6 support is dropped |

## How this list was made

```
git diff -U0 bd3b503745 c0a51a67db -- <file>   # the added lines of each modified source file, with their numbers
```
filtered on the guards and the dialect: `isDse6CompatibilityMode()`, `DseCompat.`, `DseUpgradeGuards.`, `DseReadGuard.`,
`Dse6*.`, `DsePeers.`, `DsePeersRecord.`, `DseDialectVersions.`, `DseCompatRefusals.`, `DseHintsConverter.`, `DseView*.`
(gone since 3fv), `DseGossipStates.`, `DseSystemKeyspaces.`, `DseNode*.`, `DseUpgradeMarker.`, `DseEchoRetries.`, the
legacy framing classes, `INTERNODE_COMPATIBILITY_MODE*`, `isDse6()`, `isDse6PaxosVariant`, `checkPaxosVariantAllowed`,
`VERSION_30`, `VERSION_3014`, `VERSION_DSE_68` and comparisons with `VERSION_40`; comments and imports left out. 342
call sites in 61 modified files. `git diff bd3b503745 c0a51a67db -- <file>` gives every hunk, the supporting changes
around the call sites included.

## Files to delete (new with the mode)

Under `src/java/org/apache/cassandra/`:
* `config/InternodeCompatibilityMode.java`
* `net/DseCompat.java`, `net/DseCompatRefusals.java`, `net/DseDialectVersions.java`, `net/DsePeers.java`,
  `net/FrameDecoderLegacy.java`, `net/FrameDecoderLegacyLZ4.java`, `net/FrameEncoderLegacy.java`,
  `net/FrameEncoderLegacyLZ4.java`, `net/LegacyFlag.java`, `net/LegacyLZ4Constants.java`
* `gms/DseEchoRetries.java`, `gms/DseGossipStates.java`
* `hints/DseHintsConverter.java`
* `nodes/DseNodeRecord.java`, `nodes/DseNodeWorkloads.java`, `nodes/DseNodesFiles.java`,
  `nodes/Dse6UpgradeNodesPersistence.java` (since decision 3fc; then `Nodes.nodesDirectoryImport()` takes
  `CC4UpgradeNodesPersistence` again, below)
* `schema/DseSystemKeyspaces.java` (see "When")
* `service/Dse6AccessControlCheck.java`, `service/Dse6NonCoreTraces.java`, `service/Dse6SaiVersionPin.java`,
  `service/DsePeersRecord.java`, `service/DseReadGuard.java`, `service/DseUpgradeGuards.java`,
  `service/DseUpgradeMarker.java`
* `tools/dsepreflight/` (11 files: `ClusterAggregate`, `DsePreflight`, `DseTableReader`, `Finding`, `LiveState`,
  `NodeInspector`, `NodeLayout`, `NodeReport`, `PaxosRollback`, `PaxosRollbackReport`, `SchemaInspector`), and
  `tools/bin/dsepreflight`
* `tools/nodetool/CompatStatus.java` (and its registration in `tools/NodeTool.java`, the `NodeProbe` accessors and
  the `MessagingServiceMBean` attributes)

Tests and fixtures: `test/distributed/org/apache/cassandra/distributed/test/dsecompat/` (20 files), the `Dse*`,
`Dse6*` and `*Dse*` unit tests (under `auth`, `batchlog`, `config`, `cql3/statements/schema`, `db`, `dsecompat`,
`gms`, `hints`, `index`, `net`, `nodes`, `schema`, `service`, `tools/dsepreflight`, `tools/nodetool`, `tracing`) and
these other new test files: `config/InternodeCompatibilityModeTest`, `config/InternodeCompatibilityModeClientTest`,
`config/InternodeCompatibilityModeToolTest`, `net/LegacyLZ4FramingTest`, `net/V11SerializationAuditTest`,
`tools/dsepreflight/PaxosRollbackTest`, `tools/dsepreflight/ClusterAggregateTest`, `tools/nodetool/CompatStatusTest`,
the helpers `gms/GossipMessages`, `hints/HintMessages`, `nodes/DeferredSyncPersistence` (all under
`test/unit/org/apache/cassandra/`); `test/data/dse-compat/`, `test/bin/build-hcd12-dtest-jar.sh`; 16 existing test
files were extended (`git diff --name-status bd3b503745 c0a51a67db -- test | grep ^M`). Build: the `dse.compat.*`
properties and targets of `build.xml`, the `jvm-dtest-dse` type of `.build/run-tests.sh` and
`.build/docker/run-tests.sh`, the entries in `.build/build-rat.xml`, `ide/idea-iml-file.xml`, `.gitignore` and
`.gitmodules`.

Configuration: `conf/cassandra.yaml` 2352-2375 and `conf/cassandra_latest.yaml` 2260-2280 (the
`internode_compatibility_mode` block), `conf/jvm-server.options` 104-108, `Config.internode_compatibility_mode`.

## Guarded call sites (modified files)

### Mode, configuration and startup

| File | Lines | What |
|---|---|---|
| `config/DatabaseDescriptor.java` | 1753, 1756, 1760, 1766, 1772, 1777, 1779, 1782, 1801, 1822, 1824, 1881, 3633, 5692, 5694, 5701 | the mode, its required settings (storage mode, bti/`bb`, numeric generations, Paxos v1) and `isDse6CompatibilityMode()` |
| `config/CassandraRelevantProperties.java` | 564, 569, 579, 585, 592, 598, 607, 614, 621 | the `cassandra.internode_compatibility_mode*` properties |
| `service/StartupChecks.java` | 755, 791, 795, 796, 802, 865, 878, 883, 893, 909, 911, 916, 927, 930, 932, 935, 937, 940, 975, 992, 1007, 1011 | `checkDse6Artefacts`, the upgrade marker, `checkDse6GossipedDseVersion`, `checkDsePeersWithoutFlag` (NONE), `checkDse6SaiVersionPin`, `loadDsePeersRecord` |
| `service/CassandraDaemon.java` | 295, 333, 407, 472 | the startup calls of the non-core traces (materialized views included) and access-control checks |
| `auth/AuthConfig.java` | 144, 163 | refusal of the network, CIDR and mutual-TLS settings whose tables DSE lacks |

### Operational guards (stage 9)

| File | Lines | What |
|---|---|---|
| `service/StorageService.java` | 772, 894, 1232, 1235, 1237, 1318, 1331, 1333, 1581, 1588, 1616, 2442, 3046, 3054, 3057, 3059, 3073, 3082, 3086, 3975, 4365, 4913, 5439, 5793, 5922, 5953, 6791, 6911 | bootstrap/replace refusals, `DSE_GOSSIP_STATE`, deferred system keyspace additions, the DSE `NET_VERSION` of peers, the refused operations |
| `service/StorageProxy.java` | 2237, 2740, 3758, 3759, 3762 | the read guard and the `paxos_variant` runtime refusal |
| `service/paxos/Paxos.java` | 1557 | `checkPaxosVariantAllowed` |
| `db/ColumnFamilyStore.java` | 1069 | `refresh` refused |
| `db/SSTableImporter.java` | 89 | `import` refused |
| `repair/messages/PrepareMessage.java` | 112, 115, 116 | repair messages to or from a pre-4.0 peer refused |
| `cql3/statements/schema/AlterSchemaStatement.java` | 135, 182 | the DDL freeze |
| `schema/PartitionDenylist.java` | 100, 141, 143, 165, 349, 391 | the denylist off in the mode |
| `tracing/TraceKeyspace.java` | 126 | no new tracing columns while in the mode |

### Internode dialect: handshake, framing, messages

| File | Lines | What |
|---|---|---|
| `net/HandshakeProtocol.java` | 195, 196, 197, 206, 341, 342, 343, 347, 417, 437 | the pre-4.0 handshake messages |
| `net/InboundConnectionInitiator.java` | 312, 313, 343, 346, 347, 354, 380, 381, 484, 499, 500, 533, 536, 550, 551, 662, 664, 678, 683, 689, 694 | inbound pre-4.0 handshake, DSE's abandoned sockets, streaming refusal |
| `net/OutboundConnectionInitiator.java` | 329, 334, 393, 394, 403, 410, 421, 430, 431 | outbound pre-4.0 handshake |
| `net/OutboundConnectionSettings.java` | 454 | the legacy framing choice |
| `net/OutboundConnections.java` | 64 | the legacy LZ4 header size in the large-message threshold |
| `net/OutboundConnection.java` | 492, 520, 1165, 1218, 1219, 1259, 1260 | refusal of verbs the dialect lacks at serialization, legacy encoders |
| `net/MessagingService.java` | 528, 563, 808, 809 | refusal of verbs the dialect lacks before queuing; DSE peers' versions |
| `net/Message.java` | 813, 819, 826, 828, 839, 841, 847, 849, 861, 863, 930, 932, 1293, 1376, 1379, 1409, 1417, 1432, 1443, 1452, 1456, 1461, 1477, 1519, 1526, 1532, 1634, 1657, 1658, 1661, 1711, 1712, 1715, 1760 | the pre-4.0 message header and parameters |
| `net/ParamType.java` | 58, 62, 68 | the pre-4.0 parameter aliases (`LegacyFlag`) |
| `net/EndpointMessagingVersions.java` | 81, 87, 120, 127 | the record of DSE peers' versions |
| `net/ForwardingInfo.java` | 73, 74, 96, 97, 115, 116 | the 3.0 layout |
| `locator/InetAddressAndPort.java` | 348, 350, 371, 399, 425, 427, 448, 449, 463, 464, 497 | the 3.0 address layout (no port) |
| `exceptions/RequestFailureReason.java` | 144, 145, 154, 155, 161, 162 | the 3.0 failure code layout |

### Internode dialect: payloads

| File | Lines | What |
|---|---|---|
| `db/Mutation.java` | 395, 396, 398, 403 | the 3.0 / DSE 6.8 mutation versions |
| `db/CounterMutation.java` | 507, 508, 510, 515 | the same for counter mutations |
| `db/ReadCommand.java` | 1301, 1313, 1348, 1407 | the 3.0 read command layout |
| `db/ReadResponse.java` | 147, 151, 206, 224, 225, 287, 288, 323, 324, 329, 355, 356, 385, 386, 413, 414 | the 3.0 read response (no repaired-data digest) |
| `db/filter/ColumnFilter.java` | 989, 994, 1039, 1058 | the 3.0.14 fetch-all rule |
| `db/filter/DataLimits.java` | 1467 | DSE's data limits layout |
| `db/rows/UnfilteredSerializer.java` | 164, 299, 777 | the 3.0 row layout |
| `db/rows/UnfilteredRowIteratorSerializer.java` | 145 | the 3.0 partition layout |
| `db/partitions/PartitionUpdate.java` | 552 | the DSE 6.8 version |
| `service/reads/repair/BlockingPartitionRepair.java` | 195 | read-repair version array from the pre-4.0 version |
| `service/reads/range/RangeCommandIterator.java` | 191 | no endpoint grouping with DSE peers |

### Gossip

| File | Lines | What |
|---|---|---|
| `gms/Gossiper.java` | 787, 788, 816, 828, 1004, 1648, 1681, 1757, 1966, 1967, 2193 | DSE peers, DSE gossip ordinals, echo retries, delta answers to DSE |
| `gms/GossipDigestAck.java` | 48, 63, 69, 73, 84, 109 | DSE ordinals in the ack |
| `gms/GossipDigestAck2.java` | 46, 61, 64, 74, 91 | DSE ordinals in the ack2 |
| `gms/GossipDigestAckVerbHandler.java` | 106 | delta answers to DSE |
| `gms/EndpointState.java` | 539, 589, 592 | bounds guard on DSE ordinals |
| `gms/VersionedValue.java` | 340, 349 | `NET_VERSION` 12 published in the mode |

### Schema, authorization, indexes

| File | Lines | What |
|---|---|---|
| `schema/DefaultSchemaUpdateHandler.java` | 104, 368, 370, 388 | schema pulls answered with no schema, pushes ignored |
| `schema/IndexMetadata.java` | 198, 199, 203 | DSE Search index refused in the mode |
| `index/SecondaryIndexManager.java` | 1003, 1006, 1015 | DSE Search refused, unknown index classes as no-op in the mode |
| `index/NoopIndex.java` | 88, 89 | no-op index behaviour in the mode |
| `cql3/statements/schema/CreateIndexStatement.java` | 265 | custom index creation in the mode |
| `auth/CassandraAuthorizer.java` | 146, 306, 731 | the resource index, DSE's `MODIFY` form, `UNMASK`/`SELECT_MASKED` |

### Hints, batchlog, Paxos, commit log, node metadata

| File | Lines | What |
|---|---|---|
| `hints/HintsService.java` | 225 | conversion of DSE hints files at the dispatch start |
| `hints/HintsDispatcher.java` | 162 | waiting for DSE's acknowledgement |
| `batchlog/BatchlogManager.java` | 409, 788, 790, 791, 810 | replay of DSE's batches |
| `service/paxos/uncommitted/PaxosRows.java` | 154, 161, 162, 202, 205 | DSE's Paxos rows |
| `db/commitlog/CommitLog.java` | 325, 327 | replayed DSE segments moved aside |
| `nodes/CC4NodesFileReader.java` | 311 | DSE's node files left in place |
| `nodes/CC4UpgradeNodesPersistence.java` | 134, 164, 174, 183, 200, 207 | import of DSE's node metadata in the mode (since decision 3fc in `nodes/Dse6UpgradeNodesPersistence.java`, a file to delete above, and this file is unchanged) |
| `nodes/Nodes.java` | `nodesDirectoryImport()` (decision 3fc, after the numbers above) | the choice of the import: back to `new CC4UpgradeNodesPersistence()` |

### nodetool and JMX

| File | Lines | What |
|---|---|---|
| `net/MessagingServiceMBeanImpl.java` | 345, 348, 353, 355, 377, 394, 401, 410, 416, 423 | the attributes behind `nodetool compatstatus` |

## Supporting changes without a guard (review each for revert)

* `LocalStrategy` keyspaces DSE leaves in the schema (see "When"): `schema/Schema.java`,
  `schema/SchemaConstants.java`, `db/Keyspace.java`, `dht/BootStrapper.java`,
  `service/PendingRangeCalculatorService.java`, `repair/consistent/admin/SchemaArgsParser.java`.
* DSE resource names: `auth/Resources.java` (`tryFromName`).
* The setting and the tool's environment: `config/Config.java` (its javadoc said the internode behaviour comes "with
  the following stages", corrected 2026-10-07), `config/CassandraRelevantEnv.java` (`DSE_HOME`).
* Commit log, Paxos: `db/SystemKeyspace.java`, `db/commitlog/AbstractCommitLogSegmentManager.java`,
  `db/commitlog/CommitLogDescriptor.java`, `db/commitlog/CommitLogSegmentManagerCDC.java` (replayed DSE segments moved
  aside).
* Gossip: `gms/ApplicationState.java` (`X_11_PADDING` carries `DSE_GOSSIP_STATE`),
  `gms/GossipDigestAck2VerbHandler.java`, `gms/GossipDigestSynVerbHandler.java` (the recipient passed down for DSE
  ordinals).
* Hints: `hints/HintsCatalog.java`, `hints/HintsDescriptor.java` (DSE hints file names).
* Messaging: `net/FrameDecoder.java`, `net/InboundMessageHandler.java`, `net/OutboundMessageCallbacks.java`,
  `net/RequestCallbacks.java` (responses of pre-4.0 peers), `net/Verb.java` (`existsInPre40Dialect`, pre-4.0 verb
  ids), `net/MessagingServiceMBean.java`.
* Schema: `schema/MigrationCoordinator.java` (`exchangesSchemaWith`), `schema/SchemaKeyspace.java`
  (`createTableParamsFromRow` made public for the preflight).
* `service/pager/PagingState.java` (comment only), `tools/NodeProbe.java`, `tools/NodeTool.java` (`compatstatus`).

## Operator texts that name the runbook

The preflight tool cites "runbook section N, item/step/P" and `SECURITY.md section 1`, and the node's refusals point
to "the rollback procedure of the runbook" or "the DSE 6 upgrade runbook" (`grep -rn 'runbook' src/java`); they go
with the code. Two texts of the mode are outdated and can be corrected before removal: the startup WARN `Running in
internode_compatibility_mode DSE_6: … the internode behaviour of the mode is enabled by the following stages of the
upgrade support` (`DatabaseDescriptor.java:1882`), the javadoc of `Config.internode_compatibility_mode`, and the same
sentence in `conf/cassandra.yaml:2364-2365` and `conf/cassandra_latest.yaml:2270-2271` (`cassandra_latest.yaml` also
lacks the SAI-pin sentence of `cassandra.yaml`). The preflight's `SCHEME_PERMISSIONS` text names DSE's resources
`scheme/...` (`NodeInspector.java:554`); DSE calls them `authentication_schemes/<scheme>` (A21). Its remedies for
tiered storage and unloadable classes name `UnifiedCompactionStrategy`, not checked on DSE 6.8. *Done (2026-10-07,
stage 12b `3a9f4980b8`): all of these texts are corrected, and `cassandra_latest.yaml` has the SAI-pin sentence.*

## Addendum (2026-10-07): stage 12b code after `c0a51a67db`

From stage 12b `cbca6167c7` to `3a9f4980b8` (umbrella `05d24b6052`).
* New files: `net/DseTlsPorts.java`; tests `net/DseTlsPortsTest.java`, `locator/Ec2Snitches.java` (a test helper) and
  the in-JVM `distributed/test/Dse6InternodeTlsPortTest.java`.
* Existing tests extended: `tools/dsepreflight/DsePreflightTest.java`, `tools/dsepreflight/ClusterAggregateTest.java`,
  `service/Dse6StartupChecksTest.java`, `service/Dse6SaiVersionPinTest.java`, and the in-JVM
  `distributed/test/dsecompat/Dse6ModeSmokeTest.java` (it asserts the WARN of the mode).
* Guarded call sites: `net/InboundSockets.java` (`addBindings`: the TLS-only socket on `ssl_storage_port` for DSE 6
  nodes); `net/OutboundConnectionSettings.java` (`withLegacyPortIfNecessary`: the TLS port of a DSE node by its
  release; its caller's comment in `net/OutboundConnection.java` reworded); `service/StartupChecks.java`
  (`checkDse6Ec2NamingScheme`, in the list of default checks before `checkDatacenter`).
* Texts of the mode rewritten by the corrections above: the class javadoc of `config/InternodeCompatibilityMode.java`,
  the javadoc of `DatabaseDescriptor.isDse6CompatibilityMode`; in `conf/cassandra.yaml` and
  `conf/cassandra_latest.yaml`, the comment of `legacy_ssl_storage_port_enabled` (what `DSE_6` mode does with it)
  besides the comment of `internode_compatibility_mode`.
* Supporting changes without a guard: `net/DseDialectVersions.java` (`dse6MinorAndPatch`, DSE's build number, shared
  with `service/Dse6SaiVersionPin.java`), `locator/Ec2Snitch.java` (the accessor `usesLegacyNaming()`, revert or
  keep), the `EC2_NAMING` and `INTERNODE_TLS` checks of `tools/dsepreflight` (deleted with the tool).

## Addendum (2026-10-08): stage 14 code round 1 after `05d24b6052`

From stage 14 `9527f65cd4` to `c6d0c48cf1` (PR #43, umbrella `8d27131132`).
* Guarded call site: `db/MutationVerbHandler.java` (`forwardToLocalNodes`: the forwarder sends each target of a DSE 6
  coordinator's `FWD_TO` the message id listed for it, under `DseCompat.enabled()`).
* Supporting change without a guard: `net/ForwardingInfo.java` (`useSameMessageID`, restored from HCD 1.2; revert it
  with the call site, as CASSANDRA-18314 did).
* New tests: `db/MutationVerbHandlerForwardingTest.java`; the in-JVM `distributed/test/dsecompat/TwoDataCenters.java` (a
  helper) and `MixedModeMultiDcPaxosTest`, `MixedModeMultiDcReadRepairTest`, `MixedModeMultiDcEachQuorumTest`,
  `MixedModeMultiDcBatchlogCounterTest`. Existing tests extended: `net/ForwardingInfoTest.java`
  (`testUseSameMessageID`), `distributed/test/dsecompat/MixedModeForwardingTest.java`,
  `tools/dsepreflight/ClusterAggregateTest.java`.
* The preflight tool (deleted with it): in `tools/dsepreflight/ClusterAggregate.java` the aggregate's listing by data
  center, the `TOPOLOGY_MISMATCH` warning, `DUPLICATE_REPORT` by broadcast address and `UNREADABLE_REPORT` for a report
  with empty entries or a finding without a code or severity; in `tools/dsepreflight/DsePreflight.java` the text of
  `printAggregate` (the nodes by data center) and `dataCenterCounts` (the "Reports read" line by data center).

## Addendum (2026-10-16): stage 14's code follow-ups after `a6272758ebc`

From stage 14 `5bc6377a852` to `464fa04ba51` (fork PR #56, branch `dse-to-cc5-s14-followups`; merged into
`dse-to-cc5-s14-multidc` as `4c9234b27e3`, umbrella `310c0ae041c`).
* Comments only, no new call site: `net/InboundConnectionInitiator.java`, `net/DsePeers.java`,
  `net/DseDialectVersions.java`, `gms/DseEchoRetries.java` (DSE 6.9.26 completes its flagged first handshake message,
  and a plain one at 12, on the same socket; DSE 6.8.65 reconnects at 11); they go with the code they describe.
* The preflight tool (deleted with it): in `tools/dsepreflight/NodeInspector.java` the `INTERNODE_TLS` text (what is
  validated, pointing to the runbook's header and section 0), `DEFAULT_STORAGE_PORT` and the helper `cannotRead` that
  the `UNREADABLE_INPUT` findings of an unreadable input file, `nodes/local` and `nodes/peers` use; in
  `tools/dsepreflight/ClusterAggregate.java` the blocking aggregate finding `MIXED_STORAGE_PORTS` (the DSE nodes differ
  in `storage_port`), its reading of a port, and the reports left out of the internode comparisons (`upgrade_path` null,
  or `cassandra.yaml` not read).
* Existing tests: `tools/dsepreflight/ClusterAggregateTest.java` extended (`storagePortsMustAgree`),
  `tools/dsepreflight/DsePreflightTest.java` asserting the new texts; `net/DseHandshakeTest.java` with comments changed
  only.
* Operator texts: the two debug lines of `InboundConnectionInitiator` for a socket DSE gave up ("expected from a DSE 6
  node, which gives up … and reconnects at 11 on a new one", asserted by `DseHandshakeTest`) describe DSE 6.8.65 only
  (corrected on 2026-10-19, addendum below); `MIXED_STORAGE_PORTS`'s remedy cites "runbook section 3b, step 3", and the
  node report's `INTERNODE_TLS` "the runbook's header (its Validated and Not validated rows) and section 0"; on the
  stage 14 branch its `runbook_steps` label changed from `Section 3b, step 3 (internode TLS, not validated)` to `Section
  3b, step 3 (internode TLS)`, stage 12b's label.

## Addendum (2026-10-19): stage 14's second code round

Stage 14 `6f64f34cb5e` (fork PR #57, branch `dse-to-cc5-s14-followups2`; merged into `dse-to-cc5-s14-multidc` as
`b21129662f0`, umbrella `ae9f3927593`). No new call site and no new file.
* Operator texts: the two debug lines of `net/InboundConnectionInitiator.java` for a socket DSE gave up now say
  "expected from a DSE 6.8.65 node, which gives up … and reconnects at 11 on a new one"; the remedy of the aggregate's
  `INTERNODE_TLS` in `tools/dsepreflight/ClusterAggregate.java` gives the port each product dials with TLS by release.
* Comments only: `net/InboundSockets.java` (`addBindings`), `net/DseTlsPorts.java` (class javadoc),
  `tools/dsepreflight/ClusterAggregate.java` (`portNumber`); they go with the code they describe.
* Existing tests: `net/DseHandshakeTest.java` (the asserted debug texts, and two test races fixed: a counter read
  before the connection completed, a fake DSE node that closed an established socket),
  `tools/dsepreflight/ClusterAggregateTest.java` (the remedy text).

## Addendum (2026-12-04): decision 3fv, materialized views not supported

Line numbers of the integration branch's port of 3fv. The view code of DSE's hidden columns is gone (the rows above
trimmed); new call sites, removed with the mode:

| File | Lines | What |
|---|---|---|
| `cql3/statements/schema/CreateViewStatement.java` | 163, 164 | `CREATE MATERIALIZED VIEW` refused in a DSE mode (`DseUpgradeGuards.refuseMaterializedView`) |
| `service/DseUpgradeGuards.java` | 616 | `refuseMaterializedView`, counted as a schema change |
| `service/Dse6NonCoreTraces.java` | 191, 239, 480, 853, 969, 984, 1183, 1208 | the views as traces of the start checks of `DSE_6` and `DSE_5_1` (`addViewTraces`, `viewTrace`, the remedy and the group `Materialized views`) |
| `service/Dse6NonCoreTraces.java`, `service/CassandraDaemon.java` | 433; 305 | `verifyDse51BeforeSchemaLoad`: in `DSE_5_1`, the leftover view row, then the views of `system_schema.views` |
