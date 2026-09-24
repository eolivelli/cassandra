# What this repository already knows about DSE 6.x

Purpose: stop the collector from re-collecting facts we can read in this tree, and give
engineers the starting points for the port. Everything here was verified on 2026-09-23 on
`main-5.0` at `bd3b503745` and on `origin/hcd-1.2.3` (HCD 1.2, Cassandra 4.0 line).

## 1. How HCD 1.2 talks to DSE 6.8/6.9 (the model for our port)

HCD 1.2 is the only code we own that interoperates with DSE 6.x in a mixed cluster. It does
so **in the Cassandra 3.0.14 dialect (messaging version 11, `VERSION_3014`)**, which DSE emits
through its "OSS compatibility" serializer. Key facts, all on `origin/hcd-1.2.3`:

| Fact | Where |
|---|---|
| `minimum_version = VERSION_30 (10)`; `VERSION_3014 = 11`; `VERSION_40 = 12`; `VERSION_DSE_68 = 168` | `src/java/org/apache/cassandra/net/MessagingService.java:209-227` |
| `AcceptVersions` carries a third field `dse` (default 4, property `cassandra.dse.messaging.version`) that switches on the DSE detection paths | `net/AcceptVersions.java`, `MessagingService.java:209,227` |
| Outbound: if the peer's first reply carries a max version ≥ 256 it is DSE (DSE encodes its own versions as `N << 8`); HCD answers "use 3014" | `net/HandshakeProtocol.java:286-294` |
| Inbound: a DSE peer first tries `(255, 0, 4)`-style initiate, is refused on purpose, then retries with a pre-4.0 `(10,0,0)` initiate; HCD replies with the 3-message pre-4.0 handshake at 3014 (`Accept.respondPre40`) | `net/InboundConnectionInitiator.java:236-300, 340-370, 397-405` |
| Whole pre-4.0 message header codec (`serializePre40`, `deserializePre40`, params, `toPre40FailureResponse`) | `net/Message.java:340-1040` (≈50 version branches) |
| Verb id mapping for pre-4.0 peers: non-response verbs with id ≥ 38 are not sendable (mapped to `PING_REQ`, ignored by the peer); responses collapse to `INTERNAL_RSP`/`REQUEST_RSP` | `net/Verb.java:345-355` |
| Pre-4.0 branches in `ForwardingInfo`, `InetAddressAndPort`, `RequestFailureReason`, `CompressionParams`, `EndpointState`, `ReadResponse`, `MultiRangeReadResponse`, `DataLimits`, `ColumnFilter`, `PagingState`, `AbstractBounds`, `Mutation`, `CounterMutation` | `git grep -E "VERSION_3014|VERSION_30\b|< VERSION_40|pre40" origin/hcd-1.2.3 -- src/java` |
| `DataLimits.Kind` has DSE ordinals (DSE does not know `THRIFT_LIMIT`/`SUPER_COLUMN_COUNTING_LIMIT`) | `db/filter/DataLimits.java:119-160,1413-1465` (also present on `main-5.0`) |
| `PartitionUpdate` skips one extra `long` (`maxTimestamp`) when deserializing at `VERSION_DSE_68` | `db/partitions/PartitionUpdate.java:406-443` (also on `main-5.0:491-543`) |
| `EndpointState` note: "OSS 4.0 has ordinal 18 = STATUS_WITH_PORT but DSE's 18 is STORAGE_PORT_SSL" | `gms/EndpointState.java:334` |
| `-Dds.current_messaging_version=11` forces the whole node to speak 3014 (CNDB legacy); HCD-136 commit `c5e4e8b81e` explains the DSE negotiation | `config/CassandraRelevantProperties.java` `DS_CURRENT_MESSAGING_VERSION` |
| Commit log version `680` = DSE 6.8 commit log; mapped to messaging `VERSION_DSE_68` | `db/commitlog/CommitLogDescriptor.java:68,225,252` |
| Startup connectivity checker skips PING to DSE/3.x peers | `net/StartupClusterConnectivityChecker.java` |
| Test data: DSE 6.8 `system.local`/`peers` dumps, DSE commit log, DSE types-compat json | `test/data/legacy-metadata/dse-6.8/`, `test/data/udt/dse/commitlog/CommitLog-680-*.log`, `test/data/types-compatibility/dse-6.8-cndb.json.gz` |

Quote from the HCD-136 commit message (`c5e4e8b81e`): "CC4 can only communicate with DSE 6.8 on
messaging version VERSION_3014 … Using VERSION_30 (10) is also accepted, but hits the column
filter bug on system tables `select *` queries during startup."

## 2. What `main-5.0` still has

| Fact | Where |
|---|---|
| `minimum_version = VERSION_40`; `VERSION_30/3014` constants kept but deprecated; `VERSION_DSE_68 = 168` kept; `Version` enum includes `VERSION_DSE_68` | `net/MessagingService.java:216-301` |
| `HandshakeProtocol.Initiate.maybeDecode` returns `null` for pre-4.0 initiates ("5.0+ does not support pre40") | `net/HandshakeProtocol.java:150-160` |
| Only 6 pre-4.0 branches left in `HandshakeProtocol`, 2 in `Message`, none in the connection initiators | `git grep -c -E "< VERSION_40|pre40" main-5.0 -- src/java` |
| `EndpointState` deserialization tolerates pre-4.0 values (no port in addresses, no port in status), added by HCD-241 (`820a3c0ab0`) with `EndpointStateDeserializationEdgeCasesTest` | `gms/EndpointState.java:261-300,538-610` |
| `ApplicationState` has 30 ordinals: 21 real states (`STATUS`…`INDEX_STATUS`) + padding `X1..X10`; `X_11_PADDING` is where DSE stores `DSE_GOSSIP_STATE` | `gms/ApplicationState.java` |
| `StartupClusterConnectivityChecker` treats raw peer version ≥ 168 as DSE | `net/StartupClusterConnectivityChecker.java:214-215` |
| `Mutation`/`CounterMutation`/`Message` cache a serialized size for `VERSION_DSE_68` | `db/Mutation.java:411`, `db/CounterMutation.java:523`, `net/Message.java:1204,1249` |
| `MigrationCoordinator.shouldPullFromEndpoint` refuses peers whose `RELEASE_VERSION` does not start with our major, or whose messaging version differs from `current_version` (except `VERSION_50` while in a pre-5.0 storage compatibility mode) | `schema/MigrationCoordinator.java:356-400` |
| Schema push/pull: `SCHEMA_PULL_REQ` with `NoPayload`, reply is `Collection<Mutation>` from `SchemaKeyspace.convertSchemaToMutations()`; push is `SCHEMA_PUSH_REQ` with `Collection<Mutation>` | `schema/MigrationCoordinator.java:691,759`, `schema/SchemaPullVerbHandler.java`, `schema/SchemaPushVerbHandler.java` |
| Schema digest: `SchemaKeyspace.calculateSchemaDigest()`; there is no "alternative digest" for older peers any more | `schema/SchemaKeyspace.java:389` |
| `Gossiper.hasMajorVersion3OrUnknownNodes()` still gates new columns in `system_distributed` and tracing tables | `schema/SystemDistributedKeyspace.java:236`, `tracing/TraceKeyspace.java:130,157` |
| `StorageCompatibilityMode`: `CASSANDRA_4`, `HCD_1` (default), `UPGRADING`, `NONE`. `HCD_1` keeps sstables `nb`/`cc`, commit log/hints/batchlog at `VERSION_40`, no extended TTL | `utils/StorageCompatibilityMode.java`, `conf/cassandra.yaml` (`storage_compatibility_mode`) |
| SSTable readers: big `ma`+ (incl. DSE `me`), bti `aa`+ (incl. DSE `ba`/`bb`, encrypted index/metadata from `ba`) | `io/sstable/format/big/BigFormat.java:356`, `io/sstable/format/bti/BtiFormat.java:320-410` |
| Paxos variant is configurable (`paxos_variant`); v2 must not be used while any peer is pre-5.0 | `service/paxos/Paxos.java:228,1522`, `config/DatabaseDescriptor.java:1087` |
| Native protocol v3/v4/v5 (v6 beta); DSE_V1/V2 (0x41/0x42) rejected so drivers renegotiate | `transport/ProtocolVersion.java` |
| DSE custom indexes: creation refused (`CreateIndexStatement.DSE_INDEXES`); existing unknown index classes fail startup unless `-Dcassandra.index.unknown_custom_class.ignore=true` | `cql3/statements/schema/CreateIndexStatement.java:62-67,287`, `index/SecondaryIndexManager.java` |
| DSE compaction strategy class names recognised as unsupported; UCS accepts legacy `dse.unified_compaction.*` keys | `cql3/statements/schema/TableAttributes.java:59`, `db/compaction/unified/Controller.java` |
| `Encryptor` compressor (TDE data files) exists | `io/compress/Encryptor.java` |
| `EverywhereStrategy` exists (DSE internal keyspaces) | `locator/EverywhereStrategy.java` |
| DSE-only `cassandra.yaml` keys are rejected at startup (`Invalid yaml. Please remove properties`); `dse.yaml` is not read | `config/YamlConfigurationLoader.java:422-432` |
| In-JVM upgrade tests model only `4.0→4.1`, `4.0→5.0`, `4.1→5.0` | `test/distributed/org/apache/cassandra/distributed/upgrade/UpgradeTestBase.java:90-97` |

## 3. What we do **not** know (and the questionnaires ask)

* Whether DSE 6.9's `OSS_40` messaging version is real (usable 4.0 dialect) or a placeholder → `Q02`.
* The exact behaviour of DSE's outbound handshake attempts and retries towards an OSS peer → `Q02`.
* Field-level deviations of DSE's OSS-compat serializers from Apache 3.0.14 → `Q03`.
* How DSE reacts to a peer with `RELEASE_VERSION` `5.0.x`, to unknown gossip ordinals, and what it
  refuses in a mixed cluster (`ClusterVersionBarrier`) → `Q04`, `Q10`.
* DSE's schema digest algorithm and its schema push/pull rules towards OSS peers → `Q05`.
* Whether DSE 6.9 can read the bti `cc` files this tree writes in `HCD_1` mode (rollback) → `Q06`.
* DSE's streaming/repair/NodeSync behaviour towards OSS peers → `Q07`.
* DSE test infrastructure and how to obtain and run DSE 6.9 binaries for the lab → `Q11`.

## 4. Added after round 1 (2026-09-24)

| Fact | Where |
|---|---|
| HCD-241 gossip translation for pre-4.0 peers on `main-5.0`: outgoing `INTERNAL_ADDRESS_AND_PORT`→ordinals 7+17, `NATIVE_ADDRESS_AND_PORT`→15, `STATUS_WITH_PORT`→0, `DISK_USAGE`→21, `SSTABLE_VERSIONS`/`INDEX_STATUS` dropped, `RELEASE_VERSION` `-<sha>` suffix stripped; incoming 15/17/21 mapped back, 16/18/20 ignored | `gms/EndpointState.java:534-625`, test `gms/EndpointStateDeserializationEdgeCasesTest.java` |
| Our release version string comes from `version.properties` (`CassandraVersion`, e.g. `5.0.7.0`), git sha separate (`GitSHA`) | `utils/FBUtilities.java:460-470`, `build.xml:596-601` |
| CC4 node metadata files (`<metadata_directory>/nodes/local`, `nodes/peers`, msgpack via Jackson) are imported at first start; fields: host_id, data_center, rack, release_version, schema_version, tokens, native_transport_address_and_port, broadcast_address_and_port, listen_address_and_port, cluster_name, bootstrapped, truncated_at, partitioner (local); peer, preferred_ip, … (peers) | `nodes/CC4NodesFileReader.java`, tests `nodes/CC4NodesFileReaderTest.java`, `nodes/CC4UpgradeNodesPersistenceTest.java` |
| HCD 1.2 stores node metadata the same way (`nodes/Nodes.java`, `nodes/virtual/NodesSystemViews.java`) and its `NodesTest` loads a DSE 6.8 fixture `test/data/legacy-metadata/dse-6.8/nodes/{local,peers}` | `origin/hcd-1.2.3` |
| HCD 1.2 pre-4.0 handshake decoder: bits 8–15 requested version, 16–23 min, 24–31 max; DSE recognised when `max == cassandra.dse.messaging.version` (default 4) | `origin/hcd-1.2.3:net/HandshakeProtocol.java:158-200`, `net/InboundConnectionInitiator.java:236-300` |
| HCD 1.2 legacy parameter names: `FWD_TO`, `FWD_FRM`, `FAIL`, `FAIL_REASON`, `CAL_BAC`, `TraceSession`, `TraceType`, `TrackRepaired`, `TraceKeyspace`, `CUSTOM` | `origin/hcd-1.2.3:net/ParamType.java:45-66` |
| TDE building blocks present here: `io/compress/Encryptor.java`, `io/compress/EncryptionConfig.java`, `crypto/IKeyProviderFactory.java`, `crypto/LocalFileSystemKeyProviderFactory.java`, `security/EncryptionContext.java` | `src/java/org/apache/cassandra/{io/compress,crypto,security}` |
| `DataLimits.Kind` DSE ordinal remap exists on both branches (proof that DSE's OSS dialect is not byte-identical to Apache 3.0.14) | `db/filter/DataLimits.java:119-160` |
