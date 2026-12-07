# In-place upgrade feasibility: Cassandra 3.x / DSE → this fork (`main-5.0`)

Status: investigation complete for the "basics"; verdicts below are backed by code in this tree, the
`origin/hcd-1.2.3` branch, the Apache Cassandra 3.11.19 source, and DataStax public documentation.
Date: 2026-09-22. Tree inspected: `main-5.0` at `0df4e744c4` (`base.version` 5.0.7.0).

## 1. Executive summary

**Question.** Can a cluster running Cassandra 3.x, or DataStax Enterprise (DSE), be upgraded in place to
this fork (Apache Cassandra 5.0 based, DataStax/IBM "converged Cassandra", the code line shipped as
HCD 2.0), keeping data and configuration, with no service interruption and with a rollback option, and
without enabling any new 5.0 feature?

**Verdict.**

| Scenario | Rolling (no interruption) | Rollback | Feasible? |
|---|---|---|---|
| A. Single hop, OSS 3.0/3.11 or DSE 5.1 → `main-5.0` | **No.** Both sides refuse the internode handshake; a mixed 3.x/5.0 cluster cannot exist. | n/a | **Not feasible** |
| B. Single hop, DSE 6.8/6.9 → `main-5.0` | **No.** `main-5.0` carries DSE 6.8 *serializers* and gossip filters but has no DSE handshake path; the peer is rejected at connection time. | n/a | **Not feasible on this branch** (it is feasible on the HCD 1.2 line) |
| C. Two hops: source → HCD 1.2 (`origin/hcd-1.2.3`, Cassandra 4.0 line) → `main-5.0` | **Yes**, each hop is a standard rolling upgrade with the usual mixed-version restrictions. | Hop 1: restore-from-snapshot only. Hop 2: binary swap back is possible while `storage_compatibility_mode: HCD_1` is kept. | **Feasible; this is also the only path DataStax documents for HCD 2.0** |
| D. "Big bang": stop the whole cluster, swap all binaries 3.x → `main-5.0`, restart | Service interruption by construction. Data formats would load, but the path is untested by the project and skips the 3.x→4.0 UDT schema migration. | Restore-from-snapshot only | **Not acceptable** under the stated requirements |
| E. Modify this fork to accept 3.x peers | Would require re-introducing the pre-4.0 messaging layer removed in 5.0 (CASSANDRA-18314) plus DSE-specific wire dialects. Weeks of work, high risk, no rollback benefit. | – | **Not recommended** |

So the statement "you cannot jump from Cassandra 3 to Cassandra 5 safely" is correct **for a single hop**.
The safe answer is a two-hop in-place upgrade through the 4.0-based line (HCD 1.2), which exists in
this same repository as `origin/hcd-1.2.3`, or a Zero Downtime Migration (ZDM) to a new cluster.

Important clarification on "DSE is a fork of Cassandra 3": that is literally true only for **DSE 5.1**.
DSE 6.0–6.9 are marketed as "Cassandra 3.11 compatible" but their internals are a pre-4.0 fork with their
own sstable format (trie index, versions `aa`–`cc`), their own messaging numbering (values ≥ 256 on the
wire), and their own gossip payload. The uploaded report *DSE 6.9 vs Apache Cassandra 3.11* confirms this.
Both families are covered below; the verdict is the same, only the details differ.

## 2. Scope, assumptions, sources

* "In-place" = same hosts, same data directories, new binaries; a rewritten configuration file is allowed
  if documented; no new 5.0 feature is enabled (no new sstable format, no extended TTL, etc.).
* Sources considered: Apache Cassandra 3.11.19 (`apache/cassandra` tag, downloaded), DSE 5.1
  (3.11-based, sstables `mc`/`md`/`me`), DSE 6.8/6.9 (pre-4.0 internals, sstables `bti-ba`/`bb`).
  DSE source is not available on this machine; DSE facts come from DataStax docs and from the uploaded
  report generated from the `riptano/bdp` 6.9.27 source.
* Target: this tree, branch `main-5.0`. The product line is HCD 2.0 ("HCD 2.0 combines a full rebase
  to Apache Cassandra 5.0", HCD 2.0 release notes). The 4.0-based sibling line is HCD 1.x
  (`origin/hcd-1.2.3`, `base.version` 4.0.11.0).
* DataStax documents consulted:
  * https://docs.datastax.com/en/hyper-converged-database/2.0/migrate/dse-to-hcd-20.html
  * https://docs.datastax.com/en/hyper-converged-database/2.0/migrate/hcd-12-to-hcd-20.html
  * https://docs.datastax.com/en/hyper-converged-database/1.2/migrate/dse-68-to-hcd-12.html
  * https://docs.datastax.com/en/upgrading/datastax-enterprise/dse-51-to-68.html
  * https://docs.datastax.com/en/dse/6.9/planning/compatibility.html (sstable versions per DSE release)

## 3. The blocking gate: internode messaging

A rolling upgrade requires old and new nodes to exchange gossip, reads, writes, hints and schema over
the internode protocol while the cluster is mixed. This is where the direct path dies.

### 3.1 Version numbers

| Side | Messaging versions spoken | Where |
|---|---|---|
| Cassandra 3.11.19 | `VERSION_30 = 10`, `VERSION_3014 = 11` (current) | `src/java/org/apache/cassandra/net/MessagingService.java:97-99` (3.11 tree) |
| DSE 5.1 | 3.11 numbering (10/11) | DataStax docs: DSE 5.1 = Cassandra 3.11 + enhancements |
| DSE 6.8 / 6.9 | DSE numbering, advertised as values ≥ 256 (`N << 8`) with an OSS-compat serializer | uploaded report §4.3; `origin/hcd-1.2.3` `HandshakeProtocol.java:291-293` |
| `main-5.0` (this tree) | accepts `[VERSION_40 = 12 … VERSION_DS_20 = 110]`; also defines `VERSION_50 = 13`, `VERSION_DS_10/11/12 = 100/101/102`, `VERSION_DSE_68 = 168` | `src/java/org/apache/cassandra/net/MessagingService.java:266-301` |
| HCD 1.2 (`origin/hcd-1.2.3`) | `minimum_version = VERSION_30` (10), plus explicit DSE 6.x detection | `MessagingService.java:220`, `InboundConnectionInitiator.java:273-294` on that branch |

`main-5.0` sets `minimum_version = VERSION_40` (`MessagingService.java:278`). The change is the upstream
commit "Lift MessagingService.minimum_version to 40" (`4bbfd64fcd`, 2023-03-09, CASSANDRA-18314), which
also deleted every pre-4.0 branch from the serializers: there is no `VERSION_30`/`VERSION_3014` handling
left in `Mutation`, `PartitionUpdate`, `UnfilteredSerializer`, `SerializationHeader`, `ReadCommand`,
`CommitLogReader`, `HintsReader` (verified by grep; the only remaining special case is
`VERSION_DSE_68` in `PartitionUpdate.java:505` and `Mutation.java:411`).

### 3.2 What happens on the wire

* A 3.x/DSE 5.1 node connecting to a `main-5.0` node sends the legacy 3-message handshake with
  version 11 in bits 8–15. `HandshakeProtocol.Initiate.maybeDecode` (`net/HandshakeProtocol.java:150-160`)
  returns `null` for any pre-40 version ("5.0+ does not support pre40"), so the channel never completes
  the handshake and is closed on timeout.
* A `main-5.0` node connecting to a 3.x node sends the 4.0-style `Initiate` with `min = 12` in the
  legacy byte. The 3.x side reads it as the peer's version and throws
  `"Peer-used messaging version 12 is larger than max supported 11"`
  (`net/IncomingTcpConnection.java:152-153` in the 3.11 tree).
* If the handshake did get through, `InboundConnectionInitiator.java:346-353` logs
  `"peer … only supports messaging versions lower (11) than this node supports (12)"` and closes;
  the outbound side returns `Result.incompatible` (`OutboundConnectionInitiator.java:358-360`).
* DSE 6.8/6.9 peers: the HCD 1.2 branch recognises the ≥ 256 DSE version in the handshake and answers
  with the pre-40 `Accept` at version 10 (`origin/hcd-1.2.3` `InboundConnectionInitiator.java:273-294`,
  commits `9dfc32e32c`/`823959b292` "HCD-136 – DSE 6.8 to CC4 internode transport compatibility").
  `main-5.0` does **not** have that code: grep for `dse`, `256`, `3014` in `net/` finds only the
  `VERSION_DSE_68` constant and the startup connectivity checker. HCD-241 (`820a3c0ab0`, 2026-04-23,
  "DSE 6.8/9 upgradeability") on `main-5.0` only adds gossip-state translation for `version < VERSION_40`
  (`gms/EndpointState.java`) and logging; without a handshake path that translation is never reached.

Consequence: during a rolling upgrade every upgraded node is DOWN from the point of view of every
non-upgraded node and vice versa. Gossip, schema, hints, coordinated reads/writes across the two groups
all fail, so any consistency level that needs replicas on both sides fails. That is a service
interruption, not a rolling upgrade.

### 3.3 Corroborating evidence in this tree

* In-JVM upgrade tests only model `4.0 → 4.1`, `4.0 → 5.0`, `4.1 → 5.0`
  (`test/distributed/org/apache/cassandra/distributed/upgrade/UpgradeTestBase.java:90-97`). The HCD 1.2
  branch still defines 2.2, 3.0, 3.11 and 4.0 as upgrade sources in the same file.
* `StartupClusterConnectivityChecker.java:214-218` skips PING for peers `< VERSION_40` or DSE, which is
  written for the HCD 1.x line and is dead in practice here.
* `Gossiper.hasMajorVersion3OrUnknownNodes()` (`gms/Gossiper.java:2734`) still exists, inherited from 4.x.
* `MessagingService.Version` marks `VERSION_30`/`VERSION_3014` as `@Deprecated(since = "5.0")` with
  "See CASSANDRA-18314".

## 4. The other gates (what would matter if messaging were not blocking)

These matter for the multi-hop plan and for the second hop's rollback story.

### 4.1 SSTable formats

| Writer | Big format | BTI (trie) format | Readable by `main-5.0`? |
|---|---|---|---|
| Cassandra 3.0/3.11 | `ma`–`me` | – | **Yes.** `BigFormat.BigVersion.earliest_supported_version = "ma"` (`io/sstable/format/big/BigFormat.java:357`), `isCompatible()` at line 556. |
| DSE 5.1 | `mc` (5.1.0–5.1.16), `md` (5.1.17–5.1.20), `me` (5.1.21+) | – | **Yes** (same rule). |
| DSE 6.0 | – | `aa`, `ac`, `ad` | **Yes.** `BtiVersion.earliest_supported_version = "aa"` (`bti/BtiFormat.java:320`), version history documented at lines 322–340. |
| DSE 6.8 / 6.9 | – | `ba`, `bb` | **Yes.** `indicesAreEncrypted`/`metadataIsEncrypted` handled from `ba` (`BtiFormat.java:403-404`). |
| HCD 1.2 | `nb` | `cc` (default `cassandra.trie_index_format_version`) | **Yes.** |
| `main-5.0` in `HCD_1` mode | `nb` (`BigFormat.java:356`) | `cc` (`CassandraRelevantProperties.java:1119`) | – |
| `main-5.0` in `NONE` mode | `oa` | `da` | – |

Rollback readers:

* Cassandra 3.11 / DSE 5.1 read `jb`–`me` only (`BigFormat.java:113-114` in the 3.11 tree; `isCompatible`
  requires first letter ≤ `m`). They cannot read `nb`, `cc` or `da`, and their startup check
  `checkSSTablesFormat` (3.11 `StartupChecks.java:365-403`) refuses to start on "Detected unreadable
  sstables". Because the system keyspace is flushed on every start, **a node that has started once on a
  4.x/5.x binary can no longer be started on a 3.x binary without restoring its snapshot.**
* DSE 6.9 reads `aa`–`cc` (uploaded report §2.2) but big format only up to `me`. `main-5.0` in
  `HCD_1` mode with `sstable.selected_format: bti` writes `cc`, so a format-level rollback
  DSE 6.9 ← `main-5.0` is conceivable, but it is not documented by DataStax and not reachable anyway
  (see §3).
* HCD 1.2 reads `nb` and `cc`, which is exactly what `main-5.0` writes in `HCD_1` mode. This is what
  makes hop 2 reversible.

Frozen tuple/UDT semantics: `BtiVersion.hasImplicitlyFrozenTuples` (`BtiFormat.java:400`) treats all
DSE versions before `cc` as implicitly frozen. DataStax requires passing through **DSE 6.8.35** exactly
when UDT/tuple data exists (dse-68-to-hcd-12 guide: "You must upgrade to DSE 6.8.35 first to avoid loss
of UDT and tuple data"). On the 3.x side, the 4.0 line repairs 3.0-written sstable headers with non-frozen UDTs at
startup (`SSTableHeaderFix.fixNonFrozenUDTIfUpgradeFrom30()`, invoked from `CassandraDaemon` on
`origin/hcd-1.2.3`). `main-5.0` keeps the `SSTableHeaderFix` class but no longer invokes it at startup
(`NEWS.txt:27-28`, CASSANDRA-18504: "Removed UDT type migration logic for 3.6+ clusters upgrading to
4.0"). A direct 3.x → 5.0 jump would skip that repair.

### 4.2 Commit log, hints, batchlog

* Commit log header parsing accepts `VERSION_30 = 6` and later (`db/commitlog/CommitLogDescriptor.java:68-83`,
  `177-181`), and maps it to messaging `VERSION_30` for replay. But the mutation deserializers no longer
  branch on pre-4.0 versions (§3.1), so a 3.x segment would be decoded with 4.0+ layout rules. Do not
  rely on replaying 3.x commit logs: `nodetool drain` before stopping is mandatory (DataStax says the same).
* Hints: `hints/HintsDescriptor.java:76-83` and `171-173` still map hint version 1 to `VERSION_30`; same
  caveat, plus hints for down peers cannot be delivered across the version gap. Ensure no pending hints
  before upgrading a node.
* Batchlog rows carry a `version` column (`batchlog/BatchlogManager.java:265-338`); replay of 3.x-written
  batches has the same problem. Let `system.batches` drain first.
* In `HCD_1` mode, `main-5.0` writes commit log, hints and batchlog with `VERSION_40`
  (`utils/StorageCompatibilityMode.java:96-108`), which HCD 1.2 can read: good for hop-2 rollback.

### 4.3 Gossip

* Ordinals are compatible by design: 3.11's padding slots `X1..X3` occupy the ordinals that 4.0+ use for
  `INTERNAL_ADDRESS_AND_PORT`, `NATIVE_ADDRESS_AND_PORT`, `STATUS_WITH_PORT`, and `SSTABLE_VERSIONS` sits
  at the same ordinal on both sides (`gms/ApplicationState.java` in both trees). DSE puts
  `DSE_GOSSIP_STATE` in the `X_11_PADDING` slot (uploaded report §5.1), which this tree keeps as padding,
  so the value is carried but ignored.
* `StorageService.updateNetVersion` (`service/StorageService.java:2957-2966`) records the peer's
  `NET_VERSION` gossip value; DSE 6.8 advertises ≥ 168, which is how `VERSION_DSE_68` serialization would
  be selected. Again moot on `main-5.0` without a handshake.
* DSE's `GossipDigestSyn` carries `clusterId` and `partitioner` (report §5.2); this tree's
  `gms/GossipDigestSyn.java:38-97` has the same two fields, so the SYN wire format matches DSE 6.x.

### 4.4 Schema and system keyspaces

* `system_schema` rows written by 3.x load with defaults for missing columns
  (`schema/SchemaKeyspace.java:1200-1212`, `1325`, `1584`: `additional_write_policy`, `cdc`,
  `allow_auto_snapshot`, `incremental_backups`, dropped-column `kind`, `read_repair`). Columns that 3.x
  has and 5.0 removed (`read_repair_chance`, `dclocal_read_repair_chance`, …) are ignored. The schema
  tables also define DSE's `nodesync` column (`SchemaKeyspace.java:147,181,268,305`).
* **COMPACT STORAGE / super-column tables block startup.** `schema/TableMetadata.java:87-101` keeps the
  `DENSE`/`SUPER`/missing-`COMPOUND` flags only to fail startup on tables that were not converted with
  `ALTER TABLE … DROP COMPACT STORAGE` on the old version. `drop_compact_storage_enabled` defaults to
  `false` here (`conf/cassandra.yaml:2000`) and `StartupChecks.java:917-942` warns against using it, so
  the conversion must be done on the 3.x/DSE side before the first hop.
* Legacy auth tables (`users`, `credentials`, `permissions`) must be gone
  (`StartupChecks.checkLegacyAuthTables`, lines 763-820). 3.x/DSE 5.1 already use the role-based tables.
* `EverywhereStrategy` (used by `dse_system` and other DSE-internal keyspaces) exists in this tree
  (`locator/EverywhereStrategy.java`), so those keyspaces load.
* DSE Search custom indexes: `CreateIndexStatement.java:108-122` refuses to *create* them. Existing ones
  are instantiated at keyspace open by `SecondaryIndexManager.createInstance` (`index/SecondaryIndexManager.java:968-995`):
  the class is not found, startup fails unless `-Dcassandra.index.unknown_custom_class.ignore=true`
  turns them into `NoopIndex`. They must be dropped before migrating (DataStax: "HCD doesn't support any
  DSE advanced workloads").
* DSE transparent data encryption: the `Encryptor` compressor exists here
  (`io/compress/Encryptor.java`, options `cipher_algorithm`, `secret_key_strength`,
  `secret_key_provider_factory_class`), and BTI `ba`+ encrypted index/metadata files are readable
  (`BtiFormat.java:403-404`). Key provider configuration (local key files, KMIP) must be verified on a
  lab cluster; DSE-only compaction classes (tiered storage) and DSE Graph/DSEFS/Advanced Replication
  keyspaces have no counterpart here.
* Scripted (JavaScript) UDFs are not supported; broken functions are loaded as
  `UDFunction.createBrokenFunction` (`cql3/functions/UDFunction.java:263`). `user_defined_functions_enabled`
  and `materialized_views_enabled` default to `false` here (`conf/cassandra.yaml:1762,1992`); existing
  MVs keep working, creation is what the flag gates.
* Local system tables: `db/SystemKeyspaceMigrator41.java` migrates `peers`→`peers_v2`,
  `peer_events`→`peer_events_v2`, `transferred_ranges`, `available_ranges`, `sstable_activity`,
  `compaction_history` (lines 62-70), i.e. the 4.0 layout changes are still handled.
  `SystemKeyspace.snapshotOnVersionChange` (`db/SystemKeyspace.java:1639-1660`) snapshots the local
  system keyspaces automatically on the first start after a version change.
* Startup refuses a changed cluster name (`SystemKeyspace.checkHealth`, line 972), datacenter or rack
  (`StartupChecks.java:690-760`; DataStax's DSE→HCD guide adds `-Dcassandra.ignore_dc=true`), and a changed
  `num_tokens` (default here is 16, `conf/cassandra.yaml:42`; it must be set to the source cluster's value).

### 4.5 Configuration files

* `cassandra.yaml` from 3.11/DSE 5.1 is **rejected as-is**. `YamlConfigurationLoader.PropertiesChecker.check()`
  (`config/YamlConfigurationLoader.java:422-432`) throws
  `Invalid yaml. Please remove properties [...]` for any unknown key. Comparing `Config.java` of both
  trees: 98 old names are still accepted through `@Replaces` (all the `_in_ms`/`_in_mb` renames), and
  these 20 3.11 keys are not accepted at all:
  `commitlog_periodic_queue_size`, `commitlog_sync_batch_window_in_ms`, `concurrent_replicates`,
  `index_interval`, `native_transport_max_negotiable_protocol_version`, `request_scheduler`,
  `request_scheduler_id`, `request_scheduler_options`, `rpc_listen_backlog`, `rpc_max_threads`,
  `rpc_min_threads`, `rpc_port`, `rpc_recv_buff_size_in_bytes`, `rpc_send_buff_size_in_bytes`,
  `rpc_server_type`, `start_rpc`, `streaming_socket_timeout_in_ms`, `thrift_framed_transport_size_in_mb`,
  `thrift_max_message_length_in_mb`, `thrift_prepared_statements_cache_size_mb`.
* `dse.yaml` is not read by anything in this tree. DSE authenticator/authorizer/role manager class names
  (`com.datastax.bdp.cassandra.auth.*`) do not exist here (the only mention is a Javadoc comment in
  `auth/IAuthenticator.java:62`); the yaml must name `PasswordAuthenticator`, `CassandraAuthorizer`,
  `CassandraRoleManager` (DSE "internal" scheme data in `system_auth` is compatible; LDAP/Kerberos
  schemes are not available).
* Defaults that differ and must be set explicitly for an in-place start: data/commitlog/hints/saved
  caches/metadata directories are commented out (`conf/cassandra.yaml:97,395-413,616`), `num_tokens: 16`,
  `authenticator: AllowAllAuthenticator`, `storage_compatibility_mode: HCD_1` (line 2347, documented at
  2322-2346), sstable format `bti` (`StartupChecks.java:838` warns if not bti).
* JVM options moved from `jvm.options` (3.x) to `jvm-server.options` + `jvm11-server.options` /
  `jvm17-server.options`. Java: 3.11 and DSE 5.1 run on Java 8; this tree supports 11/17/22
  (`build.xml` `java.supported`; project rule: build with 17). HCD 1.2 runs on Java 11.

### 4.6 Client protocol

`transport/ProtocolVersion.java:42-47,66-70` supports v3, v4, v5 (v6 beta). DSE-only protocol versions
65/66 (`DSE_V1/V2`) are rejected silently (line 118-122) so drivers renegotiate down to v4. DSE-only
drivers are end-of-life per DataStax; applications should be on a current OSS driver with an explicit
protocol version pinned during the upgrade.

## 5. The workable path: two rolling hops via HCD 1.2

This is exactly what DataStax documents for HCD 2.0 ("Migrate from DataStax Enterprise (DSE) to HCD 2.0",
table "In-place migration"): DSE 6.8/6.9 → HCD 1.2 → HCD 2.0, and DSE 5.1 → HCD 1.2 → HCD 2.0. The same
guide says: "DataStax strongly recommends using the Zero Downtime Migration (ZDM) tools … Only perform an
in-place migration if you cannot use the ZDM tools."

### Hop 1: Cassandra 3.11 / DSE 5.1 / DSE 6.8 / DSE 6.9 → HCD 1.2 (`origin/hcd-1.2.3`)

Why it works: HCD 1.2 is the 4.0 line, `minimum_version = VERSION_30`, keeps the legacy 3-message
handshake ("pre40" code in `HandshakeProtocol.java`), detects DSE 6.x handshakes (HCD-136), translates
gossip states for "C* <4.0 and dse-6.x legacy peers", reads big `ma`+ and trie `aa`+, and still has
`SystemKeyspaceMigrator40`, and runs `SSTableHeaderFix.fixNonFrozenUDTIfUpgradeFrom30()` at startup
(`CassandraDaemon.java:295` on that branch). Upstream 4.0 documents 3.0.13+/3.11.0+ as supported sources
(`NEWS.txt:718`).

Preconditions (from the DataStax DSE 5.1→6.8 and DSE→HCD 1.2 guides, matched by code above):
1. Latest patch of the source (DSE 5.1.x latest; for DSE 6.8.0–6.8.34 with UDT/tuple data, go through
   6.8.35 and run `nodetool upgradesstables -a` + `sstablescrub --fix` there).
2. `nodetool upgradesstables -a` on every node so all sstables are `me` (DSE 5.1) or `bb` (DSE 6.8/6.9).
3. `ALTER TABLE … DROP COMPACT STORAGE` on every non-system compact table; drop DSE Search indexes,
   DSE Graph/Analytics/DSEFS/Advanced Replication/tiered storage usage; remove triggers.
4. Consistent schema; repairs done and then disabled; no bootstrap/decommission, no DDL, no security
   changes during the mixed period; finish within `gc_grace_seconds`.
5. Drivers on a mutually compatible version with a pinned protocol version (v4).
6. Snapshot every node (`nodetool snapshot`), back up config, `nodetool drain`, stop, install, write a
   new `cassandra.yaml` (directories, `num_tokens`, cluster name, snitch/DC names, auth classes), start
   with Java 11 (Java 8 stays installed for the not-yet-upgraded DSE 5.1 nodes).
7. After the last node: `nodetool upgradesstables -a` everywhere, then re-enable repairs.

Rollback of hop 1: only by restoring the node's pre-upgrade snapshot and restarting the old binary
(the old binary cannot read `nb`/`cc` sstables, §4.1). Writes accepted by the node while upgraded are
recovered from the other replicas (hints and repair) once it is back on the old version. DataStax does not
document any other rollback for in-place DSE upgrades; ZDM is the only "seamless rollback" option.

### Hop 2: HCD 1.2 → `main-5.0`

Why it works: `main-5.0` accepts messaging `[12 … 110]`, reads `nb`/`cc`, and its default
`storage_compatibility_mode: HCD_1` keeps every on-disk artefact at the 4.x level: sstables `nb`/`cc`,
commit log/hints/batchlog at `VERSION_40`, schema `memtable` column in the CC4 format
(`utils/StorageCompatibilityMode.java:39-48`), no extended TTL. The documented sequence
(`conf/cassandra.yaml:2338-2346`) is: rolling upgrade with `HCD_1`, later rolling restart with
`UPGRADING`, later `NONE`.

Rollback of hop 2: while all nodes stay in `HCD_1` mode and no 5.0-only feature is enabled, an upgraded
node can be stopped and restarted on the HCD 1.2 binary: every file it produced is readable by 4.x and
the messaging version it used is within HCD 1.2's range. This is a code-level conclusion, not a
DataStax-documented procedure; it must be rehearsed on a lab cluster. Once any node has run in
`UPGRADING`/`NONE` mode (sstables `oa`/`da`, 2106 deletion times) rollback is again snapshot-only. The
HCD 2.0 documentation menu lists an `sstabledowngrade` tool, but no such tool exists in this tree
(`bin/` has `sstableupgrade` only).

Configuration for hop 2: HCD 1.2's `cassandra.yaml` is syntactically accepted but must be reviewed for
renamed keys (DataStax lists `tracetype_query_ttl`, `denylist_*`, …; the `@Replaces` table in
`config/Config.java` covers the `_in_ms`-style renames automatically). Keep Java 11 during the mixed
period; Java 17 can be adopted after.

### Optional three-hop variant

DSE 5.1 → DSE 6.8 (latest, via 6.8.35 if UDT/tuple data) → HCD 1.2 → `main-5.0`. Only useful to stay on
Java 8 for the first hop or to use DataStax-supported DSE tooling for the 5.1 conversion. Each extra hop
adds a full `upgradesstables` cycle and a snapshot-only rollback window.

## 6. Why not make the direct path work in this fork

Making `main-5.0` interoperate with 3.x/DSE 5.1 peers would mean re-adding what CASSANDRA-18314 and the
4.0→5.0 rebase removed: the legacy handshake and framing, `VERSION_30`/`VERSION_3014` branches in every
versioned serializer (mutations, read commands and responses, paxos, schema push/pull, hints, gossip
digests, repair messages), the 3.x `MigrationRequest` schema exchange, and the 3.x-specific gossip value
formats; then the same for DSE 5.1's own dialect, whose source is not available here. Even upstream 4.0,
which had all of that, forbade streaming (bootstrap, repair, rebuild) between 3.x and 4.0 nodes. The
result would still not give a rollback path (3.x cannot read anything a 5.0 node writes) and would be
exercised by no existing test. The two-hop path costs one extra rolling restart cycle and is already
maintained and documented. Recommendation: do not build the direct path.

## 7. Open items to verify on a lab cluster before committing to the plan

1. Hop 1 with the actual DSE 5.1 patch in use: DSE 5.1 messaging value on the wire (expected 10/11),
   gossip `DSE_GOSSIP_STATE` size, and `system_auth` contents with DSE Unified Authentication.
2. TDE tables: key provider configuration under this tree's `Encryptor` (local key file vs KMIP).
3. `EverywhereStrategy` keyspaces after all DSE nodes are gone (they remain valid; consider converting
   to `NetworkTopologyStrategy`).
4. Hop-2 rollback rehearsal (stop a `main-5.0` node in `HCD_1` mode, restart it on HCD 1.2) including a
   schema change made while mixed.
5. Driver behaviour with protocol pinned to v4 across all three versions.
6. Storage port must stay at 7000 for an online upgrade (DataStax restriction for HCD in-place guides).

## 8. Evidence index

Code, `main-5.0` (this tree):
* `src/java/org/apache/cassandra/net/MessagingService.java:210-301` version enum, `minimum_version`, accept ranges
* `src/java/org/apache/cassandra/net/HandshakeProtocol.java:100-175` `Initiate` encode/decode, pre-40 rejection
* `src/java/org/apache/cassandra/net/InboundConnectionInitiator.java:328-361`, `OutboundConnectionInitiator.java:330-372`
* `src/java/org/apache/cassandra/net/StartupClusterConnectivityChecker.java:210-218`
* `src/java/org/apache/cassandra/gms/ApplicationState.java`, `gms/Gossiper.java:2734-2775`, `gms/GossipDigestSyn.java`
* `src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java:356-420,556-565`
* `src/java/org/apache/cassandra/io/sstable/format/bti/BtiFormat.java:309-410,527-536`
* `src/java/org/apache/cassandra/utils/StorageCompatibilityMode.java`, `conf/cassandra.yaml:2322-2347`
* `src/java/org/apache/cassandra/db/commitlog/CommitLogDescriptor.java:57-110,170-200,240-295`
* `src/java/org/apache/cassandra/hints/HintsDescriptor.java:67-200`, `batchlog/BatchlogManager.java:160-190,265-340`
* `src/java/org/apache/cassandra/schema/SchemaKeyspace.java:1080-1590`, `schema/TableMetadata.java:80-115`
* `src/java/org/apache/cassandra/service/StartupChecks.java:549-660,664-760,763-860,917-945`
* `src/java/org/apache/cassandra/db/SystemKeyspaceMigrator41.java`, `db/SystemKeyspace.java:946-975,1639-1700`
* `src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:120-150,320-432`, `config/Config.java` (`@Replaces`)
* `src/java/org/apache/cassandra/index/SecondaryIndexManager.java:968-1000`, `config/CassandraRelevantProperties.java:527,1119`
* `src/java/org/apache/cassandra/cql3/statements/schema/CreateIndexStatement.java:108-122`
* `src/java/org/apache/cassandra/transport/ProtocolVersion.java:42-47,66-70,102-125`
* `test/distributed/org/apache/cassandra/distributed/upgrade/UpgradeTestBase.java:90-101`
* commits `4bbfd64fcd` (minimum_version to 40), `c5e4e8b81e` (HCD-136), `820a3c0ab0` (HCD-241)

Code, `origin/hcd-1.2.3` (HCD 1.2):
* `MessagingService.java:213-227` (`minimum_version = VERSION_30`, `VERSION_DSE_68`)
* `HandshakeProtocol.java` (pre40 handshake kept; DSE `>= 256` detection at 291-293)
* `InboundConnectionInitiator.java:265-300` (DSE accept path), `db/SystemKeyspaceMigrator40.java`
* `io/sstable/format/trieindex/TrieIndexFormat.java:299-306` (`aa`.., default `cc`), `big/BigFormat.java:199-200` (`ma`..`nb`)

Code, Apache Cassandra 3.11.19 (scratch copy):
* `net/MessagingService.java:93-99`, `net/IncomingTcpConnection.java:144-170`, `net/OutboundTcpConnection.java:455-510`
* `io/sstable/format/big/BigFormat.java:113-114`, `service/StartupChecks.java:365-403`, `gms/ApplicationState.java`
