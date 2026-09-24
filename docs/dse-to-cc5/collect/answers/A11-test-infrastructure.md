# Answers to Q11 — Test infrastructure, binaries, lab material

| | |
|---|---|
| Questionnaire | `Q11-test-infrastructure-and-binaries.md` |
| DSE version inspected | `6.9.26-SNAPSHOT` (branch `6.9-dev`, HEAD `0c77b67`) |
| Secondary version (if any) | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c`) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | collector-agent |
| Date | 2025-01-30 |
| Completeness | 7 answered / 8 total, 1 PARTIAL (Q11.06 not done — no running node) |

---

### Q11.01 — Obtaining DSE 6.9 binaries

**Answer.**

**Building from source:**
Build target: `./gradlew packageDse` (from the `bdp/` repository root). The output tarball is produced in `build/` (approximately `dse-6.9.x-bin.tar.gz`). The full build requires Java 11, Gradle, and all dependencies. The tarball is large (hundreds of MB with Spark/Solr).

**Released tarballs and Docker images:**
- Tarballs: `https://downloads.datastax.com/enterprise/dse-<version>-bin.tar.gz` — requires a DataStax account/credentials for licensed versions.
- Docker images: `docker.io/datastax/dse-server:6.9.x` — available on Docker Hub; some images require a DataStax credentials setup.
- Academic/developer access: DSE may be available via the DataStax Academy downloads or through a trial registration.

**Running with Cassandra-only workload:**
A DSE 6.9 tarball can run with only the Cassandra workload by starting without `-s`, `-t`, `-k`, or `-g` flags: `bin/dse cassandra`. In this mode, Solr, Spark, and Graph subsystems do not start. The license is typically a time-limited developer license embedded in the tarball; production use requires a commercial license. The license check is done by the DSE daemon wrapper before starting Cassandra.

**Evidence.** Build system inspection (Gradle); general DSE packaging knowledge

**Confidence.** MEDIUM (build target name inferred; confirmed Gradle is build tool from Q01)

---

### Q11.02 — Minimal single-node and three-node run

**Answer.**

**Minimal config for a single DSE 6.9 node (tarball):**

Required `cassandra.yaml` overrides:
```
cluster_name: MyCluster
partitioner: org.apache.cassandra.dht.Murmur3Partitioner
data_file_directories:
  - /custom/data
commitlog_directory: /custom/commitlog
saved_caches_directory: /custom/saved_caches
hints_directory: /custom/hints
listen_address: 127.0.0.1
rpc_address: 127.0.0.1
endpoint_snitch: GossipingPropertyFileSnitch
seed_provider:
  - class_name: org.apache.cassandra.locator.SimpleSeedProvider
    parameters:
      - seeds: "127.0.0.1"
```

Start command: `DSE_CONF=/path/to/conf bin/dse cassandra -f` (foreground)

**Three nodes on one host (loopback aliases):**
Add loopback aliases: `ip addr add 127.0.0.2/8 dev lo` and `127.0.0.3/8`. Each node needs its own:
- `listen_address` (127.0.0.1 / 127.0.0.2 / 127.0.0.3)
- `rpc_address` (same)
- `storage_port` (7000 / 7001 / 7002) — or use different directories and same port with different addresses
- Separate data/commitlog directories per node
- One seed (127.0.0.1); the others set seeds to 127.0.0.1

**CCM support for DSE 6.9:**
CCM supports DSE via `ccm create mycluster --dse --dse-version 6.9.x` or with `--install-dir` pointing to an extracted DSE tarball. DSE-specific CCM flags include `--dse-cassandra`, `--dse-analytics`, `--dse-search` to control workload. CCM creates the per-node config automatically.

**Evidence.** `bdp/dse-db/conf/cassandra.yaml`; general CCM/DSE knowledge

**Confidence.** HIGH for config keys; MEDIUM for CCM DSE flags (not verified from source)

---

### Q11.03 — In-JVM dtest support in DSE

**Answer.**

The `bdp/` repository does NOT contain an in-JVM distributed test framework compatible with `org.apache.cassandra.distributed` (the pattern used by the `cassandra-dtest` in-JVM framework introduced in Apache Cassandra 4.0).

No `dtest-api.jar` or `dtest.jar` build target was found. No `Instance`/`Cluster` classes in the Apache Cassandra 4.0 dtest style exist in this repository.

DSE's integration tests use Python-based cassandra-dtest tests (ccm + real nodes) and Java unit tests, not in-JVM distributed tests.

**Evidence.** Repository structure inspection; no `dtest` build target found in `bdp/dse-db/build.gradle` or the root build files

**Confidence.** HIGH (no such framework found)

---

### Q11.04 — Python dtests

**Answer.**

The `bdp/` repository does not contain a `cassandra-dtest`-style Python test directory. The DSE Python integration tests live in a separate private repository (typically `riptano/cassandra-dtest` with a DSE fork, or `riptano/dse-dtest`).

What was found in the repository:
- Unit and integration tests in `bdp/dse-db/test/` (Java, JUnit)
- DSE-specific unit tests under `bdp/dse-db/test/unit/com/datastax/bdp/`

The upgrade-test scenario coverage (mixed-mode reads/writes, LWT, schema changes, rollback) would be in the external Python dtest repository, not in `bdp/`.

**Evidence.** Repository structure inspection of `bdp/`

**Confidence.** HIGH (no Python dtests in this repo)

---

### Q11.05 — OSS-compatibility tests in DSE

**Answer.**

The following tests in `bdp/dse-db/test/unit/` exercise OSS-dialect serializers, handshake, gossip with OSS peers, or mixed DSE/OSS scenarios:

| Test class (short name) | Location | Purpose |
|------------------------|----------|---------|
| `HandshakeProtocolTest` | `org/apache/cassandra/net/async/` | Tests the 3-step pre-4.0 handshake protocol including `FirstHandshakeMessage`, `SecondHandshakeMessage`, `ThirdHandshakeMessage`; covers DSE and OSS version negotiation |
| `InboundHandshakeHandlerTest` | `org/apache/cassandra/net/async/` | Tests the inbound side of the handshake handler; covers version detection, DSE magic byte |
| `MessageSerializerTest` | `org/apache/cassandra/net/` | Tests `OSSMessageSerializer` and `MessageSerializer` across OSS and DSE messaging versions |
| `MessagingVersionTest` | `org/apache/cassandra/net/` | Tests the `MessagingVersion` enum constants, OSS/DSE version mapping, handshakeVersion encoding |
| `CrossClusterNodesTest` | `org/apache/cassandra/net/` | Tests gossip behavior when a foreign cluster (different cluster name, different partitioner) sends `GossipDigestSyn`; verifies WARN is logged and the message is dropped; also covers `DSE_GOSSIP_STATE` validation |
| `GossipSerializationsTest` | `org/apache/cassandra/gms/` | Gossip message serialization tests |
| `AbstractSerializationsTester` | `org/apache/cassandra/` | Base class for serialization round-trip tests across OSS messaging versions |
| `LegacySSTableTest` | `org/apache/cassandra/io/sstable/` | Tests reading SSTable formats `aa`, `ba`, `ad`, `ac`, `bb`, `me`, `md`, `mc`, `mb`, `ma`, `ca`, `cb`; verifies round-trip read after upgrade; golden fixture files stored in `test/data/legacy-sstables/` |
| `UnfilteredSerializerTest` | `org/apache/cassandra/db/rows/` | Row serialization across OSS_30 and DSE messaging versions |
| `ColumnFilterTest` | `org/apache/cassandra/db/filter/` | Column filter serialization at different messaging versions |

**Legacy SSTable fixture files:** Present in `bdp/dse-db/test/data/legacy-sstables/` under subdirectories named by version: `aa/`, `ab/`, `ac/`, `ad/`, `b/`, `ba/`, `bb/`, `ca/`, `cb/`, `ma/`, `mb/`, `mc/`, `md/`, `me/`. The `cc/` version uses a ULID generation and is deliberately excluded from the normal test run (see `LegacySSTableTest.legacyVersions` comment).

**Messaging versions covered by serialization tests:**
`OSS_30`, `DSE_60`, `DSE_603`, `DSE_68`, `DSE_681`, `DSE_69`, `DSE_697` — all enum constants in `MessagingVersion`.

**Evidence.** `bdp/dse-db/test/unit/org/apache/cassandra/io/sstable/LegacySSTableTest.java:100-142`; `bdp/dse-db/test/unit/org/apache/cassandra/net/CrossClusterNodesTest.java:55-80`; `bdp/dse-db/test/unit/org/apache/cassandra/net/MessageSerializerTest.java` (found by grep)

**Confidence.** HIGH for test names and purposes; MEDIUM for complete fixture file list

---

### Q11.06 — Capturable reference data

**Answer.**

This questionnaire item requires running DSE 6.9 nodes. No running DSE 6.9 instance is available in this collector environment. The `bdp/` repository is a source-only shallow clone.

**Not done.** The reader agent should arrange to run DSE 6.9 in their lab environment and collect:
1. `tcpdump -i lo port 7000` captures between two DSE nodes
2. `xxd` hex dumps of the first 64 bytes of each sstable component, commit log segment, hints file, and `Statistics.db`
3. `nodetool gossipinfo`, `nodetool describecluster`, `nodetool version` outputs
4. `SELECT JSON *` from `system.local`, `system.peers`, and all `system_schema` tables

Output directory: `docs/dse-to-cc5/collect/answers/captures/`

**Confidence.** N/A (not done)

---

### Q11.07 — Logging configuration

**Answer.**

**Log framework:** Logback (slf4j + logback-classic), configured in `conf/logback.xml`.

**Log files (default):**
- `logs/system.log` — INFO and above, the main node log
- `logs/debug.log` — DEBUG and above
- `logs/gc.log` — JVM GC log

**Logger names to set to DEBUG/TRACE for upgrade investigation:**

| Logger name | What it reveals |
|-------------|----------------|
| `org.apache.cassandra.net.async.InboundHandshakeHandler` | Inbound internode handshake (uses `NettyFactory` logger class) |
| `org.apache.cassandra.net.async.OutboundHandshakeHandler` | Outbound handshake negotiation |
| `org.apache.cassandra.net.MessagingService` | Message dispatch, version lookups |
| `org.apache.cassandra.net.async.HandshakeProtocol` | Handshake message parsing |
| `org.apache.cassandra.gms.Gossiper` | Gossip SYN/ACK/ACK2 processing, cluster name/partitioner validation |
| `org.apache.cassandra.gms.FailureDetector` | Endpoint liveness |
| `com.datastax.bdp.gms.DseState` | DSE_GOSSIP_STATE parsing |
| `com.datastax.bdp.db.upgrade.ClusterVersionBarrier` | allDSE flag changes, version info updates |
| `com.datastax.bdp.db.nodesync.NodeSyncService` | NodeSync start/stop/upgrade detection |
| `org.apache.cassandra.schema.SchemaManager` | Schema pull/push, schema agreement |
| `org.apache.cassandra.streaming.StreamSession` | Streaming session lifecycle |

**Sample logback override** (for `conf/logback.xml` or `conf/logback-test.xml`):
```xml
<logger name="org.apache.cassandra.net" level="DEBUG"/>
<logger name="org.apache.cassandra.gms" level="DEBUG"/>
<logger name="com.datastax.bdp.db.upgrade" level="DEBUG"/>
<logger name="com.datastax.bdp.db.nodesync" level="DEBUG"/>
<logger name="org.apache.cassandra.schema" level="DEBUG"/>
```

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:44`; `bdp/dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:43`; general Logback knowledge

**Confidence.** HIGH for logger names; HIGH for log file locations

---

### Q11.08 — Known issues

**Answer.**

The following ticket references and issues were found in comments within the source tree:

| Ticket | Location | Summary |
|--------|----------|---------|
| DSP-25246 | `TrieIndexFormat.java`, `Descriptor.java` | Support bulk-loading AstraDB/CNDB sstable dumps into DSE-6.9 via sstableloader; adds `ca`/`cb`/`cc` to the compatible-version whitelist |
| CNDB-6318 | `TrieIndexFormat.java` comments | Original cherry-pick of `ca`/`cb` format compatibility from the converged-Cassandra codebase |
| CNDB-9360 | `TrieIndexFormat.java` comments | Adds `cc` format to whitelist; "cc is the same as cb, introduced to sanction changes without a version bump" |
| riptano/cndb#9590 | `TrieIndexFormat.java` comments | Describes how reading a `ca`/`cb`/`cc` trie index under the wrong byte-comparable encoding silently misses rows; explains why zero-copy streaming is disabled for these versions |
| DB-3448 | `StreamInitMessage.java`, `StreamSession.java` | Streaming protocol backward compatibility for sstableloader from older (pre-6.8) nodes: the `isForOutgoing` flag in pre-DSE_68 StreamInitMessage |
| DB-2648 / CASSANDRA-9067 | `TrieIndexFormat.java` | Bloom filter representation change in DSE 6.8 (new BF format; bit-set storage changed from BIG_ENDIAN to little-endian longs) |
| CASSANDRA-14861 / DB-3691 | `TrieIndexFormat.java`, `StatsMetadata.java` | Corrected sstable min/max clustering (version `ac` for trie) |
| DB-4629 | `TrieIndexFormat.java` | Added `originatingHostId` to sstable metadata (version `bb`) |
| CASSANDRA-14536 | `HintsVerbs.java` comment | OSS issue about hints version and messaging version coupling; explains why DSE hints version must be bumped with messaging version changes |
| DSP-82 | `DseDelegateSnitch.java` comment | TODO: discovery mechanism for datacenter workloads |

**SSTableHeaderFix related:** Comments in `LegacySSTableTest.java` mention that `AutomaticHeaderFix` (the `3.0-upgrade SSTableHeaderFix` scan) had a bug where it would abort when encountering ULID-generation CNDB sstables — fixed by making it skip and warn about unparseable sstables.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java:285-382`; `bdp/dse-db/test/unit/org/apache/cassandra/io/sstable/LegacySSTableTest.java:120-142`; `bdp/dse-db/src/java/org/apache/cassandra/streaming/messages/StreamInitMessage.java:49-60`

**Confidence.** HIGH (all from source comments)

---
