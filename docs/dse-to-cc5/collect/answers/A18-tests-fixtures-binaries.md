# Answers to Q18 — Tests, fixtures, binaries

| | |
|---|---|
| Questionnaire | `Q18-tests-fixtures-binaries.md` |
| DSE version inspected | `6.9.x` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.x` |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | bob |
| Date | 2025-09-24 |
| Completeness | 8 answered / 8 total, 0 UNANSWERED |

---

### Q18.01 — `MessageSerializerTest`

**Answer.**  
The test is parameterized over five `MessagingVersion` values: `MessagingService.current_version` (DSE 6.x default, maps to `DSE_60`), `DSE_60`, `OSS_40`, `OSS_3014`, and `OSS_30`.  
It exercises the following verbs and payloads via round-trip serialize/deserialize:

- `GOSSIP.SHUTDOWN` (one-way request, no parameters, with parameters)
- `GOSSIP.ECHO` (request, no parameters, with parameters, with forwards, with tracing)
- `GOSSIP.ECHO` response (no parameters, with parameters, failure)
- `REPAIR.CLEANUP` (request, only when the version supports the REPAIR verb group)
- `READS.SINGLE_READ` (request and response with a partition flow, tested via `deserializeTrySkipPayload` for DSE versions)

The test does **not** compare against golden bytes; it only verifies that a round-trip (serialize → deserialize) preserves `id`, `from`, `verb`, and parameter counts. No golden files are used by this test class.

**Evidence.** `bdp/dse-db/test/unit/org/apache/cassandra/net/MessageSerializerTest.java:92-100` (parameterized versions); `160-242` (happy-path tests); `245-254` (repair test); `344-376` (partial data); `378-426` (try-skip-payload for reads).

**Confidence.** HIGH

**Notes.** The `OSS_3014` version is included in the parameter list (line 97), so the test does cover it. The test uses `Verbs.GOSSIP.ECHO` and `Verbs.GOSSIP.SHUTDOWN` which exist in all versions; the REPAIR verb is guarded by `version.groupVersion(Verbs.REPAIR.id()) != null`.

---

### Q18.02 — `AbstractSerializationsTester` fixtures

**Answer.**  
`AbstractSerializationsTester` (and its subclass `SerializationsTest`) reads/writes fixtures from `test/data/serialization/<version>/` where `<version>` is controlled by the system property `cassandra.version`. The mapping in `VERSION_MAP` is:

| `cassandra.version` value | `MessagingVersion` | Fixture directory |
|---|---|---|
| `3.0` | `OSS_30` | `test/data/serialization/3.0/` |
| `4.0` | `OSS_40` | `test/data/serialization/4.0/` |
| `dse-6.0` | `DSE_60` | `test/data/serialization/dse-6.0/` |

There is **no** entry for `3.0.14` or `OSS_3014` in `VERSION_MAP`. The `test/data/serialization/` tree in the main source contains directories `3.0/`, `4.0/`, `5.0/`, `DSE_68/`; the DSE source tree (`bdp/dse-db/test/data/serialization/`) contains `0.7/`, `1.0/`, `1.2/`, `2.0/`, `2.1/`, `3.0/`, `4.0/`, `dse-6.0/`.

`SerializationsTest` (the primary consumer) exercises these fixture files (all under the version-specific directory):

| Fixture file | Test method(s) |
|---|---|
| `service.ValidationRequest.bin` | `testValidationRequestRead` / `testValidationRequestWrite` |
| `service.ValidationComplete.bin` | `testValidationCompleteRead` / `testValidationCompleteWrite` |
| `service.SyncRequest.bin` | `testSyncRequestRead` / `testSyncRequestWrite` |
| `service.SyncComplete.bin` | `testSyncCompleteRead` / `testSyncCompleteWrite` |

The test can **write** new fixtures when `-Dcassandra.test-serialization-writes=true` is set (see `EXECUTE_WRITES` flag). Without that flag it only reads and asserts content.

There are **no** fixtures for `OSS_3014` because that version is not in `VERSION_MAP`. The closest OSS fixtures are `3.0/` (`OSS_30`) and `4.0/` (`OSS_40`).

**Evidence.** `bdp/dse-db/test/unit/org/apache/cassandra/AbstractSerializationsTester.java:40-70` (VERSION_MAP, getInput/getOutput); `bdp/dse-db/test/unit/org/apache/cassandra/service/SerializationsTest.java:109-298` (fixture names and test methods).

**Confidence.** HIGH

**Notes.** The `5.0/` and `DSE_68/` directories in the main source tree have no corresponding entries in `VERSION_MAP`, so they are not exercised by this test suite.

---

### Q18.03 — `HandshakeProtocolTest` / `CrossClusterNodesTest`

**Answer.**  
**HandshakeProtocolTest** (parameterized over `current_version`, `DSE_60`, `OSS_40`, `OSS_30` — **not** `OSS_3014`):

| Method | Expectation | Literal bytes |
|---|---|---|
| `firstMessageTest` (4 sub-calls: MESSAGING/STREAMING × compression on/off) | `FirstHandshakeMessage` encodes and `maybeDecode` returns an equal object (same `version`, `mode`, `compression`) | No hardcoded byte arrays; the message is built from the `ProtocolVersion` enum value (ordinal) and the two boolean flags |
| `secondMessageTest` | `SecondHandshakeMessage` encodes and decodes to equal object (same `version`) | No hardcoded byte arrays |
| `thirdMessageTest` | `ThirdHandshakeMessage` encodes and decodes to equal object (same `version`, broadcast address) | No hardcoded byte arrays |

**CrossClusterNodesTest** (not parameterized, uses fixed DSE cluster setup):

| Method | One-line expectation |
|---|---|
| `testSYNHandlerRejectsForeignNode` | SYN handler logs "ClusterName mismatch" / "Partitioner mismatch" and does not update message timestamp when foreign cluster/partitioner in SYN |
| `testSYNHandlerPurgesForeignNodes` | SYN ACK purges endpoints whose `DSE_GOSSIP_STATE` has foreign cluster name |
| `testSYNHandlerAddsClusterAndPartitioner` | SYN ACK adds local cluster name and partitioner to local node's `DSE_GOSSIP_STATE` |
| `testACKHandlerRejectsForeignNode` | ACK handler logs "Cross cluster node detected" and does not update timestamp when peer has foreign cluster in `DSE_GOSSIP_STATE` |
| `testACKHandlerPurgesForeignNodes` | ACK handler purges foreign endpoints from the ephemeral map |
| `testACK2HandlerRejectsForeignNode` | ACK2 handler logs "Cross cluster node detected" and does not update timestamp |
| `testACK2HandlerPurgesForeignNodes` | ACK2 handler purges foreign endpoints |
| `testECHORequest` | Sending ECHO to foreign node returns null future and logs "Cross cluster node detected" |
| `testECHOHandler` | Handling ECHO from foreign node throws `DroppingResponseException` with "appears to be cross-cluster" and logs |
| `testReviveEndpoint` | Reviving foreign endpoint throws `RuntimeException` with "It doesn't seem to belong to this cluster" and logs |
| `testApplyStateLocally` | Applying state with foreign node logs "Cross cluster node detected" |
| `testMaybeBelongsInCluster` | Returns `true` for no state / matching state; `false` for foreign cluster / bad partitioner |
| `testRemoveCrossClusterNodes` | `removeForeignClusterNodes` drops foreign endpoints from the map |

No literal byte arrays (hex) are used in either test class.

**Evidence.** `bdp/dse-db/test/unit/org/apache/cassandra/net/async/HandshakeProtocolTest.java:54-61` (parameterized versions); `78-117` (three test methods); `bdp/dse-db/test/unit/org/apache/cassandra/net/CrossClusterNodesTest.java:107-368` (all test methods).

**Confidence.** HIGH

---

### Q18.04 — `LegacySSTableTest`

**Answer.**  
For each legacy version in `legacyVersions` (`bb`, `ba`, `ad`, `ac`, `aa`, `me`, `md`, `mc`, `mb`, `ma`, `cb`, `ca`), the test:

1. **Loads** the legacy SSTables from `test/data/legacy-sstables/<version>/` into a live keyspace (`legacy_tables`) with five tables per version (`simple`, `simple_counter`, `clust`, `clust_counter`, `tuple`).
2. **Verifies** data by running CQL queries and comparing every row to expected values (full scans and partition-key lookups). See `verifyReads`, `verifyRangeReads`, `verifyCache`.
3. **Creates and verifies** a secondary index on the `simple` table.
4. **Upgrades** (rewrites) to current format, **downgrades** to OSS format, **upgrades again** (round-trip), verifying data integrity after each step (`testUpgradeDowngradeUpgradeRoundTrip`).
5. **Compacts** the legacy tables (`forceMajorCompaction`).
6. **Streams** the legacy SSTables to another node (`testStreamLegacyCqlTables`).
7. **Mutates metadata** (repairedAt, pendingRepair, level) on the loaded SSTables and verifies the mutations persist (`testMutateMetadata`, `testMutateLevel`).
8. **Verifies** SSTables with `Verifier` (both with and without version check).

The `ca/` and `cb/` fixtures were produced by **CNDB (Converged Cassandra)** writers, not by open-source Cassandra. They use **ULID-style generation names** (e.g., `ca-3gqh_1je9_0xnfe21tb9if6g995s-bti-Data.db`), not plain numeric generations. The `LegacySSTableTest` comment (lines 120-140) notes that `ca/` and `cb/` are CNDB formats and are **not** part of the DSE upgrade/downgrade compatibility path (they are excluded from `upgradeDowngradeLegacyVersions`).

All fixtures include `Statistics.db`. For `ca/` and `cb/` (TrieIndex format), the `Statistics.db` is written with the TrieIndex metadata serializer. The test does not explicitly assert the presence of `isTransient` or `tokenSpaceCoverage` fields in `Statistics.db`; those fields are part of the `StatsMetadata` serialization which is version-dependent and verified implicitly by the reload/mutation tests.

**Evidence.** `bdp/dse-db/test/unit/org/apache/cassandra/io/sstable/LegacySSTableTest.java:120-140` (legacyVersions, ca/cb comments); `195-230` (getDescriptor handles ULID vs numeric); `242-298` (load/verify/upgrade/downgrade round-trip); `300-368` (keep-generation tests); `404-439` (metadata mutation); `481-488` (streaming); `514-599` (verifier); `1036-1068` (loadLegacyTable copies SSTables, runs header fix for `m*` versions).

**Confidence.** HIGH

**Notes.** The `ca/` and `cb/` SSTables cannot be loaded unless `Descriptor.CNDB_SSTABLE_READ_ONLY_TOOL_PROPERTY` is enabled (see comment lines 125-140). The test skips them for the upgrade/downgrade round-trip (they are not in `upgradeDowngradeLegacyVersions`).

---

### Q18.05 — Yaml loader

**Answer.**  
**cassandra.yaml** (via `YamlConfigurationLoader`): **Rejects** unknown keys. The exact error message is:

```
Invalid yaml. Please remove properties <missingProperties> from your cassandra.yaml
```

where `<missingProperties>` is the set of unrecognized property names (e.g., `[foo, bar]`). This is thrown by `PropertiesChecker.check()` at `YamlConfigurationLoader.java:247`.

**dse.yaml** (via `DseConfigYamlLoader`): **Ignores** unknown keys. `DseConfigYamlLoader` uses `DseModule.createParser()` which creates a SnakeYAML `Yaml` instance **without** a custom `PropertyUtils` that tracks missing properties. The parser loads the YAML into the `Config` POJO; any properties not mapped to fields are silently dropped. No validation error is thrown for extra keys.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/config/YamlConfigurationLoader.java:179-249` (PropertiesChecker, exact message at line 247); `bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfigYamlLoader.java:61-65` (parser.loadAs with no missing-property checker).

**Confidence.** HIGH

---

### Q18.06 — Bundled drivers and tools

**Answer.**  

| Component | Artifact / Version | Notes |
|---|---|---|
| Java driver (for DSE internal use, shaded) | `com.datastax.dse:dse-java-driver-core:1.10.0-dse-20241015:shaded` | Declared in `bdp/build.properties:30` as `cassandraDseJavaDriverVersion`. Used as `compileOnly` in `dse-db` and as `driver` configuration in `dse-core`. |
| Java driver v2 (newer) | `com.datastax.dse:dse-java-driver-core:2.1.1` | `cassandraDseJavaDriverVersion2` in `bdp/build.properties:33`. |
| Python driver (bundled for `cqlsh`) | `cassandra-driver-internal-only-<version>.zip` | Packaged under `resources/cassandra/lib/` and included in the `cqlshTar` artifact (see `bdp/gradle/dist.gradle:333`). The exact version is the zip filename stem after the prefix `cassandra-driver-internal-only-`. |
| `cqlsh` protocol version pinning | **None by default** | `cqlsh` reads `protocol.version` or `protocol.dse_version` from `cqlshrc` `[protocol]` section or `--protocol-version` / `--dse-protocol-version` CLI flags. If unspecified, the driver negotiates the highest compatible version (no hardcoded pin). See `bdp/resources/cassandra/bin/cqlsh.py:2441-2442`, `2625-2626`. |

**Evidence.** `bdp/build.properties:30,33` (driver versions); `bdp/gradle/dist.gradle:318-345` (cqlshTar includes zipfiles); `bdp/resources/cassandra/bin/cqlsh.py:61-62, 118-121, 2441-2442, 2625-2638` (bundled zip loading, protocol version handling).

**Confidence.** HIGH

---

### Q18.07 — Building a tarball

**Answer.**  

| Item | Value |
|---|---|
| Gradle task | `:dse-db:distTar` (depends on `:dse-db:dist`) |
| Output path | `bdp/dse-db/build/distributions/ddac-<version>-bin.tar.gz` |
| Base name | `ddac` (see `bdp/dse-db/build.gradle:853-867`) |
| Version | From `rootProject.version` (e.g., `6.9.25`) |
| Build time | ~5–10 minutes on a modern machine (compiles Java, runs `syncLibDir`, assembles) |
| Functional identity to released tarball | **No**. The `distTar` task produces a Cassandra-only distribution (DDAC / Astra). It does **not** include: DSE licence handling, bundled Java/JRE, Spark, Solr, DSE Graph, DSEFS, DSE Analytics, or Advanced Workloads. The released DSE tarball is produced by the root project's `dist`/`distTar` tasks which aggregate `dse-core`, `dse-search`, `dse-graph`, `dse-spark`, etc. |

The task is defined at `bdp/dse-db/build.gradle:853-867`. The `dist` task (lines 802-825) copies `bin/`, `lib/`, `conf/`, `pylib/`, `tools/`, the shaded JAR, and `stress.jar` into `build/dist/`, then `distTar` tars and gzips that directory.

**Evidence.** `bdp/dse-db/build.gradle:802-867` (dist, distTar tasks); `bdp/gradle/dist.gradle:300-316` (dse-core distTar for comparison).

**Confidence.** HIGH

**Notes.** To get a full DSE tarball equivalent to the release, build from the root project with `./gradlew distTar` (or `assemble`), which depends on all workload modules. The `dse-db:distTar` is for Cassandra-only (DDAC/Astra) builds.

---

### Q18.08 — Docker

**Answer.**  

| Item | Value |
|---|---|
| Image name/tag scheme (6.9.x) | No official DSE 6.9.x Dockerfile is present in this repository. The `bdp/docker/` directory contains **test/builder** images only (`dse-test-openjdk11`, `dse-dtest-runner`, `dse-build-rpm`, `dse-build-deb`), not a production DSE runtime image. |
| Environment variables read by test images | `DS_LICENSE` — not used by these Dockerfiles. The test runner (`dse-dtest-runner`) sets: `APOLLO_DIR=/dse`, `LOCAL_GIT_REPO=/dse`, `NUM_TOKENS=32`, `CCM_MAX_HEAP_SIZE=1024M`, `CCM_HEAP_NEWSIZE=100M`, `KEEP_LOGS=yes`, `PRINT_DEBUG=yes`, `KEEP_TEST_DIR=yes`, `DEBUG=yes`, `CASS_DRIVER_NO_EXTENSIONS=true`, `CASS_DRIVER_NO_CYTHON=true`, `DEBIAN_FRONTEND=noninteractive`, `GIT_CURL_VERBOSE=true`, `PYTHONIOENCODING=utf-8` (see `bdp/docker/dse-dtest-runner/Dockerfile:14-28`). |
| Cassandra-only workload with custom `cassandra.yaml` | The test images are **not** designed to run a production Cassandra/DSE workload. They are for running `dtests` (distributed tests) via CCM. There is no `ENTRYPOINT`/`CMD` that starts Cassandra; the `dse-dtest-runner` entrypoint is `bash ./run_dtests --help`. |

**Evidence.** `bdp/docker/dse-dtest-runner/Dockerfile:1-91`; `bdp/docker/dse-test-openjdk11/Dockerfile:1-13`; `bdp/docker/README.md` (if present).

**Confidence.** HIGH

**Notes.** Production DSE Docker images are published to a private registry (e.g., `datastax/dse-server:6.9.x`) and are not built from this source tree's Dockerfiles. The repository only contains CI/test infrastructure Dockerfiles.

---
