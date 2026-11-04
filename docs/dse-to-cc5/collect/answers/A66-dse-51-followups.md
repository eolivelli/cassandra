# Answers to Q66 — DSE 5.1: follow-up questions from the A64 analysis

| | |
|---|---|
| Questionnaire | `Q66-dse-51-followups.md` |
| DSE version inspected | `5.1.51`: tag `5.1.51`, commit `db2fde380b9f3b3d471f4f0b36b7f437d8bbb0ba` |
| Secondary versions | `6.9.26` (commit `0c77b67`, in `bdp/`) and `6.8.65` (tag `6.8.65`, commit `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`, full clone), read only where a question asks |
| Comparison baseline | Apache Cassandra `cassandra-3.11` (the values quoted in Q66) |
| Collector | Bob (collector) |
| Date | 2026-11-04 |
| Completeness | PENDING (set before the last commit) |

Citation forms: DSE 5.1.51 is cited as `bdp@5.1.51:` followed by the path and the line range; DSE 6.8.65 the same with
`bdp@6.8.65:`; DSE 6.9.26 as `bdp/` followed by the path and the line range. In the sentences of an answer, a bare file
name is the file of the path cited in the Evidence part of the same section. Nothing in this file comes from a running
node; the Apache 3.11 statements come from the questionnaire only and were not compared with the Apache source in this
task, unless a section says so.

---

## A. Node identity and gossip (Q66.1–Q66.4)

### Q66.1 — The DSE columns in the `system.local` and `system.peers` sstables

**Answer.**

1. **The flush (item 1): only the columns some row of the memtable used.** As numbered steps:
   1. The `Memtable` of a table owns a `ColumnsCollector`. It is built from the table's columns and keeps one flag per
      static or regular column, plus a set for columns that are not in that list.
   2. Every write to the memtable (`Memtable.put`) passes the columns of the update to the collector.
   3. When the collector is asked for its result, it returns only the columns whose flag is set, plus the extra ones.
   4. `Memtable.FlushRunnable` passes that result, and the statistics collected by the memtable, to
      `Memtable.createFlushWriter`.
   5. `createFlushWriter` builds a new `SerializationHeader` from the table metadata, the collected columns and the
      collected statistics, and it sets the originating host id.
   6. So the header in `Statistics.db` of a flushed sstable names a DSE column only if a row of that memtable wrote it.
      This is the Apache 3.11 behaviour quoted in the questionnaire. A column that is in the in-memory definition but
      was never written does not appear in the flush header.
2. **The writes (item 2).** All five columns are written by `EndpointStatePersister`, always by a plain CQL insert of one
   column into `system.peers` (key column `peer`) or into `system.local` (key `local`), never by a batch of several
   columns. No path writes a null: the setters refuse a null value, and a column that a node stops sending is never
   deleted. Table:

   | Column | In the local row | In peer rows | Written as a null (a deletion) when there is no value | Written when |
   |---|---|---|---|---|
   | `workload` | yes, every time the local DSE state changes | yes, for a live ring member that is not leaving | never: absent in DSE 5.1 | at every processed DSE state, for every workload mix (Cassandra only, Search, Graph, Analytics): the legacy name, with Graph removed and Cassandra removed when another workload exists, `Unknown` if nothing is left. With the old state format the text of the gossip value |
   | `workloads` | yes, same events | yes, same condition | never | together with `workload`, in the same call. A set of workload names, sorted in reverse |
   | `graph` | yes | yes | never | only when the state holds the `graph` field (a boolean). A node that sends the old state format never writes it |
   | `dse_version` | yes; also written directly by the start-up upgrade check with an update statement | yes | never | only when the state holds a `dse_version` that parses; the persister rejects a null version |
   | `server_id` | yes | yes | never | only when the state holds a non-null `server_id`. A node that is not multi-instance still has one: the default is built from the MAC address of the first usable network interface (hex pairs joined by `-`), or an empty string, and `server_id` in `dse.yaml` overrides it |

   * The local row is written through the same tracker: a local change of the DSE state goes through
     `Gossiper.addLocalApplicationState` and the change notifications to `EndpointStateTracker`, which then calls the
     persister for the local address. `DseState.initialize` builds the first local state (`workload`, `workloads` with
     names joined in reverse order, `graph` from the system info, `dse_version`, `server_id` and `active` false).
   * Trigger events for peer rows: join, alive, dead, restart, and a change of the DSE state (ordinal 9); a change of
     `DC` also writes `data_center`, which is not a DSE column.
   * The persister's constructor deletes the local node's row from `system.peers` (the DSP-2285 clean-up).
3. **Compaction (item 3): the in-memory table definition, not the union of the input headers.** `SerializationHeader.make`
   starts from all partition columns of the table metadata. The input sstables only supply the statistics (minimum
   timestamp, minimum local deletion time, minimum TTL). It is called by `DefaultCompactionWriter`,
   `MajorLeveledCompactionWriter`, `MaxSSTableSizeWriter`, `SplittingSizeTieredCompactionWriter`, by
   `CompactionManager` (two places) and by `Upgrader`. **This differs from the Apache 3.11 statement of the
   questionnaire** (union of the input headers); the Apache source was not read in this task. Consequence: after any
   compaction of `system.local` or `system.peers` on a DSE 5.1.51 node, the header of the result names all five DSE
   columns, whether or not a row used them.
4. **The order at start (item 4).** `DseDaemon.setup` calls `preSetup` first, and only then the base `setup`.
   `preSetup` adds the five columns to the in-memory definitions: `initSystemPeersCF` and `initSystemLocalCF`, each
   through `addColumnToSystemTable`, which adds a regular column to the `CFMetaData` (it refuses a name that exists
   already, with the text "Cannot add column <x>, a column with the same name already exists"). Types: `workload` text,
   `workloads` a non-frozen set of text, `graph` boolean, `dse_version` text, `server_id` text. Order of the base
   `CassandraDaemon.setup`, all after the columns exist:
   1. `StartupChecks.verify`, which includes the system keyspace check (`checkSystemKeyspaceState`, which runs
      `SystemKeyspace.checkHealth`): the first read of `system.local`.
   2. `snapshotOnVersionChange`.
   3. `SystemKeyspace.persistLocalMetadata`: the first write, with a fixed list of columns that holds no DSE column.
   4. `Schema.instance.loadFromDisk`.
   5. `Keyspace.setInitialized`, then the opening of the keyspaces.
   6. `CommitLog.instance.recoverSegmentsOnDisk`: the replay.
   7. Re-population of the token metadata, then `SystemKeyspace.finishStartup`.
   8. `StorageService.instance.initServer`.
   9. `postSetup`: it registers `EndpointStateTracker` (log info "EndpointStateTracker started", the constructor replays
      the endpoint states already known) and, through `EndpointStatePersister`, the first write of a DSE column
      (log info "EndpointStatePersister started"). `DseState.initialize` runs here too.
   * **If the columns did not exist at replay** (not the case in DSE 5.1.51, so this is for HCD 2.0 and for tools that
     skip `preSetup`): `CommitLogReader.readMutation` counts and skips a mutation of an unknown table
     (`UnknownColumnFamilyException`). Any other failure, such as "Unknown column <x> during deserialization" from
     `Columns.deserialize` (after it tried the dropped columns), is saved to a temporary file and handed to the
     unrecoverable-error path with the text "Unexpected error deserializing mutation; saved to <x>. This may be caused
     by replaying a mutation against a table with the same name but incompatible schema. Exception follows: <x>".
     `CommitLogReplayer.shouldSkipSegmentOnError` then stops the start with "Replay stopped. If you wish to override
     this error and continue starting the node ignoring commit log replay problems, specify
     -Dcassandra.commitlog.ignorereplayerrors=true on the command line" and kills the JVM, unless that property is true.
     So the mutation is neither applied nor skipped silently.
5. **The commit log (item 5).** Yes, logged. `system` is a local keyspace with durable writes on; the persister's
   statements go through `QueryProcessor.executeOnceInternal`, `ModificationStatement.executeInternal` and
   `Mutation.apply`, which writes to the commit log. The persister does not call the blocking flush that a few
   `SystemKeyspace` methods use (`updatePreferredIP`, `removeEndpoint`, `updateTokens`, `setBootstrapState`). `nodetool
   drain` (`StorageService.drain`): flushes the non-system keyspaces first; stops compactions; flushes every table of
   the system keyspaces, `system.local` and `system.peers` included (`ColumnFamilyStore.forceFlush` flushes only a memtable
   that is not clean); recycles all segments (`CommitLog.forceRecycleAllSegments`); shuts the commit log down. The
   persister stops with the node's own shutdown, so a write from the last moments can still be in a segment: after a
   successful drain, at most the last segment, and often none. `dse cassandra-stop` runs `nodetool drain` (A64
   Q64.66).
6. **The tool for the lab dump (item 6).** `sstablemetadata`: the script is `dse-db/tools/bin/sstablemetadata` (and
   `.bat`), the main class is `org.apache.cassandra.tools.SSTableMetadataViewer`; it is packaged as
   `resources/cassandra/tools/bin/sstablemetadata` and installed to `usr/bin` by `debian/dse-libcassandra.install`. Its
   only option is `--gc_grace_seconds` with a number; every other argument is an sstable file name, and no argument
   prints the help. It reads the header component of `Statistics.db` and prints, among other lines, the encoding
   statistics (minimum TTL, minimum local deletion time, minimum timestamp), the key type, the clustering types, and the
   lines `StaticColumns` and `RegularColumns`, each a map from column name to type. Those two lines show the DSE columns.
   The script's default heap is 256M. The dump is a later lab task.

**Evidence.**

* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/Memtable.java:155-165` (collector built from the table columns), `:292` (update of the collector in `put`), `:408-452` (`FlushRunnable`), `:503-517` (`createFlushWriter`), `:599-641` (`ColumnsCollector`).
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SerializationHeader.java:74-96` (`make`, line 88 takes all table columns).
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/compaction/writers/DefaultCompactionWriter.java:77`, `MajorLeveledCompactionWriter.java:113`, `MaxSSTableSizeWriter.java:116`, `SplittingSizeTieredCompactionWriter.java:112`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/compaction/CompactionManager.java:1223`, `:1263`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/compaction/Upgrader.java:78`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:462-490` (`setup`), `:565-635` (`initSystemPeersCF`, `initSystemLocalCF`, `addColumnToSystemTable`), `:650-745` (`preSetup`, calls at 722 and 725), `:751-761` (direct `dse_version` update).
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/CFMetaData.java:1073-1079`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:183-398` (order of `setup`: 203, 212, 224, 265, 289, 292-304, 326-334, 337, 345, 398), `:783-812` (`postSetup`).
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:445-465`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java:945-977`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogReader.java:433-495`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogReplayer.java:409-430`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/Columns.java:435-457`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/snitch/EndpointStatePersister.java:59-136` (constructor, setters), `:277-307` (`setPeerInfo`, the two insert paths); `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/snitch/EndpointStateTracker.java:83-93`, `:497-508`, `:543-599`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/gms/DseState.java:124-156`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/snitch/Workload.java:32-38`, `:157-185`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java:272-273`, `:435-438`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/server/ServerId.java`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/schema/KeyspaceParams.java:31-39`, `:67-69`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/cql3/statements/ModificationStatement.java:568-580`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/Mutation.java:241-244`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java:761-835`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:4813-4945` (drain), `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/ColumnFamilyStore.java:972-982`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/tools/SSTableMetadataViewer.java:62`, `:105`, `:183-189`; `bdp@5.1.51:dse-db/tools/bin/sstablemetadata`; `bdp@5.1.51:debian/dse-libcassandra.install:24`.

**Confidence.** HIGH for items 1, 2, 3, 4 (read in the code). MEDIUM for item 5 (the "at most one segment" claim, because
the last write before the persister stops was not traced) and for item 6 (the output lines were read in the source, not
produced).

**Notes.**

* Effect for HCD 2.0: a flushed sstable of these tables holds a DSE column in its header only if some row of that
  memtable wrote it, but a compacted sstable always holds all five. Since a node that has run for a while has compacted
  both tables, plan for all five columns being named in the headers.
* The same-name refusal in `CFMetaData` means a restart does not add a column twice: the columns are added to a fresh
  in-memory definition at each start.

---

### Q66.2 — The `RELEASE_VERSION` string of a DSE 5.1.51 node

**Answer.**

1. **The two assignments (item 1).** In the order Gradle evaluates them:
   1. `VERSION.txt` holds `5.1.51`. `gradle/buildproperties.gradle` (an `ext` block applied by `build.gradle` line 17)
      reads it into `baseVersion` (line 13).
   2. `build.gradle` (the root project script) applies `gradle/version.gradle` at line 27. It runs in the root's
      configuration, before the subprojects are evaluated. At line 9 it sets the version of every project in
      `nonDemoProjects` (all projects except the demos, defined in `buildproperties.gradle` line 56, so it includes
      `dse-db`) to `5.1.51` for a release build, or to `5.1.51-` followed by the build type otherwise. The build type
      defaults to the abbreviated git id, or `SNAPSHOT`. The release flag defaults to false (`buildproperties.gradle`
      line 97).
   3. `settings.gradle` line 138 includes `dse-db`. Then `dse-db/build.gradle` is evaluated and sets its own project
      version to `3.11.3` (line 9) and appends a dot and the DSE version without dots (line 13). So the project `dse-db`
      ends its own evaluation with **`3.11.3.5151`**, with no suffix. The later assignment wins.
   4. `dse-core/build.gradle` line 4 declares that it is evaluated after `dse-db`, and reads the `dse-db` version
      afterwards (line 222).
   * The files decide it, but no build was run: the candidate that the root script alone would give is `5.1.51` with
     the suffix (`5.1.51-SNAPSHOT` or `5.1.51-` and the git id) for the project `dse-db`; the later assignment replaces
     it. Value for 5.1.51: `3.11.3.5151`.
   * The jar and the tarball take their names from other places: `dse-db/build.gradle` line 475 appends the build type
     to the version of the `jar` and `thriftJar` tasks when the build is not a release; line 670 sets the DDAC tarball
     version to the root version.
2. **The resource file (item 2).** The values are taken **when `dse-db/build.gradle` is evaluated** (configuration
   time), not when the task runs. `processResources` (lines 281-284) calls `expand` with a map literal written in the
   task's configuration block, so the project version is read at that line, after line 13 and before any later
   change. `CassandraVersion` is therefore `3.11.3.5151`. `DSEVersion` takes the root project version, which is
   `5.1.51`, or `5.1.51-` and a suffix in a build that is not a release. The file is
   `dse-db/src/resources/org/apache/cassandra/config/version.properties`. At run time `FBUtilities.Versions` loads it
   and `FBUtilities.getReleaseVersionString` returns it; `VersionedValue.releaseVersion` gossips it as
   `RELEASE_VERSION`. A second file, `dse-core/src/main/filtered-resources/com/datastax/bdp/version.properties`, is
   filled by the `processVersionFile` task of `dse-core/build.gradle` (lines 213-227) with `dse_version` and
   `cassandra_version` (the `dse-db` version, read when the task starts).
3. **The packaged jar (item 3).** The base name is `cassandra` (`dse-db/build.gradle` line 474, with a comment "do not
   change artifact name"), and the name carries the version: `cassandra-3.11.3.5151.jar` for a release build,
   `cassandra-3.11.3.5151-` and the build type for another. The packaging lists use wildcards, so no list spells the
   full name: `debian/dse-libcassandra.install` line 4 installs everything of `resources/cassandra/lib` to
   `usr/share/dse/cassandra/lib`; `redhat/dse-libcassandra.spec` line 65 copies the same directory (lines 98-101 handle
   interim `cassandra-*bdp1*` jars); `Jenkinsfile` line 524 archives `cassandra-*.jar` from it. The start scripts take
   every jar of that directory (`resources/cassandra/bin/cassandra.in.sh` lines 67-69). The copy into that directory
   is made from the `cassandra` configuration (`dse-core/build.gradle` lines 60, 71, 249; `gradle/dependencies.gradle`
   lines 145-171). In the tarball `gradle/dist.gradle` lines 91-100 copy `resources`, with no pattern that fixes the name.
4. **Other places that show the string (item 4).** Each command printed 5 hits (fewer than 30); counts re-verified:

   | Tree | File | Line | String | Kind |
   |---|---|---|---|---|
   | 5.1.51 | `dse-db/src/java/org/apache/cassandra/gms/Gossiper.java` | 77 | `3.11.3.5118` | constant (`SERIAL_ECHO_VERSION_51`) |
   | 5.1.51 | `dse-db/test/unit/org/apache/cassandra/schema/TupleTypesRepresentationTest.java` | 89 | `3.11.3.5113` | test |
   | 5.1.51 | `dse-db/test/unit/org/apache/cassandra/utils/CassandraVersionTest.java` | 139 | `3.11.3.5118` | test |
   | 5.1.51 | `dse-db/test/unit/org/apache/cassandra/utils/CassandraVersionTest.java` | 142 | `3.11.3.5118` | test |
   | 5.1.51 | `dse-db/test/unit/org/apache/cassandra/utils/CassandraVersionTest.java` | 143 | `3.11.3.5119` | test |
   | 6.8.65 | `dse-db/src/java/org/apache/cassandra/gms/Gossiper.java` | 74 | `3.11.3.5118` | constant |
   | 6.8.65 | `dse-db/test/unit/com/datastax/bdp/util/ProductVersionVersionTest.java` | 174 | `3.11.3.5118` | test |
   | 6.8.65 | `dse-db/test/unit/com/datastax/bdp/util/ProductVersionVersionTest.java` | 177 | `3.11.3.5118` | test |
   | 6.8.65 | `dse-db/test/unit/com/datastax/bdp/util/ProductVersionVersionTest.java` | 178 | `3.11.3.5119` | test |
   | 6.8.65 | `dse-db/test/unit/org/apache/cassandra/schema/TupleTypesRepresentationTest.java` | 83 | `3.11.3.5113` | test |
   | 6.9.26 | same five files and lines as 6.8.65 | 74; 174, 177, 178; 83 | same strings | constant and tests |

   No hit is in a document or in test data. The string `3.11.3.5151` itself is written nowhere in the 5.1.51 tree: it is
   built.
5. **How DSE 6 reads it (item 5).** Besides the serial echo constant and the minimum users of `ProductVersion` (Q64.42),
   the following code of 6.8.65 and 6.9.26 reads a release string (identical in `bdp/` for the points checked):
   1. `EndpointState.getReleaseVersion` parses `RELEASE_VERSION` as a product version. The version pattern takes up to
      four numeric parts; the fourth is the build number. `isDSESupportedBy` needs equal major numbers and non-zero build
      numbers on both sides, and a receiver build at least the constant's; its only user is
      `Gossiper.supportsSerialEcho` (Q64.42).
   2. `Gossiper.getEndpointInfo` builds the release version from gossip, or from `system.peers` if gossip has none.
      `ClusterVersionBarrier.computeClusterVersionInfo` derives the minimum and maximum OSS versions from it. Its
      consumers are the cluster-version log in `CassandraDaemon` (info "All nodes in this cluster are on DSE version
      <x>" and similar lines) and `VersionDependentFeature`, which compares the minimum OSS version with an optional
      lower bound; the method that sets that bound, `withMinimumOssVersion`, has no caller outside tests.
   3. `NodeSyncServiceProxy.checkSupportsProxying` compares the peer's release version with 4.0.0.603, and `NodeProbes`
      does the same with the Cassandra version the driver reports. A `3.11.3.xxxx` peer has major 3, below 4, so
      NodeSync proxying refuses a DSE 5.1 peer.
   4. `StorageService.snapshotOnVersionChange` compares the release version stored by the previous run (and the stored
      `dse_version`) with the current ones, to decide on an upgrade snapshot (log "upgrade DataStax Enterprise from <x>
      to <x>"). This is the node's own stored string.
   5. `UpgradeCheck.failIfRequiredUpgradeIsSkipped` (`DseDaemon`) compares `dse_version`, not the release string, and
      fails when a required version, such as 5.0, was skipped.
   6. `DseUtil.getCassandraVersions` and `areAllNodesSameCassandraVersion` compare release strings for equality only,
      `git grep` finds no caller of the second one outside its definition.
   7. The gossiper's observer in its constructor schedules the cluster-version update when `RELEASE_VERSION`, `SCHEMA`
      or the DSE state changes.
   * On the 5.1.51 side, `Gossiper.anyEndpointOn30` applies `CassandraVersion.is30` to peers' release strings (how a
     5.1 node recognises a DSE 5.0 peer). Its `CassandraVersion` pattern takes a fourth part after `.` or `+` as a
     build part.
   * Searches (all over `*.java`, 6.8.65 and `bdp/` alike): `3.11` as text; `VERSION_51`; `isDSESupportedBy`,
     `getReleaseVersion`; `RELEASE_VERSION`; `withMinimumOssVersion`. No other code parses a `3.11.3.<x>` string.
   * For P28: the rule that recognises a 5.1 peer should match a release string of major 3 with four numeric parts
     (`3.11.3.` and digits).

**Evidence.**

* `bdp@5.1.51:VERSION.txt`; `bdp@5.1.51:build.gradle:17`, `:27`; `bdp@5.1.51:gradle/buildproperties.gradle:13`, `:56`, `:97`; `bdp@5.1.51:gradle/version.gradle:7-9`; `bdp@5.1.51:settings.gradle:138`.
* `bdp@5.1.51:dse-db/build.gradle:9`, `:13`, `:281-284`, `:474-480`, `:664-678`; `bdp@5.1.51:dse-core/build.gradle:4`, `:60`, `:71`, `:213-227`, `:249`.
* `bdp@5.1.51:dse-db/src/resources/org/apache/cassandra/config/version.properties`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/utils/FBUtilities.java:354-392`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:252-254`.
* `bdp@5.1.51:gradle/dependencies.gradle:145-171`; `bdp@5.1.51:gradle/dist.gradle:91-100`; `bdp@5.1.51:debian/dse-libcassandra.install:4`; `bdp@5.1.51:redhat/dse-libcassandra.spec:65`, `:98-101`; `bdp@5.1.51:Jenkinsfile:524`; `bdp@5.1.51:resources/cassandra/bin/cassandra.in.sh:67-69`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:77`, `:1428-1435`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/utils/CassandraVersion.java:39`.
* `bdp@6.8.65:dse-db/src/java/com/datastax/bdp/db/util/ProductVersion.java:222`, `:270`, `:315-318`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:183-189`; `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:264`, `:1226-1231`, `:2176-2195`.
* `bdp@6.8.65:dse-db/src/java/com/datastax/bdp/db/upgrade/ClusterVersionBarrier.java:157-228`; `bdp@6.8.65:dse-db/src/java/com/datastax/bdp/db/upgrade/VersionDependentFeature.java:128`, `:324`; `bdp@6.8.65:dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncServiceProxy.java:45`, `:212-217`; `bdp@6.8.65:dse-db/src/java/com/datastax/bdp/db/tools/nodesync/NodeProbes.java:31`, `:158`.
* `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/service/StorageService.java:340-394`; `bdp@6.8.65:dse-db/src/java/com/datastax/bdp/gms/UpgradeCheck.java:33-36`; `bdp@6.8.65:dse-core/src/main/java/com/datastax/bdp/util/DseUtil.java:265-280`.

**Confidence.** MEDIUM for the value `3.11.3.5151` and for "taken at configuration time" (read from the Gradle files; no
build was run). HIGH for the hit lists of item 4 (counts re-run). MEDIUM-HIGH for item 5 (searched by name and concept,
the 6.9.26 tree was compared only on the points cited from 6.8.65).

**Notes.**

* The exact name of the jar in a package is an inference from the version rule, because the packaging lists use
  wildcards (MEDIUM).
* Nothing says that the `DSEVersion` property carries a suffix in release builds; for a release build it is `5.1.51`.

---

### Q66.3 — DSE 5.1.51 reading the DSE gossip state that HCD 2.0 publishes

**Answer.**

1. **`active` and `graph` as strings (item 1).** As numbered steps:
   1. `EndpointStateTracker.updateEndpointState` asks `DseState.getValues` for the endpoint's state; for no state it
      gets null and skips the update.
   2. The JSON text is parsed into a map (`doGetVersionedValue`). If the text is not JSON, a debug line "Cannot parse new
      DSE state, assuming old state: <x>" is logged and both `workload` and `workloads` are set to the raw text.
   3. `getActiveStatus` (and `getBlacklistedStatus`) call `getBoolean`: a missing key is false; otherwise the value is
      turned into text and read with the standard boolean text parse. The JSON string `"true"` is therefore **read as
      true**, as is the JSON boolean; any other text is false. No exception.
   4. `getIsGraphNode` does the same for `graph`: null when missing, otherwise the same text parse. A string `"false"` or
      `"true"` works, with no exception.
   5. Both fields therefore record normally for the other fields of the same event.
2. **A peer with no DSE state (item 2).** Confirms Q64.49.2.2 for case (a) and refines it for case (b):
   1. The gossip event reaches `EndpointStateTracker`. With no ordinal 9 there is no `updateState` call, so nothing is
      written and nothing is read.
   2. `DseVersionNotifier.getEndpointVersion` asks the tracker for a saved `dse_version`; if there is none, it uses the
      workloads: a non-empty set means DSE **4.8.0**, an empty or null set means the local version.
   3. The persister's workload lookup never returns an empty set: for nothing stored it returns `Unknown`, which is
      non-empty.
   4. **(a) no row in `system.peers`: 4.8.0.**
   5. **(b) a row with `dse_version` 5.1.51: the saved version counts, so 5.1.51**, for as long as the row exists. The
      persister reads it through its version cache, and on a miss with a select on `system.peers`.
   6. What clears it: the cache is cleared by the persister's cache-busting method when the endpoint is removed
      (`EndpointStateTracker.onRemove`), and the next read loads the row again. The row itself is deleted only by
      `SystemKeyspace.removeEndpoint` (called from `StorageService` when an endpoint is removed). A node that stops
      sending the field never causes an overwrite or a deletion.
   7. The cluster minimum (`maybeUpdateMinVersion`) is recomputed over the token-metadata endpoints; a new minimum is
      accepted only if it is above the old one. So the minimum only rises: a peer with an old or missing version only
      stops it from rising and never lowers a minimum already reached. It starts at 0.0.0.
   * Not re-read here: the lock of `DseRoleManager` and `DigestTokensManager` (Q64.57.5).
3. **A `dse_version` that does not parse (item 3).** `getDseVersion` builds a `CassandraVersion` from the text, which
   throws `IllegalArgumentException` "Invalid version value: <x>" for a text such as an empty string or `abc`. Order in
   `updateState`: active, blacklisted, workloads (and the write of workloads to `system.peers`), indexing status, health,
   then the `dse_version` parse. Those five steps are already applied when the exception is thrown. The write of
   `dse_version`, the call to `DseVersionNotifier.maybeUpdateVersion`, the `server_id` step and the `graph` step are
   skipped for that event.
   * Where it goes: `Gossiper.doOnChangeNotifications` and `applyNewStates` have no try or catch, so the remaining
     subscribers and the remaining states of the message are not notified, and `applyStateLocally` has none either, so
     the remaining endpoints of the message are skipped. The gossip verb handlers have none. `MessageDeliveryTask`
     catches the throwable, handles the failure and rethrows it. The gossip stage is a `JMXEnabledThreadPoolExecutor`,
     whose `afterExecute` logs exceptions (and the daemon's default uncaught-exception handler logs "Exception in
     thread <x>" at error). Net result: **logged at error, with a stack trace, once per application of that state**,
     which by Q66.4 is every gossip round from that peer. The exact route (wrapped or not by the executor) was not
     traced to the end.
   * Version counted: the peer's `dse_version` is never stored by this event, so the notifier uses the saved one if a
     row exists, otherwise the workloads rule: **4.8.0**.
4. **Log noise (item 4).** For the state of the context paragraph (`active` the string "true", `graph` false,
   `dse_version` 6.8.1, `workload` and `workloads` Cassandra, `partitioner_name`, `cluster_name`): **no line at info or
   above** from the tracker.
   * `EndpointStateTracker.onChange`, `onJoin`, `onAlive`, `onDead`, `onRestart` log at debug only.
   * The warn "Couldn't determine workloads for <x> from value <x>" does not fire because Cassandra matches a workload
     name; the error "Node <x> did not send a value for the graph field. Are you upgrading from 4.8 or earlier?" does not
     fire because `workloads` is set.
   * `checkRackAndServerId` warns "<x> has the same server ID <x>, and same DC <x>, but is placed in a different rack
     <x> - (<x>, <x>, <x>) vs. (<x>, <x>, <x>)" only when a `server_id` is present; HCD 2.0 sends none.
   * `DseVersionNotifier` logs "Min Cluster DSE Version <x> to <x>" at debug; the info lines "Cluster hasn't been
     completely upgraded to DSE version <x> or higher yet. <x>" and "Cluster is now at DSE version <x> or higher. <x>"
     come only from features that wait for a version; the error "A component couldn't finish upgrading: " only on a
     failing observer.
   * The error "ApplicationState.X_11_PADDING is already being used. This will create problems for workload assignment."
     (`DseState.isSupported`) concerns only the local node.
5. **What the state yields (summary).** `active` true; workloads: the set holding Cassandra, and `workload` Cassandra,
   `graph` false; `dse_version` 6.8.1 parsed, written to `system.peers`, and passed to the notifier; no `server_id`, so no
   write; `health` 0; unknown keys ignored.

**Evidence.**

* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/gms/DseState.java:59-70` (keys), `:327-338`, `:367-381`, `:411-451`, `:495-500`, `:518-536`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/snitch/Workload.java:120-155`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/snitch/EndpointStateTracker.java:425-495` (debug logs), `:473-482` (`onRemove`), `:510-541` (`checkRackAndServerId`), `:543-599` (`updateEndpointState`, `updateState`).
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/snitch/EndpointStatePersister.java:151-186`, `:215-250`, `:309-316`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/gms/DseVersionNotifier.java:45`, `:71-84`, `:103-140`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/utils/CassandraVersion.java:39`, `:56-92`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1344-1452`, `:1464-1470`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessageDeliveryTask.java:49-116`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/concurrent/DebuggableThreadPoolExecutor.java:144-164`, `:184-244`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/concurrent/StageManager.java:54`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:226-252`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java:813-818`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:847`, `:1731`, `:2815`.

**Confidence.** HIGH for items 1, 3 (the exception, the order of steps) and 4. MEDIUM for the route of the exception to the
log (item 3) and for the counted version when a saved row is absent (item 2, same as Q64.49.2.2).

**Notes.** Behaviour with a real HCD 2.0 node, and with the property value `none`, is a later lab task.

---

### Q66.4 — Gossip: does DSE 5.1.51 fire its listeners for states it already has?

**Answer.**

1. **Applying a received state (item 1). DSE 5.1.51 does not have CASSANDRA-15097: it calls the change listeners for
   every state in a message.** As numbered steps, from `GOSSIP_DIGEST_ACK` or `GOSSIP_DIGEST_ACK2`:
   1. `GossipDigestAckVerbHandler` ignores the ack when gossip is off (outside a shadow round); with states in the ack
      and a syn sent earlier it calls `Gossiper.notifyFailureDetector` and `Gossiper.applyStateLocally` (otherwise trace
      "Ignoring unrequested GossipDigestAck from <x>"), then builds the ACK2 from the digests with
      `getStateForVersionBiggerThan`. `GossipDigestAck2VerbHandler` does the two calls only.
   2. `applyStateLocally`, for each endpoint of the message: skips the local address (except in a shadow round) and
      endpoints that were just removed.
   3. With a local state, it compares generations. A remote generation too far ahead of the local clock logs the warn
      "received an invalid gossip generation for peer <x>; local time = <x>, received generation = <x>". A higher
      remote generation calls `handleMajorStateChange`. An equal generation compares the maximum version (heartbeat and
      every state version): `applyNewStates` runs only if the remote maximum is above the local one, else trace
      "Ignoring remote version <x> <= <x> for <x>"; afterwards, a local copy that is not alive and not in a dead state
      is marked alive. A lower remote generation is ignored (trace).
   4. With no local state: report to the failure detector, then `handleMajorStateChange`.
   5. `applyNewStates` sets the heartbeat state, then `addApplicationStates` stores **all** received states in the local
      state, with no version comparison, and then `doOnChangeNotifications` calls the listeners for **every** received
      state. The only gate is at endpoint level (step 3). The heartbeat version rises every second, so a peer that sends
      all its states each round passes the gate each round, and every state fires `onChange`.
   6. After the loop, the "DSE 5.0 node in the cluster" check logs at info "There is at least one DSE 5.0 node in the
      cluster - will store and announce compatible schema version" or "There are no DSE 5.0 nodes in the cluster - will
      store and announce real schema version" when the flag flips.
   7. `handleMajorStateChange` (new generation or new node) logs info "Node <x> has restarted, now UP" or "Node <x> is now
      part of the cluster", calls `onRestart` for known endpoints, marks alive or dead, then calls `onJoin`.
   * Change log: no hit for `15097` in `dse-db/CHANGES.txt` or `dse-db/CHANGES-DSE.txt` (counts 0 and 0). Other hits in the
     tree are numbers inside CSV demo data, not issue references. The code decides: **absent in DSE 5.1** (the Apache
     3.11.3 behaviour).
2. **Sending (item 2).** `Gossiper.examineGossiper` compares each digest with the local state:
   * equal generation and equal maximum version: nothing,
   * remote generation higher: asks for everything (a digest with version 0),
   * remote generation lower: sends everything (version 0, all states),
   * equal generation, remote maximum higher: asks for versions above the local maximum,
   * equal generation, remote maximum lower: sends only the states with a version above the remote maximum,
   * no local copy: asks for everything,
   * an empty digest list (a shadow round): sends all states of all known endpoints (debug "Shadow request received,
     adding all states").
   `getStateForVersionBiggerThan` includes the heartbeat only when its version is above the given one, plus each
   state above it. So DSE 5.1.51 answers with the states above the version asked, and with the whole state when it has
   no copy or an older generation. The syn handler warns on a cluster name mismatch ("ClusterName mismatch from <x>
   <x>!=<x>") and a partitioner mismatch ("Partitioner mismatch from <x> <x>!=<x>").
3. **The listeners (item 3).** Application state ordinals (`ApplicationState`): 0 STATUS, 1 LOAD, 2 SCHEMA, 3 DC, 4 RACK,
   5 RELEASE_VERSION, 6 REMOVAL_COORDINATOR, 7 INTERNAL_IP, 8 RPC_ADDRESS, 9 X_11_PADDING, 10 SEVERITY, 11 NET_VERSION,
   12 HOST_ID, 13 TOKENS, 14 RPC_READY, 15 to 24 X1 to X10. `StorageService.onChange` first checks, for states other than
   STATUS, that the endpoint state exists and is not a dead state (debug "Ignoring state change for dead or unknown
   endpoint: <x>"), then that the endpoint is a ring member. Listeners run in registration order.

   | State | Listener (class) | What it does with an unchanged value | Log text and level | Writes to a table |
   |---|---|---|---|---|
   | `STATUS` (NORMAL) | `StorageService` (`onChange`, then `handleStateNormal`) | No equality shortcut. Recomputes the tokens, refreshes the peer info, updates the host id, calls `TokenMetadata.updateNormalTokens`, rewrites the endpoint's own tokens in the system table, and asks `PendingRangeCalculatorService` for a recalculation (one pending run at a time, over every keyspace that is not local). Joined and moved notifications fire only if the node was not already a member; client events are de-duplicated by `Server.EventNotifier` | info "Node <x> state jump to <x>" when the node is already a member | `system.peers`: `release_version`, `data_center`, `rack`, `rpc_address`, `schema_version`, `host_id` and the tokens |
   | `STATUS` (NORMAL) | `Router` (Search and Graph nodes only) | For a status starting with NORMAL, LEAVING or LEFT, refreshes its shard routing state (asynchronous, one pending at a time) | info "Updating shards state due to endpoint <x> changing state <x>=<x>" | none |
   | `STATUS` (NORMAL) | `CassandraDataStore` state wrapper (Graph) | Derives a state from the value and calls the delegate | none | none |
   | `STATUS` (NORMAL) | `AddressCacheManager` | Only `putIfAbsent` of the endpoint's own address: no effect for a known endpoint | none | none |
   | `DC`, `RACK` | `StorageService` (`updateTopology`, `SystemKeyspace.updatePeerInfo`), only for a ring member | `TokenMetadata.updateTopology` always runs; the builder returns early for an unchanged DC and rack, but `invalidateCachedRings` always bumps the ring version and drops the cached token map. An insert into `system.peers` is queued on the mutation stage | info "Updating topology for <x>" at every notification | `system.peers` (`data_center` or `rack`) |
   | `DC` | `EndpointStateTracker` (persister `setDatacenter`) | Updates a cache and inserts `data_center`, only for a live ring member that is not leaving | none | `system.peers` `data_center` |
   | `SCHEMA` | `StorageService` (`updatePeerInfo`, `MigrationManager.scheduleSchemaPull`) | Inserts `schema_version`. The pull logic skips the local node; if the versions are equal it stops (nothing is pulled); otherwise it needs `shouldPullSchemaFrom` and submits a migration task now (empty schema or uptime below the initial delay, default 60000 ms) or after 60000 ms | debug "Schema <x> pull from <x> has been requested due to <x>"; debug "Not pulling schema from <x>, because schema versions match: local/real=<x>, local/compatible=<x>, remote=<x>" | `system.peers` `schema_version` |
   | `SCHEMA` | `Router` (Search and Graph) | Any SCHEMA change refreshes the routing state | info "Updating shards state due to endpoint <x> changing state <x>=<x>" | none |
   | `RELEASE_VERSION` | `StorageService` | Inserts `release_version` for a non-dead ring member. Nothing else in 5.1.51 reacts | none | `system.peers` `release_version` |
   | `NET_VERSION` | `StorageService` (`updateNetVersion`) | `MessagingService.setVersion`: sets the version in a map, updates the flags for all nodes at least 2.2 and 3.0; refreshes minimum versions only when the version rose across 3.0. An invalid number raises an `AssertionError` | trace "Setting version <x> for <x>"; the assertion text "Got invalid value for NET_VERSION application state: <x>" | none |
   | `HOST_ID`, `TOKENS` | `StorageService` | `HOST_ID`: inserts `host_id`. `TOKENS`: no case in `onChange`; tokens are read only at the next NORMAL | none | `system.peers` `host_id` |
   | `RPC_ADDRESS`, `RPC_READY` | `StorageService` | `RPC_ADDRESS`: inserts `rpc_address` (an unresolvable address becomes a runtime error). `RPC_READY`: `notifyRpcChange`; when ready and alive, calls the lifecycle `onUp`, but `Server.EventNotifier` sends the UP event only if the last event for that endpoint was not UP | none | `system.peers` `rpc_address` |
   | `LOAD`, `SEVERITY` | `LoadBroadcaster` for `LOAD` (parses and puts into its map); none for `SEVERITY` (read on demand by `DynamicEndpointSnitch`) | map put / nothing | none | none |
   | `INTERNAL_IP` | `ReconnectableSnitchHelper` (only if prefer-local), `AddressCacheManager` | The snitch helper resets the connection pool only if the address differs from the one in use: nothing for an unchanged value. The cache puts the parsed address | error "Error resolving IP address <x>" only on a parse failure | none |
   | `X_11_PADDING` (ordinal 9) | `EndpointStateTracker` and `EndpointStatePersister` | At every notification inserts `workload` and `workloads`, plus `dse_version`, `graph`, `server_id` if present; no equality check; only for a live ring member that is not leaving. Also schedules `DseVersionNotifier.maybeUpdateVersion` (recomputes the minimum only when the version is null or above it) | none at info or above | `system.peers`: the DSE columns |
   | `X_11_PADDING` (ordinal 9) | `TokenService` and `TokenHelper` (advanced replication) | Activate or deactivate the token storage from `active`; the storage notifies its listeners only if the set changed: nothing for an unchanged value | none | none |
   | `X_11_PADDING` (ordinal 9) | `HealthBasedFilterCacheWarmer` (Search; any state of any endpoint) | Reads the local node's health; starts a filter-cache warm-up only when the health rises over the threshold from below | info "Node health increased to 0.9; Triggering asynchronous fc warmup on core <x>" (only then) | none |
   | `X1` to `X6` (ordinals 15 to 20) | none acts on these ordinals in 5.1.51 (search `ApplicationState.X` with a digit finds nothing) | the generic listeners below | none | none |
   | any other ordinal with a listener | `EndpointStateTracker.stateChanged` (wakes waiters on every change), `AddressCacheManager.doChange` (`putIfAbsent`), `HealthBasedFilterCacheWarmer` (above), `Router` (STATUS and SCHEMA only) | no effect for an unchanged value | none | none |

   * Listeners with empty or no relevant handler: `ActiveRepairService`, `RepairSession`, `AnticompactionTask`
     (empty `onChange`); `RemoteMessageClient.RequestTerminator` reacts only to `onDead`; `DseHttpRequestAuthenticatorFactory`
     (Search) implements only `onJoin`; `InsightGossipChangeListener` reports only a local STATUS equal to the
     forced-shutdown value.
   * The listener list is a copy-on-write list in registration order (`Gossiper.register`).
4. **The result (item 4).** Yes. A DSE 5.1.51 node does work for every gossip round from a peer that sends all its
   states: `handleStateNormal` for STATUS (the full `system.peers` refresh, token metadata update, a token write, a
   pending-range recalculation and the info line "Node <x> state jump to NORMAL"); `updateTopology` for DC and RACK (info
   "Updating topology for <x>" and a dropped ring cache); a `schema_version` write with a schema-pull check; and the
   persister's `system.peers` writes for the DSE state and for DC. Client events and connection resets are
   de-duplicated; on Search and Graph nodes the `Router` also refreshes its routing and logs at info. The 6.8.65
   observation (about every 1.3 seconds) is consistent with this.

**Evidence.**

* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:278-281` (register), `:416-422`, `:1037-1075`, `:1273-1305`, `:1344-1452`, `:1493-1561`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:99-117`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:20-48`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/GossipDigestAckVerbHandler.java:37-97`; `GossipDigestAck2VerbHandler.java:33-50`; `GossipDigestSynVerbHandler.java:36-112` (same directory).
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2202-2381`, `:2518-2658`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/locator/TokenMetadata.java:176-233`, `:513-529`, `:1372-1376`, `:1553-1585`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java:741-775`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/PendingRangeCalculatorService.java:39-87`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/MigrationManager.java:82-185`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1144-1160`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/transport/Server.java:555-594`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/LoadBroadcaster.java:48-53`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/locator/DynamicEndpointSnitch.java:401-412`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/locator/ReconnectableSnitchHelper.java:60-85`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/locator/GossipingPropertyFileSnitch.java:161-170`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/dht/Router.java:254-284`, `:360-376`, `:512-547`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/util/Addresses.java:152-208`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/snitch/EndpointStateTracker.java:435-445`, `:628-631`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/snitch/EndpointStatePersister.java:70-80`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/insights/reporting/GossipRuntimeManager.java:132-146`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/node/transport/MessageClient.java:356-377`.
* `bdp@5.1.51:dse-search/src/main/java/com/datastax/bdp/search/solr/AbstractSolrSecondaryIndex.java:479`, `:2175-2199`; `bdp@5.1.51:dse-graph/src/main/java/com/datastax/bdp/gcore/datastore/CassandraDataStore.java:129`, `:343-350`.
* `bdp@5.1.51:dse-advrep/src/main/java/com/datastax/bdp/advrep/tokens/TokenService.java:244-251`, `bdp@5.1.51:dse-advrep/src/main/java/com/datastax/bdp/advrep/v1/rl/TokenHelper.java:312-319`; `bdp@5.1.51:dse-advrep/src/main/java/com/datastax/bdp/advrep/tokens/TokenStorage.java:92-117`.
* Change log: `bdp@5.1.51:dse-db/CHANGES.txt` and `bdp@5.1.51:dse-db/CHANGES-DSE.txt`, no hit for `15097`.

**Confidence.** HIGH for items 1 and 2 (the code of `applyNewStates` and `examineGossiper`). MEDIUM for the table rows of
the Search, Graph and advanced replication listeners (not every class was read in full) and for `INTERNAL_IP`, where it was not checked whether HCD 2.0 publishes it.

**Notes.** Confirming it with an HCD 2.0 node in the lab is a later lab task.
