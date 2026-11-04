# Answers to Q66 — DSE 5.1: follow-up questions from the A64 analysis

| | |
|---|---|
| Questionnaire | `Q66-dse-51-followups.md` |
| DSE version inspected | `5.1.51`: tag `5.1.51`, commit `db2fde380b9f3b3d471f4f0b36b7f437d8bbb0ba` |
| Secondary versions | `6.9.26` (commit `0c77b67`, in `bdp/`) and `6.8.65` (tag `6.8.65`, commit `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`, full clone), read only where a question asks |
| Comparison baseline | Apache Cassandra `cassandra-3.11` (the values quoted in Q66) |
| Collector | Bob (collector) |
| Date | 2026-11-04 |
| Completeness | 10 answered / 10 total, 0 UNANSWERED |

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

---

## B. Schema, repair and Thrift (Q66.5–Q66.7)

### Q66.5 — Schema pull and push between DSE 5.1.51 and a newer peer

**Answer.**

Short form. In DSE 5.1.51 the stored raw messaging version of a peer is written by three places, not one: the gossip
state `NET_VERSION`, the answer to the node's own first message, and the version in the peer's third message. The
schema code reads whatever value is held at that instant. The gossiped value (12, 1024, 1536) and the connection value
(11) keep overwriting each other, so pull and push with a newer peer are not "never": they are open for a short time
after each handshake and closed after each gossip round.

**1. Every writer of the stored version.** All writes go through `MessagingService.setVersion`
(`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1144-1160`). Its callers in 5.1.51 are three:

| # | Class and method | Value stored | When it runs |
|---|---|---|---|
| 1 | `OutboundTcpConnection.connect` (`net/OutboundTcpConnection.java:538`) | The answer to the first message, which is the peer's own current version, read by `handshakeVersion` (`:623-635`, 5000 ms wait). Skipped when the answer is the "no version" marker (`:527-535`). | Every outbound connect attempt, for each of the three pools of a peer (small, large, gossip: `net/OutboundTcpConnectionPool.java:66-68`). |
| 2 | `IncomingTcpConnection.receiveMessages` (`net/IncomingTcpConnection.java:157`) | The version read from the peer's third message (`:145`), stored for the address in that message. | Every inbound connection, after the node has written its own current version as the answer (`:142`). If the peer closes before it sends the third message, nothing is stored. |
| 3 | `StorageService.updateNetVersion` (`service/StorageService.java:2298-2308`) | The number in the gossiped `NET_VERSION` string. A string that is not a number raises an assertion error. | From `StorageService.onChange` for `NET_VERSION` (`:2285-2287`) on every gossip delivery of that state, and from `onRestart` (`:3029-3040`) when the old state holds the field. |

Details that decide the table of item 2:

* Caller 3 through `onChange` runs only when the endpoint state is known and not in a dead state (`:2242-2247`) **and the
  endpoint is already a member of the token ring** (`:2249`). `onRestart` has neither condition. `onJoin` replays all
  states of a new endpoint through `onChange` (`:3000-3007`); whether `NET_VERSION` or `STATUS` comes first in that replay
  was not traced.
* Callers 1 and 2 see a version only after a handshake. `SocketThread` reads the first message's version from bits 8 to
  15 and passes it to `IncomingTcpConnection`; a version below 7 closes the connection
  (`net/MessagingService.java:1360-1425`).
* The only way to forget a version is `resetVersion`, called by `Gossiper.removeEndpoint` (`gms/Gossiper.java:459`), that is
  when an endpoint is replaced, removed as a fat client or removed from the ring (`:528-532`, `:978`,
  `StorageService.java:2812-2814`). A peer restart does not clear it. `onDead` only resets the connection pool
  (`MessagingService.java:694-698`).
* `getVersion` (`:1195-1206`) returns the node's current version when the peer is unknown, otherwise the smaller of the
  stored value and the current version. The current version is 11, or 10 with `-Dcassandra.force_3_0_protocol_version=true`
  (`:101-107`). `getRawVersion` (`:1222-1228`) returns the stored value and throws when unknown; `knowsVersion`
  (`:1230-1233`) tells whether a value is held.
* Other effects of `setVersion`: a value below 9 clears the "all nodes 2.2 or newer" flag and a value below 10 clears the
  "all nodes 3.0 or newer" flag.
* `Gossiper.initializeNodeUnsafe` (`Gossiper.java:1954-1971`) also puts a `NET_VERSION` state into the state map. It is a
  test hook and not a production writer.

Readers of the raw value:

* `MigrationManager.shouldPullSchemaFrom` (`service/MigrationManager.java:169-185`): the version must be known and be
  exactly 10 or 11 (the check named `is30Compatible`), and the peer must not be a gossip-only member.
* `MigrationManager.announce` (`:614-634`): the push goes as a one-way `DEFINITIONS_UPDATE` to live members other than the
  local node whose version is known and exactly 10 or 11.
* `maybeScheduleSchemaPull` (`:93-158`) and `MigrationTask.runMayThrow` (`service/MigrationTask.java:63-78`) test it again.
  The second test logs at info "Skipped sending a migration request: node <x> has a higher major version now." The first
  logs at debug "Not pulling schema from <x>, because either the node is dead, it is not a part of the token ring, or DSE
  version at that node is not compatible".
* Pull triggers: `StorageService.onJoin` (`:3000-3007`), `onAlive` (`:3009-3015`) and a `SCHEMA` state change (`:2275-2278`).
  `resetLocalSchema` also tests it (`MigrationManager.java:673`).
* `RepairMessageVerbHandler.doVerb` tests the version carried by the message itself, not the stored one (see Q66.6).

**2. The value over time.** Peer: HCD 2.0 in DSE 6 compatibility mode, gossips `NET_VERSION` 12, answers 11 to a first
message of 11. DSE 5.1.51 current version: 11. "Pull" means that `shouldPullSchemaFrom` is true (the digests also have to
differ), "push" that `announce` includes the peer.

| Point | Raw value held | Pull allowed | Push allowed |
|---|---|---|---|
| After its first gossip, before any connection | None can exist in practice: gossip needs a connection, which already stored a value (the next three rows). If a gossip state arrives first, 12 is stored only when the peer is already a ring member, otherwise the value stays unknown. | No (12, or unknown) | No (12, or unknown) |
| After DSE 5.1.51 opened an outbound connection to it (first message 11, answer 11) | 11 (caller 1 overwrites whatever was held) | Yes, if the digests differ and the peer is not gossip-only | Yes, for a live peer |
| After it dialled DSE 5.1.51 with a 4.0-style first message, got 11, and closed with no third message | Unchanged: the inbound store runs only after the third message is read. | Unchanged | Unchanged |
| After it dialled DSE 5.1.51 again with a first message of 11 and sent 11 in its third message | 11 (caller 2) | Yes | Yes |
| After a later gossip round that carries the same `NET_VERSION` 12 | 12 again. Every state fires `onChange` on each delivery, because 5.1.51 has no CASSANDRA-15097 (Q66.4); the peer must be a ring member and not in a dead state. | No | No |
| After it restarted | 12: `onRestart` stores the old state's `NET_VERSION` before the node is marked alive. A new connection then overwrites it with 11 as above. | No, until a connection overwrites it | No, until a connection overwrites it |

The value therefore flip-flops between the gossiped 12 and the connection value 11. A pull is decided at three instants
(`SCHEMA` change, join, alive) that read the value at that moment; a push is decided when the schema changes on the DSE
5.1.51 node. Both are intermittently open. The window after a handshake lasts until the next gossip round for that
peer; the order inside a round was not traced.

Peer that gossips 1536 and echoes 11 (DSE 6.9.26). Only the rows whose answer differs:

| Point | Raw value held | Pull allowed | Push allowed |
|---|---|---|---|
| After its first gossip, before any connection | 1536 if the peer is a ring member, otherwise unknown | No | No |
| After DSE 5.1.51 opened an outbound connection to it | 11. DSE 5.1.51 asks with the capped version 11 and the peer echoes 11, as in the HCD case. | Yes | Yes |
| After it dialled with a first message of 11 and sent its version in the third message | 11 expected: the 6.9.26 handshake sends the smaller of the two versions (`bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:197-237`, `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:138-145`). | Yes | Yes |
| After a later gossip round | 1536 | No | No |
| After it restarted | 1536 | No, until a connection overwrites it | No, until a connection overwrites it |

The DSE 6.8.65 peer (gossips 1024, answers 1024) was not traced to the same depth. Its answer is 1024, which DSE 5.1.51
stores through caller 1 only if it is not the "no version" marker; the stored 1024 is not 10 or 11, so no pull and no push
is expected with that peer from the handshake. I did not read the 6.8.65 handshake for the third-message value.

**3. Which A64 sentences were wrong.**

| A64 place | Wrong or not | Corrected statement |
|---|---|---|
| Q64.35 item 4.3 (the sentence "A peer whose raw version is 12 or 1024 is therefore skipped for schema pulls and pushes by DSE 5.1") and the Notes of Q64.35 ("never pulls or pushes schema with it") | Rule right, "never" wrong | The rule (exactly 10 or 11) is right. The value tested is not only the gossiped one: handshakes store 11 for a peer that gossips 12, 1024 or 1536 as long as it answers 11. Pull and push are open between a handshake and the next gossip round. |
| Q64.45 item 3.3 ("so 5.1 neither pulls from nor pushes to it") | Same | Same correction: "neither" becomes "only while a connection has stored 11". |
| Q64.37 item 4.1 ("stores it as the peer's version") | Right as a mechanism | It is incomplete: the stored value is replaced by the next gossip of `NET_VERSION`. |
| Q64.54, the paragraph "For the Why-we-ask question" ("will therefore push ... and will pull from it too") | Right only for the instant after a handshake | It will push and pull intermittently: yes after a handshake, no after the next gossip round. |
| Q64.57 item 3 ("A DSE 6 peer announces messaging version 10 or 11 (Q64.37)") | Wrong | A DSE 6 peer gossips 1024 or 1536 (HCD 2.0 gossips 12). It answers 10 or 11 only in the handshake. The two are different channels. |

**Evidence.**

* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:101-112`, `:694-698`, `:1144-1233`, `:1360-1425`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/OutboundTcpConnection.java:527-538`, `:623-635`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/IncomingTcpConnection.java:142-157`, `:194-217`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/OutboundTcpConnectionPool.java:66-68`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2202-2308`, `:3000-3040`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/MigrationManager.java:93-185`, `:604-634`, `:673`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/MigrationTask.java:63-78`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:459`, `:528-532`, `:978`, `:1954-1971`.
* `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundHandshakeHandler.java:197-237`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:304`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:544`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:138-145`.
* A64: `A64-dse-51.md` lines 2407, 2430, 2497, 2957, 3475, 3497 and 3720.

**Confidence.** HIGH for the list of writers and for the readers. MEDIUM for the value-over-time tables: they follow from
the code but were concluded by reading, not run, and the order of states inside one gossip round was not traced. MEDIUM
for the 6.9.26 third-message value. The 6.8.65 peer is not fully traced.

**Notes.** The consequence for the runbook rule "no schema change during the upgrade" is that it cannot rely on the
raw-version check to keep a DSE 5.1.51 node from pushing to an HCD 2.0 peer.

---

### Q66.6 — A DSE 5.1.51 repair coordinator whose replica refuses or drops the prepare

**Answer.**

Yes: the coordinator's `PREPARE_MESSAGE` carries `CAL_BAC`. A failure reply makes the coordinator stop at once; without
any reply it waits up to the one-hour request timeout. No cleanup is sent in either case, and the parent session stays on
the neighbours until restart or conviction of the coordinator.

Constants: `CAL_BAC` is the failure-callback parameter, `FAIL` the failure-response parameter and `FAIL_REASON` the
optional reason (`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:109-112`). The repair message
types and their numbers: `VALIDATION_REQUEST` 0, `VALIDATION_COMPLETE` 1, `SYNC_REQUEST` 2, `SYNC_COMPLETE` 3,
`ANTICOMPACTION_REQUEST` 4, `PREPARE_MESSAGE` 5, `SNAPSHOT` 6, `CLEANUP` 7
(`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/repair/messages/RepairMessage.java:40-49`). The verb is handled on the
anti-entropy stage (`MessagingService.java:304`).

**1. The flag.** `sendRR` adds `CAL_BAC` only when its failure flag is true (`MessagingService.java:961-967`); one-way
sends never carry it.

| Type | Sent by (coordinator or participant) | Expects a reply | Carries `CAL_BAC` | Callback class |
|---|---|---|---|---|
| `PREPARE_MESSAGE` | Coordinator, `ActiveRepairService.prepareForRepair` (`service/ActiveRepairService.java:338`), request timeout 1 hour | Yes, `INTERNAL_RESPONSE` | Yes | Anonymous failure-aware callback in `prepareForRepair` (`:308-326`) |
| `VALIDATION_REQUEST` | Coordinator, `ValidationTask.run` (`repair/ValidationTask.java:52`) | No | No (one-way) | None |
| `SYNC_REQUEST` | Coordinator, to the replica that streams, in `RemoteSyncTask` (`repair/RemoteSyncTask.java:74`); for a pair that includes the coordinator it syncs locally without a message | No (the answer is a separate `SYNC_COMPLETE`) | No (one-way) | None |
| `SNAPSHOT` | Coordinator, `SnapshotTask.run` (`repair/SnapshotTask.java:48`), request timeout 1 hour | Yes | Yes | `SnapshotTask.SnapshotCallback` (`:61-86`); failure sets "Could not create snapshot at <x>" |
| `ANTICOMPACTION_REQUEST` | Coordinator, `AnticompactionTask.run` (`repair/AnticompactionTask.java:79`): for a peer whose release version is above 2.1.5, request timeout 1 day; otherwise one-way (`:84`) | Yes for peers above 2.1.5 (reply sent when the anticompaction finishes, `repair/RepairMessageVerbHandler.java:156`) | Yes for those peers | `AnticompactionTask.AnticompactionCallback` (`:117-140`); failure sets "Anticompaction failed or timed out in <x>" |
| `CLEANUP` | No sender exists in 5.1.51: the class `CleanupMessage` is built only in its own serializer and in tests (searched `CleanupMessage` in `*.java`). The handler (`RepairMessageVerbHandler.java:161-166`) removes the parent session and replies. | n/a | n/a | n/a |
| `VALIDATION_COMPLETE` | Participant, to the coordinator: `repair/Validator.java:270`, `:284` and `RepairMessageVerbHandler.java:127` (table dropped) | No | No (one-way) | None. Handled in `ActiveRepairService.handleMessage` (`:169`). |
| `SYNC_COMPLETE` | Participant, `repair/StreamingRepairTask.java:121`, `:129` | No | No (one-way) | None |
| any other type | None | | | |

Replies are sent by `RepairMessageVerbHandler` for `PREPARE_MESSAGE` (`:85`), `SNAPSHOT` (`:116`), `ANTICOMPACTION_REQUEST`
(`:156`) and `CLEANUP` (`:165`). A failure reply is sent in two ways:

* `logErrorAndSendFailureResponse` (`:182-188`) logs at error and sends an `INTERNAL_RESPONSE` with `FAIL` set; used for a
  dropped table at prepare (`:72`) and snapshot (`:93`).
* An exception in the handler is caught (`:173-179`): it logs at error "Got error, removing parent repair session", removes
  the parent session and rethrows. `MessageDeliveryTask.run` (`net/MessageDeliveryTask.java:70-116`) then sends an
  `INTERNAL_RESPONSE` with `FAIL`, but only if the request carried `CAL_BAC` (`net/MessageIn.java:207-210`).

**2. A failure reply to the prepare.**

1. The `INTERNAL_RESPONSE` arrives. `MessageIn.read` (`net/MessageIn.java:93-131`) looks the callback up by message id,
   and if it is gone the payload is skipped and the message dropped.
2. `ResponseVerbHandler.doVerb` (`net/ResponseVerbHandler.java:31-60`) removes the callback. If it was already removed it
   logs at trace "Callback already removed for <x> (from <x>)". For a failure response it runs the callback's failure
   method with the sender and the reason (the reason is "unknown" when `FAIL_REASON` is absent, `MessageIn.java:222-239`).
3. The failure method in `prepareForRepair` (`:320-325`) sets the shared status to false, adds the sender to the failed
   set and counts the latch down. The coordinator stops waiting for that node at once; it still waits for the other
   neighbours to reply or fail, up to one hour (`:350`).
4. When the latch opens with a false status, `failRepair` (`:367-370`) removes the local parent session and throws a
   runtime error "Got negative replies from endpoints <x>". For a neighbour that the failure detector reports down, the
   coordinator throws at once with an "Endpoint not alive" text (`:334-344`).
5. `RepairRunnable.runMayThrow` (`repair/RepairRunnable.java:235-247`) catches it, logs at error "Repair failed:" with the
   stack trace, marks the parent session failed in the distributed system keyspace and fires the progress events "Repair
   command #<x> failed with error <x>" and "Repair command #<x> finished with error".
6. `nodetool repair` prints each progress message with a timestamp prefix (`tools/RepairRunner.java:104-122`), then
   `nodetool/Repair.java:214-220` raises "Error occurred during repair"; `NodeTool.main` (`tools/NodeTool.java:55-76`) prints
   the timestamp, a colon, the word error, a colon and the message, then a "-- StackTrace --" block on standard error and **exits with status 2**.
7. The coordinator sends **nothing** to the neighbours that did prepare. `failRepair` only removes the local session,
   and `CLEANUP` has no sender. The anticompaction path of `finishParentSession` (`ActiveRepairService.java:415-427`) is not
   reached from a failed prepare.
8. For this to work the failure reply must carry the message id of the request and the `FAIL` parameter. It needs no
   payload and no other parameter (`FAIL_REASON` is optional).

**3. No reply, connection closed.**

1. The callback is registered in an expiring map (`utils/ExpiringMap.java`) whose default expiry is the minimum RPC timeout
   (`MessagingService.java:586`); `sendRR` registers it with its own timeout, 1 hour for the prepare (`:924-931`), plus the
   snitch's cross-datacenter latency.
2. The reaper wakes up every half of the default expiry (`ExpiringMap.java:105`, about 1 second with the shipped
   write timeout of 2000 ms, `bdp@5.1.51:resources/cassandra/conf/cassandra.yaml:872`) and expires entries past their own
   timeout. The expiry hook is `MessagingService.java:548-584`.
3. For a callback registered with the failure flag the hook submits a task on the response stage that runs the failure
   method with the reason "unknown". So **the failure method does run on expiry**, one hour after the request.
4. The coordinator's latch wait is also one hour (`ActiveRepairService.java:350`). The two events happen at about the same
   time. If the latch times out first, `failRepair` throws "Did not get replies from all endpoints."; if the failure method
   runs first, the text is "Got negative replies from endpoints <x>". Which comes first is a race that was not traced.
5. A closed connection alone does not fail the repair: the outbound connection is retried and the callback stays
   registered. The coordinator logs nothing while it waits.

**4. The parent session on the other neighbours.** It stays registered (`ActiveRepairService.java:372-393`). There is no
timer: searching `ActiveRepairService.java` for expiry or timeout finds only a comment at `:932` that has no code behind
it. It is removed only by: a `CLEANUP` message (no sender), an error in a later repair message on that replica
(`RepairMessageVerbHandler.java:176-177`), conviction, removal or restart of the coordinator (`ActiveRepairService.java:919-960`,
debug text "Removing <x> in parent repair sessions"), `forceTerminateAllRepairSessions`
(`StorageService.java:3922-3925`), or a restart of the replica. The practical answer is "never, until restart".

For HCD 2.0 (context): without a handler for verb 32 the prepare gets no reply and the coordinator waits up to an hour
(item 3). A failure reply from HCD 2.0 stops it at once (item 2). It is needed for the three types sent with `CAL_BAC`:
`PREPARE_MESSAGE`, `SNAPSHOT` and `ANTICOMPACTION_REQUEST`. For the other types a reply would be dropped at the
coordinator (trace text in item 2, step 2).

**Evidence.**

* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/ActiveRepairService.java:196-212`, `:301-470`, `:528-560`, `:917-960`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/repair/RepairMessageVerbHandler.java:50-188`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/repair/RepairRunnable.java:235-247`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/repair/AnticompactionTask.java:56-140`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/repair/SnapshotTask.java:48-86`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/repair/StreamingRepairTask.java:121-129`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/repair/RemoteSyncTask.java:74`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/repair/messages/RepairMessage.java:40-83`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:109-112`, `:304`, `:548-600`, `:924-967`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/ResponseVerbHandler.java:31-60`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessageDeliveryTask.java:70-116`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessageIn.java:93-131`, `:207-239`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/utils/ExpiringMap.java:105`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/tools/RepairRunner.java:104-122`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/tools/nodetool/Repair.java:214-220`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/tools/NodeTool.java:55-76`.

**Confidence.** HIGH for items 1 and 2. MEDIUM-HIGH for item 4 (no timer found by searching, not by running). MEDIUM for
item 3: the expiry path is clear, the race between the reaper and the latch was not traced.

**Notes.** Nothing was run; the exit status 2 is from the code of `NodeTool.main`.

---

### Q66.7 — Thrift: the packaged `cassandra.yaml` and Thrift reads inside DSE

**Answer.**

The installed `cassandra.yaml` is the file under `resources/cassandra/conf`, with `start_rpc: true`. The unpackaged
`dse-db/conf/cassandra.yaml` has `start_rpc: false`. Q64.56.1.1 took the wrong file.

**1. The two yaml files.** Output of the four commands, run from the repository root:

```
672:start_rpc: true
699:rpc_port: 9160
232:disk_failure_policy: stop
669:start_rpc: false
696:rpc_port: 9160
229:disk_failure_policy: stop
```

The first three lines come from `resources/cassandra/conf/cassandra.yaml`, the last three from `dse-db/conf/cassandra.yaml`.
No key is absent or commented out. The class default is `start_rpc` true as well
(`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/Config.java:144`).

**2. Which file is installed.**

* `copyCassandraResources` (a copy task, `bdp@5.1.51:dse-core/build.gradle:259-275`) copies into `resources/cassandra`:
  the generated CQL documentation into `doc/cql3`; from the `dse-db` project directory the `*.txt`, `*.md` and `README.asc`
  files; the files `conf/README.txt`, `conf/cassandra-topology.properties`, `conf/cassandra-rackdc.properties`,
  `conf/commitlog_archiving.properties`, `conf/cqlshrc.sample`, `conf/hotspot_compiler` and
  `conf/metrics-reporter-config-sample.yaml`; and `tools/*.yaml`.
* It does **not** copy `conf/cassandra.yaml` (nor `jvm.options`, `cassandra-env.sh` or `logback.xml`). It cannot overwrite
  `resources/cassandra/conf/cassandra.yaml`, which is tracked in git. The root `.gitignore` lists the copied files.
* deb: `bdp@5.1.51:debian/dse-libcassandra.install:1` installs `resources/cassandra/conf/*` to `etc/dse/cassandra`, and
  `debian/dse.install:13` puts the same tree in `usr/share/dse/templates/cassandra`.
* rpm: `bdp@5.1.51:redhat/dse-libcassandra.spec:64` copies `resources/cassandra/conf/*` to the `dse/cassandra` configuration
  directory; `redhat/dse.spec:88` copies them to the templates directory.
* tarball: `bdp@5.1.51:gradle/dist.gradle:91-100` copies the whole `resources` tree (the modules root directory is
  `resources`, `bdp@5.1.51:gradle/buildproperties.gradle:49`).
* None of the lists mentions `dse-db/conf`. So for all three the installed file is the one under `resources/cassandra/conf`.

**3. Which A64 sentences were wrong.**

| A64 place | Verdict | Corrected statement |
|---|---|---|
| Q64.5.2 (`start_rpc` true, `resources/cassandra/conf/cassandra.yaml:672`) | Right | `start_rpc` is true in the installed file. |
| Q64.4.2 (packaged file is the one under `resources`) | Right | None. |
| Q64.56.1.1 ("the shipped `cassandra.yaml` sets `start_rpc: false`", `dse-db/conf/cassandra.yaml:668-669`) | Wrong | The false value belongs to `dse-db/conf/cassandra.yaml:669`, which is not packaged. The installed value is true (`resources/cassandra/conf/cassandra.yaml:672`). |
| Q64.9 last bullet, step 6 ("The default in the 5.1.51 `cassandra.yaml` is `disk_failure_policy: stop`") | Value right, citation wrong | Both files say `stop`. The installed file's line is `resources/cassandra/conf/cassandra.yaml:232`, not `dse-db/conf/cassandra.yaml:229`. |

**4. Other ways Thrift starts.**

* `CassandraDaemon.start` (`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/CassandraDaemon.java:554-558`): if the
  system property `cassandra.start_rpc` is set its boolean value decides, otherwise the yaml `start_rpc`
  (`DatabaseDescriptor.java:1856-1858`). When off it logs at info "Not starting RPC server as requested." followed by a
  hint to start it through JMX (the start method of `StorageService`) or with `nodetool enablethrift`.
* The property occurs only as a commented line in `dse-db/conf/jvm.options:66` and `resources/cassandra/conf/jvm.options:94`.
  A search of all files of the tree for `start_rpc`, `startRPC`, `start-rpc`, `enablethrift` and `rpc_server`, outside tests,
  found no script, no `dse.yaml` key and no Hadoop, Hive or file system code that sets it; the hits are the yaml files,
  `jvm.options`, `NEWS.txt:945` and the Java files named here.
* Start at run time: `StorageService.startRPCServer` (`StorageService.java:386-395`, JMX) and `nodetool enablethrift`
  (`tools/NodeProbe.java:1094-1096`).
* `DseDaemon` replaces the server with `DseThriftServer` (`bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/server/DseDaemon.java:837-840`,
  `.../server/DseThriftServer.java:30-47`). It refuses the asynchronous server type with SSL or Kerberos: "Async rpc thrift
  server doesn't support <x>, exit now. Please either change the settings in cassandra.yaml to rpc_server_type: sync, or
  disable: <x> and restart the server.", and exits the process with status 1. The shipped value is `rpc_server_type: sync`
  (`resources/cassandra/conf/cassandra.yaml:730`).

**5. How an operator sees it.** `nodetool statusthrift` prints "running" or "not running"
(`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/tools/nodetool/StatusThrift.java:25-35`); `nodetool info` prints
"Thrift active : <x>" (`tools/nodetool/Info.java:51`). The count of connected clients is the gauge registered at
`thrift/CassandraServer.java:2537` as `connectedThriftClients` through `ClientMetrics`, whose name factory uses type
`Client` (`metrics/ClientMetrics.java:30`) in group `org.apache.cassandra.metrics` (`metrics/DefaultNameFactory.java:26-67`).
The full JMX name is: domain `org.apache.cassandra.metrics`, key type with value `Client`, key name with value `connectedThriftClients`.

**6. Thrift reads inside DSE.** Searched in 5.1.51: every call that builds a read command with the Thrift flag, Thrift
limits, the Thrift row filter or the dynamic expression kind, outside the `thrift` package of `dse-db`. Modules of
`dse-*` searched: all Java and Scala files. No hit in `dse-spark`, `dse-graph`, `dse-hadoop2-client` or `dse-analytics-core`.

| Class | DSE feature | Node whose only workload is Cassandra | Replicas |
|---|---|---|---|
| `ReadCommand` legacy deserialisers (`dse-db/.../db/ReadCommand.java:1042-1046`, `:1311`, `:1630`) | None: the wire path that rebuilds Thrift-flagged range and single-partition commands from older-format messages | Yes, it is core code | The command arrives from another node, so it is the replica side of the coordinator path |
| `CassandraFileSystemThriftStore` (`dse-cfs/.../hadoop/cfs/CassandraFileSystemThriftStore.java:275-277`, reads at `:795`, `:837`, `:1663`, `:1747`), through `CassandraInternalClient` inside the daemon | File system (CFS) | No: CFS is used by Analytics (Hadoop) nodes; the message at `:284` says that Analytics nodes must be enabled to run Hadoop commands | Coordinator path through `CassandraServer` to `StorageProxy` |
| `KeyIterator` (`dse-core/.../util/KeyIterator.java:94-119`, range read), used by `CassandraFileSystemThriftStore.repairCFS` (`:1377`) | File system (CFS repair) | No (same as above) | Coordinator path, at QUORUM (`:1380`) |
| `SolrCoreResourceManager` (`dse-search/.../solr/core/SolrCoreResourceManager.java:101-106`, `:627`, `:672`) | Search | No: Search nodes only | Only the keyspace selection and a CQL statement were found; no Thrift read. MEDIUM. |
| `SchemaTool` (`dse-core/.../util/SchemaTool.java:919-920`, `:1193-1199`) | Schema creation | Runs on any node | Schema updates only, no read |
| `DseQueryHandler` (`dse-core/.../cassandra/cql3/DseQueryHandler.java:255`) | CQL | Any node | The Thrift flag is used only for the prepared statement id, not for a read |
| `AdvRepSchemaUtil` (`dse-advrep`) | Advanced replication | Any node | Imports the schema conversion only, no read |

Not found: Hive, Spark and Graph callers. The reads of CFS through the in-process Thrift client are the only reads of DSE
code that go through the Thrift server code; whether HCD 2.0 must refuse Thrift-flagged reads depends on whether CFS is used,
which is a workload question and was not looked at.

**Evidence.**

* `bdp@5.1.51:resources/cassandra/conf/cassandra.yaml:232`, `:672`, `:699`, `:730`; `bdp@5.1.51:dse-db/conf/cassandra.yaml:229`, `:669`, `:696`, `:727`.
* `bdp@5.1.51:dse-core/build.gradle:259-301`; `bdp@5.1.51:.gitignore`; `bdp@5.1.51:debian/dse-libcassandra.install`; `bdp@5.1.51:debian/dse.install`; `bdp@5.1.51:redhat/dse-libcassandra.spec`; `bdp@5.1.51:redhat/dse.spec`; `bdp@5.1.51:gradle/dist.gradle:91-100`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:386-395`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/thrift/CassandraServer.java:97`, `:2535-2545`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/ReadCommand.java:1042-1046`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/util/CassandraInternalClient.java`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/server/DseServer.java:91`.
* `bdp@5.1.51:dse-cfs/src/main/java/com/datastax/bdp/hadoop/cfs/CassandraFileSystem.java:51`.

**Confidence.** HIGH for items 1, 2, 3 and 5 (the greps are quoted; the packaging lists were read). MEDIUM for item 4 (a
negative search) and for item 6 (the Search and CFS rows were read in part; the consistency levels other than the repair
read were not traced).

**Notes.** The preflight for a 5.1 node should read `start_rpc` from the installed file, true unless the operator changed it.

---

## C. Access control, TLS and clients (Q66.8–Q66.10)

### Q66.8 — How DSE 5.1.51 stores row-level access control in the schema

Paths in this section are relative to `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/cassandra/` unless a module is named.

**Answer.**

The doubt is right. In a `rows/` resource the second part is the **filtering value of the grant**, not the column name.
The restricted column is stored only in the table extension `DSE_RLACA`, as the bare bytes of the column name. Version 2
of row-level access control changes only the internode expression, not the extension and not the grants.

**1. The `rows/` resource.**

* Grammar rule `dseRowResource` (`bdp@5.1.51:dse-core/src/main/antlr/org/apache/cassandra/cql3/DseCoreParser.g:139-143`):
  a string literal, the word ROWS, the word IN, optionally the word COLUMNFAMILY, then a table name. The comment above it is
  the grant form "GRANT MODIFY ON 'X' ROWS IN KS.CF". The action builds the resource with the table-level factory and the
  string literal as the row target. The grammar builds only table-level row resources.
* Class `DseRowResource` (`auth/DseRowResource.java`): the name is the root `rows`, a slash, the row target, a slash, and
  the name of the wrapped data resource (`:42-47`). The row target is the string of the grant. The applicable permissions are
  SELECT and MODIFY only (`:30`). The factory splits a name at slashes, takes the second piece as the row target and
  rebuilds the data resource from the rest (`:116-132`); so a row target that contains a slash cannot be read back.
  Its own comments list `rows/top_secret/data`, `rows/top_secret/data/keyspace_name` and `rows/top_secret/data/keyspace_name/table_name`
  (`:118-120`), with `top_secret` as the row target.
* The row target is compared with the **value of the restricted column in the row**: `RowLevelAccessControlAuthorizer`
  collects the targets of the user's roles that hold the permission (`auth/DseAuthorizer.java:323-345`) and tests whether the
  set contains the string form of the row's value of the column (`auth/RowLevelAccessControlAuthorizer.java:322-347`).
* Test examples: `GRANT SELECT ON 'USER' ROWS IN KS.TABLE TO USER` after `RESTRICT ROWS ON KS.TABLE USING r`
  (`bdp@5.1.51:dse-core/src/test/java/com/datastax/bdp/cassandra/auth/functional/RowLevelAccessControlManyNodeTest.java:74-82`,
  the same in `RowLevelAccessControlLdapTest.java:86-122`, with a user name or an LDAP group name as the target).
  The stored resource is then `rows/USER/data/KS/TABLE`; the column `r` does not appear in it.
* Correction (rule 8). **A64 Q64.20, table row 7**, "`rows/COLUMN/` followed by the name of the wrapped data resource",
  is wrong: the second piece is the filtering value (the row target), not the column. The example `rows/user_id/data/ks1/t1`
  is a valid name, but `user_id` there is a filtering value. The rest of the row (the wrapped data resource, SELECT and MODIFY)
  and the sentence of Q64.21 row 1 about the extension are right.
* Matching detail: the grant lookups keep the entries whose resource starts with `rows` and ends with the name of the data
  resource asked for (`auth/DseAuthorizer.java:308-309`, `:333-334`). A table is therefore matched by table-level row
  grants only.

**2. The extension value.**

| Item | Value |
|---|---|
| Key in the `extensions` map | `DSE_RLACA` (`auth/RowLevelAccessControlAuthorizer.java:58`) |
| Map type | frozen map of text to blob, in `system_schema.tables` and in `system_schema.views` (`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:143`, `:207`, `:579`, `:1119`) |
| Value layout | The bytes of the column name, nothing else: no length prefix, no version byte, no terminator. |
| Text form of the name | The raw text of the identifier in the statement: lower case if it was not quoted, as written if it was quoted (`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/ColumnDefinition.java:548-550`, `:606-609`). |
| Charset | The writer uses the platform default charset (`cql3/RestrictRowsStatement.java:58`); the reader decodes UTF-8 (`auth/RowLevelAccessControlAuthorizer.java:372-374`, `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/utils/ByteBufferUtil.java:111-114`). They agree for ASCII names. |

Test data: `RLACExpressionTest` stores the column `cc` as the extension value
(`bdp@5.1.51:dse-core/src/test/java/com/datastax/bdp/cassandra/cql3/RLACExpressionTest.java:110`), which is hex `6363`.
In the same way `RESTRICT ROWS ... USING r` in the functional test above stores hex `72`. In `cqlsh` or in a dump of the schema table the
blob shows as `0x6363` or `0x72`; the table-to-CQL helper prints it the same way
(`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/ColumnFamilyStoreCQLHelper.java:408-415`).

**3. Writers and readers.**

`RESTRICT ROWS ON TABLE USING COLUMN` (grammar `DseCoreParser.g:123-130`, class `cql3/RestrictRowsStatement.java`):

1. Validation (`:105-131`): the keyspace must not be one of the system keyspaces ("Restrict Rows Statement cannot be used on
   a System Keyspace"); the table must exist; the column must exist ("Invalid Column '<x>'"); it must be a partition key or
   clustering column ("Restrict Rows Statement must be for a Primary Key or a Partition Key column"); its type must be the
   text type, which is the UTF-8 type ("Restrict Rows Statement can only be used on a UTF8 Column").
2. Access check (`:83-102`): ALTER on the table, and every registered component authorizer must agree. The Search and Graph
   modules register one each; they refuse a table with a Search core or a graph keyspace with "Component '<x>' may not be
   used on a table with Row Level Access Control enabled" (`bdp@5.1.51:dse-search/src/main/java/com/datastax/bdp/cassandra/auth/SearchRowLevelAccessControlComponentAuthorizer.java:13-24`,
   `bdp@5.1.51:dse-graph/src/main/java/com/datastax/bdp/cassandra/auth/GraphRowLevelAccessControlComponentAuthorizer.java:12-25`).
3. For a table (`:69-77`): copy the table metadata with the extension map **replaced** by a map that holds only `DSE_RLACA`
   (any other key would be dropped; item 5 shows there is none), build an update-table schema mutation, merge it locally and
   announce the table update.
4. For a view (`:59-68`): the same with the view's own metadata, through a create-view mutation, and a view update
   notification. The statement writes the view only when the view is named in it; nothing writes the extensions of the views of
   a restricted base table.

`UNRESTRICT ROWS ON TABLE` (grammar `:132-137`, `cql3/UnRestrictRowsStatement.java`):

1. Validation (`:63-70`): rejects only the keyspace named `system` ("Allowing row level access on the system resource is not
   supported"). Access check: ALTER on the table; no component check.
2. It copies the table metadata with an **empty** extension map (`:44-52`), so it removes `DSE_RLACA` and also any other key, and
   it does not write an empty value. It has no branch for views; the behaviour on a view was not traced.
3. It does not revoke the `rows/` grants. Grants on a data resource are revoked when that resource is dropped
   (`auth/DseAuthorizer.java:239-256`).

Readers of the value: `findRlacTargetColumn` (`auth/RowLevelAccessControlAuthorizer.java:349-383`, decodes the bytes as UTF-8
and returns the name, or none when the key is absent); `authorizeLocalRead` and `verifyRestrictions` (`:225-243`, `:246-319`),
which look the column up by the raw bytes and assert that it is a primary key column; `DseAuthorizer.isRlacTableResource`
(`auth/DseAuthorizer.java:260-287`); the Search checks (`bdp@5.1.51:dse-search/src/main/java/com/datastax/bdp/search/solr/servlet/DseHttpSolrCall.java:80`,
`.../cassandra/cql3/statements/SearchIndexStatement.java:221`, `.../search/solr/core/Cql3CassandraSolrSchemaUpdater.java:45`,
`.../search/solr/cql/CqlSolrQueryExecutor.java:164`). The value is loaded back into the table parameters when the schema is read
(`SchemaKeyspace.java:1119`).

**4. Versions.** "Version 2" is the version of the internode filter expression `RLACExpression` only.

| What | V1 | V2 |
|---|---|---|
| Value of the expression (`cql3/RLACExpression.java:164-193`, `:212-247`) | The user name in UTF-8, nothing else | A short-length-prefixed user name (the primary role), then a short-length-prefixed serialized authentication scheme of the user, empty when the user has none |
| Extension `DSE_RLACA` | Same bytes | Same bytes |
| Grants (`rows/` resources) | Same | Same |

Which version a node writes: V2 when the cluster minimum DSE version (the version notifier of the endpoint state tracker)
has the same major and minor as one of 5.1.21, 6.0.15, 6.7.13, 6.8.9 and is at least that patch level; otherwise V1
(`cql3/RLACExpression.java:66-99`, `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/gms/DseVersionNotifier.java:196-202`).
The reader does not take the version from the message: the deserializer ignores its version argument and decides with the
same local rule (`cql3/RLACExpression.java:101-113`), so sender and receiver must agree on the cluster minimum. DSE 5.1.51
looks at the minimum only; 6.8.65 looks at the minimum and the maximum DSE version
(`bdp@6.8.65:dse-core/src/main/java/com/datastax/bdp/cassandra/cql3/RLACExpression.java:107-124`), as 6.9.26 does
(`bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/cql3/RLACExpression.java:107-124`).
The version DSE 5.1.51 writes is therefore V2 in a cluster whose DSE nodes are all 5.1.21 or newer, V1 below that; nothing
about it is stored in the schema.

**5. Other extensions.** None. Searches in 5.1.51: the word `extensions` as an identifier, the method that sets it, the
option name `EXTENSIONS`, and the key text `DSE_` in all Java and Scala files of `dse-db/src/java` and of every `dse-*`
module, outside tests. The only writers of a table or view extension are `RestrictRowsStatement` and
`UnRestrictRowsStatement`. The CQL grammar of `dse-db` has no table option for extensions, so a client cannot set one with
`CREATE TABLE` or `ALTER TABLE`. Files outside Java and Scala (for example resources with CQL) were not searched for the
key.

**6. Offline detection.** The key alone says the table is marked. Whether it is in force is decided by the code as follows:

1. Row-level checks run only if `RowLevelAccessControlAuthorizer.isEnabled` holds: the configured authorizer is
   `DseAuthorizer`, `authorization_options.allow_row_level_security` is true (default false, `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java:130`,
   `:1078`) and authorization is on (`auth/RowLevelAccessControlAuthorizer.java:116-120`,
   `auth/DseAuthorizer.java:358-372`). With the setting off, the key is ignored by queries; the Search refusals still apply
   because they look only at the key.
2. When it is in force, the system user, the anonymous user and superusers skip the check, and so does a user who holds
   SELECT or MODIFY on the table, its keyspace or the root (`auth/RowLevelAccessControlAuthorizer.java:122-156`). Any other
   user sees only the rows whose value of the column is the row target of one of the user's `rows/` grants; with no such grant
   the user sees no rows.
3. For the preflight: the key present means "row-level access control is configured on this table", whatever the settings:
   treat the table as in use. The grants and the settings say who is affected.

**Evidence.**

* `bdp@5.1.51:dse-core/src/main/antlr/org/apache/cassandra/cql3/DseCoreParser.g:21-33`, `:123-143`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/cassandra/auth/DseRowResource.java:26-140`; `.../auth/DseAuthorizer.java:60-80`, `:150-191`, `:227-287`, `:298-372`; `.../auth/RowLevelAccessControlAuthorizer.java:54-384`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/cassandra/cql3/RestrictRowsStatement.java:41-132`; `.../cql3/UnRestrictRowsStatement.java:31-71`; `.../cql3/RLACExpression.java:42-300`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/gms/DseVersionNotifier.java:185-202`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java:130`, `:1074-1079`.
* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:143`, `:207`, `:579`, `:1119`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/schema/TableParams.java:87-108`, `:393-395`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/CFMetaData.java:255-258`.
* `bdp@6.8.65:dse-core/src/main/java/com/datastax/bdp/cassandra/cql3/RLACExpression.java:79-124`; `bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/cql3/RLACExpression.java:78-124`; `bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/auth/RowLevelAccessControlAuthorizer.java:40`.
* A64: `A64-dse-51.md` lines 305, 1484, 1548, 2211, 3221.

**Confidence.** HIGH for items 1 to 3 and 6 (the statement and authorizer code was read in full). HIGH for the value layout
of the extension. MEDIUM for item 5 (a negative search over Java and Scala only) and for the 6.9.26 rule (read in the
header lines, not compared in full).

**Notes.** The view branch of `UNRESTRICT` and the exact announce path after the local merge were not traced.

---

### Q66.9 — TLS: what DSE 5.1.51's source and packaging decide

**Answer.**

Nothing in the 5.1.51 packages or tarball sets TLS protocols, cipher suites or JVM security properties for the server JVM.
Internode and client connections both use the JDK TLS engine. No Java runtime is shipped and none is required by a package
dependency; the start scripts check for Java 8 update 40 or later. Which protocols the node then negotiates is decided by the
JDK that is installed and by the yaml options.

**1. Settings outside the Java code.** Searched in 5.1.51: `bin`, `resources/cassandra/conf`, `resources/dse/conf`, `dse-db/conf`,
`debian`, `redhat`, `packaging-common` and `gradle` for the words `jdk.tls`, `https.protocols`, `java.security`, `jsse`,
`enabledProtocols`, `disabledAlgorithms`, `TLSv`, `SSLv`, `cipher` and `protocol`. Result per file:

| File | Result |
|---|---|
| `jvm.options` (`bdp@5.1.51:resources/cassandra/conf/jvm.options`, `dse-db/conf/jvm.options`) | None. The only `jdk.` line is the buffer cache size at `resources/cassandra/conf/jvm.options:230` and `dse-db/conf/jvm.options:202`. |
| `cassandra-env.sh` (`bdp@5.1.51:resources/cassandra/conf/cassandra-env.sh:285-293`, `dse-db/conf/cassandra-env.sh:270-277`) | Commented-out JMX lines only: JMX SSL enabled protocols, cipher suites, and the `javax.net.ssl` key store and trust store paths. They are for the JMX connector, not for the node. |
| `dse-env.sh`, `dse.in.sh`, `bin/dse`, `dse.init`, `dse.init.systemd`, `dse.default` | None for TLS. `bin/dse:666` and `bin/dsetool:176` set only the login configuration file for Kerberos; `bin/dsetool:96-101` turns on the `ssl.enable` property for the tool, and reads further options from a user properties file in the home directory of the user. |
| A shipped `java.security` file or override | None: the tree has no file with that name or extension (`git ls-tree` over 5.1.51). |
| `-Djdk.tls.*`, `-Dhttps.protocols` | None in any file searched. |
| `debian/*`, `redhat/*` | None. |

**2. The TLS engine.**

* Internode connections: the sockets come from the JDK `SSLContext` created in `SSLFactory.createSSLContext`
  (`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/security/SSLFactory.java:321-345`); the context is obtained with the
  configured `protocol` string (default `TLS`, `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/EncryptionOptions.java:37`)
  and the key and trust manager algorithm (default `SunX509`, `:38`). Server sockets and client sockets are created through
  it (`SSLFactory.java:224-257`; callers `net/MessagingService.java:734` and `net/OutboundTcpConnectionPool.java:155`). Only
  the cipher suites are set on the socket (`SSLFactory.java:303`, `:317`); the enabled protocol versions are not set.
* Native transport: `Server.AbstractSecureIntializer` takes the context from `SSLFactory.getSslContext`
  (`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/transport/Server.java:358`) and builds a `SslHandler` around
  the engine creation of the context (`:366-374`): a JDK engine, with cipher suites and client authentication set, protocols
  not set.
* DSE modules: `DseConfig.getNettySSLContext` asks Netty explicitly for the JDK provider
  (`bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java:692`); it is used by the Graph server only
  (`bdp@5.1.51:dse-graph/src/main/java/com/datastax/bdp/graph/plugin/GremlinServerPlugin.java:275`). The DSE internode
  messaging for Search, Analytics and other services uses `SSLOptions` with a JDK `SSLEngine`
  (`bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/node/transport/SSLOptions.java:34-49`).
* No setting switches the engine. The search of all Java files of `dse-db` and `dse-core` for the Netty OpenSSL provider
  class, the OpenSSL helper class and the engine factory call found only the JDK provider line above.
* Native TLS library: the build files name Netty as the single jar `netty-all`, version `4.0.54.1.dse`
  (`bdp@5.1.51:build.properties:98`, `dse-db/build.gradle:196`), and no file of the build, packaging lists or notices
  mentions `tcnative` for the server (searched `*.gradle`, `*.properties`, `*.install`, `*.spec`, `*.xml`, `*.txt`). The only
  OpenSSL mentions are in the bundled Tomcat documentation (`resources/tomcat/RUNNING.txt:384-436`), which is the Tomcat
  APR connector and not the node's TLS. So: no netty-tcnative jar in the packages, as far as the sources show. The jar list of
  a built package was not read (only sources), so confirm it in the lab with a listing of the installed libraries.

**3. The Java runtime.**

* Neither package ships a Java runtime. Searches: files named like a JRE or JDK in the tree (only
  `docker/dse-test-openjdk8/Dockerfile`, a test image) and the `lib` copies in `gradle/dist.gradle`.
* deb: no Java dependency. The `Depends` of the `dse` package is `adduser`, `dse-libhadoop2-client-native`, `dse-libcassandra`,
  `lsb-base`, `procps` and `debianutils` (`bdp@5.1.51:debian/control:13`), with a comment that `debianutils` is for `which`, "to
  locate java" (`:12`). `dse-libcassandra` depends on Python only (`:53`).
* rpm: no Java requirement. `dse` requires `dse-libcassandra`, `dse-libhadoop2-client`, `which` and `procps`
  (`bdp@5.1.51:redhat/dse.spec:16-23`); `dse-libcassandra` requires the Python ABI capability, version 2.7 or later, and the `cassandra` user and
  group (`bdp@5.1.51:redhat/dse-libcassandra.spec:31-33`).
* tarball: no runtime either; the start scripts look for `JAVA_HOME`, then `java` on the path
  (`bdp@5.1.51:bin/dse.in.sh:51-73`, `bin/dse.init:256-284`).
* Version check: `cassandra-env.sh` runs `java -version`, and refuses to start unless the version is 1.8 with update 40 or
  later: "DSE 5.1 requires Java 8 update 40 or later. Java <x> is not supported." (`bdp@5.1.51:resources/cassandra/conf/cassandra-env.sh:101-112`).

**4. The DSE drivers' TLS inside DSE.**

| Component | Protocol setting of its own | File and line |
|---|---|---|
| `cqlsh` | Yes. The environment variable `SSL_VERSION` or the `version` option of the `ssl` section of the cqlsh configuration file name a Python protocol constant (`TLSv1`, `TLSv1_1`, `TLSv1_2`); with none, it tries `PROTOCOL_TLS`, then `PROTOCOL_TLSv1_2`, `PROTOCOL_TLSv1_1`, `PROTOCOL_TLSv1` in that order. The sample configuration has the option commented out. | `bdp@5.1.51:resources/cassandra/pylib/cqlshlib/sslhandling.py:51-74`; `bdp@5.1.51:dse-db/conf/cqlshrc.sample:103` |
| `dsetool`, `dse-client-tool` and the other tools built on the client configuration | Yes, the property `cassandra.ssl.protocol` with default `TLS`; the context is created with that name and no protocol list. | `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/config/AbstractPropertyBasedClientConfiguration.java:44`, `:288-291`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/util/SSLUtil.java:147-155`, `:163-184` |
| Spark connector in DSE | Takes the protocol name and the cipher suites from the client configuration; with no cipher suites it uses the connector's default list. | `bdp@5.1.51:dse-spark/src/main/scala/com/datastax/bdp/spark/DseCassandraConnectionFactory.scala:182`, `:189-194` |
| Spark UI encryption | Passes the yaml `protocol` and `cipher_suites` of the client encryption options to Spark. | `bdp@5.1.51:dse-spark/src/main/java/com/datastax/bdp/config/DseSparkConfig.java:397-398` |
| Hive | Hive session factory asks for the context name `SSL`; the Hive server removes protocols named in a deny list from the enabled ones. | `bdp@5.1.51:dse-spark/src/main/java/com/datastax/bdp/hadoop/hive/util/CqlSessionFactory.java:135`; `bdp@5.1.51:dse-spark/src/main/java/org/apache/hive/service/auth/HiveAuthFactory.java:280-295` |
| Thrift client sockets of DSE | Context name `SSL` and two fixed RSA cipher suites with AES in CBC mode and SHA-1 | `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/transport/client/TClientSocketFactory.java:42-43` |
| LDAP authentication | `ssl_protocol` in `dse.yaml`, default `TLS` | `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/config/LdapConfigResolver.java:79`; `bdp@5.1.51:resources/dse/conf/dse.yaml:170` |

For the node itself: the yaml options `protocol` (default `TLS`), `algorithm`, `cipher_suites`, `require_client_auth`,
`require_endpoint_verification`, and for the client options `optional`, exist in both blocks, with the suites commented out
(`bdp@5.1.51:resources/cassandra/conf/cassandra.yaml:1082-1104`); the cipher suite comment lists six suites with RSA key
exchange or DHE and ECDHE with RSA and AES in CBC mode. No other file names TLS protocol versions. With the JDK defaults
the protocol context `TLS` lets the JDK choose, so the protocols a DSE 5.1.51 node on Java 8 offers depend on the update
level of that JDK (a later lab task, as the questionnaire says).

**Evidence.**

* `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/security/SSLFactory.java:60-345`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/EncryptionOptions.java:37-38`; `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/transport/Server.java:350-375`.
* `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java:658-695`; `bdp@5.1.51:dse-core/src/main/java/com/datastax/bdp/node/transport/SSLOptions.java:25-60`.
* `bdp@5.1.51:resources/cassandra/conf/jvm.options`; `bdp@5.1.51:resources/cassandra/conf/cassandra-env.sh:101-112`, `:285-293`; `bdp@5.1.51:bin/dse.in.sh:51-73`; `bdp@5.1.51:bin/dse`; `bdp@5.1.51:bin/dsetool:96-101`, `:171-176`.
* `bdp@5.1.51:debian/control:12-13`, `:53`; `bdp@5.1.51:redhat/dse.spec:16-23`; `bdp@5.1.51:redhat/dse-libcassandra.spec:25-34`.
* `bdp@5.1.51:resources/cassandra/pylib/cqlshlib/sslhandling.py:30-100`; `bdp@5.1.51:resources/cassandra/conf/cassandra.yaml:1064-1104`.
* `bdp@5.1.51:build.properties:98`; `bdp@5.1.51:dse-db/build.gradle:196`.

**Confidence.** HIGH for items 1 and 3 and for the engine of internode and client connections. MEDIUM for "no native TLS
library in the packages": the sources and package lists show none, but the content of a built package was not read. MEDIUM for
the rows of item 4 that were read only at the lines cited.

**Notes.** The protocols and suites a real node negotiates with an HCD 2.0 node on JDK 17 are a later lab task.

---

### Q66.10 — Clients: what DSE 5.1.51's source decides for drivers in a mixed cluster

**Answer.**

DSE 5.1.51 publishes no per-node native port: drivers must use one port for every node, and the port in each event is the
port of the local server the client is connected to. The `v5-beta` frame is the V4 frame. Unknown `STARTUP` options are
ignored silently. A peer is announced to drivers when it gossips `STATUS` as normal, `RPC_READY` as true and
`RPC_ADDRESS`, and is alive. Continuous paging sends ordinary `READ` and `RANGE_SLICE` messages to other replicas.

**1. The paging state at V4.**

*Row mark.* At V4, V5 and `DSE_V1` the row mark is the clustering of the last returned row, serialized with the clustering
serializer at messaging version 10 (the 3.0 internode version, frozen on purpose: the comment says it must not change for a
given protocol version). The clustering types used are a list of `BytesType`, one per clustering column, so a later schema
change of a clustering type cannot break a paging state in flight. At V3 and below the mark is instead the legacy cell
name of the last cell of the row, which is not used here.

*Which layout a received paging state has.* Steps of `PagingState.deserialize`:

1. A null buffer gives no paging state.
2. If the protocol version of the request is above V3, the reader tries three layouts in this order: first `DSE_V1`, then V4/V5, then the legacy layout read as V3.
3. If the protocol version is V3 or below, the order is the legacy layout read at the request's version, then V4/V5 read as V4, then `DSE_V1`.
4. The test for the two modern layouts reads four unsigned vints without allocating anything: the length of the partition key, then the key itself, the length of the row mark, then the mark itself, the remaining count, and the remaining-in-partition count. A negative length, or a position at or past the end of the buffer before the last vint is read, makes the test fail.
5. Where the position ends after the fourth vint decides the layout: exactly at the end of the buffer means the V4/V5 layout; exactly one byte before the end means the `DSE_V1` layout, and that byte is the boolean `inclusive`.
6. Any other result fails the modern test. The legacy test then applies, which reads short lengths.
7. When the V4/V5 layout is found, V4 is used for decoding unless the request's version is below `DSE_V1`, in which case the request's version is used; V4 and V5 cannot be told apart from the bytes.

*Undecodable state.* When no layout fits, or an I/O error occurs while decoding (the I/O error itself is swallowed), the reader
throws a protocol error with the text "Invalid value for the paging state". Its error code is PROTOCOL_ERROR, 0x000A. The
callers are the query options decoder and the result-set decoder.

**2. V5.** The frame of `v5-beta` is the V4 frame. The decoder has one header of 9 bytes: version byte, flags byte, stream id
as a short, opcode, and body length as an int. The flags are `COMPRESSED`, `TRACING`, `CUSTOM_PAYLOAD`, `WARNING` and
`USE_BETA`. A beta version (V5) without `USE_BETA` is refused with "Beta version of the protocol used (<x>), but USE_BETA flag
is unset". No segment, checksum or other V5-specific framing exists in `transport/` (searched for `segment`, `Segment`,
`checksum`, no hit). The only V5-specific code is a few message encodings (errors, and the duration type). `V5` is flagged beta
and `CURRENT` is V4.

**3. Unknown `STARTUP` options.** They are ignored: no log line, no refusal. The decoder reads the string map and upper-cases
the keys. The server acts on three keys only: `CQL_VERSION` (required, at least 2.99.0), `COMPRESSION` (`snappy` or `lz4`, else
"Unknown compression algorithm: <x>") and `NO_COMPACT`. `PROTOCOL_VERSIONS` is declared but not read. `DRIVER_NAME`,
`DRIVER_VERSION`, `CLIENT_ID` and `APPLICATION_NAME` are not read anywhere in `dse-db` or `dse-core` (searched, no hit). The
bundled Python driver already sends `DRIVER_NAME` and `DRIVER_VERSION` (item 7), so every `cqlsh` connection to DSE 5.1 shows
this case.

**4. The native port of other nodes.** Absent in DSE 5.1: no per-node native port is published or read.

| Place | Result |
|---|---|
| Gossip states | The enum has `STATUS`, `LOAD`, `SCHEMA`, `DC`, `RACK`, `RELEASE_VERSION`, `REMOVAL_COORDINATOR`, `INTERNAL_IP`, `RPC_ADDRESS`, `SEVERITY`, `NET_VERSION`, `HOST_ID`, `TOKENS`, `RPC_READY`, padding. No port state |
| `system.peers` | `peer`, `data_center`, `host_id`, `preferred_ip`, `rack`, `release_version`, `rpc_address`, `schema_version`, `tokens`. No port column. `system.local` has `rpc_address` and `native_protocol_version`, no port |
| `dse.yaml` | No key for a native port (searched `resources/dse/conf/dse.yaml` for `port`: only the LDAP server address line) |
| `cassandra.yaml` | `native_transport_port` 9042 and `native_transport_port_ssl` (default null, which means the same as the plain port) exist, for the local node only |
| Events | The port in a `TOPOLOGY_CHANGE` or `STATUS_CHANGE` is the port of the server that sends it, for every peer |

`native_transport_port_ssl` exists. With client encryption off, one plain server is started. With encryption on and the two
ports equal, one encrypted server. With encryption on and different ports, two servers: a plain one and an encrypted one
(`NativeTransportService`). Each server has its own event notifier, so a client on the encrypted port is told the encrypted
port for all peers. Setting a different SSL port without client encryption is refused at start with "Encryption must be enabled
in client_encryption_options for native_transport_port_ssl". Drivers must therefore use the same port on every node, and an
HCD 2.0 node in the cluster must listen on the same native port as the DSE 5.1 nodes.

**5. Events to drivers about other nodes.**

| Event | Sent when | Gossip trigger |
|---|---|---|
| `TOPOLOGY_CHANGE` `NEW_NODE` | the endpoint joined the ring and is RPC ready | `STATUS` normal for an endpoint that was not a ring member (`handleStateNormal`). If `RPC_READY` is not yet true, the event is held back and sent at the next up notification |
| `TOPOLOGY_CHANGE` `REMOVED_NODE` | the endpoint left | the left or removal path (`handleStateLeft`, removal) |
| `TOPOLOGY_CHANGE` `MOVED_NODE` | the endpoint moved | `STATUS` normal for an endpoint that was moving |
| `STATUS_CHANGE` `UP` | the endpoint is alive and RPC ready | `onAlive` for a ring member, or `RPC_READY` changing to true |
| `STATUS_CHANGE` `DOWN` | the endpoint is dead or no longer RPC ready | `onDead`, or `RPC_READY` changing to false |
| `SCHEMA_CHANGE` | a schema object was created, updated or dropped on this node, per keyspace, table, type, function and aggregate | no state of the peer; the node's migration listener fires after a local apply, including a change pulled from a peer |

Rules around them:

1. "RPC ready" means: the messaging version of the peer is below 2.2, or its gossip `RPC_READY` is true.
2. The event carries the address from the peer's `RPC_ADDRESS` state; the any-address value is replaced by the peer's own address.
3. An event about a peer whose RPC address equals this node's broadcast RPC address is dropped (the localhost case).
4. Repeats of the same status or topology change for one endpoint are suppressed by a table of the latest event per endpoint.

An HCD 2.0 peer must therefore gossip `STATUS` as normal, `RPC_READY` as true and `RPC_ADDRESS`, and be seen alive, for drivers on
DSE 5.1 nodes to learn it and use it. If it gossips `RPC_ADDRESS` as the any-address value, drivers get its internode address.

**6. Continuous paging and other replicas.** Nothing special goes on the wire: no verb and no flag is specific to continuous
paging, and `MessagingService` has no such verb (searched). The coordinator pages with the normal pager, one page at a time,
and each page is an ordinary read command.

1. A query that reads only local data at consistency ONE or LOCAL_ONE is read locally, with no internode message.
2. Otherwise a single-partition page goes as verb `READ`.
3. A range page goes as `RANGE_SLICE`: a paging range command is first created as `PAGED_RANGE`, which is converted to `RANGE_SLICE` for any peer at messaging version 10 or above, so only `RANGE_SLICE` is on the wire between DSE 5.1 nodes and for DSE 6 and HCD peers.
4. Read repair uses the usual mutation verbs, as for a non-continuous read.

Limit kinds (Q64.32 item 4) for those messages:

| Page | Kind | Ordinal |
|---|---|---|
| first page of a query without GROUP BY | `CQL_LIMIT`, row limit set to the page size, with the user's per-partition limit | 0 |
| later page after a returned key | `CQL_PAGING_LIMIT`, with the last returned key and the remaining count for it | 1 |
| first page of a GROUP BY query | `CQL_GROUP_BY_LIMIT` | 4 |
| later GROUP BY page after a returned key | `CQL_GROUP_BY_PAGING_LIMIT` | 5 |

The Thrift kinds 2 and 3 are never used here. The GROUP BY ordinals 4 and 5 are the DSE 5.1 ones; DSE 6 and HCD use other
numbers for them (A64 Q64.32 item 4), so continuous paging with GROUP BY across versions needs the per-peer table that A64
asks for. Whether a page is read as a data read or a digest read was not traced; it is the normal read path of
`StorageProxy`.

**7. Drivers inside DSE 5.1.51.**

| Component | Driver and version | Pinned protocol version |
|---|---|---|
| `cqlsh` (Python) | `dse-driver` 2.11.1, a zip in `dse-db/lib`, listed in `dse-db/pylib/requirements.txt` and copied by `gradle/dist.gradle` | none by `cqlsh`: it passes a version only if `cqlshrc` section `protocol` key `version` is set. The driver default is `DSE_V2` (0x42), the driver tries lower versions down to V3 when refused |
| Java components of the server (`dse-core`, `dse-advrep`, `dse-graph-api`, `dse-dsefs` scala driver, demos) | `dse-java-driver-core` 1.8.3-dse+20201217 (`cassandraDseJavaDriverVersion`), unshaded in `dse-core`, `dse-graph-api` and `dse-dsefs`, shaded in `dse-db` | none found in these modules (searched `withProtocolVersion` and the protocol enum in their main sources) |
| `cassandra-stress` | the same driver (shaded) | option `protocolVersion`, default the value of `DSE_V1` (65), or the newest supported |
| Hadoop `CqlConfigHelper` | the same driver | only if the property `cassandra.input.native.protocol.version` is set; otherwise the driver default |
| Spark | `spark-cassandra-connector` 2.0.13 (`sparkCassandraConnectorVersion`), with its own driver excluded; the Spark dependency list maps `dse-java-driver` to version 1.9.0 | none; continuous paging is enabled only when the connection's protocol version is `DSE_V1` or above and the Spark setting is on |

The `dse-driver` 2.11.1 supports `DSE_V2`, `DSE_V1`, V5 (beta) and V4 and V3. Its beta versions need `allow_beta_protocol_version`.
A DSE 5.1 server accepts V3, V4, V5 with the beta flag, and `DSE_V1`, so a `cqlsh` from this package negotiates `DSE_V1` with a
DSE 5.1 node and V4 with an HCD 2.0 node, and does so on each new connection; a control connection to a DSE node and a
request connection to an HCD node can therefore differ unless the version is pinned. Pinning V4 in `cqlshrc` avoids that.

**Evidence.**

`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/pager/PagingState.java:74-113`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/pager/PagingState.java:138-148`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/pager/PagingState.java:151-198`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/pager/PagingState.java:379-422`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/transport/Frame.java:76-103`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/transport/Frame.java:179-201`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/transport/ProtocolVersion.java:48-95`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/transport/messages/StartupMessage.java:43-117`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:20-48`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java:156-193`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/Config.java:161-162`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:695-699`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/config/DatabaseDescriptor.java:1924-1943`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/NativeTransportService.java:78-108`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/transport/Server.java:108-108`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/transport/Server.java:465-675`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2282-2284`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2360-2416`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2647-2655`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:2801-2801`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageService.java:3009-3027`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:148-152`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:1706-1723`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:2452-2477`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StorageProxy.java:2528-2535`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/PartitionRangeReadCommand.java:431-436`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SinglePartitionReadCommand.java:1225-1228`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:256-264`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/cql3/statements/SelectStatement.java:614-636`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/cql3/statements/SelectStatement.java:690-710`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/cql3/statements/SelectStatement.java:1030-1064`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/pager/AbstractQueryPager.java:94-141`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/pager/SinglePartitionPager.java:95-101`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/pager/PartitionRangeQueryPager.java:90-126`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/filter/DataLimits.java:84-84`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/filter/DataLimits.java:392-400`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/filter/DataLimits.java:717-746`,
`bdp@5.1.51:build.properties:13-13`,
`bdp@5.1.51:build.properties:139-139`,
`bdp@5.1.51:dse-core/build.gradle:82-84`,
`bdp@5.1.51:dse-db/build.gradle:147-147`,
`bdp@5.1.51:dse-db/build.gradle:235-235`,
`bdp@5.1.51:dse-spark/build.gradle:42-43`,
`bdp@5.1.51:dse-spark/build.gradle:410-411`,
`bdp@5.1.51:dse-db/pylib/requirements.txt:6-6`,
`bdp@5.1.51:gradle/dist.gradle:209-209`,
`bdp@5.1.51:dse-db/bin/cqlsh.py:164-172`,
`bdp@5.1.51:dse-db/bin/cqlsh.py:521-525`,
`bdp@5.1.51:dse-db/bin/cqlsh.py:2352-2352`,
`bdp@5.1.51:dse-db/lib/dse-driver-internal-only-2.11.1.zip` (inside it: `dse/cluster.py:578`, `dse/cluster.py:1087-1089`,
`dse/connection.py:110`, `dse/connection.py:1180-1181`, `dse/__init__.py:160`),
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/hadoop/cql3/CqlConfigHelper.java:334-337`,
`bdp@5.1.51:dse-db/tools/stress/src/org/apache/cassandra/stress/settings/SettingsMode.java:160-160`,
`bdp@5.1.51:dse-spark/src/main/scala/com/datastax/bdp/spark/DseCassandraConnectionFactory.scala:122-132`,
`docs/dse-to-cc5/collect/answers/A64-dse-51.md`, sections Q64.32 and Q64.63.

**Confidence.** HIGH for items 1 to 5 and for the verbs of item 6. MEDIUM for the limit kinds of later pages (read from the
pager code, no run) and for the driver versions: the Java driver version is the one the build file names, and the shaded jar
was not opened. The Python driver was read from the zip in the tree.

**Notes.** The behaviour of real drivers when coordinators differ in their offer of `DSE_V1` is a later lab task. A64 Q64.32
item 6 is correct; this section only adds the V4 mark encoding and the error.
