# Answers to Q65 — DSE source for an sstable writer of big `me` in HCD 2.0

| | |
|---|---|
| Questionnaire | `Q65-me-writer-sources.md` |
| DSE version inspected | `5.1.51`: tag `5.1.51`, commit `db2fde380b9f3b3d471f4f0b36b7f437d8bbb0ba` |
| Secondary versions | `6.8.65` (tag `6.8.65`, commit `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`, full clone) and `6.9.26` (commit `0c77b67`, in `bdp/`) |
| Comparison baseline | Apache Cassandra `cassandra-3.11.3` (Q65.3 item 3) |
| Collector | Bob (collector) |
| Date | 2026-11-04 |
| Completeness | 6 answered / 6 total, 1 UNANSWERED part (the column types the downgrade tool cannot write, Q65.1 item 4) and 2 UNVERIFIED points (Q65.2 format type setter, Q65.4 cleanup of a custom file) |

Citation forms: DSE 5.1.51 is cited as `bdp@5.1.51:` followed by the path and the line range; DSE 6.8.65 the same with
`bdp@6.8.65:`; DSE 6.9.26 as `bdp/` followed by the path and the line range. In the tables below a path that starts with
`dse-db/` is meant with the prefix of the version named in that table or in the sentence above it. "Java root" means the
directory `dse-db/src/java/org/apache/cassandra`.

---

## A. What DSE has (Q65.1–Q65.4)

### Q65.1 — A tool that rewrites sstables to an older format in DSE 6

**Answer.**

1. **Yes, DSE 6.8.65 has the tool.** It is called `sstabledowngrade`. It rewrites sstables of the current DSE 6 format
   into big `me`, which DSE 5.1 reads. Files (tag `6.8.65`):

| Role | Path in the tree | Path in the package |
|---|---|---|
| Script, database module | `dse-db/bin/sstabledowngrade` | not packaged on its own |
| Script, Windows | `dse-db/bin/sstabledowngrade.bat` | not packaged on Linux |
| Script, packaged | `resources/cassandra/bin/sstabledowngrade` | `usr/bin` (Debian install file line 11) |
| Script, multi-instance | `resources/dse-multi-instance/bin/dse-ext-sstabledowngrade` | looks for the tool in `$DSE_HOME/bin`, `resources/cassandra/bin`, `resources/cassandra/tools/bin` and `/usr/bin` (lines 9-14) |
| Main class | `dse-db/src/java/org/apache/cassandra/tools/StandaloneDowngrader.java` | in the library jar |
| Base class holding the logic | `dse-db/src/java/org/apache/cassandra/tools/StandaloneRegrader.java` | in the library jar |
| Worker | `dse-db/src/java/org/apache/cassandra/db/compaction/Regrader.java` | in the library jar |
| Wrapper used by the packaged script | `dse-core/src/main/java/com/datastax/bdp/tools/ShellToolWrapper.java` | in the DSE jar |
| Packaging | `debian/dse-libcassandra.install` (line 11), `redhat/dse-libcassandra.spec` (lines 123 and 217) | |
| Change log | `dse-db/CHANGES-DSE.txt` line 93: "Add sstabledowngrade tool (DB-2756)" | |

   * `StandaloneDowngrader` extends `StandaloneRegrader`. Its `init` passes the tool name `sstabledowngrade` to the
     base class (lines 18-21), its `run` passes the target version `SSTableFormat.ossDowngradeVersion` and the
     operation type `DOWNGRADE_SSTABLES` (lines 26-29), and its `main` calls `init` and then `run` (lines 34-38).
   * The `dse-db/bin` script starts the class directly; the packaged script in `resources/cassandra/bin` starts it
     through `ShellToolWrapper` (script lines 85-86).
   * **Version written: only big `me`, never `mc` or `md`.** `BigFormat.BigVersion` has the constant
     `ossDowngradeVersion` with the value `me` (`BigFormat.java:177`); `BigFormat.ossDowngradeVersion` is at line 57;
     it is exposed by `SSTableFormat.ossDowngradeVersion` (lines 54-56) and `SSTableFormat.Type.ossDowngrade` (lines
     93-96), which gives BIG. At 6.8.65 the current big version is also `me` and the earliest supported is `ma`. The
     version history comment (`BigFormat.java:189-199`) says that `md` is the version of 3.0.18 and 3.11.4, that `me`
     adds the originating host id, and that `na` is intentionally unsupported in DSE 6.
2. **DSE 6.9.26: present.** Files compared by blob id (7 hex digits shown), 6.8.65 against 6.9.26:

| File (under `dse-db/src/java/org/apache/cassandra/` unless a full path starts with another directory) | 6.8.65 | 6.9.26 | Status |
|---|---|---|---|
| `dse-db/bin/sstabledowngrade` | `eb40791` | `eaba8f1` | differs |
| `dse-db/bin/sstabledowngrade.bat` | `8703104` | `8703104` | same |
| `resources/cassandra/bin/sstabledowngrade` | `47ade70` | `b6bf8fc` | differs |
| `resources/dse-multi-instance/bin/dse-ext-sstabledowngrade` | `07c8010` | `07c8010` | same |
| `tools/StandaloneDowngrader.java` | `2a69774` | `2a69774` | same |
| `tools/StandaloneRegrader.java` | `b70209e` | `b70209e` | same |
| `tools/StandaloneUpgrader.java` | `eefaa2b` | `eefaa2b` | same |
| `db/compaction/Regrader.java` | `8ef8106` | `8ef8106` | same |
| `db/compaction/OperationType.java` | `bfe9082` | `bfe9082` | same |
| `io/sstable/format/SSTableFormat.java` | `ef6428d` | `ef6428d` | same |
| `io/sstable/SSTableWriterCreationHelper.java` | `0050b86` | `0050b86` | same |
| `io/sstable/format/big/BigFormat.java` | `0ba4697` | `d3632a7` | differs |
| `dse-core/src/main/java/com/datastax/bdp/tools/ShellToolWrapper.java` | `720c8a9` | `720c8a9` | same |
| `dse-db/test/unit/org/apache/cassandra/tools/StandaloneRegraderTest.java` | `5146226` | `5146226` | same |
| `dse-db/test/unit/org/apache/cassandra/tools/StandaloneUpgraderTest.java` | `6bb05b6` | `6bb05b6` | same |
| `dse-db/test/unit/org/apache/cassandra/Util.java` | `08b5bc7` | `8d349ec` | differs |
| `dse-db/test/unit/org/apache/cassandra/io/sstable/LegacySSTableTest.java` | `58a6ac7` | `02cdc2d` | differs |
| `redhat/dse-libcassandra.spec` | `bb0d09f` | `63d3aff` | differs (the two lines are 121 and 215 at 6.9.26) |
| `debian/dse-libcassandra.install` | `04e9fbd` | `04e9fbd` | same |
| `dse-db/CHANGES-DSE.txt` | `d6fbfbb` | `d6fbfbb` | same |

   * **What differs in the two scripts.** At 6.8.65 the heap size is lowered when the JVM vendor is Azul or the Java
     version is 11 or higher (comment DSP-24808, about lines 41-47 and 66-72 of each script). At 6.9.26 only the Azul
     branch is left, so Java 11 gets the default of 256M.
   * **What differs in `BigFormat.java` at 6.9.26.** The tracker type is named `LifecycleNewTracker` instead of
     `SSTableTracker`, and two new version flags exist, `hasIsTransient` and `hasTokenSpaceCoverage`, both false for
     the big versions.
   * **Other files this answer cites that differ at 6.9.26** (blob ids 6.8.65 then 6.9.26): `Version.java` of the sstable
     format (`e044a3a`, `57f8d7e`), `SSTableWriter.java` (`6f91ccb`, `f96b203`), `BigTableWriter.java` (`f00a706`,
     `d577419`), `StatsMetadata.java` (`a37d5fd`, `28f1b27`), `StorageAttachedIndexGroup.java` (`e351761`, `a96d9b3`),
     `Index.java` (`e698098`, `2a1874b`), `StreamReader.java` (`8104d85`, `b0b2cb8`), `ZeroCopySSTableWriter.java`
     (`7b3c790`, `7fe2620`), `SSTableReader.java` (`0c665b4`, `af040ed`), `ColumnFamilyStore.java` (`096b4d7`,
     `1a1092d`), `Descriptor.java` (`998f5d7`, `a334786`), `TrieIndexFormat.java` (`ba905ec`, `34aaafa`),
     `CQLSSTableWriter.java` (`d1e761b`, `d4180e9`), `RangeAwareSSTableWriter.java` (`97b76c7`, `ea308ce`).
   * **Same at both tags:** `PartitionKeyRewriter.java` (`b790048`), `BackedUpSSTable.java` (`cf7acb0`),
     `MetadataCollector.java` (`6b77ec6`), `ExpirationDateOverflowHandling.java` (`b71d0ec`), `SerializationHeader.java`
     (`ed4945f`), `CacheService.java` (`06f0507`), `AbstractSSTableSimpleWriter.java` (`faf3708`),
     `SSTableTxnWriter.java` (`8e7f5a5`), `VerifyTest.java` (`81cf28f`), `CompactionManagerUpgradeSSTablesTest.java`
     (`7defe48`).
   * **The SAI file `IndexComponents.java`** (6.8.65 path `index/sai/disk/io/IndexComponents.java`) does not exist at
     6.9.26: the SAI component class there is `index/sai/disk/format/IndexComponent.java`.
3. **How it works** (offline, a command line tool; the node must be stopped for the table or the files used):
   1. The command line is `sstabledowngrade` with options, then the keyspace, the table and, optionally, a snapshot
      name. Alternatively `--sstable-files` names files or directories and then only the keyspace and table are given.
   2. `init` of `StandaloneRegrader` (lines 85-142) sets up the configuration. Without `--temp-storage` it only
      initialises the database descriptor. With `--temp-storage` it installs a configuration loader of its own
      (`RegraderConfigurationLoader`, line 665) pointing at an empty scratch directory, registers a shutdown hook that
      deletes that directory, and sets up the schema machinery (the DB-2951 workaround).
   3. `run` (lines 144-263) creates or checks the output directory (it must exist or be creatable, and be writable).
   4. It loads the table definition from the schema on disk, or applies the CQL schema files given with `--schema`
      (`executeSchemaFiles`, line 265: it creates a missing keyspace as simple replication 1 and prints "Applying
      schema CQL file <x>…" and "Loaded <n> statements from <x>"). If the table is unknown it prints "Unknown
      keyspace/table <x>.<y>".
   5. It opens the keyspace without loading its sstables, and collects the sstable descriptors (`collectDescriptors`,
      line 308). With `--sstable-files` the files are used directly (for a directory, its regular files with valid
      sstable names; only the Data component is taken and the other components are discovered; it prints "Will try
      performing upgrade/downgrade on file <x>" and "Collecting sstables in directory <x>"). Otherwise the sstable
      lister runs with the setting that throws on a bad transaction log, and selects the snapshot, the backups (with
      `-b`) or the live files.
   6. For each sstable with a Data component it reads the validation metadata. If the partitioner differs it prints
      "Error Loading <x>: sstable uses partitioner '<x>', which is incompatible to '<x>'" and exits with 1.
   7. It opens each reader without validation. An sstable already at the target version is skipped (its reference is
      released). It prints "Found <n> sstables to rewrite."
   8. For each remaining reader it opens an **offline** lifecycle transaction (type `DOWNGRADE_SSTABLES`) and builds a
      `Regrader`. With `-o` it builds the offline variant, with a rate limiter from `-t`; otherwise the plain
      constructor writes into the source file's directory. It calls the `regrade` method with the flags for `-k` and
      `--keep-generation`.
   9. `Regrader.createOfflineRegrader` (lines 76-96) requires the transaction to be offline, builds the directories
      object for the output directory, creates it, and continues the generation numbers from the maximum found there
      (lister with the throwing setting).
   10. `Regrader.createCompactionWriter` (lines 98-128) builds the new descriptor with `ColumnFamilyStore.newSSTableDescriptor`
       (a new generation; incrementing in offline mode) and creates the writer with `SSTableWriter.create`, passing the
       replaced sstable (key estimate, level, repair information, NodeSync information and serialization header
       statistics are taken from it: `SSTableWriterCreationHelper.toReplace`, lines 98-138), the index groups of the
       table, and the tracker of the transaction.
   11. `regrade` (lines 130-182) prints "Rewriting <x> to <type>/<version>.", builds an `SSTableRewriter`, reads
       through the compaction strategy scanners and a `CompactionIterator`, writes every partition with the writer's
       `append`, and finishes the writer. At the end it prints "Rewrite of <x> to <type>/<version> complete."
   12. On any exception from a rewrite it prints "Error rewriting <x>: <x>" and exits with 1; the reader's self
       reference is released in a finally block. After the last sstable it waits up to 5 minutes for compactions to
       finish, waits for deletions, and exits with 0. Any outer exception prints its message and exits with 1.
   * **Snapshot first: no.** The tool takes no snapshot. The caller must keep the sources (`-k`) or take a backup.
   * **In place or new directory.** By default the new files go next to the source files, in the same directory. With
     `-o <dir>` they go into a new parent directory (the keyspace and table layout is created below it).
   * **The replaced files.** Without `-k` the source sstable is deleted through the transaction when the rewrite
     finishes, as in any rewrite. With `-k` (`--keep-source`) it is kept. With `--keep-generation` the new file gets the
     generation of the old one; that is an error together with `-k` unless `-o` is given.
   * **The transaction log.** The tool opens an offline lifecycle transaction for each sstable, so the usual
     `txn` log file is written for the rewrite and removed at its end (A64 Q64.10 describes the log format). Because the
     transaction is offline, no node state is touched.
   * **Index sstables.** Secondary indexes are not rewritten as separate sstables. The writer gets the table's index
     groups: `SSTableWriter.create` (`SSTableWriter.java:96-139`) asks each group for a flush observer, with
     `getFlushObserver` and a call to `begin`, and adds the group's components to the writer. For SAI that is
     `StorageAttachedIndexGroup.getFlushObserver` (line 202; if it fails it logs an error and marks all indexes as not
     queryable) and `getComponents` (line 227; the static one at line 264), which adds the per-sstable components
     `GroupComplete`, `TokenValues`, `OffsetsValues` and `GroupMeta` and the per-index ones. SAI components are
     `CUSTOM` components named `SAI_<…>.db` (`index/sai/disk/io/IndexComponents.java:63-66`). So the output of the tool
     is a big `me` sstable that also carries the SAI files of the destination, which DSE 5.1 does not know (Q65.4).
     Legacy secondary indexes (the CFS-backed ones) are separate tables and need their own run.
   * **Options** (`StandaloneRegrader.java`, definition lines 606-640, parsing lines 402-597):

| Option | Meaning |
|---|---|
| `-b`, `--backups` | rewrite incremental backups |
| `-h`, `--help` | help |
| `--debug` | show stack traces |
| `-k`, `--keep-source` | do not delete the source sstables |
| `-o`, `--output-dir` | parent output directory; default the source directory |
| `-t`, `--throughput` | limit in MB per second; default unlimited |
| `--keep-generation` | keep the generation number of the source |
| `--sstable-files` | comma separated files or directories; snapshots and backups are not supported with it |
| `--schema` | comma separated CQL schema files; valid only with `--sstable-files` |
| `--temp-storage` | an empty scratch directory (deleted at exit); needs `--schema`; default a new directory below the Java temp directory |

   * **Argument rules and messages.** With `--sstable-files` exactly 2 positional arguments are needed (keyspace and
     table); otherwise 2 or 3 (the third is the snapshot). Messages: "Missing arguments", "Too many arguments",
     "Snapshots cannot be combined with the -b/--backups option.". Other errors: `--backups` together with
     `--sstable-files`; `--keep-source` together with `--keep-generation` without `-o` (the text says the options are
     exclusive); `--schema` without `--sstable-files` ("not supported without"); `--temp-storage` without `--schema`;
     a scratch directory that is not empty ("is not empty, but must be empty").
4. **What it refuses or drops.**
   * **Refuses**: a wrong partitioner (message above); an unknown table; the argument errors above; the same
     format type with `--keep-generation` in the source directory, with the text "Cannot keep generation for sstable <x>
     if source and target version <x> types are equal and the output directory is the source directory"; corrupt input
     that trips an assertion, with the text "Illegal input has been generated, most probably due to corruption in the
     input sstables … Try scrubbing the sstables by running sstablescrub <ks> <table>".
   * **Drops**, by writing `me` with the `me` version flags: no maximum compressed length, no pending repair, no
     metadata checksum, the old bloom filter format, no NodeSync metadata, no maximum column value lengths, no
     partition-level deletion marker, no zero copy, no encrypted indexes or metadata. The statistics serializer
     (`StatsMetadata.java`, size at 505-540, serialize at 548-640, deserialize near 714-739) writes NodeSync information,
     maximum column value lengths, the partition-level deletion marker and the pending repair id only when the version
     flag is true, so they are dropped. The repaired-at time is kept.
   * **Deletion times and TTLs.** In `me` the deletion time of a cell and of a partition is a 32-bit signed value (the
     partition deletion serializer writes an int, then a long, `DeletionTime.java:162-168`), the same as in DSE 6, so
     the tool has no code of its own for them. `Cell.NO_DELETION_TIME` is the maximum int and `Cell.MAX_DELETION_TIME`
     is one less. The overflow policy of `ExpirationDateOverflowHandling` (system property
     `cassandra.expiration_date_overflow_policy`: reject, cap without warning, or cap) applies at write time of new
     expiring cells; the tool does not check it again.
   * **Tombstones and expired cells.** `Regrader.RegradeController` (lines 184-196) sets the garbage-collection limit to
     the maximum int and a purge evaluator that never purges, so every tombstone is kept; expired TTL cells are turned
     into tombstones (`AbstractCell.java:84-101`) but not removed.
   * **UNANSWERED: new column types.** No code in `StandaloneRegrader` or `Regrader` checks the column types of the
     table. Searched in both files for "encrypt", "nodesync", "isTransient" and "pending", and in the writer path for a
     type check. The serialization header writes the type names of the columns (`SerializationHeader.java:426-437`, 505),
     so a table that uses a type DSE 5.1 does not know (for example the vector type, present in `db/marshal` at 6.9.26)
     would be written but could not be read by DSE 5.1. This was not traced further.
   * **Tests at 6.8.65.** `StandaloneRegraderTest` has `regraderInvalidArguments` (line about 52),
     `regradeWrongPartitioner` (about 160) and `downgradeUpgradeRoundtripWithSchemaCqlTest` (about 196), which runs
     `bin/sstabledowngrade` and `bin/sstableupgrade` with `-k`, `-o`, `--schema`, `--sstable-files` and `--temp-storage`
     and asserts "Found 1 sstables to rewrite.", "Loaded 1 statements from <x>", "Rewrite of", "to big/me", that the
     scratch directory is gone and that the output version is `me`. `StandaloneUpgraderTest` has two tests, one ignored
     for DB-4183.

**Evidence.** `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/tools/StandaloneDowngrader.java:18-38`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/tools/StandaloneRegrader.java:85-265`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/tools/StandaloneRegrader.java:402-640`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/db/compaction/Regrader.java:76-196`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java:57-199`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableFormat.java:54-96`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/SSTableWriterCreationHelper.java:98-138`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableWriter.java:96-139`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/index/sai/StorageAttachedIndexGroup.java:202-264`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java:505-739`;
`bdp@6.8.65:dse-db/bin/sstabledowngrade`; `bdp@6.8.65:resources/cassandra/bin/sstabledowngrade:41-86`;
`bdp@6.8.65:dse-db/CHANGES-DSE.txt:93`; blob ids from `git rev-parse 6.8.65:<path>` in the full clone and
`git -C bdp rev-parse HEAD:<path>`.

**Confidence.** HIGH for items 1 to 3 and for the version written; MEDIUM for item 4 (no refusal on column types was
found, which is an absence).

**Notes.** The tool is a rewrite through the compaction machinery, not a byte-level converter: tombstones and expired
cells survive, but whatever DSE 5.1 cannot store (see the UNANSWERED item) is the caller's check. The tool does not run
`nodetool` or take a snapshot. Output sstables carry SAI component files when the table has SAI indexes (Q65.4 answers
what DSE 5.1 does with them).

---

### Q65.2 — Other DSE 6 code that writes big `m*`

**Answer.**

**No setting or system property makes DSE 6 write big `m*` sstables by default.**

1. The chooser of the format is `SSTableFormat.Type.current`, which gives the trie index format (`SSTableFormat.java`
   about line 88). `SSTableFormat.streamWriteFormat` gives `Type.current` (lines 64-69), with the comment that streamed
   sstables are written in the trie format regardless of the source format. The default descriptor is built by
   `ColumnFamilyStore.newSSTableDescriptor` from the latest version of the current format (line 1039 at 6.8.65; lines
   1022-1050 at 6.9.26).
2. The classes that can write big `m*`:

| Class (Java root) | What chooses the version | Components / notes |
|---|---|---|
| `db/compaction/Regrader`, `tools/StandaloneDowngrader`, `tools/StandaloneRegrader` | the target version passed by the caller; `ossDowngradeVersion` (`me`) for the tool | the only production writer of `me`; all components of Q65.3 plus index components |
| `tools/StandaloneUpgrader` | the latest version of the current format (line 39) | not a writer of `me` |
| `streaming/ZeroCopySSTableWriter` | the version of the source sstable (`ZeroCopySSTableWriter.java:136`) | streams a copy of the components as received; the test instance uses the current version |
| `com/datastax/bdp/db/backups/sstables/BackedUpSSTable` | the version of the backup metadata (lines 60 and 111) | restore of backups |
| `tools/PartitionKeyRewriter` | the writer factory of the input descriptor (line 116); the output descriptor takes the input's format type | offline tool; writes whatever format and version the input has |
| `io/sstable/CQLSSTableWriter` and `io/sstable/AbstractSSTableSimpleWriter` | format type defaults to the current one; `setSSTableFormatType` (`AbstractSSTableSimpleWriter.java:52-55`) can change it and is called from `CQLSSTableWriter.java:520-521` only when the builder's `formatType` is not null | the builder field starts as null and no builder method that sets it was found; the descriptor then uses the latest version of that type, which for big is `me`. UNVERIFIED that any caller sets it |
| `streaming/StreamReader` (`StreamReader.java:198`) | `streamWriteFormat`, the trie index | does not write big |

3. **Test helper.** `Util.rewriteToFormat` (test `Util.java:923-935` at 6.8.65, through `Regrader`), with arguments for
   the table, the version, upgrading or not, keep originals and keep generation. Users: `VerifyTest` (line 564),
   `LegacySSTableTest` (6.8.65 lines 242, 311, 678, 688 and the methods for the upgrade-downgrade-upgrade round trip,
   the same directory with keep generation, and the round trip with keep generation), `CompactionManagerUpgradeSSTablesTest`
   (line 143), `AsyncReadTest`, `SSTableScannerTest`, `AsyncSSTableScannerTest`, `GuardrailWarningOnSSTableWriteTester`
   and the microbenchmarks `ReadTest` and `ReadTestSplitPartitions`.
4. **Other uses of the BIG constant that are not writers:** `SerializationHeader.java:436` (a special case for the index
   kind with BIG), `SSTableReader.java:1067` and `1072`, `CacheService.java:485`, and the test `KeyCacheInfoTest`.
5. **Streaming to a DSE 5.1 peer.** No streaming writer for a 5.1 peer was found: stream writes use the trie format.
   Searches (identical at 6.8.65 and 6.9.26, the second with `git -C bdp grep`), over `*/src/*` and `*/test/*`:
   `SSTableFormat\.Type\.BIG|BigFormat\.(latestVersion|instance|getInstance)|ossDowngrade`;
   `getWriterFactory|newSSTableDescriptor|streamWriteFormat`; `rewriteToFormat`.

**Evidence.** `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableFormat.java:54-96`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/db/ColumnFamilyStore.java:1039`;
`bdp/dse-db/src/java/org/apache/cassandra/db/ColumnFamilyStore.java:1022-1050`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/streaming/ZeroCopySSTableWriter.java:136`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/streaming/StreamReader.java:198`;
`bdp@6.8.65:dse-db/src/java/com/datastax/bdp/db/backups/sstables/BackedUpSSTable.java:60-111`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/tools/PartitionKeyRewriter.java:116`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/AbstractSSTableSimpleWriter.java:52-55`;
`bdp@6.8.65:dse-db/src/java/org/apache/cassandra/io/sstable/CQLSSTableWriter.java:520-521`;
`bdp@6.8.65:dse-db/test/unit/org/apache/cassandra/Util.java:923-935`;
`bdp/dse-db/src/java/org/apache/cassandra/io/sstable/SerializationHeader.java:436`.

**Confidence.** MEDIUM. The search was by text over the source trees; the one open point is whether any caller of the
format type setter of `CQLSSTableWriter` sets BIG (UNVERIFIED).

**Notes.** On a DSE 6 node the only way to get big `me` in the data directory is the downgrade tool, or restoring a
backup or copying files made at that version.

---

### Q65.3 — The DSE 5.1.51 write path of a big `me` sstable

**Answer.**

1. **Components written and the code that writes each.** The component set of a big writer is built by
   `SSTableWriter.components` (`SSTableWriter.java:155-176`): Data, primary index, Statistics, Summary, TOC and the
   digest component of the latest version (CRC32 for `me`); the bloom filter is added when its false positive chance is
   below 1.0; the compression info is added when compression is on, otherwise the CRC component. A64 Q64.8 gives the
   component names and the statistics layout; they are not repeated here. Paths are under the Java root at
   `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/`.

| Component | Class and method | Lines |
|---|---|---|
| Data | `io/sstable/format/big/BigTableWriter`, method `append` writes the partition: the key and header through `db/ColumnIndex` (`writePartitionHeader`), then the rows; bytes go through the data file writer, a `CompressedSequentialWriter` or a `ChecksummedSequentialWriter` | `BigTableWriter.java:154-201`; constructor 84-107 |
| CompressionInfo | `io/compress/CompressedSequentialWriter.flushData` calls `CompressionMetadata.Writer.addOffset`; the writer is opened, filled (`addOffset`), given its header (`writeHeader`: parameters, then chunk offsets as longs) and finished (`doPrepare`) | `CompressedSequentialWriter.java:131-175`; `io/compress/CompressionMetadata.java:332-408` |
| Digest (CRC32) | `io/util/ChecksumWriter.writeFullChecksum`, called from `CompressedSequentialWriter.java:321` and `ChecksummedSequentialWriter.java:71` | `ChecksumWriter.java:91-101` |
| CRC | `io/util/ChecksummedSequentialWriter.flushData` writes one int checksum for each buffer through `ChecksumWriter.appendDirect`; the chunk size is written first by `writeChunkSize` | `ChecksummedSequentialWriter.java:34-51`; `ChecksumWriter.java:43-89` |
| Index | `BigTableWriter.IndexWriter.append`: key with a short length, then `RowIndexEntry.Serializer.serialize` | `BigTableWriter.java:473-492`; `db/RowIndexEntry.java:265` |
| Filter | `IndexWriter.flushBf` calls `utils/FilterFactory.serialize`, which calls `utils/BloomFilterSerializer.serialize` | `BigTableWriter.java:497-512`; `FilterFactory.java:38-41`; `BloomFilterSerializer.java:35-38` |
| Summary | `IndexWriter.doPrepare` calls `SSTableReader.saveSummary`, which calls `IndexSummary.IndexSummarySerializer.serialize`: minimum index interval, entry count, off-heap size, sampling level and size at full sampling, then first and last key with a length | `BigTableWriter.java:530-545`; `SSTableReader.java:962-982`; `io/sstable/IndexSummary.java:269` onward |
| Statistics | the transactional proxy of the writer calls `writeMetadata` with `finalizeMetadata`; `MetadataSerializer.serialize` writes the component count, the type and position pairs, then each component | `BigTableWriter.java:374-390, 414-425`; `SSTableWriter.java:313-318`; `io/sstable/metadata/MetadataSerializer.java:52-75` |
| TOC | `SSTable.appendTOC`, one component name per line | `BigTableWriter.java:386`; `io/sstable/SSTable.java:297-309` |

   * **Digest against CRC.** For compressed files the checksum of each chunk is written inline after the chunk and is
     part of the full digest. For uncompressed files each buffer checksum goes to the separate CRC file and is not part
     of the digest (comment in `ChecksumWriter.java:55-62`).
   * **Statistics content.** The `me` fields end with the originating host id, written as a flag byte and 16 bytes
     (`StatsMetadata.java:272-275` and `320-323`; serializer at 241-340). The column header sits in
     `SerializationHeader.Component` (encoding statistics, key type, clustering types, static columns, regular columns,
     each with its type names written at line 505; `SerializationHeader.java:426-437`).
2. **Classes that serialize rows, cells, tombstones and the row index.**
   * `db/rows/UnfilteredSerializer`: flags at lines 101-119 (end of partition 0x01, marker 0x02, has timestamp 0x04,
     has TTL 0x08, has deletion 0x10, has all columns 0x20, has complex deletion 0x40, and the extended flag for a
     shadowable deletion 0x02); the main `serialize` at 121-140; the static row at 141; the row at 148-205; the row body
     at 210; the range tombstone marker at 278-296 (the 0x02 flag, the clustering bound, sizes, then one deletion time
     for a bound or two for a boundary); the end of partition at 411.
   * Deletion times in rows and markers are written by `SerializationHeader.writeDeletionTime` (timestamp and local
     deletion time, each as a variable-length offset from the minimum in the encoding statistics; lines 151-170).
   * `db/rows/Cell.Serializer.serialize` (class at 188, flag masks at 190-194: deleted 0x01, expiring 0x02, empty value
     0x04, use row timestamp 0x08, use row TTL 0x10; method at 196-233).
   * `db/DeletionTime.Serializer.serialize` (a local deletion time as an int, then marked-for-delete-at as a long;
     lines 156-161; the live constant at line 43).
   * The partition row index: `db/ColumnIndex.buildRowIndex` (108-117), `writePartitionHeader` (the key, the partition
     deletion at line 122, the static row at 127), each row at line 249, the end of partition at 272. The index entry
     classes are in `db/RowIndexEntry.java` (402, 752-780, 901-934) and `io/sstable/IndexInfo.Serializer.serialize` (line
     99).
   * The serialization header: `SerializationHeader.Component.Serializer.serialize` (line 426).
3. **DSE-only changes, against Apache Cassandra 3.11.3.** The public clone of `cassandra-3.11.3` was made outside both
   DSE trees and outside this repository, checked with `git describe --tags` (printed `cassandra-3.11.3`), compared file
   by file over the directories `io/sstable`, `io/compress`, `io/util`, `db/rows`, `db/lifecycle`, `utils/obs` and
   `utils` bloom filter files, plus `db/ColumnIndex`, `db/RowIndexEntry`, `db/DeletionTime` and
   `db/SerializationHeader` (171 files: 105 identical, 60 different, 6 only in DSE), then checked again and deleted.
   * **Byte-identical to Apache 3.11.3:** `CompressedSequentialWriter`, `ChecksumWriter`, `ChecksummedSequentialWriter`,
     `UnfilteredSerializer`, `DeletionTime`, `BloomFilter`, `BloomFilterSerializer`, `FilterFactory`, `IndexInfo`,
     `IndexSummary`, `SSTable`, `CompactionMetadata`, `ValidationMetadata`, `MetadataType`, `MetadataComponent`,
     `IMetadataComponentSerializer` and every file of `utils/obs`.
   * **Only in DSE:** `io/sstable/SSTableHeaderFix`, `io/sstable/format/MMappedDiskAccessModeDecider`,
     `io/compress/BufferRecycler`, `db/rows/ColumnDefinitionVersionComparator`, `db/rows/ThrottledUnfilteredIterator`,
     `db/lifecycle/SSTableTracker`.
   * **Different (about 60 files)**, among them `BigFormat`, `BigTableWriter`, `SSTableWriter`, `Version`,
     `StatsMetadata`, `MetadataCollector`, `MetadataSerializer`, `IMetadataSerializer`, `LegacyMetadataSerializer`,
     `IndexSummaryBuilder`, `ColumnIndex`, `RowIndexEntry`, `SerializationHeader`, `Component`, `Descriptor`,
     `CompressionMetadata`, `SequentialWriter`, `BufferedDataOutputStreamPlus`, `FileUtils`, `SSTableReader`,
     `SSTableRewriter`, `Cell`, `AbstractCell`, `BufferCell`, `ComplexColumnData`, `EncodingStats`,
     `RangeTombstoneBoundaryMarker`, `LogFile`, `LogRecord`, `LogReplicaSet`, `LogTransaction`, `Tracker`.
   * **The changes that matter for a writer of `me`:**
     1. `BigFormat`: current version `me`; the extra flags `hasAccurateMinMax` (`md` and higher) and
        `hasOriginatingHostId` (`me` and higher); the earliest supported version is `jb` (`BigFormat.java:113-114`).
     2. `BigTableWriter`: the new sstable is tracked through `SSTableTracker` (line 82) instead of the lifecycle
        transaction; the memory-mapping decision goes through `MMappedDiskAccessModeDecider` (line 100); the loop that
        calls the `SSTableWriteWarning` listeners in `maybeLogLargePartitionWarning` (lines 208-225); the
        `IndexSummaryBuilder` takes the descriptor as a fourth argument (line 460).
     3. `StatsMetadata`: the new field for the originating host id (line 67) with the serialization above.
     4. `MetadataCollector`: the originating host id comes from the local host id of the storage service (lines 105, 125,
        140, 240); commit log intervals are merged only from sstables with the same host id (lines 125-140).
     5. `IndexSummaryBuilder`: size limit logic, rounding of the minimum index interval, extra error and debug logs.
     6. Smaller: `ColumnIndex` reads the column index cache size once; `RowIndexEntry` uses DSE's histogram class;
        `CompressionMetadata` checks for a negative chunk index; `Component.parse` and
        `Descriptor.componentFromFilename` exist; the metadata rewrite method is public;
        `SerializationHeader.Component.buildComponentForTools` exists; `Cell` has `withSkippedValue` and
        `updateDeletionTime`; `SSTableRewriter` has a shared transaction and different key cache migration.
   * **No DSE-only encryption or compression hook** was found in the write path classes: a search for "encrypt" over
     the 5.1.51 directories `io/sstable`, `io/compress`, `db/rows`, `io/util` found nothing; the encrypting compressors
     are in DSE core (A64 Q64.9). A search for `DB-` or `DSP-` ticket tags in `BigTableWriter`, `StatsMetadata`,
     `MetadataCollector` and `IndexSummaryBuilder` found none.

**Evidence.** All lines above are in `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/` and the files named in the
tables and bullets, for example `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigTableWriter.java:82-545`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableWriter.java:155-318`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:101-411`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/rows/Cell.java:188-233`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/ColumnIndex.java:108-272`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/SerializationHeader.java:151-505`,
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java:241-340`. The comparison with
Apache 3.11.3 is the file-by-file comparison above (output kept by the collector).

**Confidence.** HIGH for items 1 and 2; MEDIUM for item 3 (the comparison covered the directories listed, not the whole
tree, so a DSE-only change in a file outside them would be missed).

**Notes.** "Byte-identical" means the Apache file and the DSE file have the same bytes; "different" lists are by class
name, not by line. The clone was deleted after the second `describe` check.

---

### Q65.4 — Files DSE 5.1.51 does not know

**Answer.** A64 Q64.7 (the start check is number 11 of 16 and refuses `nb`, `oa` and trie sstables), Q64.10 (transaction
logs) and Q64.13 (starting with newer files) apply; they are cited, not repeated. Paths are under the Java root at
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/`.

**Item 1: a file named like `me-1-big-SAI+aa+<x>.db` in a table directory.**

1. At startup `service/StartupChecks.checkSSTablesFormat` (lines 372-443, the check at `StartupChecks.java:84-99`) walks
   the data directories. It skips directories named `snapshots` and `backups`, the commit log, saved caches and hints
   directories (lines 411-419), and ignores an unreadable `lost+found`.
2. It looks at every file whose name ends in `.db` and is not a legacy temporary name (`Descriptor.isValidFile`,
   `Descriptor.java:205-208`). `TOC.txt` and `Digest.crc32` never end in `.db`, so they are not looked at.
3. For each such file it parses the name with `Descriptor.fromFilename` (`Descriptor.java:261-334`) and asks whether the
   descriptor is compatible. The name is split at `-`: the last piece is the component and is not interpreted at this
   point; then comes the generation (a non-numeric piece is taken as the format type and validated by
   `SSTableFormat.Type.validate`, lines 281-286), then the version, which must be lower-case letters (`Version.java:37,
   96-98`). `me-1-big-SAI+aa+<x>.db` splits into `me`, `1`, `big` and `SAI+aa+<x>.db`: version `me`, generation 1,
   format `big`. The version `me` is compatible, so **the file is not refused**: ignored by this check.
4. A file is added to the invalid list only when it is not compatible or when parsing throws. A component name that itself
   contains a `-` would shift the pieces and make the parse fail, which would refuse the start with the text of
   Q64.7: "Detected unreadable sstables <x>, please check NEWS.txt and ensure that you have upgraded through all required
   intermediate versions, running upgradesstables" (`StartupChecks.java:434-440`, error kind wrong disk state). The
   example in the questionnaire has no extra dash. The actual SAI names at 6.8.65 are of the form `SAI_<…>.db` (see
   Q65.1), which have no dash in the component part either.
5. **When the table is opened.** The `ColumnFamilyStore` constructor (lines 435-440) lists the directory with
   the sstable lister of `Directories` (the setting that ignores transaction log errors, temporary files skipped) and
   passes the result to `SSTableReader.openAll`.
   The lister's filter (`db/Directories.SSTableLister.getFilter`, `Directories.java:766-820`) calls
   `SSTable.tryComponentFromFilename` (`SSTable.java:176-186`). That gives nothing for a name that does not parse, and
   the file is then ignored. For a name that parses it adds the component to the descriptor's component set (line 812),
   if keyspace and table match. The unknown component name becomes a component of type `CUSTOM`
   (`Component.Type.fromRepresentation` falls back to custom, `Component.java:77-87`; `Component.parse`,
   `Component.java:162-192`, line 187).
6. The lister is `db/lifecycle/LogAwareFileLister` (`LogAwareFileLister.java:45-160`): it lists all non-directory files
   and then classifies them by the transaction logs.
7. `SSTableReader.open` (`SSTableReader.java:486-562`) requires only the Data, the primary index (when validating) and
   the Statistics components. The other components, the custom one included, are carried in the set and never read.

   **Result for item 1: ignored; no warning, no refusal.**

**Item 2: a `TOC.txt` that lists a component DSE 5.1 does not know.**

1. The startup load does **not** read `TOC.txt`: it uses the components found by the lister (item 1).
2. `SSTable.componentsFor` (`SSTable.java:191-215`) reads it through `readTOC` (`SSTable.java:278-292`) and turns each
   line into a component of the type found by name, custom if unknown. If the file of that component does not exist, it
   logs an error with the text "Missing component: <x>" (the full file name) and skips it; if it exists it is added.
   No refusal. If `TOC.txt` is missing, `discoverComponentsFor` (line 217 onward) finds only the known types (custom is
   excluded) and rewrites the TOC.
3. `componentsFor` is used only by `SSTableReader.open` for a descriptor alone (line 386) and `openNoValidation` (line
   403), i.e. by the offline tools (`SSTableExport`, `SSTablePartitions`, `SSTableExpiredBlockers`,
   `SSTableOfflineRelevel`).

   **Result for item 2: at startup the TOC is not read; at tool time an unknown component with an existing file joins
   the set (ignored), and an unknown one without a file logs "Missing component: <x>".**

**What happens when DSE 5.1 deletes or cleans such a table.**

1. `SSTable.delete` (`SSTable.java:103-121`) deletes every component of the set, a custom one included.
2. The transaction log tidier (`db/lifecycle/LogTransaction.SSTableTidier.run`, `LogTransaction.java:333-356`) deletes the
   Data file and then deletes the components found by `discoverComponentsFor`, which does not include custom ones.
   UNVERIFIED beyond that call: the log record, however, deletes every file whose name starts with the base name of the
   sstable (`LogRecord.getExistingFiles`, `LogRecord.java:295-301`; `LogFile.deleteRecordFiles`, `LogFile.java:384-393`),
   and `LogFile.removeUnfinishedLeftovers` (lines 115-139) uses it, so a leftover custom file with that base name is removed
   at the next start.
3. The transaction log checks the number of files and their last update time (`LogFile.verifyRecord`, lines 205-235, and
   the corrupted last record variant, 237-248). A custom file whose modification time is later than the recorded one
   makes the record invalid, with the message "Unexpected files detected for sstable [<x>]: last update time [<x>] should
   have been [<x>]", and that can stop the start (A64 Q64.10).
4. `ColumnFamilyStore.scrubDataDirectories` (`ColumnFamilyStore.java:645-705`) removes temporary directories, runs
   `LifecycleTransaction.removeUnfinishedLeftovers` (a bad log fails the start with "Cannot remove temporary or obsoleted
   files …", lines 656-661), and for each listed sstable whose Data file is missing or empty logs the warning "Removing
   orphans for <x>: <x>" (line 683) and deletes every listed component, the custom one included.

**Evidence.** `bdp@5.1.51:dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:84-99, 372-443`;
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/sstable/Descriptor.java:205-334`;
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/sstable/Component.java:77-192`;
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/sstable/SSTable.java:103-309`;
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/Directories.java:766-820`;
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/lifecycle/LogAwareFileLister.java:45-160`;
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/ColumnFamilyStore.java:435-440, 645-705`;
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableReader.java:386-562`;
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/lifecycle/LogTransaction.java:333-356`;
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/lifecycle/LogRecord.java:295-301`;
`bdp@5.1.51:dse-db/src/java/org/apache/cassandra/db/lifecycle/LogFile.java:115-248, 384-393`.

**Confidence.** HIGH for items 1 and 2 at startup and table open; MEDIUM for the cleanup paragraph.

**Notes.** Nothing was run: this is reading only. The chain "ignored by the start check, carried as a custom component,
removed with the sstable by the log record" is why SAI files left by HCD 2.0 do not by themselves stop DSE 5.1; the
refusal comes from the sstable version of the Data file (`nb`, `oa`, trie), as in Q64.7.

---

## B. Test data (Q65.5)

### Q65.5 — DSE tests and test sstables of version `me`

**Answer.**

1. **Test sstables of version `me` at 5.1.51.** One tree: `dse-db/test/data/legacy-sstables/me/legacy_tables/`, 8
   directories, **64 files, 701,495 bytes** in total. All files are named `me-1-big-<Component>`, 8 per directory
   (CompressionInfo, Data, Digest.crc32, Filter, Index, Statistics, Summary, TOC):

| Directory | Files | Bytes |
|---|---|---|
| `legacy_me_clust` | 8 | 170,137 |
| `legacy_me_clust_compact` | 8 | 170,168 |
| `legacy_me_clust_counter` | 8 | 170,646 |
| `legacy_me_clust_counter_compact` | 8 | 170,455 |
| `legacy_me_simple` | 8 | 4,970 |
| `legacy_me_simple_compact` | 8 | 5,012 |
| `legacy_me_simple_counter` | 8 | 5,033 |
| `legacy_me_simple_counter_compact` | 8 | 5,074 |

   * The largest file is 157,553 bytes (the index of `legacy_me_clust`).
   * No `me` sstables exist outside `legacy-sstables/me`.
   * **Other legacy directories at 5.1.51** (files): `jb` 64, `ka` 142, `la` 64, `ma` 64, `mb` 64, `mc` 72, `md` 64,
     `me` 64, plus `Keyspace1` 24 and `legacy_tables` 8 at the top of `legacy-sstables` (598 files in all).
   * **Other test data of the sstable family at 5.1.51:** `bloom-filter` 17 files, `invalid-legacy-sstables` 32,
     `invalid-sstables` 8 (`mc`), `legacy-commitlog` 26, `migration-sstables` 59 (`la`),
     `negative-local-expiration-test` 64 (`mc`, 32 files, and `ka`), `serialization` 100.
   * **DSE-only test data: none.** There are no SAI, NodeSync or encrypted sstables in the 5.1.51 test tree. The
     DSE-only `me` field (the originating host id) has no sstable in the test data; `MetadataSerializerTest.java:101`
     builds it in memory.
   * The data is read with the system property `legacy-sstable-root` (`dse-db/build.gradle:377`; the invalid ones with
     `invalid-legacy-sstable-root`, line 378).
2. **5.1.51 tests that write or read `me`** (paths under `dse-db/test/unit/org/apache/cassandra/`):
   * `io/sstable/LegacySSTableTest.java`: the list of legacy versions is `me`, `md`, `mc`, `mb`, `ma`, `la`, `ka`, `jb`
     (line 92). Tests (line): load legacy CQL tables (148), the shallow load (156), streaming the legacy tables (179),
     reverse iteration of a legacy indexed sstable (188), the legacy indexed sstable with static columns (207),
     `test14766` (228), `test14803` (253), multi-block range tombstones (273), inaccurate min/max (299), verify old
     sstables (320), illegal cell names (337 and 371), generating sstables (655, ignored; it writes the current version
     into `legacy-sstables/<version>`, line 693), and the misplaced tombstone / row duplication test (755).
   * `io/sstable/metadata/MetadataSerializerTest.java`: the serialization round trip with the latest big version
     (about line 62), `testMaReadMe` (line 136: `ma` reads `me`), and the older reads-newer pairs.
   * `db/RowIndexEntryTest.java` (latest big version at lines 135 and 408-462) and `io/sstable/GlobalTidyConcurrencyTest.java`
     (line 142).
   * Writer tests in `io/sstable/`: `BigTableWriterTest`, `SSTableWriterTest`, `SSTableWriterTestBase`,
     `SSTableRewriterTest`, `CQLSSTableWriterTest`, `CQLSSTableWriterClientTest`, `SSTableLoaderTest`, `DescriptorTest`,
     `IndexSummaryBuilderLoggingTest`, `SSTableHeaderFixTest`, `SSTableCorruptionDetectionTest`, and
     `format/SSTableFlushObserverTest`; in `io/compress/`: `CompressedSequentialWriterTest`; in `io/util/`:
     `ChecksummedSequentialWriterTest`. They write at the current version, which is `me`.
   * **No test of a downgrader exists at 5.1.51**: there is no `Regrader` in that tree. `StandaloneUpgraderTest` is there
     (same blob at 6.8.65).
3. **The tool of Q65.1 at 6.8.65.**
   * Tests: `StandaloneRegraderTest` (three tests, Q65.1 item 4) and `StandaloneUpgraderTest`; library users:
     `VerifyTest.java:564`, `CompactionManagerUpgradeSSTablesTest.java:143`, and `LegacySSTableTest` (lines 242, 311,
     678, 688).
   * The list of legacy versions at 6.8.65 is `bb`, `ba`, `ad`, `ac`, `aa`, `me`, `md`, `mc`, `mb`, `ma` (line 120; `na`
     is commented out), and the list for the upgrade, downgrade, upgrade round trip is the same (line 121).
   * **Test sstables of `me` at 6.8.65** (`dse-db/test/data/legacy-sstables/me/legacy_tables/`): none of the 64 files of
     5.1.51 is identical to a file at 6.8.65.

| Directory | Files | Bytes |
|---|---|---|
| `legacy_me_clust` | 24 | 510,506 |
| `legacy_me_clust_counter` | 8 | 169,489 |
| `legacy_me_simple` | 24 | 15,040 |
| `legacy_me_simple_counter` | 8 | 5,066 |
| `legacy_me_tuple` | 24 | 18,173 |

   * Total at 6.8.65: **88 files, 718,274 bytes**; the same 88 files by blob id at 6.9.26. The directory
     `legacy_me_tuple` holds the generations 3025, 31111 and 5149.
   * File counts of other formats under `legacy-sstables` at 6.8.65: `aa` 73, `ac` 33, `ad` 33, `ba` 33, `bb` 56, `ca`
     33, `cb` 33 (65 at 6.9.26), `cc` 40, `ma` 72, `mb` 72, `mc` 88, `md` 72, `me` 88, `na` 72, `nb` 56.

**Evidence.** `git ls-tree -r -l 5.1.51` on `dse-db/test/data/legacy-sstables/me/` in the full clone and the same for `6.8.65`
(counts and sizes added up by directory); `bdp@5.1.51:dse-db/test/unit/org/apache/cassandra/io/sstable/LegacySSTableTest.java:92-755`;
`bdp@5.1.51:dse-db/test/unit/org/apache/cassandra/io/sstable/metadata/MetadataSerializerTest.java:62-136`;
`bdp@5.1.51:dse-db/build.gradle:377-378`;
`bdp@6.8.65:dse-db/test/unit/org/apache/cassandra/io/sstable/LegacySSTableTest.java:120-121`;
`bdp@6.8.65:dse-db/test/unit/org/apache/cassandra/tools/StandaloneRegraderTest.java`.

**Confidence.** HIGH for the counts and sizes (taken from the tree listing); MEDIUM for the line numbers of the tests.

**Notes.** Sizes are the blob sizes in git, not the size on disk.

---

## C. Copy the files (Q65.6)

### Q65.6 — The branch `dse-me-writer-sources`

**Answer.**

* Branch: `dse-me-writer-sources` of github.com/eolivelli/cassandra, an orphan branch with one root commit.
* Commit: `7c64b3467c91ead69ac66baa9313f944cd3af636` (the push printed it, and the remote listing printed the same).
* Files per tag: `5.1.51` 258; `6.8.65` 144; `6.9.26` 21; plus `FILES.md` 1.
* Total: **424 files, 5,157,255 bytes** (the 423 files of the list, plus `FILES.md`).
* Skipped files: **none**. No file was over 1 MB and no file was third-party.
* Header check: five files had neither the Apache header nor a DataStax copyright in their first 30 lines, and all five
  were kept because they are DSE's own build, packaging or change-log files: `dse-db/build.gradle` (5.1.51),
  `debian/dse-libcassandra.install` (6.8.65), `dse-db/CHANGES-DSE.txt` (6.8.65), `redhat/dse-libcassandra.spec` (6.8.65
  and 6.9.26).
* What the 5.1.51 files are: the directories `io/sstable`, `io/compress`, `io/util`, `db/rows`, `db/lifecycle` and
  `utils/obs`, the files named in the questionnaire (serialization header, column index, row index entry, deletion time,
  the bloom filter files of `utils`), the other 5.1.51 files cited in Q65.3 and Q65.4, the tests of Q65.5 and the 64
  test sstable files of `me`. The 6.8.65 files are the tool of Q65.1 (scripts, classes, packaging, tests) with the other
  files cited in Q65.1 and Q65.2 and the 88 test sstable files of `me`. The 6.9.26 files are the 21 files that differ
  from 6.8.65 (Q65.1 item 2), with the SAI component class that replaces the 6.8.65 one.
* Checks that ran: C5 printed only the branch name and `staged-done` (no unexpected file, no name matching the
  credential list, no file over 1 MB, no staged blob different from the blob in the DSE tree), and its search for private
  keys and passwords printed nothing. `FILES.md` lists tag, path, lines, bytes and blob id for each file and holds no
  machine path. The worktree, the list file and the local branch were removed by C7; the branch stays on the remote.

**Evidence.** Output of blocks C1 to C7 as listed above.

**Confidence.** HIGH.

**Notes.** The push printed GitHub's hint to open a pull request; none was opened and none must be (the branch is never
merged). Nothing was pushed to any other branch or remote for this copy.
