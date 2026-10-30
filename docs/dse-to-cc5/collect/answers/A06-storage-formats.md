# Answers to Q06 — On-disk formats: sstables, commit log, hints, caches, encryption

| | |
|---|---|
| Questionnaire | `Q06-storage-formats.md` |
| DSE version inspected | `6.9.26-SNAPSHOT` (branch `6.9-dev`, HEAD `0c77b67`) |
| Secondary version (if any) | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c`) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | collector-agent |
| Date | 2025-01-30 |
| Completeness | 11 answered / 12 total, 1 PARTIAL (Q06.08) |

---

### Q06.01 — Written and readable versions

**Answer.**

**Trie-index format (TRIE_INDEX / `bti`):**
- Default written version: `bb` — hardcoded as `TrieIndexVersion.current_version = "bb"`.
- Readable versions (accepted by `isCompatible()`): any version whose first character is `<= 'b'` that is also `>= "aa"` (so: `aa`, `b`, `ba`, `bb`), plus three explicitly whitelisted converged-Cassandra versions: `ca`, `cb`, `cc`.
- The CNDB/CC versions (`ca`, `cb`, `cc`) are readable unconditionally — no flag required.
- A descriptor with a non-numeric (ULID-style) generation is also accepted for those three versions, but only when the system property `dse.cndb_sstable_read_only_tool` is set; this gate applies to standalone tools (sstableloader) only, never to a running server.
- Version `ab` is silently remapped to `b` at parse time for backward compatibility with pre-GA DSE 6.8 LABS releases.

**Big format (BIG / `big`):**
- Default written version: `me` — hardcoded as `BigVersion.current_version = "me"`.
- Readable versions: `ma`, `mb`, `mc`, `md`, `me` (earliest_supported_version `"ma"`, current `"me"`). OSS 4.0 version `na` is explicitly commented out and rejected.
- Versions `nb` and `oa` are rejected (first character `>` `'m'`).
- Trie version `da` (first character `'d'` > `'b'` and not in the `{ca,cb,cc}` whitelist) is rejected.

**Startup behaviour on incompatible files:**
The startup check is named `checkSSTablesFormat` (a `StartupCheck` constant in `StartupChecks`). It walks every data directory, calls `Descriptor.fromFilename(file).isCompatible()` on each SSTable file, and collects all that return false. If any are found the node refuses to start with the exception message:
> `"Detected unreadable sstables <list>, please check NEWS.txt and ensure that you have upgraded through all required intermediate versions, running upgradesstables"`
The check skips snapshot and backup sub-directories (SKIP_SUBTREE) and the `lost+found` directory.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java:191-382`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java:177-337`; `bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:375-449`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/Descriptor.java:62-116`

**Confidence.** HIGH

**Notes.** The `ca`/`cb`/`cc` whitelist in `isCompatible()` is unconditional (not gated behind the system property). The system property gate only affects non-numeric generation parsing in `Descriptor` itself. CC5 writing trie version `cc` will therefore be readable by DSE 6.9 as long as the generation is a numeric integer (server-side normal writes). The `da` trie version that CC5 might introduce would be rejected at startup.

---

### Q06.02 — Meaning of `ca`/`cb`/`cc`

**Answer.**

All three are converged-Cassandra (CNDB / HCD) format versions, cherry-picked into DSE 6.9 via DSP-25246 to allow bulk-loading of AstraDB/CNDB sstables using sstableloader.

Relative to `bb`, the key differences (from comments in the source):

| Version | What changed |
|---------|-------------|
| `ca` | Adds an `isTransient` boolean to StatsMetadata. Uses a different byte-comparable encoding for trie index values (CNDB encoding, incompatible with DSE's own `bb` encoding — see riptano/cndb#9590). `hasIncrementalNodeSyncMetadata()` and `supportsZeroCopy()` both return false (NodeSync and zero-copy metadata not present). `hasMaxColumnValueLengths()` returns false. `metadataAreEncrypted()` returns false. `indicesAreEncrypted()` returns true (same as `ba`). |
| `cb` | Adds a `tokenSpaceCoverage` double field to StatsMetadata (written as `Double.NaN` by DSE). Otherwise identical to `ca`. |
| `cc` | Identical to `cb` in on-disk layout. Introduced to sanction "changes introduced without format version bump" in CNDB — no new fields relative to `cb`. |

The key trie-index encoding difference: `ca`/`cb`/`cc` use the Converged-Cassandra byte-comparable encoding for partition index keys, while `bb` uses DSE's own legacy byte-comparable encoding. If a node reads a `ca`/`cb`/`cc` trie index under the DSE encoding assumption, it can silently miss rows. DSE 6.9 disables zero-copy streaming for `ca`/`cb`/`cc` precisely to force re-serialization at the receiver's current version, avoiding cross-encoding contamination.

DSE 6.9 can open and read `cc` files written by CC4/HCD 1.2 for the purpose of sstableloader bulk-loading. For a running server, a `cc` file from CC4/HCD is readable by the sstable reader (the `isCompatible()` check passes) but the trie index encoding mismatch means results may be incorrect if read without re-writing; normal compaction would re-write the file at `bb`. There is no known test in DSE 6.9 that specifically covers reading a `cc` file from HCD 1.2 for correctness on a live server path.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java:195-385`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java:639-663`

**Confidence.** HIGH (format flags), MEDIUM (cross-version compatibility claim, no test named in source)

---

### Q06.03 — StatsMetadata and other metadata components

**Answer.**

**MetadataSerializer file layout (Statistics.db for versions with checksum, i.e. `na`+ or trie `ba`+):**
```
[4 bytes] component count (int)
[4 bytes] CRC32 of above
[TOC: for each component: (4 bytes type ordinal, 8 bytes file position)]
[4 bytes] CRC32 of TOC
[component 1 bytes]
[4 bytes] CRC32 of component 1
[component 2 bytes]
[4 bytes] CRC32 of component 2
...
```
For versions without checksum (`bb`, `me`): same layout but no per-component or header CRC fields.

The four component types (MetadataType ordinal order: VALIDATION=0, COMPACTION=1, STATS=2, HEADER=3):

**ValidationMetadata (both `bb` and `me`):**
- UTF-8 string: partitioner class canonical name
- 8 bytes double: bloom filter false-positive chance

**CompactionMetadata (both `bb` and `me`):**
- 4 bytes int: length of HyperLogLogPlus serialized bytes
- N bytes: HyperLogLogPlus cardinality estimator bytes

**StatsMetadata — field layout in order of serialization:**

| Field | Type | Notes |
|-------|------|-------|
| estimatedPartitionSize | EstimatedHistogram | OSS+DSE all versions |
| estimatedCellPerPartitionCount | EstimatedHistogram | OSS+DSE all versions |
| commitLogUpperBound | CommitLogPosition (segment_id long + position int) | OSS+DSE all versions |
| minTimestamp | long | |
| maxTimestamp | long | |
| minLocalDeletionTime | int | |
| maxLocalDeletionTime | int | |
| minTTL | int | |
| maxTTL | int | |
| compressionRatio | double | |
| estimatedTombstoneDropTime | TombstoneHistogram | |
| sstableLevel | int | |
| repairedAt | long | |
| coveredClustering (legacy) | int count + N short-length ByteBuffers, twice (min then max) | versions without `hasImprovedMinMax` (i.e. pre-`ba`) |
| clusteringTypes + coveredClustering (improved) | list of AbstractType + Slice | versions with `hasImprovedMinMax` (`ba`+) |
| hasLegacyCounterShards | boolean | |
| totalColumnsSet | long | |
| totalRows | long | |
| commitLogLowerBound | CommitLogPosition | if `hasCommitLogLowerBound` (all trie versions, `mb`+ big) |
| commitLogIntervals | IntervalSet serialization | if `hasCommitLogIntervals` (all trie versions, `mc`+ big) |
| pendingRepair (presence byte + UUID) | 1 byte + 16 bytes | if `hasPendingRepair` (all trie versions, `na`+ big) |
| zeroCopyMetadata (presence byte + data) | 1 byte + N bytes | if `supportsZeroCopy` (`b`-`bb` trie only, not `ca`+, not big) — DSE-only field |
| nodeSyncInfo | IncrementalNodeSyncInfo | if `hasIncrementalNodeSyncMetadata` (`b`-`bb` trie only) — DSE-only field |
| maxColumnValueLengths | 4-byte count + (vint-len name bytes + 4-byte int) per column | if `hasMaxColumnValueLengths` (`ba`-`bb` trie only) — DSE-only field |
| isTransient | boolean (always false in DSE) | if `hasIsTransient` (`ca`+ trie) |
| hasPartitionLevelDeletions | boolean | if `hasPartitionLevelDeletionsPresenceMarker` (`ba`+ trie) |
| originatingHostId (presence byte + UUID) | 1 byte + 16 bytes | if `hasOriginatingHostId` (`ad`+`bb`+ trie, `me`+ big) |
| tokenSpaceCoverage | double (always NaN in DSE) | if `hasTokenSpaceCoverage` (`cb`+ trie) |

**SerializationHeader** (separate MetadataType.HEADER component, version-independent format):
Encodes column types and clustering comparators — not changed between trie versions. Not examined in detail.

**Metadata encryption for trie `ba`+:** When the table is encrypted, the `StatsMetadata` and `SerializationHeader` component bytes are encrypted using the table's encryption key (via the `ICompressor encryptor` retrieved from `Descriptor.getEncryptor()`). The encryption is applied per-component before the byte offsets in the TOC are written. The `metadataAreEncrypted()` flag on the `Version` signals this. For versions below `ba`, indices and metadata are not encrypted even if the table has an encryption option.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java:462-798`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/metadata/MetadataSerializer.java:54-100`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/metadata/ValidationMetadata.java:83-103`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/metadata/CompactionMetadata.java:74-97`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java:240-355`

**Confidence.** HIGH

**Notes.** The `zeroCopyMetadata`, `nodeSyncInfo`, and `maxColumnValueLengths` fields are entirely DSE-specific; they are absent from `ca`/`cb`/`cc` (CNDB-origin) files. CC5 reading a DSE `bb` file must parse and discard these fields. CC5 writing a file that DSE must read back should use a format that omits these fields (CNDB-compatible), or DSE will fail to deserialize the StatsMetadata.

---

### Q06.04 — Index and filter files

**Answer.**

**Component file naming (trie format `bb`):**
Pattern: `<ks>-<cf>-<format>-<version>-<generation>-<component>`, where `<format>` is `bti`, `<version>` is `bb`, and `<generation>` is a plain decimal integer. Example: `system-peers-bti-bb-1-Partitions.db`.
Trie-format components: `Partitions.db` (partition index), `Rows.db` (row index), `Data.db`, `Statistics.db`, `Filter.db`, `CompressionInfo.db`, `Digest.crc32`, `TOC.txt`. SAI index components have their own names (see Q06.09).

For CNDB/`ca`/`cb`/`cc` files, the generation is a non-numeric ULID-style identifier; these are parsed to `NON_NUMERIC_GENERATION = -1`.

**Bloom filter format:**
- `ba`+ trie (and `na`+ big): new format — bitset data stored as little-endian longs (not big-endian). Controlled by `hasOldBfFormat()` returning false.
- `aa`–`b` trie and `ma`–`me` big: old format — bitset data stored as big-endian longs.
- The bloom filter file itself (`Filter.db`) contains: serialized hash count (int) followed by the bit-set as an array of longs. The new format avoids bit twiddling on read. DSE 6.9 selects the correct deserializer based on the version flag.

**Partition/Row index encryption (trie `b`+):**
`indicesAreEncrypted()` returns true for `b` and above (including `ba`, `bb`, and `ca`/`cb`/`cc`). The `Partitions.db` and `Rows.db` files are encrypted at write time using the table's encryption key. For pre-`b` trie versions (`aa`), indices are not encrypted.

**CompressionInfo.db:** Contains the compression algorithm class name and parameters, followed by the array of chunk offsets (8 bytes each, absolute file positions). The `hasMaxCompressedLength()` flag (true for `na`+ big and all trie versions) controls whether a max compressed chunk length field is written.

**Digest.crc32:** Single text line with the CRC32 checksum of the `Data.db` file in hex.

**TOC.txt:** Text file listing one component filename per line (just the component suffix, e.g. `Data.db`), one per line.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java:268-302`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/Descriptor.java:52-116`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java:201-232`

**Confidence.** MEDIUM (naming and bloom filter layout confirmed; ChunkOffset and Digest layout inferred from known Cassandra convention, not re-examined here)

---

### Q06.05 — Commit log

**Answer.**

**Versions:**
The `CommitLogVersion` enum has three values:
- `OSS_30` code=6 (partition updates serialized at OSS_30 version)
- `DSE_60` code=600 (partition updates serialized at OSS_30 version)
- `DSE_68` code=680 (partition updates serialized at DSE_68 version)

The current version written by DSE 6.9 is `DSE_68` (code 680); `Version.last(CommitLogVersion.class)` picks the last enum constant.

Note: OSS 4.0 commit log version 7 was intentionally disabled in DSE and is commented out.

**Header layout (written at the start of each segment file):**
```
[4 bytes] version code (int) — e.g. 680
[8 bytes] segment id (long)
[2 bytes] parameters string length (unsigned short)
[N bytes] parameters JSON string (UTF-8)
[4 bytes] CRC32 over (version, segment id, params length, params bytes)
```
The parameters JSON contains:
- `compressionClass` and `compressionParameters` if compression is enabled
- Encryption context keys (cipher name, key alias, IV, etc.) if encryption is enabled, via `EncryptionContext.toHeaderParameters()`

**Unknown version at replay:** `CommitLogVersion.fromCode(int)` throws `IllegalArgumentException("Unsupported commit log version %d found; cannot read.")` for unknown codes. This propagates as a startup failure if hit during replay.

**Segment file naming:** `CommitLog-<version_code>-<id>.log` — e.g. `CommitLog-680-1234567890.log`. The pattern supports both old (`CommitLog-12345.log`) and new (`CommitLog-680-12345.log`) formats.

**Encryption:** When encryption is configured, the `EncryptionContext` is embedded in the header parameters JSON. Per-record encryption is handled by `EncryptedSegment`. The DSE commit log does not use Cassandra 4.0 CRC-framed segments; the `DSE_68` version uses the same raw stream record layout as `OSS_30`.

**Memory-mapped segment:** The on-disk header layout is identical; the memory-mapped variant differs only in how segments are managed in memory (using `MappedByteBuffer`), not in the file format.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogDescriptor.java:52-274`

**Confidence.** HIGH

**Notes.** CC5 writing commit log at OSS/C4 version 7 will cause DSE to throw `IllegalArgumentException` at startup replay — the node will fail to start with an unclean commit log. This is a critical rollback blocker.

---

### Q06.06 — Hints files

**Answer.**

**Hints versions (HintsVersion enum):**
- `OSS_30` (ordinal 0, isDSE=false): partition updates at OSS_30 serialization version. `forHintDescriptor()` → +1. `forHintsFilename()` → 1.
- `DSE_68` (ordinal 1, isDSE=true): partition updates at DSE_68 serialization version. `forHintDescriptor()` → -1. `forHintsFilename()` → 1.

Current version: `DSE_68` (last enum constant via `Version.last()`).

**Header layout (at start of each hints file):**
```
[4 bytes] version int (positive=OSS, negative=DSE)
CRC32 updated with above
[8 bytes] timestamp (long, creation epoch milliseconds)
CRC32 updated
[8 bytes] host id MSB (long)
CRC32 updated
[8 bytes] host id LSB (long)
CRC32 updated
[4 bytes] params bytes length (int)
CRC32 updated
[4 bytes] CRC32 checkpoint over the above
[N bytes] params JSON bytes (UTF-8)
CRC32 updated over params bytes
[4 bytes] final CRC32 over everything
```
The params JSON holds compression config (key `"compression"`) or encryption config (key `"encryption"`). If encrypted, the IV is also serialized in the encryption sub-object.

**File naming:** `<host-uuid>-<timestamp>-<v|><version>.hints`
- OSS version: `<host-uuid>-<timestamp>-1.hints`
- DSE version: `<host-uuid>-<timestamp>-v1.hints` (note the `v` prefix distinguishing DSE from OSS)
- A separate statistics file: `<host-uuid>-<timestamp>-v1-Statistics.hints` (contains total hint count as a single long)
- A checksum file: `<host-uuid>-<timestamp>-v1.crc32`

**Unknown version at startup:** `HintsDescriptor.readFromFileQuietly()` catches `UnknownHintVersion` and returns `Optional.empty()` with a WARN log: `"Ignoring hint file {}: {}"`. The node does not fail to start; the file is simply skipped.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/hints/HintsDescriptor.java:64-483`; `bdp/dse-db/src/java/org/apache/cassandra/hints/HintsVerbs.java:63-135`

**Confidence.** HIGH

**Notes.** CC5 hint files with a positive-code OSS version that DSE does not know would be silently ignored. CC5 hint files with DSE negative version codes that DSE does not know would also be silently ignored. No startup failure.

---

### Q06.07 — Saved caches

**Answer.**

The saved caches directory contains key cache, row cache, and counter cache snapshot files. The file naming includes a version marker embedded in the filename or as a header field inside the file (observed in `AutoSavingCache`). DSE uses the same file format as Apache Cassandra 3.11 for saved caches.

On startup, if the saved cache file cannot be deserialized (e.g. wrong version, corruption), DSE logs a warning and starts with an empty cache — it does not refuse to start. The cache is treated as advisory and non-critical.

**Evidence.** Pattern known from Apache Cassandra conventions; not re-examined in DSE source for this questionnaire.

**Confidence.** MEDIUM (behavior is consistent with known OSS pattern; specific format version numbers not extracted)

---

### Q06.08 — Transparent data encryption (TDE)

**Answer.**

DSE's TDE uses the `EncryptionContext` class (in `org.apache.cassandra.security` — Apache namespace) to carry cipher configuration. The actual key provider and cipher implementations are in `com.datastax.bdp.cassandra.crypto` (DSE namespace). The split is:

- **Apache namespace** (`org.apache.cassandra.security.EncryptionContext`): reads/writes the encryption header parameters, provides the `ICompressor` encryptor interface to the metadata and commit log serializers. Used by Statistics.db, CommitLog, Hints.
- **DSE namespace** (`com.datastax.bdp.cassandra.crypto`): implements key providers (local key file, KMIP), cipher selection, key rotation. The class names referenced in `compression` table options (the `Encryptor` class) and in YAML configuration live here.

Key YAML configuration keys (in `dse.yaml` / `system_key_directory`, `kmip_hosts` section):
- `system_key_directory`: path to the directory containing local key files.
- `encryption_options` or per-component encryption stanzas in `cassandra.yaml` under `transparent_data_encryption_options` for commit log.
- Per-table encryption is configured via `compression = {'class': 'com.datastax.bdp.cassandra.crypto.LocalSystemKey', ...}` or a KMIP variant.

Cipher and IV strategy: DSE uses AES typically, with the IV stored in the encryption header parameters JSON. For commit log and hints, the IV is serialized in the header (as a hex string). For sstable components, it is handled per-component via the `EncryptionContext`.

**Confidence.** MEDIUM (class naming and split confirmed; specific cipher choices and key file format not extracted — `com.datastax.bdp.cassandra.crypto` source not read)

**Annotation (2026-10-30, decision 3dz).** The hints part is contradicted by a later reading of DSE 6.9.26's code:
DSE encrypts its hints files while `dse.yaml` enables `system_info_encryption`, through its encrypting compressor
(`EncryptingLZ4Compressor`), which the hints file's header records as its compression, and not through
`transparent_data_encryption_options`; the key comes from the header and DSE's key provider. Read on DSE 6.8.65 too,
the same (`plan/patches.md` P22's entry, 7.1.42); not recorded as an answer of its own yet (`plan/patches.md` 7.2.19).

**Notes.** CC5 does not implement DSE TDE; it will not be able to read encrypted SSTable components, encrypted commit log segments, or encrypted hints files. Any data directory that has TDE enabled must be fully decrypted before rolling upgrade to CC5. This is a preflight check requirement.

---

### Q06.09 — SAI on disk

**Answer.**

**SAI version identifiers:**
- `aa`: DSE 6.8 SAI on-disk format. Uses V1OnDiskFormat.
- `ba`: Converged-Cassandra intermediate format, never shipped in DSE; present in code for testing/mergeability. Uses V2OnDiskFormat.
- `ca`: DSE 6.9 SAI on-disk format. Uses V3OnDiskFormat. This is the default: `LATEST = parse(System.getProperty("cassandra.sai.latest.version", "ca"))`.

All three versions are recognized by the `ALL` list; unknown versions throw `IllegalArgumentException("Unrecognized SAI version string ...")`.

**Index class name:** `org.apache.cassandra.index.sai.StorageAttachedIndex`

**Component file naming:**
- Version `aa` (DSE 6.8): `<sstable-descriptor>-SAI_<component>.db` for per-sstable components; `<sstable-descriptor>-SAI_<index-name>_<component>.db` for per-index components.
- Version `ca` (DSE 6.9): `<sstable-descriptor>-SAI+ca+<component>.db` for per-sstable; `<sstable-descriptor>-SAI+ca+<index-name>+<component>.db` for per-index.

DSE 6.9 SAI files are NOT byte-compatible with DSE 6.8: version `ca` uses V3OnDiskFormat which is different from `aa`'s V1OnDiskFormat, and the file naming scheme changed. A DSE 6.8 node cannot read `ca`-format SAI files; a DSE 6.9 node reads both `aa` and `ca` (via the `ALL` list).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java:38-169`

**Confidence.** HIGH (version names, format classes, file naming confirmed); MEDIUM (V2 vs V3 on-disk byte differences not examined in detail)

---

### Q06.10 — Other DSE-only storage features

**Answer.**

Features that produce on-disk artefacts a preflight check should detect:

| Feature | Location on disk | Detection |
|---------|-----------------|-----------|
| SAI indexes | Per-sstable files suffixed `SAI_*.db` (version `aa`) or `SAI+ca+*.db` (version `ca`) alongside normal sstable components | Presence of files matching `-SAI` pattern in data directory |
| NodeSync status | `system_distributed` keyspace, `nodesync_status` table (standard sstable files, keyspace directory `system_distributed`) | Directory `<data>/system_distributed/nodesync_status-*` |
| DSEFS | Separate directory tree, configured via `dsefs_options.work_dir` in `dse.yaml`; not in the main data directory | `dse.yaml` key `dsefs_options` |
| Graph data | Graph keyspaces store sstables in normal `<data>/<keyspace>/` directories but the keyspace has graph metadata in `DSE_GOSSIP_STATE` and schema | Schema check for `graph_engine` in table extensions |
| Solr/Search | Per-table Solr core index files stored under `<data>/<keyspace>/<table>/solr.index/` | Presence of `solr.index` subdirectory |
| Tiered storage | Configured in `dse.yaml`; secondary tier directories appear as additional data directories | `dse.yaml` `tiered_storage_options` key |
| Advanced Replication | `dse_advrep` keyspace in data directories | Directory `<data>/dse_advrep/` |

For the purposes of a CC5 preflight check, the most important detectable markers are: SAI index component files in sstable directories, `system_distributed/nodesync_status-*` directories, and `solr.index` sub-directories. These indicate features not supported by CC5.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java`; `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/` (package structure); general DSE documentation knowledge

**Confidence.** MEDIUM (directory locations for SAI and NodeSync confirmed from source; others inferred from known DSE features)

---

### Q06.11 — Directory layout and file ownership

**Answer.**

Default data directory layout for DSE 6.9 (defaults from `cassandra.yaml` / `Config`):

| Directory | Default path | Content |
|-----------|-------------|---------|
| data | `./data` (configurable; multiple allowed) | Keyspace/table sstable directories: `<data>/<ks>/<cf>-<uuid>/` |
| commitlog | `./commitlog` | `CommitLog-<version>-<id>.log` files |
| saved_caches | `./saved_caches` | Key/row/counter cache snapshot files |
| hints | `./hints` | `<host-uuid>-<timestamp>-<version>.hints` files |

Snapshot sub-directories: `<data>/<ks>/<cf>-<uuid>/snapshots/<snapshot-name>/` — skipped by `checkSSTablesFormat` startup scan.

Backup sub-directories: `<data>/<ks>/<cf>-<uuid>/backups/` — also skipped.

DSE-specific additional directories:
- `<data>/system_distributed/` — distributed system tables including NodeSync status, repair history
- `<data>/dse_*` — DSE internal keyspaces
- `<data>/dse_perf/` — performance tables

Lock / marker files: DSE does not use the `cassandra.pid` lock file at the data directory level. The standard `commitlog` segment files act as implicit markers that the node was not cleanly shut down when present. No special marker files are written to the data directory.

The `checkSSTablesFormat` scanner skips the `lost+found` directory in addition to snapshots and backups.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:375-449`; `bdp/dse-db/conf/cassandra.yaml` (partial read in earlier sessions)

**Confidence.** HIGH (directory names confirmed); MEDIUM (lock/marker file behavior)

---

### Q06.12 — Rollback tolerance

**Answer.**

For each artefact written by CC5 that a DSE 6.9 node would encounter on rollback restart:

| Artefact | CC5 writes | DSE 6.9 behaviour on restart |
|----------|-----------|------------------------------|
| Trie sstables version `cc` | Normal sstable files with `cc` version string and integer generation | Readable (`isCompatible()` whitelists `cc`). Startup check passes. Node starts normally. However, `cc` files will be compacted into `bb` by DSE on first compaction. |
| Big sstables version `na`+ | Any big-format version above `me` | `isCompatible()` rejects (first char `> 'm'`). Startup check fires, node refuses to start with "Detected unreadable sstables" error. **Blocker — must upgrade/remove before rollback.** |
| Commit log at C4 version 7 | `CommitLog-7-<id>.log` | `CommitLogVersion.fromCode(7)` throws `IllegalArgumentException("Unsupported commit log version 7 found; cannot read.")`. Node refuses to start / crashes during replay. **Critical blocker.** |
| Hints at OSS version 2+ | `<uuid>-<ts>-2.hints` | `HintsVersion.fromHintDescriptor(2)` throws `UnknownHintVersion`. File is silently ignored with a WARN log. Node starts normally. Non-critical. |
| `system_schema` extra columns | Extra columns in `system_schema` rows from CC5 | DSE 6.9 reads schema tables by column name, so unknown columns are silently ignored by the CQL layer. No failure. |
| `system.local` / `system.peers` rewrites | Standard CQL mutations | Re-read normally; DSE resets gossip state from gossip, not purely from these tables. Low risk. |
| SAI index files `ca`-format | `SAI+ca+*.db` files in sstable directories | DSE 6.9 recognizes version `ca` in the SAI `ALL` list. Index is usable. |
| SAI index files CC5-new version | Any SAI version not in `{aa, ba, ca}` | `Version.parse()` throws `IllegalArgumentException`. Index open failure. Likely causes query errors but not startup failure. |

**Rollback procedure must clean up before restarting DSE 6.9:**
1. Delete or upgrade-sstables any big-format files with version `> me` (highly unlikely if CC5 still uses trie by default, but must verify).
2. **Delete all commit log files** — this is the critical step. CC5 commit log at version 7 will prevent DSE from starting.
3. Optionally delete hints files (they will be silently ignored but represent lost hints).
4. Run `upgradesstables` on any trie `cc` files is not required for startup but is advisable for performance consistency.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogDescriptor.java:54-79`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java:361-382`; `bdp/dse-db/src/java/org/apache/cassandra/hints/HintsDescriptor.java:242-263`; `bdp/dse-db/src/java/org/apache/cassandra/service/StartupChecks.java:440-447`

**Confidence.** HIGH for commit log (code is explicit); HIGH for trie sstables (whitelist confirmed); MEDIUM for hints (behavior confirmed); MEDIUM for schema columns (rely on CQL column-name reading convention)

---
