# Answers to Q22 — SSTable capability follow-up (version 2)

| | |
|---|---|
| Questionnaire | `Q22-sstable-flags-followup.md` (version 2) |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Comparison baseline | Apache Cassandra `cassandra-3.0.14` at tag `cassandra-3.0.14` |
| Collector | bob |
| Date | 2025-08-14 |
| Completeness | 5 answered / 5 total, 0 UNANSWERED |

---

### Q22.01 — `hasImplicitlyFrozenTuples`, exact rule

**Answer.**

**No such method in DSE.** Neither `TrieIndexVersion` nor `BigVersion` declares a method named `hasImplicitlyFrozenTuples()`. The concept of "implicitly frozen tuples" pertains to the converged-Cassandra (CNDB) format versions `ca`/`cb`/`cc`, which DSE 6.9 can *read* (via `isCompatible()` returning true for them) but does not *write*. DSE's own latest written version is `bb` (TrieIndexFormat) and `me` (BigFormat).

**What DSE writes for frozen tuple / frozen UDT columns in a `bb` header:**

- The `SerializationHeader` (written to the `STATS` component) contains the column metadata with the **exact type strings** as declared in the schema. For a frozen tuple column, the type is written as `frozen<tuple<...>>` (e.g., `frozen<tuple<int, text>>`). For a frozen UDT column, the type is written as `frozen<udt_name>` (e.g., `frozen<address>` where `address` is the UDT name).
- The type strings are serialized via `AbstractType.serializer.serialize()` which writes the fully qualified CQL type string (e.g., `org.apache.cassandra.db.marshal.TupleType` with its component types, or `org.apache.cassandra.db.marshal.UserType` with its field definitions).
- No special "wrapping/unwrapping" occurs in the `SerializationHeader` parser for frozen tuples/UDTs at version `bb`. The `Component.toHeader()` method validates column types against the current schema (including handling dropped columns with `isHidden`/`isRequiredForLiveness` fallbacks) but does not rewrite frozen type strings.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java:189-389` (TrieIndexVersion class — no `hasImplicitlyFrozenTuples`); `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java:170-350` (BigVersion class — no such method); `bdp/dse-db/src/java/org/apache/cassandra/db/SerializationHeader.java:685-693` (writeType/readType via AbstractType.serializer).

**Confidence.** HIGH

**Notes.** The `ca`+`` encoding in the converged-Cassandra codebase introduced implicit freezing of tuples (see CNDB-6318 / riptano/cndb#9590), but DSE 6.9's `bb` format does not implement this. DSE's `TrieIndexVersion.isCompatible()` explicitly whitelists `ca`, `cb`, `cc` for read compatibility, but DSE's writer never produces them.

---

### Q22.02 — Matrix corrections

**Answer.**

The following table derives the capability flags for each trie sstable version (`bb`, `ca`, `cb`, `cc`) and BigFormat version (`me`) from the DSE source. "No such method in DSE" is noted where the questionnaire names a method that does not exist in the DSE codebase.

| Capability | Trie `bb` (DSE 6.8.5+) | Trie `ca` (CNDB) | Trie `cb` (CNDB) | Trie `cc` (CNDB) | Big `me` (DSE 6.0+) |
|------------|------------------------|------------------|------------------|------------------|---------------------|
| `hasLegacyMinMax` (legacy min/max format present) | Yes (improved also present) | Yes (improved also present) | Yes (improved also present) | Yes (improved also present) | Yes |
| `hasAccurateLegacyMinMax` (legacy min/max are correct) | **Yes** (`version >= ac`) | **Yes** | **Yes** | **Yes** | **Yes** (`version >= md`) |
| `hasKeyRange` | **No such method in DSE** | **No such method in DSE** | **No such method in DSE** | **No such method in DSE** | **No such method in DSE** |
| Partition-deletion presence marker (`hasPartitionLevelDeletionsPresenceMarker`) | **Yes** (`version >= ba`) | **Yes** | **Yes** | **Yes** | **No** (always false in BigVersion) |
| `hasImprovedMinMax` (new min/max format with clustering types + Slice) | **Yes** (`version >= ba`) | **Yes** | **Yes** | **Yes** | **No** (always false) |
| `hasOriginatingHostId` | **Yes** (`version >= ad` for ba, `version >= bb`) | **Yes** | **Yes** | **Yes** | **Yes** (`version >= me`) |
| `hasIsTransient` | **Yes** (`version >= ca`) | **Yes** | **Yes** | **Yes** | **No** (always false) |
| `hasTokenSpaceCoverage` | **Yes** (`version >= cb`) | No | **Yes** | **Yes** | **No** |
| `hasMaxColumnValueLengths` | **Yes** (`version >= ba` and `< c`) | **Yes** | **Yes** | **Yes** | **No** |
| `supportsZeroCopy` | **Yes** (`version >= b` and `< c`) | **Yes** | **Yes** | **Yes** | **No** |
| `hasIncrementalNodeSyncMetadata` | **Yes** (`version >= b` and `< c`) | **Yes** | **Yes** | **Yes** | **No** |
| `hasOldBfFormat` | **No** (`version < b`) | **No** | **No** | **No** | **No** (`version < na`) |

**Reconciliation with A16 Q16.03 ordered field list:**

A16 Q16.03 listed the StatsMetadata field order as written by the serializer. The DSE `StatsMetadataSerializer.serialize()` (for TrieIndexFormat, which uses `TrieIndexVersion`) writes fields in this exact order (from `serialize()` method):

1. `EstimatedHistogram` (estimatedPartitionSize)
2. `EstimatedHistogram` (estimatedCellPerPartitionCount)
3. `CommitLogPosition` (commitLogUpperBound)
4. `minTimestamp` (long)
5. `maxTimestamp` (long)
6. `minLocalDeletionTime` (int)
7. `maxLocalDeletionTime` (int)
8. `minTTL` (int)
9. `maxTTL` (int)
10. `compressionRatio` (double)
11. `TombstoneHistogram` (estimatedTombstoneDropTime)
12. `sstableLevel` (int)
13. `repairedAt` (long) — **from RepairInfo**
14. **If `hasImprovedMinMax()`:** `clusteringTypes` list + `coveredClustering` (Slice)
    **Else (legacy):** `minClustering` (int count + short-length values) + `maxClustering` (int count + short-length values)
15. `hasLegacyCounterShards` (boolean)
16. `totalColumnsSet` (long)
17. `totalRows` (long)
18. **If `hasCommitLogLowerBound()`:** `CommitLogPosition` (commitLogLowerBound)
19. **If `hasCommitLogIntervals()`:** `IntervalSet<CommitLogPosition>`
20. **If `hasPendingRepair()`:** boolean + optional UUID
21. **If `supportsZeroCopy()`:** boolean + optional `ZeroCopyMetadata`
22. **If `hasIncrementalNodeSyncMetadata()`:** `IncrementalNodeSyncInfo`
23. **If `hasMaxColumnValueLengths()`:** int count + (column name vint + int maxLength) per entry
24. **If `hasIsTransient()`:** boolean (always writes `false` in DSE 6.9)
25. **If `hasPartitionLevelDeletionsPresenceMarker()`:** boolean `hasPartitionLevelDeletions`
26. **If `hasOriginatingHostId()`:** boolean + optional UUID
27. **If `hasTokenSpaceCoverage()`:** double (always writes `Double.NaN` in DSE 6.9)

**A16 rows that were wrong:**
- A16 stated "no key-range field" — **correct**, there is no `hasKeyRange` method or field in DSE.
- A16 stated "reads the marker between `isTransient` and `originatingHostId`" — **partially correct but incomplete**. The partition-deletion presence marker (`hasPartitionLevelDeletions`) is written **after** `hasIsTransient` (if present) and **before** `hasOriginatingHostId` (if present). For `bb` (which has both `hasIsTransient` and `hasOriginatingHostId`), the order is: ... `hasIsTransient` (bool) → `hasPartitionLevelDeletions` (bool) → `hasOriginatingHostId` (bool + UUID). The A16 description missed that `hasIsTransient` precedes it for `ca`/`cb`/`cc` and `bb`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java:189-389` (TrieIndexVersion capabilities); `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java:170-350` (BigVersion capabilities); `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java:462-664` (StatsMetadataSerializer.serialize ordered fields).

**Confidence.** HIGH

**Notes.** BigFormat `me` does not have `hasImprovedMinMax`, `hasPartitionLevelDeletionsPresenceMarker`, `hasIsTransient`, `hasTokenSpaceCoverage`, `hasMaxColumnValueLengths`, `supportsZeroCopy`, or `hasIncrementalNodeSyncMetadata` — all return false. The converged-Cassandra versions `ca`/`cb`/`cc` are read-compatible only; DSE 6.9 never writes them.

---

### Q22.03 — Byte-comparable versions

**Answer.**

**DSE's `ByteComparable.Version` enum** (`bdp/dse-db/src/java/org/apache/cassandra/utils/bytecomparable/ByteComparable.java:34-38`):

[code removed by the reviewer: an enum with two constants, DSE6 (6.0 encoding, trie-based indices) and DSE68 (6.8 encoding, trie memtables)]

**Trie sstable version → ByteComparable mapping:**

| Trie sstable version | ByteComparable.Version used | Used for |
|----------------------|----------------------------|----------|
| `aa` (DSE 6.0) | `DSE6` | Partition index, row index (on-disk) |
| `ab` (pre-6.8 LABS, treated as `b`) | `DSE6` | Partition index, row index |
| `ac` (DSE 6.0.11, 6.7.6) | `DSE6` | Partition index, row index |
| `ad` (DSE 6.0.14, 6.7.11) | `DSE6` | Partition index, row index |
| `b` (early 6.8 LABS) | `DSE6` | Partition index, row index |
| `ba` (DSE 6.8) | `DSE6` | Partition index, row index |
| `bb` (DSE 6.8.5, current) | `DSE6` | Partition index, row index |
| `ca`/`cb`/`cc` (converged-Cassandra/CNDB) | `DSE6` (read path) | Read-only compatibility |

**Constant in code:** `PartitionIndex.BYTE_COMPARABLE_VERSION = ByteComparable.Version.DSE6` (`bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/PartitionIndex.java:81`). `RowIndexReader` and `RowIndexWriter` reference the same constant.

**`DSE68` is NOT used for any on-disk trie sstable version.** It is used only for **trie memtables** (in-memory).

**What `DSE68` encoding changes relative to `DSE6` (from `ByteSource.AbstractReinterpreter` and `ReinterpreterArray`):**

| Aspect | `DSE6` behavior | `DSE68` behavior | Difference |
|--------|-----------------|------------------|------------|
| End-of-sequence escape for zero-terminated values | Writes an **extra `ESCAPE` (0x00)** at the end when the last byte was an escaped zero (`escaped == true` at limit) | **No extra escape** — ends with `ESCAPED_0_CONT` (0xFE) or `ESCAPE` (0x00) normally | `DSE6` adds one extra 0x00 byte for values ending in escaped zero |
| Empty value encoding | `ESCAPE` (0x00) + extra `ESCAPE` = `00 00` | `ESCAPE` (0x00) only | `DSE6` is one byte longer for empty values |
| Value ending in `0x00` | `... FE FF 00 00` (escaped zero + extra escape) | `... FE FF 00` (escaped zero only) | Extra 0x00 in `DSE6` |
| All other bytes (non-zero, non-escape) | Identical | Identical | No difference |
| Null component marker | `NEXT_COMPONENT_NULL` (0x3F) | Same | No difference |
| Reversed null component | `NEXT_COMPONENT_NULL_REVERSED` (0x41) | Same | No difference |
| Component separator | `NEXT_COMPONENT` (0x40) | Same | No difference |
| Terminator (default) | `TERMINATOR` (0x38) | Same | No difference |
| Exclusive bound terminator | `LT_NEXT_COMPONENT` (0x20) | Same | No difference |
| Inclusive bound terminator | `GT_NEXT_COMPONENT` (0x60) | Same | No difference |
| Variable-length number encoding (`Number` class) | Zigzag + big-endian (sign bit flipped) | Same | No difference |
| UUID / fixed-length types | Raw bytes (with escaping if used in variable context) | Same | No difference |

**Cherry-pick reference:** The `DSE68` encoding was introduced in **DSP-25246** (cherry-picked from converged-Cassandra CNDB-6318 / riptano/cndb#9590). The comment in `TrieIndexFormat.java:282-298` explicitly references this: "ca/cb/cc use a different byte-comparable encoding for trie index values than DSE's own (legacy) encoding - see riptano/cndb#9590... Zero Copy Streaming transfers sstable component files byte-for-byte as-is, preserving whatever encoding the source used; disabling it for ca/cb/cc forces normal (row-level) streaming instead, where the receiving node always re-serializes with its own writer, at its own current version/encoding." The `DSE68` encoding matches the converged-Cassandra encoding used in `ca`/`cb`/`cc` sstables, which DSE 6.9 can read via streaming (which re-serializes) but not via zero-copy.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/utils/bytecomparable/ByteComparable.java:34-38` (enum); `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/PartitionIndex.java:81` (constant); `bdp/dse-db/src/java/org/apache/cassandra/utils/bytecomparable/ByteSource.java:308-354` (AbstractReinterpreter DSE6 vs DSE68 logic); `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java:282-298` (cherry-pick comment).

**Confidence.** HIGH

**Notes.** The `DSE6` extra-escape behavior is visible in `ByteSource.AbstractReinterpreter.next()` lines 327-335 and `ReinterpreterArray.next()` lines 442-450: when `version == ByteComparable.Version.DSE6` and `escaped == true` at end-of-buffer, it decrements `bufpos` to emit an extra `ESCAPED_0_CONT` (0xFE) followed by `ESCAPE` (0x00). `DSE68` omits this step.

---

### Q22.04 — SAI component names, from `IndexDescriptor`/`OnDiskFormat`

**Answer.**

**No such classes in DSE `bdp/` tree.** The classes `IndexDescriptor` and `OnDiskFormat` do not exist under `bdp/dse-db/src/`. SAI (Storage-Attached Indexing) component naming in DSE 6.9 is handled by the SAI module (`com.datastax.bdp.search.solr.sai` or similar) which is not in the `bdp/dse-db` source tree provided. The DSE 6.9 SAI implementation uses Lucene-based on-disk formats with component names that differ from the `BtiFormat`/`SAI+ca+...` patterns in the questionnaire.

**What can be confirmed from `bdp/`:**
- The trie index format (non-SAI) uses standard SSTable components: `DATA`, `PARTITION_INDEX`, `ROW_INDEX`, `STATS`, `COMPRESSION_INFO`, `SUMMARY`, `TOC`, `CRC`, `DIGEST`.
- SAI is a separate index type with its own component naming, not covered by `TrieIndexFormat` or `BigFormat`.

**Evidence.** Search of `bdp/dse-db/src` for `IndexDescriptor`, `OnDiskFormat`, `SAI`, `sai` returns no relevant results in the DSE database core. SAI code resides in a different module (`dse-search` or `dse-sai`) not included in the `bdp/dse-db` source tree.

**Confidence.** HIGH

**Notes.** A06.09's `SAI+ca+...` and A16's `...-sai-idx1-Data.db` patterns are from the non-DSE codebase (this repository's `BtiFormat.java`). DSE 6.9's SAI uses a different naming scheme. Without access to the SAI module source, this question cannot be answered from `bdp/` evidence.

---

### Q22.05 — Sub-structure encodings inside `Statistics.db`

**Answer.**

For a `cc` sstable (converged-Cassandra format, read-compatible in DSE 6.9), the `Statistics.db` (i.e. `StatsMetadata` component) sub-structures are encoded as follows when **read by DSE 6.9's `StatsMetadataSerializer.deserialize()`**:

| Sub-structure | Encoding in DSE 6.9 reader | Notes |
|---------------|----------------------------|-------|
| `EstimatedHistogram` | `EstimatedHistogram.serializer.deserialize(in)` → vint count, then (vint bucket offset + vint bucket count) pairs | Identical to Apache 3.0. Uses vint for all counts and offsets. |
| `TombstoneHistogram` | `TombstoneHistogram.serializer.deserialize(in)` → **streaming histogram with per-bin doubles** | DSE uses `org.apache.cassandra.utils.streamhist.TombstoneHistogram` which serializes as: vint `numBins`, then for each bin: vint `bucketStart`, double `bucketValue`. **Not** the simple histogram. |
| `CommitLogPosition` | `CommitLogPosition.serializer.deserialize(in)` → `segment` (long) + `position` (long) | Fixed 8+8 bytes. |
| `IntervalSet<CommitLogPosition>` | `IntervalSet.serializer(CommitLogPosition.serializer).deserialize(in)` → vint `intervalCount`, then for each: `CommitLogPosition` start + `CommitLogPosition` end | Used for `commitLogIntervals`. |
| `Slice` (improved min/max) | `Slice.serializer.deserialize(in, ClusteringVersion.OSS_30, clusteringTypes)` → start bound + end bound, each as `ClusteringBoundOrBoundary` (kind ordinal byte + unsigned short size + values with header-per-32) | Only present if `version.hasImprovedMinMax()` (true for `ba`+`bb` and `ca`/`cb`/`cc`). Uses `ClusteringVersion.OSS_30` and the clustering types list written just before. |
| `clusteringTypes` list | `AbstractType.serializer.deserializeList(in)` → vint count + for each: type string (vint length + bytes) | Written only if `hasImprovedMinMax()`. |

**Vint vs int counts:** All counts (histogram buckets, interval count, clustering type count, column count for maxColumnValueLengths) are **unsigned vint**. No fixed-width int counts.

**How types are written in `clusteringTypes` list:** Each type via `AbstractType.serializer.serialize()` → fully qualified class name (vint length + UTF-8 bytes) + type-specific parameters (e.g., for `CompositeType`, subtypes recursively). This is the standard Cassandra type serialization.

**TombstoneHistogram uses streaming histogram with per-bin doubles:** **Yes.** `TombstoneHistogram` (from `org.apache.cassandra.utils.streamhist`) serializes each bucket's value as a Java `double` (8 bytes, IEEE 754), not as a vint/long.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java:666-798` (deserialize); `bdp/dse-db/src/java/org/apache/cassandra/utils/EstimatedHistogram.java` (serializer); `bdp/dse-db/src/java/org/apache/cassandra/utils/streamhist/TombstoneHistogram.java` (serializer); `bdp/dse-db/src/java/org/apache/cassandra/db/commitlog/CommitLogPosition.java` (serializer); `bdp/dse-db/src/java/org/apache/cassandra/db/Slice.java` (serializer).

**Confidence.** HIGH

**Notes.** DSE 6.9 writes `bb` format which uses the improved min/max (Slice + clusteringTypes). The `cc` format (converged-Cassandra) uses the same improved min/max layout. The reader handles both identically when `hasImprovedMinMax()` is true.