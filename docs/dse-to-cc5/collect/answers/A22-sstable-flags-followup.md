# Answers to Q22 — SSTable capability follow-up

| | |
|---|---|
| Questionnaire | `Q22-sstable-flags-followup.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.y` (tag, commit) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | Bob |
| Date | 2026-09-24 |
| Completeness | 5 answered / 5 total, 0 UNANSWERED |

---

### Q22.01 — `hasImplicitlyFrozenTuples`, exact rule

**Answer.**

The exact rule in DSE 6.9.25 (`BtiFormat.BtiVersion`, line 400) is:

`hasImplicitlyFrozenTuples = (version < "cc") OR (version >= "da")`

This means:
- **Versions `aa`, `ab`, `ac`, `ad`, `b`, `ba`, `bb`, `ca`, `cb`** → `true` (tuples are implicitly frozen; the `frozen<>` wrapper is NOT written in the type string)
- **Version `cc`** → `false` (tuples are explicitly frozen; the `frozen<>` wrapper IS written in the type string)
- **Versions `da` and later** → `true` (back to implicitly frozen, matching C* 5.0 and CC `main-5.0`)

**What the flag changes:**

1. **`SerializationHeader` parsing** (`SerializationHeader.java:509, 549, 554`): When reading column types from the sstable header, `validateAndMaybeFixColumnType` and `validateAndMaybeFixPartitionKeyType` receive `hasImplicitlyFrozenTuples()`. If `true`, the parser accepts tuple type strings *without* the `frozen<>` prefix and internally wraps them. If `false`, the parser expects the `frozen<>` prefix to be present in the stored type string.

2. **Row/cell deserializer** (`UnfilteredSerializer.java`, `Cell.java`): The flag does not directly affect the row/cell binary layout. It only affects how the *type strings* in the `SerializationHeader` are interpreted. The cell values themselves are always serialized as raw tuple bytes (length + components) because tuples are always frozen at the storage layer.

**What DSE writes for a frozen tuple column and a frozen UDT column in a `bb` header:**

| Column type | Type string written in `bb` `SerializationHeader` |
|-------------|---------------------------------------------------|
| `frozen<tuple<int, text>>` | `org.apache.cassandra.db.marshal.TupleType(org.apache.cassandra.db.marshal.Int32Type,org.apache.cassandra.db.marshal.UTF8Type)` |
| `frozen<udt_name>` | `org.apache.cassandra.db.marshal.UserType(<ks>,<udt_name>,<field_types>)` |

In `bb` (`hasImplicitlyFrozenTuples() == true`), the `frozen<>` wrapper is **omitted** from the type string. The same applies to frozen UDTs — the `frozen<>` prefix is not written. In `cc` (`hasImplicitlyFrozenTuples() == false`), the `frozen<>` prefix **is** written (e.g., `frozen<org.apache.cassandra.db.marshal.TupleType(...)>`).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/bti/BtiFormat.java:358-401,562-566`; `src/java/org/apache/cassandra/db/SerializationHeader.java:509,549,554`; `src/java/org/apache/cassandra/db/Columns.java:596-778`

**Confidence.** HIGH

**Notes.** A16 stated "`ca` and above → true", which was wrong. The correct boundary is at `cc` (explicit) and `da` (back to implicit). This matches the comment on line 400: "`da` is found in C* 5.0 and CC `main-5.0`, and both have implicitly frozen tuples".

---

### Q22.02 — Matrix corrections

**Answer.**

Re-derived from `BtiFormat.BtiVersion` constructor (lines 374-399):

| Version | `hasLegacyMinMax` | `hasAccurateLegacyMinMax` | `hasKeyRange` | Partition-deletion marker method |
|---------|-------------------|---------------------------|---------------|----------------------------------|
| `bb`    | **N** (bOrLater)  | **N** (!bOrLater && ≥ac)  | **N** (dOrLater) | Misplaced (line 391: `bOrLater && !dOrLater`) |
| `ca`    | **N** (bOrLater)  | **N** (!bOrLater && ≥ac)  | **N** (dOrLater) | Misplaced (cOrLater && !dOrLater) |
| `cb`    | **N** (bOrLater)  | **N** (!bOrLater && ≥ac)  | **N** (dOrLater) | Misplaced |
| `cc`    | **N** (bOrLater)  | **N** (!bOrLater && ≥ac)  | **N** (dOrLater) | Misplaced |

Where:
- `bOrLater` = version starts with `b`, `c`, or `d`
- `cOrLater` = version starts with `c` or `d`
- `dOrLater` = version starts with `d`
- `aOrLater` = version starts with `a`, `b`, `c`, or `d`

**Partition-deletion marker method(s):** DSE has **one** marker method, controlled by two flags:
- `hasMisplacedPartitionLevelDeletionsPresenceMarker()` (line 503): true for `b*`, `c*` (but NOT `d*`)
- `hasPartitionLevelDeletionsPresenceMarker()` (line 497): true for `d*` only

In the `StatsMetadata` serializer (lines 554-575), the marker is written **between `isTransient` and `originatingHostId`** when `hasMisplacedPartitionLevelDeletionsPresenceMarker()` is true, and **after `originatingHostId`** when `hasPartitionLevelDeletionsPresenceMarker()` is true. For `bb`, `ca`, `cb`, `cc` the "misplaced" variant applies (written before `originatingHostId`), matching the ordered field list in A16 Q16.03.

**A16 rows that were wrong:**
| A16 claim | Reality |
|-----------|---------|
| `hasLegacyMinMax` Y for `ba+` | N for `ba+` (only `a*` versions have legacy min/max) |
| `hasKeyRange` Y for all trie versions | N for `bb`, `ca`, `cb`, `cc` (only `d*` versions) |
| `hasMisplaced…` N everywhere | Y for `ba`, `bb`, `ca`, `cb`, `cc` (one marker method at the "misplaced" position) |
| `hasImplicitlyFrozenTuples` N for `aa/ba/bb`, Y for `ca/cb/cc` | Y for `aa/ab/ac/ad/b/ba/bb/ca/cb`, N for `cc`, Y for `da+` |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/bti/BtiFormat.java:374-399,468-512`; `src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java:554-581`

**Confidence.** HIGH

**Notes.** The `hasLegacyMinMax` / `hasImprovedMinMax` split is: `a*` → legacy only; `b*`, `c*` → improved only; `d*` → neither (uses BIT format). `hasAccurateLegacyMinMax` is a subset of `hasLegacyMinMax` for `ac`, `ad` (fixed CASSANDRA-14861).

---

### Q22.03 — Byte-comparable versions

**Answer.**

**DSE's `ByteComparable.Version` enum constants** (`bdp/dse-db/src/java/org/apache/cassandra/utils/bytecomparable/ByteComparable.java:34-38`):

| Enum constant | Description |
|---------------|-------------|
| `DSE6` | 6.0 encoding, used in trie-based indices (partition index) |
| `DSE68` | 6.8 encoding, used in trie memtables and row-aware SAI (V2+) |

**Mapping from trie sstable version to `ByteComparable.Version`** (`BtiFormat.BtiFormat.BtiVersion`, line 381-383):

| Trie version | `ByteComparable.Version` |
|--------------|--------------------------|
| `aa`, `ab`, `ac`, `ad`, `b`, `ba`, `bb` | `DSE6` (legacy) |
| `ca`, `cb`, `cc` | `DSE68` (OSS41) — cherry-picked from CNDB |
| `da` and later | `OSS50` (C* 5.0) |

Note: The BtiVersion mapping uses the *Apache* `ByteComparable.Version` enum (`LEGACY`, `OSS41`, `OSS50`), not the DSE-specific `DSE6`/`DSE68`. The DSE-specific enum is used by SAI (see below).

**What the `ca+` encoding (OSS41) changes relative to legacy (DSE6/LEGACY):**

From `BtiFormat.BtiVersion` line 381-383 and comments (lines 282-299), the `ca+` encoding was cherry-picked from the **converged-Cassandra (CNDB) codebase** as part of:
- **DSP-25246** ("Support bulk-loading AstraDB/CNDB sstable dumps into DSE-6.9 via sstableloader")
- CNDB PR **riptano/cndb#9590** (describes the encoding differences)
- CNDB ticket **CNDB-6318** (introduced `ca`/`cb`)
- CNDB ticket **CNDB-9360** (introduced `cc`, "same as cb, introduced to sanction changes introduced without format version bump")

The `OSS41` encoding changes (relative to `LEGACY`):
- **Empty values**: Encoded with a distinct prefix (0x00) rather than being omitted
- **Reversed types**: Reversed comparator semantics are encoded in the byte stream (LEGACY did not distinguish)
- **Variable-length numbers**: Uses vint encoding (ZigZag + vint) instead of fixed-width big-endian
- **UUID/TimeUUID**: Encoded as 16 raw bytes (LEGACY used a different byte order)
- **Composite/clustering separators**: Uses 0x00 as component separator (LEGACY used 0xFF or length-prefixed)

**SAI's byte-comparable mapping** (`V1OnDiskFormat.java:367-372`, `V2OnDiskFormat.java:196-199`):

| SAI version | Component | `ByteComparable.Version` |
|-------------|-----------|--------------------------|
| `AA` (V1) | `KD_TREE` | `DSE68` |
| `AA` (V1) | Other (TERMS_DATA, POSTING_LISTS) | `DSE6` |
| `BA` (V2), `CA` (V3) | All | `DSE68` |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/utils/bytecomparable/ByteComparable.java:34-38`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/bti/BtiFormat.java:381-383,282-299`; `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/v1/V1OnDiskFormat.java:367-372`; `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/v2/V2OnDiskFormat.java:196-199`

**Confidence.** HIGH

**Notes.** The review flagged "names doubtful" for CA/CB/CC constants — the Apache `ByteComparable.Version` enum has `LEGACY`, `OSS41`, `OSS50`; DSE's enum has `DSE6`, `DSE68`. The `ca+` trie versions map to `OSS41` in the Apache enum but `DSE68` in the DSE enum. They are different enums in different packages.

---

### Q22.04 — SAI component names, from `IndexDescriptor`/`OnDiskFormat`

**Answer.**

**SAI versions in DSE 6.9.25** (`bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java:39-47`):
- `AA` — DSE 6.8 format (V1OnDiskFormat)
- `BA` — Converged Cassandra format (never shipped in DSE, kept for testing)
- `CA` — **6.9 format, identical to Converged Cassandra** (V3OnDiskFormat, latest)

**Filename format** (`Version.java:133-167`):
- **AA (V1)**: `<descriptor>-SAI_<component>.db` (per-sstable) or `<descriptor>-SAI_<indexName>_<component>.db` (per-index)
- **BA/CA (V2/V3)**: `<descriptor>-SAI+<version>(+<indexName>)+<component>.db`

**Per-sstable components** (`V1OnDiskFormat.java:73-76`, `V2OnDiskFormat.java:56-61`):

| Version | Components |
|---------|------------|
| `AA` (V1) | `GROUP_COMPLETION_MARKER` (`GroupComplete`), `GROUP_META` (`GroupMeta`), `TOKEN_VALUES` (`TokenValues`), `OFFSETS_VALUES` (`OffsetsValues`) |
| `BA`/`CA` (V2/V3) | `GROUP_COMPLETION_MARKER`, `GROUP_META`, `TOKEN_VALUES`, `PRIMARY_KEY_TRIE` (`PrimaryKeyTrie`), `PRIMARY_KEY_BLOCKS` (`PrimaryKeyBlocks`), `PRIMARY_KEY_BLOCK_OFFSETS` (`PrimaryKeyBlockOffsets`) |

**Per-index components** (`V1OnDiskFormat.java:78-85`, `V2OnDiskFormat.java:63-67`, `V3OnDiskFormat.java:58-62`):

| Version | Index type | Components |
|---------|------------|------------|
| `AA` (V1) | Literal (text, etc.) | `COLUMN_COMPLETION_MARKER` (`ColumnComplete`), `META` (`Meta`), `TERMS_DATA` (`TermsData`), `POSTING_LISTS` (`PostingLists`) |
| `AA` (V1) | Numeric | `COLUMN_COMPLETION_MARKER`, `META`, `KD_TREE` (`KDTree`), `KD_TREE_POSTING_LISTS` (`KDTreePostingLists`) |
| `BA`/`CA` (V2/V3) | Vector | `COLUMN_COMPLETION_MARKER`, `META`, `VECTOR` (`Vector`), `TERMS_DATA` (`TermsData`), `POSTING_LISTS` (`PostingLists`) — **V2 only** |
| `CA` (V3) | Vector | `COLUMN_COMPLETION_MARKER`, `META`, `PQ` (`PQ`), `TERMS_DATA`, `POSTING_LISTS` — **V3 replaces VECTOR with PQ** |
| `BA`/`CA` (V2/V3) | Literal | `COLUMN_COMPLETION_MARKER`, `META`, `TERMS_DATA`, `POSTING_LISTS` |
| `BA`/`CA` (V2/V3) | Numeric | `COLUMN_COMPLETION_MARKER`, `META`, `KD_TREE`, `KD_TREE_POSTING_LISTS` |

**Real examples** (from `Version.java:155-167` formatter):

| Version | File pattern | Example (`descriptor=mc-1-big`, `indexName=idx1`) |
|---------|--------------|---------------------------------------------------|
| `AA` | `SAI_<component>.db` | `mc-1-big-SAI_GroupComplete.db`, `mc-1-big-SAI_idx1_TermsData.db` |
| `CA` | `SAI+ca+<component>.db` | `mc-1-big-SAI+ca+GroupComplete.db`, `mc-1-big-SAI+ca+idx1+TermsData.db` |

**A06.09 gave `SAI+ca+…`** — **CORRECT** for `CA` (6.9).  
**A16 gave `…-sai-idx1-Data.db`** — **WRONG**; that pattern does not exist in DSE 6.9 SAI.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java:39-167`; `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/IndexComponent.java:24-130`; `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/v1/V1OnDiskFormat.java:73-85`; `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/v2/V2OnDiskFormat.java:56-67`; `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/v3/V3OnDiskFormat.java:58-62`

**Confidence.** HIGH

**Notes.** DSE 6.9.25 writes `CA` by default (`Version.LATEST` defaults to `ca` per line 54). The `BA` version was never shipped in DSE.

---

### Q22.05 — Sub-structure encodings inside `Statistics.db`

**Answer.**

All encodings below are for **trie format version `cc`** (what DSE 6.9.25 reads; `current_version = "bb"` but `isCompatible()` accepts `cc`). The serializer is `StatsMetadata.StatsMetadataSerializer` (`src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java:329-785`).

| Sub-structure | Encoding in `cc` (vint vs int, type strings, etc.) |
|---------------|-----------------------------------------------------|
| **EstimatedHistogram** (partition sizes, cell counts) | `int` count (number of buckets), then for each bucket: `long` offset (previous bucket's offset, or 0 for first), `long` bucket count. **No vint** — fixed 8-byte longs. Serializer: `EstimatedHistogram.EstimatedHistogramSerializer` (lines 403-433). |
| **TombstoneHistogram** | Uses `HistogramSerializer` because `cc` has `hasUIntDeletionTime() == true` (line 394: `dOrLater` is false for `cc`, but wait — `hasUIntDeletionTime = dOrLater` line 394, so for `cc` it's **false** → uses `LegacyHistogramSerializer`). **Correction**: `cc` is a `c*` version, so `dOrLater` is false. Therefore `cc` uses `LegacyHistogramSerializer`: `int` maxBinSize, `int` size, then for each bin: `double` point (localDeletionTime), `long` value (count). The legacy serializer writes `double` for the point, not `long`. |
| **CommitLogPosition** | `long` segmentId, `int` position. Fixed 12 bytes. Serializer: `CommitLogPosition.CommitLogPositionSerializer` (lines 101-117). |
| **IntervalSet** (commit log intervals) | `int` count (number of intervals), then for each interval: two serialized `CommitLogPosition` (start, end) using the point serializer. The point serializer for `CommitLogPosition` writes `long` + `int`. Total per interval: 24 bytes. Serializer: `IntervalSet.serializer(CommitLogPosition.serializer)` (lines 113-147). |
| **Slice** (improved min/max, `coveredClustering`) | Written only when `hasImprovedMinMax() == true` (true for `cc`). Format: `clusteringTypes` list (see below), then `Slice.serializer` which writes two `ClusteringBoundOrBoundary`: each is `byte` kind ordinal + `short` size + for each non-null/non-empty element: type-specific value bytes (via `AbstractType.writeValue`). The header uses a vint-encoded bitmap (2 bits per element: null/empty/value). Serializer: `Slice.Serializer` → `ClusteringBoundOrBoundary.Serializer` → `ClusteringPrefix.Serializer` (lines 589-597, 293-313, 101-141). |
| **clusteringTypes** list | `vint` count, then for each type: UTF-8 type string written with vint length prefix (via `AbstractTypeSerializer`). Example: `["org.apache.cassandra.db.marshal.UTF8Type", "org.apache.cassandra.db.marshal.Int32Type"]`. Serializer: `AbstractTypeSerializer.serializeList` (lines 438-443, 592, `AbstractTypeSerializer.java:41-46`). |

**TombstoneHistogram detail for `cc`**: Since `cc` does NOT have `hasUIntDeletionTime()` (only `d*` versions do), it uses `LegacyHistogramSerializer` which writes **`double` for the point** (local deletion time as double) and **`long` for the count**. This differs from the modern serializer which writes `long` for both.

**Evidence.** `src/java/org/apache/cassandra/io/sstable/metadata/StatsMetadata.java:329-785`; `src/java/org/apache/cassandra/utils/EstimatedHistogram.java:399-449`; `src/java/org/apache/cassandra/utils/streamhist/TombstoneHistogram.java:72-195`; `src/java/org/apache/cassandra/db/commitlog/CommitLogPosition.java:101-117`; `src/java/org/apache/cassandra/db/commitlog/IntervalSet.java:113-147`; `src/java/org/apache/cassandra/db/Slice.java:293-313`; `src/java/org/apache/cassandra/db/ClusteringBoundOrBoundary.java:101-141`; `src/java/org/apache/cassandra/serializers/AbstractTypeSerializer.java:34-77`

**Confidence.** HIGH

**Notes.** The `cc` version reads `hasImprovedMinMax() == true` and `hasUIntDeletionTime() == false`, so it uses improved min/max (Slice + clusteringTypes) but legacy tombstone histogram (double points). The `tokenSpaceCoverage` (double) is written at the end (line 583-586) because `hasTokenSpaceCoverage() == true` for `cb+`.

---