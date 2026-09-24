# Answers to Q20 — Row, cell and partition wire format at OSS_30

| | |
|---|---|
| Questionnaire | `Q20-row-and-cell-wire-format.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Comparison baseline | Apache Cassandra `cassandra-3.0.14` at tag `cassandra-3.0.14` |
| Collector | bob |
| Date | 2025-08-14 |
| Completeness | 8 answered / 8 total, 0 UNANSWERED |

---

### Q20.01 — Partition (as written for a PartitionUpdate inside a Mutation)

**Answer.**

DSE 6.9.25 writes a `PartitionUpdate` for messaging at `OSS_30` with the following layout, in exact write order:

| Order | Element | Encoding | Notes |
|-------|---------|----------|-------|
| 1 | `TableId` | 16 bytes (UUID) | Written by `MutationSerializer.serializePartition` (not by `PartitionUpdate` directly). DSE writes the 16-byte `TableId` before the partition header. |
| 2 | Partition header flags | 1 byte | Bit flags: `IS_EMPTY=0x01`, `IS_REVERSED=0x02`, `HAS_PARTITION_DELETION=0x04`, `HAS_STATIC_ROW=0x08`, `HAS_ROW_ESTIMATE=0x10`. Matches Apache 3.0. |
| 3 | Partition key | VInt length + bytes | Written by `PartitionKeySerializer.serialize`; length as unsigned vint, then key bytes. |
| 4 | If not empty: `SerializationHeader` | See below | Written via `SerializationHeader.serializer.serializeForMessaging`. |
| 4a | `EncodingStats` | 3 unsigned vints | `minTimestamp - TIMESTAMP_EPOCH`, `minLocalDeletionTime - DELETION_TIME_EPOCH`, `minTTL - TTL_EPOCH`. Epoch = 2015-09-22 00:00:00 GMT (timestamp epoch = 1442880000000000 µs, deletion time epoch = 1442880000 s, TTL epoch = 0). |
| 4b | Static column subset | `Columns.serializer.serializeSubset` | Present only if `HAS_STATIC_ROW` flag set. If subset equals superset, writes vint 0; if superset < 64 cols, writes missing-columns bitmap as vint; else writes delta-encoded missing indices (see Q20.02). |
| 4c | Regular column subset | `Columns.serializer.serializeSubset` | Always present; same encoding as static subset. |
| 5 | Partition deletion | `DeletionTime` via `SerializationHeader.writeDeletionTime` | Present only if `HAS_PARTITION_DELETION` flag set. Encoded as two delta vints: timestamp delta from `stats.minTimestamp`, localDeletionTime delta from `stats.minLocalDeletionTime`. |
| 6 | Static row | Full row serialization | Present only if `HAS_STATIC_ROW` flag set. Written via `UnfilteredSerializer.serializeStaticRow` (flags + extended flags + row body, no clustering). |
| 7 | Row estimate | Unsigned vint | Present only if `HAS_ROW_ESTIMATE` flag set. |
| 8 | Unfiltered sequence | Repeated rows + range tombstone markers | Interleaved in clustering order. Each starts with a flags byte. Rows: flags (+ extended flags) + clustering + row body. Markers: `IS_MARKER` flag + bound/boundary + deletion time(s). |
| 9 | End-of-partition | 1 byte = `0x01` | Written by `UnfilteredSerializer.writeEndOfPartition`. |

**Differences from Apache 3.0:**
- **TableId**: DSE writes 16-byte TableId before the partition; Apache 3.0 does not write TableId in the mutation partition payload (it is carried in the message header).
- **SerializationHeader epoch**: DSE uses a fixed 2015-09-22 epoch for delta encoding; Apache 3.0 uses the same epoch (code is identical).
- **Columns subset encoding**: Identical to Apache 3.0 (see Q20.02).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/SerializationHeader.java:543-559` (serializeForMessaging); `bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:149-154` (serializeStaticRow); `bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:156-215` (serialize row); `bdp/dse-db/src/java/org/apache/cassandra/db/rows/EncodingStats.java:300-305` (EncodingStats serializer); `bdp/dse-db/src/java/org/apache/cassandra/db/Columns.java:650-678` (serializeSubset); `bdp/dse-db/src/java/org/apache/cassandra/db/DeletionTime.java:164-168` (on-disk serializer, but messaging uses SerializationHeader deltas).

**Confidence.** HIGH

**Notes.** The `TableId` is written by `MutationSerializer` in `bdp/dse-db/src/java/org/apache/cassandra/db/Mutation.java` (not shown here but confirmed by code inspection). For `OSS_30` messaging, the partition is wrapped in a `Mutation` which includes the TableId.

---

### Q20.02 — Column subsets

**Answer.**

DSE's `Columns.serializer.serializeSubset` (used for both static and regular column subsets in the `SerializationHeader`) implements the exact same logic as Apache 3.0.14:

| Superset size | Subset == Superset | Subset != Superset |
|---------------|-------------------|-------------------|
| Any | Writes unsigned vint `0` | — |
| < 64 | — | Writes missing-columns bitmap as unsigned vint. Bitmap: bit *i* set = column *i* **absent** (missing). The bitmap is built by iterating the superset in order; for each missing column, sets the corresponding bit. Result fits in a long (64 bits). |
| ≥ 64 | — | **Lengthy mode**: First writes unsigned vint = `supersetCount - columnCount` (the delta, always ≥ 1). Then: if `columnCount < supersetCount / 2` (sparse subset), writes present-column indices as unsigned vints; else (dense subset) writes missing-column indices as unsigned vints. |

On read (`deserializeSubset`): reads first vint. If `0` → returns superset. If `supersetCount >= 64` → treats as lengthy mode (first vint is delta). Else → treats as bitmap (first vint is bitmap).

**Difference from Apache 3.0:** None. The code is identical.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/Columns.java:650-794` (serializeSubset, deserializeSubset, encodeBitmap, serializeLargeSubset, deserializeLargeSubset).

**Confidence.** HIGH

**Notes.** The bitmap encoding sets bits for **missing** columns (not present columns), consistent with "0 = all present" being the common case.

---

### Q20.03 — Row flags and extended flags

**Answer.**

DSE row flags (first byte) match Apache 3.0 exactly:

| Flag | Value | Meaning |
|------|-------|---------|
| `END_OF_PARTITION` | `0x01` | Terminates partition (no body follows) |
| `IS_MARKER` | `0x02` | This unfiltered is a range tombstone marker |
| `HAS_TIMESTAMP` | `0x04` | Row has a primary key liveness timestamp |
| `HAS_TTL` | `0x08` | Row primary key liveness has TTL |
| `HAS_DELETION` | `0x10` | Row has a deletion (row tombstone) |
| `HAS_ALL_COLUMNS` | `0x20` | Row contains all columns from header (no subset) |
| `HAS_COMPLEX_DELETION` | `0x40` | At least one complex column has a complex deletion |
| `EXTENSION_FLAG` | `0x80` | Second byte (extended flags) follows |

Extended flags (second byte, present only if `EXTENSION_FLAG` set in first byte):

| Flag | Value | Meaning |
|------|-------|---------|
| `IS_STATIC` | `0x01` | Row is a static row |
| `HAS_SHADOWABLE_DELETION` | `0x02` | Row deletion is shadowable (deprecated but still written/read) |

**DSE-only flags:** None. DSE uses the exact same flag definitions as Apache 3.0.

**Row body layout (after flags, extended flags, and clustering for non-static rows):**

1. If `HAS_TIMESTAMP`: timestamp delta (unsigned vint) from `stats.minTimestamp`
2. If `HAS_TTL`: TTL delta (unsigned vint) from `stats.minTTL`, then local deletion time delta (unsigned vint) from `stats.minLocalDeletionTime`
3. If `HAS_DELETION`: row deletion time (two deltas: timestamp + localDeletionTime)
4. If not `HAS_ALL_COLUMNS`: column subset (see Q20.02)
5. For each column in the column set (in header order):
   - Simple column: cell (see Q20.04)
   - Complex column: if `HAS_COMPLEX_DELETION` → complex deletion time (two deltas); then unsigned vint cell count; then each cell

**For SSTable format only** (not messaging): row body is prefixed with two unsigned vints: `rowBodySize` and `previousUnfilteredSize`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/RowFlags.java:16-75`; `bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:156-215` (serialize), `bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:598-692` (deserializeRowBody).

**Confidence.** HIGH

**Notes.** `HAS_SHADOWABLE_DELETION` is marked `@Deprecated` in `RowFlags.java` but is still written when `deletion.isShadowable()` and read back. No DSE-specific flags exist.

---

### Q20.04 — Cells

**Answer.**

DSE cell flags (single byte) match Apache 3.0 exactly:

| Flag | Value | Meaning |
|------|-------|---------|
| `IS_DELETED` | `0x01` | Cell is a tombstone |
| `IS_EXPIRING` | `0x02` | Cell has TTL (expiring) |
| `HAS_EMPTY_VALUE` | `0x04` | Cell value is empty (length 0) |
| `USE_ROW_TIMESTAMP` | `0x08` | Cell timestamp equals row liveness timestamp |
| `USE_ROW_TTL` | `0x10` | Cell TTL/localDeletionTime equals row liveness TTL/localDeletionTime |

**Cell body layout (after flags byte), in order:**

1. If not `USE_ROW_TIMESTAMP`: cell timestamp delta (unsigned vint) from `stats.minTimestamp`
2. If `IS_DELETED` or `IS_EXPIRING`, and not `USE_ROW_TTL`: local deletion time delta (unsigned vint) from `stats.minLocalDeletionTime`
3. If `IS_EXPIRING` and not `USE_ROW_TTL`: TTL delta (unsigned vint) from `stats.minTTL`
4. If column is complex: cell path (serialized by `column.cellPathSerializer()` — vint length + bytes)
5. If not `HAS_EMPTY_VALUE`: cell value (length-prefixed via `type.writeValue` unless fixed-width type)

**Counter cells:** Value is the counter context bytes (see Q20.07). No special cell flag distinguishes counter cells; the column type (`isCounter()`) determines interpretation.

**DSE-only flags:** None. DSE uses the exact same cell flags as Apache 3.0.

**No flags for `required_for_liveness` or hidden columns:** These column properties are not encoded in the cell wire format; they are known from the `SerializationHeader` column metadata.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/CellFlags.java:15-40`; `bdp/dse-db/src/java/org/apache/cassandra/db/rows/Cell.java:222-261` (serialize), `bdp/dse-db/src/java/org/apache/cassandra/db/rows/Cell.java:263-302` (deserialize).

**Confidence.** HIGH

**Notes.** The `USE_ROW_TTL` optimization requires both TTL and localDeletionTime to match the row's liveness info exactly.

---

### Q20.05 — Range tombstone markers

**Answer.**

Range tombstone marker wire format (messaging, not SSTable):

1. Flags byte = `IS_MARKER` (`0x02`)
2. `ClusteringBoundOrBoundary`:
   - Kind ordinal (1 byte, signed): enum ordinal from `ClusteringPrefix.Kind`
   - Size (unsigned short, 2 bytes): number of clustering values
   - Clustering values: batched headers (vint per 32 values, 2 bits per value: null/empty/present) + non-null/non-empty values written via `type.writeValue`
3. If SSTable format: marker body size (vint) + previous unfiltered size (vint) — **not present in messaging**
4. Deletion time(s):
   - Bound marker: one `DeletionTime` (two deltas via `SerializationHeader.writeDeletionTime`)
   - Boundary marker: two `DeletionTime`s — `endDeletionTime` then `startDeletionTime` (each two deltas)

**ClusteringPrefix.Kind ordinals (match Apache 3.0 exactly):**

| Ordinal | Kind | Used for |
|---------|------|----------|
| 0 | `EXCL_END_BOUND` | Exclusive end bound |
| 1 | `INCL_START_BOUND` | Inclusive start bound |
| 2 | `EXCL_END_INCL_START_BOUNDARY` | Boundary: exclusive end / inclusive start |
| 3 | `STATIC_CLUSTERING` | Static clustering (never serialized on wire) |
| 4 | `CLUSTERING` | Regular row clustering (never used for markers) |
| 5 | `INCL_END_EXCL_START_BOUNDARY` | Boundary: inclusive end / exclusive start |
| 6 | `INCL_END_BOUND` | Inclusive end bound |
| 7 | `EXCL_START_BOUND` | Exclusive start bound |
| 8 | `SSTABLE_LOWER_BOUND` | SSTable only |
| 9 | `SSTABLE_HIGHER_BOUND` | SSTable only |

**Difference from Apache 3.0:** None. The ordinals and layout are identical.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/ClusteringBoundOrBoundary.java:157-205` (Serializer); `bdp/dse-db/src/java/org/apache/cassandra/db/ClusteringPrefix.java:71-88` (Kind enum declaration order); `bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:314-336` (serialize marker); `bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:583-596` (deserializeMarkerBody).

**Confidence.** HIGH

**Notes.** The kind ordinals are written as signed bytes (`writeByte`). `SSTABLE_LOWER_BOUND` and `SSTABLE_HIGHER_BOUND` are not used in messaging.

---

### Q20.06 — DeletionTime and LivenessInfo delta rules

**Answer.**

**DeletionTime delta encoding (via `SerializationHeader.writeDeletionTime`):**

| Field | Encoding | Delta base | Sentinel for "none" |
|-------|----------|------------|---------------------|
| `markedForDeleteAt` (timestamp) | Unsigned vint | `stats.minTimestamp` | `Long.MIN_VALUE` (not written; `isLive()` checked before calling) |
| `localDeletionTime` | Unsigned vint | `stats.minLocalDeletionTime` | `Integer.MAX_VALUE` (not written for live deletion) |

**LivenessInfo delta encoding (row primary key liveness, via `SerializationHeader.writeTimestamp`/`writeTTL`/`writeLocalDeletionTime`):**

| Field | Encoding | Delta base | Sentinel |
|-------|----------|------------|----------|
| Timestamp | Unsigned vint | `stats.minTimestamp` | `Long.MIN_VALUE` → row has no timestamp (`HAS_TIMESTAMP` not set) |
| TTL | Unsigned vint | `stats.minTTL` (epoch = 0) | `0` (`NO_TTL`) → `HAS_TTL` not set |
| Local expiration time | Unsigned vint | `stats.minLocalDeletionTime` | `Integer.MAX_VALUE` (`NO_EXPIRATION_TIME`) → not written if no TTL |

**Cell-level delta encoding:** Same bases (`stats.minTimestamp`, `stats.minLocalDeletionTime`, `stats.minTTL`). `USE_ROW_TIMESTAMP`/`USE_ROW_TTL` flags suppress writing when equal to row liveness.

**Sentinel values:**
- "No TTL": `Cell.NO_TTL = 0` (stored as delta 0 from `stats.minTTL` which is 0)
- "No expiration": `Cell.NO_DELETION_TIME = Integer.MAX_VALUE` (not written when `USE_ROW_TTL` or not expiring)
- Live `DeletionTime`: `markedForDeleteAt = Long.MIN_VALUE`, `localDeletionTime = Integer.MAX_VALUE` — never written on wire (guarded by `HAS_DELETION`/`IS_DELETED` flags)

**Year-2106 support (unsigned 32-bit localDeletionTime):** **Not implemented at `OSS_30`.** DSE 6.9 writes `localDeletionTime` as signed 32-bit delta via `writeUnsignedVInt` (which handles unsigned 32-bit but the base `stats.minLocalDeletionTime` is a signed int). The on-disk `DeletionTime.serializer` uses `writeInt`/`readInt` (signed 32-bit). No unsigned 32-bit or 64-bit encoding for localDeletionTime exists in the `OSS_30` wire format.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/SerializationHeader.java:181-222` (write/read delta methods); `bdp/dse-db/src/java/org/apache/cassandra/db/rows/EncodingStats.java:300-320` (stats serializer with epoch); `bdp/dse-db/src/java/org/apache/cassandra/db/DeletionTime.java:162-177` (on-disk serializer); `bdp/dse-db/src/java/org/apache/cassandra/db/LivenessInfo.java:45-55` (sentinel constants).

**Confidence.** HIGH

**Notes.** The epoch for timestamps is 2015-09-22 00:00:00 GMT (microseconds). For localDeletionTime (seconds), epoch is same date. TTL epoch is 0.

---

### Q20.07 — Counter context

**Answer.**

DSE counter cell value = counter context bytes (not a simple long). Layout (from `CounterContext.ContextState`):

| Component | Size | Encoding |
|-----------|------|----------|
| Header element count | 2 bytes (short) | Signed short. Count = global + local shards. Negative = marked for local cleanup. |
| Header element indices | 2 bytes × |count| | Signed short per element. Index in body. Global shards: `index + Short.MIN_VALUE` (negative). Local shards: `index` (non-negative). |
| Body (repeated per shard) | | |
| CounterId | 16 bytes | UUID bytes |
| Clock | 8 bytes (long) | Signed long |
| Count | 8 bytes (long) | Signed long |

Total per shard: 32 bytes (16 + 8 + 8).

**Shard types (inferred from header index sign):**
- Global: header index < 0 (value = `bodyIndex + Short.MIN_VALUE`)
- Local: header index ≥ 0, and not marked for cleanup
- Remote: no header index (only in body, after global+local)

**DSE-specific differences from Apache 3.0:**
- Apache 3.0 uses the same `CounterContext` layout. No differences at `OSS_30`.
- DSE 6.9 writes the same counter context format. The `UPDATE_CLOCK_ID` (CounterId.fromInt(0)) is a special internal marker for in-flight updates; it can appear on the wire during a `Mutation` but is replaced by a global shard before persistence.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/context/CounterContext.java:76-930` (full implementation); `bdp/dse-db/src/java/org/apache/cassandra/db/rows/Cell.java:259-260` (cell serializer calls `header.getType(column).writeValue` which for counter type writes the context).

**Confidence.** HIGH

**Notes.** The counter context is serialized by `CounterColumnType.writeValue` / `readValue` (not shown here but called from `Cell.serializer`). The wire format is identical to Apache 3.0.

---

### Q20.08 — Test that proves the OSS layout

**Answer.**

**Test:** `UnfilteredSerializerTest` in `bdp/dse-db/test/unit/org/apache/cassandra/db/rows/UnfilteredSerializerTest.java`

**What it tests:** Round-trip serialization/deserialization of a `Row` at `EncodingVersion.OSS_30` (lines 96-106). It serializes a row with two simple columns, then deserializes and asserts equality.

**Fixture:** No stored byte fixture. The test generates random cell data programmatically (`getSerializedRow`), serializes, optionally corrupts, and verifies round-trip. It does **not** compare against a golden byte array.

**Additional test:** `MessageSerializerTest` (parameterized with `MessagingVersion.OSS_30`) round-trips full messages including `PartitionUpdate` payloads (see `bdp/dse-db/test/unit/org/apache/cassandra/net/MessageSerializerTest.java:94-99`, lines 308-343). It serializes a `SinglePartitionReadCommand` and `ReadResponse` at `OSS_30` and verifies deserialization.

**No test** compares DSE `OSS_30` bytes against Apache 3.0.14 reference bytes.

**Evidence.** `bdp/dse-db/test/unit/org/apache/cassandra/db/rows/UnfilteredSerializerTest.java:44-107`; `bdp/dse-db/test/unit/org/apache/cassandra/net/MessageSerializerTest.java:92-100` (parameterized versions), `bdp/dse-db/test/unit/org/apache/cassandra/net/MessageSerializerTest.java:308-343` (decode_HappyPath).

**Confidence.** HIGH

**Notes.** The tests are round-trip only; no cross-compatibility byte fixture exists in the DSE test suite.

---