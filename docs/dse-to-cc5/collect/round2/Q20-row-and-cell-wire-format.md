# Q20 — Row, cell and partition wire format at `OSS_30` (redo of Q13.04 item 1)

A13 part 2 described the **digest** feed as if it were the wire format. Read the serializers, not
the digest methods: `UnfilteredRowIteratorSerializer` (messaging variant), `UnfilteredSerializer`,
`SerializationHeader.serializer.serializeForMessaging`, `Columns.serializer.serializeSubset`,
`EncodingStats.serializer`, `ClusteringPrefix.serializer`, `DeletionTime.serializer`,
`LivenessInfo`, the cell serializer (`BufferCell.serializer` / `Cell.Serializer`), and
`RangeTombstoneMarker`/`ClusteringBoundOrBoundary` serialization. Give one §4 table per item, in
write order, and mark every row where DSE differs from the Apache 3.0 values given here.

### Q20.01 — Partition (as written for a `PartitionUpdate` inside a `Mutation`)
Apache 3.0: `TableId` (16 bytes) · header flags byte: `IS_EMPTY 0x01, IS_REVERSED 0x02,
HAS_PARTITION_DELETION 0x04, HAS_STATIC_ROW 0x08, HAS_ROW_ESTIMATE 0x10` · partition key (vint length
+ bytes) · if not empty: `SerializationHeader` (`EncodingStats`: vint minTimestamp, vint
minLocalDeletionTime, vint minTTL; then static column subset if `HAS_STATIC_ROW`, regular column
subset) · partition deletion (`DeletionTime`) if flagged · static row if flagged · row estimate
(vint) if flagged · a sequence of unfiltereds (rows and markers interleaved in clustering order) ·
terminated by a row whose flags byte is `END_OF_PARTITION 0x01`. Confirm each element and its
encoding for DSE; say whether `TableId` is written by `PartitionUpdate` or by `Mutation`.

### Q20.02 — Column subsets
Apache 3.0 `Columns.serializeSubset`: if the subset equals the superset, writes vint 0; else if the
superset has < 64 columns, writes a vint bitmap of *missing* columns (bit i set = column i absent);
else writes vint (count of missing + 1)? — give DSE's exact rule (including the ≥ 64 branch).

### Q20.03 — Row flags and extended flags
Apache 3.0: flags `END_OF_PARTITION 0x01, IS_MARKER 0x02, HAS_TIMESTAMP 0x04, HAS_TTL 0x08,
HAS_DELETION 0x10, HAS_ALL_COLUMNS 0x20, HAS_COMPLEX_DELETION 0x40, EXTENSION_FLAG 0x80`; extended
flags (second byte if `EXTENSION_FLAG`): `IS_STATIC 0x01, HAS_SHADOWABLE_DELETION 0x02`. Then:
clustering (non-static rows; values encoded per header type, with a header bitmap for null/empty
values in 3.0), row body size (vint), previous unfiltered size (vint), timestamp (vint delta from
`EncodingStats.minTimestamp`), ttl (vint delta) and local deletion time (vint delta) if `HAS_TTL`,
deletion (`DeletionTime` with deltas) if `HAS_DELETION`, column subset if not `HAS_ALL_COLUMNS`,
then per column: simple cell, or complex deletion (`DeletionTime`) + vint cell count + cells.
Give DSE's values and any DSE-only flag.

### Q20.04 — Cells
Apache 3.0 cell flags byte: `IS_DELETED_MASK 0x01, IS_EXPIRING_MASK 0x02, HAS_EMPTY_VALUE_MASK 0x04,
USE_ROW_TIMESTAMP_MASK 0x08, USE_ROW_TTL_MASK 0x10`; then timestamp (vint delta) unless
`USE_ROW_TIMESTAMP`, local deletion time (vint delta) if deleted or expiring, ttl (vint delta) if
expiring and not `USE_ROW_TTL`, value (length-prefixed unless the column type is fixed-width) unless
`HAS_EMPTY_VALUE`, cell path (for collections: vint length + bytes) if the column is complex.
Counter cells: value = counter context bytes. Give DSE's values and any DSE-only flag (for example
anything related to `required_for_liveness` or hidden columns).

### Q20.05 — Range tombstone markers
Apache 3.0: flags byte with `IS_MARKER`, then `ClusteringBoundOrBoundary` (kind byte from
`ClusteringPrefix.Kind` ordinal: `EXCL_END_BOUND 0, INCL_START_BOUND 1, EXCL_END_INCL_START_BOUNDARY 2,
STATIC_CLUSTERING 3, CLUSTERING 4, INCL_END_EXCL_START_BOUNDARY 5, INCL_END_BOUND 6,
EXCL_START_BOUND 7`; vint value count; values), row body size, previous size, then one
`DeletionTime` (bound) or two (boundary), delta-encoded. Give DSE's kind ordinals and layout.

### Q20.06 — `DeletionTime` and `LivenessInfo` delta rules
The exact delta encoding against `EncodingStats` (which fields, signed/unsigned vint), the
sentinel values for "no ttl"/"no expiry" (`Integer.MAX_VALUE`? `NO_TTL = 0`?), and whether DSE
writes any deletion time as an unsigned 32-bit value (year-2106 support) at `OSS_30`.

### Q20.07 — Counter context
Counter cell value layout (header count, shards: global/local/remote flags, `CounterId` 16 bytes,
clock long, count long) and whether DSE 6.9 emits anything Apache 3.0 would not accept.

### Q20.08 — Test that proves the OSS layout
Name the DSE test that round-trips a `Mutation` at `OSS_30` and, if it compares against stored
bytes, the fixture path; otherwise say it is round-trip only.
