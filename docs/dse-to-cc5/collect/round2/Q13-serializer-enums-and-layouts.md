# Q13 — Serializers at OSS_3014: enums, flags, layouts (byte level)

This is the questionnaire that decides whether reads and writes work. Round 1 answered "identical to
Apache 3.0.14" without reading; we know that is false for `DataLimits.Kind`. This time: for every
item, read DSE's serializer and give the values. Apache 3.0.14 values are given so you only need to
mark where DSE differs.

### Q13.01 — `OSSVerb` with explicit ordinals
Give the complete `OSSVerb` enum as a table: ordinal, name, mapped DSE verb (group.name) or `null`.
State whether `INTERNAL_RESPONSE` is 23 (A03) or 21 (A02). Then: what happens on receipt of ids
36–41 and of any id ≥ 42 (exception type, whether the connection is closed, log text).

### Q13.02 — Verb-group version matrix
For each `MessagingVersion` (`OSS_30`, `OSS_3014`, `OSS_40`, `DSE_60`, `DSE_603`, `DSE_68`,
`DSE_681`, `DSE_69`, `DSE_697`) and each group (`READS`, `WRITES`, `LWT`, `HINTS`, `OPERATIONS`,
`GOSSIP`, `REPAIR`, `SCHEMA`, `AUTH`, `NODESYNC`, `BACKUP`): the group version constant used
(e.g. `ReadVersion.OSS_3014`, `WriteVersion.OSS_30`) or `null`. Then, per group-version enum, one
line per constant saying what changed relative to the previous constant (from the enum's comments or
from the serializer branches).

### Q13.03 — Enums serialized by ordinal or code (READS group)
Apache 3.0.14 reference values, DSE column to be filled:

| Enum | Apache 3.0.14 values (ordinal) | DSE value written at `OSS_3014` |
|---|---|---|
| `ReadCommand.Kind` | SINGLE_PARTITION 0, PARTITION_RANGE 1 | ? |
| `ReadCommand` flags byte | bit0 isDigest, bit1 isForThrift, bit2 hasIndex | ? (any extra bits at OSS versions?) |
| digest version | int after flags when isDigest | ? |
| `DataLimits.Kind` | CQL_LIMIT 0, CQL_PAGING_LIMIT 1, THRIFT_LIMIT 2, SUPER_COLUMN_COUNTING_LIMIT 3 (3.11 adds CQL_GROUP_BY_LIMIT 4, CQL_GROUP_BY_PAGING_LIMIT 5) | ? full list with ordinals; also the "bytes limit" A03.07 mentions for DSE_60: is it written at OSS versions? |
| `ClusteringIndexFilter.Kind` | SLICE 0, NAMES 1 | ? |
| `RowFilter.Expression.Kind` | SIMPLE 0, MAP_EQUALITY 1, THRIFT_DYN_EXPR 2, CUSTOM 3, USER 4 | ? |
| `Operator` codes | EQ 0, GTE 1, GT 2, LTE 3, LT 4, CONTAINS 5, CONTAINS_KEY 6, IN 7, NEQ 8, IS_NOT 9, LIKE_PREFIX 10, LIKE_SUFFIX 11, LIKE_CONTAINS 12, LIKE_MATCHES 13, LIKE 14 | ? (DSE_69 adds OR/NOT/ANN…: codes, and are they refused at OSS versions?) |
| `ColumnFilter` header byte | bit0 isFetchAll, bit1 hasQueried, bit2 hasSubSelections | ? plus the CASSANDRA-13004 fix semantics at 3014 and the exact meaning change at OSS_40 |
| `ReadResponse` kind | data vs digest decided by the command's isDigest; 3.0.14 writes `digest (bytes) + data` | ? |
| `PagingState` | partitionKey (bytes w/ short len), rowMark (bytes), remaining int, remainingInPartition int | ? (also the DSE_60+ variant) |
| `AbstractBounds` kind int | Range/Bounds/IncludingExcludingBounds/ExcludingBounds with token bit | ? |
| `DataRange` | keyRange + clusteringIndexFilter (+ paging variant flag) | ? |
| `IndexMetadata` reference | index name string when hasIndex | ? |
| `MultiRangeReadCommand` | n/a | confirm NOT MAPPABLE and never sent |
| Repaired data tracking | none in 3.0.14 | confirm absent at 3014 |

### Q13.04 — WRITES/LWT/HINTS/OPERATIONS payloads
Same treatment. For each, give the §4 table (from `../README.md`) at `OSS_3014` and mark differences:
* `Mutation` (keyspace? no: 3.0 writes count of updates + each `PartitionUpdate`), `PartitionUpdate`
  (table id, then `UnfilteredRowIteratorSerializer` header flags byte: bit0 isEmpty, bit1 isReversed,
  bit2 hasPartitionDeletion, bit3 hasStatic, bit4 hasRowEstimate; `SerializationHeader` with
  `EncodingStats`, key type? no; column subsets by count + names), row flags (`Row.Flag`), cell flags
  (`Cell.Flag`), `DeletionTime`, `LivenessInfo`, range tombstone markers, counter cell context.
* `CounterMutation` (mutation + consistency level as string? 3.0: `ConsistencyLevel` by code int)
* `Truncation` (keyspace + table strings), `TruncateResponse` (keyspace, table, success)
* `SnapshotCommand`, `REPLICATION_FINISHED` payload
* `Commit` (ballot UUID + `PartitionUpdate`), `PrepareResponse` (promised bool + inProgressCommit + mostRecentCommit), `ProposeResponse` (bool)
* `HintMessage` (host id UUID + `Hint`: creation time long, gcgs int, mutation) and the "encoded hint" path: is the encoded form byte-identical to `HintMessage` for OSS peers?
* `Batch` (id, creationTime, count + mutations; decoded vs encoded forms)
* `Echo` request/response (empty)
Say for each whether `MessagingVersion.OSS_3014` maps to exactly the same serializer as `OSS_30`.

### Q13.05 — Types in serialization headers and schema
When DSE writes an `AbstractType` name (in `SerializationHeader` over the wire for a mutation, and
in `system_schema.columns.type`): the exact class-name strings for `UserType` (frozen and not),
`TupleType`, `ListType/SetType/MapType` frozen forms, `DurationType`, `VectorType`, `DateRangeType`,
`PointType`, `LineStringType`, `PolygonType`, and any DSE-only type. And the reverse: which OSS type
names DSE's parser rejects (we want to know if a 5.0 type name can crash a DSE deserializer).

### Q13.06 — Read digest
Describe precisely what bytes go into the read digest (`UnfilteredRowIterators.digest` at
`DigestVersion.OSS_30`): for partition key, partition deletion, static row, each row (clustering,
liveness info: timestamp/ttl/ldt, deletion, each cell: column name, value, timestamp, ttl, ldt,
cell path), range tombstone markers, and the hash algorithm (MD5? via which class). Say whether
`EncodingStats` or `nowInSec` influence it.

### Q13.07 — Message-level flags in OSS dialect
Confirm the OSS header has no per-message "flags" byte; list the parameter keys DSE may add beyond
the seven in A02.12 (any DSE-only key like a tracing keyspace, a back-pressure marker, a
`RESPOND_TO` variant) and whether unknown parameter keys received are ignored or fatal.

### Q13.08 — Sizes and limits
The maximum message size DSE accepts on a `SMALL_MESSAGE` vs `LARGE_MESSAGE` connection in OSS
dialect, the threshold DSE uses to route a message to the large connection, and what happens if a
"large" message arrives on the small connection.
