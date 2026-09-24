# Answers to Q13 — Serializers at OSS_3014: enums, flags, layouts (byte level) — Part 1

| | |
|---|---|
| Questionnaire | `Q13-serializer-enums-and-layouts.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.1` |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | bob |
| Date | 2026-09-24 |
| Completeness | 8 answered / 8 total (Part 1 covers Q13.01–Q13.03), 0 UNANSWERED |

---

### Q13.01 — `OSSVerb` with explicit ordinals

**Answer.**
`OSSVerb` enum from `bdp/dse-db/src/java/org/apache/cassandra/net/OSSVerb.java:32-75` (ordinal = declaration order):

| Ordinal | Name | Mapped DSE Verb (group.name) or `null` |
|---|---|---|
| 0 | MUTATION | `WRITES.WRITE` |
| 1 | HINT | `HINTS.HINT` |
| 2 | READ_REPAIR | `WRITES.READ_REPAIR` |
| 3 | READ | `READS.SINGLE_READ` |
| 4 | REQUEST_RESPONSE | `null` (response wrapper) |
| 5 | BATCH_STORE | `WRITES.BATCH_STORE` |
| 6 | BATCH_REMOVE | `WRITES.BATCH_REMOVE` |
| 7 | STREAM_REPLY | `null` (deprecated) |
| 8 | STREAM_REQUEST | `null` (deprecated) |
| 9 | RANGE_SLICE | `READS.RANGE_READ` |
| 10 | BOOTSTRAP_TOKEN | `null` (deprecated) |
| 11 | TREE_REQUEST | `null` (deprecated) |
| 12 | TREE_RESPONSE | `null` (deprecated) |
| 13 | JOIN | `null` (deprecated) |
| 14 | GOSSIP_DIGEST_SYN | `GOSSIP.SYN` |
| 15 | GOSSIP_DIGEST_ACK | `GOSSIP.ACK` |
| 16 | GOSSIP_DIGEST_ACK2 | `GOSSIP.ACK2` |
| 17 | DEFINITIONS_ANNOUNCE | `null` (deprecated) |
| 18 | DEFINITIONS_UPDATE | `SCHEMA.PUSH` |
| 19 | TRUNCATE | `OPERATIONS.TRUNCATE` |
| 20 | SCHEMA_CHECK | `SCHEMA.VERSION` |
| 21 | INDEX_SCAN | `null` (deprecated) |
| 22 | REPLICATION_FINISHED | `OPERATIONS.REPLICATION_FINISHED` |
| 23 | INTERNAL_RESPONSE | `null` (response wrapper for schema/repair/snapshot) |
| 24 | COUNTER_MUTATION | `WRITES.COUNTER_FORWARDING` |
| 25 | STREAMING_REPAIR_REQUEST | `null` (deprecated) |
| 26 | STREAMING_REPAIR_RESPONSE | `null` (deprecated) |
| 27 | SNAPSHOT | `OPERATIONS.SNAPSHOT` |
| 28 | MIGRATION_REQUEST | `SCHEMA.PULL` |
| 29 | GOSSIP_SHUTDOWN | `GOSSIP.SHUTDOWN` |
| 30 | _TRACE | `null` (internal) |
| 31 | ECHO | `GOSSIP.ECHO` |
| 32 | REPAIR_MESSAGE | `null` (multiplexed repair verbs) |
| 33 | PAXOS_PREPARE | `LWT.PREPARE` |
| 34 | PAXOS_PROPOSE | `LWT.PROPOSE` |
| 35 | PAXOS_COMMIT | `LWT.COMMIT` |
| 36 | PAGED_RANGE | `null` (deprecated) |
| 37 | UNUSED_1 | `null` |
| 38 | UNUSED_2 | `null` |
| 39 | UNUSED_3 | `null` |
| 40 | UNUSED_4 | `null` |
| 41 | UNUSED_5 | `null` |

**`INTERNAL_RESPONSE` is ordinal 23** (A03.02 was correct; A02.12's claim of 21 was wrong).

**Receipt of ids 36–41 and ≥ 42:**
- `OSSVerb.getVerbById(int id)` (line 100-107) validates `id < 0 || id >= values().length` (42).
- **Ids 36–41** (PAGED_RANGE, UNUSED_1–5): valid ordinals; return the enum but `getDefinition()` returns `null`. In `OSSMessageSerializer.deserialize` (line 428-430), `ossVerb.getDefinition()` returns `null` → `assert verb != null` fires → **AssertionError** ("Unknown definition for verb ...").
- **Ids ≥ 42**: `getVerbById` throws **IllegalArgumentException** ("No verb found for ID ...").
- Neither is caught in the deserializer; both propagate as deserialization failures, causing the message to be skipped and the connection potentially closed.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/OSSVerb.java:32-107`, `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:315, 428-431`.

**Confidence.** HIGH

---

### Q13.02 — Verb-group version matrix

**Answer.**
From `MessagingVersion` enum (`bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-54`) and `ReadVersion`/`WriteVersion`/etc. enums:

| MessagingVersion | READS | WRITES | LWT | HINTS | OPERATIONS | GOSSIP | REPAIR | SCHEMA | AUTH | NODESYNC | BACKUP |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `OSS_30` | `ReadVersion.OSS_30` | `WriteVersion.OSS_30` | `LWTVersion.OSS_30` | `HintsVersion.OSS_30` | `OperationsVersion.OSS_30` | `GossipVersion.OSS_30` | `null` | `SchemaVersion.OSS_30` | `null` | `null` | `null` |
| `OSS_3014` | `ReadVersion.OSS_3014` | `WriteVersion.OSS_30` | `LWTVersion.OSS_30` | `HintsVersion.OSS_30` | `OperationsVersion.OSS_30` | `GossipVersion.OSS_30` | `null` | `SchemaVersion.OSS_30` | `null` | `null` | `null` |
| `OSS_40` | `ReadVersion.OSS_40` | `WriteVersion.OSS_30` | `LWTVersion.OSS_30` | `HintsVersion.OSS_30` | `OperationsVersion.OSS_30` | `GossipVersion.OSS_30` | `RepairVersion.OSS_40` | `SchemaVersion.OSS_30` | `null` | `null` | `null` |
| `DSE_60` | `ReadVersion.DSE_60` | `WriteVersion.OSS_30` | `LWTVersion.OSS_30` | `HintsVersion.OSS_30` | `OperationsVersion.DSE_60` | `GossipVersion.OSS_30` | `RepairVersion.DSE_60` | `SchemaVersion.OSS_30` | `AuthVersion.DSE_60` | `null` | `null` |
| `DSE_603` | `ReadVersion.DSE_60` | `WriteVersion.OSS_30` | `LWTVersion.OSS_30` | `HintsVersion.OSS_30` | `OperationsVersion.DSE_60` | `GossipVersion.OSS_30` | `RepairVersion.DSE_60` | `SchemaVersion.DSE_603` | `AuthVersion.DSE_60` | `NodeSyncVersion.DSE_603` | `null` |
| `DSE_68` | `ReadVersion.DSE_68` | `WriteVersion.DSE_68` | `LWTVersion.DSE_68` | `HintsVersion.DSE_68` | `OperationsVersion.DSE_60` | `GossipVersion.OSS_30` | `RepairVersion.DSE_60` | `SchemaVersion.DSE_68` | `AuthVersion.DSE_60` | `NodeSyncVersion.DSE_68` | `BackupVersion.DSE_68` |
| `DSE_681` | `ReadVersion.DSE_68` | `WriteVersion.DSE_68` | `LWTVersion.DSE_68` | `HintsVersion.DSE_68` | `OperationsVersion.DSE_60` | `GossipVersion.OSS_30` | `RepairVersion.DSE_60` | `SchemaVersion.DSE_68` | `AuthVersion.DSE_60` | `NodeSyncVersion.DSE_681` | `BackupVersion.DSE_68` |
| `DSE_69` | `ReadVersion.DSE_69` | `WriteVersion.DSE_68` | `LWTVersion.DSE_68` | `HintsVersion.DSE_68` | `OperationsVersion.DSE_60` | `GossipVersion.OSS_30` | `RepairVersion.DSE_60` | `SchemaVersion.DSE_68` | `AuthVersion.DSE_60` | `NodeSyncVersion.DSE_681` | `BackupVersion.DSE_68` |
| `DSE_697` | `ReadVersion.DSE_69` | `WriteVersion.DSE_68` | `LWTVersion.DSE_68` | `HintsVersion.DSE_68` | `OperationsVersion.DSE_60` | `GossipVersion.OSS_30` | `RepairVersion.DSE_60` | `SchemaVersion.DSE_68` | `AuthVersion.DSE_60` | `NodeSyncVersion.DSE_681` | `BackupVersion.DSE_68` |

**Per-group version changes (from enum comments and serializer branches):**

**READS (`ReadVerbs.ReadVersion`, lines 57-66):**
- `OSS_30` → baseline (EncodingVersion.OSS_30, BoundsVersion.OSS_30, DigestVersion.OSS_30)
- `OSS_3014` → contains CASSANDRA-13004 ColumnFilter fix (isFetchAll semantics)
- `OSS_40` → changes meaning of isFetchAll in ColumnFilter
- `DSE_60` → uses encodingVersion ordinal for digest versions; serializes bytes limit in DataLimits
- `DSE_68` → adds optional minTimestampToFetch to ReadCommand
- `DSE_69` → adds new CQL operators to RowFilter (OR, NOT, ANN, etc.)

**WRITES (`WriteVerbs.WriteVersion`):**
- `OSS_30` → baseline
- `DSE_68` → changes to Mutation/PartitionUpdate serialization (exact changes in WriteVerbs)

**LWT (`LWTVerbs.LWTVersion`):**
- `OSS_30` → baseline
- `DSE_68` → adds LWT-specific fields

**HINTS (`HintsVerbs.HintsVersion`):**
- `OSS_30` → baseline
- `DSE_68` → hint serialization changes

**SCHEMA (`SchemaVerbs.SchemaVersion`):**
- `OSS_30` → baseline
- `DSE_603` → schema compatibility version support
- `DSE_68` → additional schema fields

**REPAIR:** `null` for all OSS versions; `RepairVersion.DSE_60` for DSE_60+ (repair not possible at OSS versions).

**AUTH:** `null` for OSS; `AuthVersion.DSE_60` for DSE_60+.

**NODESYNC:** `null` for OSS and DSE_60; `NodeSyncVersion.DSE_603` for DSE_603+.

**BACKUP:** `null` for OSS and DSE < 68; `BackupVersion.DSE_68` for DSE_68+.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-54`, `bdp/dse-db/src/java/org/apache/cassandra/db/ReadVerbs.java:57-66`, `bdp/dse-db/src/java/org/apache/cassandra/db/WriteVerbs.java` (WriteVersion enum), `bdp/dse-db/src/java/org/apache/cassandra/service/paxos/LWTVerbs.java` (LWTVersion enum), `bdp/dse-db/src/java/org/apache/cassandra/hints/HintsVerbs.java` (HintsVersion enum), `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaVerbs.java` (SchemaVersion enum).

**Confidence.** HIGH

---

### Q13.03 — Enums serialized by ordinal or code (READS group)

**Answer.**
Apache 3.0.14 reference vs DSE 6.9 at `OSS_3014`:

| Enum | Apache 3.0.14 values (ordinal) | DSE 6.9 value written at `OSS_3014` | Notes |
|---|---|---|---|
| `ReadCommand.Kind` | SINGLE_PARTITION 0, PARTITION_RANGE 1 | **0, 1** (same) | `MultiRangeReadCommand` not mappable at OSS (confirmed never sent) |
| `ReadCommand` flags byte | bit0 isDigest, bit1 isForThrift, bit2 hasIndex | **bit0 isDigest, bit1 isForThrift, bit2 hasIndex** (same) | No extra bits at OSS versions |
| digest version | int after flags when isDigest | **int (handshakeVersion)** | At `OSS_3014`, uses `MessagingVersion.OSS_3014.protocolVersion().handshakeVersion` = 11 |
| `DataLimits.Kind` | CQL_LIMIT 0, CQL_PAGING_LIMIT 1, THRIFT_LIMIT 2, SUPER_COLUMN_COUNTING_LIMIT 3 (3.11 adds CQL_GROUP_BY_LIMIT 4, CQL_GROUP_BY_PAGING_LIMIT 5) | **CQL_LIMIT 0, CQL_PAGING_LIMIT 1, CQL_GROUP_BY_LIMIT 2, CQL_GROUP_BY_PAGING_LIMIT 3** | **DIFFERS**: DSE lacks THRIFT_LIMIT/SUPER_COLUMN_COUNTING_LIMIT; GROUP BY kinds occupy ordinals 2/3. At `OSS_3014`, DSE writes `kind.ordinal()` directly (DataLimits.Serializer line 1916). Bytes limit written only for `version >= DSE_60` (line 1924). |
| `ClusteringIndexFilter.Kind` | SLICE 0, NAMES 1 | **0, 1** (same) | |
| `RowFilter.Expression.Kind` | SIMPLE 0, MAP_EQUALITY 1, THRIFT_DYN_EXPR 2, CUSTOM 3, USER 4 | **0, 1, 2, 3, 4** (same ordinals) | THRIFT_DYN_EXPR retained in DSE |
| `Operator` codes | EQ 0, GTE 1, GT 2, LTE 3, LT 4, CONTAINS 5, CONTAINS_KEY 6, IN 7, NEQ 8, IS_NOT 9, LIKE_PREFIX 10, LIKE_SUFFIX 11, LIKE_CONTAINS 12, LIKE_MATCHES 13, LIKE 14 | **0–14 same**; DSE_69 adds OR (15), NOT (16), ANN (17)... | At `OSS_3014`, only 0–14 used; DSE_69+ operators refused (deserializer asserts known operator) |
| `ColumnFilter` header byte | bit0 isFetchAll, bit1 hasQueried, bit2 hasSubSelections | **bit0 isFetchAll, bit1 hasQueried, bit2 hasSubSelections** (same bits) | **CASSANDRA-13004 fix**: at `OSS_3014`, `isFetchAll` semantics fixed (was inverted in 3.0). At `OSS_40`, meaning changes again (see ReadVersion.OSS_40 comment). |
| `ReadResponse` kind | data vs digest by command.isDigest; 3.0.14 writes `digest + data` | **Same** | Digest version written as int (handshakeVersion) |
| `PagingState` | partitionKey (short len), rowMark, remaining int, remainingInPartition int | **Same at OSS_3014** | DSE_60+ variant adds bytes limit fields |
| `AbstractBounds` kind int | Range/Bounds/IncludingExcludingBounds/ExcludingBounds with token bit | **Same** | |
| `DataRange` | keyRange + clusteringIndexFilter (+ paging variant flag) | **Same** | |
| `IndexMetadata` reference | index name string when hasIndex | **Same** | |
| `MultiRangeReadCommand` | n/a | **NOT MAPPABLE** — no OSSVerb mapping; never sent at OSS versions | Confirmed: no OSSVerb entry for MULTI_RANGE_READ |
| Repaired data tracking | none in 3.0.14 | **Absent at 3014** | Added in DSE_68+ |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/filter/DataLimits.java:86, 1914-1961` (Kind enum, Serializer), `bdp/dse-db/src/java/org/apache/cassandra/db/ReadCommand.java:110-119, 1216-1370` (ReadCommand.Kind, Serializer), `bdp/dse-db/src/java/org/apache/cassandra/db/filter/ColumnFilter.java` (header bits), `bdp/dse-db/src/java/org/apache/cassandra/db/filter/RowFilter.java` (Expression.Kind, Operator), `bdp/dse-db/src/java/org/apache/cassandra/net/ReadVerbs.java:57-66` (ReadVersion comments).

**Confidence.** HIGH

**Notes.** The DataLimits.Kind difference is the critical finding: DSE 6.9 writes GROUP BY kinds at ordinals 2/3 where Apache 3.0.14 expects THRIFT_LIMIT/SUPER_COLUMN_COUNTING_LIMIT. Since THRIFT/SUPER_COLUMN are deprecated and unused in CQL, practical interop works for CQL_LIMIT and CQL_PAGING_LIMIT. GROUP BY queries at OSS_3014 would misinterpret on Apache 3.0.14 but are not used in 3.0.14.