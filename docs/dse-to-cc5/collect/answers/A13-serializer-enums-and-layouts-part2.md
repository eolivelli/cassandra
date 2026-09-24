# Answers to Q13 — Serializers at OSS_3014: enums, flags, layouts (byte level) — Part 2

| | |
|---|---|
| Questionnaire | `Q13-serializer-enums-and-layouts.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.1` |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | bob |
| Date | 2026-09-24 |
| Completeness | 5 answered / 5 total (Part 2 covers Q13.04–Q13.08), 0 UNANSWERED |

---

### Q13.04 — WRITES/LWT/HINTS/OPERATIONS payloads at `OSS_3014`

**Answer.**

At `OSS_3014`, `MessagingVersion.OSS_3014` maps `WRITES` → `WriteVersion.OSS_30`, `LWT` → `LWTVersion.OSS_30`, `HINTS` → `HintsVersion.OSS_30`, `OPERATIONS` → `OperationsVersion.OSS_30`. All four are identical to `OSS_30` serializers (no version-specific branches between 30 and 3014 for these groups).

Below each payload describes the **exact byte sequence** written on the wire for a request (or response where noted).

#### 1. `Mutation` (verb `WRITES.WRITE`, `WRITES.VIEW_WRITE`, `WRITES.READ_REPAIR`)
From `MutationSerializer.serializeInternal` (`bdp/dse-db/src/java/org/apache/cassandra/db/Mutation.java:552-568`) and `PartitionUpdateSerializer` (`bdp/dse-db/src/java/org/apache/cassandra/db/partitions/PartitionUpdate.java:593-664`):

| Field | Type | Notes |
|---|---|---|
| modification count | unsigned VInt32 | Number of `PartitionUpdate`s (≥1) |
| For each partition: | | |
| &nbsp;&nbsp;table id | UUID (16 bytes) | `TableId.serialize` |
| &nbsp;&nbsp;partition data | `UnfilteredPartitionSerializer` at `EncodingVersion.OSS_30` | See below |

**Partition payload (`UnfilteredPartitionSerializer` at `EncodingVersion.OSS_30`)** (`bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredPartitionSerializer.java:97-190`):

| Field | Type | Notes |
|---|---|---|
| hasStatic | boolean | Written as byte (0/1) |
| header flags | byte | bit0 `isEmpty`, bit1 `isReversed`, bit2 `hasPartitionDeletion`, bit3 `hasStatic`, bit4 `hasRowEstimate` |
| partition key | bytes with VInt length | `ByteBufferUtil.writeWithVIntLength` |
| static row | if `hasStatic` | Row format below |
| regular rows | count (VInt) + each row | Row format below |
| range tombstones | count (VInt) + each marker | Marker format below |

**Row format** (`UnfilteredSerializer.serialize`, `bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredSerializer.java:129-217`):

| Field | Type |
|---|---|
| kind | byte (ordinal: STATIC 0, REGULAR 1, STATIC_EMPTY 2, etc.) |
| clustering | bytes with VInt length (`ClusteringPrefix.serialize`) |
| deletion | `DeletionTime` (markedForDeleteAt long, localDeletionTime int) |
| liveness info | timestamp (long) |
| cell count | VInt |
| for each cell: | |
| &nbsp;&nbsp;value | bytes with VInt length |
| &nbsp;&nbsp;timestamp | long |
| &nbsp;&nbsp;ttl | int |
| &nbsp;&nbsp;localDeletionTime | int (only if column.isHidden()) |
| &nbsp;&nbsp;isCounter | boolean |
| &nbsp;&nbsp;cellPath | if present: VInt length + each component |

**Range tombstone marker** (`RangeTombstoneMarker.serialize`):

| Field | Type |
|---|---|
| kind | byte (BOUNDARY 0, BOUND 1) |
| boundary | `ClusteringBound` or `ClusteringBoundary` (bytes) |
| deletion | `DeletionTime` |

**Differences from Apache 3.0.14:** Identical at `OSS_30`/`OSS_3014`. DSE adds `maxTimestamp` (long) after table id only at `DSE_68+` (`PartitionUpdate.SerializationVersion.DSE_68`).

---

#### 2. `CounterMutation` (verb `WRITES.COUNTER_FORWARDING`)
From `CounterMutationSerializer` (`bdp/dse-db/src/java/org/apache/cassandra/db/CounterMutation.java:543-563`):

| Field | Type |
|---|---|
| mutation | `Mutation` (as above) |
| consistency level | UTF string (e.g., `"QUORUM"`) |

**Apache 3.0.14:** Uses `ConsistencyLevel` by code (int). **DSE differs:** writes UTF name.

---

#### 3. `Truncation` (verb `OPERATIONS.TRUNCATE`)
From `TruncationSerializer` (`bdp/dse-db/src/java/org/apache/cassandra/db/Truncation.java:48-67`):

| Field | Type |
|---|---|
| keyspace | UTF string |
| columnFamily | UTF string |

---

#### 4. `TruncateResponse` (response to `OPERATIONS.TRUNCATE`)
From `TruncateResponseSerializer` (`bdp/dse-db/src/java/org/apache/cassandra/service/TruncateResponse.java:60-97`):

| Version | Payload |
|---|---|
| `OSS_30` / `OSS_3014` | keyspace (UTF), columnFamily (UTF), success (boolean, always `true`) |
| `DSE_60+` | empty (0 bytes) |

**Note:** At `OSS_3014`, DSE sends the 3-field form for OSS compatibility.

---

#### 5. `SnapshotCommand` (verb `OPERATIONS.SNAPSHOT`)
From `SnapshotCommand.serializer` (`bdp/dse-db/src/java/org/apache/cassandra/db/SnapshotCommand.java:28-54`):

| Field | Type |
|---|---|
| keyspace | UTF |
| table | UTF |
| snapshotName | UTF |
| clearSnapshot | boolean |

---

#### 6. `REPLICATION_FINISHED` (verb `OPERATIONS.REPLICATION_FINISHED`)
From `EmptyPayload.serializer` (`bdp/dse-db/src/java/org/apache/cassandra/net/EmptyPayload.java:29-44`): **0 bytes**.

---

#### 7. `Commit` (verb `LWT.PREPARE`, `LWT.PROPOSE`, `LWT.COMMIT`)
From `CommitSerializer` (`bdp/dse-db/src/java/org/apache/cassandra/service/paxos/Commit.java:148-176`):

| Field | Type |
|---|---|
| ballot | UUID (16 bytes) |
| partitionUpdate | `PartitionUpdate` at `PartitionUpdate.SerializationVersion.OSS_30` (same as Mutation payload above, no maxTimestamp) |

---

#### 8. `PrepareResponse` (response to `LWT.PREPARE`)
From `PrepareSerializer` (`bdp/dse-db/src/java/org/apache/cassandra/service/paxos/PrepareResponse.java:62-93`):

| Field | Type |
|---|---|
| promised | boolean |
| inProgressCommit | `Commit` (as above) |
| mostRecentCommit | `Commit` (as above) |

---

#### 9. `ProposeResponse` (response to `LWT.PROPOSE`)
From `LWTVerbs.PROPOSE` registration (`bdp/dse-db/src/java/org/apache/cassandra/service/paxos/LWTVerbs.java:83-87`): uses `BooleanSerializer` → **single byte** (0 = false, 1 = true).

---

#### 10. `HintMessage` (verb `HINTS.HINT`)
From `HintMessage.HintSerializer` and `Hint.HintSerializer` (`bdp/dse-db/src/java/org/apache/cassandra/hints/HintMessage.java:248-272`, `Hint.java:165-195`):

| Field | Type |
|---|---|
| hostId | UUID (16 bytes) |
| hintSize | unsigned VInt32 |
| &nbsp;&nbsp;creationTime | long (milliseconds) |
| &nbsp;&nbsp;gcgs | unsigned VInt32 (seconds) |
| &nbsp;&nbsp;mutation | `Mutation` (as above, using `Mutation.rawSerializers` at `PartitionUpdate.SerializationVersion.OSS_30`) |

**Encoded hint path:** When `HintDispatcher` dispatches a hint file of the *current* messaging version to a node of the *same* version, it uses `HintMessage.Encoded` which writes the pre-encoded hint bytes verbatim (hostId + VInt length + raw bytes). For OSS peers (different version), `HintMessage.Simple` is used which re-serializes via the target version's serializer. **Not byte-identical** across versions due to `Mutation` version differences.

---

#### 11. `Batch` (verb `WRITES.BATCH_STORE`)
From `BatchSerializer` (`bdp/dse-db/src/java/org/apache/cassandra/batchlog/Batch.java:113-200`):

| Field | Type |
|---|---|
| id | UUID (16 bytes) |
| creationTime | long (microseconds) |
| mutation count | unsigned VInt32 |
| For each mutation: | |
| &nbsp;&nbsp;mutationSize | unsigned VInt32 |
| &nbsp;&nbsp;mutation | `Mutation` (as above) |

**Decoded vs encoded:** Local batches (decoded) serialize as above. Remote batches (encoded) store raw bytes; at deserialization, if version matches current, they are kept encoded, else decoded.

---

#### 12. `Echo` (verb `GOSSIP.ECHO`)
Empty payload (0 bytes).

---

#### Summary: `OSS_3014` vs `OSS_30` serializer identity

| Group | `OSS_3014` maps to | Same as `OSS_30`? |
|---|---|---|
| READS | `ReadVersion.OSS_3014` | **No** (CASSANDRA-13004 ColumnFilter fix) |
| WRITES | `WriteVersion.OSS_30` | **Yes** |
| LWT | `LWTVersion.OSS_30` | **Yes** |
| HINTS | `HintsVersion.OSS_30` | **Yes** |
| OPERATIONS | `OperationsVersion.OSS_30` | **Yes** |
| GOSSIP | `GossipVersion.OSS_30` | **Yes** |
| SCHEMA | `SchemaVersion.OSS_30` | **Yes** |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-54`, `Mutation.java:552-568`, `PartitionUpdate.java:593-664`, `CounterMutation.java:543-563`, `Truncation.java:48-67`, `TruncateResponse.java:60-97`, `SnapshotCommand.java:28-54`, `Commit.java:148-176`, `PrepareResponse.java:62-93`, `HintMessage.java:248-272`, `Hint.java:165-195`, `Batch.java:113-200`.

**Confidence.** HIGH

---

### Q13.05 — Types in serialization headers and schema

**Answer.**

When DSE writes an `AbstractType` name (in `SerializationHeader` over the wire for a mutation, and in `system_schema.columns.type`), it writes the result of `type.toString()` as a UTF-8 string with VInt length (from `AbstractType.Serializer.serialize`, `bdp/dse-db/src/java/org/apache/cassandra/db/marshal/AbstractType.java:1043-1048`). The parser uses `TypeParser.parse` (`bdp/dse-db/src/java/org/apache/cassandra/db/marshal/TypeParser.java:65-115`) which looks up the class by name (default package `org.apache.cassandra.db.marshal.` if no `.` present) and invokes `getInstance(TypeParser)`.

#### Exact class-name strings written (from `toString()` implementations):

| Type | `toString()` format (example) | DSE-specific? |
|---|---|---|
| UserType (frozen) | `org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.UserType(ks, name, field1: type1, field2: type2, ...))` | No |
| UserType (non-frozen) | `org.apache.cassandra.db.marshal.UserType(ks, name, field1: type1, field2: type2, ...)` | No |
| TupleType | `org.apache.cassandra.db.marshal.TupleType(type1, type2, ...)` | No |
| ListType (frozen) | `org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.ListType(elementType))` | No |
| ListType (non-frozen) | `org.apache.cassandra.db.marshal.ListType(elementType)` | No |
| SetType (frozen) | `org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.SetType(elementType))` | No |
| SetType (non-frozen) | `org.apache.cassandra.db.marshal.SetType(elementType)` | No |
| MapType (frozen) | `org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.MapType(keyType, valueType))` | No |
| MapType (non-frozen) | `org.apache.cassandra.db.marshal.MapType(keyType, valueType)` | No |
| DurationType | `org.apache.cassandra.db.marshal.DurationType` | No |
| VectorType | `org.apache.cassandra.db.marshal.VectorType(elementType, dimension)` | **Yes (DSE)** |
| DateRangeType | `org.apache.cassandra.db.marshal.DateRangeType` | **Yes (DSE)** |
| PointType | `org.apache.cassandra.db.marshal.PointType` | **Yes (DSE)** |
| LineStringType | `org.apache.cassandra.db.marshal.LineStringType` | **Yes (DSE)** |
| PolygonType | `org.apache.cassandra.db.marshal.PolygonType` | **Yes (DSE)** |

#### OSS type names DSE's parser rejects:
- Any type whose class is not on DSE's classpath (e.g., Cassandra 5.0+ new types like `org.apache.cassandra.db.marshal.VectorType` if not backported, or hypothetical `org.apache.cassandra.db.marshal.NewType`).
- DSE 6.9 includes VectorType, DateRangeType, PointType, LineStringType, PolygonType. A C* 5.0 type not present in DSE 6.9 (e.g., `org.apache.cassandra.db.marshal.AnnotationType` if added in 5.0) would cause `ClassNotFoundException` → `ConfigurationException` during `TypeParser.parse` (`TypeParser.java:366`).

**Evidence.** `AbstractType.java:1043-1048`, `TypeParser.java:65-115`, `UserType.java:393`, `TupleType.java:486`, `VectorType.java:299`, `DateRangeType.java` (DSE), `PointType.java` (DSE).

**Confidence.** HIGH

---

### Q13.06 — Read digest

**Answer.**

Digest computed by `UnfilteredRowIterators.digest` (`bdp/dse-db/src/java/org/apache/cassandra/db/rows/UnfilteredRowIterators.java:158-229`) and `UnfilteredRowIterators.digestPartition` (lines 198-220). Hash algorithm: **MD5** (`Hashing.md5()`, `HashingUtils.CURRENT_HASH_FUNCTION`, `bdp/dse-db/src/java/org/apache/cassandra/utils/HashingUtils.java:35`).

**Byte sequence fed to hasher (in order):**

1. **Partition key** — raw bytes (`HashingUtils.updateBytes`)
2. **Partition-level deletion** — `markedForDeleteAt` only (long, `HashingUtils.updateWithLong`); `localDeletionTime` explicitly **excluded** (`DeletionTime.digest`, `DeletionTime.java:84-90`)
3. **Regular columns** — column names (from `Columns.digest`, `Columns.java:565`)
4. **Static columns** — column names (only if static row non-empty)
5. **Reverse order flag** — boolean (`HashingUtils.updateWithBoolean`)
6. **Static row** (if present):
   - kind (byte ordinal)
   - clustering (empty for static)
   - deletion (`markedForDeleteAt` long)
   - liveness info (timestamp long)
   - each cell:
     - value bytes
     - timestamp (long)
     - ttl (int)
     - localDeletionTime (int, **only if column.isHidden()**)
     - isCounter (boolean)
     - cellPath (if present)
7. **Each regular row** (in clustering order):
   - kind (byte)
   - clustering (bytes)
   - deletion (`markedForDeleteAt` long)
   - liveness info (timestamp long)
   - each cell (same as static row)
8. **Range tombstone markers** (each):
   - kind (byte: BOUNDARY/BOUND)
   - boundary/bound (bytes)
   - deletion (`markedForDeleteAt` long)

**Excluded from digest:**
- `EncodingStats` (minTimestamp, minLocalDeletionTime, minTTL) — **not included**
- `nowInSec` — **not included**
- `localDeletionTime` of partition deletion — **excluded** (comment: "intrinsically a local information")
- `localDeletionTime` of regular cells — **only for hidden columns**

**Evidence.** `UnfilteredRowIterators.java:158-229`, `DeletionTime.java:84-90`, `AbstractCell.java:153-195`, `LivenessInfo.java:162-165`, `HashingUtils.java:35`.

**Confidence.** HIGH

---

### Q13.07 — Message-level flags in OSS dialect

**Answer.**

**OSS header has no per-message "flags" byte.** The OSS message format (`OSSMessageSerializer.serialize`, `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:126-175`) is:

1. Magic (int, 4 bytes)
2. Message ID (int, 4 bytes)
3. Timestamp (int, 4 bytes)
4. From address (CompactEndpoint: 1 byte length + bytes)
5. Verb ID (int, 4 bytes = `OSSVerb.ordinal()`)
6. Parameter count (int, 4 bytes)
7. Parameters (each: key as UTF, value length as int, value bytes)
8. Payload size (int, 4 bytes)
9. Payload (bytes)

**Parameter keys DSE may add** (from `computeLegacyParameters`, `OSSMessageSerializer.java:205-258`):

| Key constant | Wire string | Added when |
|---|---|---|
| `TRACE_HEADER` | `"TraceSession"` | Tracing active (request or response) |
| `TRACE_TYPE` | `"TraceType"` | Tracing active |
| `FAILURE_CALLBACK_PARAM` | `"CAL_BAC"` | Request, not one-way |
| `FORWARD_TO` | `"FWD_TO"` | Request has forwards |
| `FORWARD_FROM` | `"FWD_FRM"` | Request is forwarded |
| `FAILURE_RESPONSE_PARAM` | `"FAIL"` | Response is failure |
| `FAILURE_REASON_PARAM` | `"FAIL_REASON"` | Response is failure (with reason code) |

**Total: 7 parameter keys.** No DSE-only keys beyond these at `OSS_3014`.

**Unknown parameter keys received:** Ignored. `rawParameters` is a `Map<String, ByteBuffer>`; only known keys are removed/processed (`extractAndRemoveTracingInfo`, `extractAndRemoveForwards`, failure handling). Unrecognized keys remain in `MessageParameters` and are not fatal.

**Evidence.** `OSSMessageSerializer.java:126-175, 205-258, 338-340, 439-457`.

**Confidence.** HIGH

---

### Q13.08 — Sizes and limits

**Answer.**

| Parameter | Default | Config property | Notes |
|---|---|---|---|
| `LARGE_MESSAGE_THRESHOLD` | 64 KB (65536 bytes) | `otcp_large_message_threshold` | Messages > this routed to `LARGE_MESSAGE` connection |
| Small connection max buffer | 64 KB | `otc_small_max_message_buffer_kb` | Must be ≥ `LARGE_MESSAGE_THRESHOLD` |
| Large connection max buffer | 1024 KB | `otc_large_max_message_buffer_kb` | Must be > `LARGE_MESSAGE_THRESHOLD` |
| Max frame size (native transport) | 256 MB | `native_transport_max_frame_size_in_mb` | Hard limit for any single frame |

**Routing logic** (`Message.kind()`, `bdp/dse-db/src/java/org/apache/cassandra/net/Message.java:478`; `InboundMessageHandler.maybeSetMessageKind`, `InboundMessageHandler.java:363-373`):
- If `payloadSize > LARGE_MESSAGE_THRESHOLD` → `Message.Kind.LARGE`
- Else if gossip → `Message.Kind.GOSSIP`
- Else → `Message.Kind.SMALL`

**If a "large" message arrives on the small connection:**
- `InboundMessageHandler.maybeSetMessageKind` detects it and sets `messageKind = LARGE`.
- The message is still processed on that connection (no automatic close/reconnect).
- However, the small connection's buffer is sized for ≤64 KB (`otc_small_max_message_buffer_kb`). A message exceeding this will cause `IllegalStateException: Invalid message, too large` in `OutboundMessageHandler`/`OutboundLargeMessageHandler` (`bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessageHandler.java:129`, `OutboundLargeMessageHandler.java:119`).
- In practice, large messages are sent on the dedicated large connection by the sender (`OutboundMessagingPool` routes by size), so this should not occur unless misconfigured.

**Evidence.** `OutboundMessagingPool.java:53`, `Config.java:175,389-390`, `DatabaseDescriptor.java:2731,3383,3388`, `Message.java:478`, `InboundMessageHandler.java:363-373`, `OutboundMessageHandler.java:129`.

**Confidence.** HIGH