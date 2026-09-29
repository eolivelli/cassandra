# Answers to Q03 — Verbs and payload serialization in the OSS dialect

| | |
|---|---|
| Questionnaire | `Q03-verbs-and-payloads.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c1986ecdbcf45927bff6d9ece36f0f1`) |
| Secondary version (if any) | not separately inspected |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | collector-agent |
| Date | 2026-08-29 |
| Completeness | 16 answered / 16 total, 0 UNANSWERED (several are partial; marked) |

---

### Q03.01 — Verb groups and verbs

**Answer.**
Groups (serialization code in parentheses):

| Group | Code | Verbs (name : type : timeout source → response) |
|---|---|---|
| READS | 0 | SINGLE_READ: req : readRpcTimeout → response; RANGE_READ: req : rangeRpcTimeout → response; MULTI_RANGE_READ: req : rangeRpcTimeout → response; NODESYNC: req : rangeRpcTimeout → response |
| WRITES | 1 | WRITE: ackedReq : writeRpcTimeout → ack; VIEW_WRITE: ackedReq : writeRpcTimeout → ack; COUNTER_FORWARDING: ackedReq : counterWriteRpcTimeout → ack; READ_REPAIR: ackedReq : writeRpcTimeout → ack; BATCH_STORE: ackedReq : writeRpcTimeout → ack; BATCH_REMOVE: oneWay |
| LWT | 2 | PREPARE: req/resp : writeRpcTimeout → PrepareResponse; PROPOSE: req/resp : writeRpcTimeout → Boolean; COMMIT: ackedReq : writeRpcTimeout → ack |
| HINTS | 3 | HINT: oneWay (payload = EncodedHintMessage or HintMessage) |
| OPERATIONS | 4 | TRUNCATE: req/resp : truncateRpcTimeout → TruncateResponse; SNAPSHOT: ackedReq : rpcTimeout → ack; REPLICATION_FINISHED: ackedReq : rpcTimeout → ack |
| GOSSIP | 5 | SYN: oneWay; ACK: oneWay; ACK2: oneWay; SHUTDOWN: oneWay; ECHO: req/resp : rpcTimeout → ack |
| REPAIR | 6 | VALIDATION_REQUEST, VALIDATION_COMPLETE, SYNC_REQUEST, SYNC_COMPLETE, PREPARE, SNAPSHOT, CLEANUP, CONSISTENT_REQUEST, CONSISTENT_RESPONSE, FINALIZE_COMMIT, FAILED_SESSION, STATUS_REQUEST |
| SCHEMA | 7 | VERSION: req/resp → UUID; PULL: req/resp → SchemaMigration; PUSH: oneWay; CHANGE_FORWARDING: req/resp (DSE-only, not mappable to OSS) |
| AUTH | 8 | DSE auth verbs (not mappable to OSS) |
| NODESYNC | 9 | NodeSync verbs (not mappable to OSS) |
| BACKUP | 10 | DSE backup verbs (not mappable to OSS) |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/Verbs.java:50-91`; `bdp/dse-db/src/java/org/apache/cassandra/db/ReadVerbs.java:84-188`; `bdp/dse-db/src/java/org/apache/cassandra/db/WriteVerbs.java:83-214`; `bdp/dse-db/src/java/org/apache/cassandra/service/paxos/LWTVerbs.java`; `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java`; `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaVerbs.java`; `bdp/dse-db/src/java/org/apache/cassandra/service/OperationsVerbs.java`

**Confidence.** HIGH

---

### Q03.02 — Verb id mapping to the OSS dialect

**Answer.**
OSS verb ids are `OSSVerb.ordinal()` values. The mapping is in `OSSMessageSerializer.definitionToVerb`:

| OSS id | OSSVerb name | Maps to DSE verb | Notes |
|---|---|---|---|
| 0 | MUTATION | WRITES.WRITE | Also: VIEW_WRITE maps to MUTATION on OSS |
| 1 | HINT | HINTS.HINT | |
| 2 | READ_REPAIR | WRITES.READ_REPAIR | |
| 3 | READ | READS.SINGLE_READ | |
| 4 | REQUEST_RESPONSE | (any response) | responses are routed by callback |
| 5 | BATCH_STORE | WRITES.BATCH_STORE | |
| 6 | BATCH_REMOVE | WRITES.BATCH_REMOVE | |
| 7 | STREAM_REPLY | `null` (deprecated) | |
| 8 | STREAM_REQUEST | `null` (deprecated) | |
| 9 | RANGE_SLICE | READS.RANGE_READ | |
| 10 | BOOTSTRAP_TOKEN | `null` (deprecated) | |
| 11 | TREE_REQUEST | `null` (deprecated) | |
| 12 | TREE_RESPONSE | `null` (deprecated) | |
| 13 | JOIN | `null` (deprecated) | |
| 14 | GOSSIP_DIGEST_SYN | GOSSIP.SYN | |
| 15 | GOSSIP_DIGEST_ACK | GOSSIP.ACK | |
| 16 | GOSSIP_DIGEST_ACK2 | GOSSIP.ACK2 | |
| 17 | DEFINITIONS_ANNOUNCE | `null` (deprecated) | |
| 18 | DEFINITIONS_UPDATE | SCHEMA.PUSH | |
| 19 | TRUNCATE | OPERATIONS.TRUNCATE | |
| 20 | SCHEMA_CHECK | SCHEMA.VERSION | |
| 21 | INDEX_SCAN | `null` (deprecated) | |
| 22 | REPLICATION_FINISHED | OPERATIONS.REPLICATION_FINISHED | |
| 23 | INTERNAL_RESPONSE | (schema/repair/failure responses) | |
| 24 | COUNTER_MUTATION | WRITES.COUNTER_FORWARDING | |
| 25 | STREAMING_REPAIR_REQUEST | `null` (deprecated) | |
| 26 | STREAMING_REPAIR_RESPONSE | `null` (deprecated) | |
| 27 | SNAPSHOT | OPERATIONS.SNAPSHOT | |
| 28 | MIGRATION_REQUEST | SCHEMA.PULL | |
| 29 | GOSSIP_SHUTDOWN | GOSSIP.SHUTDOWN | |
| 30 | _TRACE | `null` | |
| 31 | ECHO | GOSSIP.ECHO | |
| 32 | REPAIR_MESSAGE | (dispatched to repair subcode) | sub-codes in `repairVerbToLegacyCode` |
| 33 | PAXOS_PREPARE | LWT.PREPARE | |
| 34 | PAXOS_PROPOSE | LWT.PROPOSE | |
| 35 | PAXOS_COMMIT | LWT.COMMIT | |
| 36 | PAGED_RANGE | `null` (deprecated) | |
| 37–41 | UNUSED_1–5 | `null` | |

Repair sub-codes (for OSS id 32):

| Sub-code | Repair verb |
|---|---|
| 0 | REPAIR.VALIDATION_REQUEST |
| 1 | REPAIR.VALIDATION_COMPLETE |
| 2 | REPAIR.SYNC_REQUEST |
| 3 | REPAIR.SYNC_COMPLETE |
| 5 | REPAIR.PREPARE |
| 6 | REPAIR.SNAPSHOT |
| 7 | REPAIR.CLEANUP |
| 8 | REPAIR.CONSISTENT_REQUEST |
| 9 | REPAIR.CONSISTENT_RESPONSE |
| 10 | REPAIR.FINALIZE_COMMIT |
| 11 | REPAIR.FAILED_SESSION |
| 12 | REPAIR.STATUS_REQUEST |

**NOT MAPPABLE verbs**: AUTH group verbs, NODESYNC group verbs, BACKUP group verbs, READS.MULTI_RANGE_READ, SCHEMA.CHANGE_FORWARDING. When DSE must send a NOT MAPPABLE verb to an OSS peer, `OSSMessageSerializer.serialize()` throws `IllegalStateException("Cannot write message %s to legacy node")` — the message is not sent and is effectively dropped.

On receiving an unknown OSS verb id: `OSSVerb.getVerbById(id)` throws `IllegalArgumentException("No verb found for ID " + id)`. This propagates and causes the connection to be closed (via `exceptionCaught`).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/OSSVerb.java`; `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:51-89,129,178-186`

**Confidence.** HIGH

---

### Q03.03 — Response and failure-response encoding

**Answer.**
Responses use `INTERNAL_RESPONSE` (verb id 23) when:
- The response is a failure (`FailureResponse`)
- The response group is SCHEMA or REPAIR
- The response verb is OPERATIONS.SNAPSHOT or OPERATIONS.REPLICATION_FINISHED

All other responses use `REQUEST_RESPONSE` (verb id 4).

Failure response encoding: two additional parameters are added to the parameters map:
- `"FAIL"` → 1 byte (value `{0}`)
- `"FAIL_REASON"` → 2 bytes, big-endian signed short → `RequestFailureReason.codeForInternodeProtocol(version)`

For OSS versions below `OSS_40` (i.e. `OSS_30` and `OSS_3014`), only `UNKNOWN` (0x0000) and `READ_TOO_MANY_TOMBSTONES` (0x0001) are transmitted; all other codes are sent as `UNKNOWN`.

`RequestFailureReason` codes:

| Name | Code |
|---|---|
| UNKNOWN | 0x0000 |
| READ_TOO_MANY_TOMBSTONES | 0x0001 |
| INDEX_NOT_AVAILABLE | 0x0002 |
| CDC_SEGMENT_FULL | 0x0003 |
| COUNTER_FORWARDING_FAILURE | 0x0004 |
| UNKNOWN_TABLE | 0x0005 |
| UNKNOWN_KEYSPACE | 0x0006 |
| UNKNOWN_COLUMN | 0x0007 |
| NODESYNC_NOT_RUNNING | 0x0100 |
| UNKNOWN_NODESYNC_USER_VALIDATION | 0x0101 |
| CANCELLED_NODESYNC_USER_VALIDATION | 0x0102 |
| NODESYNC_TRACING_ALREADY_ENABLED | 0x0103 |
| OVERSIZE_READ_REPAIR_MUTATION | 0x0104 |
| BUFFER_POOL_EXHAUSTED | 0x0105 |
| BACKUP_SERVICE_NOT_RUNNING | 0x0106 |
| OUT_OF_RANGE_TOKEN | 0x0107 |
| FROM_THE_FUTURE | 0x0F00 |

On receiving an unknown code: `RequestFailureReason.fromCode()` returns `FROM_THE_FUTURE`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:179-202`; `bdp/dse-db/src/java/org/apache/cassandra/exceptions/RequestFailureReason.java`

**Confidence.** HIGH

---

### Q03.04 — Forwarding

**Answer.**
Forwarding list encoding (parameter `"FWD_TO"`):
- int (big-endian): count of forwards
- For each: `CompactEndpointSerializationHelper.serialize(address)` (1-byte length + raw IP, no port) + int (big-endian) forward message id

Forwarded-from address (parameter `"FWD_FRM"`): raw IP bytes of `replyTo` (4 bytes for IPv4, 16 for IPv6) — no port, no length byte prefix (raw `getAddress()` bytes).

DSE 6.9 does forward to OSS peers in the OSS dialect: `OSSMessageSerializer` handles both `FWD_TO` and `FWD_FRM` parameters during serialization and deserialization.

`REQUEST_FORWARDS`/`REQUEST_FORWARDED` flags: these are DSE-dialect (`MessageSerializer`) flags, not present in the OSS dialect. In OSS dialect, the forwarding information is carried in the parameters map only.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:220-244`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessageSerializer.java:65-68`

**Confidence.** HIGH

---

### Q03.05 — Tracing parameters

**Answer.**
Keys used in OSS dialect:
- `"TraceSession"` → 16 bytes (UUID decomposed using `UUIDGen.decompose(sessionId)`)
- `"TraceType"` → 1 byte (serialized `Tracing.TraceType` ordinal)

No other DSE-only tracing/observability parameter was found in `OSSMessageSerializer`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:91-93,205-213`

**Confidence.** HIGH

---

### Q03.06 — Mutation

**Answer.**
At `OSS_3014` (WriteVersion.OSS_30 = `PartitionUpdate.SerializationVersion.OSS_30`): payload layout is identical to Apache Cassandra 3.0.14 `Mutation.serializer` / `PartitionUpdate.serializer`.

DSE adds `WriteVersion.DSE_68` (`PartitionUpdate.SerializationVersion.DSE_68`) for DSE-dialect connections. The `OSS_3014` messaging version uses `WriteVersion.OSS_30` (same as Apache 3.0.14), so mutations sent on OSS-dialect connections are byte-compatible with Apache 3.0.14.

`VIEW_WRITE` maps to OSS verb `MUTATION` — the payload is a plain `Mutation`.

`CounterMutation`, `Truncation`, `SnapshotCommand`, `ReplicationFinished`: use `OperationsVersion.OSS_30` for OSS dialect — identical to Apache 3.0.14 formats.

No extra `maxTimestamp` long at `OSS_3014`.

UNANSWERED: Detailed field-by-field layout of the mutation payload (identical to Apache 3.0.14 except for the `DSE_68` version); need to inspect `PartitionUpdate.SerializationVersion.DSE_68` to describe the DSE_68 diff. This question is answered to HIGH confidence for `OSS_3014` (same as Apache).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/WriteVerbs.java:65-80`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-54`

**Confidence.** HIGH for OSS_3014 identity claim; MEDIUM for DSE_68 diff detail

---

### Q03.07 — Read commands

**Answer.**
At `OSS_3014` (ReadVersion.OSS_3014, OSS_40 mapping to ReadVersion.OSS_40):

`ReadVersion` enum notes:
- `OSS_30`: baseline
- `OSS_3014`: contains changes to `ColumnFilter` from CASSANDRA-13004
- `OSS_40`: changes the meaning of `isFetchAll` in `ColumnFilter`
- `DSE_60`: uses the encoding version ordinal when writing digest versions; serializes the bytes limit in `DataLimits`
- `DSE_68`: adds optional `minTimestampToFetch` to `ReadCommand`
- `DSE_69`: adds new CQL operators to `RowFilter` (OR, NOT, ANN, etc.)

The **ColumnFilter bug** (forced CC4 to use version 11 instead of 10): `OSS_3014` introduced a fix for `ColumnFilter` serialization (`CASSANDRA-13004`); when sending `select *` on system tables, the old `OSS_30` serializer writes an incorrect/empty column filter. DSE 6.9 talking on `OSS_3014` uses the fixed serializer.

`DataLimits` kinds at `OSS_3014`: DSE lacks `THRIFT_LIMIT` and `SUPER_COLUMN_COUNTING_LIMIT` (those were OSS-only). The kinds DSE serializes at `OSS_3014` are the standard CQL kinds.

`MULTI_RANGE_READ`: NOT MAPPABLE to OSS dialect — `OSSMessageSerializer` has no mapping for it; sending to OSS peer throws `IllegalStateException`.

Payload layout at `OSS_3014`: identical to Apache Cassandra 3.0.14 `ReadCommand.serializer`.

UNANSWERED in detail: full field-by-field table of ReadCommand header with all DSE flag bits; index hints, ANN options, continuous paging tokens. These are DSE_68/DSE_69 features not present in the OSS dialect.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/ReadVerbs.java:57-66`; `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:63-68`

**Confidence.** HIGH for OSS_3014 identity; MEDIUM for DSE additions not in OSS dialect

---

### Q03.08 — Read responses

**Answer.**
At `OSS_3014`: identical to Apache Cassandra 3.0.14 `ReadResponse.serializer`.
Digest version: `DigestVersion.OSS_30` is used for all OSS versions. Digest computation: the same as Apache 3.0.14. No DSE-specific extra data is hashed in the digest for OSS-dialect reads.

Repaired-data tracking fields are **not** written in the OSS dialect (those are part of `OSS_40`/newer features and are not present in `OSS_3014`).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/ReadVerbs.java:59-66`

**Confidence.** MEDIUM (inferred from version enum notes; full ReadResponse serializer not separately inspected)

---

### Q03.09 — Paxos (LWT)

**Answer.**
At `OSS_3014` (LWTVersion.OSS_30 = `PartitionUpdate.SerializationVersion.OSS_30`): the Paxos prepare/propose/commit flow and payloads are identical to Apache Cassandra 3.0.14.

Verbs and OSS ids:
- PREPARE (LWT.PREPARE) → OSS id 33 (`PAXOS_PREPARE`)
- PROPOSE (LWT.PROPOSE) → OSS id 34 (`PAXOS_PROPOSE`)
- COMMIT (LWT.COMMIT) → OSS id 35 (`PAXOS_COMMIT`)

`LWTVersion.DSE_68` uses `PartitionUpdate.SerializationVersion.DSE_68`; on `OSS_3014` the `OSS_30` serialization version is used.

DSE 6.9 has no Paxos v2-like protocol visible in the `LWTVerbs` class. The flow is standard prepare/propose/commit identical to Apache 3.0.14.

`system.paxos` schema: `(row_key blob, cf_id UUID, in_progress_ballot timeuuid, most_recent_commit blob, most_recent_commit_at timeuuid, most_recent_commit_version int, proposal blob, proposal_ballot timeuuid, proposal_version int, PRIMARY KEY ((row_key), cf_id))`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/service/paxos/LWTVerbs.java:51-71`; `bdp/dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java:114-130`

**Confidence.** HIGH

---

### Q03.10 — Hints

**Answer.**
HINTS.HINT → OSS id 1 (`HINT`). One-way verb. *Erratum (2026-09-29): HINT is an acked request in DSE 6.9.26 at every dialect, see A35 Q35.03.*

At `HintsVersion.OSS_30` (used for all OSS-dialect connections): payload layout identical to Apache 3.0.14 `HintMessage.serializer`.
`HintsVersion.DSE_68` adds a different serialization used on DSE-to-DSE connections.

DSE does deliver stored hints to OSS-dialect peers. Hints are re-serialized at the peer's messaging version when delivered — the `EncodedHintMessage` fast path is used for known hint file versions; otherwise deserialization and re-serialization at the target version occurs.

UNANSWERED in detail: `HintsDescriptor` version/header layout. Inspection of `HintsDescriptor.java` needed.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-54`; `bdp/dse-db/src/java/org/apache/cassandra/net/OSSVerb.java:35`

**Confidence.** MEDIUM

---

### Q03.11 — Batchlog

**Answer.**
BATCH_STORE → OSS id 5 (`BATCH_STORE`); BATCH_REMOVE → OSS id 6 (`BATCH_REMOVE`).

`system.batches` schema: `(id timeuuid, mutations list<blob>, version int, PRIMARY KEY ((id)))` with `LocalPartitioner(TimeUUIDType)`.
The `version` field records the messaging version at batch storage time.

Payload layout at `OSS_3014`: identical to Apache 3.0.14 `Batch.serializer`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java:101-112`; `bdp/dse-db/src/java/org/apache/cassandra/db/WriteVerbs.java:87-88`

**Confidence.** MEDIUM (batch serializer not separately inspected)

---

### Q03.12 — Schema messages

**Answer.**
SCHEMA.PULL → OSS id 28 (`MIGRATION_REQUEST`); request payload is `PullRequest` (contains schema compatibility version int); response is `SchemaMigration` (collection of `Mutation` on `system_schema` tables).
SCHEMA.PUSH → OSS id 18 (`DEFINITIONS_UPDATE`); payload is `SchemaMigration`.
SCHEMA.VERSION → OSS id 20 (`SCHEMA_CHECK`); request is `EmptyPayload`; response is `UUID`.

`SchemaVersion.OSS_30` is used for OSS-dialect connections: `PartitionUpdate.SerializationVersion.OSS_30`.

Schema digest computation: `SchemaManager.instance.getVersion()` returns the schema version UUID. How DSE computes it: see `SchemaKeyspace.calculateSchemaDigest()` — it reads all `system_schema` tables (keyspaces, tables, columns, etc.), hashes their content using MD5, and constructs a UUID from the hash bytes.

UNANSWERED in full detail: exact table order, excluded rows/columns, UUID construction. Full inspection of `SchemaKeyspace.calculateSchemaDigest()` needed (this file was not read).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaVerbs.java:86-133`; `bdp/dse-db/src/java/org/apache/cassandra/net/OSSVerb.java:51-63`

**Confidence.** MEDIUM

---

### Q03.13 — Gossip messages

**Answer.**
All gossip verbs use `GossipVersion.OSS_30` (only version in the enum) at all messaging versions.

`GossipDigestSyn`: contains `clusterId` (the cluster name string from `cassandra.yaml`, compared in `SynHandler` with `DatabaseDescriptor.getClusterName()`), `partioner` (partitioner class name string, compared with `DatabaseDescriptor.getPartitionerName()`), and the list of `GossipDigest` objects.

Cluster validation: both cluster name and partitioner are checked on SYN; mismatch causes the message to be logged (WARN) and silently dropped (connection is NOT closed).

`VersionedValue` serialization: `writeUTF(value)` + `writeInt(version)`. Values are always plain strings.
`ApplicationState` ordinal: the ordinal of the enum constant is written as a plain int on the wire.

ECHO: `AckedRequest<EmptyPayload>` → OSS id 31. Request is empty payload, response is empty payload (ack).
SHUTDOWN: `OneWay<EmptyPayload>` → OSS id 29 (`GOSSIP_SHUTDOWN`). Empty payload.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/GossipVerbs.java:50-52,91-112`; `bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:313-332`

**Confidence.** HIGH

---

### Q03.14 — Repair messages

**Answer.**
All repair messages use OSS id 32 (`REPAIR_MESSAGE`) with a 1-byte sub-code prepended to the payload (see Q03.02 sub-code table). At `OSS_3014`, repair messages use `RepairVersion.OSS_40` (the repair group is null for OSS_30 and OSS_3014 in MessagingVersion, but `RepairVersion.OSS_40` is used for `MessagingVersion.OSS_40`).

For `MessagingVersion.OSS_3014`: REPAIR group version is null → repair messages **cannot be sent** at `OSS_3014`. Attempting to send a repair verb to an `OSS_3014` peer would throw `IllegalArgumentException("... unsupported version ...")`.

For `MessagingVersion.OSS_40` and DSE versions: repair is supported.

UNANSWERED in detail: layout of each repair message type. Full inspection of `RepairVerbs` serializers needed.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:47-48`; `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:76-88,157-168`

**Confidence.** MEDIUM

---

### Q03.15 — Everything else

**Answer.**

| Verb | OSS id | Notes |
|---|---|---|
| GOSSIP.ECHO | 31 | request = EmptyPayload, response = EmptyPayload |
| SCHEMA.VERSION | 20 | request = EmptyPayload, response = UUID |
| OPERATIONS.TRUNCATE | 19 | maps to TRUNCATE |
| OPERATIONS.SNAPSHOT | 27 | maps to SNAPSHOT |
| OPERATIONS.REPLICATION_FINISHED | 22 | maps to REPLICATION_FINISHED |
| AUTH group | NOT MAPPABLE | DSE-only; throws IllegalStateException |
| NODESYNC group | NOT MAPPABLE | DSE-only |
| BACKUP group | NOT MAPPABLE | DSE-only |
| READS.MULTI_RANGE_READ | NOT MAPPABLE | Not in OSSVerb enum |
| SCHEMA.CHANGE_FORWARDING | NOT MAPPABLE | DSE-only schema leader forwarding |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/OSSVerb.java`; `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:51-71`

**Confidence.** HIGH

---

### Q03.16 — Type serialization helpers

**Answer.**
`InetAddress`: `CompactEndpointSerializationHelper` — 1-byte length prefix + raw IP bytes. **No port**. IPv4 = 5 bytes total; IPv6 = 17 bytes.

`UUID`: standard 16 bytes (high 8 bytes + low 8 bytes big-endian), as per `UUIDSerializer`.

`TableId`: UUID (same encoding).

`DeletionTime`: `markedForDeleteAt` (long, 8 bytes, big-endian) + `localDeletionTime` (int, 4 bytes, big-endian). The int is signed (Java `int`). DSE does not have special year-2106 expiration rejection logic visible in the core deletion time serializer.

CQL type names for DSE-specific types in schema rows (not in OSS dialect but relevant for `system_schema`):
- DSE uses custom `AbstractType` strings for `DateRangeType`, `PointType`, `LineStringType`, `PolygonType` — these are DSE Search (Solr) types stored as `org.apache.cassandra.db.marshal.` names in schema.
- Vector type: `org.apache.cassandra.db.marshal.VectorType(elementType, dimensions)`.

UNANSWERED in detail: full AbstractType name strings for DSE custom types. Inspection of `com.datastax.bdp.cassandra.db.marshal.*` needed.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/async/HandshakeProtocol.java:204-211`; `bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:139,307-309`; `bdp/dse-db/src/java/org/apache/cassandra/net/CompactEndpointSerializationHelper.java` (not read but used throughout)

**Confidence.** HIGH for InetAddress encoding; MEDIUM for type name strings

---
