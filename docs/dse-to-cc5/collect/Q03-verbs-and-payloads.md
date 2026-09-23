# Q03 — Verbs and payload serialization in the OSS dialect

Goal: for every message a CC5 node may exchange with a DSE 6.9 node, know the verb id on the wire
and the exact payload layout at OSS messaging version 11 (`OSS_3014`), including every place where
DSE deviates from Apache Cassandra 3.0.14. This is the largest questionnaire; deliver it in parts
(Q03.01–Q03.04 first, then reads/writes, then the rest).

Hints: `org.apache.cassandra.net.Verbs`, `VerbGroup`, `OSSMessageSerializer`, `MessageSerializer`,
`org.apache.cassandra.net.*Verbs` (one class per group), each payload's `serializer` field.

### Q03.01 — Verb groups and verbs
Give the table of all verb groups (id, name) and, within each group, all verbs: name, whether it is
a request or a response, the request's timeout source, and the response verb it pairs with.

### Q03.02 — Verb id mapping to the OSS dialect
For every verb in Q03.01, give the OSS verb id used on an OSS-dialect connection (the integer written
in the header) or `NOT MAPPABLE`. Give the reverse table too: for every OSS 3.0.14 verb id
(0 = MUTATION … see Apache `MessagingService.Verb`), which DSE verb DSE dispatches it to, or
`UNKNOWN`. Then describe what DSE does when it must send a `NOT MAPPABLE` verb to an OSS peer
(exception? request failure? silently skip the peer?) and what it does on receiving an unknown OSS
verb id (drop, log message text, close connection).

### Q03.03 — Response and failure-response encoding
How are responses written in the OSS dialect: which verb id (`REQUEST_RESPONSE`, `INTERNAL_RESPONSE`),
and how a **failure** response is encoded (parameter key, reason code encoding). Give the table of
`RequestFailureReason` codes (name → numeric value) as DSE sends and reads them, and what happens on
an unknown code.

### Q03.04 — Forwarding
Describe the layout of the forwarding parameter (list of target addresses + ids) as written in the
OSS dialect, whether addresses include a port, and whether DSE 6.9 forwards to OSS peers at all or
sends direct copies instead. Describe the `REQUEST_FORWARDS`/`REQUEST_FORWARDED` flags and whether
they are ever set on OSS-dialect messages.

### Q03.05 — Tracing parameters
Keys and encodings of trace session id and trace type; any DSE-only tracing/observability parameter.

For each payload below, give the §4 layout table at `OSS_3014`, mark **(DSE)** rows, and state the
Apache 3.0.14 serializer you compared with. If DSE reuses the Apache 3.0.14 serializer unchanged,
say so; we still need you to have compared it.

### Q03.06 — Mutation
`Mutation` and `PartitionUpdate` (including `UnfilteredRowIteratorSerializer` header, `SerializationHeader`
with column subsets, row flags, cell encoding, deletion times, tombstones, range tombstone markers,
counter cells, frozen collections/UDT/tuple encoding). Confirm whether an extra `maxTimestamp` long is
written at any version (we saw a version that carries one) and at which versions exactly.
Also `CounterMutation`, `Truncation`/`TruncateResponse`, `SnapshotCommand`, `ReplicationFinished`/`REPLICATION_FINISHED`.

### Q03.07 — Read commands
`SinglePartitionReadCommand`, `PartitionRangeReadCommand`, the abstract `ReadCommand` header (kind,
flags: digest, for-thrift, index, ann/other DSE flags), `DataLimits` (kinds and their ordinals on the
wire; we know DSE lacks `THRIFT_LIMIT` and `SUPER_COLUMN_COUNTING_LIMIT`), `ColumnFilter`
(all fetch/queried modes; **describe the known "column filter bug on `select *` on system tables"
that forced CC4 to use 11 instead of 10**), `RowFilter` and every expression kind (simple, custom
index, user, thrift/compact, DSE-only kinds), `ClusteringIndexFilter` (names, slice, DSE-only),
`DataRange`, `AbstractBounds` kinds, `PagingState`, `IndexMetadata` references, `nowInSec`/timestamps,
and any DSE-only trailing fields (index hints, ann options, continuous paging tokens, tracing).
Also `MultiRangeReadCommand` / `MultiRangeReadResponse` if DSE 6.9 has them, and whether they are ever
sent to an OSS peer.

### Q03.08 — Read responses
`ReadResponse` kinds (data, digest, remote data), the `UnfilteredPartitionIterator` stream encoding,
digest computation (which digest algorithm, what is hashed, whether DSE hashes anything extra that
would make a DSE digest differ from an Apache 3.0.14 digest for the same data — this is critical:
digest mismatch means permanent read repair), and whether repaired-data tracking fields are ever
written in the OSS dialect.

### Q03.09 — Paxos (LWT)
`Commit` (ballot + partition update), `PrepareResponse`, `ProposeResponse`, `PaxosCommit` payloads and
the four paxos verbs' ids, including how the ballot is encoded (UUID v1) and any DSE additions. State
whether DSE 6.9 has any Paxos "v2"-like protocol and if not, confirm the flow is prepare/propose/commit
identical to Apache 3.0.14. Give the schema of `system.paxos` (columns and types).

### Q03.10 — Hints
`HintMessage` layout (host id, hint: creation time, gc grace, mutation), the "encoded hint" fast path
and the hint file version DSE writes (also on disk: `HintsDescriptor` version and header layout), and
the verb ids. Does DSE deliver stored hints to a peer speaking an OSS dialect, and does it re-serialize them?

### Q03.11 — Batchlog
`Batch` payload (id, creation time, list of encoded mutations and decoded mutations) and verb ids
(store, remove), plus the schema of `system.batches` (columns and types) and the `version` value written.

### Q03.12 — Schema messages
The schema pull request payload (probably empty), the pull **response** payload (a collection of
`Mutation` on `system_schema` tables: how the collection is encoded, which tables are included and
in which order, whether keyspaces like `system` are included), the schema push payload, and the verb
ids of pull, push and their responses. Then the schema **digest**: describe precisely how DSE computes
the schema version UUID that it puts in gossip `SCHEMA` (which tables are read, which rows/columns are
excluded, the hash algorithm, how the UUID is built) so we can compute the same value on CC5.

### Q03.13 — Gossip messages
`GossipDigestSyn` (cluster id, partitioner, digests — say what the "cluster id" value is: the cluster
name from yaml or something else), `GossipDigestAck`, `GossipDigestAck2`, `EndpointState` (heartbeat
generation/version, application state map: how ordinals and `VersionedValue` are encoded, whether
values are strings only), `Echo` request/response, `GossipShutdown` payload and verb ids.

### Q03.14 — Repair messages
All repair message types and their layouts at `OSS_3014` if they can be sent to an OSS peer at all;
otherwise state that DSE refuses and how (see also Q07).

### Q03.15 — Everything else
Any remaining verb sendable to an OSS peer not covered above (e.g. `PING`, `INTERNAL_RESPONSE`, tracing,
operations like `SCHEMA_CHECK`, `SNAPSHOT`, `NODESYNC` group, `AUTH` group, `BACKUP` group): layout or
`NOT MAPPABLE`.

### Q03.16 — Type serialization helpers
Confirm the encoding used for: `InetAddress` (length byte + bytes, no port), `UUID`, `ByteBuffer`
with vint length, `TableId` (UUID), `DecoratedKey`/partition key, `Clustering`, `DeletionTime`
(`markedForDeleteAt` long + `localDeletionTime` int; is the int signed?), TTL/expiry limits
(does DSE reject year-2106 expirations?), `CQL types`/`AbstractType` string names in schema rows
(e.g. how DSE names frozen UDTs, vectors, DSE custom types like `DateRangeType`, `PointType`,
`LineStringType`, `PolygonType`).
