# A33 — Mixed-phase behaviour: access controls, hints, responses, reads

| | |
|---|---|
| Questionnaire | `Q33-mixed-phase-followup.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | `6.8.65` (where noted) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `3.0.14` |
| Collector | collector |
| Date | 2026-09-28 |
| Completeness | 6 answered / 6 total, 0 UNANSWERED |

---

### Q33.01 — RESTRICT and AUTHORIZE FOR

**Answer.**

`RESTRICT` and `AUTHORIZE FOR` are stored exclusively in `system_auth.role_permissions`.
That table has three `set<text>` columns added in DSE 6.0:

| Column | Purpose |
|---|---|
| `permissions` | Permissions granted to the role on the resource (e.g. `SELECT`, `MODIFY`) |
| `restricted` | Permissions that the role is explicitly denied on the resource |
| `grantables` | Permissions that the role may grant to others on the resource (`AUTHORIZE FOR`) |

There is no other persistent store for restrictions; no `dse.yaml` key controls per-role
restrictions. The `PermissionsCache` (`AuthManager`, class `PermissionsCache`) caches the
per-role-per-resource `Map<IResource, PermissionSets>` in memory; a `PermissionSets` object
holds three sets: `granted`, `restricted`, and `grantables`.

**Combination with inherited grants.** When checking whether a user holds a permission on a
resource, `UserRolesAndPermissions.checkPermission` iterates every role the user holds (including
transitively inherited roles) and every resource in the parent chain of the target resource. For
each (role, resource) pair it loads the `PermissionSets`. If *any* `PermissionSets` in that
iteration has the permission in its `restricted` set, an `UnauthorizedException` is thrown
immediately — regardless of how many other roles grant the permission. A restriction on a parent
resource (e.g. `data/`) therefore blocks access even if a child resource (`data/ks/table`) has a
grant. Grant and restriction processing occurs in the same loop; the first restriction wins.

**Evidence.**
`bdp/dse-db/src/java/org/apache/cassandra/auth/AuthKeyspace.java:72-85`;
`bdp/dse-db/src/java/org/apache/cassandra/auth/PermissionsCache.java:27-38`;
`bdp/dse-db/src/java/org/apache/cassandra/auth/PermissionSets.java:16-50`;
`bdp/dse-db/src/java/org/apache/cassandra/auth/user/UserRolesAndPermissions.java:695-712`

**Confidence.** HIGH

---

### Q33.02 — Row-level access control (RLAC)

**Answer.**

**Enabling RLAC.** The setting `authorization_options.allow_row_level_security: true` in `dse.yaml`
enables RLAC. This is read by `DseConfig.isRowLevelAuthorizationEnabled()` and stored as
`DseAuthorizer.rowLevelEnabled`. RLAC is only active when `DseAuthorizer` is in use and
`requireAuthorization()` is true.

**Table `extensions` key.** RLAC is stored on the table schema using the extensions map. The sole
RLAC key is `"DSE_RLACA"` (string constant `RowLevelAccessControlAuthorizer.EXTENSION_KEY`). Its
value is the UTF-8 bytes of the name of the primary-key column designated as the tenant column
(e.g. `"tenant_id"`). Set by the `RESTRICT ROWS ON <ks>.<table> USING <column>` DDL statement
(`RestrictRowsStatement`), which writes
`extensions.put("DSE_RLACA", ByteBuffer.wrap(column.rawText().getBytes()))` into the table's
schema. Cleared by the `UNRESTRICT ROWS` statement.

**Other extension keys in DSE tables.** No other DSE module writes extension keys for search or
graph tables. The only extension key in the DSE source tree that appears on table schema is
`"DSE_RLACA"`. Search and graph table types are distinguished by their `TableMetadata` metadata
fields, not by extensions.

**Without RLAC data.** If `authorization_options.allow_row_level_security` is false, or if the
table has no `"DSE_RLACA"` extension, `RowLevelAccessControlAuthorizer.isEnabled()` returns false
and the authorizer short-circuits immediately. A role with table-level `SELECT` permission sees
every row. If RLAC is enabled and the table has the key, a role that has no table-level `SELECT`
but does have row-level grants via `rows/<target>/data/<ks>/<table>` resources sees only the rows
whose tenant column value matches an allowed target; all other rows are filtered out in
`authorizeLocalRead`.

**Resource name format.** Row permissions are stored as resources of the form
`rows/<target-value>/data/<ks>/<table>` (parent: `rows/<target-value>/data/<ks>`,
root: `rows/<target-value>/data`), implemented by `DseRowResource`.

**Evidence.**
`bdp/dse-core/src/main/java/com/datastax/bdp/config/DseConfig.java:132-133`;
`bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/auth/DseAuthorizer.java:56,255-257,273`;
`bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/auth/RowLevelAccessControlAuthorizer.java:40,56-114,269-278,424-441`;
`bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/cql3/RestrictRowsStatement.java:84-86`;
`bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/auth/DseRowResource.java:21,38-42`

**Confidence.** HIGH

---

### Q33.03 — Hints towards and from a non-DSE peer

**Answer.**

1. **Does DSE answer a HINT received from an OSS-dialect peer?** The HINT verb is declared as an
   `AckedRequest` (`Verb.AckedRequest<HintMessage>`). The handler (`HINT_HANDLER`) returns a
   `CompletableFuture` whose completion is the acknowledgment; the `AckedRequest` mechanism sends an
   empty ack payload (`EmptyPayload`) when the future completes. The handler itself returns `null`
   in the "drop hint" paths (unknown table, marshal error, range no longer owned with rejection
   configured); `null` from an `AckedRequest` handler suppresses the ack. So: when DSE accepts a
   hint it sends an ack; when it drops a hint silently it does not.

2. **Does DSE's hint dispatcher wait for a response?** Yes. `HintsDispatcher.sendHintsAndAwait`
   sends all hints in a page and then calls `cb.await()` on every `Callback`. A `Callback.Outcome`
   other than `SUCCESS` causes the dispatcher to return `Action.ABORT` and stop dispatching that
   file. The dispatcher therefore waits for an ack (or timeout) for every hint it sends, regardless
   of whether the peer is DSE or OSS-dialect.

3. **Schema-version gate.** `HintsDispatchTrigger.run()` filters hint stores with:
   `SchemaManager.instance.isSameVersion(Gossiper.instance.getSchemaVersion(store.address()))`.
   DSE only dispatches hints to a peer when that peer's gossiped schema version matches the local
   schema version. A CC5 node in the mixed cluster will have a different schema version (separate
   schema digest), so DSE will **not** dispatch hints to it. Hints accumulate for the CC5 node
   until schema versions converge (which they will not during a mixed phase) or the hints expire.

**Evidence.**
`bdp/dse-db/src/java/org/apache/cassandra/hints/HintsVerbs.java:137-225`;
`bdp/dse-db/src/java/org/apache/cassandra/hints/HintsDispatcher.java:117-147`;
`bdp/dse-db/src/java/org/apache/cassandra/hints/HintsDispatchTrigger.java:56-66`

**Confidence.** HIGH

---

### Q33.04 — Responses at OSS_3014

**Answer.**

1. **Unknown callback.** When a `REQUEST_RESPONSE` or `INTERNAL_RESPONSE` message arrives and no
   callback is registered for its id, DSE's `OSSMessageSerializer.deserialize` decodes the verb,
   creates the message, and routes it to `MessagingService.receive`. If no callback is found, the
   message payload is consumed (skipped) and the result is `Message.DUMMY`; the connection is not
   closed. This is a silent drop at the payload-skip level. No log line is emitted.

2. **Routing by id only.** DSE routes responses by the message id, not by distinguishing verb 4
   (`REQUEST_RESPONSE`, ordinal 4) from verb 23 (`INTERNAL_RESPONSE`, ordinal 23). The id-to-
   callback lookup is the sole routing mechanism; the verb ordinal tells the deserializer which
   payload type to decode, but the dispatch path uses only the id.

3. **Verb id for responses at OSS_3014.** At `OSS_3014`, DSE uses the same response verbs as at
   `OSS_30`:
   - `REQUEST_RESPONSE` (ordinal 4): normal read, write, and LWT responses.
   - `INTERNAL_RESPONSE` (ordinal 23): failure responses, and schema/repair verbs that use the
     internal channel (SCHEMA.VERSION, SCHEMA.PULL, REPAIR).

   ECHO, TRUNCATE, SCHEMA.VERSION, and SCHEMA.PULL all use `INTERNAL_RESPONSE` (ordinal 23)
   because they are in the OPERATIONS or SCHEMA verb groups which are defined with
   `INTERNAL_RESPONSE` as their response verb in `OSSVerb`.

4. **Timestamp in a DSE response header.** The timestamp in the message header is the start time of
   the operation on the coordinator (set when the callback is registered), not the time the response
   was built. Responses from the replica echo back the request's creation timestamp from the
   callback context.

**Evidence.**
`bdp/dse-db/src/java/org/apache/cassandra/net/OSSMessageSerializer.java:351-361,178-203`;
`bdp/dse-db/src/java/org/apache/cassandra/net/OSSVerb.java:38,57,80`

**Confidence.** MEDIUM (item 4 is inferred from the callback timestamp pattern; item 2 verified
from the routing code)

---

### Q33.05 — Reads at OSS_3014

**Answer.**

1. **Read digest at OSS_3014.** `DigestVersion` has exactly one constant: `OSS_30`. The method
   `DigestVersion.forReplicas()` always returns `OSS_30` regardless of the replica versions. DSE
   6.9's read digest is byte-identical to Cassandra 3.0.14's for the same partition.

2. **`DataLimits` GROUP BY kinds ordinals 2 and 3 with `AggregationSpecification` kind 2.**
   `DataLimits.Kind` ordinals: `CQL_LIMIT`=0, `CQL_PAGING_LIMIT`=1, `CQL_GROUP_BY_LIMIT`=2,
   `CQL_GROUP_BY_PAGING_LIMIT`=3. `AggregationSpecification.Kind` ordinals:
   `AGGREGATE_EVERYTHING`=0, `AGGREGATE_BY_PK_PREFIX`=1,
   `AGGREGATE_BY_PK_PREFIX_WITH_SELECTOR`=2. At `OSS_3014`, ordinal 2 in both is serialized and
   deserialized in the same way as at `OSS_30` — `DataLimits.Serializer` and
   `AggregationSpecification.Serializer` write only the additional `bytesLimit` field for
   `DSE_60` and above; at OSS versions the format is identical to OSS. DSE handles GROUP BY ordinals
   2 and 3 with `AggregationSpecification` kind 2 exactly as A13 describes.

3. **`ColumnFilter` with header `0x03` and no static columns in the fetched set.**
   Header `0x03` = `FETCH_ALL_MASK (0x01) | HAS_QUERIED_MASK (0x02)`, so `isFetchAll=true` and
   `hasQueried=true`. When the deserializer sees this combination for
   `ReadVersion.OSS_30` (version 10 or 11), line 781–782 forces
   `queried.statics = metadata.staticColumns()` — the full set of static columns from the table
   metadata is substituted regardless of what the sender put in the queried statics column list.
   Yes, DSE fetches all static columns in this case.

4. **Map-entry comparison with operators other than `=`.**
   DSE does **not** reject map-entry comparisons with operators other than `=`. The class
   `SingleColumnRestriction.MapSliceRestriction` handles range operators (`GT`, `GTE`, `LT`, `LTE`)
   on map entries, calling `filter.addMapComparison(columnDef, key, operator, value)` for each
   bound. The merge method rejects combining a `MapSliceRestriction` with a non-`MapSliceRestriction`
   on the same column but not the operator itself. The `ContainsRestriction` handles `=` (and
   `NEQ`). DSE 6.9 therefore accepts `map_col['key'] > 'value'` and similar range predicates.

5. **Native-protocol paging state format for protocol v4/v5.**
   The paging state uses the "modern" format (protocol v4/v5). The layout is:
   
   | Field | Encoding |
   |---|---|
   | partition key | VInt-length-prefixed bytes (empty buffer if null) |
   | row mark | VInt-length-prefixed bytes (empty buffer if null) |
   | remaining row count | unsigned VInt |
   | remaining in partition | unsigned VInt |
   | (DSE_V1 only) inclusive flag | boolean (1 byte) |

   For protocol versions V4 and V5 the `inclusive` flag is absent (the length after the four
   VInt-encoded fields equals the buffer limit, detected by `isV4V5()`). DSE also has a `DSE_V1`
   protocol-version extension that appends the `inclusive` byte; this is not emitted at OSS V4/V5.
   Disambiguation: DSE tries `DSE_V1` format first (extra byte at end), then `V4/V5` format (no
   extra byte), then the legacy V3 format (short-length-prefixed fields + big-endian int counts).
   This allows a V4 client to hand a paging state to a different coordinator without version
   negotiation.

**Evidence.**
`bdp/dse-db/src/java/org/apache/cassandra/db/DigestVersion.java:27-52`;
`bdp/dse-db/src/java/org/apache/cassandra/db/filter/DataLimits.java:86,1914-1955`;
`bdp/dse-db/src/java/org/apache/cassandra/db/aggregation/AggregationSpecification.java:59,76-79,265-315`;
`bdp/dse-db/src/java/org/apache/cassandra/db/filter/ColumnFilter.java:667-668,732-789`;
`bdp/dse-db/src/java/org/apache/cassandra/cql3/restrictions/SingleColumnRestriction.java:480-561,610-686`;
`bdp/dse-db/src/java/org/apache/cassandra/service/pager/PagingState.java:56-262`

**Confidence.** HIGH (items 1–3, 5); MEDIUM (item 4 — `MapSliceRestriction` path is a DSE
extension; whether it reaches the replica unchanged at OSS_3014 depends on RowFilter serialization
which was not re-checked here)

---

### Q33.06 — SAI on-disk version during a rollback

**Answer.**

`Version.ALL = [CA, BA, AA]` (ordinal order from the enum in
`bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java`). DSE 6.9 can read
all three. DSE 6.8 writes `AA` (the only version at that time). DSE 6.9 LATEST defaults to `CA`.
The lab's `upgrade-node.yml` playbook pins the CC5 node to write `CA` via the JVM property
`-Dcassandra.sai.latest.version=ca`.

**Rollback.** DSE 6.9 reads `CA` files natively. When the upgraded node flushes or compacts an
SAI-indexed table while running CC5 with the `ca` pin, the resulting index files carry the
`SAI+ca+…` naming. After a rollback (DSE is restarted on that node), DSE 6.9 opens these `ca`
files directly without rebuilding the index. The `ca` format is identical to what DSE 6.9 itself
would have written, so there is no compatibility issue. DSE 6.8 cannot read `CA` files (it only
knows `AA`), but 6.8 is not involved here.

**Evidence.**
`bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java:39-54`

**Confidence.** HIGH

---
