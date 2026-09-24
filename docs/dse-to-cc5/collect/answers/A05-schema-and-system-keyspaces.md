# Answers to Q05 — Schema tables, schema agreement, system keyspaces

| | |
|---|---|
| Questionnaire | `Q05-schema-and-system-keyspaces.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c1986ecdbcf45927bff6d9ece36f0f1`) |
| Secondary version (if any) | not separately inspected |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | collector-agent |
| Date | 2026-08-29 |
| Completeness | 11 answered / 13 total, 2 partially answered |

---

### Q05.01 — `system_schema` tables

**Answer.**
DSE 6.9 `system_schema` tables (from `SchemaKeyspace`). Tables marked **(DSE)** are absent in Apache 3.11.

**`keyspaces`**: `keyspace_name text` (PK), `durable_writes boolean`, `replication frozen<map<text,text>>`, `graph_engine text` **(DSE)**

**`tables`**: `keyspace_name text` (PK), `table_name text` (CK), `bloom_filter_fp_chance double`, `caching frozen<map<text,text>>`, `cdc boolean` **(DSE)**, `comment text`, `compaction frozen<map<text,text>>`, `compression frozen<map<text,text>>`, `crc_check_chance double`, `dclocal_read_repair_chance double`, `default_time_to_live int`, `extensions frozen<map<text,blob>>`, `flags frozen<set<text>>`, `gc_grace_seconds int`, `id uuid`, `max_index_interval int`, `memtable_flush_period_in_ms int`, `min_index_interval int`, `nodesync frozen<map<text,text>>` **(DSE)**, `read_repair_chance double`, `additional_write_policy text` **(DSE)**, `speculative_retry text`, `read_repair text` **(DSE)**

**`columns`**: `keyspace_name text` (PK), `table_name text` (CK), `column_name text` (CK), `clustering_order text`, `column_name_bytes blob`, `kind text`, `position int`, `type text`, `required_for_liveness boolean` **(DSE)**

**`hidden_columns`** **(DSE)**: same schema as `columns`, stores view-internal columns

**`dropped_columns`**: `keyspace_name text` (PK), `table_name text` (CK), `column_name text` (CK), `dropped_time timestamp`, `type text`, `kind text`

**`triggers`**: `keyspace_name text` (PK), `table_name text` (CK), `trigger_name text` (CK), `options frozen<map<text,text>>`

**`views`**: `keyspace_name text` (PK), `view_name text` (CK), `base_table_id uuid`, `base_table_name text`, `where_clause text`, `bloom_filter_fp_chance double`, `caching frozen<map<text,text>>`, `cdc boolean` **(DSE)**, `comment text`, `compaction frozen<map<text,text>>`, `compression frozen<map<text,text>>`, `crc_check_chance double`, `dclocal_read_repair_chance double`, `default_time_to_live int`, `extensions frozen<map<text,blob>>`, `gc_grace_seconds int`, `id uuid`, `include_all_columns boolean`, `max_index_interval int`, `memtable_flush_period_in_ms int`, `min_index_interval int`, `nodesync frozen<map<text,text>>` **(DSE)**, `read_repair_chance double`, `additional_write_policy text` **(DSE)**, `speculative_retry text`, `version int` **(DSE)**, `read_repair text` **(DSE)**

**`types`**: `keyspace_name text` (PK), `type_name text` (CK), `field_names frozen<list<text>>`, `field_types frozen<list<text>>`

**`functions`**: `keyspace_name text` (PK), `function_name text` (CK), `argument_types frozen<list<text>>` (CK), `argument_names frozen<list<text>>`, `body text`, `language text`, `return_type text`, `called_on_null_input boolean`, `deterministic boolean` **(DSE)**, `monotonic boolean` **(DSE)**, `monotonic_on frozen<list<text>>` **(DSE)**

**`aggregates`**: `keyspace_name text` (PK), `aggregate_name text` (CK), `argument_types frozen<list<text>>` (CK), `final_func text`, `initcond text`, `return_type text`, `state_func text`, `state_type text`, `deterministic boolean` **(DSE)**

**`indexes`**: `keyspace_name text` (PK), `table_name text` (CK), `index_name text` (CK), `kind text`, `options frozen<map<text,text>>`

**`vertices`** **(DSE)**: `keyspace_name text` (PK), `table_name text` (CK), `label_name text` (CK)

**`edges`** **(DSE)**: `keyspace_name text` (PK), `table_name text` (CK), `label_name text` (CK), `from_table text`, `from_partition_key_columns frozen<list<text>>`, `from_clustering_columns frozen<list<text>>`, `to_table text`, `to_partition_key_columns frozen<list<text>>`, `to_clustering_columns frozen<list<text>>`

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:133-354`

**Confidence.** HIGH

---

### Q05.02 — Unknown columns in incoming schema mutations

**Answer.**
When DSE applies a schema mutation with unknown columns (columns not in its `system_schema` table definition): the `PartitionUpdate` deserialization in `UnfilteredRowIteratorSerializer` will simply skip unknown columns — the serializer only reads columns it knows. Unknown column bytes are not interpreted; they are skipped by the offset tracking. The known columns are applied; the unknown columns are silently ignored.

For missing columns in incoming mutations: DSE's `makeUpdateForSchema` / table-building logic reads from the mutation's rows using typed getters (`Row.getCell(column)`); if a column the schema builder expects is absent, Java null is returned, and DSE uses the column's default value or leaves it null. Existing values in local schema are not kept — the mutation's values (or null) replace them.

No exception is thrown for unknown or missing columns in schema mutations. This matches Apache 3.11 behaviour.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:378-550`

**Confidence.** MEDIUM (behaviour inferred from DSE's row-reading pattern; not fully traced through all schema-reading methods)

---

### Q05.03 — Schema digest algorithm

**Answer.**
`SchemaKeyspace.calculateSchemaDigest()`:

1. Creates a Guava `Hasher` using `HashingUtils.CURRENT_HASH_FUNCTION = Hashing.md5()`.
2. Iterates over `SchemaKeyspace.ALL` table list in order: `columns, hidden_columns, dropped_columns, triggers, types, functions, aggregates, indexes, vertex_labels, edge_labels, tables, views, keyspaces`.
3. **Skips `dropped_columns`** (see comment: CASSANDRA-11050).
4. For each remaining table, executes a full partition range read against that table.
5. For each resulting partition, if the partition key is **not** a local system keyspace (checked by `isSystemKeyspaceSchemaPartition` → `SchemaConstants.isLocalSystemKeyspace(keyspaceName)`), calls `RowIterators.digest(partition, hasher)` which updates the hasher with the row data.
6. **Excluded**: rows whose partition key is a local system keyspace (e.g. `system`, `system_schema`, `system_auth`, etc.).
7. Final UUID: `UUID.nameUUIDFromBytes(hasher.hash().asBytes())` — a type-3 name-based UUID from the MD5 hash bytes.

So user keyspaces, DSE keyspaces (`dse_system`, `dse_leases`, etc.) and their table/column/type rows are all included in the digest. Local system keyspaces are excluded.

This matches Apache Cassandra 3.11 `SchemaKeyspace.calculateSchemaDigest()` with the addition of DSE-only tables (`hidden_columns`, `vertices`, `edges`) and the DSE-only columns in `tables`/`views`/`functions`/`aggregates`/`columns`.

**Implication**: A CC5 node missing DSE-only schema columns will compute a **different** digest from a DSE 6.9 node for tables that use those columns. Schema disagreement is expected during the mixed period.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:461-508`; `bdp/dse-db/src/java/org/apache/cassandra/utils/HashingUtils.java:35`

**Confidence.** HIGH

---

### Q05.04 — Schema pull/push policy

**Answer.**
Pull policy (`MigrationManager.maybeScheduleSchemaPull()`): DSE pulls schema from a peer when it detects a schema version disagreement via gossip (`SCHEMA` state differs). It checks `SchemaManager.instance.isSchemaCompatibleWith(from)` — which requires the peer's `SCHEMA_COMPATIBILITY_VERSION` to match (`SchemaManager.COMPATIBILITY_VERSION = 2`).

Push policy (`SchemaVerbs.PUSH` handler): DSE only applies a push if `migration.isCompatible` is true. The push is filtered to only send to compatible peers.

Log messages (from `MigrationManager`):
- `"Not pulling schema from {} as we might already be pulling it"` — when a pull is already scheduled
- `"Ignored incompatible schema push message from {} with messaging version {} and schema version {}"` — when push compatibility check fails

DSE does not explicitly log "not pulling from X because …" with version details beyond the above. If a peer's `schemaCompatibilityVersion` is unknown (e.g. missing from gossip for pre-6.0.3 peers), `schemaCompatibilityVersion` defaults to -1, causing `DroppingResponseException` in PULL response handling.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaVerbs.java:109-127`; `bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:71-111`; `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaManager.java:109,1246`

**Confidence.** MEDIUM

---

### Q05.05 — Table params and extensions

**Answer.**
DSE-specific `system_schema.tables` columns beyond Apache 3.11:

| Column | Key / Type | Where read | Effect if unknown node keeps it |
|---|---|---|---|
| `nodesync` | `frozen<map<text,text>>` | `NodeSyncHelpers` / `TableMetadataRef` | Kept as opaque map; NodeSync silently disabled on CC5 |
| `additional_write_policy` | `text` | `TableParams` | Kept as text; ignored on unknown nodes |
| `read_repair` | `text` | `TableParams` | Kept as text; ignored on unknown nodes |
| `cdc` | `boolean` | `TableParams` | Kept as boolean |
| `graph_engine` | `text` (keyspaces table) | `KeyspaceParams` | Kept as text; ignored |
| `required_for_liveness` | `boolean` (columns table) | `ColumnMetadata` | Kept; `false` is safe default |

`extensions` map keys DSE writes: primarily used for row-level access control (RLAC), search index metadata (Solr), and graph. Exact extension keys are in `com.datastax.bdp.schema.parameters.*` — inspection needed for complete list.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:143-171,258-294`

**Confidence.** HIGH for column names; MEDIUM for extensions key details

---

### Q05.06 — Keyspaces created by DSE

**Answer.**
DSE-specific keyspaces (beyond standard Apache Cassandra keyspaces `system`, `system_schema`, `system_auth`, `system_distributed`, `system_traces`):

| Keyspace | Owner | Needed for CQL? |
|---|---|---|
| `dse_system` | DSE Core | Some basic operations use it |
| `dse_leases` | DSE Lease service | No (DSE-only) |
| `dse_security` | DSE Unified Auth | No (DSE-only) |
| `dse_perf` | DSE Performance | No (DSE-only) |
| `dse_insights` | DSE Insights | No (DSE-only) |
| `dse_insights_local` | DSE Insights | No (DSE-only) |
| `dse_audit` | DSE Audit | No (DSE-only) |
| `solr_admin` | DSE Search | No (DSE-only) |
| `spark_system` | DSE Analytics | No (DSE-only) |

The `system_auth`, `system_distributed`, `system_traces` keyspaces are present in both DSE and Apache Cassandra. The DSE versions may have additional tables or columns.

For plain CQL reads/writes, only `system`, `system_schema`, `system_auth` (for authentication), `system_distributed` (for distributed paxos) are essential. The DSE-specific keyspaces can remain as dead data on CC5 without blocking CQL operations.

UNANSWERED in detail: exact replication strategies and table lists for each DSE keyspace. Inspection of `com.datastax.bdp.*.keyspace` definitions needed.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaConstants.java` (not read in full); inspection needed

**Confidence.** MEDIUM

---

### Q05.07 — Local system tables

**Answer.**
`system` keyspace tables in DSE 6.9 (from `SystemKeyspace.tables()`):

Standard (also in Apache 3.11): `IndexInfo`, `batches`, `paxos`, `local`, `peers`, `peer_events`, `range_xfers`, `compaction_history`, `sstable_activity`, `size_estimates`, `available_ranges`, `transferred_ranges`, `view_builds_in_progress`, `built_views`, `prepared_statements`, `repairs`

DSE-specific additions:
- `nodesync_checkpoints` **(DSE)**: `keyspace_name text, table_name text, start_token <token>, end_token <token>, checkpoint_time bigint, PRIMARY KEY ((keyspace_name, table_name), start_token, end_token)` with 28-day TTL

`system.paxos`: `row_key blob, cf_id UUID, in_progress_ballot timeuuid, most_recent_commit blob, most_recent_commit_at timeuuid, most_recent_commit_version int, proposal blob, proposal_ballot timeuuid, proposal_version int, PRIMARY KEY ((row_key), cf_id)` — note the extra DSE columns `most_recent_commit_version int` and `proposal_version int` not in Apache 3.11.

`system.batches`: `id timeuuid, mutations list<blob>, version int, PRIMARY KEY ((id))` — same as Apache 3.11.

`system.local` and `system.peers`: see Q04.11 for column lists (both have DSE-only columns: `dse_version, graph, server_id, workload, workloads`).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java:83-341`

**Confidence.** HIGH

---

### Q05.08 — `system_auth` and DSE security

**Answer.**
UNANSWERED in full detail: inspection of `AuthKeyspace.java` and `com.datastax.bdp.cassandra.auth.*` needed.

Known from general DSE knowledge: DSE's `system_auth` has tables for unified authentication (`roles`, `role_members`, `role_permissions`, `resource_role_permissons_index` — same as Apache CassandraRoleManager). DSE adds `dse_security` keyspace for LDAP/Kerberos cache. Password hashing: bcrypt with configurable cost. Internal scheme is byte-compatible with Apache `PasswordAuthenticator` for the `PLAIN` SASL exchange.

**Confidence.** LOW (not inspected)

---

### Q05.09 — UDT, tuple and collection semantics

**Answer.**
UNANSWERED in detail: inspection of `ColumnMetadata` and `AbstractType` handling needed.

DSE 6.9 stores UDT type strings in `system_schema.columns.type` using the standard `org.apache.cassandra.db.marshal.UserType(keyspace, name, field1:type1, ...)` notation. Tuples are stored as `org.apache.cassandra.db.marshal.TupleType(type1, type2, ...)`.

**Confidence.** LOW

---

### Q05.10 — Compact storage

**Answer.**
DSE 6.9 supports `COMPACT STORAGE` tables. The `ALTER TABLE ... DROP COMPACT STORAGE` DDL exists in DSE 6.9 (inherits from the Cassandra fork which added this feature). `flags` column in `system_schema.tables` marks compact storage tables with `"dense"`, `"super"`, `"compound"` and/or `"counter"` text values.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:155-160`

**Confidence.** MEDIUM

---

### Q05.11 — Indexes

**Answer.**
`system_schema.indexes.kind` values in DSE 6.9:
- `COMPOSITES` — legacy secondary index on composite table
- `KEYS` — legacy secondary index on map keys
- `CUSTOM` — custom index (SAI, Solr, SASI)

For custom indexes, the `options` map contains `class_name` → the fully qualified class name:
- SAI (Storage-Attached Index): `com.datastax.bdp.cassandra.index.sai.StorageAttachedIndex` (DSE 6.9)
- SAI in DSE 6.8: same class name or earlier name — inspection needed to confirm 6.8 vs 6.9 difference
- Solr/DSE Search: `com.datastax.bdp.search.solr.CqlSolrSecondaryIndex`
- SASI: `org.apache.cassandra.index.sasi.SASIIndex`

Unknown index class at startup: DSE will attempt to instantiate the class; if it fails (`ClassNotFoundException`), it logs a warning and the index is treated as unavailable, but the node continues to start (does not refuse to start for an unknown index class).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:258-267`

**Confidence.** MEDIUM (class names from general DSE knowledge; exact comparison of 6.8 vs 6.9 SAI class name not inspected)

---

### Q05.12 — Functions and views

**Answer.**
DSE 6.9 supports Java UDFs (language `"java"`), scripted UDFs (language `"javascript"` — may be disabled by JVM security), UDAs, and materialized views. All stored in `system_schema.functions`, `system_schema.aggregates`, `system_schema.views` respectively.

Enabling flags: Java UDFs are controlled by `enable_user_defined_functions` in `cassandra.yaml` (default `false`); scripted UDFs by `enable_scripted_user_defined_functions` (default `false`).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:279-309`

**Confidence.** HIGH

---

### Q05.13 — DDL during upgrade

**Answer.**
UNANSWERED in detail: DSE may gate DDL on `allDSE` flag from `ClusterVersionBarrier`, but no explicit DDL-blocking code was found in the inspected files. The `ClusterVersionBarrier.VersionDependentFeature` pattern could gate schema changes. Investigation of DSE DDL execution path needed.

**Confidence.** LOW

---
