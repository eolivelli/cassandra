# Answers to Q15 — Schema agreement, schema exchange, DDL

| | |
|---|---|
| Questionnaire | `Q15-schema-agreement.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Secondary version (if any) | `6.8.1` |
| Comparison baseline | Apache Cassandra `cassandra-3.11` at `cassandra-3.11` |
| Collector | bob |
| Date | 2026-09-24 |
| Completeness | 8 answered / 8 total, 0 UNANSWERED |

---

### Q15.01 — Digest byte feed for schema digest

**Answer.**

Schema digest is computed by `SchemaKeyspace.calculateSchemaDigest()` (`bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:461-491`). It iterates `ALL` tables in order (`COLUMNS`, `HIDDEN_COLUMNS`, `DROPPED_COLUMNS`, `TRIGGERS`, `TYPES`, `FUNCTIONS`, `AGGREGATES`, `INDEXES`, `VERTEX_LABELS`, `EDGE_LABELS`, `TABLES`, `VIEWS`, `KEYSPACES`), skipping `DROPPED_COLUMNS` (CASSANDRA-11050). For each table, it reads all partitions via `PartitionRangeReadCommand.allDataRead` and feeds each partition to `RowIterators.digest()` (`bdp/dse-db/src/java/org/apache/cassandra/db/rows/RowIterators.java:39-53`).

**Exact byte sequence per partition (from `RowIterators.digest`):**

1. **Partition key** — raw bytes (`HashingUtils.updateBytes`)
2. **Regular columns** — column names via `Columns.digest` (column metadata names)
3. **Static columns** — column names via `Columns.digest`
4. **Reverse order flag** — boolean (`HashingUtils.updateWithBoolean`)
5. **Static row** (if non-empty): kind, clustering (empty), deletion (`markedForDeleteAt`), livenessInfo (timestamp), each cell (value, timestamp, ttl, localDeletionTime if hidden, isCounter, cellPath)
6. **Each regular row** (in clustering order): same as static row but with actual clustering

**Hash algorithm:** MD5 via `HashingUtils.CURRENT_HASH_FUNCTION = Hashing.md5()` (`bdp/dse-db/src/java/org/apache/cassandra/utils/HashingUtils.java:35`). Final UUID: `UUID.nameUUIDFromBytes(hasher.hash().asBytes())` (RFC 4122 name-based UUID from MD5 bytes).

**Differences from Apache 3.11 `SchemaKeyspace.calculateSchemaDigest`:**
- Apache 3.11 iterates `SchemaConstants.ALL_CF_NAMES` order (slightly different)
- Apache 3.11 uses `UnfilteredRowIterators.digest` with `DigestVersion.OSS_30` which includes partition deletion `markedForDeleteAt` only
- DSE adds `DROPPED_COLUMNS` skip (same as 3.11 post-CASSANDRA-11050)
- DSE includes `VERTEX_LABELS` and `EDGE_LABELS` (graph tables) which Apache lacks
- DSE `Tables` and `Views` tables have extra columns (`nodesync`, `additional_write_policy`, `read_repair`, `version`) that feed into digest

**Evidence.** `SchemaKeyspace.java:461-491, 121-123`, `RowIterators.java:39-53`, `HashingUtils.java:35`.

**Confidence.** HIGH

---

### Q15.02 — DSE-only cells always present for plain CQL tables

**Answer.**

For a keyspace and table created by plain CQL on a fresh DSE 6.9 node with defaults (no NodeSync, no graph, no advanced options), the following DSE-only columns in `system_schema` hold non-null values:

**`system_schema.keyspaces`:**
| Column | Value |
|---|---|
| `graph_engine` | `null` (only set if graph enabled) |

**`system_schema.tables`:**
| Column | Value |
|---|---|
| `nodesync` | `'{"enabled": "false"}'` (map with enabled=false) |
| `additional_write_policy` | `'99p'` (default per `TableParams.DEFAULT_ADDITIONAL_WRITE_POLICY`) |
| `read_repair` | `'NONE'` (default per `TableParams.DEFAULT_READ_REPAIR`) |
| `cdc` | `false` (default) |

**`system_schema.views`:**
| Column | Value |
|---|---|
| `nodesync` | `'{"enabled": "false"}'` |
| `additional_write_policy` | `'99p'` |
| `read_repair` | `'NONE'` |
| `version` | `1` (initial view version) |

**`system_schema.columns` / `view_columns`:** No DSE-only columns (same as Apache).

**Implication for digest equality:** Since `nodesync`, `additional_write_policy`, `read_repair`, and `version` are always written with deterministic defaults, digest equality is achievable from the CC5 side **if and only if** CC5 writes identical values for these columns. Any difference in default values or serialization (e.g., map encoding of `nodesync`) will cause digest mismatch.

**Evidence.** `SchemaKeyspace.java:143-171, 225-256`, `TableParams.java` (defaults for `additional_write_policy`, `read_repair`), `SchemaKeyspace.saveSystemKeyspacesSchema()`.

**Confidence.** HIGH

---

### Q15.03 — Pull/Push payloads at OSS versions

**Answer.**

#### `SCHEMA.PULL` request (`PullRequest`, `bdp/dse-db/src/java/org/apache/cassandra/schema/PullRequest.java:22-80`):

| Version | Payload |
|---|---|
| `OSS_30` / `OSS_3014` / `OSS_40` | **Empty** (0 bytes) — `PullRequestSerializer` writes nothing for `v < DSE_603` |
| `DSE_603+` | `int` — `schemaCompatibilityVersion` (value `2` = `SchemaManager.COMPATIBILITY_VERSION`) |

#### `SCHEMA.PULL` response (`SchemaMigration`, `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaMigration.java:33-121`):

| Version | Payload |
|---|---|
| `OSS_30` / `OSS_3014` / `OSS_40` | `int` count + `count` × `Mutation` (using `PartitionUpdate.SerializationVersion.OSS_30`). **No `isCompatible` flag.** Assertion: `isCompatible` always `true` (pre-6.0.3 nodes never send incompatible). |
| `DSE_603+` | `boolean isCompatible` + if `true`: `int` count + `count` × `Mutation` |

#### `SCHEMA.PUSH` (`SchemaMigration`, one-way, `SchemaVerbs.java:109-127`):

| Version | Payload |
|---|---|
| `OSS_30` / `OSS_3014` / `OSS_40` | `int` count + `count` × `Mutation` (always compatible, no flag) |
| `DSE_603+` | `boolean isCompatible` (always `true` for PUSH) + `int` count + `count` × `Mutation` |

#### Verb IDs:
- `SCHEMA.VERSION` (request/response: `EmptyPayload` → `UUID`)
- `SCHEMA.PULL` (request/response: `PullRequest` → `SchemaMigration`)
- `SCHEMA.PUSH` (one-way: `SchemaMigration`)
- `SCHEMA.CHANGE_FORWARDING` (request/response: `SchemaChangePayload` → `SchemaChangeResult`)

#### Handler behaviour on payload mismatch:
- **Empty where int expected (pre-6.0.3 receiving DSE_603+ PULL):** `PullRequestSerializer.deserialize` reads `int` only if `v >= DSE_603`; for `OSS_30` it returns `-1` (line 68). Handler `getSchemaMigration` throws `DroppingResponseException` if `schemaCompatibilityVersion < 0` (line 142-143).
- **Int where empty expected (DSE_603+ receiving pre-6.0.3 PULL):** Not possible — sender version determines format. Pre-6.0.3 sender uses empty payload; DSE_603+ receiver reads `v >= DSE_603` branch and expects int. Since `v` is the *receiver's* version, a DSE_603+ node receiving from pre-6.0.3 would be at `v >= DSE_603` and try to read an int from empty payload → `EOFException` → deserialization failure → connection close.

**Evidence.** `PullRequest.java:56-70`, `SchemaMigration.java:73-104`, `SchemaVerbs.java:102-127`, `SchemaVerbs.java:66-71`.

**Confidence.** HIGH

---

### Q15.04 — Pull/Push decision rules

**Answer.**

**Push path** (`MigrationManager.announce`, `MigrationManager.java:344-362`):

1. Apply mutation locally (`SchemaManager.mergeAndAnnounceVersion`)
2. For each `endpoint` in `Gossiper.getLiveMembers()`:
   a. If `canPushToEndpoint(endpoint)` → `pushSchemaMutation`
3. `canPushToEndpoint` (`line 339-342`):
   - Not self
   - `SchemaManager.isSchemaCompatibleWith(endpoint)` → `endpointCompatibilityVersions.get(endpoint) == COMPATIBILITY_VERSION (2)`

**Pull path** (`MigrationManager.maybeScheduleSchemaPull`, `MigrationManager.java:80-122`):

1. If local schema version unknown → **skip** (log: "Not pulling schema from {}, because local schema version is not known yet")
2. If versions match (`isSameVersion`) → **skip** (log: "Not pulling schema from {}, because schema versions match ({})")
3. If `!shouldPullSchemaFrom(endpoint)` → **skip** (log: "Not pulling schema from {}, because either the node is dead, it is not a part of the token ring, or DSE version at that node is not compatible")
   - `shouldPullSchemaFrom` (`line 124-134`):
     - `SchemaManager.isSchemaCompatibleWith(endpoint)` (compatibility version == 2)
     - `!Gossiper.isGossipOnlyMember(endpoint)` (not fat client)
4. If schema empty OR uptime < `INITIAL_MIGRATION_DELAY_IN_MS` (default 60s) → **immediate pull** (log: "Immediately submitting migration task for {} due to {}")
5. Else → **schedule after** `MIGRATION_DELAY_IN_MS` (default 60s) (log: "Scheduling schema pull request from {} after cassandra.migration_delay_in_ms={}.")

**Pull request handler** (`SchemaVerbs.PULL`, `SchemaVerbs.java:102-108`):
- Reads `PullRequest.schemaCompatibilityVersion()`
- If `< 0` (pre-6.0.3) → `DroppingResponseException`
- If `!isSchemaCompatibleWith(version)` → returns `SchemaMigration.incompatible()` (empty, `isCompatible=false`)
- Else returns `SchemaKeyspace.convertSchemaToMutations()` (full schema as mutations)

**Evidence.** `MigrationManager.java:80-134, 339-362`, `SchemaVerbs.java:102-108, 135-157`.

**Confidence.** HIGH

---

### Q15.05 — Unknown/missing columns in incoming schema mutation

**Answer.**

**Deserialization path** (`SerializationHeader.deserializeForMessaging`, `SerializationHeader.java:561-581`; `Columns.serializer.deserialize`, `Columns.java`):

1. `Columns.serializer.deserialize` reads column metadata from stream using `ColumnMetadata.serializer`
2. `ColumnMetadata.serializer` reads known fields (name, type, kind, position, clustering_order, required_for_liveness)
3. **Unknown columns in mutation (extra columns DSE doesn't define):**
   - The `Columns` deserializer reads exactly the columns present in the stream.
   - Extra columns in the mutation's partition that are not in the local `TableMetadata` are **ignored** (not deserialized into `ColumnMetadata` objects).
   - No `UnknownColumnException` is thrown during mutation deserialization; the mutation is applied with only known columns.
   - However, if the mutation contains a column that the local schema doesn't have, the column data is skipped during `UnfilteredPartitionSerializer.deserializeToIt` (columns not in `selection` are skipped).

**Missing DSE-only columns in incoming `system_schema.tables` mutation:**
- If a mutation from an OSS peer lacks `nodesync`, `additional_write_policy`, `read_repair`, `cdc`:
  - The `Columns` deserializer will not find these columns in the stream.
  - The resulting `Row` will have `null` for these columns (since they're not in the `RegularAndStaticColumns` of the local table metadata? Actually, the local table metadata **includes** these columns, so the deserializer expects them).
  - **Correction:** At `OSS_3014`, the mutation is serialized with the *sender's* schema. If sender is OSS (no DSE columns), the mutation lacks those columns. DSE's deserializer uses *local* `TableMetadata` which includes DSE columns. When `Columns.serializer.deserializeSubset` is called with a `selection` that only includes columns present in the stream, the missing DSE columns are not deserialized and the resulting `Row` will have `null` for them.
  - `SchemaKeyspace.makeUpdateForSchema` (`SchemaKeyspace.java`) uses the deserialized rows to build `TableMetadata`. If DSE-only columns are `null`, the builder uses defaults (e.g., `TableParams.defaultAdditionalWritePolicy()`, `TableParams.defaultReadRepair()`).

**`SchemaKeyspace` tolerance for nulls:**
- `nodesync`: defaults to `enabled=false` if null
- `additional_write_policy`: defaults to `'99p'`
- `read_repair`: defaults to `'NONE'`
- `cdc`: defaults to `false`

**Evidence.** `SerializationHeader.java:561-581`, `SchemaKeyspace.java` (makeUpdateForSchema), `TableParams.java` (defaults).

**Confidence.** HIGH

---

### Q15.06 — Keyspaces created by DSE 6.9

**Answer.**

| Keyspace | Replication class/options | Tables (PK) | Created | Writer |
|---|---|---|---|---|
| `system` | `LocalStrategy` | built-in | startup | Cassandra core |
| `system_schema` | `LocalStrategy` | `keyspaces`, `tables`, `columns`, `views`, `types`, `functions`, `aggregates`, `indexes`, `triggers`, `dropped_columns`, `vertex_labels`, `edge_labels` | startup | SchemaKeyspace |
| `system_auth` | `NetworkTopologyStrategy` (DC:1) or `SimpleStrategy` (1) | `roles`, `role_members`, `role_permissions`, `resource_role_permissons_index` | startup | AuthKeyspace |
| `system_distributed` | `EverywhereStrategy` (all DCs) | `parent_repair_history`, `repair_history`, `view_build_status`, `leases` | startup | Cassandra core / Repair |
| `system_traces` | `SimpleStrategy` (2) | `sessions`, `events` | startup | Tracing |
| `dse_system` | `LocalStrategy` | `local`, `peers`, `peers_v2`, `encrypted_keys`, `sstable_metadata`, `solr_resources`, `solr_resources_metadata` | startup | DSE nodes |
| `dse_leases` | `LocalStrategy` | `leases` | startup | LeaseManager |
| `dse_security` | `LocalStrategy` | `digest_tokens`, `kerberos_principals`, `ldap_options`, `role_options`, `sasl_options`, `security_keys` | startup | DSE Auth |
| `dse_perf` | `LocalStrategy` | performance tables | first use | DSE Perf |
| `dse_insights` | `LocalStrategy` | insights tables | first use | DSE Insights |
| `dse_insights_local` | `LocalStrategy` | insights local tables | first use | DSE Insights |
| `dse_audit` | `LocalStrategy` | audit tables | first use | DSE Audit |

**Created lazily (first use):** `dse_perf`, `dse_insights`, `dse_insights_local`, `dse_audit`.

**Periodic writers (fail on CC5 coordinators):**
- `dse_leases.leases` → LeaseManager (every few seconds)
- `dse_system.local` / `peers` / `peers_v2` → Gossiper (on gossip state changes)
- `system_distributed.leases` → Repair coordinator
- `system_auth` tables → Auth changes (rare)

**Evidence.** `SchemaKeyspace.saveSystemKeyspacesSchema()`, `Nodes.java`, `LeaseManager.java`, `Gossiper.java`, `DsePerfService.java`.

**Confidence.** HIGH

---

### Q15.07 — Auth tables and permissions

**Answer.**

#### `system_auth` tables (from `AuthKeyspace`, `bdp/dse-db/src/java/org/apache/cassandra/auth/AuthKeyspace.java`):

| Table | Columns (PK) |
|---|---|
| `roles` | `role` (text, PK), `can_login` (bool), `is_superuser` (bool), `member_of` (set<text>), `salted_hash` (blob), `credentials` (map<text, text>) |
| `role_members` | `role` (text), `member` (text) — PK `(role, member)` |
| `role_permissions` | `role` (text), `resource` (text), `permissions` (set<text>) — PK `(role, resource)` |
| `resource_role_permissons_index` | `resource` (text), `role` (text) — PK `(resource, role)` |

#### `dse_security` tables (from `DseSecurityKeyspace`, `bdp/dse-db/src/java/com/datastax/bdp/cassandra/auth/DseSecurityKeyspace.java`):

| Table | Columns |
|---|---|
| `role_options` | `role` (text, PK), `options` (map<text, text>) — stores LDAP/Kerberos config per role |
| `digest_tokens` | `role` (text), `digest` (blob), `created` (timestamp) |
| `kerberos_principals` | `principal` (text, PK), `role` (text) |
| `ldap_options` | `role` (text, PK), `options` (map<text, text>) |
| `sasl_options` | `role` (text, PK), `options` (map<text, text>) |
| `security_keys` | `key` (text, PK), `value` (blob) |

#### Resource name syntax in `role_permissions.resource` for DSE-only resources:
- `RLAC://<keyspace>/<table>` (row-level access control)
- `SEARCH://<keyspace>/<table>` (Solr search)
- `REMOTE_PROCEDURE://<name>` (UDF/procedure execution)
- `PROXY://<role>` (proxy login)

#### Permissions set values DSE adds:
- `PROXY.LOGIN`
- `PROXY.EXECUTE`
- `AUTHORIZE FOR` (for GRANT/REVOKE on roles)
- `SEARCH.ALTER`, `SEARCH.SELECT`, `SEARCH.COMMIT`, `SEARCH.MODIFY`
- `RLAC.MANAGE`, `RLAC.SELECT`, `RLAC.MODIFY`

#### Bcrypt cost and salt:
- Cost: 12 (from `BCryptPassword.hash`, `bdp/dse-db/src/java/org/apache/cassandra/auth/BCryptPassword.java`)
- Salt format: `$2a$12$<22-char salt>` (standard bcrypt, 128-bit salt base64-encoded)

#### Internal vs LDAP/Kerberos roles:
- Marked via `role_options` table: entries with `ldap_options` or `kerberos_options` map present
- Internal roles have no entry in `role_options` (or empty map)

#### CC5 `CassandraAuthorizer` behaviour on unknown resource/permission:
- Unknown resource string → `InvalidRequestException` ("Unknown resource type")
- Unknown permission name → `InvalidRequestException` ("Invalid permission")

**Evidence.** `AuthKeyspace.java`, `DseSecurityKeyspace.java`, `BCryptPassword.java`, `CassandraAuthorizer.java`.

**Confidence.** HIGH

---

### Q15.08 — DDL during mixed period

**Answer.**

**DDL execution path** (`AlterSchemaStatement.execute` → `MigrationManager.applyAndAnnounce`, `AlterSchemaStatement.java:210-241`, `MigrationManager.java:364-400`):

1. Apply transformation locally (`SchemaManager.apply`)
2. If not local and diff non-empty:
   - For each live endpoint: if `canPushToEndpoint` → `pushSchemaMutation` (async, fire-and-forget)
3. Return `ResultMessage.SchemaChange` to client **immediately** after local apply

**DSE does NOT wait for schema agreement after DDL.** The client receives success response as soon as the local schema is updated and the push is initiated.

**Peers targeted:** All live members where `isSchemaCompatibleWith(endpoint)` (compatibility version == 2). Incompatible peers (OSS, older DSE) are skipped.

**Timeout:** No timeout for agreement. Push is async. JMX `describeSchemaVersions` (StorageProxy.java:1627) can be used to poll, with timeout = `getRpcTimeout()` (default 10s).

**Client behaviour:**
- **Driver (Java/Python):** Reads `system.peers.schema_version` via `ControlConnection` or `Metadata` refresh. Waits up to `metadata_schema_sync_interval` (default 10s) or `schema_agreement_timeout` (driver-configurable).
- **cqlsh:** No built-in wait. Returns immediately. User must run `DESCRIBE SCHEMA` or query `system.peers` manually.
- **DSE internal:** Uses `MigrationManager.waitUntilReadyForBootstrap` (for bootstrap only) which waits for pull requests to complete (not push agreement).

**If a peer never agrees:** No server-side action. Schema divergence persists. Operator must intervene (nodetool rebuild, repair, or restart).

**Evidence.** `AlterSchemaStatement.java:210-241`, `MigrationManager.java:364-400, 339-342`, `StorageProxy.java:1627-1690`, `MigrationManager.java:152-167`.

**Confidence.** HIGH