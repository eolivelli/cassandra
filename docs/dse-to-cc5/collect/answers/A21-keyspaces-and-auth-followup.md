# A21 — Keyspaces and auth follow-up (after A15)

## Q21.01 — Replication of DSE keyspaces, read from the code

| Keyspace | Replication class | Options (as written by code) | Rewritten at startup? | Source class (builds KeyspaceParams) |
|---|---|---|---|---|
| `dse_system` | `EverywhereStrategy` | `{}` | Yes — `DseSystemKeyspace.maybeConfigure()` forces `EverywhereStrategy`; if changed, alters keyspace and triggers repair (lines 84–102) | `DseSystemKeyspace.metadata()` (bdp/dse-core/src/main/java/com/datastax/bdp/system/DseSystemKeyspace.java:120–130) |
| `dse_system_local` | `LocalStrategy` | `{}` | No — `DseLocalKeyspace.maybeConfigure()` calls `maybeCreateOrUpdateKeyspace` but does not alter replication (line 32) | `DseLocalKeyspace.metadata()` (bdp/dse-core/src/main/java/com/datastax/bdp/system/DseLocalKeyspace.java:35–39) |
| `dse_security` | `SimpleStrategy` (RF=1) *or* `NetworkTopologyStrategy` (per-DC RF) via system properties | `{'class': 'SimpleStrategy', 'replication_factor': '1'}` default; if `-Ddse.system_distributed_replication_per_dc=N` and `-Ddse.system_distributed_replication_dc_names=dc1,dc2` set → `{'class': 'NetworkTopologyStrategy', 'dc1': 'N', 'dc2': 'N'}` | No — `DseSecurityKeyspace.maybeConfigureKeyspace()` calls `maybeCreateOrUpdateKeyspace` (line 109); replication is fixed at creation | `DseSecurityKeyspace.metadata()` → `KeyspaceParams.systemDistributed(1)` (bdp/dse-core/src/main/java/com/datastax/bdp/system/DseSecurityKeyspace.java:93–100; bdp/dse-db/src/java/org/apache/cassandra/schema/KeyspaceParams.java:193–199) |
| `dse_leases` | `SimpleStrategy` (RF=1) *or* `NetworkTopologyStrategy` (per-DC RF) via system properties | Same as `dse_security` | No — `LeaseMonitorCore.getMetadata()` builds metadata with `systemDistributed(1)` (line 134); created via `SchemaTool.maybeCreateOrUpdateKeyspace` (line 102) | `LeaseMonitorCore.getMetadata()` (bdp/dse-core/src/main/java/com/datastax/bdp/leasemanager/LeaseMonitorCore.java:131–137; KeyspaceParams.systemDistributed(1)) |
| `dse_perf` | `SimpleStrategy` (RF=1) *or* `NetworkTopologyStrategy` (per-DC RF) via system properties | Same as `dse_security` | No — `PerformanceObjectsKeyspace.maybeConfigure()` calls `maybeCreateOrUpdateKeyspace` (line 751) | `PerformanceObjectsKeyspace.metadata()` → `KeyspaceParams.systemDistributed(1)` (bdp/dse-core/src/main/java/com/datastax/bdp/system/PerformanceObjectsKeyspace.java:817–820; KeyspaceParams.systemDistributed(1)) |
| `dse_insights` | `EverywhereStrategy` | `{}` | No — `InsightsSchemaManager.setupSchema()` creates with `EverywhereStrategy` (line 145) | `InsightsSchemaManager.setupSchema()` (bdp/dse-core/src/main/java/com/datastax/bdp/insights/storage/schema/InsightsSchemaManager.java:142–155) |
| `dse_insights_local` | `LocalStrategy` | `{}` | No — created with `KeyspaceParams.local()` (line 127) | `InsightsSchemaManager.setupSchema()` (bdp/dse-core/src/main/java/com/datastax/bdp/insights/storage/schema/InsightsSchemaManager.java:124–134) |
| `dse_audit` | `SimpleStrategy` (RF=1) *or* `NetworkTopologyStrategy` (per-DC RF) via system properties | Same as `dse_security` | No — `CassandraAuditKeyspace.maybeConfigure()` calls `StorageService.maybeAddOrUpdateKeyspace` (line 76) | `CassandraAuditKeyspace.metadata` (bdp/dse-db/src/java/com/datastax/bdp/db/audit/CassandraAuditKeyspace.java:59–61; KeyspaceParams.systemDistributed(1)) |
| `system_distributed` | `SimpleStrategy` (RF=3) *or* `NetworkTopologyStrategy` (per-DC RF) via system properties | Default `{'class': 'SimpleStrategy', 'replication_factor': '3'}`; override → NTS with per-DC RF | No — `SystemDistributedKeyspace.metadata()` builds with `systemDistributed(3)` (line 411) | `SystemDistributedKeyspace.metadata()` (bdp/dse-db/src/java/org/apache/cassandra/repair/SystemDistributedKeyspace.java:397–416; KeyspaceParams.systemDistributed(3)) |
| `system_auth` | `SimpleStrategy` (RF=1) *or* `NetworkTopologyStrategy` (per-DC RF) via system properties | Default `{'class': 'SimpleStrategy', 'replication_factor': '1'}`; override → NTS with per-DC RF | No — `AuthKeyspace.metadata` uses `systemDistributed(1)` (line 88) | `AuthKeyspace.metadata` (bdp/dse-db/src/java/org/apache/cassandra/auth/AuthKeyspace.java:87–89; KeyspaceParams.systemDistributed(1)) |
| `system_traces` | `SimpleStrategy` (RF=2) *or* `NetworkTopologyStrategy` (per-DC RF) via system properties | Default `{'class': 'SimpleStrategy', 'replication_factor': '2'}`; override → NTS with per-DC RF | No — `TraceKeyspace.metadata()` uses `systemDistributed(2)` (line 102) | `TraceKeyspace.metadata()` (bdp/dse-db/src/java/org/apache/cassandra/tracing/TraceKeyspace.java:100–103; KeyspaceParams.systemDistributed(2)) |
| `solr_admin` | `EverywhereStrategy` | `{}` | No — `SolrKeyspace.maybeConfigure()` calls `maybeCreateOrUpdateKeyspace` (line 58) | `SolrKeyspace.metadata()` (bdp/dse-core/src/main/java/com/datastax/bdp/system/SolrKeyspace.java:75–84) |
| `spark_system` | **Does not exist in DSE 6.9.25** | N/A | N/A | N/A |

**Note on A15 contradiction**: A15 stated `dse_security` and `dse_leases` use `LocalStrategy`. **This was wrong**. Both use `KeyspaceParams.systemDistributed(1)`, which defaults to `SimpleStrategy` RF=1 (or NTS if system properties are set). The DSE documentation matches the code.

---

## Q21.02 — `dse_system.local`, `peers`, `peers_v2`

In DSE 6.9.25:

- **`system.local`** and **`system.peers`** are **real tables** in the `system` keyspace (LocalStrategy), written by the Gossiper on startup and on gossip state changes. Definitions are in `NodesSystemViews.Local` and `NodesSystemViews.Peers` (bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodesSystemViews.java:34–102). They are also exposed as virtual views in `system_views.local` / `system_views.peers` via `NodesSystemViews.mapSystemKeyspaceTables()` (lines 125–144).

- **`dse_system.local`**, **`dse_system.peers`**, **`dse_system.peers_v2`** **do not exist**. The `dse_system` keyspace contains only the `encrypted_keys` table (DseSystemKeyspace.java:37–46). No code creates tables named `local`, `peers`, or `peers_v2` in `dse_system`.

- **`system.peers_v2`** does not exist in 6.9.25. Only `system.peers` exists.

**Where CC5 must read node identity from**: `system.local` (for local node) and `system.peers` (for peers). These are physical tables in the `system` keyspace with LocalStrategy replication. The Gossiper updates them (see `Gossiper.applyStateLocally` and related methods).

---

## Q21.03 — Auth resource strings and permission names, from the code

### IResource implementations and `getName()` format

| Class | Root name | `getName()` format | Example stored in `system_auth.role_permissions.resource` |
|---|---|---|---|
| `DataResource` (core) | `data` | `data` (ROOT) <br> `data/<ks>` (KEYSPACE) <br> `data/<ks>/*` (ALL_TABLES) <br> `data/<ks>/<table>` (TABLE) | `data/ks1/table1` |
| `RoleResource` (core) | `roles` | `roles` (ROOT) <br> `roles/<role>` (ROLE) | `roles/admin` |
| `FunctionResource` (core) | `functions` | `functions` (ROOT) <br> `functions/<ks>` (KEYSPACE) <br> `functions/<ks>/<name>[<arg1^arg2>]` (FUNCTION) | `functions/ks1/myfunc[int^text]` |
| `JMXResource` (core) | `mbean` | `mbean` (ROOT) <br> `mbean/<ObjectName>` (MBEAN) | `mbean/java.lang:type=Memory` |
| `DseRowResource` (DSE) | `rows` | `rows/<target>/data` (ROOT) <br> `rows/<target>/data/<ks>` (KEYSPACE) <br> `rows/<target>/data/<ks>/<table>` (TABLE) | `rows/top_secret/data/ks1/table1` |
| `RpcResource` (DSE) | `rpc` | `rpc` (ROOT) <br> `rpc/<object>` (OBJECT) <br> `rpc/<object>/<method>` (METHOD) | `rpc/MyService/getData` |
| `AuthenticationSchemeResource` (DSE) | `authentication_schemes` | `authentication_schemes` (ROOT) <br> `authentication_schemes/<scheme>` (SCHEME) | `authentication_schemes/LDAP` |
| `ResourceManagerWorkPoolResource` (DSE) | `any_work_pool_in_any_dc` | `any_work_pool_in_any_dc` (ANY_WORK_POOL) <br> `any_work_pool_in_any_dc/<dc>` (ANY_WORK_POOL_IN_DC) <br> `any_work_pool_in_any_dc/<dc>/<workpool>` (WORK_POOL) | `any_work_pool_in_any_dc/DC1/Analytics` |
| `ResourceManagerSubmissionResource` (DSE) | `any_submission_in_any_workpool_in_any_dc` | `any_submission_in_any_workpool_in_any_dc` (ANY_SUBMISSION) <br> `any_submission_in_any_workpool_in_any_dc/<dc>` (ANY_SUBMISSION_IN_DC) <br> `any_submission_in_any_workpool_in_any_dc/<dc>/<workpool>` (ANY_SUBMISSION_IN_WORKPOOL) <br> `any_submission_in_any_workpool_in_any_dc/<dc>/<workpool>/<submission>` (SUBMISSION_IN_WORKPOOL) | `any_submission_in_any_workpool_in_any_dc/DC1/Analytics/app-123` |
| `SearchResource` (DSE Search) | `search` | `search` (ROOT) <br> `search/<ks>` (KEYSPACE) <br> `search/<ks>.<table>` (INDEX) | `search/ks1.table1` |

**Legacy aliases** (still parsed for backwards compatibility):
- `ResourceManagerWorkPoolResource`: `any_work_pool` (pre-6 root), `any_work_pool/<workpool>` → maps to `dc/<dc>/<workpool>`
- `ResourceManagerSubmissionResource`: `any_submission` (pre-6 root), `any_submission/<workpool>` → maps to `workPool/<dc>/<workpool>`, `any_submission/<workpool>/<submission>` → maps to `submission/<dc>/<workpool>/<submission>`

### Complete list of `Permission` enum names storable in `role_permissions.permissions`

Permissions are stored as fully-qualified strings `"DOMAIN.PERMISSION"` (or bare name for CORE domain for legacy compatibility). The complete set in DSE 6.9.25:

| Domain | Enum class | Permission names (as stored) |
|---|---|---|
| `CORE` | `CorePermission` | `CREATE`, `ALTER`, `DROP`, `SELECT`, `MODIFY`, `AUTHORIZE`, `DESCRIBE`, `EXECUTE`, `UPDATE`, `TRUNCATE`, `BACKUP` <br> *Deprecated (still accepted):* `READ`, `WRITE` |
| `PROXY` | `ProxyPermission` | `PROXY.EXECUTE`, `PROXY.LOGIN` |
| `SEARCH` | `SearchPermission` | `SEARCH.CREATE`, `SEARCH.ALTER`, `SEARCH.DROP`, `SEARCH.RELOAD`, `SEARCH.REBUILD`, `SEARCH.COMMIT` |

**Total distinct permission strings**: 11 (CORE) + 2 (PROXY) + 6 (SEARCH) = **19**.

### `roles.credentials map<text,text>` — **Does not exist**

The `system_auth.roles` table has **no `credentials` column**. Schema (AuthKeyspace.java:56–62):
```cql
CREATE TABLE roles (
  role text,
  is_superuser boolean,
  can_login boolean,
  salted_hash text,
  member_of set<text>,
  PRIMARY KEY(role)
)
```

Custom role options are stored in a **separate table** `dse_security.role_options` (map<text,text>), created/managed by `DseRoleManager` (bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/auth/DseRoleManager.java:188–192, 240–294).

### `salted_hash` column for LDAP/Kerberos-only roles

- **Internal roles** (CassandraRoleManager): `salted_hash` contains a bcrypt hash of the password (e.g. `$2a$10$...`). Set via `CREATE/ALTER ROLE ... WITH PASSWORD = '...'` or `WITH HASHED_PASSWORD = '...'` (CassandraRoleManager.java:222–228, 652–655).

- **LDAP/Kerberos/OIDC managed roles** (DseRoleManager in LDAP/OIDC mode): The role exists in `system_auth.roles` **only if** an internal role was created to map the LDAP group. In that case:
  - If created **without** `WITH PASSWORD`/`HASHED_PASSWORD`: `salted_hash` is **empty string** (`""`) — see `CassandraRoleManager.createRole()` line 229–234 (INSERT without salted_hash) and `getRole()` line 583 (treats missing as empty).
  - If created **with** a password (hybrid): contains bcrypt hash.
  - **Pure LDAP users** (no internal role row): no row in `system_auth.roles` at all; `salted_hash` is irrelevant.

---

## Q21.04 — `hidden_columns` and `vertex_labels`/`edge_labels`

### `system_schema.hidden_columns`

- **When populated**: Only for **materialized views** (legacy format). The `ViewColumns` table (aliased as `HIDDEN_COLUMNS`) has the same schema as `COLUMNS` (SchemaKeyspace.java:188–201). It stores columns that are part of the view's primary key but not selected in the view definition (hidden from external visibility), plus columns required for liveness that are not in the base table's primary key.

- **Plain-CQL tables (non-MV)**: Always empty. `SchemaKeyspace` only writes to `hidden_columns` when processing view mutations (see `ViewTableMetadata` and `ViewColumns` logic).

- **Column list**: Identical to `system_schema.columns`:
  - `keyspace_name text`
  - `table_name text`
  - `column_name text`
  - `clustering_order text`
  - `column_name_bytes blob`
  - `kind text` (partition_key, clustering, regular, static, compact_value)
  - `position int`
  - `type text`
  - `required_for_liveness boolean`

- **Read on every table load**: Yes. `SchemaKeyspace` reads all tables in `ALL` list (including `HIDDEN_COLUMNS`) when loading schema from disk (SchemaKeyspace.java:121–123). The `ViewColumns` are merged into the view's `TableMetadata` during `TableMetadata.build()` / `ViewTableMetadata` construction.

**Correction (the DSE view fixtures of P07, 2026-10-28; recorded 2026-10-29).** The first bullet has it the wrong
way round: `hidden_columns` lists the hidden columns of the views of DSE's **new** format (`version` 1 in
`system_schema.views`), and a view of the old ("legacy") format has no row in it. Fixtures written by DSE 6.8.65 and
DSE 6.9.26 show it (`test/data/dse-compat/sstables/dse-<version>-mv-updates/`, read by `DseViewUpdatesFixtureTest`):
the new-format view `base_by_v` has the row of its hidden column `.v`, and the old-format view `legacy_by_v`, created
by a node started with `-Dcassandra.mv.create_legacy_schema=true` (`version` 0), has none and no hidden column in its
sstables. The answer above is otherwise left as written.

### `vertex_labels` / `edge_labels` (actually `vertices` / `edges` tables)

- **Table names**: `system_schema.vertices` and `system_schema.edges` (constants `VERTEX_LABELS` = "vertices", `EDGE_LABELS` = "edges" at SchemaKeyspace.java:105–106).

- **Rows possible without DSE Graph?** **No**. These tables are only written by DSE Graph schema code. In a plain-CQL DSE 6.9 node (no Graph workload enabled), these tables exist (created by `SchemaKeyspace.metadata()`) but remain **empty**.

- **Column lists**:

  **vertices** (SchemaKeyspace.java:317–324):
  - `keyspace_name text`
  - `table_name text`
  - `label_name text`
  - PRIMARY KEY ((keyspace_name), table_name, label_name)

  **edges** (SchemaKeyspace.java:335–348):
  - `keyspace_name text`
  - `table_name text`
  - `label_name text`
  - `from_table text`
  - `from_partition_key_columns frozen<list<text>>`
  - `from_clustering_columns frozen<list<text>>`
  - `to_table text`
  - `to_partition_key_columns frozen<list<text>>`
  - `to_clustering_columns frozen<list<text>>`
  - PRIMARY KEY ((keyspace_name), table_name, label_name)

- **Read on every table load**: Yes, included in `ALL_TABLE_METADATA` list (SchemaKeyspace.java:352–354) and thus loaded during schema initialization.