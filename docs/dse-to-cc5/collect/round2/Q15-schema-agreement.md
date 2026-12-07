# Q15 — Schema agreement, schema exchange, DDL

Round-1 references: A03.12, A05.02–A05.13.

### Q15.01 — Digest byte feed
Describe the exact byte sequence fed to the schema digest for one `system_schema` partition:
`RowIterators.digest`/`UnfilteredRowIterators.digest` → partition key bytes? partition deletion?
each row: clustering values, `LivenessInfo` (timestamp, ttl, localDeletionTime), row deletion,
each cell: column name bytes, value, timestamp, ttl, localDeletionTime, cell path; complex
deletion; are tombstones/expired cells included; iteration order of tables (the `ALL` list in
order) and of rows; the hasher class (Guava MD5 vs `MessageDigest`); how the UUID is formed.
Compare with Apache 3.11 `SchemaKeyspace.calculateSchemaDigest` and mark DSE differences.

### Q15.02 — Which DSE-only cells always exist
For a keyspace and table created by plain CQL on a fresh DSE 6.9 node with default options: list,
per `system_schema` table, which DSE-only columns hold a non-null cell (e.g. is `nodesync` always
written? `required_for_liveness`? `additional_write_policy`? `read_repair`? `cdc`?
`graph_engine`? views `version`?). Give the values. This decides whether digest equality is
achievable at all from our side.

### Q15.03 — Pull request / pull response / push payloads at OSS versions
For `SCHEMA.PULL` at `OSS_3014` and `OSS_40`: the request payload bytes (empty? an int?), the
response payload (`SchemaMigration`: count + mutations? plus a compatibility flag?), the push
payload, and the response verb ids. Then the handlers' behaviour when the payload is empty where an
int was expected, and vice versa.

### Q15.04 — Pull/push decision rules, read from the code
`MigrationManager.maybeScheduleSchemaPull` and the push path: numbered steps with every condition
(release version checks, messaging version checks, `isSchemaCompatibleWith`, gossip state
availability, `is the endpoint alive`, delay/timers), and the exact log lines for every "no" branch.

### Q15.05 — Unknown columns in an incoming schema mutation, read from the code
For a `system_schema.tables` mutation containing a column DSE does not define (e.g. `memtable`,
`allow_auto_snapshot`, `incremental_backups`): trace the deserialization path (`Columns`/
`SerializationHeader` deserialization at `OSS_30`) and say whether it throws `UnknownColumnException`
(dropping the mutation) or skips the column. Then the same for a `system_schema.tables` mutation
**missing** DSE-only columns: is the resulting row applied with nulls, and does `SchemaKeyspace`
tolerate null in `nodesync`, `additional_write_policy`, `read_repair`, `cdc`?

### Q15.06 — Keyspaces: replication and tables
For each keyspace a plain-Cassandra-workload DSE 6.9 node creates (`dse_system`, `dse_leases`,
`dse_security`, `dse_perf`, `dse_insights`, `dse_insights_local`, `dse_audit`, `system_distributed`,
`system_auth`, `system_traces`, any other): replication class and options as stored in
`system_schema.keyspaces.replication`, and the table list with primary keys. Say which of these are
created lazily (first use) versus at startup, and which DSE component writes to them periodically
(so we know which writes will fail on CC5 coordinators).

### Q15.07 — Auth tables and permissions (read `AuthKeyspace` and `com.datastax.bdp.cassandra.auth`)
Column lists of every table in `system_auth` and `dse_security`; the resource name syntax stored in
`role_permissions.resource` for DSE-only resources (RLAC, search, remote procedure, proxy);
`permissions` set values DSE adds (`PROXY.LOGIN`, `PROXY.EXECUTE`, `AUTHORIZE FOR`, …); the
bcrypt cost and salt format; how internal-scheme roles are marked versus LDAP/Kerberos roles
(`role_options`? a `dse_security` table?). What `CassandraAuthorizer` on CC5 would do with an unknown
resource string or permission name is our job; we need the exact strings.

### Q15.08 — DDL during the mixed period
Read the DDL execution path (`AlterTableStatement`/`CreateTableStatement` → `MigrationManager
.announce`): does DSE wait for schema agreement after DDL, with which peers (all live? DSE only?
compatible only?), with what timeout, and what the client sees when a peer never agrees. Same for
`cqlsh` (`--request-timeout`?) and the driver's schema agreement wait (`system.peers.schema_version`).
