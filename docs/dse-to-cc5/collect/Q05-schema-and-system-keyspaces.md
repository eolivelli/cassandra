# Q05 — Schema tables, schema agreement, system keyspaces

Goal: guarantee that a CC5 node and a DSE 6.9 node agree on the schema (same version UUID), never
send each other schema mutations they cannot apply, and that CC5 can load and keep every keyspace
DSE created.

Hints: `org.apache.cassandra.schema.SchemaKeyspace`, `Schema`, `MigrationManager`, `SchemaConstants`,
`SystemKeyspace`, `SystemDistributedKeyspace`, `AuthKeyspace`, `com.datastax.bdp.*` keyspace definitions.

### Q05.01 — `system_schema` tables
For each of `keyspaces`, `tables`, `columns`, `dropped_columns`, `triggers`, `views`, `types`,
`functions`, `aggregates`, `indexes` (and any DSE-only table in `system_schema`): the full column list
with CQL types, marking **(DSE)** columns absent in Apache 3.11, and the table id if it is hard-coded.

### Q05.02 — Unknown columns in incoming schema mutations
When DSE applies a schema mutation received from a peer that contains a column DSE's `system_schema`
table does not have: exception type, log text, whether the whole push is dropped or the known columns
are applied. Same question for a column DSE has but the mutation lacks (is the default used, or the
existing value kept?).

### Q05.03 — Schema digest algorithm
Step by step: how DSE computes the schema version UUID. Which tables are read, whether system
keyspaces are included, the row/column filter, the hashing algorithm, digest → UUID conversion,
and whether there is a second "compatibility" digest for older peers. (Duplicate of Q03.12's second
half on purpose; answer in both places or cross-reference.)

### Q05.04 — Schema pull/push policy
The rules DSE uses to decide (a) from which peers it pulls schema (release version, messaging version,
"is DSE" checks), (b) to which peers it pushes schema after a local DDL, (c) how often it re-pulls when
versions disagree, (d) whether it ever "resets" local schema. Give the log messages for "not pulling
from X because …".

### Q05.05 — Table params and extensions
List every table parameter DSE 6.9 stores in `system_schema.tables` beyond Apache 3.11
(e.g. `nodesync`, `dse_*`), the keys DSE writes into the `extensions` map (row-level access control,
search index metadata, graph, tiered storage, anything), and the keys in `compaction`/`compression`
option maps that are DSE-only. For each: where it is read, and what happens if a node that does not
understand it simply keeps it as an opaque value.

### Q05.06 — Keyspaces created by DSE
List every keyspace a DSE 6.9 node creates on first start with the plain Cassandra workload
(`dse_system`, `dse_leases`, `dse_security`, `dse_perf`, `dse_insights`, `dse_insights_local`,
`dse_audit`, `system_distributed`, `system_auth`, `system_traces`, `solr_admin`, `spark_system`, …):
name, replication strategy and options, tables with column lists, and which DSE component owns it.
Say which of them are needed for the node to serve plain CQL reads/writes and which can be left
as dead data on CC5.

### Q05.07 — Local system tables
Full list of tables in the `system` keyspace with column lists, marking **(DSE)** additions and
schema differences from Apache 3.11 in shared tables (`local`, `peers`, `paxos`, `batches`, `hints`
legacy, `sstable_activity`, `compaction_history`, `size_estimates`, `available_ranges`,
`transferred_ranges`, `view_builds_in_progress`, `built_views`, `prepared_statements`, `repairs`, …).

### Q05.08 — `system_auth` and DSE security
Column lists of `roles`, `role_members`, `role_permissions`, `resource_role_permissons_index` and all
DSE-only auth tables; the password hashing scheme and parameters (bcrypt cost) for the internal
scheme; how DSE Unified Authentication stores roles that come from LDAP/Kerberos; the class names
configured in `cassandra.yaml` for authenticator/authorizer/role manager in a default DSE install, and
whether a `system_auth` written by DSE with the internal scheme can be read by Apache
`PasswordAuthenticator`/`CassandraAuthorizer`/`CassandraRoleManager` unchanged.

### Q05.09 — UDT, tuple and collection semantics
How DSE 6.9 stores non-frozen UDTs and tuples in `system_schema.columns` type strings and in sstable
serialization headers; whether DSE 6.8.35's "UDT/tuple frozen fix" is present in 6.9; whether
6.9 tolerates a peer that treats tuples as implicitly frozen.

### Q05.10 — Compact storage
Can DSE 6.9 still have `COMPACT STORAGE` tables? Does `ALTER TABLE … DROP COMPACT STORAGE` exist and
work on 6.9? Which flags in `system_schema.tables.flags` mark dense/super/compound tables?

### Q05.11 — Indexes
How DSE stores custom index definitions (`system_schema.indexes.options` keys, `class_name` values
for SAI, Solr/DSE Search, `SASI`); whether an index of an unknown class blocks startup on DSE; the
exact class name strings used for SAI in 6.8 and 6.9.

### Q05.12 — Functions and views
Support for Java UDFs, scripted (JavaScript) UDFs, UDAs and materialized views on 6.9; how each is
stored; defaults of the enabling flags.

### Q05.13 — DDL during upgrade
Does DSE forbid or warn on DDL while the cluster is "upgrading"? How does it detect that? What is
logged?
