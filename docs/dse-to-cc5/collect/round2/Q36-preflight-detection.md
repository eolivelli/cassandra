# Q36 — How each forbidden DSE feature shows on disk (for the preflight tool)

We are writing a command-line tool that the operator runs on **every DSE node** before the upgrade. It reads only
the node's files (`cassandra.yaml`, `dse.yaml`, the data directories, `nodes/local` and `nodes/peers`, the hints and
commit log directories), plus optional `nodetool` output, and fails if a feature HCD 2.0 does not have is in use
(plan: `plan/stages.md` stage 12b). For each feature below, from the DSE 6.8 and 6.9 source, tell us exactly how
to detect it **from files on disk** of a node with DSE stopped or running: the file, the keyspace/table and column,
the key or value to look for, and whether it is visible on every node or only on some (for example only on nodes
of a Search or Analytics datacenter). Where the only evidence is in a system table, name the table, the columns and
the values. Facts only, no DSE code, as usual. If a feature can be in use without leaving any trace on disk, say so.

### Q36.01 — Workloads
How does a node's workload (Cassandra, Search, Analytics, Graph, SearchAnalytics) show on disk: `dse.yaml` keys,
`/etc/default/dse` or startup flags we cannot read from files, `nodes/local` `workloads`/`graph` fields, `system.local`
columns? Can we tell another node's workload from `nodes/peers`?

### Q36.02 — DSE Search
Search indexes (Solr cores): the index class name in `system_schema.indexes`, the `solr_admin` / `dse_search`
keyspaces or resources, the `solr.data` directories, any other trace. Is a Search index visible in the schema on
nodes of a non-Search datacenter?

### Q36.03 — DSE Graph
Graph keyspaces and tables: `system_schema.vertices`/`edges` (A21 Q21.04), keyspace or table metadata that marks a
graph keyspace (classic vs core engine), graph system keyspaces.

### Q36.04 — DSE Analytics and DSEFS
DSEFS keyspaces (`dsefs`, `dsefs_*`?), Spark/Analytics system keyspaces (`dse_analytics`, `spark_system`, `dse_leases`,
`HiveMetaStore`?), `dse.yaml` keys (`dsefs_options.enabled`, `spark_...`). Which of these exist even when Analytics
was never used?

### Q36.05 — Advanced Replication and tiered storage
Advanced Replication: keyspaces, tables, `dse.yaml` keys. Tiered storage: the compaction class name in
`system_schema.tables.compaction`, `dse.yaml` `tiered_storage_options`.

### Q36.06 — Authentication and authorization settings
The `dse.yaml` keys that select LDAP, Kerberos, proxy login/execute and the authentication scheme list
(`authentication_options.*`, `role_management_options.*`, `authorization_options.*`, `kerberos_options`,
`ldap_options`); the values that mean "internal only". Where `RESTRICT`, `rows/` resources and the RLAC setting
live is known (A33); anything else that changes who can access what (audit is fine)?

### Q36.07 — Functions, drivers, other
JavaScript UDFs: the `language` column of `system_schema.functions` (exact values). Continuous paging: any trace on
disk or only client-side? `dse.yaml` keys for the DSE Insights collector, backup service, performance service,
NodeSync that matter for an upgrade. Any other DSE-only compaction, compression, index or table option class names
(`com.datastax.bdp.*`) a table can reference in `system_schema`.

### Q36.08 — The release and the node's own identity
The files where a node's DSE release is recorded (we know `nodes/local` `release_version` and `dse_version`), and
the minimum file set that identifies the cluster (cluster name, datacenter, rack) without `nodetool`.
