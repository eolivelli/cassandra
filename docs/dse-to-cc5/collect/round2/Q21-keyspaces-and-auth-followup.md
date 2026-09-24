# Q21 — Keyspaces and auth follow-up (after A15)

### Q21.01 — Replication of DSE keyspaces, read from the code
For `dse_system`, `dse_leases`, `dse_security`, `dse_perf`, `dse_insights`, `dse_insights_local`,
`dse_audit`, `system_distributed`, `system_auth`, `system_traces`, `solr_admin`, `spark_system`:
the replication class and options exactly as the keyspace-creation code writes them (cite the class
that builds the `KeyspaceParams`), and whether DSE rewrites them at startup when an operator changed
them. A15 says `dse_security` and `dse_leases` are `LocalStrategy`, which contradicts the DSE
documentation; check.

### Q21.02 — `dse_system.local`, `peers`, `peers_v2`
A15.06 lists these tables and says the Gossiper writes them. A04.11 and Q17 are about
`<metadata_directory>/nodes/` files. Which is it in 6.9.25: are `dse_system.local/peers/peers_v2`
real tables written on gossip changes, virtual views, or legacy tables only read during an upgrade
from 6.0? Cite the code. (This decides where CC5 must read the node identity from.)

### Q21.03 — Auth resource strings and permission names, from the code
For every `IResource` implementation in DSE (`DataResource`, `RoleResource`, `FunctionResource`,
`JMXResource`, and the DSE ones: row-level, search, RPC/remote procedure, proxy, authentication
scheme, workload/analytics, graph, …): the class name and the exact string format produced by its
`getName()` (e.g. `data/<ks>/<table>`), with one example each, as stored in
`system_auth.role_permissions.resource` and `resource_role_permissons_index.resource`. Then the
complete list of `Permission` enum names DSE 6.9 can store in `role_permissions.permissions`.
Also: is `roles.credentials map<text,text>` real (which code reads it, what keys), and what does the
`salted_hash` column contain for an LDAP/Kerberos-only role.

### Q21.04 — `hidden_columns` and `vertex_labels`/`edge_labels`
When does a plain-CQL DSE 6.9 node have rows in `system_schema.hidden_columns` (materialized views
only? always empty otherwise?), and are `vertex_labels`/`edge_labels` rows possible without DSE
Graph? Give the column lists of `hidden_columns` (A05 said "same as `columns`": confirm) and whether
`SchemaKeyspace` reads them for every table load.
