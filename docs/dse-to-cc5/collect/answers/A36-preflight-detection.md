# A36 — How each forbidden DSE feature shows on disk (for the preflight tool)

| | |
|---|---|
| Questionnaire | `Q36-preflight-detection.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | `6.8.65` (same structure confirmed by earlier lab runs) |
| Comparison baseline | — |
| Collector | collector |
| Date | 2026-09-28 |
| Completeness | 8 answered / 8 total, 0 UNANSWERED |

---

### Q36.01 — Workloads

**Answer.**

The most reliable disk-readable source for a node's own workload is the binary file
`<metadata_directory>/nodes/local` (default `/var/lib/cassandra/metadata/nodes/local`). This
file is written by DSE in MessagePack format and contains the following workload-related fields:

| field key | type | meaning |
|---|---|---|
| `workloads` | `set<text>` | set of enum names from `{Unknown, Cassandra, Search, Analytics, Graph}` |
| `graph` | `boolean` | true if Graph is enabled |
| `workload` | `text` | legacy single-string form (e.g. `Cassandra`, `SearchAnalytics`); deprecated but present |

Both `workloads` and `graph` are present on every node because `nodes/local` is written at DSE
startup by every node for itself. They always reflect the workload of that specific node only.

For peer nodes, the same fields appear in `<metadata_directory>/nodes/peers`. Each peer entry
is keyed by the peer's IP address and contains the identical set of fields (`workloads`, `graph`,
`workload`). A peer entry is written or updated each time that peer's gossip state changes;
entries persist across restarts.

There is no `graph_enabled` or similar boolean key in `dse.yaml` or `cassandra.yaml`. The
workload is set exclusively at startup time by flags passed to `dse cassandra`: `-s` for Search
(`SOLR_ENABLED=1`), `-k` for Analytics (`SPARK_ENABLED=1`), `-g` for Graph (`GRAPH_ENABLED=1`).
These become JVM system properties `search-service`, `spark-trackers`, and `graph-enabled`
respectively. They are not readable from configuration files on a stopped node; `nodes/local`
is the only file-based record.

The `system.local` and `system.peers` DSE-specific columns (`workload`, `workloads`, `graph`) are
populated at runtime from the same gossip data; they are not independently reliable when DSE is
stopped because they were truncated and replaced by `nodes/local` during the migration (DSE 5.1+).

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/server/CoreSystemInfo.java:19-21`;
`bdp/dse-db/src/java/com/datastax/bdp/snitch/Workload.java:33-37`;
`bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:92-127`;
`bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/LegacySystemKeyspaceToNodes.java:196-252`

**Confidence.** HIGH

---

### Q36.02 — DSE Search

**Answer.**

**Index class name in `system_schema.indexes`:**
A Search index on a table is stored as a row in `system_schema.indexes` with:

| column | value |
|---|---|
| `kind` | `CUSTOM` |
| `options['class_name']` | `com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex` |

This row is present on every node that holds a replica of `system_schema` (i.e. every node in
the cluster, regardless of whether that node runs the Search workload), because schema is
replicated cluster-wide.

**Solr data directory on disk:**
The Solr index data lives under the first data file location, in a subdirectory named
`solr.data/<keyspace_name>.<table_name>/`. This directory exists only on Search-workload nodes.
A non-Search node holds the schema entry but has no `solr.data` directory.

**`solr_admin` keyspace:**
DSE creates a system keyspace named `solr_admin` (`SchemaConstants.SOLR_ADMIN_KEYSPACE_NAME`).
Its existence in `system_schema.keyspaces` (or as a data directory under the data directories)
indicates that at least one Search index has been created in the cluster, regardless of whether
the local node runs Search. The keyspace is replicated to all nodes.

**No other file-based traces** have been found. The `dse_search` keyspace name does not appear
in the DSE source; only `solr_admin` is a constant.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaConstants.java:48`;
`bdp/dse-db/src/java/com/datastax/bdp/db/index/IndexGuardrail.java:22`;
`bdp/dse-search/src/main/java/com/datastax/bdp/search/solr/core/CassandraCoreContainer.java:701-708`

**Confidence.** HIGH

---

### Q36.03 — DSE Graph

**Answer.**

**`graph_engine` column in `system_schema.keyspaces`:**
Every graph keyspace has a non-null value in the `graph_engine` column of
`system_schema.keyspaces` (schema: `graph_engine text`). The two non-system engine values are:

| value | meaning |
|---|---|
| `Core` | Core Engine graph (DSE 6.8+) |
| `Classic` | Classic graph engine (all DSE versions) |

A keyspace whose `graph_engine` is null (or absent) is not a graph keyspace.

This column is present in the schema on every node in the cluster because `system_schema` is
replicated everywhere. The keyspace name itself carries no mandatory prefix; the `graph_engine`
column is the sole reliable discriminator.

**DSE system keyspaces for graph:**
The `dse_advrep` keyspace (`DseSchemaConstants.ADVREP_DEFAULT_KEYSPACE`) is listed in the
graph-server module's `Keyspace.SYSTEM_KEYSPACES` set, but it is an Advanced Replication
keyspace, not a graph-specific one. There is no dedicated graph system keyspace that appears
only when graph is active; the user's own graph keyspaces (identified by `graph_engine`) are
the only disk trace.

**No separate graph system keyspace** with a fixed name (such as `system_graph` or `dse_graph`)
is created in DSE 6.8/6.9 for graph metadata. The `dse_graph` name appears only in the Hive
metastore context under `spark-connector`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:140`;
`bdp/dse-db/src/java/org/apache/cassandra/schema/KeyspaceParams.java:51-52`;
`bdp/dse-graph-server/src/main/java/com/datastax/bdp/graphv2/engine/Engine.java:11-18`;
`bdp/dse-graph-server/src/main/java/com/datastax/bdp/graphv2/dsedb/schema/Keyspace.java:44-62`

**Confidence.** HIGH

---

### Q36.04 — DSE Analytics and DSEFS

**Answer.**

The definitive list of DSE system keyspace names is in `DseSchemaConstants.DSE_SYSTEM_KEYSPACE_NAMES`.
The Analytics- and DSEFS-specific keyspaces from that set are:

| keyspace name | created when |
|---|---|
| `dse_analytics` | created when Analytics (Spark) workload is first used in the cluster |
| `HiveMetaStore` | created when Hive Metastore is initialised (Spark Analytics) |
| `dsefs` | created when DSEFS is enabled; default keyspace name, configurable via `dsefs_options.keyspace_name` in `dse.yaml` |
| `cfs` | Cassandra File System — the DSEFS predecessor; present if DSEFS was ever enabled |
| `cfs_archive` | CFS archive keyspace; same condition as `cfs` |

All five are replicated cluster-wide in `system_schema.keyspaces`. Their data directories appear
on all replica-holding nodes.

**`dse_analytics` is created even when Analytics was never actively run** if the cluster was
bootstrapped with a node that had Analytics in its list of enabled workloads, because DSE creates
the keyspace at startup for Analytics nodes. The `HiveMetaStore` keyspace is created only on
first use.

**`dse.yaml` keys that indicate DSEFS configuration:**
`dsefs_options.enabled` (boolean, default unset; if unset DSEFS is enabled only on Spark-workload
nodes). `dsefs_options.keyspace_name` names the DSEFS keyspace if not using the default `dsefs`.

**`dse.yaml` keys for Spark/Analytics** are under `spark_cluster_info_options`,
`spark_application_info_options`, `spark_security_enabled`, `spark_security_encryption_enabled`,
`spark_ui_options`, and `spark_process_runner`. These keys do not affect upgrade safety but
indicate that Analytics was configured on the node.

**Evidence.** `bdp/dse-commons/src/main/java/com/datastax/bdp/constants/DseSchemaConstants.java:15-64`;
`bdp/dse-core/src/main/java/com/datastax/bdp/server/SystemInfo.java:46-54`;
`bdp/resources/dse/conf/dse.yaml:738-785` (dsefs_options block)

**Confidence.** HIGH

---

### Q36.05 — Advanced Replication and tiered storage

**Answer.**

**Advanced Replication:**

The keyspace `dse_advrep` (`DseSchemaConstants.ADVREP_DEFAULT_KEYSPACE`) is created when
Advanced Replication is activated. Its presence in `system_schema.keyspaces` is visible on
every node. Within that keyspace, the three configuration tables are:

| table name | purpose |
|---|---|
| `advrep_repl_channel_config` | replication channel definitions |
| `advrep_source_config` | source cluster connection config |
| `advrep_destination_config` | destination cluster connection config |

Non-empty rows in any of these tables indicate that Advanced Replication is actively configured.
The `dse.yaml` key `advanced_replication_options.enabled` (boolean, default `false`) is the
per-node activation switch. The log directory `advanced_replication_options.advanced_replication_directory`
(default `/var/lib/cassandra/advrep`) exists on disk only on nodes where Advanced Replication
was active.

**Tiered storage:**

Tiered storage is detected from `system_schema.tables`. A table using tiered storage has:

| column | value |
|---|---|
| `compaction['class']` | `org.apache.cassandra.db.compaction.TieredCompactionStrategy` |

This is the only class in the DSE `TieredCompactionStrategy` hierarchy
(`bdp/dse-core/src/main/java/org/apache/cassandra/db/compaction/TieredCompactionStrategy.java`,
package `org.apache.cassandra.db.compaction` — not `com.datastax.bdp`) that appears in
`system_schema.tables.compaction`. The specific tiered storage strategy name
(`DateTieredStorageStrategy` or a custom subclass of `TieredStorageStrategy`) appears in the
`compaction` map under the key `storage_config` or the `tiering_strategy` key; those are
per-table options, not the `class` key.

The `dse.yaml` key `tiered_storage_options` names one or more storage configurations; the
configuration names must match what tables reference in their `compaction` option. Presence of
`tiered_storage_options` in `dse.yaml` (un-commented) confirms that tiered storage is configured
on the node.

**Evidence.** `bdp/dse-commons/src/main/java/com/datastax/bdp/constants/DseSchemaConstants.java:25`;
`bdp/dse-advrep/src/main/java/com/datastax/bdp/advrep/AdvrepAbstractModule.java:43-45`;
`bdp/dse-core/src/main/java/org/apache/cassandra/db/compaction/TieredCompactionStrategy.java:6,37`;
`bdp/dse-core/src/main/java/com/datastax/bdp/cassandra/db/tiered/TieredStorageStrategy.java:247-255`;
`bdp/resources/dse/conf/dse.yaml:1087-1110` (tiered_storage_options block)

**Confidence.** HIGH (tiered storage), HIGH (advrep)

---

### Q36.06 — Authentication and authorization settings

**Answer.**

The preflight tool reads `cassandra.yaml` and `dse.yaml` on the local node's filesystem.

**`cassandra.yaml` keys:**

| key | DSE-only value | plain (HCD 2.0-compatible) value |
|---|---|---|
| `authenticator` | `com.datastax.bdp.cassandra.auth.DseAuthenticator` | `PasswordAuthenticator` |
| `authorizer` | `com.datastax.bdp.cassandra.auth.DseAuthorizer` | `CassandraAuthorizer` |
| `role_manager` | `com.datastax.bdp.cassandra.auth.DseRoleManager` | `CassandraRoleManager` |

If any of these three keys carries a `com.datastax.bdp.*` class name, the node uses DSE-specific
auth. This check applies to every node.

**`dse.yaml` keys for LDAP:**
`authentication_options.default_scheme` or any entry in `authentication_options.other_schemes` set
to `ldap` indicates LDAP authentication. The full `ldap_options` block is only meaningful when
`ldap` is in the scheme list. The `role_management_options.mode: ldap` key indicates LDAP role
management.

**`dse.yaml` keys for Kerberos:**
`authentication_options.default_scheme` or `other_schemes` set to `kerberos`. The `kerberos_options`
block (`keytab`, `service_principal`, `http_principal`, `qop`) is present with its defaults in
`dse.yaml` even when Kerberos is not used — the presence of the block alone is not a signal;
only a non-internal `default_scheme` or a non-empty `other_schemes` list containing `kerberos`
triggers the check.

**`dse.yaml` key for proxy authentication/execution:**
Proxy login and execute are granted via `GRANT PROXY LOGIN/EXECUTE ON ROLE` CQL statements and
stored in `system_auth.role_permissions` (column `permissions`, bit mask for
`ProxyPermission.LOGIN` and `ProxyPermission.EXECUTE`). There is no separate `dse.yaml` key to
enable or disable proxy authentication; it is always available when `DseAuthenticator` is in use.
The preflight check is: scan `system_auth.role_permissions` for any row containing a proxy
permission grant, or check whether any non-`com.datastax.bdp.*` role resource carries those
permission bits.

**Internal-only configuration** (no LDAP/Kerberos, no proxy) is indicated by:
`authentication_options.default_scheme: internal` (or `enabled: false`) and an empty
`other_schemes` list.

**Row-level security:** `authorization_options.allow_row_level_security: true` in `dse.yaml`
(from A33).

**Evidence.** `bdp/resources/dse/conf/dse.yaml:66-122` (authentication/role_management/authorization blocks);
`bdp/resources/cassandra/conf/cassandra.yaml:145-165` (authenticator, authorizer, role_manager);
`bdp/dse-db/src/java/org/apache/cassandra/auth/ProxyPermission.java:10-12`

**Confidence.** HIGH

---

### Q36.07 — Functions, drivers, other

**Answer.**

**JavaScript UDFs:**
`system_schema.functions` has a `language text` column. DSE (and Apache Cassandra 3.x) supports
two language values for user-defined functions:

| `language` value | meaning |
|---|---|
| `java` | Java (JVM) UDF — supported by HCD 2.0 |
| `JavaScript` | JavaScript (Nashorn engine) UDF — not supported by HCD 2.0 |

The exact stored value is `JavaScript` (capitalised as written by the Nashorn engine check at
`ScriptBasedUDFunction.java:162`). A row with `language = 'JavaScript'` in any keyspace's
`system_schema.functions` is a blocker.

**Continuous paging:**
Continuous paging (`continuous_paging` block in `cassandra.yaml` at line 1323) is a server-side
feature that the DSE server exposes but the client requests on connection. No record of which
clients use continuous paging is written to disk. The feature cannot be detected from files
alone; only client traffic shows it. The `cassandra.yaml` `continuous_paging` block controls
server-side limits (rate, concurrency) but its presence does not indicate use.

**`dse.yaml` keys that matter for upgrade:**

| key | significance |
|---|---|
| `nodesync.enabled` (in `cassandra.yaml`) | must be set to `false` before upgrade (runbook step); readable at `cassandra.yaml` key `nodesync:` with sub-key `enabled` |
| `insights_options` (in `dse.yaml`) | DSE Insights data collection; no HCD 2.0 equivalent; the keyspace `dse_insights` and `dse_insights_local` persist after upgrade |
| `advanced_replication_options.enabled` | see Q36.05 |
| `dsefs_options.enabled` | see Q36.04 |
| `spark_security_enabled`, `spark_security_encryption_enabled` | Analytics-only; see Q36.04 |

**Other `com.datastax.bdp.*` class names in `system_schema`:**

Tables (`system_schema.tables.compaction` or `system_schema.tables.compression` maps):

| class name | where |
|---|---|
| `org.apache.cassandra.db.compaction.TieredCompactionStrategy` | `compaction['class']` (see Q36.05) |

Indexes (`system_schema.indexes.options['class_name']`):

| class name | meaning |
|---|---|
| `com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex` | DSE Search index (see Q36.02) |

There are no other `com.datastax.bdp.*` class names that a table or index can reference in
`system_schema` in DSE 6.8/6.9. SAI indexes use
`org.apache.cassandra.index.sai.StorageAttachedIndex` (no `bdp` prefix). Trigger classes
(`system_schema.triggers.options['class']`) can be any user class but none of the built-in DSE
trigger classes appear by default.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/schema/SchemaKeyspace.java:280-293` (functions table schema);
`bdp/dse-db/src/java/org/apache/cassandra/cql3/functions/ScriptBasedUDFunction.java:162`;
`bdp/dse-db/src/java/com/datastax/bdp/db/index/IndexGuardrail.java:22`;
`bdp/resources/cassandra/conf/cassandra.yaml:1354` (nodesync block)

**Confidence.** HIGH (JavaScript UDF, index class, compaction class); MEDIUM (continuous paging
cannot be detected from files)

---

### Q36.08 — The release and the node's own identity

**Answer.**

**DSE release version — readable from files:**

1. `<metadata_directory>/nodes/local` (default `/var/lib/cassandra/metadata/nodes/local`):
   MessagePack binary file; field `dse_version` (type `text`) holds the DSE version string
   (e.g. `6.9.26`); field `release_version` holds the Cassandra-compatible version string
   (e.g. `4.0.0.6926`). Readable on a stopped node.

2. `<dse_install_directory>/ds_version.txt`: plain text, format `DSVersion=<version>-<commit>`,
   e.g. `DSVersion=6.9.26-0c77b67`. Also `ds_branch.txt` (`DSBranch=` and `DSCommit=`) and
   `ds_timestamp.txt` (`DSTIMESTAMP=`). These files are in the top-level DSE install directory
   (e.g. `/opt/dse-6.9.26-0c77b67/`). The install directory path can be read from the systemd
   unit file (`ExecStart` line) or the symlink `/opt/dse`.

**Cluster identity — minimum file set, no nodetool:**

| file | field | content |
|---|---|---|
| `cassandra.yaml` | `cluster_name` | cluster name string |
| `cassandra-rackdc.properties` | `dc` | datacenter name of this node |
| `cassandra-rackdc.properties` | `rack` | rack name of this node |
| `nodes/local` | `data_center` | datacenter (also stored in the binary nodes file) |
| `nodes/local` | `rack` | rack (also stored in the binary nodes file) |
| `nodes/local` | `cluster_name` | cluster name (also stored in the binary nodes file) |

`cassandra.yaml` (`cluster_name`) and `cassandra-rackdc.properties` (`dc`, `rack`) are
human-readable text files. `nodes/local` (`cluster_name`, `data_center`, `rack`) is the binary
MessagePack file and is authoritative (written at runtime from the live cluster state). If only
one source is readable, `cassandra.yaml` + `cassandra-rackdc.properties` together are sufficient
for cluster/DC/rack identity.

**Visibility per node:** `nodes/local` exists on every node for its own identity; `nodes/peers`
contains the same fields (`dse_version`, `release_version`, `data_center`, `rack`, `cluster_name`,
`workloads`, `graph`) for every peer the node has gossiped with. Peer entries for all nodes in the
cluster are present on every node, so a single node's `nodes/peers` gives the full cluster picture.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/LegacySystemKeyspaceToNodes.java:126-161,196-252`;
`bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductVersion.java:42-50`;
lab observation: `/opt/dse-6.9.26-0c77b67/ds_version.txt` contains `DSVersion=6.9.26-0c77b67`

**Confidence.** HIGH

---
