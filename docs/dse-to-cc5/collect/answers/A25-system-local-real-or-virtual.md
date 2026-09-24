# Answers to Q25 — `system.local` / `system.peers`: physical tables or virtual views?

| | |
|---|---|
| Questionnaire | `Q25-system-local-real-or-virtual.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Collector | bob |
| Date | 2025-08-14 |
| Completeness | 4 answered / 4 total, 0 UNANSWERED |

---

### Q25.01 — Registration

**Answer.**

In DSE 6.9.25, `system.local` and `system.peers` are **virtual views** backed by the `nodes/` metadata files, not physical tables with sstables.

**Registration details:**

1. **Schema definition (physical table metadata in `system` keyspace):**
   - Defined in `NodesSystemViews.Local` and `NodesSystemViews.Peers` as `TableMetadata` objects with `PRIMARY KEY ((key))` / `PRIMARY KEY ((peer))` and all columns (including DSE-specific: `dse_version`, `graph`, `server_id`, `workload`, `workloads`).
   - These `TableMetadata` objects are registered in `SchemaManager` during startup via `SystemKeyspace.java:142-144` (static final `Local` and `Peers` fields referencing `NodesSystemViews.Local`/`Peers`).

2. **Virtual table implementation (read path):**
   - **Virtual tables** are registered in `system_views` keyspace: `LocalNodeSystemView` (name `local_node`) and `PeersSystemView` (name `peer_nodes`).
   - Registered in `VirtualTables.initialize()` (`bdp/dse-db/src/java/org/apache/cassandra/db/virtual/VirtualTables.java:22-43`):
     ```java
     VirtualKeyspace.Builder builder = SystemViewsKeyspace.builderFromSchema()
         .addView(new LocalNodeSystemView(Nodes.nodes()))
         .addView(new PeersSystemView(Nodes.nodes()));
     SchemaManager.instance.load(builder.build());
     ```
   - These extend `AbstractVirtualTable` which implements `VirtualTable` interface. Reads are served by `data()` method which pulls from `Nodes.local().get()` and `Nodes.peers().stream()`.

3. **Remapping (the key mechanism):**
   - `NodesSystemViews.mapSystemKeyspaceTables()` (`bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodesSystemViews.java:125-144`) swaps the `system.local` and `system.peers` table metadata to point to the virtual tables:
     ```java
     TableMetadata tmLocal = SchemaManager.instance.getTableMetadata(SYSTEM_KEYSPACE_NAME, "local")
         .unbuild().remapToSystemView(SYSTEM_VIEWS_KEYSPACE_NAME, "local_node").build();
     TableMetadata tmPeers = SchemaManager.instance.getTableMetadata(SYSTEM_KEYSPACE_NAME, "peers")
         .unbuild().remapToSystemView(SYSTEM_VIEWS_KEYSPACE_NAME, "peer_nodes").build();
     SchemaManager.instance.load(ksm.withSwappedTable(tmLocal).withSwappedTable(tmPeers));
     ```
   - After this call, any CQL query against `system.local` or `system.peers` is redirected to the corresponding virtual table in `system_views`.

4. **Write path:**
   - `AbstractVirtualTable.apply()` (`bdp/dse-db/src/java/org/apache/cassandra/db/virtual/AbstractVirtualTable.java:97-100`) throws `InvalidRequestException("Modification is not supported by table " + metadata)` for any `PartitionUpdate`.
   - `ModificationStatement.executeWithoutCondition()` (`bdp/dse-db/src/java/org/apache/cassandra/cql3/statements/ModificationStatement.java:529-530`) calls `executeInternalWithoutCondition()` for virtual tables, which builds mutations and calls `mutation.applyAsync()`, which invokes the virtual table's `apply()` — resulting in the exception.

**Evidence.**
- `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodesSystemViews.java:34-102, 125-144` (table definitions, remapping)
- `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/LocalNodeSystemView.java:21-64` (virtual table read)
- `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/PeersSystemView.java:11-39` (virtual table read)
- `bdp/dse-db/src/java/org/apache/cassandra/db/virtual/VirtualTables.java:22-43` (virtual table registration)
- `bdp/dse-db/src/java/org/apache/cassandra/db/virtual/AbstractVirtualTable.java:97-100` (write rejection)
- `bdp/dse-db/src/java/org/apache/cassandra/cql3/statements/ModificationStatement.java:529-530` (virtual table execution path)

**Confidence.** HIGH

---

### Q25.02 — What is on disk

**Answer.**

On a running DSE 6.9.25 node:

- **`data/system/local-<id>/` and `data/system/peers-<id>/` directories**: These **may exist** if the node was upgraded from a pre-6.0 version (DSE 5.x or earlier) that had physical `system.local` and `system.peers` tables with sstables. They are **not written after startup** on a native 6.9.25 node.
- **Migration**: On startup, `LegacySystemKeyspaceToNodes.convertToNodesFilesIfNecessary()` (`bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/LegacySystemKeyspaceToNodes.java:47-61`) checks if `nodes/local` file exists. If not, it:
  1. Unmaps the virtual views (`NodesSystemViews.unmapSystemKeyspaceTables()`)
  2. Reads all rows from the physical `system.peers` and `system.local` tables via CQL
  3. Migrates them to `nodes/peers` and `nodes/local` msgpack files via `Nodes` API
  4. Truncates the physical tables (leaving sstables on disk until compaction/cleanup)
  5. Re-maps the virtual views (`NodesSystemViews.mapSystemKeyspaceTables()`)
- **Write path for the legacy tables**: None. After migration, the physical tables are truncated and never written again. The Gossiper updates `nodes/` files directly via `Nodes.peers().update()` / `Nodes.local().update()`, not via CQL to `system.peers`/`system.local`.
- **Migration class**: `com.datastax.bdp.db.nodes.virtual.LegacySystemKeyspaceToNodes` (`bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/LegacySystemKeyspaceToNodes.java`).

**Evidence.**
- `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/LegacySystemKeyspaceToNodes.java:47-118` (migration logic)
- `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:384-390` (peer/local update API used by Gossiper)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1666-1694` (Gossiper updates `Nodes.local()`)

**Confidence.** HIGH

**Notes.** On a fresh DSE 6.9.25 install (no pre-6.0 upgrade), the `data/system/local-*/` and `data/system/peers-*/` directories are never created. The `nodes/` directory under `metadata_directory` (default `$DSE_HOME/data/metadata`) is the sole source of truth.

---

### Q25.03 — Writes through CQL

**Answer.**

**INSERT/UPDATE to `system.local` or `system.peers` through CQL on 6.9.25: REJECTED.**

- Because `NodesSystemViews.mapSystemKeyspaceTables()` remaps the `system` keyspace tables to the `system_views` virtual tables, any CQL write (`INSERT`, `UPDATE`, `DELETE`) targets the virtual table.
- `AbstractVirtualTable.apply()` throws `InvalidRequestException("Modification is not supported by table ...")` for any mutation.
- The validation in `ModificationStatement.validate()` allows virtual tables (no TTL, no conditions) but the execution path `executeInternalWithoutCondition()` → `mutation.applyAsync()` → `VirtualTable.apply()` throws the exception.
- **SELECT * FROM system.local** reads from the virtual table `system_views.local_node`, which pulls data from `Nodes.local().get()` (the `nodes/local` msgpack file), not from any sstable.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/db/virtual/AbstractVirtualTable.java:97-100` (apply throws exception)
- `bdp/dse-db/src/java/org/apache/cassandra/cql3/statements/ModificationStatement.java:529-530, 697-713` (virtual execution path)
- `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodesSystemViews.java:125-144` (remapping)

**Confidence.** HIGH

---

### Q25.04 — `peers_v2`

**Answer.**

**No `system.peers_v2` view or table exists in DSE 6.9.25.**

- Search of `bdp/dse-db/src` for `peers_v2` or `PeersV2` returns no results.
- Only `system.peers` (remapped to `system_views.peer_nodes`) and `system.local` (remapped to `system_views.local_node`) exist.
- HCD 1.2's `PeersV2Metadata` virtual view is a later addition (post-DSE 6.9) not present in this codebase.

**Which answer was wrong:**

- **A17 was correct** in stating that node identity lives only in `<metadata_directory>/nodes/` and DSE ignores `system.local`/`system.peers` sstables.
- **A21.02 was wrong** in saying they are real `LocalStrategy` tables written by the Gossiper. They are **virtual views** (remapped to `system_views` virtual tables) backed by the `nodes/` msgpack files. The Gossiper writes to `nodes/` via `Nodes.peers().update()` / `Nodes.local().update()`, not to `system.peers`/`system.local` sstables.

**Evidence.**
- `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodesSystemViews.java:125-144` (remapping)
- `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/Nodes.java:384-390` (Gossiper uses Nodes API)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:1666-1694` (Gossiper updates Nodes.local)

**Confidence.** HIGH