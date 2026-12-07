# Q25 — `system.local` / `system.peers`: physical tables or virtual views? (after A21)

A17 (read from `Nodes.java`) says node identity lives only in `<metadata_directory>/nodes/` and DSE
ignores `system.local`/`system.peers` sstables. A21.02 says they are real `LocalStrategy` tables
written by the Gossiper, and that `system.peers_v2` does not exist. HCD 1.2 (same lineage) exposes
`system.local` and `system.peers` as **virtual** views over the `nodes/` files. Settle it with code:

### Q25.01 — Registration
Where `system.local` and `system.peers` are registered in 6.9.25: as `TableMetadata` in
`SystemKeyspace.metadata()`/`tables()` (a physical table with a `ColumnFamilyStore` and sstables
under `data/system/local-<id>/`), or as `VirtualTable`s registered in a `VirtualKeyspaceRegistry`
(`NodesSystemViews.mapSystemKeyspaceTables`, `LocalNodeSystemView`, `PeersSystemView`). Cite the
`bdp/` file:line of the registration and of the class implementing reads.

### Q25.02 — What is on disk
On a running 6.9.25 node, does `data/system/` contain `local-<id>/` and `peers-<id>/` directories
with sstables that are written after startup (cite the write path if yes), or are those directories
absent / left over from an upgrade and never written? If DSE 6.0+ migrated pre-6.0 `system.local`
sstables into `nodes/`, name the migration class.

### Q25.03 — Writes through CQL
What happens on `INSERT`/`UPDATE` to `system.local` or `system.peers` through CQL on 6.9.25
(rejected as virtual? accepted and persisted where?). What `nodetool`/`cqlsh` reads
(`SELECT * FROM system.local`) — the `nodes/` data or an sstable?

### Q25.04 — `peers_v2`
Confirm whether any `system.peers_v2` view or table exists in 6.9.25 (A21 says no; HCD 1.2 has a
`PeersV2Metadata` virtual view).

State which of A17 or A21.02 was wrong.
