# Q17 — Node metadata storage (`nodes/` files) — new topic

Background: HCD 1.2 (which shares lineage with DSE 6.8) stores node metadata in
`<metadata_directory>/nodes/local` and `nodes/peers` as msgpack files and exposes `system.local`,
`system.peers` and `system.peers_v2` as virtual tables. `main-5.0` reads the CC4 variant of those
files at first start (`CC4NodesFileReader`). A04.11 mentions `NodesSystemViews` in DSE, so DSE 6.9
probably does the same. We need the exact DSE 6.9 format, because an in-place upgrade starts CC5 on
a data directory whose node identity lives in those files, and a rollback starts DSE on them again.

### Q17.01 — Where and what
Config key and default for the metadata directory; file names; whether files are written atomically
(temp + rename); whether there are per-peer files or one `peers` file; any lock or version marker.

### Q17.02 — Format
Serialization library and format (msgpack via Jackson `MessagePackFactory`? JSON?), top-level
structure (a map per node? a list?), and the **complete field list** for the local record and for
a peer record: field name as serialized, type/encoding (e.g. `tokens` as list of byte arrays?
`host_id` as string or 16 bytes?), nullability, and which DSE-only fields exist (`dse_version`,
`workload`, `workloads`, `graph`, `server_id`, `native_transport_port`, `storage_port`,
`jmx_port`, …). Mark differences between 6.8 and 6.9 (also 6.8).

### Q17.03 — Read behaviour at startup
Numbered steps for how DSE 6.9 loads these files at startup: missing files (fresh node?), unknown
fields (ignored? `UnrecognizedPropertyException`?), missing fields (defaults?), a `release_version`
field containing `5.0.7.0`, a `tokens` field in a different encoding, a corrupt file. Which fields
are authoritative for the node's identity (host id, tokens, bootstrapped state, cluster name,
partitioner, schema version, truncation records) versus recomputed.

### Q17.04 — Write behaviour
When does DSE rewrite the local record and peer records (every gossip change? periodically? on
shutdown?), and what happens with peers that disappear.

### Q17.05 — Legacy `system.local`/`system.peers` sstables
Does DSE 6.9 still read Cassandra-style `system.local`/`system.peers` sstables in the data directory
(e.g. after an upgrade from DSE 5.1), and does it migrate them into the `nodes/` files? If a data
directory contains **both** (CC5 writes real `system.local`/`peers` sstables; DSE's old `nodes/`
files are untouched), which wins on a DSE restart (rollback case)?

### Q17.06 — Other DSE-local state outside system tables
Any other per-node state DSE keeps outside sstables and outside `nodes/` (e.g. `system_key`
files, lease state, insights local store, audit spool, NodeSync local checkpoints), with paths, so
our rollback and preflight know what to preserve.
