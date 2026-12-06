# Q23 — Node metadata files follow-up (after A17)

### Q23.01 — `release_version` and `dse_version` in `nodes/local` and `nodes/peers`
HCD 1.2's fixture from DSE 6.8 stores `release_version = 4.0.0.6855`. Confirm from the writer
(`LocalInfo`/`NodeInfo` setters and the code that fills them) what 6.9.25 writes in
`release_version` (exact string for 6.9.25, including the 4th component) and in `dse_version`, and
which gossip states feed each for peers.

### Q23.02 — Token and address encodings in the msgpack files
Describe the byte encoding produced by the custom serializers (`SerHelper` module) for: `Token`
(Murmur3 long as varint bytes? raw 8 bytes? partitioner-tagged?), `InetAddress`/`InetAddressAndPort`
(4/16 raw bytes? with port?), `UUID` (16 raw bytes? two longs?), `ProductVersion.Version` (string),
`TruncationRecord` (fields and types), `Set<Workload>` (array of enum names). We need to know
whether CC4's deserializers (`TokenDeserializer`, `InetAddressAndPortDeserializer`,
`UUIDDeserializer`, `CassandraVersionDeserializer`) can read DSE 6.9 files unchanged.

### Q23.03 — Field name table, 6.9.25, exactly as serialized
One table per file with **every** `@JsonProperty` name (or field name Jackson uses) in the order of
declaration, its Java type, and whether it is written for the local record, for peer records, or
both. Include deprecated aliases still accepted on read (e.g. `rpc_address`, `workload`).

### Q23.04 — Sample dump (data, not code)
If a unit test or a small tool can write a `nodes/local` and `nodes/peers` for a fake 6.9.25 node,
attach the two files (binary msgpack) under `collect/answers/captures/nodes-6.9.25/`, plus their
JSON rendering. They become our test fixture for the CC5 importer.

### Q23.05 — `metadata_directory` default
The exact default path rule when `metadata_directory` is unset (relative to which data directory?
`$DSE_HOME/data/metadata`?), and whether packaged installs set it explicitly in `cassandra.yaml`.

### Q23.06 — Reconcile A23.01 with A14.01 (added after A23)
A23.01 says peers' `release_version` comes from gossip ordinal 15 and `dse_version` from a
`DSE_VERSION` state at ordinal 21, citing `org/apache/cassandra/gossip/GossipState.java`. A14.01 (read
from `gms/ApplicationState.java`) has `RELEASE_VERSION` at 5, `DISK_USAGE` at 21 and no `DSE_VERSION`
state. Does `gossip/GossipState.java` exist in `bdp/dse-db`? Which class actually fills
`NodeInfo.releaseVersion` and `NodeInfo.dseVersion` for a peer (cite `bdp/` file:line), and from
which gossip state or JSON key each value is taken? State which of A23.01 or A14.01 was wrong.
