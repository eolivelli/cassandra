# DSE 6.8.65 node metadata files from the lab (three-node cluster, `dc1`, racks 1–3)

Taken from the first node of the lab's DSE 6.8.65 cluster (not from the collector). `nodes-local.msgpack`
is a 29-key map with the same keys as the 6.9.26 file; `nodes-peers.msgpack` is a **msgpack array of
two 20-key maps** (`92 de 00 14 …`), one per peer, with keys: `peer` (4-byte address), `rack`, `tokens`
(bin8 each), `graph`, `workloads`, `workload`, `host_id` ([msb, lsb]), `data_center`, `release_version`,
`schema_version`, `native_transport_address` (4-byte), `native_transport_port`, `native_transport_port_ssl`,
`storage_port`, `storage_port_ssl`, `jmx_port`, `dse_version`, `server_id`, `preferred_ip` (nil), `rpc_address`.
Used by the reader probe described in `plan/implementation-plan.md` §6.16.
