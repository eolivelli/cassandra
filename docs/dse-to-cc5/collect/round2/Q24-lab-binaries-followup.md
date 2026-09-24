# Q24 — Lab binaries follow-up (after A18)

### Q24.01 — What the DDAC tarball contains
For the `:dse-db:distTar` output: does it contain `com.datastax.bdp.gms.DseState`,
`com.datastax.bdp.db.upgrade.ClusterVersionBarrier`, `com.datastax.bdp.db.nodes.*`,
`DseSimpleSnitch`, the `nodesync` service, `dse.yaml` loading and the `bin/dse` launcher, or only
`org.apache.cassandra.*` with a `bin/cassandra` launcher? List what a DDAC node publishes in gossip
(`DSE_GOSSIP_STATE` present or not, `NET_VERSION` value) and whether its messaging handshake is
identical to DSE's. This tells us whether a DDAC build is an acceptable stand-in for the lab.

### Q24.02 — Obtaining the exact released 6.9.25 tarball
The exact download URL pattern and file name for the DSE 6.9.25 tarball and its checksum file, and
the account type needed. If you can place the tarball (or its checksum) somewhere we can reach,
say where.

### Q24.03 — `MessageSerializerTest` at `OSS_3014`, what it proves
For the `OSS_3014` parameter: which assertions run (header fields only? payload bytes?), and whether
the `READS.SINGLE_READ` round trip at `OSS_3014` compares the deserialized `ReadCommand` with the
original (which fields).
