# Q01 — Identity, versions, build layout

Goal: pin down exactly which DSE we are talking about and every version number DSE exposes to
peers and clients. Everything downstream keys off these numbers.

### Q01.01 — Exact source inspected
Give the release tag, commit hash and date of the DSE 6.9 tree you are reading, and the same
for the DSE 6.8 tree if you use one. Give the DSE version string as printed by `dse -v` and the
Cassandra-compatible version string printed by `nodetool version` on that build.

### Q01.02 — Repository layout
List the top-level modules of the repository (directory name and one-line purpose), and say
which module contains the Cassandra fork (`org.apache.cassandra.*`) and which contains the DSE
layers (`com.datastax.bdp.*`). List the build tool and the Java version(s) DSE 6.9 runs on.

### Q01.03 — Third-party versions that touch the wire or disk
Report the versions of: Netty, LZ4, Snappy, zstd (if any), Guava, Jackson, snakeyaml,
the Java driver bundled for tools, and any crypto provider used for TDE. (Look at the build
files or the `lib/` directory of a built distribution.)

### Q01.04 — Version strings advertised to peers
For a DSE 6.9 node, give the exact string value of:
1. gossip `RELEASE_VERSION`,
2. `system.local.release_version`,
3. `system.local.dse_version` (and any other version-like column in `system.local`),
4. `system.peers.release_version` and `system.peers.dse_version` as written for a DSE peer,
5. the `SERVER_VERSION` value sent in the native protocol `SUPPORTED`/`STARTUP` exchange.
Say which class computes each value (name only).

### Q01.05 — Internode messaging version enum
Describe the enum that lists internode messaging versions (hint: `org.apache.cassandra.net.MessagingVersion`).
For every constant give: name, ordinal, the numeric value used on the wire in the handshake,
the numeric value used when it is an OSS version, whether it is marked as DSE or OSS, and
which one is "current" for 6.9. Give the same for 6.8 (also 6.8). Explain the `<< 8` (256)
encoding rule and where the constant 256 (or the shift) lives (class name only).

### Q01.06 — Value of gossip `NET_VERSION`
What exact string does a DSE 6.9 node publish as gossip `NET_VERSION`? (A decimal number? Which
one: the DSE value, the shifted value, or an OSS value?) Which class formats it? What does DSE do
when it reads a peer's `NET_VERSION` that it does not recognise (for example `110`, `13` or `12`)?

### Q01.07 — Native protocol versions
Confirm the list of native protocol versions DSE 6.9 accepts, with their byte values, and the
default/preferred one. Confirm whether `V5` is accepted as beta only (needs the beta flag).
Say what the server does when a client requests an unsupported version (exact error message text).

### Q01.08 — Storage-format version defaults
For DSE 6.9: the default sstable format written (big or trie), the version string written by
default for each format, the list of versions each format can read, and the system property or
config key that changes the written version, if any.

### Q01.09 — Ports and addresses
Default values and config keys for: storage port, SSL storage port, native transport port, JMX
port, and whether DSE 6.9 ever publishes a "port" inside gossip address values (e.g. `1.2.3.4:7000`).
Say whether DSE 6.9 can accept an internode connection on the plain storage port from a peer that
advertises an SSL storage port, and what happens when `server_encryption_options.internode_encryption`
is `all`/`dc`/`rack`/`none` with respect to which port is used.

### Q01.10 — Feature flags that change wire behaviour
List every system property or `cassandra.yaml`/`dse.yaml` key that changes internode message
formats, gossip contents or the handshake (for example anything selecting a messaging version,
disabling forwarding, enabling internode compression, "OSS compatibility" switches). For each:
key, default, effect in one sentence.
