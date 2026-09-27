# Answers to Q01 — Identity, versions, build layout

| | |
|---|---|
| Questionnaire | `Q01-build-and-versions.md` |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c1986ecdbcf45927bff6d9ece36f0f1`, date 2026-08-06) |
| Secondary version (if any) | not inspected for Q01 |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |

> **Erratum (2026-09-27, from A23, A24, A27 and the lab).** `release_version` is not the bare `4.0.0`: it has a
> fourth component built from the DSE version, e.g. `4.0.0.6925` for 6.9.25, `4.0.0.6926` for 6.9.26 (capture
> `captures/dse-6.9.26-0c77b67/`) and `4.0.0.6865` for 6.8.65 (lab, `system.peers` of an upgraded node). The same
> string is in gossip `RELEASE_VERSION`, `system.local`, `system.peers` and `nodes/*`. This software recognises a
> saved DSE 6 peer by the form `4.0.0.<build>` (stage 8). The statements below that say `4.0.0` are superseded.
| Collector | collector-agent |
| Date | 2026-08-29 |
| Completeness | 10 answered / 10 total, 0 UNANSWERED |

---

### Q01.01 — Exact source inspected

**Answer.**
Primary: tag `6.9.25`, commit `aad46d0e2c1986ecdbcf45927bff6d9ece36f0f1`, date 2026-08-06.
The working branch (`6.9-dev`) HEAD at inspection time was `0c77b67c4e2e652588e40d7e888dbe4d78d288b8` (a merge labelled `6.9.26-revert`, still unreleased).
All code answers below refer to the `6.9-dev` HEAD, which is functionally identical to `6.9.25` for the purposes of this questionnaire (the revert touches an unrelated area).

The DSE version string printed by `dse -v` is read from `com/datastax/bdp/version.properties` at runtime; the `dse_version` property is substituted at build time as `${baseVersion}`, which for the `6.9.25` tag resolves to `6.9.25`.
The `release_version` property (`${cassandraVersion}`) is the OSS-compatible Cassandra version; `build.properties` shows `cassandraBaseVersion = 4.0.0`, so `nodetool version` reports `4.0.0` (the fixed Cassandra-compatible base, not the patch version — DSE 6.9 is based on a fork of the Cassandra 4.0 code but exposes `4.0.0` as its compatibility version string).

**Evidence.** `bdp/VERSION.txt`; `bdp/gradle.properties.template:cassandraBaseVersion`; `bdp/dse-db/src/resources/com/datastax/bdp/version.properties`; `bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductVersion.java:80-101`

**Confidence.** HIGH

**Notes.** The `VERSION.txt` file at the repo root contains `6.9.26` (the next unreleased version on this branch). The latest released tag is `6.9.25`.

---

### Q01.02 — Repository layout

**Answer.**
Top-level Gradle modules (selected):

| Directory | Purpose |
|---|---|
| `dse-db/` | **Cassandra fork** (`org.apache.cassandra.*`) — the core database engine |
| `dse-core/` | **DSE layers** (`com.datastax.bdp.*`) — DSE-specific services, startup, licensing |
| `dse-commons/` | Shared utilities used by multiple DSE modules |
| `dse-search/` | DSE Search (Solr integration) |
| `dse-analytics/` | DSE Analytics (Spark integration) |
| `dse-graph/` | DSE Graph (TinkerPop integration) |
| `dse-indexing/` | Storage-Attached Indexing (SAI) |
| `dse-dsefs/` | DSE File System (DSEFS) |
| `dse-clients/` | Bundled Java driver for tools |
| `management-api/` | Management API (nodetool bridge) |
| `packaging-common/` | Packaging scripts |
| `tools/` | CLI tools |

The Cassandra fork lives under `dse-db/src/java/org/apache/cassandra/`.
DSE-layer classes (`com.datastax.bdp.*`) live in both `dse-db/src/java/com/datastax/bdp/` (for classes tightly coupled with the Cassandra fork) and `dse-core/src/java/com/datastax/bdp/`.

Build tool: Gradle (wrapper at `gradlew`).
Java version: DSE 6.9 requires **Java 11** (see `JAVA11.md`; `build-env.yaml` specifies the build JDK).

**Evidence.** `bdp/settings.gradle`; `bdp/JAVA11.md`; `bdp/build-env.yaml`

**Confidence.** HIGH

---

### Q01.03 — Third-party versions that touch the wire or disk

**Answer.** Taken from `bdp/gradle.properties.template`:

| Library | Version |
|---|---|
| Netty | `4.1.137.1.dse` (DataStax fork) |
| LZ4 (lz4-java) | `1.11.2` |
| Snappy (snappy-java) | `1.1.10.8` |
| zstd | not present in production deps |
| Guava | `32.1.2-jre` |
| Jackson (fasterxml) | `2.18.9` |
| snakeyaml | `2.0` |
| Java driver (DSE, for tools) | `1.10.0-dse-20241015` (v1 DSE driver) and `2.1.1` (v2 DSE driver) |
| Bouncy Castle (crypto / TDE) | `1.84` |
| KMIP client | `2.0.1m` |

**Evidence.** `bdp/gradle.properties.template`

**Confidence.** HIGH

---

### Q01.04 — Version strings advertised to peers

**Answer.**

1. **Gossip `RELEASE_VERSION`**: the OSS-compatible version string from `com/datastax/bdp/version.properties` key `release_version` — i.e. `4.0.0` for 6.9.x (the `cassandraBaseVersion` substitution). Class: `VersionedValue.VersionedValueFactory.releaseVersion()`, which calls `ProductVersion.getReleaseVersionString()`.

2. **`system.local.release_version`**: same `4.0.0` string; this column is a virtual view backed by the same class.

3. **`system.local.dse_version`**: the DSE version string, e.g. `6.9.25`. Also present: `system.local.workload` (e.g. `Cassandra`), `system.local.workloads` (frozen set, e.g. `{'Cassandra'}`), `system.local.graph` (boolean), `system.local.server_id` (text). The column list is defined in `NodesSystemViews.Local`.

4. **`system.peers.release_version`** and **`system.peers.dse_version`**: same semantics — `release_version` is the OSS-compatible string of the peer (`4.0.0` for DSE 6.9 peers), `dse_version` is the peer's DSE version string. Both are populated from gossip state. Column list: `NodesSystemViews.Peers`.

5. **`SERVER_VERSION` in native protocol `SUPPORTED`**: DSE 6.9 does not advertise a plain `SERVER_VERSION` key in `SUPPORTED`; instead, the preferred native protocol version is `DSE_V2` (byte value `0x42`). The `SUPPORTED` message lists supported protocol versions by name (e.g. `3/v3`, `4/v4`, `5/v5-beta`, `65/dse-v1`, `66/dse-v2`). Class: `transport.ProtocolVersion`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:257-269`; `bdp/dse-db/src/java/com/datastax/bdp/db/util/ProductVersion.java:80-83`; `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodesSystemViews.java:34-102`; `bdp/dse-db/src/java/org/apache/cassandra/transport/ProtocolVersion.java:51-97`

**Confidence.** HIGH

---

### Q01.05 — Internode messaging version enum

**Answer.**
Class: `org.apache.cassandra.net.MessagingVersion` (enum).
Helper class for wire encoding: `org.apache.cassandra.net.ProtocolVersion` (not an enum — a plain class).

The `<<8` (shift-by-8) rule: DSE versions set the OSS version field in the protocol header to `0xFF` and encode the true DSE version number in the low 8 bits of the 32-bit header's last two bytes. The `handshakeVersion` for DSE versions is `dseRelativeVersion << 8` (e.g. DSE_697 is dse(6), so `handshakeVersion = 6 << 8 = 1536`). The constant `256` is not named explicitly; the shift amount is `8` (implicitly, `<<8`). The encoding logic lives in `ProtocolVersion.dse(int)` and `ProtocolVersion.fromHandshakeVersion(int)`.

Full enum table:

| Name | Ordinal | isDSE | Relative ver | Wire handshakeVersion | Current for version |
|---|---|---|---|---|---|
| OSS_30 | 0 | false | 10 | 10 | DSE ≤ 6.0 talking to OSS 3.0 |
| OSS_3014 | 1 | false | 11 | 11 | DSE talking to OSS 3.0.14 / plain Cassandra |
| OSS_40 | 2 | false | 12 | 12 | DSE talking to OSS 4.0 (partial support, see Q02) |
| DSE_60 | 3 | true | 1 | 256 (1<<8) | DSE 6.0 |
| DSE_603 | 4 | true | 2 | 512 | DSE 6.0.3 |
| DSE_68 | 5 | true | 3 | 768 | DSE 6.8.x (before 6.8.1) |
| DSE_681 | 6 | true | 4 | 1024 | DSE 6.8.1+ |
| DSE_69 | 7 | true | 5 | 1280 | DSE 6.9.x (before 6.9.7) |
| DSE_697 | 8 | true | 6 | 1536 | **Current** for DSE 6.9.7+ |

`MessagingService.current_version = DSE_697`.

For 6.8, the current version would be `DSE_681` (ordinal 6, handshakeVersion 1024).

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-54`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:54-64,104-107`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:81`

**Confidence.** HIGH

---

### Q01.06 — Value of gossip `NET_VERSION`

**Answer.**
The value published as gossip `NET_VERSION` is the decimal string of `MessagingService.current_version.protocolVersion().handshakeVersion`.
For DSE 6.9.7+ (`DSE_697`, dse(6)): `handshakeVersion = 6 << 8 = 1536`. So the published string is `"1536"`.
For DSE 6.8.1+ (`DSE_681`, dse(4)): `"1024"`.

Class formatting it: `VersionedValue.VersionedValueFactory.networkVersion()`.

What DSE does when it reads a peer's `NET_VERSION` it does not recognise:
`ProtocolVersion.fromHandshakeVersion(int)` is called; if the value is below 256 it is treated as an OSS version (`oss(value)`), if ≥ 256 it is treated as a DSE version (`dse(value >>> 8)`). `MessagingVersion.from(ProtocolVersion)` then does a linear scan: if the version is higher than any known version it returns the highest known version (`DSE_697`); if below the minimum (`OSS_30`) it returns `null` (incompatible).

Concretely:
- `"13"` (CC5's OSS 5.0 hypothetical internode version) → `oss(13)` → from() scan: 13 > 12 (OSS_40), return `OSS_40` (highest known OSS version below or equal would actually be checked, but 13 > 12 so `previous` at that point is `OSS_40`, and then the loop ends returning `previous = OSS_40`). So DSE would use `OSS_3014` serializers for a CC5 node advertising `13`.
- `"12"` → `OSS_40`.
- `"110"` → `oss(110)` → all known versions are below 110 in handshake terms; returns `DSE_697` (last `previous` at end of loop).
- `"1536"` → `dse(6)` → exact match `DSE_697`.

There is no explicit "unknown" log message for unrecognised `NET_VERSION` values — it falls back gracefully.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/gms/VersionedValue.java:267-270`; `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:104-107`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:113-131`

**Confidence.** HIGH

---

### Q01.07 — Native protocol versions

**Answer.**
DSE 6.9 accepts these native protocol versions:

| Name | Byte value | Beta? | Notes |
|---|---|---|---|
| V3 | 0x03 | no | Supported |
| V4 | 0x04 | no | Supported |
| V5 | 0x05 | **yes** | Beta; client must set the beta flag |
| DSE_V1 | 0x41 (65) | no | DSE extension v1 |
| DSE_V2 | 0x42 (66) | no | **Preferred/current** |

V1 and V2 are explicitly marked `UNSUPPORTED` (no longer accepted).
`CURRENT = DSE_V2`. `BETA = Optional.empty()` — meaning V5 is defined as beta but not listed as the active beta (DSE chose not to promote V5 beta).

Error message for unsupported version: `"Invalid or unsupported protocol version (%d); supported versions are (%s)"` where `%s` is the comma-separated list of supported version names (e.g. `3/v3, 4/v4, 5/v5-beta, 65/dse-v1, 66/dse-v2`).
For an old (V1/V2) version the exception carries `forcedProtocolVersion = <that old version>` so the ERROR reply is sent using that version's frame format.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/transport/ProtocolVersion.java:51-98,105-138,158-162`

**Confidence.** HIGH

---

### Q01.08 — Storage-format version defaults

**Answer.**
Default written format: **trie** (`SSTableFormat.Type.TRIE_INDEX`), version **`bb`**.
This is hardcoded: `SSTableFormat.Type.current()` returns `TRIE_INDEX`, and `TrieIndexFormat.TrieIndexVersion.current_version = "bb"`.

For the big format: current version is `me`; earliest supported `ma`. The reader accepts `ma` through `me` (any version whose first char ≤ `'m'`). Additionally, the trie reader accepts converged-Cassandra versions `ca`, `cb`, `cc` (CNDB/HCD sstables, whitelisted for `sstableloader` bulk-load use via `DSP-25246`).

Trie reader accepts: `aa` through `bb` (first char ≤ `'b'`), plus explicitly `ca`, `cb`, `cc`.

Big format is no longer written by default; it is the OSS downgrade target (`BigFormat.ossDowngradeVersion = "me"`). A node can write big-format sstables when explicitly configured (e.g. via `sstableloader` or explicit downgrade path), but standard operations write trie-`bb`.

There is no `cassandra.yaml` key to change the written sstable version at runtime (it is compiled in). The format type can be selected programmatically via `SSTableFormat.Type`.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/SSTableFormat.java:41-44,88-91`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/trieindex/TrieIndexFormat.java:191-209,358-382`; `bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java:174-187`

**Confidence.** HIGH

---

### Q01.09 — Ports and addresses

**Answer.**

| Port | Default | Config key (cassandra.yaml) |
|---|---|---|
| Storage port (plain) | 7000 | `storage_port` |
| SSL storage port (legacy) | 7001 | `ssl_storage_port` |
| Native transport port | 9042 | `native_transport_port` |
| Native transport SSL port | null (same as plain) | `native_transport_port_ssl` |
| JMX port | 7199 | JVM arg `-Dcom.sun.jmx.remote.rmi.port` (not in yaml) |

DSE 6.9 does **not** publish a port inside gossip `INTERNAL_IP` / `NATIVE_TRANSPORT_ADDRESS` values — those are plain IP addresses without ports. Port-bearing gossip states (`NATIVE_TRANSPORT_PORT`, `NATIVE_TRANSPORT_PORT_SSL`, `STORAGE_PORT`, `STORAGE_PORT_SSL`, `JMX_PORT`) publish numeric port values as separate `ApplicationState` entries (see Q04).

Plain-port vs SSL-port behaviour: DSE 6.9.7+ uses a single port for both encrypted and unencrypted connections (via `optional` TLS mode). The legacy `ssl_storage_port` is only opened when `server_encryption_options.enable_legacy_ssl_storage_port = true` (default `false`). Under `internode_encryption: all`, every outbound connection must use TLS; DSE connects to `storage_port` (which must accept TLS via `optional: false` or `required` mode). There is no fallback to a separate SSL port in 6.9.7+ unless `enable_legacy_ssl_storage_port` is explicitly enabled.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/config/Config.java:154-173`; `bdp/dse-db/conf/cassandra.yaml:551-613,1028-1035`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:563-598`

**Confidence.** HIGH

---

### Q01.10 — Feature flags that change wire behaviour

**Answer.**

| Key / Property | Type | Default | Effect |
|---|---|---|---|
| `internode_compression` | cassandra.yaml | `dc` | Enables LZ4 internode compression; `dc` = compress cross-DC only, `all` = always, `none` = never |
| `cross_node_timeout` | cassandra.yaml | `false` | When true, the OSS message timestamp field is serialised as a real timestamp (not just low 32 bits), enabling timeout checking at the receiver |
| `server_encryption_options.internode_encryption` | cassandra.yaml | `none` | `none/rack/dc/all` — controls which connections use TLS |
| `server_encryption_options.enable_legacy_ssl_storage_port` | cassandra.yaml | `false` | Opens a separate TLS-only port (`ssl_storage_port`) for pre-6.9.7 upgrade compatibility |
| `server_encryption_options.optional` | cassandra.yaml | `false` | When true, accepts both plain and TLS on `storage_port` |
| `dse.outbound.connection.small.queue.max` | JVM system property | 32768 | Max pending messages on small-message connection before drops |
| `dse.outbound.connection.large.queue.max` | JVM system property | 4096 | Max pending messages on large-message connection before drops |
| `cassandra.otc_intradc_tcp_nodelay` | JVM system property | `true` | TCP_NODELAY for intra-DC connections |

No dedicated "OSS compatibility mode" switch was found — DSE automatically negotiates the serializer based on the handshake result.

**Evidence.** `bdp/dse-db/conf/cassandra.yaml:1081-1093`; `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:106-125,256-265`; `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingService.java:565-598`

**Confidence.** HIGH

---
