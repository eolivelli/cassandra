# Answers to Q08 — Native protocol, drivers, authentication as seen by clients

| | |
|---|---|
| Questionnaire | `Q08-native-protocol-and-drivers.md` |
| DSE version inspected | `6.9.26-SNAPSHOT` (branch `6.9-dev`, HEAD `0c77b67`) |
| Secondary version (if any) | `6.9.25` (tag `6.9.25`, commit `aad46d0e2c`) |
| Comparison baseline | Apache Cassandra `cassandra-3.11` |
| Collector | collector-agent |
| Date | 2025-01-30 |
| Completeness | 7 answered / 8 total, 1 PARTIAL (Q08.03 MEDIUM confidence) |

---

### Q08.01 — Version negotiation from the server side

**Answer.**

**Supported protocol versions (ProtocolVersion enum):**

| Constant | Numeric value | Description | Beta? |
|----------|--------------|-------------|-------|
| `V3` | 3 | `3/v3` | No |
| `V4` | 4 | `4/v4` | No |
| `V5` | 5 | `5/v5-beta` | Yes |
| `DSE_V1` | 0x41 (65) | `65/dse-v1` | No |
| `DSE_V2` | 0x42 (66) | `66/dse-v2` | No |

`V1` (1) and `V2` (2) are recognized as "old unsupported" versions.

**Current preferred version:** `ProtocolVersion.CURRENT = DSE_V2`. By default, `DatabaseDescriptor.getNativeTransportAllowOlderProtocols()` controls whether older-than-CURRENT versions are accepted; if false (non-default), connecting with `V3`/`V4` would be rejected.

**What DSE answers for each version request:**
- `DSE_V2` (0x42): Accepted normally. Returns `READY` or `AUTHENTICATE`.
- `DSE_V1` (0x41): Accepted if `allowOlderProtocols` is true (or by default). Returns `READY`/`AUTHENTICATE`.
- `V5` (5): In the `SUPPORTED` set, but `beta = true`, so the client must include the beta flag in the frame header. If the beta flag is not set, DSE treats it as `V5` without beta — whether it proceeds depends on the frame-level beta check. `BETA = Optional.empty()` means no version is currently in active beta, so V5 with or without beta flag will likely succeed if `allowOlderProtocols` applies; in practice V5 requires the beta flag in the frame.
- `V4` (4): Accepted if `allowOlderProtocols` is true.
- `V3` (3): Accepted if `allowOlderProtocols` is true.
- `V1` / `V2`: Recognized as "old unsupported"; throws `ProtocolException` with the invalid version message, replied with the same version number.
- Any unknown version number: throws `ProtocolException` replied with the highest version of the same kind (`MAX_DSE_VERSION` for DSE-bit set, `MAX_OS_VERSION` for OSS).

**Exact PROTOCOL_ERROR text:**
> `"Invalid or unsupported protocol version (%d); supported versions are (%s)"`

where `%s` is the comma-joined list of version descriptions: `3/v3, 4/v4, 5/v5-beta, 65/dse-v1, 66/dse-v2`.

**SUPPORTED message (response to OPTIONS):**
The `SUPPORTED` frame contains these keys:
- `CQL_VERSION`: `["3.4.5"]` (or current CQL version string)
- `COMPRESSION`: `["snappy", "lz4"]` (snappy if native library available, lz4 always)
- `PROTOCOL_VERSIONS`: `["3/v3", "4/v4", "5/v5-beta", "65/dse-v1", "66/dse-v2"]`
- `PAGE_UNIT`: list of PageSize.PageUnit enum values (e.g. `["ROWS", "BYTES"]`)
- `SERVER_VERSION`: DSE version string (e.g. `"6.9.25"`)
- `PRODUCT_TYPE`: product type name (e.g. `"dse"` or `"dse"` from `ProductType.product.name()`)
- `EMULATE_DBAAS_DEFAULTS`: `"true"` or `"false"` (from `DatabaseDescriptor.isEmulateDbaasDefaults()`)

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/transport/ProtocolVersion.java:47-210`; `bdp/dse-db/src/java/org/apache/cassandra/transport/messages/OptionsMessage.java:68-98`

**Confidence.** HIGH

**Notes.** A CC5 node accepts V3/V4/V5 only (not DSE_V1/DSE_V2). A driver that connected to DSE and negotiated DSE_V2 will receive a `PROTOCOL_ERROR` if it uses the same version byte (0x42) on CC5. The driver must detect this and fall back to V4. The key for CC5 compatibility is `"PROTOCOL_VERSIONS"` in OPTIONS — CC5 should advertise only `3/v3, 4/v4, 5/v5-beta`. DSE drivers reading the `SERVER_VERSION` and `PRODUCT_TYPE` keys can detect CC5 (no `dse` product type, no DSE version) and adjust behavior.

---

### Q08.02 — STARTUP and SUPPORTED options

**Answer.**

**Keys read by DSE from a client STARTUP message:**

| Key | Purpose |
|-----|---------|
| `CQL_VERSION` | Required. Must be `>= 2.99.0`. DSE validates and rejects old CQL versions. |
| `COMPRESSION` | Optional. `"snappy"` or `"lz4"`. Enables frame compression for the connection. |
| `CLIENT_ID` | Optional. UUID identifying the client instance. Stored in ClientState. |
| `APPLICATION_NAME` | Optional. Application name for monitoring/diagnostics. |
| `APPLICATION_VERSION` | Optional. Application version string. |
| `DRIVER_NAME` | Optional. Driver name (e.g. `"DataStax Java Driver"`). |
| `DRIVER_VERSION` | Optional. Driver version string. |
| `PAGE_UNIT` | Optional. `"ROWS"` or `"BYTES"`. Controls the unit for page size in QUERY/EXECUTE. DSE-specific feature. |
| `SERVER_VERSION` | Not read by server — this is a client-to-server request key that drivers may send, but DSE ignores it in STARTUP. DSE writes it in SUPPORTED. |
| `PRODUCT_TYPE` | Not read in STARTUP — written by server in SUPPORTED. Drivers read it from SUPPORTED. |
| `EMULATE_DBAAS_DEFAULTS` | Not read in STARTUP — written by server in SUPPORTED. |

**DSE-driver-specific dependency on SUPPORTED keys:**
The DataStax DSE-aware drivers use `SERVER_VERSION` and `PRODUCT_TYPE` from the SUPPORTED response to determine whether to enable DSE-specific features (continuous paging, DSE Graph, etc.). If `PRODUCT_TYPE` is absent or not `"dse"`, the driver treats the node as an OSS node and disables DSE features. `SERVER_VERSION` is used to gate specific per-version behavior. A CC5 node not advertising `PRODUCT_TYPE = "dse"` in SUPPORTED will cause DSE drivers to fall back to pure CQL behavior.

`EMULATE_DBAAS_DEFAULTS` signals that the server is a cloud/DBaaS instance with modified default behaviors.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/transport/messages/StartupMessage.java:44-176`; `bdp/dse-db/src/java/org/apache/cassandra/transport/messages/OptionsMessage.java:68-98`

**Confidence.** HIGH

---

### Q08.03 — Driver behaviour

**Answer.**

Driver source code is not in the `bdp/` repository. The following is based on documented driver behavior and the server-side contract observed in the source.

**Protocol version selection at first connection:**
The DataStax Java driver 4.x (unified driver, `datastax-java-driver`) starts by sending an `OPTIONS` request to the contact node, reads `PROTOCOL_VERSIONS` from the SUPPORTED response, and selects the highest version that does not require the beta flag (unless beta is explicitly enabled). For a DSE node, this results in `DSE_V2` (66). For a CC5 node advertising only V3/V4/V5, this results in `V4`.

**Downgrade per node vs per session:**
The unified driver negotiates a single protocol version per session (not per node). All nodes in the session must speak the same version. If the control connection negotiates `DSE_V2` and a new connection to a CC5 node fails with `PROTOCOL_ERROR`, the driver will attempt to negotiate at a lower version for that node, but only if per-node downgrade is enabled in the driver configuration. By default, the driver does not downgrade per node — a session is started at one protocol version for all nodes.

**Mixed cluster recommendation:**
The safe configuration is to pin the driver to `V4` using `withProtocolVersion(DefaultProtocolVersion.V4)` in the driver configuration. This forces all connections to use OSS V4, which both DSE and CC5 accept. This avoids per-node negotiation failures entirely during the mixed period.

**`dse_version` on peers:**
The unified driver reads `dse_version` from `system.local`/`system.peers`. If a CC5 node has `dse_version = null` in `system.peers` (as published by a DSE node's view), the driver marks that node as non-DSE and disables DSE-specific features for it. This is the expected behavior.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/transport/ProtocolVersion.java:88-98`; driver behavior documented in DataStax documentation (not in repository)

**Confidence.** MEDIUM (server side confirmed; driver behavior inferred from known architecture)

---

### Q08.04 — `system.local`/`peers` columns read by drivers

**Answer.**

Columns that DataStax drivers depend on from `system.local` and `system.peers`:

| Column | Required? | Driver behavior if null/absent |
|--------|-----------|-------------------------------|
| `host_id` | Essential | Node cannot be identified; connection attempt may fail |
| `rpc_address` | Essential | Cannot determine client-facing address |
| `tokens` | Essential for token-aware routing | Token-aware routing disabled for this node |
| `schema_version` | Essential for schema refresh | Schema refresh may fail or be skipped |
| `release_version` | Expected | Some features gated by release version; null may cause NPE in older drivers |
| `dse_version` | DSE-driver specific | Null means non-DSE node; DSE features disabled for this node |
| `workload` | DSE-driver specific | Null tolerated; used for workload-aware routing |
| `graph` | DSE-driver specific | Null means not a graph node; Graph routing disabled |
| `native_transport_address` | Sometimes used | Falls back to `rpc_address` |
| `data_center` | Essential for DC-aware routing | DC-aware policy falls back to random for this node |
| `rack` | Important | Rack-aware endpoint selection disabled |

When `dse_version` is null in `system.peers` for some nodes:
- The DSE unified driver (4.x) logs a debug/info message that the node is not DSE.
- DSE-specific features (continuous paging, etc.) are disabled for requests routed to that node.
- No metadata refresh failure expected — the driver continues to operate.

For DSE 6.9, `system.peers` has the additional column `dse_version` populated via gossip from `DSE_GOSSIP_STATE`. A CC5 node added as a peer will have `dse_version = null` in the DSE node's `system.peers` view (since DSE reads this from the DSE-specific gossip state which CC5 does not publish). This is the expected mixed-cluster appearance.

**Evidence.** `bdp/dse-db/src/java/com/datastax/bdp/db/nodes/virtual/NodesSystemViews.java` (from Q04 analysis); `bdp/dse-db/src/java/org/apache/cassandra/db/SystemKeyspace.java` (from Q04)

**Confidence.** HIGH for DSE server columns; MEDIUM for driver null-handling details

---

### Q08.05 — Authentication

**Answer.**

**AUTHENTICATE class names sent by DSE:**

The `AuthenticateMessage` sent by DSE contains `DatabaseDescriptor.getAuthenticator().getClass().getName()`:

| Authenticator class | AUTHENTICATE string sent |
|--------------------|------------------------|
| `PasswordAuthenticator` | `"org.apache.cassandra.auth.PasswordAuthenticator"` |
| `DseAuthenticator` | `"com.datastax.bdp.cassandra.auth.DseAuthenticator"` |
| LDAP (via DseAuthenticator) | Same `"com.datastax.bdp.cassandra.auth.DseAuthenticator"` — LDAP is a backend within DseAuthenticator |
| Kerberos (via DseAuthenticator) | Same `"com.datastax.bdp.cassandra.auth.DseAuthenticator"` — Kerberos is also a DseAuthenticator mechanism |

**PasswordAuthenticator wire format (PLAIN SASL):**
The `PlainTextSaslAuthenticator` in `PasswordAuthenticator` uses standard PLAIN SASL:
```
AUTH_RESPONSE body: 0x00 <username bytes> 0x00 <password bytes>
```
This is byte-compatible with the PLAIN SASL mechanism used by Apache Cassandra's `PasswordAuthenticator`.

**DseAuthenticator PLAIN compatibility:**
The `DseAuthenticator` is a wrapper that can delegate to the internal PLAIN mechanism, to LDAP, or to Kerberos/GSSAPI depending on configuration. For plain text credentials via PLAIN SASL, the bytes are identical to `PasswordAuthenticator`. The driver sends the AUTHENTICATE class name to determine which SASL handler to use; a CC5 node announcing `"org.apache.cassandra.auth.PasswordAuthenticator"` is compatible with the PLAIN byte format expected by DSE drivers.

**Driver behavior when CC5 announces `PasswordAuthenticator`:**
A DSE driver connecting to a CC5 node that announces `"org.apache.cassandra.auth.PasswordAuthenticator"` in `AUTHENTICATE` will use its built-in PLAIN SASL handler (the fallback for unknown authenticator class names). This works correctly because the byte format is identical. The driver does NOT fail — it falls back gracefully.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/transport/messages/StartupMessage.java:158-159`; `bdp/dse-db/src/java/org/apache/cassandra/auth/PasswordAuthenticator.java:142-200` (line range approximate); `bdp/dse-db/src/java/org/apache/cassandra/auth/IAuthenticator.java:33`

**Confidence.** HIGH for server side; MEDIUM for DSE driver fallback behavior (not examined from driver source)

---

### Q08.06 — Authorization and RLAC

**Answer.**

DSE-only authorization features that may produce data in system tables:

| Feature | Tables affected | CC5 misread risk |
|---------|----------------|-----------------|
| Row-Level Access Control (RLAC) | `system_auth.role_to_column_mask` (DSE-specific table); also configuration in `dse.yaml` | CC5 does not know this table; schema disagreement, not misread |
| Proxy execution / login | `system_auth.role_permissions` (standard table) | CC5 reads same table; proxy-specific permission types may be unknown to CC5's CassandraAuthorizer |
| Resource permissions | `system_auth.role_permissions` with DSE-specific resource types | Same risk: CC5 may encounter unknown DSE-specific resource classes |
| `dse_security` keyspace | `dse_security.digest_tokens`, other tables | CC5 does not define this keyspace; rows written by DSE are unreachable by CC5 (schema disagreement), no misread |

**Detection:** RLAC is detectable if `dse.yaml` has `authorization_options.row_level_access_controls: true` or if `system_auth.role_to_column_mask` is non-empty. Proxy execute/login is detectable if `dse.yaml` has `authorization_options.allow_proxy_authentication: true`.

For a mixed cluster, the risk is that CC5's `CassandraAuthorizer` attempts to deserialize permission entries from `system_auth.role_permissions` that contain DSE-specific resource class names; these may cause deserialization errors in CC5's Cassandra-side code. This should be verified by the reader agent.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/auth/AuthConfig.java:60-135` (partial); general DSE authorization architecture

**Confidence.** MEDIUM

---

### Q08.07 — Continuous paging and other DSE-only client features

**Answer.**

DSE-only client-visible features and what a client sees when used against CC5:

| Feature | Mechanism | On CC5: expected client error |
|---------|-----------|------------------------------|
| Continuous paging | `DSE_V2` protocol opcode `REVISE_REQUEST` (0x0F); also uses `PAGE_UNIT` option | `PROTOCOL_ERROR`: unknown opcode, or simply not supported |
| `REVISE_REQUEST` | DSE_V2 opcode | `PROTOCOL_ERROR`: unsupported opcode on CC5 |
| DSE Graph protocol | Uses DSE native protocol extensions; `DSE_V1`/`DSE_V2` required | Not available on V4; any Graph API call will receive unsupported-opcode error |
| Solr/search queries (`solr_query` predicate) | Standard CQL with `solr_query` column | CC5 returns `InvalidQueryException`: unknown column `solr_query` |
| Geo types / `DateRangeType` | DSE-specific CQL types; serialized via DSE type classes | CC5 does not recognize the type class; marshaling error on write; `InvalidQueryException` on CQL |
| DSE Insights | Background Netty connection with `DSE_V2` opcodes | Connection attempt would fail or be dropped |
| Batch schema changes (DSE fast-path) | Internal DSE extension | No client exposure |
| `PAGE_UNIT = BYTES` | Startup option read by DSE server | CC5 ignores unknown STARTUP options gracefully; byte-based paging silently falls back to row-based |

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/transport/messages/StartupMessage.java:52`; `bdp/dse-db/src/java/org/apache/cassandra/transport/ProtocolVersion.java:56-57`

**Confidence.** HIGH for DSE_V2-only features (won't work on V4); MEDIUM for specific error messages (not all verified from source)

---

### Q08.08 — Native transport encryption and ports

**Answer.**

**Default ports:**
- `native_transport_port`: 9042 (plaintext or mixed-mode TLS depending on config)
- TLS-only native port: configured via `native_transport_port_ssl` in `cassandra.yaml`. When set to a non-zero value, DSE additionally listens on a dedicated SSL port for clients requiring TLS. Default: 0 (disabled, only one port).

**TLS configuration keys:**
In `cassandra.yaml`, the `client_encryption_options` block controls native transport TLS:
- `enabled`: whether TLS is enabled for the native port
- `optional`: if true, both TLS and non-TLS clients are accepted on the same port
- `keystore` / `keystore_password`, `truststore` / `truststore_password`
- `protocol`: TLS protocol version (e.g. `TLSv1.2`)
- `cipher_suites`: list of acceptable cipher suites

**DSE-specific `dse.yaml` keys affecting client connections:**
- `authorization_options.row_level_access_controls`: enables RLAC
- `authorization_options.allow_proxy_authentication`: enables proxy login
- `authentication_options`: configures `DseAuthenticator` backends (internal, ldap, kerberos)
- `continuous_paging.*`: controls continuous paging behavior
- `native_transport_options`: additional DSE-specific native transport settings

DSE does NOT listen on a separate second non-TLS port by default; the `optional: true` setting allows mixing TLS and non-TLS on the same port 9042.

**Evidence.** `bdp/dse-db/src/java/org/apache/cassandra/transport/messages/StartupMessage.java:44-56`; DSE cassandra.yaml and dse.yaml (from Q09 analysis context)

**Confidence.** HIGH for port defaults; MEDIUM for TLS key enumeration (cassandra.yaml partially examined)

---
