# Q08 — Native protocol, drivers, authentication as seen by clients

Goal: keep applications connected through the mixed period. CC5 speaks native protocol v3/v4/v5
and rejects DSE_V1/DSE_V2; drivers must renegotiate cleanly.

Hints: `org.apache.cassandra.transport.*`, `ProtocolVersion`, `messages.StartupMessage`,
`messages.OptionsMessage`, `com.datastax.bdp.transport.*`, `com.datastax.bdp.cassandra.auth.*`.

### Q08.01 — Version negotiation from the server side
When a client sends a `STARTUP`/`OPTIONS` with `DSE_V2`, `DSE_V1`, `V5`, `V4`: what DSE answers.
When a client sends an unsupported version: the exact `PROTOCOL_ERROR` text. Whether DSE advertises
its supported versions anywhere (SUPPORTED options keys and values).

### Q08.02 — STARTUP and SUPPORTED options
Every option key DSE reads in `STARTUP` and every key/value it returns in `SUPPORTED`, with meaning
and default. Which of them the DSE drivers depend on (`PRODUCT_TYPE`, `SERVER_VERSION`,
`EMULATE_DBAAS_DEFAULTS`, `PAGE_UNIT`, continuous paging keys).

### Q08.03 — Driver behaviour (from the driver code or docs bundled in the repository)
For the DataStax Java driver 4.x (unified) and the legacy DSE drivers if bundled: how the driver
chooses the protocol version at first connection, whether it downgrades per node or per session,
and what happens when the control connection is on a DSE node using `DSE_V2` and a new connection
goes to a CC5 node that only accepts `V4`. Recommend the driver setting that pins `V4`.

### Q08.04 — `system.local`/`peers` columns read by drivers
Which columns drivers require to be non-null (`dse_version`, `workload`, `graph`, `rpc_address`,
`native_transport_address`, `host_id`, `tokens`, `schema_version`, `release_version`) and what the
driver does if `dse_version` is null on some peers (metadata refresh failures? logging?).

### Q08.05 — Authentication
SASL mechanisms and the exact `AUTHENTICATE` class name string DSE sends for the internal scheme,
for LDAP and for Kerberos; what the DSE driver sends in `AUTH_RESPONSE` for the internal scheme
(is it byte-compatible with `PasswordAuthenticator`'s `PLAIN` exchange?); whether a CC5 node
announcing `org.apache.cassandra.auth.PasswordAuthenticator` makes the DSE driver fail or fall back.

### Q08.06 — Authorization and RLAC
Row-level access control, proxy execution/login, and any other DSE authorization feature that leaves
data in `system_auth` or `dse_security` that `CassandraAuthorizer` would misread; how to detect
they are in use.

### Q08.07 — Continuous paging and other DSE-only client features
List the DSE-only client-visible features (continuous paging, `REVISE_REQUEST`, insights, DSE Graph
endpoints, search CQL syntax like `solr_query`, geo types, `DateRangeType`) and, for each, what a
client sees when it uses it against a CC5 node (error text).

### Q08.08 — Native transport encryption and ports
Defaults for native transport TLS, whether DSE listens on a second (non-TLS) native port, and any
`dse.yaml` key affecting client connections.
