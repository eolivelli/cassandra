# Answers to Q51 — two data centers with internode TLS, the rollback's Paxos steps

| | |
|---|---|
| Questionnaire | `Q51-two-dc-tls-paxos-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `48749214c4f`, Q49's build |
| Comparison baseline | n/a (lab run) |
| Collector | Bob |
| Date | 2026-10-09 |
| Completeness | in progress |

---

### Section 0 — The build, the old cluster (D=0-build)

Step 1: `Lab destroyed.`; `0`; `MEMORY OK` (available 21367 MB, minimum 17408).

Step 2:
- `no code change since 48749214c4f`
- `e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1  …/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`
- `1`

---

### Section 1 — A fresh cluster with internode TLS (dc), the data set, the Paxos keyspaces, the preflight (D=dc-1-fresh)

Step 1: `Lab destroyed.`; `MEMORY OK` (available 22393 MB, minimum 17408); e2e contains `SUCCESS — DSE 6.9.26 deployed.`; recap: 7 host line(s), failed=0, unreachable=0; `1` (topology two-dc).

Step 2: `node 1 sees UN: 6`; `node 4 sees UN: 6`; six OOM lines `node N: kernel OOM kills 0`; `MEMORY OK` (available 10287 MB, minimum 2048); `server_encryption_options:` with `internode_encryption: dc`, `enable_legacy_ssl_storage_port: true`, `require_client_auth: true`, `require_endpoint_verification: true`, `node-keystore.p12`, `node-truststore.p12`; two LISTEN lines on `192.168.57.11:7001` and `192.168.57.11:7000`.

Step 3 (dataset, Paxos schema, m1-prepare, verify): all four recaps `failed=0`;
- `PASS  keyspace paxos_local replication ({'class': 'org.apache.cassandra.locator.NetworkTopologyStrategy', 'dc1': '3', 'dc2': '3'})`
- `PASS  keyspace paxos_serial replication ({'class': 'org.apache.cassandra.locator.NetworkTopologyStrategy', 'dc1': '3', 'dc2': '3'})`
- `RESULT: 2 passed, 0 failure(s), 0 known issue(s)`

24 count lines: `types_all` 300, `wide` 5000, `wide_by_v` 5000, `ttl_tomb` 147, `lwt` 100, `batched_a` 100, `batched_b` 100, `counters` 100, each through `.11`, `.14`, and ALL — as expected.

Step 4 (repair, preflight): both recaps `failed=0`; six repair lines as expected; six nodes `exit=0; Result: READY`; aggregate: `Reports read: 6, in 2 data centers` / `Result: READY`; `nodes with INTERNODE_TLS: 6` (warning, not blocking); INTERNODE_TLS line: `DSE's cassandra.yaml sets internode_encryption: dc … with enable_legacy_ssl_storage_port: true, as required (runbook section 1) … Section 3b, step 3 (internode TLS): carry the keys of server_encryption_options HCD 2.0 accepts and ssl_storage_port, leave legacy_ssl_storage_port_enabled false (see INTERNODE_TLS)`; other warnings: `AUTH_CONFIG_CHANGE`, `PROXY_GRANT` (as in Q49); no unexpected warnings; six OOM lines `node N: kernel OOM kills 0`.

Step 5 (TLS evidence, all nodes on DSE): `failed=0`; six lines:
- `"dse-node-1.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q51-dc-tls-dse/tls-dse-node-1.lab.txt"`
- `"dse-node-2.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q51-dc-tls-dse/tls-dse-node-2.lab.txt"`
- `"dse-node-3.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q51-dc-tls-dse/tls-dse-node-3.lab.txt"`
- `"dse-node-4.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q51-dc-tls-dse/tls-dse-node-4.lab.txt"`
- `"dse-node-5.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.16:7000; captures/q51-dc-tls-dse/tls-dse-node-5.lab.txt"`
- `"dse-node-6.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q51-dc-tls-dse/tls-dse-node-6.lab.txt"`

