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


---

### Section 2 — The canaries; dse-node-5 and dse-node-6 upgraded; TLS and forwarding with dc2 partly upgraded (D=dc-2-dc2)

Step 1: `MEMORY OK` (available 10165 MB, minimum 2048).

Step 2 (three canaries started): all three `failed=0`;
- `"consistency LOCAL_QUORUM, table lab.canary, keys 500"`, `"conditional updates: 50 keys per lane, one round in 5, serial consistency LOCAL_SERIAL"`, `"RESULT: GREEN"`
- `"consistency QUORUM, table paxos_serial.canary, keys 500"`, `"conditional updates: 50 keys per lane, one round in 5, serial consistency SERIAL"`, `"RESULT: GREEN"`
- `"consistency EACH_QUORUM, table paxos_serial.canary, keys 500"`, `"conditional updates: 50 keys per lane, one round in 5, serial consistency SERIAL"`, `"RESULT: GREEN"`

Step 3 (Paxos before): `failed=0`; `PASS  C: 777 inserted through dse-node-4.lab(dse) (True)`; `PASS  C: 1000 committed through dse-node-4.lab(dse) (True)`; only dse-node-5.lab has a proposal (61 bytes, v1536) newer than its commit_at; `RESULT: 2 passed, 0 failure(s), 0 known issue(s)`.

Step 4 (upgrade dse-node-5 and dse-node-6): `failed=0`; `"Upgraded 2 node(s): ['dse-node-5.lab', 'dse-node-6.lab']"`; three `RESULT: GREEN`.

Step 5 (TLS evidence, dc2 partly upgraded): `failed=0`; six lines:
- `"dse-node-1.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7001 192.168.57.16:7001; captures/q51-dc-tls-mixed/tls-dse-node-1.lab.txt"`
- `"dse-node-2.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7001 192.168.57.16:7000 192.168.57.16:7001; captures/q51-dc-tls-mixed/tls-dse-node-2.lab.txt"`
- `"dse-node-3.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.15:7001 192.168.57.16:7001; captures/q51-dc-tls-mixed/tls-dse-node-3.lab.txt"`
- `"dse-node-4.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q51-dc-tls-mixed/tls-dse-node-4.lab.txt"`
- `"dse-node-5.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.16:7000; captures/q51-dc-tls-mixed/tls-dse-node-5.lab.txt"`
- `"dse-node-6.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q51-dc-tls-mixed/tls-dse-node-6.lab.txt"`

Step 6 (forwarding, dc): all recaps `failed=0`; `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`;
- node 5 FWD_FRM: `192.168.57.14 -> 192.168.57.15:7000  813 packet(s) with FWD_FRM`; `192.168.57.15 -> 192.168.57.14:7000  685 packet(s) with FWD_FRM`
- node 6 FWD_FRM: `192.168.57.14 -> 192.168.57.16:7000  814 packet(s) with FWD_FRM`; `192.168.57.16 -> 192.168.57.14:7000  866 packet(s) with FWD_FRM`

pcap files (kept until A51 reviewed):
- `q51-dc-fwd-dse-node-5.lab.pcap`: 6188653 bytes, sha256 `0f66f0fcd11871b10d5712d893f473fe99c2ab37c52af3903988ff5b2265bf2f`
- `q51-dc-fwd-dse-node-6.lab.pcap`: 8762796 bytes, sha256 `db51e3836043853d6a4c8985dd84b2d02972e2f217ad947bc31c0054ebf69610`

Step 7 (canaries since start, mark q51-open): three lines, `write_failures=0, read_failures=0, wrong_reads=0`, `cas_failures=0, cas_wrong=0`, RED only for dse-node-5 and dse-node-6 (1 time each — the upgrade); six OOM lines `node N: kernel OOM kills 0`.
- `local-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=15118, reads=15118, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2, cas_writes=3679, serial_reads=3778, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)`
- `quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=8193, reads=8193, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2, cas_writes=1998, serial_reads=2048, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)`
- `each-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=8237, reads=8237, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2, cas_writes=2009, serial_reads=2059, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)`

