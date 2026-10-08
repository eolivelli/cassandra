# Answers to Q48 — Lab round on DSE 6.9.26: two rollbacks with internode TLS

| | |
|---|---|
| Questionnaire | `Q48-tls-rollbacks-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67c4e2e652588e40d7e888dbe4d78d288b8`) |
| Secondary version | HCD 2.0 build from `dse-to-cc5-integration` at commit `05d24b605284998b81201f936c7e99d7645ae28e` |
| Comparison baseline | n/a (lab run) |
| Collector | bob |
| Date | 2026-10-08 |
| Completeness | section 1 answered |

---

## Section 1 — A rollback with DSE's legacy TLS port on (runbook §1 option (b))

Steps run: 2026-10-08 (UTC).

### Step 1.1 — Destroy & Host Memory
- `lab 8009c3b`
- Destroy ended cleanly (`Lab destroyed.`).
- Host memory check: `MEMORY OK` (available 22285 MB >= 16384 MB).
- Tarball SHA-256: `c21d9df514520c7d6cd4bf66f7e330ece4ceccc6f1aa3e459d370332278077eb artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`.

### Step 1.2 — Fresh DSE 6.9.26 cluster deployment with internode_encryption: rack
- `01-e2e.txt`: `SUCCESS — DSE 6.9.26 deployed.`
- `Internode encryption: rack; enable_legacy_ssl_storage_port: unset`
- Memory check: `MEMORY OK` (available 7592 MB >= 2048 MB).
- Dataset loaded (`failed=0`).
- M1 preparation completed (`failed=0`): NodeSync reported not running on all nodes.
- Dataset verification passed (`failed=0`): all table counts match expected values, all counters verified.

### Step 1.3 — Apply enable_legacy_ssl_storage_port: true
- `03-apply.txt`: `failed=0`.
- Report lines:
  - `dse-node-1.lab (dse): internode_encryption rack, enable_legacy_ssl_storage_port true, restarted (settings changed); sees every node UN`
  - `dse-node-2.lab (dse): internode_encryption rack, enable_legacy_ssl_storage_port true, restarted (settings changed); sees every node UN`
  - `dse-node-3.lab (dse): internode_encryption rack, enable_legacy_ssl_storage_port true, restarted (settings changed); sees every node UN`

### Step 1.4 — Post-apply check (c0)
- `04-check-c0.txt`: `failed=0`.
- Report lines:
  - `dse-node-1.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN; captures/q48-b/c0/tls-dse-node-1.lab.txt`
  - `dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN; captures/q48-b/c0/tls-dse-node-2.lab.txt`
  - `dse-node-3.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN; captures/q48-b/c0/tls-dse-node-3.lab.txt`

### Step 1.5 — Canary start & Upgrade node 3
- Canary started (`failed=0`, `RESULT: GREEN`).
- Node 3 upgraded (`failed=0`, `Upgraded 1 node(s): ['dse-node-3.lab']`).
- Preflight and after-upgrade canary gates both returned `RESULT: GREEN`.
- Settings carried verification:
  `dse-node-3.lab: storage_port 7000, ssl_storage_port 7001, internode_encryption rack, server_encryption_options keys carried: keystore, keystore_password, require_client_auth, require_endpoint_verification, store_type, truststore, truststore_password (passwords not shown), DSE's enable_legacy_ssl_storage_port true not carried, legacy_ssl_storage_port_enabled false`

### Step 1.6 — Mixed phase check (c1) & canary mark
- `06b-check-c1.txt`: `failed=0`.
- Report lines:
  - `dse-node-1.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN; captures/q48-b/c1/tls-dse-node-1.lab.txt`
  - `dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN; captures/q48-b/c1/tls-dse-node-2.lab.txt`
  - `dse-node-3.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000; captures/q48-b/c1/tls-dse-node-3.lab.txt`
- `06c-compatstatus.txt`:
  - `192.168.57.11:7000 11 (pre-4.0 dialect)`
  - `192.168.57.12:7000 11 (pre-4.0 dialect)`
- Canary mark `q48b-rollback`: `RESULT: RED: coordinator dse-node-3.lab was unavailable 1 time(s)`. `totals: writes=4107, reads=4107, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1`. Mark saved at `2026-10-08T15:02:10Z`.

### Step 1.7 — Rollback of node 3
- Rollback start: `2026-10-08 15:02:45` UTC (`07-rollback-start.txt`).
- Rollback end: `2026-10-08 15:04:30` UTC (`08a-rollback-end.txt`). Playbook `failed=0`.
- Node 3 listening ports (`08b-n3-listen.txt`):
  - `LISTEN 0 500 192.168.57.13:7001 0.0.0.0:*`
  - `LISTEN 0 500 192.168.57.13:7000 0.0.0.0:*`
- First UN poll line (`09-un-poll.txt`):
  - `15:04:52 node1-sees=UN node2-sees=UN node3-sees=UN` (all nodes reported `UN` immediately on first poll, 22 seconds after rollback playbook completed).

### Step 1.8 — Post-rollback verification & canary
- Inbound connections to node 3 (`10-n3-inbound.txt`):
  Both node 1 (192.168.57.11) and node 2 (192.168.57.12) are connected to node 3 on port `7001`:
  - `192.168.57.13:7001 <- 192.168.57.11:36141`
  - `192.168.57.13:7001 <- 192.168.57.12:39839`
  - `192.168.57.13:7001 <- 192.168.57.11:34295`
  - `192.168.57.13:7001 <- 192.168.57.11:38749`
  - `192.168.57.13:7001 <- 192.168.57.12:35165`
  - `192.168.57.13:7001 <- 192.168.57.12:42037`
- Check report (`11-check-rollback.txt`): `failed=0`.
  - `dse-node-1.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN; captures/q48-b/rollback/tls-dse-node-1.lab.txt`
  - `dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN; captures/q48-b/rollback/tls-dse-node-2.lab.txt`
  - `dse-node-3.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 3 node(s) UN; captures/q48-b/rollback/tls-dse-node-3.lab.txt`
- Dataset verification (`12-verify.txt`): passed (`failed=0`).
- Canary report since rollback mark (`13-canary-rollback.txt`):
  - `totals: writes=3529, reads=3529, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1`
  - `per coordinator (same window):`
    - `dse-node-1.lab     dse  4.0.0.6926         up=True  schema fcfcccda-9fa7-32a4-9fa9-408bb0b29b22  writes=1433, reads=1434, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0`
    - `dse-node-2.lab     dse  4.0.0.6926         up=True  schema fcfcccda-9fa7-32a4-9fa9-408bb0b29b22  writes=1434, reads=1434, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0`
    - `dse-node-3.lab     dse  4.0.0.6926         up=True  schema fcfcccda-9fa7-32a4-9fa9-408bb0b29b22  writes=662, reads=661, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1`
  - `RESULT: RED: coordinator dse-node-3.lab was unavailable 1 time(s)` (due to rollback restart downtime; zero read/write failures).
- M1 logs scan (`13b-m1-logs.txt`): `failed=0`, `handshake_errors=0` across all three nodes.
- Canary stop (`14-canary-stop.txt`): `failed=0`.
