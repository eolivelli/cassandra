# Answers to Q50 — Lab round on DSE 6.9.26: TLS rollback checks

| | |
|---|---|
| Questionnaire | `Q50-tls-rollback-checks-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67c4e2e652588e40d7e888dbe4d78d288b8`) |
| Secondary version | HCD 2.0 build from `dse-to-cc5-integration` at commit `05d24b605284998b81201f936c7e99d7645ae28e` |
| Comparison baseline | n/a (lab run) |
| Collector | bob |
| Date | 2026-10-08 |
| Completeness | section 1 answered |

---

## Section 1 — Checks after a rollback with DSE's legacy TLS port on (A48 follow-up 5)

Steps run: 2026-10-08 (UTC).

### Step 1.1 — Destroy & Host Memory
- `lab 8009c3b`
- Destroy completed cleanly (`Lab destroyed.`).
- Host memory check: `MEMORY OK` (available 19288 MB >= 16384 MB).
- Tarball SHA-256: `c21d9df514520c7d6cd4bf66f7e330ece4ceccc6f1aa3e459d370332278077eb artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`.

### Step 1.2 — Fresh DSE 6.9.26 cluster deployment with internode_encryption: rack
- `01-e2e.txt`: `SUCCESS — DSE 6.9.26 deployed.`
- `Internode encryption: rack; enable_legacy_ssl_storage_port: unset`
- Memory check: `MEMORY OK` (available 6055 MB >= 2048 MB).
- Dataset loaded (`failed=0`).
- M1 preparation completed (`failed=0`): NodeSync reported not running on all nodes.
- Dataset verification passed (`failed=0`): all table counts match expected values, all counters verified.

### Step 1.3 — Disable NodeSync flags on replicated tables
- `03-alter-lab.txt`: Warnings paragraph on `lab.wide` view, followed by 9 rows with `{'enabled': 'false'}` and `(9 rows)`.
- `03b-alter-dse.txt`: Completed without error on 25 DSE system tables.

### Step 1.4 — Apply enable_legacy_ssl_storage_port: true
- `04-apply.txt`: `failed=0`.
- Report lines:
  - `dse-node-1.lab (dse): internode_encryption rack, enable_legacy_ssl_storage_port true, restarted (settings changed); sees every node UN`
  - `dse-node-2.lab (dse): internode_encryption rack, enable_legacy_ssl_storage_port true, restarted (settings changed); sees every node UN`
  - `dse-node-3.lab (dse): internode_encryption rack, enable_legacy_ssl_storage_port true, restarted (settings changed); sees every node UN`
- `04b-check-c0.txt`: `failed=0`. All nodes listening on `[7000, 7001]` and seeing 3 nodes `UN`.

### Step 1.5 — Baseline pre-upgrade full repair
- `base/repair-start.txt`: `2026-10-08 19:49:15`
- Full repair on `lab` (`-full -pr`) and `system_distributed` (`-full -pr system_distributed`) on nodes 1, 2, 3:
  - `repair-pr-n1.txt`: exit=0
  - `repair-sd-n1.txt`: exit=0
  - `repair-pr-n2.txt`: exit=0
  - `repair-sd-n2.txt`: exit=0
  - `repair-pr-n3.txt`: exit=0
  - `repair-sd-n3.txt`: exit=0
- Refusals check: none logged.

### Step 1.6 — Canary start and upgrade node 3 to HCD 2.0
- `05-canary-start.txt`: `failed=0`, `RESULT: GREEN`.
- `06-upgrade.txt`: `failed=0`, `Upgraded 1 node(s): ['dse-node-3.lab']`.
- Upgrade options carried: `storage_port 7000, ssl_storage_port 7001, internode_encryption rack, server_encryption_options keys carried: keystore, keystore_password, require_client_auth, require_endpoint_verification, store_type, truststore, truststore_password, DSE's enable_legacy_ssl_storage_port true not carried, legacy_ssl_storage_port_enabled false`.

### Step 1.7 — Mixed phase checks and canary mark
- `07-check-c1.txt`: `failed=0`. Node 3 (cc5) listening on `[7000, 7001]`, connected from 192.168.57.11 and 192.168.57.12 on 7001 and to 192.168.57.11:7000 and 192.168.57.12:7000.
- `07b-compatstatus.txt`: `192.168.57.11:7000` and `192.168.57.12:7000` at messaging version 11 (`pre-4.0 dialect`).
- `07c-canary.txt`: `marked q50b-rollback at 2026-10-08T19:56:36Z`. Totals: `writes=8152, reads=8152, write_failures=0, read_failures=0, wrong_reads=0`.

### Step 1.8 — Rollback of node 3 and ring status poll
- Rollback start: `2026-10-08 19:57:06` (`08-rollback-start.txt`)
- Rollback end: `2026-10-08 19:58:49` (`09a-rollback-end.txt`)
- Listening ports (`09b-n3-listen.txt`): node 3 listening on `192.168.57.13:7000` and `192.168.57.13:7001`.
- UN status poll (`10-un-poll.txt`):
  - `19:58:56 node1-sees=UN node2-sees=UN node3-sees=UN` (first poll, 7 seconds after rollback completion).

### Step 1.9 & Step 1.11 — Checks after rollback (checks a and checks b)

| Check | Run | Start Time (UTC) | Result Details | Refusal Lines | Verdict |
|---|---|---|---|---|---|
| 9a (repair) | a | 2026-10-08 20:00:00 | `repair-pr-n1: exit=2` (`Did not get replies from all endpoints.`), `repair-sd-n1: exit=0`, `repair-pr-n2: exit=0`, `repair-sd-n2: exit=0`, `repair-pr-n3: exit=2` (`Did not get replies from all endpoints.`), `repair-sd-n3: exit=0` | None logged | `FOUND: repair-exit-code` |
| 9b (nodesync) | a | 2026-10-08 20:00:27 | NodeSync service enabled and running on all 3 nodes, `(25 rows)` returned from `nodesync_status`, rows populated with `last_successful_validation` (outcome 0, `was_incremental: True`), NodeSync service disabled cleanly | None logged | (no refusal found) |
| 9c (roles) | a | 2026-10-08 20:02:25 | `CREATE ROLE` and `GRANT` executed without error, `LIST ALL PERMISSIONS` listed 3 SELECT permissions on each node (`roles-list-n1.txt:3`, `roles-list-n2.txt:3`, `roles-list-n3.txt:3`) | None logged | (no refusal found) |
| 11 (restarts) | r | 2026-10-08 20:02:45 | Node 1 restart at 20:02:45 (`exit=0`), seen 3 UN at 20:03:49 (64 s). Node 2 restart at 20:04:01 (`exit=0`), seen 3 UN at 20:05:05 (64 s). Node 3 restart at 20:05:11 (`exit=0`), seen 3 UN at 20:06:14 (63 s) | None logged | Completed cleanly |
| 11a (repair) | b | 2026-10-08 20:06:20 | `repair-pr-n1: exit=2` (`Endpoint not alive: /192.168.57.13` right after n3 restart), `repair-sd-n1: exit=0`, `repair-pr-n2: exit=0`, `repair-sd-n2: exit=0`, `repair-pr-n3: exit=0`, `repair-sd-n3: exit=0` | None logged | `FOUND: repair-exit-code` |
| 11b (nodesync) | b | 2026-10-08 20:07:00 | NodeSync service enabled and running on all 3 nodes, `(25 rows)` returned from `nodesync_status`, rows populated with `last_successful_validation`, NodeSync service disabled cleanly | None logged | (no refusal found) |
| 11c (roles) | b | 2026-10-08 20:12:54 | `CREATE ROLE` and `GRANT` executed without error, `LIST ALL PERMISSIONS` listed 3 SELECT permissions on each node (`roles-list-n1.txt:3`, `roles-list-n2.txt:3`, `roles-list-n3.txt:3`) | None logged | (no refusal found) |

### Verdicts
- `verdict a`: `FOUND: repair-exit-code`
- `verdict b`: `FOUND: repair-exit-code`

### Internode Connection Ports (`11-check-before.txt` vs `12-check-after.txt`)
- In `11-check-before.txt` (before remedy restarts):
  - Node 1 and Node 2 connected to each other on port 7000 (`storage_port`).
  - Node 1 and Node 3 had established connections on port 7001 (`ssl_storage_port`) as well as port 7000.
  - Node 2 and Node 3 had established connections on port 7001 (`ssl_storage_port`) as well as port 7000.
- In `12-check-after.txt` (after rolling restarts):
  - Every established internode connection across all node pairs (1-2, 1-3, 2-3) uses port 7000 (`storage_port`). No established connections remain on port 7001.

### Step 1.12 — Canary Report & Logs at Section End
- `14-canary-rollback.txt` (window since `q50b-rollback`):
  - `totals: writes=17478, reads=17478, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=4`
  - Per coordinator:
    - `dse-node-1.lab     dse  4.0.0.6926  up=True  schema d48df394-0314-3697-8b31-9d09ef79387b  writes=6132, reads=6134, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1`
    - `dse-node-2.lab     dse  4.0.0.6926  up=True  schema d48df394-0314-3697-8b31-9d09ef79387b  writes=6033, reads=6031, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1`
    - `dse-node-3.lab     dse  4.0.0.6926  up=True  schema d48df394-0314-3697-8b31-9d09ef79387b  writes=5313, reads=5313, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2`
- `15-m1-logs.txt`: `failed=0`, `handshake_errors=0` across all 3 nodes (`nodesync_legacy_errors=85` on node 1 during NodeSync validation test).
- `16-canary-stop.txt` (whole run):
  - `totals: writes=21868, reads=21868, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=5`
  - Clean-up: deleted 500 canary partitions, rows left: 0.
