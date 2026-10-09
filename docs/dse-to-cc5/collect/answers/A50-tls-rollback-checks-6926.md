# Answers to Q50 — Lab round on DSE 6.9.26: TLS rollback checks

| | |
|---|---|
| Questionnaire | `Q50-tls-rollback-checks-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67c4e2e652588e40d7e888dbe4d78d288b8`) |
| Secondary version | HCD 2.0 build from `dse-to-cc5-integration` at commit `05d24b605284998b81201f936c7e99d7645ae28e` |
| Comparison baseline | n/a (lab run) |
| Collector | bob |
| Date | 2026-10-08 |
| Completeness | sections 1, 2 answered (all sections) |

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

---

## Section 2 — A44's rollback again: no legacy TLS port, node 3 the only upgraded node (A48 follow-up 6)

Steps run: 2026-10-08 (UTC).

### Step 2.1 — Destroy & Host Memory
- `lab 8009c3b`
- Destroy completed cleanly (`Lab destroyed.`).
- Host memory check: `MEMORY OK` (available 20884 MB >= 16384 MB).

### Step 2.2 — Fresh DSE 6.9.26 cluster deployment with internode_encryption: rack
- `01-e2e.txt`: `SUCCESS — DSE 6.9.26 deployed.`
- `Internode encryption: rack; enable_legacy_ssl_storage_port: unset`

### Step 2.3 — Dataset, M1-Prepare, Verify, Post-deploy TLS Check (c0)
- Memory check: `MEMORY OK` (available 6958 MB >= 2048 MB).
- `02-dataset.txt`: `failed=0`.
- `02-m1-prepare.txt`: `failed=0`, NodeSync disabled across all nodes.
- `02-verify.txt`: `failed=0`, all table counts match expected values, all counters verified.
- `03-check-c0.txt`: `failed=0`.
  - Report lines:
    - `dse-node-1.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q50-nob/c0/tls-dse-node-1.lab.txt`
    - `dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q50-nob/c0/tls-dse-node-2.lab.txt`
    - `dse-node-3.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q50-nob/c0/tls-dse-node-3.lab.txt`

### Step 2.4 — Canary Start and Upgrade Node 3 to HCD 2.0
- `05-canary-start.txt`: `failed=0`, `RESULT: GREEN`.
- `06-upgrade-n3.txt`: `failed=0`, `Upgraded 1 node(s): ['dse-node-3.lab']`.
- Carried options: `storage_port 7000, ssl_storage_port 7001, internode_encryption rack, server_encryption_options keys carried: keystore, keystore_password, require_client_auth, require_endpoint_verification, store_type, truststore, truststore_password, DSE's enable_legacy_ssl_storage_port false not carried, legacy_ssl_storage_port_enabled false`.

### Step 2.5 — Mixed Phase Checks and Canary Mark (W0)
- `07-check-c1.txt`: `failed=0`.
  - Report lines:
    - `dse-node-1.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q50-nob/c1/tls-dse-node-1.lab.txt`
    - `dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q50-nob/c1/tls-dse-node-2.lab.txt`
    - `dse-node-3.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000; captures/q50-nob/c1/tls-dse-node-3.lab.txt`
- `07b-compatstatus.txt`: `192.168.57.11:7000` and `192.168.57.12:7000` at messaging version 11 (`pre-4.0 dialect`).
- `07c-canary-w0.txt`: `marked q50n-w1 at 2026-10-08T20:35:45Z`. Totals: `writes=4219, reads=4219, write_failures=0, read_failures=0, wrong_reads=0`.

### Step 2.6 — Background Poll, Rollback of Node 3, and T1
- Background poll PID saved in `10-poll-pid.txt`.
- Rollback start: `2026-10-08 20:36:12` (`11-rollback-start.txt`)
- Rollback end: `2026-10-08 20:37:58` (`12a-rollback-end.txt`)
- T1 (disable binary on node 3): executed at `2026-10-08 20:38:03` (`13-t1.txt`), returned `not running`.
- Listening ports (`13b-n3-listen.txt`): node 3 listening on `192.168.57.13:7000` only, no socket on 7001.

### Step 2.7 — Gossip Samples of Node 3 from Nodes 1 and 2
Samples collected from nodes 1 and 2 at +60s, +120s, +300s after rollback end:
- In `14-gossip-n1.txt`:
  - `+60s` (20:39:01): `generation:1791491836`, `heartbeat:0`, `STATUS:8:hibernate,true`, `NET_VERSION:3:1536`, `TOKENS: not present`.
  - `+120s` (20:40:01): `generation:1791491836`, `heartbeat:0`, `STATUS:8:hibernate,true`, `NET_VERSION:3:1536`, `TOKENS: not present`.
  - `+300s` (20:44:42): `generation:1791491836`, `heartbeat:0`, `STATUS:8:hibernate,true`, `NET_VERSION:3:1536`, `TOKENS: not present`.
- In `14-gossip-n2.txt`:
  - `+60s` (20:39:03): `generation:1791491836`, `heartbeat:0`, `STATUS:8:hibernate,true`, `NET_VERSION:3:1536`, `TOKENS: not present`.
  - `+120s` (20:40:03): `generation:1791491836`, `heartbeat:0`, `STATUS:8:hibernate,true`, `NET_VERSION:3:1536`, `TOKENS: not present`.
  - `+300s` (20:44:45): `generation:1791491836`, `heartbeat:0`, `STATUS:8:hibernate,true`, `NET_VERSION:3:1536`, `TOKENS: not present`.

### Step 2.8 — Decision at 5 Minutes & Canary W1
- Decision outcome (`15-case.txt`): `20:45:15 node1-sees=DN node2-sees=DN CASE A`.
- Established connections at decision (`at-decision/fail-n*-conn.txt`):
  - Node 1 and Node 2: established bidirectional connections on port 7000.
  - Node 3: established outbound connections to node 1:7000 (`192.168.57.13:33205 -> 192.168.57.11:7000`) and node 2:7000 (`192.168.57.13:34891 -> 192.168.57.12:7000`).
  - Node 1 and Node 2: no outbound connections to node 3 (only inbound sockets accepted from node 3 on port 7000).
- `15b-canary-w1.txt` (window W1 from rollback to decision):
  - Marked `q50n-w2 at 2026-10-08T20:45:14Z`.
  - Totals: `writes=9870, reads=9871, write_failures=35, read_failures=34, wrong_reads=0, coordinator_unavailable=2`.
  - Failures were restricted entirely to coordinator `dse-node-3.lab` before T1 disabled binary transport.

### Step 2.9 — Execution of CASE A Remediation & Recovery Timeline
- Step 2.9.1 — Restart Node 1 alone:
  - Restart command start: `2026-10-08 20:45:47` (`16-restart-n1.txt`), `exit=0`.
  - Status poll `seen 1 300` (`17-seen-n1.txt`): reached `node1-UN-count=3 node1-sees-n3=UN` at `20:46:52` (65 s).
- Step 2.9.2 — Observe Node 2 without restart:
  - Wait poll `seen 2 600` (`18-wait-n2.txt`): started `20:47:00`.
  - Node 2 saw `node2-UN-count=1` and `node2-sees-n3=DN` during node 1 restart, then `node2-UN-count=2 node2-sees-n3=DN` once node 1 came back.
  - At `20:48:55` (115 s after poll start, ~2 minutes after node 1 rejoined), node 2 transitioned to `node2-UN-count=3 node2-sees-n3=UN`.
  - **Node 2 recovered without requiring its own restart.**

### Ring Status Timeline from `10-poll.txt`
- `20:37:23 node1-sees=DN node2-sees=DN node3-sees=UN` (first line with `node3-sees=UN`, during node 3 DSE startup, before rollback completion at `20:37:58` and T1 at `20:38:03`).
- `20:46:59 node1-sees=UN node2-sees=DN node3-sees=UN` (first line where node 1 shows node 3 `UN`, following node 1 restart).
- `20:49:08 node1-sees=UN node2-sees=UN node3-sees=UN` (first line where node 2 shows node 3 `UN`, having recovered on its own without a restart).

### Step 2.10 — Canary W2 and T3
- `20-canary-w2.txt` (window W2 from decision to T3):
  - Marked `q50n-w3 at 2026-10-08T20:49:05Z`.
  - Totals: `writes=3009, reads=3008, write_failures=927, read_failures=928, wrong_reads=0, coordinator_unavailable=1`.
  - Coordinator `dse-node-1.lab`: `writes=1171, reads=1172, write_failures=0, read_failures=0`.
  - Coordinator `dse-node-2.lab`: `writes=1838, reads=1836, write_failures=927, read_failures=928` (during node 1 restart, node 2 still held node 3 `DN`, leaving only 1 replica alive for quorum).
  - Coordinator `dse-node-3.lab`: `writes=0, reads=0, write_failures=0, read_failures=0` (client binary disabled by T1).
- Ring status confirmation (`20b-t3-status.txt`): `== node 1: 3`, `== node 2: 3`, `== node 3: 3`.
- T3 (enable binary on node 3): executed at `2026-10-08 20:49:36` (`21-t3-binary.txt`), returned `running`.

### Step 2.11 — Canary W3, Final Verification, and Section End
- `22-check-after-t3.txt`: `failed=0`.
  - Report lines:
    - `dse-node-1.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q50-nob/after-t3/tls-dse-node-1.lab.txt`
    - `dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q50-nob/after-t3/tls-dse-node-2.lab.txt`
    - `dse-node-3.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q50-nob/after-t3/tls-dse-node-3.lab.txt`
- `23-verify.txt`: `failed=0`, all table counts match expected values, all counters verified.
- `24-canary-w3.txt` (window W3 after T3):
  - Totals: `writes=6672, reads=6672, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0`.
  - Coordinator `dse-node-1.lab`: `writes=2314, reads=2314, write_failures=0, read_failures=0`.
  - Coordinator `dse-node-2.lab`: `writes=2313, reads=2313, write_failures=0, read_failures=0`.
  - Coordinator `dse-node-3.lab`: `writes=2045, reads=2045, write_failures=0, read_failures=0`.
- `25-m1-logs.txt`: `failed=0`, `handshake_errors=0` across all 3 nodes.
- `26-system-log-n*.txt`: log line counts since rollback start: node 1 = 1971 lines, node 2 = 1754 lines, node 3 = 1178 lines.
- `27-canary-stop.txt` (entire canary run):
  - Totals: `writes=24270, reads=24270, write_failures=962, read_failures=962, wrong_reads=0, coordinator_unavailable=4`.
  - Clean-up: deleted 500 canary partitions, rows left: 0.

### Canary Summary by Window and Coordinator

| Window | Scope | Total Writes | Total Reads | Write Failures | Read Failures | Node 1 Failures (W / R) | Node 2 Failures (W / R) | Node 3 Failures (W / R) | Result |
|---|---|---|---|---|---|---|---|---|---|
| W0 | Canary start to rollback mark | 4219 | 4219 | 0 | 0 | 0 / 0 | 0 / 0 | 0 / 0 | GREEN |
| W1 | Rollback to decision mark | 9870 | 9871 | 35 | 34 | 0 / 0 | 0 / 0 | 35 / 34 | RED (n3 only) |
| W2 | Decision to T3 mark | 3009 | 3008 | 927 | 928 | 0 / 0 | 927 / 928 | 0 / 0 | RED (n2 during n1 restart) |
| W3 | After T3 to end | 6672 | 6672 | 0 | 0 | 0 / 0 | 0 / 0 | 0 / 0 | GREEN |
