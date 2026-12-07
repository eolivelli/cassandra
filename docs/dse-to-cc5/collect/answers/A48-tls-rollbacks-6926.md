# Answers to Q48 — Lab round on DSE 6.9.26: two rollbacks with internode TLS

| | |
|---|---|
| Questionnaire | `Q48-tls-rollbacks-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67c4e2e652588e40d7e888dbe4d78d288b8`) |
| Secondary version | HCD 2.0 build from `dse-to-cc5-integration` at commit `05d24b605284998b81201f936c7e99d7645ae28e` |
| Comparison baseline | n/a (lab run) |
| Collector | bob |
| Date | 2026-10-08 |
| Completeness | sections 1, 2, 3 answered (all sections) |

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

---

## Section 2 — A rollback without option (b), while node 1 stays upgraded (runbook §4, manual T1 to T3)

Steps run: 2026-10-08 (UTC).

### Step 2.1 — Cluster reset & Host memory
- Lab at `8009c3b`.
- Previous cluster destroyed cleanly (`destroy.sh`).
- Host memory check: `MEMORY OK` (available 22765 MB >= 16384 MB).

### Step 2.2 — Fresh DSE 6.9.26 cluster with enable_legacy_ssl_storage_port: false
- `01-e2e.txt`: `SUCCESS — DSE 6.9.26 deployed.`
- `Internode encryption: rack; enable_legacy_ssl_storage_port: unset (shipped default: false)`
- Memory check: `MEMORY OK` (available 7954 MB >= 2048 MB).
- Dataset loaded (`failed=0`).
- M1 preparation completed (`failed=0`): NodeSync not running.
- Dataset verification passed (`failed=0`): all table counts match expected values, all counters verified.
- Post-creation check (`03-check-c0.txt`): `failed=0`.
  - `dse-node-1.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q48-nob/c0/tls-dse-node-1.lab.txt`
  - `dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q48-nob/c0/tls-dse-node-2.lab.txt`
  - `dse-node-3.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q48-nob/c0/tls-dse-node-3.lab.txt`

### Step 2.3 — Canary start & Upgrade node 3
- Canary started (`05-canary-start.txt`): `failed=0`, `RESULT: GREEN`.
- Node 3 upgraded (`06-upgrade-n3.txt`): `failed=0`, `Upgraded 1 node(s): ['dse-node-3.lab']`.
- Canary gates:
  - Preflight: `RESULT: GREEN`
  - After node 3 upgrade: `RESULT: GREEN`
- Settings carried line:
  `dse-node-3.lab: storage_port 7000, ssl_storage_port 7001, internode_encryption rack, server_encryption_options keys carried: keystore, keystore_password, require_client_auth, require_endpoint_verification, store_type, truststore, truststore_password (passwords not shown), DSE's enable_legacy_ssl_storage_port false not carried, legacy_ssl_storage_port_enabled false`

### Step 2.4 — Upgrade node 1
- Node 1 upgraded (`08-upgrade-n1.txt`): `failed=0`, `Upgraded 1 node(s): ['dse-node-1.lab']`.
- Canary gates:
  - Preflight: `RESULT: GREEN`
  - After node 1 upgrade: `RESULT: GREEN`

### Step 2.5 — Two upgraded nodes with TLS check (c1) & canary mark (end of W0)
- `09-check-c1.txt`: `failed=0`.
- Report lines:
  - `dse-node-1.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from 192.168.57.12 on 7001 and to 192.168.57.12:7000 192.168.57.13:7000; captures/q48-nob/c1/tls-dse-node-1.lab.txt`
  - `dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q48-nob/c1/tls-dse-node-2.lab.txt`
  - `dse-node-3.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from 192.168.57.12 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000; captures/q48-nob/c1/tls-dse-node-3.lab.txt`
- `09b-compatstatus-n1.txt` and `09b-compatstatus-n3.txt`:
  - `09b-compatstatus-n1.txt:1` (`192.168.57.12:7000 11 (pre-4.0 dialect)`)
  - `09b-compatstatus-n3.txt:1` (`192.168.57.12:7000 11 (pre-4.0 dialect)`)
- Canary report (W0, `09c-canary-w0.txt`):
  - `totals: writes=8084, reads=8084, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2`
  - `RESULT: RED: coordinator dse-node-1.lab was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 1 time(s)`
  - Mark `q48n-w1` saved at `2026-10-08T15:31:15Z`.

### Step 2.6 — Rollback of node 3 & T1
- Rollback start: `2026-10-08 15:32:03` UTC (`10-rollback-start.txt`).
- Rollback end: `2026-10-08 15:33:54` UTC (`11b-rollback-end.txt`). Playbook `failed=0`.
- T1 output (`12-t1.txt`):
  - `not running`
  - `2026-10-08 15:34:00` UTC
- Node 3 listening ports (`12b-n3-listen.txt`):
  - `LISTEN 0 500 192.168.57.13:7000 0.0.0.0:*` (port 7000 only; no 7001).

### Step 2.7 — UN Poll & Question Answer
- Poll output (`13-un-poll.txt`):
  - `15:34:24 node1-sees=UN node2-sees=UN node3-sees=UN`
- **Question answer**:
  - Does node 1 show node 3 `UN` without a restart? **Yes**. Node 1 showed node 3 `UN` immediately on the very first poll at `15:34:24` UTC, exactly 30 seconds after the rollback ended at `15:33:54` UTC.
  - Furthermore, node 2 (DSE 6.9.26) also showed node 3 `UN` immediately on the first poll (`15:34:24` UTC). Therefore, Step 9 (T2 restart of node 2) was skipped per runbook and questionnaire instructions.

### Step 2.8 — Node 1 view of node 3 & Canary W1
- `grep -F '192.168.57.13' 14-compatstatus-n1.txt`:
  - `  192.168.57.13:7000                            11  (pre-4.0 dialect)`
  - `  192.168.57.13:7000                            release 4.0.0.6926, NET_VERSION 1536, DSE 6.9.26, gossip ordinals: DSE's (handshake reply with the DSE messaging version 1536)`
  - `DSE 6 peers on record        : 2 [192.168.57.12:7000, 192.168.57.13:7000]`
- Established connections between node 1 and node 3 (`14b-n1-conn-n3.txt`):
  - `192.168.57.11:7001 <- 192.168.57.13:43855`
  - `192.168.57.11:7000 <- 192.168.57.13:40755`
  - `192.168.57.11:7001 <- 192.168.57.13:42885`
  - `192.168.57.11:45784 -> 192.168.57.13:7000`
  - `192.168.57.11:54724 -> 192.168.57.13:7000`
- Node 1 log identification of node 3 (`14d-n1-log-n3.txt`, 60 lines recorded):
  - `INFO  [Messaging-EventLoop-3-1] 2026-10-08T15:33:08,061 DsePeers.java:135 - Identified /192.168.57.13:7000 as a DSE 6 node (handshake reply with the DSE messaging version 1536): gossip with it uses DSE's application-state ordinals`
  - `INFO  [GossipStage:1] 2026-10-08T15:33:33,963 Gossiper.java:1723 - InetAddress /192.168.57.13:7000 is now UP`
- Canary report (W1, `15-canary-w1.txt`):
  - `totals: writes=3563, reads=3563, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2`
  - `RESULT: RED: coordinator dse-node-3.lab was unavailable 2 time(s)`
  - Mark `q48n-w2` saved at `2026-10-08T15:34:51Z`.

### Step 2.9 — T2 (Restart node 2)
- Skipped: step 7 poll ended with `node2-sees=UN` on the first poll (`15:34:24`).

### Step 2.10 — Canary W2 & T3
- Canary report (W2, `18-canary-w2.txt`):
  - `totals: writes=593, reads=593, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0`
  - `RESULT: GREEN`
  - Mark `q48n-w3` saved at `2026-10-08T15:35:27Z`.
- Node status check (`18b-t3-status.txt`):
  - `== node 1: 3`
  - `== node 2: 3`
  - `== node 3: 3`
- T3 output (`19-t3-binary.txt`):
  - `running`
  - `2026-10-08 15:36:02` UTC

### Step 2.11 — Post-T3 verification, canary W3, M1 logs & canary stop
- Post-T3 check report (`20-check-after-t3.txt`): `failed=0`.
  - `dse-node-1.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 3 node(s) UN, INFO line present (expected), connected from 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.12:7000 192.168.57.13:7000; captures/q48-nob/after-t3/tls-dse-node-1.lab.txt`
  - `dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q48-nob/after-t3/tls-dse-node-2.lab.txt`
  - `dse-node-3.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port false, listening on [7000], sees 3 node(s) UN; captures/q48-nob/after-t3/tls-dse-node-3.lab.txt`
- Dataset verification (`21-verify.txt`): passed (`failed=0`).
- Canary report (W3, `22-canary-w3.txt`):
  - `totals: writes=7015, reads=7015, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0`
  - `RESULT: GREEN`
- M1 logs scan (`23-m1-logs.txt`): reported 1 `handshake_error` on `dse-node-3.lab` (`captures/q48-nob/logs-rollback/logs-dse-node-3.lab.txt`):
  ```
  == dse-node-3.lab runs dse, log window from 2026-10-08 15:32:03 UTC, 830 lines
  handshake_errors=1
  seed_gossip_version_11_warnings=0
  nodesync_legacy_errors=0
  legacy_node_write_errors_by_verb=
  dse_schema_announcements=0
  == ERROR lines by message (count, first 160 characters after the source location)
        1 InboundHandshakeHandler.java:124 - Unexpected error while negotiating internode protocol handshake
  ```
- Canary stop (`24-canary-stop.txt`): `failed=0`.
  - Deleted 500 canary partitions of `lab.canary`; 0 rows left.

### Canary Summary Table Across Windows (W0 to W3)

| Window | Description | Coordinator | Product / Version | Writes | Reads | Write Failures | Read Failures | Coordinator Unavailable | Result |
|---|---|---|---|---|---|---|---|---|---|
| **W0** | Pre-rollback (both nodes upgraded) | dse-node-1.lab | HCD 5.0.7.0-SNAPSHOT | 2384 | 2384 | 0 | 0 | 1 | RED (unavailable during node 1 upgrade) |
| | | dse-node-2.lab | DSE 4.0.0.6926 | 3467 | 3467 | 0 | 0 | 0 | |
| | | dse-node-3.lab | HCD 5.0.7.0-SNAPSHOT | 2233 | 2233 | 0 | 0 | 1 | (unavailable during node 3 upgrade) |
| | **W0 Total** | | | **8084** | **8084** | **0** | **0** | **2** | |
| **W1** | Rollback of node 3 to T2 | dse-node-1.lab | HCD 5.0.7.0-SNAPSHOT | 1617 | 1616 | 0 | 0 | 0 | RED (unavailable during node 3 rollback) |
| | | dse-node-2.lab | DSE 4.0.0.6926 | 1615 | 1617 | 0 | 0 | 0 | |
| | | dse-node-3.lab | DSE 4.0.0.6926 | 331 | 330 | 0 | 0 | 2 | |
| | **W1 Total** | | | **3563** | **3563** | **0** | **0** | **2** | |
| **W2** | T2 window (T2 skipped) | dse-node-1.lab | HCD 5.0.7.0-SNAPSHOT | 296 | 297 | 0 | 0 | 0 | GREEN |
| | | dse-node-2.lab | DSE 4.0.0.6926 | 297 | 296 | 0 | 0 | 0 | |
| | | dse-node-3.lab | DSE 4.0.0.6926 | 0 | 0 | 0 | 0 | 0 | |
| | **W2 Total** | | | **593** | **593** | **0** | **0** | **0** | |
| **W3** | Post-T3 (client binary re-enabled) | dse-node-1.lab | HCD 5.0.7.0-SNAPSHOT | 2442 | 2442 | 0 | 0 | 0 | GREEN |
| | | dse-node-2.lab | DSE 4.0.0.6926 | 2441 | 2440 | 0 | 0 | 0 | |
| | | dse-node-3.lab | DSE 4.0.0.6926 | 2132 | 2133 | 0 | 0 | 0 | |
| | **W3 Total** | | | **7015** | **7015** | **0** | **0** | **0** | |
| **Total** | **Whole Run (all windows)** | | | **19762** | **19762** | **0** | **0** | **4** | (0 read failures, 0 write failures, 0 wrong reads) |

---

## Section 3 — Source questions (DSE 6.9.26 codebase)

### 3.1 — The version DSE keeps for a rolled-back node

| Question | Answer | file:line |
|---|---|---|
| A DSE node has stored version 11 or 12 for a peer and reconnects to it; the peer, a DSE 6.9.26 node, answers on `ssl_storage_port`: which messaging version does the new connection use? | 11 or 12 (the stored version, `OSS_3014` or `OSS_40`). When reconnecting outbound, the node sends `FirstHandshakeMessage` using `targetProtocolVersion` derived from the stored version (`oss(11)` or `oss(12)`); the responding DSE 6.9.26 peer calls `compatibleVersion` on local version `dse(6)`, finds it compatible and settles on that lower version (`oss(11)` or `oss(12)`), replying with `SecondHandshakeMessage`. | `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:449,467`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:234,245,255`, `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:142` |
| Which version does DSE store for that peer afterwards, and which event writes it (handshake, gossiped `NET_VERSION`)? | Upon handshake completion, DSE stores the negotiated version (11 or 12) in the `versions` map (via `InboundHandshakeHandler` or `OutboundMessagingConnection`); then when gossip receives the peer's `ApplicationState.NET_VERSION` (value 1536), `StorageService.updateNetVersion` converts 1536 to `ProtocolVersion.dse(6)` / `MessagingVersion.DSE_697` and writes `DSE_697` into the `versions` map. | `bdp/dse-db/src/java/org/apache/cassandra/net/async/OutboundMessagingConnection.java:544`, `bdp/dse-db/src/java/org/apache/cassandra/net/async/InboundHandshakeHandler.java:304`, `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2899,2939,3846` |
| Does DSE refuse to send a message to a peer whose stored version is below `DSE_697`? If yes: the log text (with `<x>`) and the verbs or features concerned (a list) | No for DSE versions (DSE 6.0 through DSE 6.9 define serializers for all active verbs and share group versions with `DSE_697`). Yes if the stored version is OSS 11 or 12 (below `DSE_60`): `IllegalArgumentException` is thrown for verbs in groups with null versions (`AUTH`, `NODESYNC`, `BACKUP`, and for version 11 `REPAIR`), producing "Group \<x\> does not support messaging version \<x\>." or for repair "Some nodes involved in repair are on an incompatible major version. Repair is not supported in mixed major version clusters." | `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:54,153`, `bdp/dse-db/src/java/org/apache/cassandra/net/VerbGroup.java:229`, `bdp/dse-db/src/java/org/apache/cassandra/repair/messages/RepairVerbs.java:53,151` |
| Without restarting itself, can DSE move a running peer's stored version from 11 or 12 up to `DSE_697`? (yes: by what / no) | yes: by gossiped `ApplicationState.NET_VERSION` (when the peer gossips `NET_VERSION` with value 1536, `StorageService.updateNetVersion` parses 1536 as `ProtocolVersion.dse(6)`, maps it to `MessagingVersion.DSE_697`, and calls `MessagingService.instance().setVersion(endpoint, DSE_697)` without restarting) | `bdp/dse-db/src/java/org/apache/cassandra/service/StorageService.java:2899,2939,3846`, `bdp/dse-db/src/java/org/apache/cassandra/net/ProtocolVersion.java:107`, `bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:138` |

### 3.2 — The NodeSync WARN of A44

| Question | Answer | file:line |
|---|---|---|
| The exact text of the WARN | Node \<x\> had a problem cancelling the incremental validation of range \<x\> of \<x\> (details follow). This may lead to inefficiency of the NodeSync process. Please report to DataStax support if this happen with any amount of regularity. | `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/Validator.java:678` |
| What makes DSE cancel an incremental validation on a peer (the event, in words) | Cancellation of an active validation on the coordinator (triggered by forceful NodeSync shutdown, validation invalidation from topology changes or depth decrease, keyspace/table drops, concurrent schema column changes, failure marking validation finished, or cancellation of a validation future) invokes `doCancel()`, which sends a `NODESYNC.CANCEL_SEGMENT` `CancelRequest` to segment replicas; if a replica returns a failure response, the failure callback logs the WARN. | `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/Validator.java:525,544,548,555,662,678,698,742`, `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationExecutor.java:227,384` |
| Does that code run while the NodeSync service is not running? (yes/no) | no | `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncService.java:238`, `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationExecutor.java:381`, `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationScheduler.java:665` |
| Does it run for a table whose `nodesync` flag is `'enabled': 'false'`? (yes/no) | no | `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/NodeSyncHelpers.java:221`, `bdp/dse-db/src/java/com/datastax/bdp/db/nodesync/ValidationScheduler.java:665,695,739` |
