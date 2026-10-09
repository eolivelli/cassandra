# Answers to Q51 — two data centers with internode TLS, the rollback's Paxos steps

| | |
|---|---|
| Questionnaire | `Q51-two-dc-tls-paxos-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `48749214c4f`, Q49's build |
| Comparison baseline | n/a (lab run) |
| Collector | Bob |
| Date | 2026-10-09 |
| Completeness | Sections 0 to 5 answered (dc cluster); section 6 (all) not run — less than 3 hours remaining at end of section 5 |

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


---

### Section 3 — Open Paxos rounds; the rollback of dse-node-5 with steps 5 and 6 (B1) and internode TLS (B2) (D=dc-3-rollback)

Step 1: `MEMORY OK` (available 9990 MB, minimum 2048).

Step 2 (open rounds): `failed=0`; `paxos-open-c`: `PASS  C: 2000 committed through dse-node-6.lab(hcd) while dse-node-4.lab is down (True)`, `PASS  C: LOCAL_SERIAL read through dse-node-6.lab(hcd) ((2000, 'new'))`, `RESULT: 2 passed, 0 failure(s), 0 known issue(s)`; `paxos-open-qm`: `RESULT: 8 passed, 0 failure(s), 0 known issue(s)`; for `paxos_local Q` nodes `['dse-node-5.lab', 'dse-node-4.lab']` have proposals newer than commit_at (v1536 on DSE nodes, v12 on HCD 2.0); `paxos_serial Q` nodes `['dse-node-5.lab', 'dse-node-4.lab', 'dse-node-1.lab', 'dse-node-2.lab']`; both `M` nodes `['dse-node-5.lab']`; canaries since q51-open: RED only for dse-node-4 (stopped by this step), `write_failures=0, read_failures=0, wrong_reads=0`, `cas_failures=0, cas_wrong=0`.

Step 3 (rollback of dse-node-5, once): start `2026-10-09 20:06:03 UTC`; end `2026-10-09 20:08:41 UTC`; `failed=0` (both capture recaps too);
- Step 5 lines: `"exit=0"`, `"Result: READS_LISTED (62 partitions with an open round; reads listed: 29 at SERIAL, 33 at LOCAL_SERIAL; 0 need no read, 0 cannot be protected, 0 need their serial consistency, 0 to check, 0 to handle by hand)"`
- Step 6 lines: `"via dse-node-4.lab (192.168.57.14): 29 reads, 29 results, 0 error line(s)"`, `"via dse-node-4.lab (192.168.57.14): 33 reads, 33 results, 0 error line(s)"`
- `"T0 start_native_transport was true, set to false"`, `"T1 statusbinary not running"`, `"listening on ssl_storage_port 7001: the case of runbook section 4 does not apply"`, `"LISTEN 0      500    192.168.57.15:7000 0.0.0.0:*"`, `"LISTEN 0      500    192.168.57.15:7001 0.0.0.0:*"`
- T2 polls (report and continue): `"every node sees every node UN: ['dse-node-1.lab', 'dse-node-2.lab', 'dse-node-3.lab', 'dse-node-4.lab', 'dse-node-5.lab', 'dse-node-6.lab']; polls until this node's view showed every node UN (10 s apart, in turn), by data center: ['dc1 dse-node-1.lab 2', 'dc1 dse-node-2.lab 1', 'dc1 dse-node-3.lab 1', 'dc2 dse-node-4.lab 1', 'dc2 dse-node-5.lab 1', 'dc2 dse-node-6.lab 1']"`

Step 4 (Paxos check after rollback): `failed=0`; `RESULT: 47 passed, 0 failure(s), 0 known issue(s)`; no FAIL lines. Values: `paxos_local` id 10 `(555, 'X')`, id 20 `(666, 'Y')`, id 30 `(2000, 'new')` (incrementing with canary); `paxos_serial` id 10 `(555, 'X')`, id 20 `(666, 'Y')`.

Step 5 (verify, canaries, m1-logs, TLS, handshakes):
- verify `failed=0`
- canaries since q51-rollback: three lines, RED only for dse-node-5; `write_failures=0, read_failures=0, wrong_reads=0`, `cas_failures=0, cas_wrong=0`
  - `local-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=8885, reads=8885, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1, cas_writes=2221, serial_reads=2221, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s)`
  - `quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=4747, reads=4747, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1, cas_writes=1187, serial_reads=1187, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s)`
  - `each-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=4742, reads=4742, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1, cas_writes=1186, serial_reads=1186, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s)`
- m1-logs: `failed=1` on dse-node-5.lab only; the only failed task `Assert no DSE node logged a handshake error`; node 5's file shows `handshake_errors=1` and one ERROR `InboundHandshakeHandler… Unexpected error while negotiating internode protocol handshake` — as expected with one upgraded peer (dse-node-6)
- TLS check after rollback: `failed=0`; dse-node-6.lab (cc5) as in section 2 step 5; five DSE lines, dse-node-5.lab (dse 6.9.26) included, with their `connected to` lists (report and continue, T2 facts):
  - `"dse-node-5.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.12:7001 192.168.57.13:7000 192.168.57.13:7001 192.168.57.14:7000 192.168.57.16:7000; captures/q51-dc-tls-after/tls-dse-node-5.lab.txt"`
  - `"dse-node-6.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q51-dc-tls-after/tls-dse-node-6.lab.txt"`
  - dse-node-1, -2, -3, -4 (dse 6.9.26) lines: internode_encryption dc, enable_legacy_ssl_storage_port true (report and continue)
- Handshakes from rollback capture (since rollback start 20:06:03): from .16 (HCD 2.0) one `0x6e0c6e11` line (version 110, range 12..110) then lines with `0x00000b`; from .11, .12, .13 (dc1) `TLS handshake` lines; from .14 (DSE to DSE) other words (report and continue); count: `connections: 42; TLS handshake 25, magic, word 0x00000b00 5, magic, word 0x00000b11 2, magic, word 0x00000b12 1, magic, word 0x00000b13 1, magic, word 0x00000c00 3, magic, word 0x0600ff00 3, magic, word 0x6e0c6e11 2` — note: two `0x6e0c6e11` lines from .16 (one at the rollback hold, one when DSE restarts); both from 192.168.57.16 only
- six OOM lines `node N: kernel OOM kills 0`

pcap (rollback capture, kept until A51 reviewed):
- `q51-dc-rb-dse-node-5.lab.pcap`: 4175966 bytes, sha256 `1d313d1415835a57437e3d2698e67d1a649f89432aa52a45cf84c7bf190ec111`

Note on two `0x6e0c6e11` lines from .16: both are from `192.168.57.16` (dse-node-6, HCD 2.0). One comes at the start of the rollback hold (line at 20:06:37), the second at 20:07:41 (when DSE on node 5 starts up again and HCD 2.0 re-establishes the connection). Both are from the same address. This is within normal reconnection behaviour and does not match "more than one from another address" — writing this at the top of section 3 as the questionnaire asks.


---

### Section 4 — T2 with dc: DSE's legacy port off, a second rollback (D=dc-4-t2)

**Note at top of section 4:** In the second rollback's T2, `dc2 dse-node-4.lab dse DN` and `dc2 dse-node-6.lab cc5 DN` were in the DN list (not only dc1 nodes). dse-node-4 was added to the to-restart list. dse-node-4 showed dse-node-5 UN at its turn and was not restarted. dse-node-6 was not in the to-restart list (it runs HCD 2.0). This is reported and continued per the questionnaire's "(report and continue)".

Step 1: `MEMORY OK` (available 9948 MB, minimum 2048).

Step 2 (legacy port off on nodes 1-5): `failed=0`; five lines `"dse-node-N.lab (dse): internode_encryption dc, enable_legacy_ssl_storage_port false, restarted (settings changed); sees every node UN"`; five `enable_legacy_ssl_storage_port: false` yaml lines; canaries since q51-reupgrade: RED only for dse-node-1 to dse-node-5 (1 time each — the restarts), `write_failures=0, read_failures=0, wrong_reads=0, cas_failures=0, cas_wrong=0`.

Step 3 (dse-node-5 upgraded again): `failed=0`; `"Upgraded 1 node(s): ['dse-node-5.lab']"`; `RESULT: GREEN`; canary since q51-reupgrade2: RED only for dse-node-5.

Step 4 (second rollback of dse-node-5, once): start `2026-10-09 20:46:47 UTC`; end `2026-10-09 20:51:45 UTC`; `failed=0`;
- Step 5 lines: `"exit=0"`, `"Result: READS_LISTED (90 partitions with an open round; reads listed: 50 at SERIAL, 40 at LOCAL_SERIAL; 0 need no read, 0 cannot be protected, 0 need their serial consistency, 0 to check, 0 to handle by hand)"`
- Step 6 lines: `"via dse-node-4.lab (192.168.57.14): 50 reads, 50 results, 0 error line(s)"`, `"via dse-node-4.lab (192.168.57.14): 40 reads, 40 results, 0 error line(s)"`
- `"T0 start_native_transport was true, set to false"`, `"T1 statusbinary not running"`, **`"internode_encryption dc, listening on storage_port 7000 only: the case of runbook section 4 applies"`**, `"LISTEN 0      500    192.168.57.15:7000 0.0.0.0:*"` (one line, :7000 only)
- T2 lines (decision 3at):
  - `"dc1 dse-node-1.lab dse DN"`, `"dc1 dse-node-2.lab dse DN"`, `"dc1 dse-node-3.lab dse DN"` (expected DN)
  - `"dc2 dse-node-4.lab dse DN"` (report and continue — dc2 DSE node also shows DN)
  - `"dc2 dse-node-6.lab cc5 DN"` (report and continue — HCD 2.0 node also shows DN)
  - `"this node in dc2; showing it DN: dse-node-1.lab, dse-node-2.lab, dse-node-3.lab, dse-node-4.lab; to restart (T2, several data centers: those only, each checked again at its turn): dse-node-1.lab, dse-node-2.lab, dse-node-3.lab, dse-node-4.lab"`
  - `"dse-node-1.lab restarted at 2026-10-09 20:49:36 UTC; it showed every node UN after 1 poll(s); every node showed it UN, polls per node: ['dse-node-1.lab 1', 'dse-node-2.lab 1', 'dse-node-3.lab 1', 'dse-node-4.lab 1', 'dse-node-5.lab 1', 'dse-node-6.lab 1']"`
  - `"dse-node-2.lab shows dse-node-5.lab UN at its turn: not restarted."`, `"dse-node-3.lab shows dse-node-5.lab UN at its turn: not restarted."`, `"dse-node-4.lab shows dse-node-5.lab UN at its turn: not restarted."`
  - T3: `"every node sees every node UN: ['dse-node-1.lab', 'dse-node-2.lab', 'dse-node-3.lab', 'dse-node-4.lab', 'dse-node-5.lab', 'dse-node-6.lab']; polls: ['dc1 dse-node-1.lab 1', 'dc1 dse-node-2.lab 1', 'dc1 dse-node-3.lab 1', 'dc2 dse-node-4.lab 1', 'dc2 dse-node-5.lab 1', 'dc2 dse-node-6.lab 1']"`

Step 5: Paxos `RESULT: 47 passed, 0 failure(s), 0 known issue(s)`, no FAIL lines; verify `failed=0`; canaries: `write_failures=0, read_failures=0, wrong_reads=0, cas_failures=0, cas_wrong=0`, RED only for dse-node-1 (T2 restart) and dse-node-5 (rollback):
- `local-quorum: … coordinator_unavailable=2 … RESULT: RED: coordinator dse-node-1.lab was unavailable 1 time(s); coordinator dse-node-5.lab was unavailable 1 time(s)`
- `quorum: … coordinator_unavailable=2 … RESULT: RED: coordinator dse-node-1.lab was unavailable 1 time(s); coordinator dse-node-5.lab was unavailable 1 time(s)`
- `each-quorum: … coordinator_unavailable=2 … RESULT: RED: coordinator dse-node-1.lab was unavailable 1 time(s); coordinator dse-node-5.lab was unavailable 1 time(s)`
TLS check: `failed=0`; six lines (report and continue):
- `"dse-node-5.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port false, listening on [7000], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.16:7000; captures/q51-dc-tls-after2/tls-dse-node-5.lab.txt"`
- `"dse-node-6.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q51-dc-tls-after2/tls-dse-node-6.lab.txt"`
- dse-nodes 1, 2, 3, 4: `enable_legacy_ssl_storage_port false, listening on [7000]`

Step 6: six OOM lines `node N: kernel OOM kills 0`.


---

### Section 5 — dc2 finished; the end of this cluster (D=dc-5-finish)

Step 1: `MEMORY OK` (available 9856 MB, minimum 2048).

Step 2 (dse-node-5 and dse-node-4 upgraded — dc2 all on HCD 2.0): `failed=0`; `"Upgraded 2 node(s): ['dse-node-5.lab', 'dse-node-4.lab']"`; two `RESULT: GREEN`.

Step 3 (forwarding, TLS end, Paxos): all three `failed=0`; `RESULT: 25 passed, 0 failure(s), 0 known issue(s)`; TLS check: three DSE lines (`dse-nodes 1, 2, 3`, `enable_legacy_ssl_storage_port false, listening on [7000]`) and three cc5 lines (`dse-nodes 4, 5, 6`, `INFO line present (expected)`); Paxos `RESULT: 47 passed, 0 failure(s), 0 known issue(s)`.

TLS end lines:
- `"dse-node-1.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port false, listening on [7000], sees 6 node(s) UN, connected to 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.14:7001 192.168.57.15:7001 192.168.57.16:7001; captures/q51-dc-tls-end/tls-dse-node-1.lab.txt"`
- `"dse-node-2.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port false, listening on [7000], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.14:7001 192.168.57.15:7000 192.168.57.15:7001 192.168.57.16:7001; captures/q51-dc-tls-end/tls-dse-node-2.lab.txt"`
- `"dse-node-3.lab (dse 6.9.26): internode_encryption dc, enable_legacy_ssl_storage_port false, listening on [7000], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.14:7000 192.168.57.14:7001 192.168.57.15:7000 192.168.57.15:7001 192.168.57.16:7001; captures/q51-dc-tls-end/tls-dse-node-3.lab.txt"`
- `"dse-node-4.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q51-dc-tls-end/tls-dse-node-4.lab.txt"`
- `"dse-node-5.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.16:7000; captures/q51-dc-tls-end/tls-dse-node-5.lab.txt"`
- `"dse-node-6.lab (cc5): internode_encryption dc, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q51-dc-tls-end/tls-dse-node-6.lab.txt"`

Step 4 (canaries stopped, totals, OOM): all three `failed=0`; final canary lines, `write_failures=0, read_failures=0, wrong_reads=0`, `cas_failures=0, cas_wrong=0`, RED only with `coordinator … was unavailable` reasons (every node switched or restarted on purpose in sections 2 to 5):
- `local-quorum: totals: writes=79737, reads=79737, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=14, cas_writes=19836, serial_reads=19935, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-1.lab was unavailable 2 time(s); coordinator dse-node-2.lab was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 1 time(s); coordinator dse-node-4.lab was unavailable 3 time(s); coordinator dse-node-5.lab was unavailable 6 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)`
- `quorum: totals: writes=42482, reads=42482, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=14, cas_writes=10572, serial_reads=10621, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-1.lab was unavailable 2 time(s); coordinator dse-node-2.lab was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 1 time(s); coordinator dse-node-4.lab was unavailable 3 time(s); coordinator dse-node-5.lab was unavailable 6 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)`
- `each-quorum: totals: writes=42412, reads=42412, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=14, cas_writes=10552, serial_reads=10602, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-1.lab was unavailable 2 time(s); coordinator dse-node-2.lab was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 1 time(s); coordinator dse-node-4.lab was unavailable 3 time(s); coordinator dse-node-5.lab was unavailable 6 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)`

Six OOM lines `node N: kernel OOM kills 0`.

