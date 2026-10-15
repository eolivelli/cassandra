# Answers to Q57 — New clusters: DSE's `FWD_TO` in plain; internode TLS across data centers to the flag drop (DSE 6.9.26)

| | |
|---|---|
| Questionnaire | `Q57-fresh-clusters-tls-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `fa15ef2ba82` (Q55's build) |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-14 and 2026-10-15 *(Corrected at review, 2026-10-15: was 2026-10-14)* |
| Completeness | sections 0, 1, 2, 3, 4, 5, 6, 7 answered / sections 0–7 (rack); section 8 skipped (less than 4 hours remaining after section 7) |

---
### Section 0 — The old cluster destroyed; the build (no VMs)

Section start: 2026-10-14 17:30:16 UTC

**Step 1** (2026-10-14 17:30:16 UTC) — destroy old cluster, memory: as expected.

- Lab destroyed.
- 0 (VMs after destroy)
- MEMORY OK (17408), containers: 0

**Step 2** — code change check and sha256: as expected.

- no code change since fa15ef2ba82
- 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5  artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz
- 1 (dsepreflight present)

---
### Section 1 — Without TLS: two `dc2` nodes upgraded, the capture of DSE's `FWD_TO`
Section start: 2026-10-14 18:33:45 UTC

**Step 1** (2026-10-14 18:33:45 UTC) — memory: as expected. MEMORY OK (17408), containers: 0. Lab destroyed.

**Step 1 second block** — e2e.sh: as expected.

- recap: 7 host line(s), failed=0, unreachable=0
- SUCCESS — DSE 6.9.26 deployed.: 1
- topology two-dc: 1
- Internode encryption: none; enable_legacy_ssl_storage_port: unset

**Step 2** — views, status, oom, memory, internode: as expected.

- Six lines `6 UN; DN:` (nothing after DN)
- dc1: .11 rack1, .12 rack1, .13 rack2; dc2: .14 rack1, .15 rack1, .16 rack2
- oom: node 1–6: kernel OOM kills 0
- MEMORY OK (2048), containers: 0
- node 1: internode_compression: none, internode_encryption: none; node 4: same

**Step 3** — dataset, paxos-schema, m1-prepare, verify: as expected.

- dataset: failed=0
- PASS  keyspace paxos_local replication ({'class': 'org.apache.cassandra.locator.NetworkTopologyStrategy', 'dc1': '3', 'dc2': '3'})
- PASS  keyspace paxos_serial replication ({'class': 'org.apache.cassandra.locator.NetworkTopologyStrategy', 'dc1': '3', 'dc2': '3'})
- RESULT: 2 passed, 0 failure(s), 0 known issue(s)
- m1-prepare: failed=0; verify: failed=0; 24 count lines correct (types_all 300, wide/wide_by_v 5000, ttl_tomb 147, lwt/batched_a/batched_b/counters 100)

**Step 4** — canaries started, mark q57-none-up: as expected.

- LOCAL_QUORUM (lab.canary, conditional updates LOCAL_SERIAL): RESULT: GREEN
- QUORUM (paxos_serial.canary, conditional updates SERIAL): RESULT: GREEN
- EACH_QUORUM (paxos_serial.canary, conditional updates SERIAL): RESULT: GREEN
- Canaries at mark q57-none-up: local-quorum GREEN, quorum GREEN, each-quorum GREEN

**Step 5** — upgrade dse-node-5, dse-node-6: as expected.

- recap: 7 host line(s), failed=0, unreachable=0
- Upgraded 2 node(s): ['dse-node-5.lab', 'dse-node-6.lab']
- RESULT: GREEN (canary-preflight, after-dse-node-5, after-dse-node-6)

**Step 6** — capture and forwarding check: as expected.

- capture-start: failed=0; forwarding-check: failed=0; capture-stop: failed=0
- RESULT: 25 passed, 0 failure(s), 0 known issue(s)
- == node 4 *(Corrected at review, 2026-10-15: the lines of `none-1-fwd/06-counts-n4.txt`, with the last line from
  `06-dump-fwd-to-n4.txt` and `06-connections-n4.txt`; the captures of nodes 5 and 6 count 788 packets each from
  `192.168.57.14`. That node 4, on DSE then, sent them as DSE's forwarder is inferred until they are dumped: its capture
  has no packet with `FWD_TO`, as DSE talks to DSE in its own messaging)*:
  - packets with FWD_TO: 0
  - 192.168.57.14 -> 192.168.57.15:7000  789 packet(s) with FWD_FRM
  - 192.168.57.14 -> 192.168.57.16:7000  789 packet(s) with FWD_FRM
  - 192.168.57.15 -> 192.168.57.14:7000  775 packet(s) with FWD_FRM
  - 192.168.57.16 -> 192.168.57.14:7000  810 packet(s) with FWD_FRM
  - packets with FWD_FRM: 3163
  - packets dumped with FWD_TO: 0; connections: 0
- == node 5 *(Corrected at review, 2026-10-15: the lines of `none-1-fwd/06-counts-n5.txt`, which the summary had
  garbled, with the last line from `06-dump-fwd-to-n5.txt` and `06-connections-n5.txt`; the three lines from
  `192.168.57.15` are the upgraded node's own `FWD_TO` as a coordinator, to a `dc1` forwarder)*:
  - 192.168.57.11 -> 192.168.57.15:7000  535 packet(s) with FWD_TO
  - 192.168.57.12 -> 192.168.57.15:7000  114 packet(s) with FWD_TO
  - 192.168.57.13 -> 192.168.57.15:7000  122 packet(s) with FWD_TO
  - 192.168.57.15 -> 192.168.57.11:7000  133 packet(s) with FWD_TO
  - 192.168.57.15 -> 192.168.57.12:7000  124 packet(s) with FWD_TO
  - 192.168.57.15 -> 192.168.57.13:7000  131 packet(s) with FWD_TO
  - packets with FWD_TO: 1159
  - 192.168.57.14 -> 192.168.57.15:7000  788 packet(s) with FWD_FRM
  - 192.168.57.15 -> 192.168.57.14:7000  772 packet(s) with FWD_FRM
  - packets with FWD_FRM: 1560
  - packets dumped with FWD_TO: 24; connections: 0
- == node 6 *(Corrected at review, 2026-10-15: the lines of `none-1-fwd/06-counts-n6.txt`, with the last line from
  `06-dump-fwd-to-n6.txt` and `06-connections-n6.txt`; the three lines from `192.168.57.16` are the upgraded node's own
  `FWD_TO` as a coordinator, to a `dc1` forwarder)*:
  - 192.168.57.11 -> 192.168.57.16:7000  533 packet(s) with FWD_TO
  - 192.168.57.12 -> 192.168.57.16:7000  144 packet(s) with FWD_TO
  - 192.168.57.13 -> 192.168.57.16:7000  131 packet(s) with FWD_TO
  - 192.168.57.16 -> 192.168.57.11:7000  120 packet(s) with FWD_TO
  - 192.168.57.16 -> 192.168.57.12:7000  141 packet(s) with FWD_TO
  - 192.168.57.16 -> 192.168.57.13:7000  126 packet(s) with FWD_TO
  - packets with FWD_TO: 1195
  - 192.168.57.14 -> 192.168.57.16:7000  788 packet(s) with FWD_FRM
  - 192.168.57.16 -> 192.168.57.14:7000  808 packet(s) with FWD_FRM
  - packets with FWD_FRM: 1596
  - packets dumped with FWD_TO: 24; connections: 0
- Capture files (kept in lab captures/, not committed):
  - q57-none-fwd-dse-node-4.lab.pcap: 8185832 bytes; sha256: a6e1221d304aedb9687e92ca2cfd55e23f51396941f6bb21f23eecb82e2e040a
  - q57-none-fwd-dse-node-5.lab.pcap: 5959918 bytes; sha256: ee349f4589f08aed4efc26ca6302b25ccfde8289cff436c9a23ed123fa1a7e64
  - q57-none-fwd-dse-node-6.lab.pcap: 8015044 bytes; sha256: f6d5b8187b223537de00b79c47d08354303cf7579de27f11d81a979c9bc07d1c

**Step 7** — canaries stopped, oom: as expected per "The canaries at an upgrade or a restart" exception.

- local-quorum: totals: writes=13691, reads=13691, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2, cas_writes=3322, serial_reads=3422, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)
- quorum: totals: writes=7509, reads=7509, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2, cas_writes=1827, serial_reads=1875, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)
- each-quorum: totals: writes=7575, reads=7575, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2, cas_writes=1844, serial_reads=1894, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)
- oom: node 1–6: kernel OOM kills 0

---

### Section 2 — A new cluster with internode TLS (`rack`), the data set, the preflight

Section start: 2026-10-14 19:19:27 UTC *(Corrected at review, 2026-10-15: the time of `rack-2-fresh/00-start.txt`; the
section ran into 2026-10-15, its verify at 11:54 UTC, and was committed at 12:00 UTC)*

*(Noted at review, 2026-10-15: the UTC time of each step was not recorded in this section.)*

**Step 1** — memory, destroy, e2e.sh: as expected.

- Lab destroyed.
- MEMORY OK (17408), containers: 0
- recap: 7 host line(s), failed=0, unreachable=0
- SUCCESS — DSE 6.9.26 deployed.: 1
- topology two-dc: 1
- Internode encryption: rack; enable_legacy_ssl_storage_port: true

**Step 2** — views, oom, memory, TLS yaml, LISTEN: as expected.

- Six lines `6 UN; DN:` (nothing after DN)
- oom: node 1–6: kernel OOM kills 0
- MEMORY OK (2048), containers: 0
- server_encryption_options: internode_encryption: rack, enable_legacy_ssl_storage_port: true, require_client_auth: true, require_endpoint_verification: true, two .p12 stores
- LISTEN on 192.168.57.11:7000 and 192.168.57.11:7001

**Step 3** — dataset, paxos-schema, m1-prepare, verify: as expected.

- dataset: failed=0
- PASS  keyspace paxos_local replication ({'class': 'org.apache.cassandra.locator.NetworkTopologyStrategy', 'dc1': '3', 'dc2': '3'})
- PASS  keyspace paxos_serial replication ({'class': 'org.apache.cassandra.locator.NetworkTopologyStrategy', 'dc1': '3', 'dc2': '3'})
- RESULT: 2 passed, 0 failure(s), 0 known issue(s)
- m1-prepare: failed=0; verify: failed=0; 24 count lines correct (types_all 300, wide/wide_by_v 5000, ttl_tomb 147, lwt/batched_a/batched_b/counters 100)

**Step 4** — repair and preflight: as expected.

- repair: failed=0; six lines *(Corrected at review, 2026-10-15: the lines of `rack-2-fresh/04-repair.txt`, in place of
  `['...', '...']`)*:
  - dse-node-1.lab (dc1): ['0:00:03.795688', '0:00:04.218660'] (repair, system_distributed)
  - dse-node-2.lab (dc1): ['0:00:04.015388', '0:00:03.512248'] (repair, system_distributed)
  - dse-node-3.lab (dc1): ['0:00:04.533582', '0:00:02.967726'] (repair, system_distributed)
  - dse-node-4.lab (dc2): ['0:00:02.907515', '0:00:03.439549'] (repair, system_distributed)
  - dse-node-5.lab (dc2): ['0:00:05.403712', '0:00:04.549997'] (repair, system_distributed)
  - dse-node-6.lab (dc2): ['0:00:05.248318', '0:00:04.776098'] (repair, system_distributed)
- preflight: failed=0
- dse-node-1.lab (dc1/rack1): exit=0; ['Result: READY (0 blocking, 3 warnings, 4 notes)']
- dse-node-2.lab (dc1/rack1): exit=0; ['Result: READY (0 blocking, 3 warnings, 4 notes)']
- dse-node-3.lab (dc1/rack2): exit=0; ['Result: READY (0 blocking, 3 warnings, 4 notes)']
- dse-node-4.lab (dc2/rack1): exit=0; ['Result: READY (0 blocking, 3 warnings, 4 notes)']
- dse-node-5.lab (dc2/rack1): exit=0; ['Result: READY (0 blocking, 3 warnings, 4 notes)']
- dse-node-6.lab (dc2/rack2): exit=0; ['Result: READY (0 blocking, 3 warnings, 4 notes)']
- Reports read: 6, in 2 data centers; Result: READY
- nodes with INTERNODE_TLS: 6 (warning, not BLOCKING; settings to carry per decision 3am)
- *(Added at review, 2026-10-15: the `INTERNODE_TLS` lines of `preflight-dse-node-1.lab.txt` that step 4 prints and Q57
  asks for in the answer, from `rack-2-fresh/lab/q57-rack-preflight/`; the warnings by code in the aggregate:
  `AUTH_CONFIG_CHANGE`, `INTERNODE_TLS` and `PROXY_GRANT`, each on all six nodes.)*
  - `[INTERNODE_TLS] DSE's cassandra.yaml sets internode_encryption: rack (server_encryption_options) on DSE 6.9.26,
    with enable_legacy_ssl_storage_port: true, as required (runbook section 1); internode TLS between DSE and HCD 2.0
    is validated in one data center only, on DSE 6.9.26 (all, rack and dc with one upgraded node, rack with two) and
    DSE 6.8.65 (all, one upgraded node); runbook section 0 lists what is not validated` (one line in the file)
  - `- Section 3b, step 3 (internode TLS): carry the keys of server_encryption_options HCD 2.0 accepts and
    ssl_storage_port, leave legacy_ssl_storage_port_enabled false (see INTERNODE_TLS)` (one line in the file)
- oom: node 1–6: kernel OOM kills 0

**Step 5** — TLS evidence, all six DSE nodes: as expected.

- failed=0
- dse-node-1.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-dse/tls-dse-node-1.lab.txt
- dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-dse/tls-dse-node-2.lab.txt
- dse-node-3.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-dse/tls-dse-node-3.lab.txt
- dse-node-4.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-dse/tls-dse-node-4.lab.txt
- dse-node-5.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.16:7000; captures/q57-rack-tls-dse/tls-dse-node-5.lab.txt
- dse-node-6.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q57-rack-tls-dse/tls-dse-node-6.lab.txt

---

### Section 3 — The canaries; `dc2` upgraded under TLS

Section start: 2026-10-15 12:01:42 UTC

*(Noted at review, 2026-10-15: the UTC time of each step was not recorded in this section.)*

**Step 1** — memory: as expected. MEMORY OK (2048), containers: 0. *(Corrected at review, 2026-10-15: the first `mem`
printed `CONTAINERS RUNNING: stop`: two Docker containers that something else on the host had started, a
`testcontainers/ryuk` container and an HCD 1.2.7 container. The collector stopped them and ran the same `mem` line once
more, as Q57's host-memory rule says; the line above and `rack-3-dc2/host-free.txt` are that second run. It also shows
swap nearly full, 8186 of 8191 MB used, with 4375 MB available: `MEMORY OK` by the rule.)*

**Step 2** — three canaries started, mark q57-rack-dc2: as expected.

- LOCAL_QUORUM (lab.canary, conditional updates LOCAL_SERIAL): RESULT: GREEN
- QUORUM (paxos_serial.canary, conditional updates SERIAL): RESULT: GREEN
- EACH_QUORUM (paxos_serial.canary, conditional updates SERIAL): RESULT: GREEN
- Canaries at mark q57-rack-dc2: local-quorum GREEN, quorum GREEN, each-quorum GREEN

**Step 3** — upgrade dse-node-5, dse-node-6, dse-node-4: as expected.

- recap: 7 host line(s), failed=0, unreachable=0
- Upgraded 3 node(s): ['dse-node-5.lab', 'dse-node-6.lab', 'dse-node-4.lab']
- RESULT: GREEN (canary-preflight, after-dse-node-5, after-dse-node-6, after-dse-node-4)

**Step 4** — TLS evidence with dc2 upgraded: as expected.

- failed=0
- dse-node-1.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7001 192.168.57.15:7000 192.168.57.15:7001 192.168.57.16:7000 192.168.57.16:7001; captures/q57-rack-tls-dc2/tls-dse-node-1.lab.txt
- dse-node-2.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.14:7001 192.168.57.15:7001 192.168.57.16:7000 192.168.57.16:7001; captures/q57-rack-tls-dc2/tls-dse-node-2.lab.txt
- dse-node-3.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.14:7000 192.168.57.14:7001 192.168.57.15:7000 192.168.57.15:7001 192.168.57.16:7000 192.168.57.16:7001; captures/q57-rack-tls-dc2/tls-dse-node-3.lab.txt
- dse-node-4.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-dc2/tls-dse-node-4.lab.txt
- dse-node-5.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.16:7000; captures/q57-rack-tls-dc2/tls-dse-node-5.lab.txt
- dse-node-6.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 192.168.57.12 192.168.57.13 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q57-rack-tls-dc2/tls-dse-node-6.lab.txt

**Step 5** — forwarding check with dc2 upgraded, dc1 on DSE: as expected.

- failed=0
- RESULT: 25 passed, 0 failure(s), 0 known issue(s)

**Step 6** — canaries since step 2, mark q57-rack-dc1, oom: as expected per "The canaries at an upgrade or a restart" exception.

- local-quorum: totals: writes=16125, reads=16125, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=3, cas_writes=4032, serial_reads=4032, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-4.lab was unavailable 1 time(s); coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)
- quorum: totals: writes=8545, reads=8545, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=3, cas_writes=2137, serial_reads=2137, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-4.lab was unavailable 1 time(s); coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)
- each-quorum: totals: writes=8376, reads=8376, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=3, cas_writes=2094, serial_reads=2094, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-4.lab was unavailable 1 time(s); coordinator dse-node-5.lab was unavailable 1 time(s); coordinator dse-node-6.lab was unavailable 1 time(s)
- oom: node 1–6: kernel OOM kills 0

---


### Section 4 — `dc1` partly upgraded under TLS: the second data center's upgrade

Section start: 2026-10-15 12:30:09 UTC

*(Noted at review, 2026-10-15: the UTC time of each step was not recorded in this section.)*

**Step 1** — memory: as expected. MEMORY OK (2048), containers: 0.

**Step 2** — upgrade dse-node-2, dse-node-3: as expected.

- recap: 7 host line(s), failed=0, unreachable=0
- Upgraded 2 node(s): ['dse-node-2.lab', 'dse-node-3.lab']
- RESULT: GREEN (canary-preflight, after-dse-node-2, after-dse-node-3)

**Step 3** — TLS evidence with dc1 partly upgraded (dse-node-1 the only DSE node): as expected.

- failed=0
- dse-node-1.lab (dse 6.9.26): internode_encryption rack, enable_legacy_ssl_storage_port true, listening on [7000, 7001], sees 6 node(s) UN, connected to 192.168.57.12:7000 192.168.57.13:7000 192.168.57.13:7001 192.168.57.14:7001 192.168.57.15:7000 192.168.57.15:7001 192.168.57.16:7000 192.168.57.16:7001; captures/q57-rack-tls-dc1/tls-dse-node-1.lab.txt
- dse-node-2.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from  on 7001 and to 192.168.57.11:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-dc1/tls-dse-node-2.lab.txt
- dse-node-3.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-dc1/tls-dse-node-3.lab.txt
- dse-node-4.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-dc1/tls-dse-node-4.lab.txt
- dse-node-5.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.16:7000; captures/q57-rack-tls-dc1/tls-dse-node-5.lab.txt
- dse-node-6.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from 192.168.57.11 on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q57-rack-tls-dc1/tls-dse-node-6.lab.txt

**Step 4** — forwarding check (only dse-node-1 as DSE coordinator): as expected.

- failed=0
- RESULT: 25 passed, 0 failure(s), 0 known issue(s)

**Step 5** — canaries since section 3, mark q57-rack-m2, oom: as expected per "The canaries at an upgrade or a restart" exception.

- local-quorum: totals: writes=11827, reads=11827, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2, cas_writes=2956, serial_reads=2956, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-2.lab was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 1 time(s)
- quorum: totals: writes=6326, reads=6326, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2, cas_writes=1581, serial_reads=1579, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-2.lab was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 1 time(s)
- each-quorum: totals: writes=6309, reads=6309, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=2, cas_writes=1577, serial_reads=1577, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-2.lab was unavailable 1 time(s); coordinator dse-node-3.lab was unavailable 1 time(s)
- oom: node 1–6: kernel OOM kills 0

---


### Section 5 — M2, M3 and the views with `dc1` running both products

Section start: 2026-10-15 12:44:56 UTC

*(Noted at review, 2026-10-15: the UTC time of each step was not recorded in this section.)*

**Step 1** — memory, m2-checks at multi-dc levels: as expected.

- MEMORY OK, containers: 0
- failed=0
- coordinators: dse-node-1.lab dc1 dse 4.0.0.6926, dse-node-2.lab dc1 hcd 5.0.7.0-SNAPSHOT, dse-node-3.lab dc1 hcd 5.0.7.0-SNAPSHOT, dse-node-4.lab dc2 hcd 5.0.7.0-SNAPSHOT, dse-node-5.lab dc2 hcd 5.0.7.0-SNAPSHOT, dse-node-6.lab dc2 hcd 5.0.7.0-SNAPSHOT
- levels: multi-dc
- check: RESULT: 1281 passed, 0 failure(s), 0 known issue(s)
- FAIL/UNEXPECTED/KNOWN lines: 0
- canary over the check: RESULT: GREEN
- cr (since q57-rack-m2, mark q57-rack-m3): local-quorum GREEN, quorum GREEN, each-quorum GREEN; oom: node 1–6: kernel OOM kills 0

**Step 2** — m3-checks: as expected. 1 KNOWN line (decision 3t), errors 0 on all coordinators.

- failed=0
- check: RESULT: 69 passed, 0 failure(s), 1 known issue(s)
- FAIL/UNEXPECTED/KNOWN lines: 1
- KNOWN  LWT: no SERIAL read through HCD 2.0 answered with a CAS write timeout: got 7, expected 0; decision 3t: under contention HCD 2.0 reports the unknown result of a SERIAL read's Paxos round as a write timeout of write type CAS where DSE answers a read timeout (runbook section 0)
- canary over the check: RESULT: GREEN
- dse-node-1.lab: applied 49, not applied 9, unknown outcome 1, SERIAL read timeouts 1, SERIAL reads with a CAS write timeout 0, errors 0
- dse-node-2.lab: applied 32, not applied 20, unknown outcome 7, SERIAL read timeouts 0, SERIAL reads with a CAS write timeout 1, errors 0
- dse-node-3.lab: applied 41, not applied 14, unknown outcome 3, SERIAL read timeouts 0, SERIAL reads with a CAS write timeout 2, errors 0
- dse-node-4.lab: applied 46, not applied 8, unknown outcome 5, SERIAL read timeouts 0, SERIAL reads with a CAS write timeout 1, errors 0
- dse-node-5.lab: applied 36, not applied 17, unknown outcome 5, SERIAL read timeouts 0, SERIAL reads with a CAS write timeout 2, errors 0
- dse-node-6.lab: applied 45, not applied 12, unknown outcome 2, SERIAL read timeouts 0, SERIAL reads with a CAS write timeout 1, errors 0
- dse-node-1.lab: 100 increments acknowledged, 0 unknown, 0 errors
- dse-node-2.lab: 100 increments acknowledged, 0 unknown, 0 errors
- dse-node-3.lab: 100 increments acknowledged, 0 unknown, 0 errors
- dse-node-4.lab: 100 increments acknowledged, 0 unknown, 0 errors
- dse-node-5.lab: 100 increments acknowledged, 0 unknown, 0 errors
- dse-node-6.lab: 100 increments acknowledged, 0 unknown, 0 errors
- cr (since q57-rack-m3, mark q57-rack-views): local-quorum GREEN, quorum GREEN, each-quorum GREEN; oom: node 1–6: kernel OOM kills 0

**Step 3** — m1-views-check: as expected.

- failed=0
- PASS  view count at ALL, DSE coordinator equals CC5 coordinator (5000)
- PASS  write through CC5, view row seen through DSE (1)
- PASS  delete of v through CC5, view row gone on DSE (0)
- PASS  TTL'd v through CC5, visible on DSE (1)
- PASS  TTL'd v expired on DSE (0)
- PASS  TTL'd v expired on CC5 (0)
- PASS  write through DSE, view row seen through CC5 (1)
- PASS  change of v through DSE, old view row gone on CC5 (0)
- PASS  change of v through DSE, new view row on CC5 (1)
- PASS  change of v through DSE, new view row on DSE (1)
- PASS  view count back to the start, DSE coordinator (5000)
- PASS  view count back to the start, CC5 coordinator (5000)
- RESULT: 0 failure(s)
- cr (since q57-rack-views, mark q57-rack-last): local-quorum GREEN, quorum GREEN, each-quorum GREEN; oom: node 1–6: kernel OOM kills 0

**Step 4** — verify counts: as expected. 24 count lines correct (types_all 300, wide/wide_by_v 5000, ttl_tomb 147, lwt/batched_a/batched_b/counters 100).

---


### Section 6 — The last node: `dse-node-1`, with DSE's legacy TLS port on

Section start: 2026-10-15 12:54:53 UTC

*(Noted at review, 2026-10-15: the UTC time of each step was not recorded in this section.)*

**Step 1** — memory: as expected. MEMORY OK (2048), containers: 0. T=rack: "not section 8: skipped".

**Step 2** — upgrade dse-node-1 (last DSE node, seed of dc1): as expected.

- recap: 7 host line(s), failed=0, unreachable=0
- Upgraded 1 node(s): ['dse-node-1.lab']
- RESULT: GREEN (canary-preflight, after-dse-node-1)

**Step 3** — TLS evidence with all nodes upgraded, still DSE_6: as expected.

- failed=0
- dse-node-1.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from  on 7001 and to 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-last/tls-dse-node-1.lab.txt
- dse-node-2.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from  on 7001 and to 192.168.57.11:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-last/tls-dse-node-2.lab.txt
- dse-node-3.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from  on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.14:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-last/tls-dse-node-3.lab.txt
- dse-node-4.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from  on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.15:7000 192.168.57.16:7000; captures/q57-rack-tls-last/tls-dse-node-4.lab.txt
- dse-node-5.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from  on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.16:7000; captures/q57-rack-tls-last/tls-dse-node-5.lab.txt
- dse-node-6.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000, 7001], sees 6 node(s) UN, INFO line present (expected), connected from  on 7001 and to 192.168.57.11:7000 192.168.57.12:7000 192.168.57.13:7000 192.168.57.14:7000 192.168.57.15:7000; captures/q57-rack-tls-last/tls-dse-node-6.lab.txt

**Step 4** — forwarding check, all nodes upgraded: as expected.

- failed=0
- RESULT: 25 passed, 0 failure(s), 0 known issue(s)

**Step 5** — canaries since section 5, mark q57-rack-drop, oom: as expected per "The canaries at an upgrade or a restart" exception.

- local-quorum: totals: writes=7226, reads=7226, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1, cas_writes=1806, serial_reads=1806, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-1.lab was unavailable 1 time(s)
- quorum: totals: writes=3870, reads=3870, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1, cas_writes=968, serial_reads=968, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-1.lab was unavailable 1 time(s)
- each-quorum: totals: writes=3868, reads=3868, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=1, cas_writes=967, serial_reads=967, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-1.lab was unavailable 1 time(s)
- oom: node 1–6: kernel OOM kills 0

---


### Section 7 — The flag drop and F3 under TLS (runbook section 5)

Section start: 2026-10-15 13:02:54 UTC

*(Noted at review, 2026-10-15: the UTC time of each step was not recorded in this section.)*

**Step 1** — memory: as expected. MEMORY OK (2048), containers: 0.

**Step 2** — flag drop: as expected.

- recap: 8 host line(s), failed=0, unreachable=0
- dse-node-1.lab (dc1): 12 repair command(s) (one per keyspace) completed in 0:00:07.502988, system_distributed in 0:00:03.338823; Repair completed successfully Repair completed successfully
- dse-node-2.lab (dc1): 12 repair command(s) (one per keyspace) completed in 0:00:05.744240, system_distributed in 0:00:03.400482; Repair completed successfully Repair completed successfully
- dse-node-3.lab (dc1): 12 repair command(s) (one per keyspace) completed in 0:00:05.181254, system_distributed in 0:00:03.185974; Repair completed successfully Repair completed successfully
- dse-node-4.lab (dc2): 12 repair command(s) (one per keyspace) completed in 0:00:05.177857, system_distributed in 0:00:02.393268; Repair completed successfully Repair completed successfully
- dse-node-5.lab (dc2): 12 repair command(s) (one per keyspace) completed in 0:00:05.213763, system_distributed in 0:00:02.779277; Repair completed successfully Repair completed successfully
- dse-node-6.lab (dc2): 12 repair command(s) (one per keyspace) completed in 0:00:05.300269, system_distributed in 0:00:02.793718; Repair completed successfully Repair completed successfully
- RESULT: GREEN (canary-dc-preflight, canary-after-none-{1..6}, canary-final) — 8 GREEN

**Step 3** — TLS evidence after flag drop: listening on [7000] only, INFO line absent (not expected) — as expected. Outbound since last start: (report and continue) — self-connections appear in the plain-to list.

- failed=0
- dse-node-1.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000], sees 6 node(s) UN, INFO line absent (not expected); captures/q57-rack-tls-none/tls-dse-node-1.lab.txt
- dse-node-2.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000], sees 6 node(s) UN, INFO line absent (not expected); captures/q57-rack-tls-none/tls-dse-node-2.lab.txt
- dse-node-3.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000], sees 6 node(s) UN, INFO line absent (not expected); captures/q57-rack-tls-none/tls-dse-node-3.lab.txt
- dse-node-4.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000], sees 6 node(s) UN, INFO line absent (not expected); captures/q57-rack-tls-none/tls-dse-node-4.lab.txt
- dse-node-5.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000], sees 6 node(s) UN, INFO line absent (not expected); captures/q57-rack-tls-none/tls-dse-node-5.lab.txt
- dse-node-6.lab (cc5): internode_encryption rack, legacy_ssl_storage_port_enabled false, listening on [7000], sees 6 node(s) UN, INFO line absent (not expected); captures/q57-rack-tls-none/tls-dse-node-6.lab.txt
- dse-node-1.lab outbound since its last start: 27 encrypted, 8 unencrypted; plain to: 192.168.57.11 192.168.57.12 **(report and continue: list includes self-address .11; expected only .12)**
- dse-node-2.lab outbound since its last start: 27 encrypted, 4 unencrypted; plain to: 192.168.57.11 192.168.57.12 **(report and continue: list includes self-address .12; expected only .11)**
- dse-node-3.lab outbound since its last start: 25 encrypted, 1 unencrypted; plain to: 192.168.57.13 **(report and continue: self-address .13; expected none)**
- dse-node-4.lab outbound since its last start: 15 encrypted, 8 unencrypted; plain to: 192.168.57.14 192.168.57.15 **(report and continue: list includes self-address .14; expected only .15)**
- dse-node-5.lab outbound since its last start: 15 encrypted, 4 unencrypted; plain to: 192.168.57.14 192.168.57.15 **(report and continue: list includes self-address .15; expected only .14)**
- dse-node-6.lab outbound since its last start: 15 encrypted, 1 unencrypted; plain to: 192.168.57.16 **(report and continue: self-address .16; expected none)**
- *(Added at review, 2026-10-15: each node's own address is its connection to itself, which HCD 2.0 opens for messages
  addressed to the node and leaves plain under `rack` (same rack); it never leaves the host. Not a product finding:
  `collect/REVIEW-ROUND3.md`, A57 §1.)*

**Step 4** — final counts, canaries stopped, views, oom: as expected per "The canaries at an upgrade or a restart" exception (every node restarted twice).

- verify: failed=0
- local-quorum: totals: writes=61480, reads=61480, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=12, cas_writes=15270, serial_reads=15370, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-1.lab was unavailable 2 time(s); coordinator dse-node-2.lab was unavailable 2 time(s); coordinator dse-node-3.lab was unavailable 2 time(s); coordinator dse-node-4.lab was unavailable 2 time(s); coordinator dse-node-5.lab was unavailable 2 time(s); coordinator dse-node-6.lab was unavailable 2 time(s)
- quorum: totals: writes=33352, reads=33352, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=12, cas_writes=8290, serial_reads=8336, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-1.lab was unavailable 2 time(s); coordinator dse-node-2.lab was unavailable 2 time(s); coordinator dse-node-3.lab was unavailable 2 time(s); coordinator dse-node-4.lab was unavailable 2 time(s); coordinator dse-node-5.lab was unavailable 2 time(s); coordinator dse-node-6.lab was unavailable 2 time(s)
- each-quorum: totals: writes=33277, reads=33277, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=12, cas_writes=8270, serial_reads=8319, cas_failures=0, cas_wrong=0 RESULT: RED: coordinator dse-node-1.lab was unavailable 2 time(s); coordinator dse-node-2.lab was unavailable 2 time(s); coordinator dse-node-3.lab was unavailable 2 time(s); coordinator dse-node-4.lab was unavailable 2 time(s); coordinator dse-node-5.lab was unavailable 2 time(s); coordinator dse-node-6.lab was unavailable 2 time(s)
- Six lines `6 UN; DN:` (nothing after DN)
- oom: node 1–6: kernel OOM kills 0

---



### End

Section 8 skipped: less than 4 hours remaining after section 7 was pushed (rack-7-drop at approximately 13:25 UTC, 2026-10-15).

The last cluster left running is the `rack` cluster (internode_encryption: rack) after the flag drop (section 7); all six nodes are HCD 2.0 at NONE compatibility.

### Post-review (2026-10-15)

**Step 1** (2026-10-15 15:50:39 UTC) — pull, lab at 7cd879f, last commit `4d87f1b53e DSE 6 compatibility docs: A57 reviewed, internode TLS rack across data centers to the flag drop passes`: as expected.

**Step 2** (2026-10-15 15:50:39 UTC) — HCD 2.0 log archives and connection lines:

```
node 1: system.log
node 2: system.log
node 3: system.log
node 4: system.log
node 5: system.log
node 6: system.log
node 1: 56 inbound messaging, 54 outbound, first line 2026-10-15T12:57:47
node 2: 60 inbound messaging, 63 outbound, first line 2026-10-15T12:33:06
node 3: 58 inbound messaging, 59 outbound, first line 2026-10-15T12:38:06
node 4: 62 inbound messaging, 62 outbound, first line 2026-10-15T12:23:52
node 5: 64 inbound messaging, 71 outbound, first line 2026-10-15T12:13:21
node 6: 63 inbound messaging, 68 outbound, first line 2026-10-15T12:18:48
```

**Step 3** (2026-10-15 ~15:51 UTC) — FWD_FRM dumps from section 1 captures:

```
node 4: a6e1221d304aedb9687e92ca2cfd55e23f51396941f6bb21f23eecb82e2e040a
packets dumped with FWD_FRM: 32
node 5: ee349f4589f08aed4efc26ca6302b25ccfde8289cff436c9a23ed123fa1a7e64
packets dumped with FWD_FRM: 16
node 6: f6d5b8187b223537de00b79c47d08354303cf7579de27f11d81a979c9bc07d1c
packets dumped with FWD_FRM: 16
```

Checksums match A57 section 1 step 6. Archives in `captures/q57-rack-logs/`; dump files in `captures/q57-6926/post-review/`. Section 1 pcap files remain in `captures/q57-none-fwd/`.
