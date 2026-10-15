# Answers to Q57 — New clusters: DSE's `FWD_TO` in plain; internode TLS across data centers to the flag drop (DSE 6.9.26)

| | |
|---|---|
| Questionnaire | `Q57-fresh-clusters-tls-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `fa15ef2ba82` (Q55's build) |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-14 |
| Completeness | pending |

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
- == node 4: packets with FWD_TO: 0; packets with FWD_FRM: 3163; packets dumped with FWD_TO: 0; connections: 0;
- == node 5: 192.168.57.11 → 192.168.57.15:7000 535 packet(s) with FWD_TO; 192.168.57.12 → 535:7000 114; 192.168.57.13 → :7000 122; packets with FWD_TO: 1159; packets with FWD_FRM: 1560; packets dumped with FWD_TO: 24; connections: 0;
- == node 6: 192.168.57.11 → 192.168.57.16:7000 533 packet(s) with FWD_TO; 192.168.57.12 → :7000 144; 192.168.57.13 → :7000 131; packets with FWD_TO: 1195; packets with FWD_FRM: 1596; packets dumped with FWD_TO: 24; connections: 0;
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

