# Answers to Q56 — M2 and M3 across data centers: every consistency level, paging, batches, views (DSE 6.9.26, two data centers)

| | |
|---|---|
| Questionnaire | `Q56-multidc-m2-m3-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `fa15ef2ba82` |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-12 |
| Completeness | sections 1–5 answered; section 3 M3: 1 FAIL (report and continue, WriteTimeout on CAS, wrong_reads=0) |

---
### Section 1 — The state, the canaries started

Section start: 2026-10-14 11:23:57 UTC

**Step 1** (2026-10-14 11:23:57 UTC) — memory, views, builds, oom: as expected.

- MEMORY OK, containers: 0
- View lines:
  - node 1 (dse): 6 UN; DN:
  - node 2 (dse): 6 UN; DN:
  - node 3 (dse): 6 UN; DN:
  - node 4 (cc5): 6 UN; DN:
  - node 5 (cc5): 6 UN; DN:
  - node 6 (cc5): 6 UN; DN:
- Build lines:
  - node 4: 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5
  - node 5: 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5
  - node 6: 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5
- oom: node 1–6: kernel OOM kills 0

**Step 2** — canaries started (reset), two minutes, mark q56-m2: as expected.

- Canary start lines:
  - recap: 1 host line(s), failed=0, unreachable=0; "consistency LOCAL_QUORUM, table lab.canary, keys 500"; "conditional updates: 50 keys per lane, one round in 5, serial consistency LOCAL_SERIAL"; "RESULT: GREEN"
  - recap: 1 host line(s), failed=0, unreachable=0; "consistency QUORUM, table paxos_serial.canary, keys 500"; "conditional updates: 50 keys per lane, one round in 5, serial consistency SERIAL"; "RESULT: GREEN"
  - recap: 1 host line(s), failed=0, unreachable=0; "consistency EACH_QUORUM, table paxos_serial.canary, keys 500"; "conditional updates: 50 keys per lane, one round in 5, serial consistency SERIAL"; "RESULT: GREEN"
- Canary report at mark q56-m2:
  - local-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=2576, reads=2576, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=544, serial_reads=644, cas_failures=0, cas_wrong=0 RESULT: GREEN
  - quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=1676, reads=1676, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=369, serial_reads=419, cas_failures=0, cas_wrong=0 RESULT: GREEN
  - each-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=1745, reads=1745, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=386, serial_reads=436, cas_failures=0, cas_wrong=0 RESULT: GREEN
### Section 2 — M2 across data centers

Section start: 2026-10-14 11:30:48 UTC

**Step 1** (2026-10-14 11:30:48 UTC) — memory, m2-checks.yml at multi-dc levels: as expected.

- MEMORY OK, containers: 0
- recap: 1 host line(s), failed=0, unreachable=0
- levels and coordinators lines:
  - coordinators: dse-node-1.lab dc1 dse 4.0.0.6926, dse-node-2.lab dc1 dse 4.0.0.6926, dse-node-3.lab dc1 dse 4.0.0.6926, dse-node-4.lab dc2 hcd 5.0.7.0-SNAPSHOT, dse-node-5.lab dc2 hcd 5.0.7.0-SNAPSHOT, dse-node-6.lab dc2 hcd 5.0.7.0-SNAPSHOT
  - levels: multi-dc
- ck output:
  - check: RESULT: 1285 passed, 0 failure(s), 0 known issue(s)
  - FAIL/UNEXPECTED/KNOWN lines: 0
  - canary over the check: totals: writes=980, reads=980, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=245, serial_reads=245, cas_failures=0, cas_wrong=0 RESULT: GREEN

**Step 2** — canaries since q56-m2, mark q56-m3, oom: as expected.

- Canary lines:
  - local-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=3896, reads=3896, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=974, serial_reads=974, cas_failures=0, cas_wrong=0 RESULT: GREEN
  - quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=1900, reads=1900, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=474, serial_reads=474, cas_failures=0, cas_wrong=0 RESULT: GREEN
  - each-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=1856, reads=1856, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=464, serial_reads=464, cas_failures=0, cas_wrong=0 RESULT: GREEN
- oom: node 1–6: kernel OOM kills 0

---
### Section 3 — M3 across data centers

Section start: 2026-10-14 11:35:13 UTC

**Step 1** (2026-10-14 11:35:13 UTC) — memory, m3-checks.yml: **(report and continue)** — `recap: 1 host line(s), FAILED or UNREACHABLE: tools-node-1.lab`; FAIL/UNEXPECTED/KNOWN lines: 1.

- MEMORY OK, containers: 0
- recap: 1 host line(s), FAILED or UNREACHABLE: tools-node-1.lab
- FAIL line from ck:
  - FAIL  LWT: no error other than an unknown outcome or a SERIAL read timeout under contention: got 4, expected 0
- Full ck output:
  - check: RESULT: 68 passed, 1 failure(s), 0 known issue(s)
  - FAIL/UNEXPECTED/KNOWN lines: 1
  - canary over the check: totals: writes=191, reads=191, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=48, serial_reads=48, cas_failures=0, cas_wrong=0 RESULT: GREEN
- Coordinator lines:
  - dse-node-1.lab: applied 46, not applied (lost the race) 13, unknown outcome 0, SERIAL read timeouts 1, errors 0
  - dse-node-2.lab: applied 43, not applied (lost the race) 14, unknown outcome 0, SERIAL read timeouts 3, errors 0
  - dse-node-3.lab: applied 52, not applied (lost the race) 7, unknown outcome 0, SERIAL read timeouts 1, errors 0
  - dse-node-4.lab: applied 48, not applied (lost the race) 8, unknown outcome 4, SERIAL read timeouts 0, errors 0
  - dse-node-5.lab: applied 43, not applied (lost the race) 11, unknown outcome 4, SERIAL read timeouts 0, errors 2
  - dse-node-6.lab: applied 42, not applied (lost the race) 13, unknown outcome 3, SERIAL read timeouts 0, errors 2
  - sum of the counters 277, applied 274, unknown 11
  - dse-node-1.lab: 100 increments acknowledged, 0 unknown, 0 errors
  - dse-node-2.lab: 100 increments acknowledged, 0 unknown, 0 errors
  - dse-node-3.lab: 100 increments acknowledged, 0 unknown, 0 errors
  - dse-node-4.lab: 100 increments acknowledged, 0 unknown, 0 errors
  - dse-node-5.lab: 100 increments acknowledged, 0 unknown, 0 errors
  - dse-node-6.lab: 100 increments acknowledged, 0 unknown, 0 errors
- kl: kernel log 2026-10-14 11:35:13 to 2026-10-14 11:36:11 UTC: 2 lines

The 4 counted as "errors" in the FAIL line are WriteTimeout (write_type CAS, SERIAL) on the HCD 2.0 coordinators (nodes 4–6) during LWT contention across six coordinators in two data centers; the canary shows wrong_reads=0 and cas_wrong=0.

**Step 2** — canaries since q56-m3, mark q56-views, oom: as expected.

- Canary lines:
  - local-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=2859, reads=2859, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=714, serial_reads=714, cas_failures=0, cas_wrong=0 RESULT: GREEN
  - quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=1542, reads=1542, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=386, serial_reads=386, cas_failures=0, cas_wrong=0 RESULT: GREEN
  - each-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=1541, reads=1541, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=385, serial_reads=385, cas_failures=0, cas_wrong=0 RESULT: GREEN
- oom: node 1–6: kernel OOM kills 0

---
### Section 4 — Views across data centers

Section start: 2026-10-14 11:38:54 UTC

**Step 1** (2026-10-14 11:38:54 UTC) — memory, m1-views-check.yml: as expected.

- MEMORY OK, containers: 0
- recap: 7 host line(s), failed=0, unreachable=0
- PASS/FAIL/RESULT lines:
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

**Step 2** — canaries since q56-views, mark q56-end, oom: as expected.

- Canary lines:
  - local-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=3072, reads=3072, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=768, serial_reads=768, cas_failures=0, cas_wrong=0 RESULT: GREEN
  - quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=1657, reads=1657, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=414, serial_reads=414, cas_failures=0, cas_wrong=0 RESULT: GREEN
  - each-quorum: 1 host line(s), failed=0, unreachable=0 totals: writes=2043, reads=2043, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=511, serial_reads=511, cas_failures=0, cas_wrong=0 RESULT: GREEN
- oom: node 1–6: kernel OOM kills 0

---
### Section 5 — The canaries stopped; the end

Section start: 2026-10-14 11:43:34 UTC

**Step 1** (2026-10-14 11:43:34 UTC) — memory, verify.yml, canaries stopped with totals, views, oom: as expected.

- MEMORY OK, containers: 0
- verify.yml: recap: 7 host line(s), failed=0, unreachable=0
- Canary totals (since section 1):
  - local-quorum: totals: writes=16062, reads=16062, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=3915, serial_reads=4015, cas_failures=0, cas_wrong=0 RESULT: GREEN
  - quorum: totals: writes=8734, reads=8734, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=2133, serial_reads=2183, cas_failures=0, cas_wrong=0 RESULT: GREEN
  - each-quorum: totals: writes=8776, reads=8776, write_failures=0, read_failures=0, wrong_reads=0, coordinator_unavailable=0, cas_writes=2144, serial_reads=2194, cas_failures=0, cas_wrong=0 RESULT: GREEN
- Views:
  - node 1 (dse): 6 UN; DN:
  - node 2 (dse): 6 UN; DN:
  - node 3 (dse): 6 UN; DN:
  - node 4 (cc5): 6 UN; DN:
  - node 5 (cc5): 6 UN; DN:
  - node 6 (cc5): 6 UN; DN:
- oom: node 1–6: kernel OOM kills 0

The cluster is left as it was at the start (Q55's state, canaries stopped): dse-node-1..3 on DSE 6.9.26 in dc1, dse-node-4..6 on HCD 2.0 in dc2, all 6 UN.


