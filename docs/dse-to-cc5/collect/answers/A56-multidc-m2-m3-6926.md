# Answers to Q56 — M2 and M3 across data centers: every consistency level, paging, batches, views (DSE 6.9.26, two data centers)

| | |
|---|---|
| Questionnaire | `Q56-multidc-m2-m3-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `fa15ef2ba82` |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-12 |
| Completeness | sections 1–5 answered |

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

---


