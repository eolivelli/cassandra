# Q35 — Follow-up on A32–A34

Thank you: M1 on 6.9.26 is reached (`../REVIEW-ROUND3.md`). Three follow-ups; the first is a lab run, the others
source questions.

### Q35.01 — The HCD 2.0 restarts during the soak, and a clean soak
1. From node 3's `/var/log/cassandra/system.log` of 2026-09-28, paste the full lines (first 20 lines of each stack)
   of the `COMMIT-LOG-ALLOCATOR` exception, of `JVM state determined to be unstable` and of `Exception encountered
   during startup`, with their times, and say which of your actions came just before each (the Q32 playbook's
   drain, its `systemctl restart dse`, your manual `cc5` restart).
2. Then a clean soak: bring node 3 back to HCD 2.0 with `upgrade-node.yml` (after `rollback-node.yml` if it is on DSE),
   using the current `dse-to-cc5-integration` build, and run **no other playbook** for at least two hours. Report
   T0, the end time, `m1-logs.yml` from T0 (all three `Report` blocks and node 3's ERROR section) and
   `verify.yml -e lab_count_consistency=ALL`.

### Q35.02 — Schema pulls from DSE 6.9
The upgraded node answered 7103 schema pulls from the two DSE 6.9.26 nodes in about four hours (DSE 6.8.65: 151 in
six hours). From the source: how often does DSE 6.9 retry a schema pull towards a peer whose schema version differs
and whose answer is empty, what does it log each time (level, text), and is there a back-off or a setting that
controls it?

### Q35.03 — HINT acknowledgement at the OSS dialect
A03 said HINT is one-way at the OSS dialect; A33 Q33.03 says `HINT` is an `AckedRequest` that DSE acknowledges with
an empty payload. Which one holds **for a HINT received from, and sent to, a peer at `OSS_3014`**: does DSE send an
acknowledgement message to an OSS-dialect peer (which verb id, what payload), and does its dispatcher wait for one
from an OSS-dialect peer? State which of the two earlier answers was wrong.
