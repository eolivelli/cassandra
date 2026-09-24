# Q29 — The `t` sstable components and the two ignored log files

Two small fixes to A28 (see `REVIEW-ROUND2.md`, section A28). Files under
`collect/answers/captures/dse-6.9.26-0c77b67/`, a short `A29-….md`, no code.

### Q29.01 — Commit the right sstable
`test-sstable/` still contains the A27 `uuid`-table files (`bb-1-bti-Data.db` is 403 bytes) mixed
with the SAI files of table `t`. Create `test-sstable-t/` and put there **every** component of the
`t` sstable from the same flush (`bb-<n>-bti-*` including the `SAI+ca+*` files, `TOC.txt`, `Digest.crc32`),
taken from the same node. Leave `test-sstable/` as it is (the `uuid` table) but remove the SAI files
from it, or move them to `test-sstable-t/` if they belong to that flush. Give `ls -l` of both
directories in the answer, plus `sstablemetadata` of the `t` file to prove the set is consistent
(`totalRows 295`, `Estimated cardinality 100`).

### Q29.02 — The log files
`startup.log` and `commitlog-sample.log` were skipped by the repository's `.gitignore` (`*.log`).
Commit them as `startup.txt` and `commitlog-sample.txt` (same content).
