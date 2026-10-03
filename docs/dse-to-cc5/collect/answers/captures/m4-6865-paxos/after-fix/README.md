# Lab verification of the Paxos state fix (milestone M4, 2026-10-03)

The three lab nodes ran this software in `NONE` with DSE 6.8.65's rows still in `system.paxos`.

* `lwt-before-fix.txt`: 11:13 UTC, build `8545e7931e` (no fix): a `SERIAL` read of `lab.lwt` through node 1 times
  out with 0 responses.
* The fixed build, `4798146db2` (`8545e7931e` with `3d2a40db90` merged, not pushed; same code as umbrella
  `1c3056b3ae`), was installed on one node at a time (jar replaced, drain, stop, start, configuration unchanged); the
  last restart was before 13:34 UTC.
* `lwt-final2-via-node-<n>.txt`: 13:36 UTC, through each node: `SERIAL` read, CAS (`UPDATE … IF`) and
  `INSERT … IF NOT EXISTS` / `DELETE … IF EXISTS` on partitions of `lab.lwt` and `bbtest.t` that hold DSE's rows; every
  statement applied or returned rows.
* `repair-final2.txt`: through node 3, `nodetool repair` of `lab` and `bbtest`, each `--paxos-only`, full and
  incremental: 6 commands, all "Repair completed successfully".
* `error-counts-final2.txt`: ERROR events in `system.log` of each node before and since 13:34 UTC: none since. The
  counts before include the pre-fix flood (523 800 and 540 002 ERROR events on nodes 1 and 2) and node 3's 28 errors
  of the 12:45 UTC start that a deleted row of `system.paxos` broke (fixed in the same commit).

The cqlsh warning about a password on the command line is printed by the tool; no password is in these files.
