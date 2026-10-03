# Lab verification of the Paxos state fix (milestone M4, 2026-10-03)

The three lab nodes ran this software in `NONE` with DSE 6.8.65's rows still in `system.paxos`.

* `lwt-before-fix.txt` (`lwt-before-fix.cql`): 11:13 UTC, build `8545e7931e` (no fix): a `SERIAL` read of `lab.lwt`
  through node 1 times out with 0 responses. Its last line is the md5 of the fixed jar, staged on the node for the
  install that followed.
* The fixed build was `8545e7931e` with `3d2a40db90` merged (a local merge, not pushed; its non-test code equals
  umbrella `1c3056b3ae`, which differs only in `DsePaxosStateTest` and `DseFixtures`). That jar was installed on the
  three nodes, one at a time (jar replaced, drain, stop, start, configuration unchanged); the last restart was before
  13:34 UTC.
* `lwt-final2-via-node-<n>.txt` (`lwt-final2-via-node-<n>.cql`): 13:36 UTC, through each node, on partitions that hold
  DSE's rows in `system.paxos` (ids 3, 7 and 12 of `lab.lwt`, committed by DSE; ids 1740459002, 1742098002 and
  1742180002 of `bbtest.t`, rounds that changed nothing, so their `SERIAL` read returns no row): a `SERIAL` read, a CAS
  (`UPDATE … IF v = 2`, applied, `v` read back as 3), then `INSERT … IF NOT EXISTS` and `DELETE … IF EXISTS` (both
  applied). Every statement completed without timeout or error.
* `repair-final2.txt`: through node 3, `nodetool repair` of `lab` and `bbtest`, each `--paxos-only`, full and
  incremental: 6 commands, all "Repair completed successfully".
* `error-counts-final2.txt`: ERROR events in `system.log` of each node before and since 13:34 UTC: none since. The
  counts before include the pre-fix flood (523 800 and 540 002 ERROR events on nodes 1 and 2) and node 3's 28, which
  include the pre-fix decoding failures and those of its 12:45 UTC start, which a deleted row of `system.paxos` broke
  (fixed in the same commit).

The cqlsh warning about a password on the command line is printed by the tool; no password is in these files.
