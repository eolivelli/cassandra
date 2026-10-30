# L06 — DSE 6.9.26 and 6.8.65 on a development machine: `system_info_encryption`, hints encryption and the preflight's encryption findings

| | |
|---|---|
| Run by | the upgrade owner's team, on a development machine (not the collector's lab); decision 3bz: what does not need DSE's code runs locally |
| Date | 2026-10-30, 16:07 to 16:44 UTC (DSE logs in local time, UTC+1; the times below are UTC unless a log line is quoted) |
| DSE | DSE 6.9.26 (`DSE version: 6.9.26 (6.9.26-0c77b67)`) and DSE 6.8.65 (`DSE version: 6.8.65 (6.8.65-4a7b9eb)`), on `OpenJDK 64-Bit Server VM/11.0.32` |
| Build | the preflight tool of `dse-to-cc5-integration` at `e3750a9afb` (`ant realclean`, then `ant artifacts -Dno-javadoc=true`, JDK 17.0.19), `tools/bin/dsepreflight` of its tarball `dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz`, run on JDK 17.0.19 against the running DSE node with `--dse-home`, `--cassandra-yaml`, `--dse-yaml`, `--rackdc`, `--nodetool` and `--json` (PREFLIGHT.md section 2), after `nodetool flush system_schema` and `nodetool flush system_auth`. No HCD 2.0 node was started for this answer |
| Nodes | per release, two DSE nodes, A `127.0.0.31` and B `127.0.0.32`, one data center, `GossipingPropertyFileSnitch`, NodeSync off; keyspace `l06` with `NetworkTopologyStrategy` `dc1: 2`, table `l06.t (k int PRIMARY KEY, v text)` |
| Settings | on both nodes, before their first start: a system key made with `dsetool createsystemkey 'AES/ECB/PKCS5Padding' 128 system_key` in the node's `system_key_directory`, and `enabled: true` under `system_info_encryption` in `dse.yaml` (the other keys of that block as shipped: `AES`, 128, 64 KB). For the commit log check, on A only: `transparent_data_encryption_options.enabled: true` in `cassandra.yaml` with a JCEKS keystore holding an AES key under the shipped alias `testing:1` (made with `keytool -genseckey`; its password is not recorded) |
| Answers | (1) what `system_info_encryption` encrypts on disk (tables, commit log, hints), the header of an encrypted hints file, whether `transparent_data_encryption_options` changes the hints header, and the preflight's `TDE_TABLE`, `TDE_COMMITLOG` and `HINTS_COMPRESSION` on such nodes; (2) when DSE applies the setting, and the order of the remedy |

**Verdict.** Both releases behave the same where both ran. With `system_info_encryption` on, DSE encrypts the
sstables of `system.batches`, `system.paxos`, `system_backups.backup_stores` and `system_backups.backup_configurations`
(their compression becomes `EncryptingLZ4Compressor`; no other table changes). It also encrypts its commit log segments
and its hints files: their headers record the compression `EncryptingLZ4Compressor`, with parameter names and no key
material. DSE applies the setting only at its start. After it is turned off and DSE restarts, new hints files and
commit log segments are plain, and the four tables' schema goes back to `LZ4Compressor`. Their sstables stay encrypted
until `nodetool upgradesstables -a system batches paxos` and `nodetool upgradesstables -a system_backups` rewrite them.
DSE delivers the old encrypted hints files as long as the key directory is there. Without it, DSE 6.8.65 fails on
them and stops serving (disk failure policy `stop`). The remedy's order in the preflight and the runbook holds where
it ran; two parts did not run (section 2). One detail to add: "the system key" is the whole `system_key_directory`,
its `system/system_table_keytab` included. `transparent_data_encryption_options` encrypts only the commit log; the
hints header stays `{}`. The three findings fire as PREFLIGHT.md describes.

## Why

Section 0 of `RUNBOOK.md` rules out `system_info_encryption`, and the preflight blocks on it with `TDE_TABLE`, and with
`HINTS_COMPRESSION` on the hints files it encrypts, from a reading of DSE's code: which tables and files it encrypts,
and that DSE applies it at its start. HCD 2.0 cannot convert an encrypted DSE hints file. Until this run, no DSE had
been run with the setting, and `HINTS_COMPRESSION` was tested by unit tests only.

## How

Per release, a fresh two-node cluster with the setting on from the first start. Writes went to `l06.t` only: an LWT
(`INSERT … IF NOT EXISTS`, row 0), a logged batch with both nodes up (rows 1 and 2 on DSE 6.9.26, 201 and 202 on DSE
6.8.65), a probe row inserted into `system_backups.backup_stores`, then B stopped and 50 writes at `ONE` through A
(rows 1 to 50), and later 51 to 100 and 101 to 150. On DSE 6.9.26 only, a second logged batch (rows 101 and 102) was
sent while B was down, right after rows 1 to 50; DSE refused it with `Unavailable`. No second batch was sent on DSE
6.8.65. A small reader printed the class each sstable records (the first
field of its `CompressionInfo.db`, for every sstable of the node after a `nodetool flush`), the parameters in the
header of each commit log segment and of each hints file (names only), and the preflight ran at each stage. Then the
setting was turned off as section 2 describes, and B was started.

## 1. What is encrypted, and the preflight (both releases)

**At the start** (both releases, the same three lines):
```
INFO  [DSE main thread] 2026-10-30 17:08:56,150  DseDaemon.java:450 - Saved cache encryption configured
INFO  [DSE main thread] 2026-10-30 17:08:56,263  DseDaemon.java:477 - Commit log encryption configured
INFO  [DSE main thread] 2026-10-30 17:08:56,297  DseDaemon.java:504 - Hints encryption configured
```
DSE also wrote, at the first start, `<system_key_directory>/system/system_table_keytab` (33 bytes) next to
`system_key` (50 bytes).

**Tables.** `SELECT … compression FROM system_schema.tables` lists
`org.apache.cassandra.io.compress.EncryptingLZ4Compressor` with the parameters `chunk_length_in_kb`,
`cipher_algorithm`, `key_provider` (`com.datastax.bdp.cassandra.crypto.LocalFileSystemKeyProviderFactory`),
`secret_key_file` (the `system_table_keytab` above) and `secret_key_strength` for exactly `system.batches`,
`system.paxos`, `system_backups.backup_configurations` and `system_backups.backup_stores`. The `system_backups` rows
are schema replicated across the cluster, with the `secret_key_file` path of the node that wrote them last. The class
each sstable records agrees. After the LWT and the probe row, the sstables of `system.paxos` and
`system_backups.backup_stores` are `EncryptingLZ4Compressor`. On DSE 6.9.26, right after the second batch (rows 101
and 102, refused with `Unavailable` at consistency `TWO`), `nodetool flush system batches` wrote a `system.batches`
sstable, also `EncryptingLZ4Compressor`; a compaction removed it two minutes later. Which batch its rows came from
was not read; rows 101 and 102 were written later anyway, with rows 101 to 150, so the count of section 2, step 5
cannot tell whether DSE replayed that batch. The 27 or 28 other sstables of the node are `LZ4Compressor`. On DSE
6.8.65 the only logged batch (rows 201 and 202, both nodes up) was removed from the batchlog before the flush, so no
`system.batches` sstable was written; its schema has the same class. No sstable of
`system_backups.backup_configurations` was written: it holds no row.

**Commit log segments.** The header of every segment: `compressionClass`
`org.apache.cassandra.io.compress.EncryptingLZ4Compressor`, with `compressionParameters` naming `cipher_algorithm`,
`key_provider`, `secret_key_file` and `secret_key_strength`.

**Hints.** B stopped, 50 writes to `l06.t` at `ONE` through A, then 15 s:

| Release | File | Header |
|---|---|---|
| 6.9.26 | `c794618e-907f-4329-b073-bc943347af98-1793376726292-v1.hints`, 2091 bytes | version `-1`; parameters of 427 bytes: `compression` with `class_name` `org.apache.cassandra.io.compress.EncryptingLZ4Compressor` and `parameters` `cipher_algorithm`, `secret_key_strength`, `key_provider`, `secret_key_file` |
| 6.8.65 | `1a627c7d-c2ad-4c48-afdb-fbdbf021b12d-1793377587080-v1.hints`, 1951 bytes | the same, 427 bytes, the same names and class |

The parameters hold no key, only the names above and the key file's path. **DSE 6.8 encrypts its hints files the same
way as 6.9.**

**`transparent_data_encryption_options.enabled: true`** (A only, `system_info_encryption` off by then, both releases).
The segments' header becomes `encCipher`, `encIV`, `encKeyAlias` (no `compressionClass`): the commit log is
encrypted. The hints files written then (6.9.26: `…-1793377226278-v1.hints`; 6.8.65: `…-1793378598644-v1.hints`) have
parameters `{}`: **this setting adds nothing to the hints header.** With it alone, DSE logs none of the three
`… encryption configured` lines. Turned off again with a restart (DSE 6.9.26, 16:22), the new segments have
parameters `{}`.

**The preflight** (`e3750a9afb`), with `system_info_encryption` on and the encrypted hints file present, the same on
both releases (exit 1, `Result: BLOCKED (3 blocking, 3 warnings, 4 notes)`; the warnings `AUTH_CONFIG_CHANGE`,
`PENDING_HINTS` and `LIVE_STATUS` (B down), the notes `DSE_RELEASE`, `NO_ROLE_PERMISSIONS`, `SSTABLES_ONLY` and
`LIVE_COMMAND_UNKNOWN`, DSE's `nodetool` having no `listpendinghints`):
```
  [TDE_TABLE] system_info_encryption.enabled is true in dse.yaml: DSE encrypts the tables system.batches, system.paxos, system_backups.backup_stores and system_backups.backup_configurations, its commit log, its saved caches and its hints files; encryption is out of scope of this upgrade
      What to do: set enabled: false under system_info_encryption in dse.yaml; restart DSE on every node, with the system key still in place, so that DSE replays the commit log segments written before and writes its commit log, saved caches and hints files unencrypted from then on (HCD 2.0 skips a saved cache it cannot read); then run nodetool upgradesstables -a system batches paxos and nodetool upgradesstables -a system_backups on every node, so that those tables are rewritten unencrypted (this tool does not check that the rewrite is done); and keep the system key in place until the rewrite is done and, with every node up, DSE has delivered the hints files written before, which stay encrypted (this tool names those left, under HINTS_COMPRESSION); all of it before the first node of the cluster is upgraded
  [TDE_TABLE] encrypted (TDE) tables: system.batches (compression class org.apache.cassandra.io.compress.EncryptingLZ4Compressor), system.paxos (compression class org.apache.cassandra.io.compress.EncryptingLZ4Compressor), system_backups.backup_configurations (compression class org.apache.cassandra.io.compress.EncryptingLZ4Compressor), system_backups.backup_stores (compression class org.apache.cassandra.io.compress.EncryptingLZ4Compressor); the upgrade applies to clusters without encrypted tables or views
      What to do: decrypt them on DSE (ALTER TABLE ... WITH compression = {'class': 'LZ4Compressor'}, then nodetool upgradesstables -a on every node) before the upgrade
  [HINTS_COMPRESSION] DSE hints files written compressed or encrypted (the parameters their header records): c794618e-907f-4329-b073-bc943347af98-1793376726292-v1.hints (compression); HCD 2.0 cannot convert such a file at its start: it keeps the file and does not deliver its hints
      What to do: DSE writes such files while its cassandra.yaml sets hints_compression, or while dse.yaml sets enabled: true under system_info_encryption, with which DSE encrypts its hints files through their compression (the header records the encryption as a compression): remove hints_compression from DSE's cassandra.yaml and set enabled: false under system_info_encryption in dse.yaml, each one that is set, and restart DSE on this node, so that the hints files it writes from then on are neither compressed nor encrypted; the files written before keep their compression or encryption: with every node up, and for encrypted files the system key still in place, wait until DSE has delivered them and they are gone, before the first node of the cluster is upgraded, then run this tool again; if system_info_encryption was enabled, it also encrypted the tables system.batches, system.paxos, system_backups.backup_stores and system_backups.backup_configurations: once DSE runs with it off on every node, run nodetool upgradesstables -a system batches paxos and nodetool upgradesstables -a system_backups on every node, with the system key still in place, before the first node of the cluster is upgraded (this tool does not check that the rewrite is done)
```
With `transparent_data_encryption_options.enabled: true` (and `system_info_encryption` off), both releases,
`Result: BLOCKED (1 blocking, …)`:
```
  [TDE_COMMITLOG] transparent_data_encryption_options.enabled is true in DSE's cassandra.yaml: the commit log DSE writes is encrypted; encryption is out of scope of this upgrade, and HCD 2.0's replay of DSE's commit log was not validated with encrypted segments
      What to do: set enabled: false under transparent_data_encryption_options and restart DSE on every node, with the keystore that section names still in place, so that DSE replays the commit log segments written before and writes its segments unencrypted from then on, before the upgrade
```
Neither the screen report nor the JSON holds the keystore password or any key (searched for the password).

**Confirms**:
* PREFLIGHT.md's `TDE_TABLE` row: the four tables, "their commit log, their saved caches and their hints files"
  (saved caches: DSE's start line only, no saved cache file was inspected);
* its `TDE_COMMITLOG` row: "The code of DSE 6.8.65 and 6.9.26 encrypts its hints files with `system_info_encryption`
  in `dse.yaml`, not with this setting";
* its `HINTS_COMPRESSION` row: "DSE encrypts its hints files while `dse.yaml` sets `enabled: true` under
  `system_info_encryption`, through an encrypting compressor that the header records as the file's compression". Only
  the branch of encrypted files ran: `hints_compression` in `cassandra.yaml` was never set, so the row's *(Not
  validated: unit tests only; DSE was not run with the settings …)* still holds for that branch. The same goes for the
  mark *(not validated, unit tests only)* of `RUNBOOK.md` section 1, "Required DSE release", of appendix A.11's
  `HINTS_COMPRESSION` and of appendix B's `HINTS_COMPRESSION` row;
* `RUNBOOK.md` section 0: "with it DSE also encrypts the tables `system.batches`, `system.paxos`,
  `system_backups.backup_stores` and `system_backups.backup_configurations`, its commit log, saved caches and hints
  files". Seen at runtime on both releases, except the saved caches (not inspected).

**Remarks on the texts.**
* `HINTS_COMPRESSION` names the file with `(compression)`, the top-level parameter only. PREFLIGHT.md says "the names
  of its parameters", which holds, as `compression` is the only one.
* The second `TDE_TABLE` finding (tables found by their schema) lists the four system tables, with the remedy for user
  tables: `ALTER TABLE … WITH compression = {'class': 'LZ4Compressor'}`. For these tables DSE resets the schema itself
  at the restart with the setting off (section 2, step 2). The remedy that applies to them is the first finding's;
  the second finding's could lead an operator to an `ALTER` of a system table (not tried).
* Once the setting is off and DSE restarted, the tool no longer reports `TDE_TABLE`, although sstables of
  `system.paxos` and `system_backups.backup_stores` were still encrypted (section 2, step 3). That is what PREFLIGHT.md
  says ("it no longer blocks once the setting is off, and checks neither that the rewrite is done …").
* `LIVE_COMMAND_UNKNOWN`: PREFLIGHT.md says "(DSE 6.8 has no `listpendinghints`)". DSE 6.9.26's `nodetool` lacks it
  too (the note fired on both releases).

## 2. When DSE applies the setting, and the remedy's order (both releases)

The sequence, run on each release with B down and an encrypted hints file for B on A:

1. **`enabled: false` in `dse.yaml` on both nodes, no restart** (6.9.26 at 16:13:50; 6.8.65 at 16:27): rows 51 to 100
   written at `ONE`. The writes went into **the same encrypted file** (6.9.26: 2091 to 3575 bytes, same name, same
   header; 6.8.65: 1951 to 3419 bytes). No new file, and the commit log segments stayed `EncryptingLZ4Compressor`. The
   setting is read only at DSE's start.
2. **Restart of A** (`nodetool drain`, stop, start; the system key in place; 6.9.26 at 16:14). The log has none of
   the three `… encryption configured` lines. Then rows 101 to 150: **a new hints file with parameters `{}`** (6.9.26:
   `…-1793376962096-v1.hints`; 6.8.65: `…-1793377743323-v1.hints`). The old encrypted file is closed (its `.crc32`
   and `-Statistics.hints` written) and kept. **The new commit log segments have parameters `{}`.** The schema of the
   four tables is back to `{'chunk_length_in_kb': '64', 'class': 'org.apache.cassandra.io.compress.LZ4Compressor'}`.
   As the drain had flushed everything, the replay at the restart had nothing to do (`Log replay complete, 0 replayed
   mutations`). The replay of an encrypted segment by DSE after the setting was turned off was not exercised.
3. **Preflight**: `Result: BLOCKED (1 blocking, …)`, only `HINTS_COMPRESSION`, naming the old file
   (`c794618e-…-1793376726292-v1.hints (compression)` on 6.9.26, `1a627c7d-…-1793377587080-v1.hints (compression)` on
   6.8.65). `PENDING_HINTS` counts 2 files. The sstables written before were still `EncryptingLZ4Compressor`
   (`system.paxos`, `system_backups.backup_stores`).
4. **`nodetool upgradesstables -a system batches paxos`** and **`nodetool upgradesstables -a system_backups`** on A
   (6.9.26 at 16:16:41), each exit 0. Afterwards no sstable of A records an encrypting class (41 sstables
   `LZ4Compressor` on 6.9.26, 37 on 6.8.65). B was down, so the rewrite ran before every node had run with the setting
   off, not "once DSE runs with it off on every node" as the remedy says; that condition was not exercised. B's own
   encrypted sstables (`system.paxos`, `system_backups.backup_stores`) stay until the same commands run on B, as the
   remedy's "on every node" says.
5. **B started** (DSE, setting off, its system key in place; 6.9.26 at 16:17:15). DSE 6.9.26 on A delivered both
   files, the encrypted one first:
   ```
   INFO  [HintsDispatcher:3] 2026-10-30 17:17:53,039  HintsDispatchExecutor.java:297 - Finished hinted handoff of file c794618e-907f-4329-b073-bc943347af98-1793376726292-v1.hints to endpoint /127.0.0.32: c794618e-907f-4329-b073-bc943347af98
   INFO  [HintsDispatcher:3] 2026-10-30 17:17:53,071  HintsDispatchExecutor.java:297 - Finished hinted handoff of file c794618e-907f-4329-b073-bc943347af98-1793376962096-v1.hints to endpoint /127.0.0.32: c794618e-907f-4329-b073-bc943347af98
   ```
   The hints directory was empty, and on B alone at `ONE` `count(*)` of `l06.t` was 151: row 0 (the LWT) and rows 1
   to 150 (the batch's rows 1 and 2 are among them). DSE 6.8.65 delivered the same way once its key directory was
   whole again (see "Without the key" below): 153 rows, rows 0 to 150 and the batch's rows 201 and 202.

**Without the key (DSE 6.8.65 only).** Before step 5 on DSE 6.8.65, after the rewrite, the contents of A's
`system_key_directory` (`system_key` and `system/system_table_keytab`) were moved aside, and A was restarted, then B.
At its start A wrote a new `system/system_table_keytab` (16:31), with no WARN or ERROR in `system.log` about the
missing key. The plain file was delivered (`Finished hinted handoff of file …-1793377743323-v1.hints`). The encrypted
one was not, and the node stopped serving:
```
ERROR [HintsDispatcher:3] 2026-10-30 17:31:54,266  HintsDispatchExecutor.java:249 - Failed to dispatch hints file 1a627c7d-c2ad-4c48-afdb-fbdbf021b12d-1793377587080-v1.hints: file is corrupted
ERROR [HintsDispatcher:3] 2026-10-30 17:31:54,267  StorageService.java:709 - Stopping native transport
WARN  [GossipStage:1] 2026-10-30 17:31:54,267  StorageService.java:602 - Stopping gossip by internal request (typically an unrecoverable error)
Caused by: java.io.IOException: Failed to decrypt data
	at org.apache.cassandra.io.compress.Encryptor.uncompress(Encryptor.java:174)
Caused by: javax.crypto.BadPaddingException: Given final block not properly padded. Such issues can arise if a bad key is used during decryption.
```
(`disk_failure_policy: stop`, DSE's default; `nodetool statusbinary` and `statusgossip`: `not running`.) With only
`system_key` put back and the new keytab left, the next start ended with `ERROR … StartupDiskErrorHandler.java:41 -
Exiting forcefully due to file system exception on startup, disk failure policy "stop"` after the same `Failed to
dispatch … file is corrupted`. With the original `system/system_table_keytab` put back as well, A started and
delivered the file (16:40:30, `Finished hinted handoff of file 1a627c7d-…-1793377587080-v1.hints`). The file was kept
on disk throughout.

**The runbook's order.** `RUNBOOK.md` section 1, "Required DSE release", says: "set `enabled: false` there with the
same restart, on every node, with the system key (in DSE's `system_key_directory`) still in place (the restart replays
the older commit log segments, encrypted too); then, once DSE runs with it off on every node, run `nodetool
upgradesstables -a system batches paxos` and `nodetool upgradesstables -a system_backups` on every node (section 0,
appendix B), and wait for the older hints files the same way, with the system key still in place". **Confirmed** where
it ran: the setting is applied only at a start (step 1); the restart makes new hints files and segments plain but
leaves the sstables encrypted (step 2); the two commands rewrite them (step 4); DSE delivers the older encrypted files
with the key in place (step 5) and cannot without it. **Not exercised**: the replay of encrypted segments at the
restart (both restarts followed a drain), and the rewrite "once DSE runs with it off on every node" (it ran with B
down). The same holds for the remedies of `TDE_TABLE` and `HINTS_COMPRESSION` quoted above and for appendix B's row.

**To add** (for the owner): "the system key" to keep is the whole `system_key_directory`, not only the `system_key`
file. The table key DSE uses for the hints and the tables is `system/system_table_keytab` in that directory. A start
without it makes a new one with no WARN or ERROR, and then the older encrypted hints files make the node stop serving
(`disk_failure_policy: stop`) instead of being delivered. Also, the remedy's warning that a rewrite before the restart
"writes those tables encrypted again" (PREFLIGHT.md `TDE_TABLE`) was not tried; step 1 shows only that the setting is
not read before a restart.

## Not covered

* Saved caches: only DSE's `Saved cache encryption configured` line; no saved cache file was inspected.
* DSE's replay of an encrypted commit log segment after the setting is turned off (both restarts followed a drain).
* The rewrite with every node already running with the setting off, and a rewrite before the restart.
* `hints_compression` in DSE's `cassandra.yaml` (the other branch of `HINTS_COMPRESSION`).
* The key's absence on DSE 6.9.26; a KMIP key provider; several data centers.

## Confidence

HIGH: every statement comes from DSE's own files (sstable compression info, segment and hints headers) and logs, on
both releases, except the missing-key case, which ran on DSE 6.8.65 only.
