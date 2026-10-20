# L03 — DSE 6.9.26 and 6.8.65 on a development machine: what DSE does at start with this software's transaction logs

| | |
|---|---|
| Run by | the upgrade owner's team, on a development machine (not the collector's lab), in stage 15 (a)'s code round (decision 3bz: what does not need DSE's code runs locally) |
| Date | 2026-10-20, 09:12 to 12:58 |
| DSE | DSE 6.9.26 (`DSE version: 6.9.26 (6.9.26-0c77b67)` in its log, `DseDaemon`'s line) and DSE 6.8.65 (`DSE version: 6.8.65 (6.8.65-4a7b9eb)`), the releases of L01 and L02, each on `JVM vendor/version: OpenJDK 64-Bit Server VM/11.0.32`; for the last run DSE 6.8.65 also on `OpenJDK 64-Bit Server VM/1.8.0_504` (DSE 6.8 supports Java 8 and 11, A09) |
| Nodes | one node of one release at a time, on `127.0.0.31`, its own seed, one data center (`dc1`, `rack1`); the shipped `cassandra.yaml` with the directories, `listen_address`, `native_transport_address` (`127.0.0.31`) and `endpoint_snitch` (`GossipingPropertyFileSnitch`) changed, the seeds set to `127.0.0.31`, `num_tokens: 8` added; node-local settings besides (the JMX port, 7221, `system_key_directory` in `dse.yaml`, a 1 GB heap); the node initialized again before each run |
| Answers | the `Dse6RollbackArtefactsTest` follow-up of stage 15 (a) (`plan/stages.md`): what DSE 6 does with a transaction log this software wrote, left by a drain or a crash before a rollback; the first review of stage 15 (a)'s code round, which found that the A52 capture's `bti-bb_txn_*` lines (`answers/captures/q52-6926/debug-node5.txt`) are HCD 2.0's, not DSE's, so no capture showed how DSE names or reads a transaction log; and its second review, which found that DSE checks a remove record's update time over every file of the sstable, the stats file included, where this software leaves the stats file out |

## Why

This software deletes the inputs of a compaction, and then its transaction log, with tidiers queued on an executor once
the last reference to each input goes; `StorageService.drain` ends by shutting that executor down at once
(`shutdownNow`), and the process exits; a crash leaves the logs of the transactions it interrupted. So a node rolled
back to DSE after a drain or a crash can hold a transaction log written by this software: committed, with the
compaction's output and an input still on disk, or unfinished, with the new files of a flush. This software completes
such a log at its next start (the obsolete files deleted, the log deleted). Before this round, in `DSE_6` mode, it named
its logs `bti-bb_txn_<type>_<id>.log` (the sstable format, then the version), as Cassandra 5.0 names the logs of a
format other than `big`.

## How

A short script per release: start DSE, create `l03.t (k int PRIMARY KEY, v text)` with replication factor 1, insert rows
1 to 10, `nodetool flush`, insert rows 11 to 20, flush (DSE writes `bb-1-bti` and `bb-2-bti`), `nodetool drain`, stop.
Then, as this software leaves a committed compaction whose input's deletion was dropped: the files of `bb-1-bti` copied
as `bb-3-bti` (the compaction's output, the same rows) and, in the table directory, this software's committed compaction
log, written by its own `LogRecord` code (a small program on the classpath of this work's build, run with JDK 17): an
`ADD` record of `bb-3-bti`, a `REMOVE` record of `bb-1-bti`, a `COMMIT` record. Then a second start of DSE, the table
directory listed, `SELECT count(*)` and `nodetool tablestats`. A control: the same log renamed without the format
(`bb_txn_compaction_<id>.log`), and a third start. Last, the operation types: in a fresh node's table directory, a
committed log with no sstable, named `bb_txn_<type>_<id>.log`, for each of this software's 34 operation types; DSE
started again after each refusal, the log that stopped it set aside, until it started. Then the stats file: the same
table, the input's `Statistics.db` given a modification time 5 s after its other files (as a level change or a
`repairedAt` change rewrites it), with (a) a 4.0-line name and this software's remove record of before this round, which
leaves the stats file out of its update time, then, on a fresh node, (b) the log of a major compaction as this software
writes it in `DSE_6` after this round (`LogFile`'s name, the stats file in the update time).

The program read the sstable file names with this software's configuration (`DatabaseDescriptor.toolInitialization`) in
the stats runs only; in the earlier runs it ran without it, so its remove records took every file into the update time,
the stats file included: the same value as the records of this software for those inputs, whose stats file was not newer
than their other files (DSE's flush writes the TOC last). The program computes a remove record with `LogRecord.make(…)`
and the stats file in or out, as each build computes it, not through the path a node takes (`LogRecord.make(Type,
SSTable)`), which `DseTransactionLogsTest` covers; the values are the same as no temporary file was present. The stats
runs were run twice: first with the stats file at a whole second (10:42 to 10:54), then at `<second>.437`, as a real
rewrite leaves milliseconds (12:13 to 12:33 on JDK 11, DSE 6.9.26 and 6.8.65; 12:52 to 12:58 DSE 6.8.65 on JDK 8, the
run's output giving each start's `JVM vendor/version: OpenJDK 64-Bit Server VM/1.8.0_504` line).

As a check of the program, this software's own start code (`LogTransaction.removeUnfinishedLeftovers`, run on a copy of
a table directory with the same kind of log) deleted the input and the log and kept the output.

## Results (the same on both releases)

The log, DSE 6.9.26's run (DSE 6.8.65's differs only in its directory and ids):
```
ADD:[/…/nodes/31/data/l03/t-2a33fd20cc5611f19de09dfb140fc3e9/bb-3-bti,0,8][1220241710]
REMOVE:[/…/nodes/31/data/l03/t-2a33fd20cc5611f19de09dfb140fc3e9/bb-1-bti,1792480589700,8][3561008154]
COMMIT:[,0,0][2613697770]
```

| Log name | Release | After DSE's start | `SSTable count` | `count(*)` |
|---|---|---|---|---|
| `bti-bb_txn_compaction_<id>.log` (this software's name before this round) | 6.9.26 (09:16:58), 6.8.65 (09:24:58) | the log left; `bb-1-bti` opened next to `bb-2-bti` and `bb-3-bti` (`SSTableReader.java:527 - Opening …/bb-1-bti`) | 3 | 20 |
| `bb_txn_compaction_<id>.log` (the 4.0-line name) | 6.9.26 (09:18:24), 6.8.65 (09:25:59) | the log and `bb-1-bti` deleted; `bb-2-bti` and `bb-3-bti` opened | 2 | 20 |

* **DSE ignores a log named with the format**: it takes the file for nothing, loads the compaction's input next to its
  output and leaves the log. The rows here are the same in both sstables, so the count stays 20; with a real compaction
  that purged data (a tombstone and the rows it shadowed, past `gc_grace_seconds`), an input left behind brings that
  data back (inferred: not run).
* **DSE completes a log with the 4.0-line name** as this software does: the input and the log deleted, the output kept.
* **DSE refuses to start on a 4.0-line name whose type it does not know**, at the first such log:
  ```
  ERROR [DSE main thread] 2026-10-20 09:38:18,724  CassandraDaemon.java:968 - Exception encountered during startup
  java.lang.IllegalArgumentException: Invalid fileName for operation type: remotecompaction
  	at org.apache.cassandra.db.compaction.OperationType.fromFileName(OperationType.java:72)
  	at org.apache.cassandra.db.lifecycle.LogFile.make(LogFile.java:96)
  ```
  (DSE 6.9.26; DSE 6.8.65 at 09:43:43,141, the same lines, first on `regionrepair`). Of this software's 34 types, both
  releases accept 21: `anticompactionafterrepair`, `cleanup`, `compaction`, `countercachesave`, `flush`,
  `indexsummaryredistribution`, `keycachesave`, `relocatesstablestocorrectdisk`, `removedeleteddata`, `restore`,
  `rowcachesave`, `scrub`, `secondaryindexbuild`, `stream`, `tombstonecompaction`, `unknowncompactiontype`,
  `upgradesstables`, `validation`, `verify`, `viewbuild`, `write`; and refuse 13: `cancelalloperations`,
  `local-onlysstablediscard`, `local-onlysstableloadingduringnodeinitialization`, `majorcompaction`, `regionbootstrap`,
  `regiondecommission`, `regionrepair`, `remotecompaction`, `remotereload`, `remotereloadforrepair`,
  `removeunreadablesstables`, `tabledropped`, `tabletruncated`. DSE started at the 14th start, once the 13 were set
  aside, and deleted the 21 committed logs it accepted.
* **DSE refuses to start on a remove record that leaves out a stats file written after the other files** (run (a); DSE
  6.9.26 at 10:42:30, DSE 6.8.65 at 10:49:17, the same lines but for the times and paths; the input, the output and the
  log left on disk):
  ```
  ERROR [DSE main thread] 2026-10-20 10:42:30,961  LogTransaction.java:645 - Unexpected disk state: failed to read transaction log [bb_txn_compaction_2b6cfbe0-cc62-11f1-84be-0b49dbb61884.log in /…/data/l03/t-1e311330cc6211f19ace199b7f4f0a78]
  …
  		***Unexpected files detected for sstable [bb-1-bti]: last update time [10:42:08] should have been [10:42:03]
  ERROR [DSE main thread] 2026-10-20 10:42:30,963  CassandraDaemon.java:968 - Cannot remove temporary or obsoleted files for l03.t due to a problem with transaction log files. Please check records with problems in the log messages above and fix them. …
  ```
  The record's update time was the TOC's (10:42:03.589), DSE's the stats file's (10:42:08). The same with the stats
  file at milliseconds, on JDK 11 and on JDK 8. This software's own start accepts such a record (it computes the time
  without the stats file, as the record does).
* **DSE completes the log as this software writes it now** (run (b), both releases): a major compaction's log named
  `bb_txn_compaction_<id>.log`, its remove record carrying the stats file's time (`REMOVE:[…/bb-1-bti,1792485982000,8]`,
  the stats file's 10:46:22.000): the input and the log deleted, the output kept, 2 sstables, 20 rows. The same with a
  record at milliseconds (`…,1792491892437,8]` on DSE 6.9.26, `…,1792492305437,8]` on DSE 6.8.65, both on JDK 11; and
  `…,1792493840437,8]` on DSE 6.8.65 on JDK 8, the record at 12:57:20.437 and DSE started at 12:57:42, whose
  `File.lastModified` gave the milliseconds too).

## What changed

Stage 15 (a)'s code round: in `DSE_6` mode, and for a tool reading a `DSE_6` yaml
(`DatabaseDescriptor.isDse6SSTableOutput`), this software names its transaction logs `<version>_txn_<type>_<id>.log`
(`DseTransactionLogs`): no format, and the type itself when DSE accepts it (the 21 names above, literal), otherwise
`compaction`; and the remove records it writes for sstables take the stats file into their update time (temporary files
still left out). The type is only a label: the records alone say which files a start deletes. With `NONE` the names and
the records are unchanged. A node of this software reads both kinds back, in `DSE_6` and after the flag drop; in `DSE_6`
it also accepts a record whose stats file was written again after the record. Logs written by a build before this round
keep the format in their name, and DSE ignores them. One case stays: the stats file of an sstable can be written again
after the record, by a level or `repairedAt` change racing with a shutdown (the reason CASSANDRA-18119 left it out of
this software's records), and then DSE refuses the log whatever this software writes, since it recomputes the time over
every file and refuses a record whose time is not the latest of them all (run (a)); this software accepts such a record
in `DSE_6`, and refuses it after the flag drop, where a record without the stats file would have passed. Temporary files
stay out of the records, as before, while DSE counts every file: a temporary stats file left by a crash would make DSE
refuse the log (not run).

## Not covered

* A compaction that purged data, and the data an input left behind brings back.
* A log with records labelled with another type than `compaction` (only `compaction`'s was run with records; the other
  accepted types with a committed log without records); an unfinished (uncommitted) log, which this software rolls back
  by deleting the new files.
* Several data directories (one replica of the log per directory, each with the same records; not covered by this
  software's unit test either).
* An sstable with a temporary file (a `Statistics.db.tmp` left by a crash), which this software leaves out of the record
  and DSE takes in.
* DSE 6.8 on a JDK 8 build older than the one run here: JDK 8 builds before the fix of JDK-8177809 give
  `File.lastModified` in whole seconds, and DSE compares the times without truncating them (read in DSE's compiled
  `LogFile.verifyRecord` at the review of this round, a departure from decision 3bz, which leaves DSE's code to the
  collector: recorded for the owner, and for the collector to confirm from DSE's source; no run shows it), so such a DSE
  would refuse a record with milliseconds (inferred, not run).
* Other DSE releases than 6.9.26 and 6.8.65.
