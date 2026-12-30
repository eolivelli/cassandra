<!--
Copyright IBM Corp.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# JSON index design: builds, streaming, journal and lifecycle

Part of the JSON index design (draft 13): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 9, 12; section numbers are shared by all the documents.

## 9. Build, rebuild, streaming

Everything the index does not hold yet is described by one structure, the **pending set** (section 9.3): entries of
token ranges, each with or without a source sstable. Every build in this section takes entries from it and removes
the ranges it has finished. An **incremental build** is the build of the pending entries of the serving generation, by a
source scan or a range build.

### 9.1 Builds

**Two ways to read the base table.** Both send entries through the indexer queues with the ordinary lookup and the
version rules of [section 6.2](04-WRITE-PATH.md), so a key scanned before or after a live write, or scanned twice,
ends with the winning version. A key whose document already has the scanned version is skipped: it costs a lookup and
no indexing.

- **Source scan**: reads one sstable, unfiltered, under a reference. Used for small additions (repair streams,
  flushed sstables of a gap).
- **Range build**: reads **all** the sstables of the table over a token range, merged and unfiltered: each key once,
  already reconciled. It works in **token windows** of `build_window_bytes` (default 2 GiB of data). Each window takes
  the sstables that are live in the tracker at that moment (`SSTableSet.CANONICAL`, never the partial outputs of a
  running compaction) and releases them at its end, so a long build does not keep compacted sstables on disk. Deletions
  that are not purgeable become tombstone documents; a purgeable one still removes a stored document it wins over
  ([section 6.2](04-WRITE-PATH.md), rule 7 for the exception).

**What a window clears.** A source scan is made of windows too: one when its source was referenced in advance, several
otherwise (section 9.2). A window first notes its **start sequence**, the number that the next journal record will get,
and only **then** takes its view of the tracker: in the other order an entry added in between would be cleared unread.
The sstables it has *read* are those it took and referenced. Once it has ended, the refresh entries it asked for have
been applied ([section 6.3](04-WRITE-PATH.md)) and its shards have committed, its token range is removed, for its
target only, from

- the entries whose **source is one of the sstables read**. An sstable that the journal names but that was not live yet
  (its transaction had not committed, or it had not entered the tracker) was not read, and stays pending;
- for a range build, the range entries too. A source scan clears its own source only;

and, in both cases, only where the **sequence of the entry's range is lower than the start sequence**. A range has the
sequence of the record that added it or moved it to its present target (section 9.3). One added since may stand for data
the window did not see. One moved since, by the switch of a rebuilt shard, stands for data that the window sent to the
shard replaced and not to the new one. A window applies nothing to a shard that a switch made serve after the window
took its view: it fails for that shard's slice, as for a shard that closed.

A window does not clear the range entries of a `drop` whose transaction is still open: it does not take them, and a
range window that meets them waits, before it takes its view, until the drop has ended. Otherwise it would read the
sstables still live and clear the entry, and the shards would keep documents of rows that leave the base table with
them. A token range of a target is in at most one running range window: the scheduler never starts one that overlaps
another of the same target.

The `built` record carries these facts, the ids read and the start sequence, so a replay clears exactly what was cleared
in memory, but for one thing: no record says that a drop has ended, and in a replay it is still open. So when a build
ends the last ranges to check, every copy of the journal starts a new file, whose checkpoint has it. A crash before that
brings these ranges back: they are built again, and nothing is lost.

**A window fails for the slice of a shard** that was not open at some moment between the start of the window and that
commit (it was closed, opened again, paused, or still *opening*, [section 6.5](04-WRITE-PATH.md)), or that dropped one
of the window's entries, scan or refresh, one coalesced with another request included. The reopened shard has lost what
it had applied and not committed, and a gap does not say so: it names epochs, and scan entries have none. For that slice
no `built` is written and nothing is cleared: it stays pending and is scanned again once the shard is open. The slices
of the other shards are cleared as usual. The failure is kept **by token, not by shard**: a window starts with the
slices of the shards that are not open marked as failed, and when a shard is closed, or drops an entry of a window, its
slice is marked in every running window it meets, in memory. A split, a merge or a relocation commits what was applied
and drops nothing, so it fails no window, and the marks made before it stay, although the new shards have other ids. A
window that meets a serving shard that counts as full ([section 6.3](04-WRITE-PATH.md)) fails for its slice and gives
its thread back; no window is started for a full shard.

A range build runs in one of two modes, recorded in the pending entry; a window that covers a checked entry is checked:

- **plain**, for shards that started empty;
- **checked**, for shards that already hold documents: this is what **reconcile** means. The window's documents are
  read from the shard in token order beside the scan, and compared by key:

| The document of the shard | Action |
| :--- | :--- |
| absent, or older than the scanned row | a scan entry |
| the same version, and not a placeholder | none |
| newer than the scanned row, a placeholder, or with no scanned row at all | a **refresh entry** ([section 6.3](04-WRITE-PATH.md)): the base row decides. Not needed for a document, other than a placeholder, of an epoch that is still open in this run of the node: its row is in a memtable |

A checked build therefore corrects both directions, including documents whose rows or tombstones the base table no
longer has, and costs one sequential scan where the index was right. A concurrent live write cannot be overwritten:
scan entries are compared by version and refresh entries read the base row when they are applied.

**Building shards.** A build fills empty shards beside the ones that serve: all the shards of a new generation
(`CREATE INDEX`, a new path index other than a sort path), or the replacements of some shards of the serving generation.

1. Create the empty shards (a journal record). From now on live writes for their slices go to them too, and to the
   shards they will replace. The slices enter the pending set as plain range entries of the new target. The outputs of
   the `add` transactions open at that moment become pending for it too: they are not live yet, and their records were
   written before the target existed. A target is created only when no `drop` is open: the step waits for the open
   drops to end. Their entries name only the targets of their records, so a window of the new target would read their
   sstables, still live, under no entry that keeps it waiting, and the new shard would keep documents of rows that leave
   with them. An empty shard that replaces a shard being built waits in the same way.
2. Issue a barrier on `Keyspace.writeOrder` and wait for it, **mark a gap of the new shards for every epoch open at
   that instant**, then flush. A write that took its index transaction before the index was registered may not have
   reached the memtable yet, and `forceFlush` returns at once when the memtable looks clean. The `flush` record turns
   the gap into a pending source, which the first windows read. After a failed flush, this one or an earlier one, the
   rows are in no sstable: the build goes on and the gap stays until the node restarts ([section
   6.5](04-WRITE-PATH.md)); step 4 says what the switch does.
   - **No window of a target starts before this gap is marked.**
   - An empty shard that replaces a corrupt one on a running node gets the same gap, after the same barrier. It serves
     at once, and range builds of the generation may be running, so it is ***opening*** ([section
     6.5](04-WRITE-PATH.md)) until its gap is marked: it takes no entry, every hook lists it, and a window that started
     before fails for its slice.
3. Range build, window by window. After each window the shards commit and the journal records the ranges done. **A
   restart resumes after the last recorded window**: nothing is deleted first, because the shards also hold live
   and replayed writes that exist only in a memtable, and a second scan is idempotent.
4. When **nothing is pending for the target**, neither an entry of any kind nor a gap in memory: refresh, and switch in
   the journal. For a generation, all its shards switch in one record, and the indexes are marked built.
   - Sstables that arrived during the build, and the flushes of epochs in which the new shards had a gap, are pending
     for the target too. A *pass* is over when every entry that the target had at its start has been built; a slice that
     failed is scanned again in the same pass. Before the next one the index asks for a flush if the target has a gap in
     memory.
   - After **three passes** the switch is done with what is left, since constant arrivals could delay it for ever. The
     plain range entries of step 1 are finished by then: they are in the first pass. The same record moves the entries
     left, and the gaps in memory, to the generation that now serves: they are reported from that moment by their cause
     (section 9.3). No row is missing without a report.
   - While the only thing left is the gap of a **failed flush** that the serving shards do not have, the switch waits
     for the restart that ends the gap, with the alert `GapsNeedRestart`. The serving shards have those rows; after a
     switch the ranges, for a generation the whole node, would not be indexed until that restart.

- An sstable added while a generation, or a shard beside a serving one, is being built is pending for every target whose
  slice it meets. An entry of one target says nothing about another: a gap of the shard being built does not touch the
  report of the shard that serves, and the build of an entry for one target does not clear it for the other.
- **Rebuilding a shard.** A shard that can be read (`nodetool json_index rebuild`) keeps
  serving while its replacement is built beside it, one shard after the other to bound the extra disk. Only a shard
  that is corrupt, lost or on a dead disk is replaced at once by an empty one that serves, whose slice is then
  reported not indexed; the report shrinks with each window built.
  - A shard whose replacement is being built is not split, merged or relocated.
  - Whenever a shard is replaced by an empty one (corrupt on a running node, at startup, by a truncate), the empty one
    takes its place, in the same record, in the list of the shards that a replacement will replace. When the shard
    replaced is itself being built, the empty one is built instead of it and has its list.
- Builds run on the index's own executor, `build_threads` threads, with their share of indexer time and of the merge
  rate. A building shard is flushed by memory, not by the refresh timer. A shard that does not serve yet counts as full
  above the effective backlog limit itself, not 3 times it ([section 6.3](04-WRITE-PATH.md)): its windows wait until the
  merges have caught up, and live entries beyond the limit leave a gap for this target, which the passes of step 4 build
  like any other. After three passes the switch reports what is left.
- `build_threads` read the base table, in token sub-ranges. The entries are applied by the indexer threads: a shard
  being built takes **all the idle ones**, a serving shard one or two ([section 6.3](04-WRITE-PATH.md)). An empty
  shard that serves counts as being built until its slice is done.
- No purge runs in a shard being built from nothing for anything newer than the start of its build
  ([section 8.1](04-WRITE-PATH.md)).
- A generation build needs room for a second copy of the Lucene side; the rebuild of a shard for one shard. A preflight
  check of free disk runs before a build starts and a build that runs out of space pauses, with an alert. A generation
  build, or a rebuild beside a serving shard, is refused when its shards would not fit at the lowest effective backlog
  limit ([section 6.3](04-WRITE-PATH.md)): the error names the two budgets, mapped files and reader state, with what
  each needs and what it has. In a build of the cluster it is a failure of that node, as too little room on disk is
  (section 9.4).
- These builds are not builds of `SecondaryIndexManager`. Its `buildIndex` runs the index's short initialization
  task, which creates the shards and returns, and leaves the status to the index (`managesOwnBuildStatus()`,
  [section 13](10-PROJECT.md)): the index reports building, built or failed itself.
- Every maintenance operation applies to both generations while two exist.

**Time.** A build takes the longest of three concurrent parts:

| Part | Formula |
| :--- | :--- |
| Scan | bytes of data / read rate |
| Indexing | documents × indexer time per document / threads |
| Merges | index bytes × 4 rewrites / merge rate of the data directories used |

Assumptions for the figures here: 8 indexer threads, the default on 16 cores, all lent to the build ([section
18.1](08-SCALABILITY.md) has the figures for the threads of each reference deployment), 0.1 ms per document of 20 paths
and 0.43 ms per document of 200 ([section 6.7](04-WRITE-PATH.md)), one NVMe data directory with `merge_throughput` at
400 MiB/s. **Without live load a build uses all the indexer threads and the whole merge rate**, also for a single shard:
the shares only guarantee a minimum to each side.

| Estimate | Indexing | Merges | Build |
| :--- | :--- | :--- | :--- |
| 600 million documents of 4 KB, 200 paths; 2.5 TB of data, 1.3 TB of index; idle node | 9 hours | 3.5 hours | 9 hours |
| The same with live load that uses all it can: 20% of indexer time, 40% of the merge rate | 45 hours | 9 hours | about 2 days |
| One 64 GiB shard of 200-path documents (31 million), idle node | 28 minutes | 11 minutes | half an hour |
| One 64 GiB shard of 20-path documents (72 million), idle node | 15 minutes | 11 minutes | 15 minutes |

For a slice that is not indexed the guaranteed share of indexer time is 50% ([section 6.3](04-WRITE-PATH.md)), not 20%.

**Builds without windows.** A new index refuses its queries until a build has read every row. That build waits for the
writes that found no open queue, flushes the table, then scans its live sstables once per shard, merged, on the pool of `build_threads` (`JsonIndexBuild`), and queues the
rows in the build lane: it waits while the shard is full or under pressure, so alone it makes no client write refused.
The sstables that a stream or an import adds are scanned the same way, each under a reference from the moment it enters
the table; when the references pass `build_threads` × `build_window_bytes` they are given back and the whole table is
scanned, which does not see a deletion that a compaction purged meanwhile: the document it deleted stays in the shard,
and the read of the base row leaves it out of the answers. One build of a table runs at a time: the sstables that come
during it wait for its slowest shard, and what they refuse stays refused, also in the shards that have ended. A shard
under pressure that takes nothing for 30 seconds is left to a later build then, which goes on where that one ended,
unless its whole slice is built. An sstable that left the table before its scan ends has the rows of its keys read from
the table instead ([section 6.5](04-WRITE-PATH.md)). There are no windows, and a build that fails or that the stop of the
node ends starts again from the first row. A new sort path is built by a second scan of this kind, with its own threads
(section 9.4). It records nothing, as only the builds of the document index change the pending set, and waits for no
commit.

**What a build records.** When the rows that a scan read are applied, the build commits the shard as a flush does, waits
for that commit, and only then writes the `built` record of the slice: a source scan of the sstables read that are
pending and, for a build of the whole table, a range build. It does not wait for the record. A crash between the commit
and the record, or before the record is durable, leaves the slice pending, so its rows are built again: nothing is lost,
and the version rules skip the rows that the shard has. A build of this kind reads no document of the shards, so it
leaves out the ranges that have a checked entry, which stay pending. A build of the whole table also reads the pending
sstables that a compaction has replaced and that are still referenced. A table found without a row when its shards open
has nothing to read: its range build is recorded at once.

**What ends the checked entries until the checked build exists.** When there is one, `nodetool rebuild_index` refuses
the queries, ends those that run, empties the shards and builds the whole table: the range build then also ends the
checked entries of before. A truncate empties the shards too. The same rebuild is needed after a change of the table
went on without its record (an error, not a slow journal): the pending set may then lack what the shards lack, so the
index answers no query until it, or until a restart, which does the same. The writes that the shards have dropped need
none of this: the node builds them by itself, and refuses only the token slices of those shards ([section
6.5](04-WRITE-PATH.md), *Builds of the gaps*), also after a restart. A stream or an import whose hook failed is recorded
once the table has its sstables, and needs none.

- **Cost.** A scan selects the sstables that meet the slice of its shard and references them until it ends, so those
  compacted meanwhile stay on disk. It takes the bytes it reads from the limit of the compactions
  (`compaction_throughput`). As an indication, about 9,000 rows/s were measured for documents of 21 fields on a loaded
  development machine: 1 million rows take about 2 minutes, 100 million about 3 hours.
- **Failures.** A failed build starts again from zero after `shard_rebuild_backoff`, doubled at each failure in a row up
  to 1 hour, with no limit of attempts; `BuildFailures` counts them. A truncate ends the wait. One stopped with
  `nodetool stop INDEX_MAINTENANCE`, which stops the builds of every table, leaves the index refusing what it refused
  during the build until `nodetool rebuild_index` or a truncate; after a restart the node builds again.
  `nodetool rebuild_index` builds the whole table and waits for the end of the build, or for its first failure; an index
  that is built goes on answering meanwhile, and also when that build fails or is stopped, with the same ranges
  reported.
- **What builds the rows of sstables received after a failure or a stop**, and what the queries of their ranges get
  until then:

| State | Built again by | Until then |
| :--- | :--- | :--- |
| the build failed | itself, after `shard_rebuild_backoff`, doubled up to 1 hour, and without end. **What the table receives meanwhile waits for it too, and one sstable that cannot be read stops the builds of all the later ones**: the reason in `json_index_status` has the error. **Only a restart ends this for a broken sstable**: stop the node, run `sstablescrub` on the table or remove the files of the sstable, and start it again. The start builds the ranges of the sstable from what the table then has; a repair of the table brings back the rows that were lost. On the running node `nodetool scrub` does not help: it skips an sstable whose read has failed, and still reports success. Neither does `nodetool rebuild_index`, which reads the broken sstable again, also once the table no longer has it: it can hold the only copy of a deletion. `nodetool stop` does nothing during the wait, as no build runs | the ranges stay as reported: refused, or answered with a warning |
| the build was stopped by the operator | **nothing by itself on this node while it runs**: `nodetool rebuild_index`, a truncate or the next start. An sstable received meanwhile is not built either | the same, the ranges of the sstables received meanwhile included |
| a stream or an import failed once the table had its sstables, for example because their backup failed | the same three | the same |

  The index is listed as built all the while, as it answers for the rest. `IncompleteRanges` and `UnindexedRanges` stay
  over 0, and `json_index_status` has the numbers and the reason, that of the third state while no build runs
  ([section 21](09-OPERATIONS.md)).
- **Which queries are refused.** The index of a node refuses **all** its queries during its first build, from the commit
  of a bootstrap until it has built the rows, and from that of a stream or an import whose record in the journal could
  not be written. For the others it reports the ranges received, and answers for the rest:

| Operation | Nodes that refuse while they build | Index queries |
| :--- | :--- | :--- |
| bootstrap, replace | the new node | served at `QUORUM` with RF 3 when the other replicas are up |
| `nodetool rebuild` | none: the node that runs it reports the ranges received not indexed | `LOCAL_QUORUM` fails for the ranges received that too few replicas of the datacenter have built. **The ranges not received yet, or left out by a rebuild that failed or was given a part of them, are answered without their rows and without a warning**, as by a read of the table without the index: see the rule below |
| `decommission` | none: every node that takes a range reports it not indexed | served at `QUORUM` with RF 3 when the other replicas are up |
| `removenode` | the same | the same |
| `move` | the same | the same |
| `sstableloader`, or an import on each replica | none: every replica of the rows reports the ranges received, incomplete up to `large_import_percent`, not indexed above | incomplete: answered with a warning, and **the rows can be missed at every level**; not indexed: **fail at every level** for these ranges |
| restart | the restarted node while it was refusing before the stop, or when the startup builds a shard or the index again ([section 9.3](#93-journal-and-pending-set)) | fail at `LOCAL_QUORUM` when a second replica refuses too |
| repair | none: the replicas it writes to report the ranges received, incomplete up to `large_repair_percent`, not indexed above | incomplete: answered with a warning; not indexed: fail when too few of the other replicas are left |

  So restart one node at a time, and wait until every JSON index of the cluster is built before the next restart or
  topology operation.
- **A new datacenter: rebuild, then query.** While its nodes run `nodetool rebuild` they stay queryable, and only what
  they have received and not built fails: the absence of errors does not show that nothing is missing. Send no `LOCAL_*`
  query to the datacenter until `nodetool rebuild` has ended without a failure, for all the ranges, on **every** node of
  it, and `UnindexedRanges` is then 0 on each. `rebuild_marks_index_building`, which is to refuse these queries, has no
  effect yet ([section 10.6](06-READ-PATH.md)).
- **Import, then wait for the build.** Bulk loads and imports bring the same rows to every replica, so no replica is
  left for the queries of the ranges they touch, and with random keys these are most of the ring: a large import fails
  most queries at every level, and a small one can miss its rows, with a warning. Import when the queries can stop, one
  table at a time, and send them again once the log of every node says `Built the JSON index of` the table and
  `UnindexedRanges` and `IncompleteRanges` are 0 there.
- **One rule for each source.** The reads take what is reported from the entries of the journal (section 9.2):

| Source | Reported |
| :--- | :--- |
| bootstrap, replace | by node: nearly all the ranges of the node are missing, and reporting them would only add a round to each query |
| `nodetool rebuild` | by range, not indexed, however large: it does not count toward `max_unindexed_percent` |
| `decommission`, `removenode`, `move` | by range, not indexed |
| `sstableloader`, import | by size in each range: incomplete up to `large_import_percent`, not indexed above |
| repair | by size in each range: incomplete up to `large_repair_percent`, not indexed above |
| an sstable that the start finds and the journal does not know | by range, not indexed, whatever its size: its rows can be acknowledged writes |
| a gap, or a flush that did not wait for a shard | by range, the slice of the shard: from the first write dropped or, for a flush that did not wait, after a restart only, as nothing is missing before |
| restart | as before the stop, but for the gaps above; by node when an sstable was compacted before its build |

- **What the reads take from the journal.** The tokens not indexed and incomplete are computed again at each change of
  the pending entries, before the table has the sstables of a stream, and kept ready: a query copies nothing. When the
  record of a stream or an import is not written, the index refuses by node until the build.
  - The tokens of an entry go from the first to the last key of its sstable, both included, without the pieces of the
    ring where it has no key. They are answered for again **shard by shard**, once the rows are visible in the shard.
  - An sstable that a compaction replaces before the end of its build stays the source of its entry while a build holds
    it, and from its arrival until the builds take it. When none holds it any more, as when the whole table is built
    because the sstables received are too large to be held, its entry becomes a range to check. That range is reported
    until a build of the whole table ends that **began after the table was found to have the sstable**: such a build has
    read its rows. The entry stays until a build into emptied shards (section 9.3).
- **Reported by range: the streams of a node that leaves or moves, and of `nodetool rebuild`** (`DECOMMISSION`,
  `REGION_DECOMMISSION`, `RESTORE_REPLICA_COUNT`, `RELOCATION`, `REBUILD`). The nodes that take the ranges of a leaving
  one do not answer for them without their rows: until it leaves the ring the reads go to the leaving node, but it
  leaves right after the end of the streams, before the end of the builds. At most one replica of each range is new, but
  for a `move` in a small cluster and for a new datacenter whose nodes all run `nodetool rebuild`; together the new ones
  can be all the replicas of a query without a partition key, which reads every range: a refusal by node would fail it
  at every level. So the index stays queryable, and from just before the commit of each sstable until its rows are
  visible to the readers the replica reports as not indexed ([section 10.6](06-READ-PATH.md)) the pieces of the ring,
  cut at the bounds of its local ranges, where the sstable has a key. The coordinator reads them from another replica.
  - A build that fails, or is stopped, leaves these ranges not indexed, and the index queryable. So does a stream that
    fails once the table has its sstables, for example because their backup fails: nothing builds them. The end of a
    `nodetool rebuild_index`, or a truncate, ends the refusal of these ranges, except for the sstables of a stream that
    still runs. The gauge `UnindexedRanges` counts the ranges, and the log says when there are some and when none is
    left.
  - `ALL` fails for these ranges, and `QUORUM` when another replica of one is down or building. A `move` in a small
    cluster can give parts of one range to two nodes: `QUORUM` then fails for it until one of them has built its part.
    A sort searches one replica of each range at every level, so it fails only when no replica that is up has built one;
    with `sort_searches_quorum` it fails as above.
  - After a restart the node reports the same ranges, and builds them, while their sstables are in the table. For one
    that a compaction has replaced the start empties the shards that its range meets, also when a build of the whole
    table has read its rows since, and the node refuses **every** query until it has built those shards again.
  - Each query pays one more round for them, since a coordinator does not remember what was reported.
- **Few rows: a small repair or import.** Their ranges are incomplete: the index goes on answering for them, with a
  warning to the client. After a repair this replica lacked those rows, or had older versions of them, before too, and
  otherwise all the replicas that one repair writes to would refuse at once. After an import every replica can lack the
  same rows, which a query then misses at every level, `ALL` included: only the warning tells. A failure or a stop of
  the build changes nothing in this (table above). The sizes are those of section 9.2.
  - At `QUORUM`, `LOCAL_QUORUM` and `ALL` the coordinator reads from every replica it asked the rows that one of them
    returned, so a row that another replica finds is not missed. A query can still miss one, until the end of the build,
    when only this replica, of those asked, has the version that matches and has not indexed it: the others hold an older
    version, or none, and return nothing, while a base read finds it.
  - **At `ONE` and `LOCAL_ONE`** a query can miss, until the end of the build, rows that a base read on this replica
    finds, up to all those received.
  - From just before the commit of each sstable until its rows are visible to the readers, the replica reports as
    incomplete the parts of the ring where the sstable has a key. The client gets a warning, at every level
    ([section 10.6](06-READ-PATH.md)).
  - A sort has no such completion. It searches the ranges on another replica, and with a warning on this one when none
    is complete ([section 10.4](06-READ-PATH.md)).
  - The gauge `IncompleteRanges` counts the ranges, and the log says when there are some and when none is left.

### 9.2 Streaming, repair, import

Sstables added without a memtable are **pending**: known to the journal, not indexed yet. The base table never waits
for them: the stream, the repair session or the import completes, the build runs in the background, and the node
tells coordinators which ranges it lacks ([section 10.6](06-READ-PATH.md)).

| Source (`StreamOperation`, or the call) | Reported until built |
| :--- | :--- |
| `BOOTSTRAP` (a replace included), `DECOMMISSION`, `REGION_DECOMMISSION`, `RELOCATION`, `RESTORE_REPLICA_COUNT`, `REBUILD` | **not indexed**: the node acquired the range, and a base read on it would find rows its index has never seen |
| `REPAIR`, `REGION_REPAIR` | **by size**, limit `large_repair_percent` (default 10). Incomplete below it: the rows are few, and were missing from this replica's base table too until now. Not indexed above it: the repair is restoring lost data, after a dead disk for instance |
| `BULK_LOAD` (`sstableloader`), `OTHER`, `nodetool import` and `refresh` | **by size**, limit `large_import_percent` (default 1): not indexed above it, incomplete below. These sources can bring the same rows to every replica at once |
| sstables that the table has at the start and the journal never saw | **not indexed**, whatever their size: nothing says where they came from, and their rows can be acknowledged writes |
| any constant of `StreamOperation` that is not listed | **not indexed**. A test over the enum fails when a constant has no row here |

- **Which ranges.** The *local ranges* of the node are those of `ColumnFamilyStore.getLocalRanges()`: the pending ranges
  during a bootstrap, otherwise the ranges it will own once the moves in progress have settled. Their bounds cut the
  ring into pieces, local and not. An entry holds **every piece in which the sstable has at least one key**, cut to the
  first and last token of the sstable, so a key outside the local ranges is never left out, and an entry is never empty
  when it is added. A node that has no local range yet has one piece: the entry goes from the first to the last token.
  - For each piece, `SSTableReader.firstKeyBeyond` tells whether a key exists and where the first one is, one index
    seek. The first and last token of the file alone would not do: a streamed sstable is cut at disk boundaries only, so
    with vnodes a few repaired rows would mark most of a directory.
- **By size, piece by piece.** In each piece where a new sstable has a key, the keys of **all** the pending sources
  under the same limit, the new ones included, are compared with the keys the table holds there
  (estimates, see below). When the sum passes the limit, all that is pending under it **in that piece** becomes not
  indexed, in the record that adds the last one: a backup loaded in a hundred small imports is one large import. The
  other pieces of the same sstables stay incomplete. A report is never lowered before the build.
  - **Up to 1,024 pending keys in a piece are few**, whatever the limit. A table of 100,000 partitions on a node with
    768 local ranges has 130 keys in a piece: without this rule one row imported would be more than 1% of them. This
    does not apply when the pending keys pass the limit **in the whole table**: a small table that a repair restores
    has few keys in every piece, and lacks all of them. The pieces where only the earlier ones have keys are then
    counted again too, after those of the new ones.
  - This reads the sstables before the stream or the import commits, so it has 1 second for each. The pieces not counted
    by then are not indexed, except those where only earlier sstables have keys and that were counted when the limit of
    the table was passed already: they keep their report. When a read fails no piece of the new sstables is indexed;
    while the pieces are not known, what is between the first and the last token of each. A piece that is not indexed
    already for the same limit is not counted: what is added there is not indexed. Neither is one between the first and
    the last token of a pending sstable that cannot be read any more, as a compaction has replaced it and it was too
    large to be kept.
  - The percentages come from **estimates**, of which none counts more keys than the sstable has partitions. For a
    pending sstable the higher of two counts, or its number of partitions when all its keys are in one piece:
    - *by bytes* (`estimatedKeysForRanges`). With BIG sstables it counts whole intervals of the partition index, so it
      is too high, by 128 keys for a single row. With BTI ones it is the size of the piece divided by the mean size of a
      partition: too low, without a limit, where the partitions are smaller than elsewhere, and too high where they are
      larger;
    - *by tokens*: the partitions of the sstable, shared out among the pieces where it has keys by the tokens of each.
      The size of the partitions does not matter, and for keys spread evenly the error is that of a sample, about 3% for
      1,000 keys. It is too low where the keys are denser than in its other pieces, as when a repair streams most rows
      of a small part of one piece and a few of all of another; and too high where they are sparser, or when some shards
      have built theirs already.

    So **the error that is left has no strict bound**. Where one of the two is too high, the range is reported not
    indexed and costs answers only. A range that lacks many of its keys is reported incomplete when both are too low,
    that is, when its keys are both denser and smaller than elsewhere in the same sstables. The other sstables of the
    table count by bytes alone: large partitions in the piece raise their count, and so lower the share of what is
    pending. A key counts once for each sstable that has it, so versions not compacted yet lower that share too.
  - That keys are few is never an estimate: when the sstables with a key in the piece have more than 1,024 partitions in
    all, their keys there are read one by one, up to the 1,025th. With BIG sstables this reads the partition index. With
    BTI ones each key comes from the data file: about 1 µs from the cache, but with partitions larger than a chunk and a
    cold cache **a read of the disk for each key**, so the time can be over before the count.
- **Order.** Builds take the entries of the local ranges first. When `nodetool cleanup` has finished, the pending set is
  cut to the ranges that are kept ([section 8.3](04-WRITE-PATH.md)): data that was given away is not built, and does not
  hold up the next ownership change.
- **How an entry is built.** A source scan when the source is small, a range build of its ranges otherwise:
  - an sstable of at most `build_window_bytes` is referenced when it enters the tracker (the readers given to the
    hook are not kept), while such references hold less than `build_threads × build_window_bytes` in total. It stays
    readable after it is compacted away, and a tombstone that the compaction purges is still seen;
  - a larger one is not referenced in advance. If it is still live when its turn comes, it is scanned one window at a
    time, with a reference per window. When it is gone, compacted away while it waited or after a crash, its remaining
    ranges get a **checked range build**: the compaction may have purged a deletion the index has not seen, so
    scanning its descendant is not enough;
  - when the pending sources hold more than half of the data of a range, the range is built once, by a range build,
    whatever the number of sources.
- A failed build is retried with back-off. A build stopped by the operator (`nodetool stop`) stays paused on this
  node until `nodetool json_index resume`, an `enable`, or the next restart ([section 8.2](04-WRITE-PATH.md)). Neither
  fails the index or blocks a stream or a repair session.

**Bootstrap and replace.** The node **joins when streaming ends**. Holding it back for its index would leave the base
table one replica short for hours more, block every other bootstrap, make a same-address replace outlive the hint
window (it receives no writes meanwhile), and lose writes if the node crashed: Cassandra marks the bootstrap
completed before the pre-join tasks, and a node that restarts in that state no longer announces its pending ranges.

- The received ranges are reported not indexed. While more than `max_unindexed_percent` of the node's span waits for the
  build of a bootstrap or for a first build, its JSON indexes are not queryable ([section 10.6](06-READ-PATH.md)), and
  index queries are served by the other replicas: at RF 3 a `QUORUM` query needs both of them for those ranges. Failed
  shards, gaps and the other causes do not count: they are reported by range, and the rest of the node keeps serving.
- The build starts in the pre-join task, which runs when the streaming of all tables has ended (after `nodetool
  bootstrap resume` too), without waiting for it: split the shards for the size received
  ([section 3.1](01-ARCHITECTURE.md)), then one checked range build, whose check costs little because the shards are
  nearly empty. After a restart it resumes from the journal.
- **`bootstrap_index_wait`** (default 0: no wait) makes the pre-join task wait for the build, at most that long. It
  applies to the bootstrap that this run of the process has just streamed, a replace with a new address included.
  It never applies after a restart nor to a same-address replace. It brings back, for its duration, the exposure
  described above: other bootstraps are refused, and after a crash during the wait the node has missed writes that
  nobody hinted, so it must be repaired.
- The time to a complete index is that of a full build of the node (section 9.1). A bulk mode that would skip lookups
  was not adopted: with the bloom filter the lookup of a key the node never had costs about 0.04 seeks
  ([section 4.6](02-DOCUMENT-MODEL.md)).
- **Rule for operators**: one ownership change at a time for a range, and none before the pending set of the previous
  one is empty. Two changes in a row can leave a range with one indexed replica. With racks equal to RF the nodes of one
  rack share no range, so a rack is expanded node after node without waiting, and the next rack waits for it ([section
  21](09-OPERATIONS.md)).

### 9.3 Journal and pending set

One **journal** per table holds what must survive a crash and is not in a Lucene commit. Each fact has one place: the
dedicated paths of a shard are in its Lucene commits, and a vector store has its own manifest, which neither the
journal nor a Lucene commit names ([section 14.2](07-SEARCH.md)).

**State.** The journal is the log of the changes to this state, which the node also holds in memory:

| Part | Content |
| :--- | :--- |
| Sequence | the last number given. It only grows, also across a rebuilt journal, and no number is used twice |
| Time | the newest wall clock of any record. The purge compares the clock with it at startup ([section 7](04-WRITE-PATH.md)) |
| Next ids | the next generation id and the next shard id. An id is never used twice, also when its shard was removed by a split |
| Boot counter | [section 6.5](04-WRITE-PATH.md); one more at every start, above every counter found in the shards' commits and the vector store manifests. It stays below 2^24, because vector ids contain it |
| Format | the format the node writes ([section 19](09-OPERATIONS.md)) |
| Generations | id, state (building, serving), definition: name, nonce and options of the document index and of each path index it contains, analyzer versions, format |
| Shards | id, generation, token slice, data directory where it was created (a hint: startup looks for the shard in every data directory of the table, so a renamed mount point does not lose it), split factor, created Lucene version, state (building, serving, failed), the shards it will replace, reason and number of failures (attempts, below). "Paused" (low disk, [section 6.6](04-WRITE-PATH.md)) and "opening" ([section 6.5](04-WRITE-PATH.md)) are in memory only |
| Epochs | a low-water mark, every epoch up to it having ended, and the epochs above it that have ended ([section 6.5](04-WRITE-PATH.md)) |
| Known sstables | the identity and the first and last token of every sstable whose content the index holds or has pending |
| Pending set | below |
| Truncate marker | step, `truncatedAt`, and the ids of the sstables to drop grouped by data directory (section 12) |
| Switches | disabled, reads disabled, builds paused, per-table overrides ([sections 8.2](04-WRITE-PATH.md), [20](09-OPERATIONS.md)) |

**Pending set.** An entry says "the target lacks the rows of these token ranges":

| Field | Values |
| :--- | :--- |
| target | a generation, or a shard that is being built beside the one it will replace |
| token ranges, each with its **sequence** | they shrink as they are built; an entry whose ranges are all built is removed. The sequence, for entries with and without a source, is that of the record that added the range, or that moved it to its present target; where two ranges of an entry overlap, the higher one. Cutting a range or changing its report keeps it |
| source | an sstable id, or none for a range entry (everything the base table holds there) |
| mode of a range entry | plain, checked |
| cause | first build, bootstrap, other ownership change, lost shard, gap, repair, import (an sstable the journal never saw included), truncate, reconcile. Only the first two count toward `max_unindexed_percent` |
| report | not indexed, incomplete. It is given to coordinators only while the target **serves**: the entries of a target being built are not reported until it switches |
| since | the newest record time when it was added (that of the record that added it unless the clock went back; at a startup, of the last record read), the oldest one when entries are merged or a source becomes a range |

The entries of what serves belong to the **generation, not to its serving shards**, so splits, merges and relocations
change nothing in them, and the answers "not indexed" and "incomplete" are read from them directly. When a rebuilt shard
switches, the entries and gaps of the generation are cut by its slice and replaced by those of the shard (section 9.1);
the ranges moved take the sequence of the `shards` record.
An sstable that is known and has no entry is **covered**, for each target separately. When a source without a reference
has left the live set, a `pending` record turns its entry into a checked range entry with the same cause and report;
range entries of the same target, mode, cause and report are merged. Entries of a source are one per target, source,
cause and report: a record that names the source again joins its ranges, the higher sequence where they overlap, the
oldest since. A shard that is being built, or that has a
replacement being built, is not split, merged or relocated; the entries of a shard being built go with it when it is
given up.

The vectors of a vector index that are not searchable yet are reported in the same two levels, for that index only, from
the manifest of its store. The set is thus bounded by the live sstables.

**Gaps.** A shard that did not keep some writes ([section 6.5](04-WRITE-PATH.md) lists when) has a gap: a set of epochs,
the target it belongs to (the generation when it serves, the shard itself when it is being built) and its token slice.

- The gap is held in memory while its epochs are open, that is until their flush transactions have committed and their
  sstables are live; the commit log covers them, and a restart replays them into the index. The `flush` record of
  **every** epoch carries all the gaps marked for it, one per target, the union of the ranges of its marks, which
  makes the flushed sstables pending **for those targets and ranges, in the same record that ends the epoch**. A later
  commit of the shard does not cover them.
- Before a reopened shard or a re-enabled index takes its first entry, the gap is marked for every epoch open at that
  instant ([section 6.5](04-WRITE-PATH.md)); each of these epochs has its own `flush` record, which carries it.
- **Marking and recording exclude each other**: both hold the lock of the journal's state. An epoch whose `flush` record
  is already written while the epoch is still open gets the gap by a `pending` record that names its sstables.
  So a gap marked for an open epoch always reaches the journal, by one record or the other.
- The end of a flush transaction changes no epoch: its epoch ends with its `confirmed` record, or at step 6 of a
  startup that commits it.
- The mark in memory is cleared when the epoch ends. When the flush transaction aborts, every entry that names its
  sstables is removed and the mark stays: the gap of a failed flush lasts until the node restarts
  ([section 6.5](04-WRITE-PATH.md)).
- When the cause has ended the index asks for a flush of the table, so that the build does not wait for the memtable
  to fill. The ranges are reported not indexed from the start of the gap to the end of the builds.

**Records.** A record takes its sequence and changes the state in memory in **one step, under one lock**, whatever its
class, so a replay ends in the same state. The lock is held to change the state and to hand the record to the journal
threads, never during I/O nor while waiting for durability; a dropped write takes it only for the first drop of its
shard in an epoch. A record of an open transaction names sstables that are not live yet: they are known and pending at
once, and never taken for sstables that were read, live or lost before the transaction has ended. The class says what
happens when a record cannot be made durable.

- **Switch**: the caller waits until it is durable, and only then what it changed is used: the new shards serve and
  receive entries, the reports change. No window starts meanwhile, since it would send its entries to the shards being
  replaced and clear ranges already moved. If the record cannot be made durable, the operation is undone (not a disable
  of the index or of its reads, a `pause` or its `resume`): the state becomes what the other records alone give, the
  later ones applied again without it, and the file that follows the failure starts with a checkpoint of that state.
  - **A failed copy does not undo a switch that the other one can still make durable**: the switch is undone only when
    no copy can, or after the timeout.
  - The caller is told what became of the switch: *durable*; *in memory* (a disable, a `pause` or its `resume` that no
    file holds: the command says that it will not survive a restart); *refused*, nothing was written; or *undone*.
    **After *undone* it deletes nothing before `sync()` returns true**: neither the files that the switch was to
    replace, nor its new ones. Until every copy in use has written its next file, the previous ones may hold the
    switch, and a crash brings it back. What deletes files of shards checks it first (`checkNoUndoneSwitchOnDisk`). The
    drop of the index does not: it deletes the journal with the shards, and the index is no longer in the schema, so no
    start reads the switch; and with an unavailable journal the check would never pass, and the files would stay.
  - **While a switch waits, the marks of the gaps are kept twice**: for the targets as they were before it, and as they
    are after it. A write dropped meanwhile marks both, and a `flush`, `pending` or `drop` record written meanwhile
    lists both, for the shards that are not open too. Otherwise a `flush` applied again after an undo would lack the gap
    of the shard that is being built again, or of the one that serves again. When the switch is durable the first marks
    are forgotten, when it is undone the second ones; the extra ranges only cost a build.
  - **Several switches may wait at once**; the undo of one applies again what came after it, the later switches
    included, which wait again. The writer undoes all those that wait together, the last one first, as none of them can
    become durable in the files given up. The generation switched by a `shards` record only becomes serving; the old one
    leaves by its own `generation` record. A `settings` switch that waits is undone, except a disable (of the index or
    of its reads), a `pause` and its `resume`: an enable is undone, also of the reads.
  - **The node starts no operation of its own that changes the targets while a switch waits**: a rebuild or its end, a
    split, a merge, a relocation, the replacement of a shard by an empty one, a change of the generations. The base
    table and the operator are not held back: a truncate starts, a shard fails and reopens, and a `settings` switch is
    given whatever waits. From its notification to the end of its step 4 a truncate holds these operations back too
    ([section 12](#12-lifecycle)): it replaces shards by id, and the undo of a switch would leave the new one over
    those that serve again.
- **Note**: written before the base operation it describes, which it never fails. The caller waits at most
  `flush_wait_timeout`; a flush has one budget for its shards and its record, of which its record gets 5 seconds.
  - **A parked write cuts this wait too**, also when the shards have already finished: once a write is parked for
    memtable space, whenever that is ([section 6.5](04-WRITE-PATH.md)), the flush waits for its record at most 1 second
    more, and not at all once one copy has synced it.
  - **The end of the wait says nothing about the journal.** The caller goes on and the record stays queued. A copy is
    dropped only when it has not synced a record `flush_wait_timeout` after the record was handed to its thread; when no
    copy is left the journal is **unavailable** (below). The epoch of the flush is confirmed once its record is durable,
    not before. After a crash in between, when no copy had synced it, the sstable is live and unknown, and the epoch
    open, as when the journal was unavailable during the flush.
  - **One stuck copy holds every flush too**: a record is durable once every copy in use has synced it, so while one copy
    does not answer each flush waits for its 5 seconds, also when the other copy has the record. That ends when the
    stuck copy is dropped, `flush_wait_timeout` after the first record that it did not sync.
  - **The rewrites of a table share their waits**: scrub, cleanup, `upgradesstables`, garbage collection and relocation
    commit one transaction, and so one record, per sstable. All the `replace` records of a table together wait at most
    `flush_wait_timeout`, plus a tenth of the time that passes; a rewrite that finds this budget spent does not wait.
- **Lazy**: appended without a sync of its own; it becomes durable with the next record. Losing it repeats work.

| Record | Fields | Class | Written |
| :--- | :--- | :--- | :--- |
| `checkpoint` | the whole state, open transactions included, in several frames (below) | switch | first record of every file |
| `generation` | generation, new state or removal | switch | creation, switch, drop |
| `shards` | shards removed, shards added (all that the state holds of each, the attempts included), generation switched, pending entries added; at the end of a rebuild, the target whose entries move to the generation | switch | creation, split, merge, relocation, end of a rebuild |
| `shard-failed` | shard, reason, whether its files are corrupt, attempts: the new count (below) | note | [section 6.6](04-WRITE-PATH.md) |
| `shard-reopened` | shard. It keeps the attempts | note | a failed shard serves again from its last commit ([section 6.6](04-WRITE-PATH.md)) |
| `flush` | transaction id, epoch, identities of the sstables (possibly none), a list of gaps, one per target: target, token ranges | note | before the flush transaction commits |
| `add` | transaction id (a new one for an import, which has no transaction), cause; per sstable, once: identity, ranges, report; the ranges in which all that is pending for the cause, these sstables included, becomes not indexed. The entries apply to every generation, and to every shard being built whose slice they meet | note | before a stream transaction commits; before imported sstables become live |
| `replace` | transaction id, ids of the inputs, identities of the outputs (possibly none) | note | before the transaction of a compaction or another rewrite commits |
| `drop` | transaction id, ids, pending entries added | note | before sstables are dropped without a rewrite. Outside a truncate and a drop of the table (an unreadable directory) their token ranges get a checked range entry, incomplete, which is built once the sstables have left the tracker or the drop has failed. That of a truncate holds a plain entry over the whole ring, *not indexed*, cause *truncate* ([section 12](05-BUILDS-LIFECYCLE.md)) |
| `abort` | transaction id | lazy | the transaction failed after its record. The entries that name its new sstables are removed; those of a `drop` stay |
| `built` | kind (source scan, range build), target, token ranges without the slices that failed, ids of the sstables read that have an entry for the target, start sequence of the window | note | after the commit of the shards that hold the ranges |
| `pending` | entries added, of a source or of a range, with the ids of the sources they replace; or the token ranges that are kept (cleanup) | note | reconcile, a source that has disappeared, a gap after its `flush` record, cleanup |
| `confirmed` | epoch | lazy | the flush transaction has committed and its sstables are live |
| `retired` | an epoch, or every boot up to one ([section 6.5](04-WRITE-PATH.md)) | lazy, except for boots | clean memtable; earlier boots, once their placeholders are committed. The epochs dropped by a truncate are in its own record |
| `truncate` | step (started, applied, cleared), `truncatedAt`, ids grouped by data directory, pending entries added, shards removed and added (as in `shards`), epochs retired | note | section 12 |
| `settings` | a switch (disabled, reads disabled), `pause`, an override, the format written | switch; but a disable (of the index or of its reads), a `pause` and its `resume` change the memory in any case, are not undone, and are in the next checkpoint ([section 8.2](04-WRITE-PATH.md)) | operator commands |

- **Sequences of pending ranges.** A record does not repeat them: every range it adds or moves gets the sequence of the
  record itself, in memory and in a replay. Only a checkpoint writes the sequence beside each token range of each entry.
- **`built` on replay.** From the entries of its target, and in its token ranges only, it removes every part whose
  sequence is lower than the start sequence and whose source is one of the ids; for a range build, also the parts
  without a source. The rest stays.
- **Unknown targets.** A target named by a `flush`, a `pending`, a `drop` or a `built` that is neither a generation nor
  a shard being built, in the state the record is applied to, is ignored, in memory and in a replay. A `shard-failed`
  or `shard-reopened` that names a shard not in the state is ignored. While a switch waits they are written for the
  shards it removes too, so that an undo finds the state of the shard.
- **Attempts.** `shard-failed` gives the count after this failure: one more than before, or 1 when the shard had been
  open for 1 hour without a failure. The hour is measured in memory and starts again at a restart. **A shard that
  replaces a failed one takes its count**, in the `shards` record, so files that become corrupt again and again reach
  `shard_rebuild_max_attempts`. Every other new shard starts at 0: one made
  by a split, a merge or a relocation, one that replaces a shard for `nodetool json_index rebuild` or for a truncate.

**File.** A journal is a sequence of files `json_index/<nonce>/journal/<n>.log`, `n` increasing, in **two copies** on
different data directories; with a single data directory, in two files there (`<n>.a.log`, `<n>.b.log`).

- *Header*, readable by any release, 96 bytes in header version 1, big-endian: magic `JSONJRNL` (8 bytes), header
  version (2), header length from the magic to the checksum (2, exactly 96 in version 1), format major and minor (2 and
  2), table id (16), creation nonce (16), definition hash (16, below), file number (8), boot counter (4), sequence of its
  checkpoint (8, from 1), salt (8, random: drawn from `SecureRandom` for each new file, never logged nor shown), CRC32C
  of the bytes before it (4). A later
  header version only adds fields before the checksum, and pads the header with zeros to a multiple of 8 bytes. A
  checkpoint has the sequence of the last record it includes. Two checkpoints hold a change that no record describes,
  and **take a new sequence of their own**: the one written at startup (the new boot counter), and the one that follows
  an undone switch. If one of them is damaged, the previous file cannot stand for it: the hole in the sequences shows
  it.
- *Frame* of a record, big-endian, padded with zeros to a multiple of 8 bytes: payload length (4 bytes, at most 1 MiB),
  type (1), sequence (8), highest sequence known durable when it was written (8, below the sequence), wall clock in
  milliseconds (8), head checksum (4), payload, frame checksum (4). The head checksum is the CRC32C of the header's
  checksum (its 4 bytes) followed by the 29 bytes before it, the frame checksum that of the header's checksum followed
  by all the bytes of the frame before it: a frame is valid only in its own file, so a copied frame is not one of the
  file. The header's checksum covers the salt, so nobody who has not read the header can write a frame of the file:
  not a frame that a document or an option carries in a string, which a reader looking for valid frames would
  otherwise take for a record. The head checksum lets a reader trust the length before it reads the payload. Within a
  file the sequences follow each other from the header's.
- *Size*: a checkpoint is not one record but a frame `checkpoint`, frames `checkpoint-data` and a frame
  `checkpoint-end`, all with the sequence of the checkpoint: the data frames carry the items of the state one after the
  other, each as its kind and its byte length (unsigned `vint`s) and its bytes; the end gives the number of items, the
  number of bytes of the data and their CRC32C, without seed. **An item is at most 1 MiB.** A record of a transaction
  whose payload would pass 1 MiB − 64 bytes is written in parts (below). **Any other record above 1 MiB is not
  written**: the journal thread handles it as a failed write, and the checkpoint of the next file holds the change in
  items. `built` and `truncate` can get there with tens of thousands of sstables: each such record then costs a new
  file and its checkpoint, which holds the change in items of at most 1 MiB each, so the new file never needs that
  record again and the recovery cannot loop. The writer keeps the other records, and every item, below their limit:
  - the definitions of the JSON indexes of a table, each index's name, nonce and options as the `generation` record
    stores them, are at most 256 KiB together, which `CREATE INDEX` enforces ([section 5.1](03-CQL.md)). The other
    fields of a `generation` record or item take a few KiB, so it stays under 300 KiB whatever the number of path
    indexes, more than three times below the 1 MiB of a record;
  - the reason of a failure is cut to 1,024 bytes of UTF-8, between two code points;
  - a pending entry with more than 16,384 ranges, with a source or not, is written as several entries of the same
    target, source or mode, cause and report, which the state merges again. With Murmur3 tokens and a sequence per
    range, 16,384 ranges take about 540 KB in an item;
  - the truncated sstables of one data directory may take several items: the reader joins the consecutive ones of the
    same directory.

  A reader holds one frame and one item at a time, and decodes an item that lies whole in one frame from the frame,
  without a copy; it also holds every part of a transaction written in parts until it reads the last one (below), and
  the number of parts has no cap. Reading an item of 1 MiB allocates up to about 60 MiB, mostly short-lived, for the
  shapes that make the most objects from their bytes: an open `flush` of gaps with no range, an open `drop` of entries
  with no range, a map of short options. With the UUID sstable ids that this fork writes by default it allocates about
  140 MiB, because `UUIDBasedSSTableId` formats its text when it is built, about 2.5 KB of garbage per id; the fork has
  no cheaper way to build one. For the same reason, reading a compaction of 100,000 sstables into 100,000, with UUID
  ids, in 8 parts allocates about 615 MiB, of which about 480 MiB is that text; the parts and the merged transaction
  are live together for a moment, about twice the transaction, which the state holds anyway.
- *Transactions in parts*: a `flush`, `add`, `replace` or `drop` whose payload would pass 1 MiB − 64 bytes is written
  as several records of its type and transaction id, its **parts**, numbered from 0, each with a payload of at most
  1 MiB − 64 bytes. The *part* field, an unsigned `vint` after the transaction id, is the number of the part times 2,
  plus 1 when more parts follow: a transaction of one record has 0, and a transaction in three parts has 1, 3 and 4.
  The part number is at most 2^30 − 1. A transaction of one record may have empty lists: a `flush` with no sstables
  and no gaps is legal. Each part of a transaction in several parts holds the other fields of the transaction (epoch,
  cause), the same in every part, and at least one element of its two lists: the elements of the first list, then
  those of the second, in their order; a part never holds an element of the first list after one of the second.
  - A transaction holds at most one gap per target, the union of the marks of that target, and one added sstable per
    sstable id. Two gaps have the same target when its kind and id are equal; two sstable ids are the same when their
    kind and bytes are equal, of a kind this release knows or not; values compare as decoded, whatever bytes encode
    them and whatever fields a later minor adds. A gap, or an added sstable, too large for a part continues from the
    last element of a part to the first element of the next one, which is **the same element** when it is a gap of the
    same target, or an added sstable of the same id; an added sstable that continues has the same known sstable and
    report in both parts, else the parts are damage. The reader joins their ranges, in order. Since a gap's target or
    an added sstable's id is never repeated in a transaction, an element that has the identity of the last one of the
    previous part always continues it, and any other repeat of a gap's target or of an added sstable's id, in a part
    or across parts, is damage; the other lists may repeat an id, as a record of one part may. A gap or an added
    sstable holds at most the ranges of the ring's tokens; an entry holds at most 16,384 ranges and a known sstable
    takes under 200 bytes, so these are never split.
  - The parts take consecutive sequences, nothing comes between them, and they are never in two files: the writer
    writes them back to back, syncs once after the last, and does not rotate between them; the caller of the note waits
    for that sync, so all parts are durable before the transaction log commits. When a write fails between two parts,
    the writer rotates and writes the whole transaction again, from part 0, in the new file; the parts already in the
    old file are a torn tail there, as below. An `abort` names the transaction once.
  - The reader requires parts 0, 1, 2, … of one type and transaction, in order: a transaction whose first record is
    a part above 0, a missing or repeated part, a record that is not the next part, an empty part, or parts that
    differ in their other fields or do not merge, is damage, never a smaller transaction. It checks these rules as
    each part arrives, so parts that break one are damage whether their last part was written or not; the end of what
    holds is then the start of the first part, and the parts before the one refused are counted as dropped. It passes the transaction on once, merged, with the frame, and so the sequence,
    of its last part. Parts without their last one at the end of the file, or before an invalid frame that no later
    frame says was durable, are a torn tail: the transaction is not durable, the end of what holds is the start of its
    first part, and its parts are counted as dropped, with the valid frames after the invalid one; when a later frame
    says that the invalid one was durable, the file is damaged and they are counted the same way.
  - A checkpoint holds an open transaction in parts as one item of kind 7 per part, numbered as above, consecutive, in
    order, each with the sequence of the transaction, that of its last part; the reader passes them on as one item. An
    item between them, another sequence, parts out of order or empty, or a checkpoint that ends inside them, is damage
    of the checkpoint. Each part counts as an item in the number of items of `checkpoint-end`.
- *Frames of a checkpoint*: nothing comes between them; a record that arrives while a checkpoint is written is written
  after its end. A data frame may be empty, an item and a field of it may continue in the next data frame, and the
  durable sequence may differ from one frame of the checkpoint to the next. It is at most the sequence before the
  checkpoint: a checkpoint never says that it is durable itself, and the durable sequence counts records, of which the
  checkpoint is the last one included. A frame of an unknown type inside the checkpoint is skipped and counted; after
  its end, any frame with the checkpoint's sequence is damage.
- *Aborts after a checkpoint*: every checkpoint is followed in its file, before any other record, by an `abort` record
  for each open transaction that had one, so a startup checks the ids of a failed drop whatever checkpoint it reads.
  They are ordinary records, appended with the checkpoint under the lock of the state with the next sequences, and
  written to every copy: a copy that did not start a new file writes them too, where they repeat an `abort` it holds,
  which changes nothing. In a new file they are written before its sync and its rename.
- *Format of a file*: the format written, in the checkpoint and in every `settings` record, has the major of the header;
  a change of the format written starts a new file. A reader takes another major for damage.
- *Reading*: a frame is valid when both checksums match and its padding is zero. At the first invalid frame after the
  checkpoint the rest of the file is searched for valid frames: from the claimed end of the frame when its head checksum
  matches, else from the next multiple of 8 bytes; a frame whose head checksum matches is skipped whole, whether the rest
  of it is valid or not, so every byte is checksummed a bounded number of times. A valid frame whose sequence is above
  the expected one and whose durable sequence is at least the expected one proves damage; the other valid frames found
  are dropped with the torn tail, and the reader reports how many and the highest sequence among them. A valid frame at
  the expected place whose sequence is another one, or that is a part of a checkpoint after the checkpoint, is damage,
  not a torn tail.
- *A damaged checkpoint*: when the checkpoint cannot be read whole, the reader says so and searches, as above, for the
  first valid frame whose sequence is above the checkpoint's (startup step 2 needs the records that follow it). The
  search starts after the frame of the checkpoint found invalid, or after the frame whose content is wrong (an item
  that cannot be decoded, an end that disagrees with the data), or at the frame that ended the checkpoint too early.
  When that frame is the checkpoint's sequence plus one the records are read from it; else it is taken as the first
  frame of a search after an invalid one, and the file ends as above, damaged or torn. The reader then gives as the last
  sequence that holds the last record passed on, not counting the parts of the damaged checkpoint, or -1 when there is
  none, and as the end of what holds the end of that record, or the end of the header.
- *Rotation*: when a file passes `journal_file_size` (default 16 MiB) and twice its own checkpoint, the next one is
  written: checkpoint, sync, rename from a temporary name, sync of the directory. The previous file is synced to its end
  first, and kept, older ones are deleted. Meanwhile the copy counts with what it had synced: the other copy alone makes
  nothing durable. No checkpoint is written while a switch waits: the rotation waits for it to be durable or undone.
  A checkpoint written meanwhile would hold the switch, and its undo, by the other records alone, could not remove it.

**Bytes of the payloads** (format 1.0). A payload holds the fields of its record in the order below, and nothing else;
a later minor format adds fields only at the end of a record, of a value marked [v] or of an item, each with a default:
a reader skips those it does not know, and takes a field it knows that is absent at the end as its default.

**Later minors.** A node writes the previous format until the upgrade is confirmed, and binaries are not rolled back
after the confirmation, `upgrade_format` ([section 19.4](09-OPERATIONS.md)): in a supported procedure a release never
reads a file of a later minor. Reading every minor of its major, with the readings of unknown codes below, is a safety
net, not a supported way back.

| Type | Bytes |
| :--- | :--- |
| number | Cassandra's unsigned `vint`: the number of leading one bits of the first byte is the number of extra bytes (0 to 8); the other bits of the first byte, then the extra bytes, big-endian, are the number. A writer writes the fewest bytes; a reader accepts more. At most 2^63 - 1 for ids, sequences, epochs, boot counters, lengths of data files and the two numbers of a checkpoint end; at most 2^31 - 1 for codes, kinds, counts, byte lengths, split factors, attempts and the part field; at most 255 for the type of an open transaction. A larger value is damage |
| time | Cassandra's signed `vint`: the number `(n << 1) ^ (n >> 63)` as above, all 64 bits |
| boolean | one byte, 0 or 1 |
| code | a number: the code of a value of an enumeration (codes below) |
| optional | a boolean, then the value when it is 1 |
| string | its byte length (a number) and its bytes in UTF-8 |
| list | its count of elements (a number) and its elements |
| map | its count of entries (a number), then each key and its value, two strings, the keys in increasing order of their bytes, unsigned |
| value [v] | its byte length (a number) and its fields; an item, and the payload of `settings`, hold the fields of their value directly |
| token | its byte length (4 bytes) and the bytes of its partitioner's `TokenFactory.toByteArray`: Murmur3 the long (8 bytes), random the two's complement of the integer in the fewest bytes, byte-ordered the bytes, order-preserving the string in UTF-8. A table with a JSON index has Murmur3 tokens ([section 2](01-ARCHITECTURE.md)), so format 1.0 writes only those; the others are described for a later format. A reader accepts only the bytes the factory writes again for the token they give |
| range | its left token and its right token |
| sstable id | its kind (a code), the byte length of its bytes (a number), its bytes: sequence (0) a 4-byte integer, not negative, UUID (1) and ULID (2) 16 bytes, most significant first. An id of another kind is kept as its kind and bytes, and matches no sstable |
| transaction id | 16 bytes, most significant first, of a UUID of version 1 |
| nonce | 16 bytes |
| format | major and minor, two numbers up to 65535 |

Tokens, ranges and sstable ids are not values [v]: they take no length, and no field can be added to them.

| Value [v] | Fields |
| :--- | :--- |
| target | kind (code), id (number) |
| known sstable | sstable id, length of the data file (number), kind of check value (code), check value: its byte length (number, at most 64) and its bytes, first token, last token |
| gap | target [v], ranges (list) |
| pending entry | target [v], ranges (list), a boolean for a source, then the source (sstable id) when it is 1, else the mode (code), cause (code), report (code), since (time) |
| replacing entry | pending entry [v], ids of the sources it replaces (list of sstable ids) |
| added sstable | known sstable [v], ranges (list), report (code) |
| definition | name (string), nonce, options (map) |
| generation | id, state (code), document index (definition [v]), path indexes (list of definitions [v]), analyzer versions (map), format |
| shard | id, generation id, slice (range), data directory (string), split factor (in hundredths of the target), created Lucene version (string), state (code), ids of the shards it will replace (list), reason of the last failure (optional string), corrupt (boolean), attempts |
| settings | disabled, reads disabled, builds paused (three booleans), overrides (map), format written |
| truncated sstables | data directory (string), ids (list of sstable ids) |
| truncate head | step (code), `truncatedAt` (time) |

| Type | Code | Payload |
| :--- | :--- | :--- |
| `checkpoint` | 1 | time (time), next generation id, next shard id, low-water mark of the epochs, truncate marker (optional truncate head [v]), settings [v]. The boot counter of the state is the header's |
| `checkpoint-data` | 2 | bytes of the items |
| `checkpoint-end` | 3 | number of items, number of bytes, CRC32C of the bytes (4 bytes) |
| `generation` | 4 | id, the generation (optional [v], absent for a removal; its id is the record's) |
| `shards` | 5 | ids removed (list), shards added (list of [v]), id of the generation switched (optional number), pending entries added (list of [v]), target whose entries move to the generation (optional [v]) |
| `shard-failed` | 6 | shard id, reason (string), corrupt (boolean), attempts |
| `shard-reopened` | 7 | shard id |
| `flush` | 8 | transaction id, part (number: part × 2, + 1 when more follow), epoch, sstables (list of known sstables [v]), gaps (list of [v]) |
| `add` | 9 | transaction id, part (number: part × 2, + 1 when more follow), cause (code), sstables (list of added sstables [v]), ranges not indexed (list of ranges) |
| `replace` | 10 | transaction id, part (number: part × 2, + 1 when more follow), inputs (list of sstable ids), outputs (list of known sstables [v]) |
| `drop` | 11 | transaction id, part (number: part × 2, + 1 when more follow), ids (list of sstable ids), pending entries added (list of [v]) |
| `abort` | 12 | transaction id |
| `built` | 13 | kind (code), target [v], ranges (list), sstables read (list of sstable ids), start sequence |
| `pending` | 14 | entries (list of replacing entries [v]), ranges kept (optional list of ranges) |
| `confirmed` | 15 | epoch |
| `retired` | 16 | kind (code), epoch or boot counter |
| `truncate` | 17 | step (code), `truncatedAt` (time), truncated sstables (list of [v]), pending entries added (list of [v]), shard ids removed (list), shards added (list of [v]), epochs retired (list) |
| `settings` | 18 | the fields of settings |

The items of a checkpoint, in this order: generation (kind 1: the fields of a generation), shard (2), ended epoch above
the low-water mark (3: a number), known sstable (4), pending entry (5: pending entry [v], then the sequences of its
ranges, a list with one number per range), truncated sstables of the marker (6), open transaction (7: its sequence, its
type (number) and its payload (byte length and bytes), or one part of it, as above). An open transaction of a known type
other than `flush`, `add`, `replace` and `drop` is damage.

**Codes**, which never change, and what a reader does with a code it does not know: it keeps the number, writes it
again unchanged, and reads it as below; the state reads these through one class of the journal's package. Only a new
major adds a value to three of them: a reader takes an unknown code there for damage of the record, or of the
checkpoint, as it does a truncate head of step cleared in a checkpoint.

| Enumeration | Codes | Unknown code |
| :--- | :--- | :--- |
| record type | above | the record is skipped and counted; an open transaction of that type is kept and written again |
| item kind | above | the item is kept and written again, and changes nothing else |
| target kind | generation 0, shard 1 | damage |
| generation state | building 0, serving 1 | damage |
| shard state | building 0, serving 1, failed 2 | a failed shard whose files are corrupt: it is rebuilt while it has attempts left, else it stays failed and not indexed until an operator rebuilds it (startup step 7) |
| mode | plain 0, checked 1 | checked |
| cause | first build 0, bootstrap 1, other ownership change 2, lost shard 3, gap 4, repair 5, import 6, truncate 7, reconcile 8 | reconcile |
| report | not indexed 0, incomplete 1 | not indexed |
| kind of check value | statistics 0, digest CRC32 1, digest CRC32C 2, digest CRC64NVME 3 | the check value matches no sstable: the sstable is taken for one that changed |
| sstable id kind | sequence 0, UUID 1, ULID 2 | the id names no sstable. It must stay out of sorted structures that use `SSTableIdFactory.COMPARATOR`, which does not know it |
| `built` kind | source scan 0, range build 1 | the record is ignored: its ranges stay pending |
| `retired` kind | epoch 0, boots 1 | the record is ignored |
| truncate step | started 0, applied 1, cleared 2 | damage |

`test/data/json-index/journal-1.0.txt` holds a file with a record of every type, one field by line with its name.

**Commit user data** (format 1.0), the content listed under "Commit user data" below. Lucene keeps a map of strings;
the index stores each entry under `user:` followed by its name, and each maintained vector index under `vectors:`
followed by its nonce, with an empty value. A *string* below is its length in UTF-16 units, in decimal, a colon and its
characters, so a name or a path may hold any character. Numbers are in decimal, written as `Long.toString` does.

| Name | Value |
| :--- | :--- |
| `nonce` | the creation nonce of the document index, 32 lower-case hexadecimal digits |
| `format` | `major.minor`, each a number |
| `generation` | the id of the generation |
| `path_indexes` | for each path index of the generation, in the increasing order of their names by UTF-16 units: its name and its nonce, two strings |
| `value_paths` | the paths of the option `value_paths` of the document index, in its order, strings; empty when none. Those of a path index with `values` follow from its nonce in `path_indexes` |
| `shard` | the id of the shard |
| `parents` | the ids of the shards it was made from or will replace, separated by commas; empty when none |
| `state` | `building` or `serving` |
| `slice` | the left and the right token of the slice, two strings, as the token factory of the partitioner writes them |
| `split_factor` | the split factor, in hundredths of the target: a number |
| `dedicated_paths` | for each dedicated path, in the order in which it was added: one digit, 0 plus 1 for "declared" plus 2 for "both", then the path, a string |
| `boot_counter` | the boot counter of the node when the commit was made |
| `journal_sequence` | the last sequence of the journal durable when the commit began |

A reader refuses as damage a commit that lacks one of these entries or has one in another form, the numbers included:
the shard is then unreadable (startup step 7). It ignores an entry it does not know: a later minor adds entries, and
changes none. A commit whose `format` has a major the release cannot read is not damage: startup disables the index, as
for a journal header of that format ([section 19.3](09-OPERATIONS.md)), and neither replaces the shard nor moves it
aside. `test/data/json-index/shard-1.0` holds a shard whose last commit has every entry.

**Writing.** One journal thread **per data directory** appends and syncs the copies in that directory, for all tables;
records that arrive together share one sync. A record is durable when every copy in use has synced it. Callers (the
flush thread, compaction threads) never touch the disk of the journal: the wait of a note is bounded, so a stuck disk
cannot stop the flushes of the node.

- **A file is never written again after a failed write or sync.** A partial record would hide the ones after it, and
  after a failed `fsync` the kernel may have dropped the pages. The journal thread writes a new file, starting with a
  checkpoint of the state in memory, and goes on there.
- **One good copy is enough.** When a directory fails, the node continues with the other copy, raises an alert, and
  creates a new second copy on another directory if there is one. A directory that does not answer is treated as one
  that fails: a copy that has not synced a record `flush_wait_timeout` after it was handed to its thread is dropped from
  use, and the record counts as durable with the other one. The directory is then out of use for the journals of every
  table until its thread returns, so the wait happens once, not once per table.
- **Unavailable**: no copy can be written. The table's JSON indexes are not queryable, an alert is raised, the state
  goes on in memory, and a new file is tried with back-off; when it succeeds its checkpoint holds everything.
  The status of the index gives the last error. The back-off, from 1 second to 1 minute, doubles until the copy has been
  written for 1 minute without a failure, so that a disk that takes the new file and not the next records does not make
  the index change its status every second. An error of the node itself in a change of the state is not tried again:
  nothing more is written, and the status says that only a restart, or a new index, ends it.
  Meanwhile **no caller waits**: a note changes the state in memory and returns, a switch is refused at once, except a
  disable, a `pause` and its `resume` (`settings`, above). To leave room for it on a full disk, each copy keeps a spare
  file of `journal_file_size` that is deleted first: `spare`, or `spare.a` and `spare.b` for the two copies in a single
  data directory. A crash can also leave files named `*.tmp`, never complete. The startup reads none of them: it ignores
  or deletes them.
- **Order with Lucene.** `built`, `retired` and the switch of new shards come after the Lucene commits they describe.
  A crash in between repeats idempotent work.

**Call sites.** The lifecycle transactions do not all have what the journal needs, so there are four, all no-ops for
tables without a JSON index; a failure of the index is logged and ignored, except an `OutOfMemoryError`, which fails
the transaction:

| Site | Record | Data |
| :--- | :--- | :--- |
| `ColumnFamilyStore.Flush.flushMemtable`, after `openResult` of the writers and before they commit | `flush` | the memtable (its epoch) and the readers, none when the flush wrote nothing. The flush transaction is an offline one over a dummy tracker and never lists its sstables. A flush that fails after the call while its memtable is still flushing reports the abort, also when its transaction has committed: those sstables are then live after a restart. When a later checkpoint no longer holds the flush, startup step 9 finds its sstables live and unknown and pends them by size; the epoch, never confirmed, is replayed. A flush whose sstables reached the tracker reports no abort |
| `CassandraStreamReceiver.finished`, before `finishTransaction`, when the stream does not go through the write path | `add` | the readers and `session.streamOperation()`, which the transaction does not know. A stream through the write path (views, CDC) records nothing here: its rows are indexed as writes and its flush records them |
| `LifecycleTransaction.doCommit`, before `log.commit`, for a real tracker | `replace` | inputs = originals made obsolete, outputs = new readers that are not originals, compared by sstable id. When both are empty nothing is written: early opening and index summary redistribution replace a reader by another of the same sstable. The outputs are already live in the tracker, marked as compacting, and the inputs are already out of the live set. Only the groups that observe the transactions are called |
| `Tracker.dropSSTables` before its log transaction finishes; `Tracker.addSSTables`, before the sstables enter the view | `drop`; `add` | the sstables. A `drop` is a truncate, a drop of the table or the removal of an unreadable directory; the call of a truncate must not wait for a compaction of the table, which is stopped meanwhile, and that of a drop of the table must not wait for the schema, whose update it runs in. A removal that a failure of the index leads to (an `FSReadError` under `best_effort`) runs once every group has been told of the event, before the operation goes on, and is recorded as any other. Received streams also come through `addSSTables`, which does not record them again; an import or a stream that fails after the call but before its sstables reach the view is reported as aborted, and one that fails later stays an open transaction until a tracker notification or a `replace` names its sstables, or the next start |

The third site is in the commit and not in the prepare step because a prepared transaction can still abort. When
`log.commit` throws and the transaction aborts, the abort path calls the index: the inputs keep the state they had, and
`abort` is written. `log.commit` can throw after its COMMIT record is durable: the transaction then aborts in memory,
but after a restart its outputs are live, and step 6 of the startup trusts them over the `abort` record.

**What the journal did not hear of in time.** An input of a `replace` that is not known had rows that the index may
lack: a `pending` record written just before the `replace` gives it a checked entry from its first to its last token,
*not indexed*, else the output would count as covered. The sstables of a stream or an import whose hook failed are
recorded as an import once the tracker has them, and those that a compaction has replaced before that get the same
checked entry.

A transaction that read the flag of the table before its first JSON index was registered is not recorded, and one that
began before may be recorded without its start: `CREATE INDEX` makes all live sstables known with a whole-ring range
entry whose cause is *first build*, and step 9 of the startup compares the live sstables with the known ones. An
`abort` for a transaction the journal never saw is ignored. The same holds when `Tracker.dropSSTables` fails and puts the sstables back; the
range entries of that `drop` stay. They may have been merged with older ones, from which nothing tells them apart, and
cost a build of ranges that lack nothing.
Until the commit has returned **and the new sstables are in the tracker**, the record is an *open transaction* in memory
and in checkpoints. For a flush, a stream or an import the two are separate steps: the tracker receives the sstables
after the commit. A flush is no longer an open transaction from then on, also when its record is not durable yet and its
epoch still open: the sstable may be compacted before that, and a start from a checkpoint that lists the flush as open
would take it for one that never happened and drop its gaps.

**Sstable identity**: the id, the length of the data file, and a check value: the bytes of the digest component when
there is one (CRC32, CRC32C or CRC64NVME, all optional), else the CRC32C (4 bytes) of, from the statistics, the byte
length (4 bytes) and the bytes of the first key, the same for the last key, the minimum and maximum timestamps and the
row count (8 bytes each), big-endian. Metadata rewritten in place (repair status, level) changes none of it.

**Identity of the index.** `CreateIndexStatement` writes a random 128-bit **creation nonce** into the option `nonce` of every
JSON index, vector indexes included; it does so before the check for an equal existing index, which ignores the nonce,
and a value given by the client (the output of `DESCRIBE`) is replaced. The id of an index is derived from its name, so
it cannot tell an index from one dropped and created again.

- The nonce of the document index is in the path of all its files and in the journal header, with a **definition
  hash** (not the fingerprint that the read path sends to replicas, [section 5.2](03-CQL.md)): a hash of its frozen
  options: the first 16 bytes of the SHA-256 of the options as the schema stores them, without `class_name`, `target`
  and `nonce`, in the increasing order of the bytes of their names, each as the byte length of its name in
  UTF-8 (unsigned `vint`), the name, the same for its value. A later release does not add its new options to an
  existing definition, where they read as their defaults, so the hashes of existing indexes stay as they were. It
  catches options changed under the same nonce, which only an edit of the schema outside CQL makes. Its cost: a release
  or a schema migration that rewrites the stored options discards the journal of every JSON index and rebuilds it.
- **They are compared every time the index instance receives its metadata**, and a mismatch discards the index data and
  builds the index:
  - *when the table is opened*: directories of `json_index/` with another nonce are deleted, and with no JSON index in
    the schema the whole directory is (C42 of [section 13](10-PROJECT.md)). This covers the files that the drop of the
    last JSON index did not delete, because the node died inside the drop or the deletion failed. A node that was down
    during a drop still has the index in its schema when it opens the table, so it keeps the directory, and deletes
    the files when the drop reaches it by schema pull, as every drop does. A journal whose nonce or definition hash
    does not match the schema is discarded with its data;
  - *when an index is created on a running node*: the new instance uses only the directory of its own nonce; what a
    dropped index has not deleted yet is in another one;
  - *when the schema of an existing index is reloaded*. A drop and a re-creation under the same name that reach the node
    as one schema change (it pulls the schema after a stop or a partition) are an altered table, not a dropped and a
    created index: `SecondaryIndexManager.reload` keeps the instance and `addIndex` calls `reloadIndex`, which runs the
    task of `Index.getMetadataReloadTask(newMetadata)`. When the class of the index changed too, the manager removes the
    old index and creates the new one ([section 13](10-PROJECT.md), C47). Two coordinators that create an index of the
    same name at once, as when every instance of an application runs its DDL at start, are the same case: each writes a
    nonce of its own, the options of the later statement win on every node, and a node that had applied the other ones
    reloads the index with a new nonce.
- **The reload task** runs on the schema thread, so it only switches and leaves the work to the index's executors. The
  same nonce and definition hash: nothing to do, except for a document index that had lost to another one which the new
  metadata no longer has ([section 2](01-ARCHITECTURE.md)): steps 2 and 3 below run for it. The reverse too: when the
  new metadata has a document index with a lower id, this one stops as for a drop, deletes its directory and reports
  `BUILD_FAILED`. With another nonce or definition hash, before the task returns, the old content stops serving: reads are
  refused, new entries are dropped, the status is building, and no hook writes to the old journal any more. The first
  index of the table that is reloaded does it for the whole group, from the new table metadata. Then, in the background:
  1. the old shards, stores and journal are closed and `json_index/<old nonce>/` is deleted;
  2. an empty index is opened under the new nonce, as `CREATE INDEX` on this table would do: new journal, all live
     sstables known, empty shards, a plain range entry for the whole ring with the cause *first build*. The transactions
     that were open in the old journal, and what the hooks reported since the task, are in its first checkpoint. A crash
     before this step is over is the case of the table being opened;
  3. steps 2 to 4 of section 9.1: the write-order barrier, the flush, the build.
- A path index that is in the schema but, by nonce, not in the serving generation, or for a sort path not in the
  commit data of every shard, is handled as a new one (section 9.4). A vector store with an unknown nonce is deleted,
  by a release that supports vector indexes; an earlier one leaves `vectors/` alone.

**Commit user data.** Every Lucene commit carries: nonce, format version, generation id with the names and nonces of its
path indexes, shard id, the ids of the shards it was made from or will replace, state (building, serving), token slice,
split factor, the dedicated paths of the shard with their marks "declared" and "both" ([section
4.5](02-DOCUMENT-MODEL.md)), the nonces of the **vector indexes the writer maintains** (an empty list in the first
release), the boot counter, and the **last journal sequence durable when the commit began**. A path enters the set
before its first document goes to Lucene, and Lucene evaluates the set after it has flushed the documents of the commit,
so it always covers them, with no separate record. Nothing about vector ids or stores is in it.

- The declared paths of a new shard come from the definition of its generation in the journal, never from the schema.
- After the record that switches a new shard in, the shard commits once more, without documents, with the state
  "serving"; the directories of the shards it replaced are deleted after that commit.
- The list of vector indexes shows a **rollback**: a release without vector search writes documents that carry no vector
  id. When a later release opens a shard whose commit lacks the nonce of a vector index of the schema, the slice is
  scanned again, and is not indexed for this vector index meanwhile ([section 14.2](07-SEARCH.md)).
  - A commit writes the list of its **writer**, never the one of the commit that was opened. A merged shard has what
    both sources have.
  - The manifest of the store records the slice as not scanned **before** such a shard commits again: that commit names
    the vector index, so a crash after it would otherwise hide the hole.
- The names and nonces of the path indexes show it for a **wildcard index** ([section 5.6](03-CQL.md)) and for one with
  `values` ([section 5.1](03-CQL.md)). They are those that the writer maintains and, for a shard that was opened, only
  those that the opened commit has too. A release that does not support the index has it in no generation (section 9.4),
  so the commits it writes do not name it, and no later commit of the shard names it again. A merged shard has what both
  sources have. The generation of such a shard counts as one without the index: a new one is built, and patterns are
  answered from the terms, and `$hasValue` by the matcher, meanwhile.

**Startup.** In this order, before commit log replay:

1. A readable journal in `json_index/<nonce>.new/`, with the nonce of the schema: complete the `disable --drop-data`
   that was interrupted (steps 2 and 3 of [section 8.2](04-WRITE-PATH.md)). One that is not readable: delete
   `<nonce>.new`. Then delete what the identity rules above say.
2. **Choose a journal.** Look in every data directory of the table, whatever their order in `cassandra.yaml`. A header
   with a format the release cannot read disables the index ([section 19.3](09-OPERATIONS.md)): nothing is written or
   deleted until a release that reads it is back, or until `disable --drop-data`, which deletes the data of this nonce
   and starts a new journal. For each copy, read the
   newest file: checkpoint, then records in sequence. If its checkpoint is damaged, start from the previous file and
   continue with the records of the newest. The sequences must then be contiguous, up to that of the lost checkpoint,
   which the header gives, and beyond: a newest file opened after a failed write holds in its checkpoint records that
   are nowhere else, so a hole, or an unreadable header, means that the copy is **damaged**. So does a previous file of
   another boot, which may be that of a stale copy and end at that sequence by chance. A copy whose newest file has
   another nonce or definition hash is not used. Take the copy with the highest pair (boot counter of the header, last
   sequence): a copy that was absent for a restart may have the higher sequence, and is stale.
   - *A torn tail* is normal: at the first invalid record, if no later valid record says that its sequence was
     durable, the file ends there. The unsynced records of a batch may have reached the disk in any order.
   - If a later record proves it was durable, the copy is **damaged**.
3. Read the user data of the last commit of every shard directory, those the journal does not name included. A commit
   with a major format the release cannot read disables the index, as an unreadable journal header does: nothing is
   written, replaced or moved aside.
4. The journal is **lost** (below) when every copy is damaged or absent, or when a commit of step 3 carries a pair
   (boot counter, sequence) above that of the journal. The second case is a stale copy: the directory that held the
   good one is gone.
5. Write a new file on both copies: a checkpoint of the state read, with a sequence of its own and the new boot
   counter, above every counter found. Its number is above every file number found in any copy, and the files of the
   copies that were not chosen are deleted once it is synced on both: the higher number of a stale file would otherwise
   make it the newest at the next start. The files read are never appended to; the results of the next steps are
   ordinary records; the checkpoint is followed by the `abort` records of the open transactions that had one, as after
   every checkpoint. The counter found includes those in the vector store manifests. If this file cannot be written the
   index is disabled for the table until the next start ([section 6.5](04-WRITE-PATH.md)): a boot counter must not be
   used twice.
6. Resolve the open transactions by the sstables that are live (`CANONICAL`); an `abort` record never wins over the
   live set. An sstable that is gone *was live* when a
   later record says so: an input of a `replace`, an id of a `drop` or of the list of a truncate, an sstable read in a
   `built`. A pending entry proves nothing.
   - outputs live, or were live: committed. Chains are followed (A→B then B→C with only C live), and a
     `replace` with no output is committed when its inputs are gone;
   - inputs live and no output: aborted, the record is ignored;
   - every other `replace` with outputs is aborted too (its `abort` was lost, and a later `replace` may have taken the
     inputs). Inputs that are gone and that no later record explains are found by step 9;
   - a `flush` without a `confirmed` record and without sstables is committed: its memtable held no row, and its epoch
     ends;
   - a `flush` without a `confirmed` record, whose outputs are not live and never were: its epoch stays open. The
     entries that name its outputs are removed. An `add` in the same case is dropped; each of its sstables gets a
     checked range entry from its first to its last token for every target, with the add's cause and report, in place
     of its entries: a window of a target that had no entry for it, or a startup, may have read it before it was
     removed;
   - a `drop`: when a drop ends, committed or failed, and at this step, the ids that are no longer live (in the tracker
     when it ends; in `CANONICAL` at this step) leave the known sstables and the others stay; the entries of the drop
     stay in both cases. A `drop` with an `abort` record has failed: its ids that are not live at this step leave the
     known sstables and get a checked range entry from their first to their last token, incomplete, as a known sstable
     gone in step 9.
7. Open the shards the journal names.
   - **One whose attempts are exhausted stays failed**, whether its files are corrupt or not. Its range is reported not
     indexed and it is not replaced automatically; the rebuild asked by the operator sets the count back to 0. The rules
     below are for the shards that have attempts left.
   - One that is missing from every data directory or unreadable, or whose id, generation or slice differ from the journal, is failed and replaced
     by an empty one with a plain range entry.
   - One whose state is *failed*, with files that are not corrupt, is opened at its last commit, as
     [section 6.6](04-WRITE-PATH.md) does on a running node, and `shard-reopened` is written: what was flushed meanwhile
     is in the gaps of the `flush` records, the rest is replayed. With corrupt files it is replaced as above.
   - The vector stores open their own manifests, and record the slices whose commit lacks their nonce, before any shard
     commits ([section 14.2](07-SEARCH.md)).
8. Turn the documents of open epochs of earlier boots into placeholders and commit; those boots are then retired
   ([section 6.5](04-WRITE-PATH.md)).
9. Compare the live sstables with the known ones:

| Found | Action |
| :--- | :--- |
| A pending source that is live | its build resumes on the ranges left |
| A pending source that is gone | a checked range entry for the ranges left, with the same cause and report |
| A live sstable the journal does not know (restored, copied in, written by an offline tool) | an entry with its ranges, reported not indexed whatever its size: nothing says that another replica has its rows |
| A live sstable with the id of a known one and another length or check value | both rows above: the known one is gone, the live one is not known |
| A known sstable that is gone, with no `replace`, `drop` or truncate marker that names it | a checked range entry from its first to its last token, incomplete |

10. If a truncate marker exists, finish it or clear it (section 12).
11. Move the shard directories that the journal does not name to `json_index/<nonce>/orphaned/`, with an
    alert. They are deleted after `orphan_retention` (default 1 day), or earlier when the disk needs the room.

Commit log replay follows. The builds start once the node has joined, or in the pre-join task after a bootstrap.

**A lost journal** is rebuilt from the shards. Every step is conservative: nothing is trusted to be complete.

1. Read the commit of every shard directory with the current nonce, in all data directories. The serving generation is
   the one with shards in the state "serving", the one that covers most of the ring when there are several or none. Of
   two shards of it that overlap (a split or a rebuild was interrupted) a serving one is preferred to one being built,
   then the one with more documents. A shard whose path indexes are unknown to the schema is kept: its extra fields are
   not used.
2. Slices of the ring without a shard get an empty one, with a plain range entry reported not indexed.
3. The rest of the ring gets a **checked range entry reported not indexed**, cause *reconcile*, whatever ranges the node
   owns: a range without data costs nothing. The checked build corrects whatever the lost records described: missing
   rows, documents of lost writes, documents the base table dropped. The epochs of all earlier boots are therefore
   retired without placeholders, and the live sstables become known.
4. The new journal starts above the highest sequence and boot counter found, and its next generation and shard ids above
   those of every directory found, `orphaned/` included. Overrides and switches are back to their defaults, with a
   warning in the log.
5. No directory is deleted while no valid journal exists. The shards that were not chosen go to `orphaned/`, and stay
   there until the checked build has ended.

If no shard can be read, the index is discarded and built.

**Offline rewrites.** `sstableupgrade`, `sstablesplit` and `sstablescrub` leave new sstables and missing inputs that no
record explains: the ranges are not indexed until a build of about the whole node ends. The online
`nodetool upgradesstables` and `scrub` are recorded as any rewrite.

**What the startup does until the checked build and the rebuild of a lost journal exist.** The shards open on the thread
that opens the table, before the commit log replay, and the builds asked for wait until the node has started. The index
answers as soon as nothing is pending that it waits for.

- *Ranges to check.* No build removes a document, so a shard whose slice meets a checked range entry is replaced by an
  empty one with a plain range entry, and built. So is one that meets the entry of a truncate, which may have stopped
  before the shard was emptied. The entries of an sstable go from its first to its last token: **one sstable that covers
  the whole ring means every shard**, as in a table that a compaction has just rewritten.
- *A lost or stale journal.* The files of the index are deleted, and the whole table is built.
- *What it says.* Each shard replaced, and an index built again, is a warning in the log with its reason, and counts in
  `StartupRebuilds`; `RowsReadByBuilds` tells how much the builds have read. A restart that resumes a first build, or the
  build of an sstable received, is neither.
- *Which queries are refused.* As before the stop. Only the small sstables of a repair are answered without: an import,
  however small, and an sstable the journal does not know are refused by node.
- *A change of the table without its record* leaves the whole ring to check: the next start empties every shard. That
  entry is waited for as a note. While the journal is unavailable it stays in memory, and the first files written again
  have it. A crash before that loses it: the start then judges by the sstables that came and went, which shows a rewrite,
  a drop, a stream and an import, and by the epochs that no record ended.
- *An index that stops being the document index* takes no write from then on: its shards close and their files are
  deleted, and it is built from the table if it becomes the document index again. The same entry is in the journal before
  the first write it does not take, for a node that stops before the files are deleted. No build ends that entry.
- *Shards emptied without a record.* `nodetool rebuild_index` fails, and empties nothing, while the journal cannot record
  it. A truncate empties the shards all the same, and their commits, that one and the later ones, name the sequence of
  its record: a journal that lacks it is older than the shards, so the whole table is built.
- *Several directories of one shard*, as a data directory copied to another one leaves: the one with the highest pair
  (boot counter, journal sequence) in its commit is opened.
- *A stop during a compaction* costs no build: its record is durable before it commits, and the live sstables tell
  whether it did. Without the record, as when the disk of the journal does not answer in time or the compaction commits
  after the index has closed, its inputs are gone unexplained: the shards that they meet are emptied.
- *A stop during a stream or an import* costs no build either, but between its record and its commit: the sstables of the
  stream are gone at the start, and nothing says that no build has read them, so the shards that they meet are emptied.
  Those of an import that were moved are live, and are built.
- *Directories.* The files of a shard emptied are deleted. Those of a shard that cannot be read, that the journal does
  not name, or that is an older copy, go to `orphaned/`, where nothing deletes them yet.
- *Documents of an open epoch whose write the commit log has lost* are placeholders until the background task of
  [section 6.5](04-WRITE-PATH.md), which starts after the replay, or `nodetool rebuild_index` has read their rows again.
- *An index opened on a node that has started* begins from empty files: writes have reached the table without it.

Whether the index is queryable does not depend on the state of the generation in the journal. While the journal is
unavailable the index is reported as failed. If the journal of a start cannot be written, the index stays failed until
the next one, which finds the files as they were.

### 9.4 Path indexes and generations

A Lucene document cannot gain an indexed field in place: it has to be written again. A path index with `sortable` has
that done in the shards that serve (below). **Built first**: so has one with an analyzer, until there are generations
(row 8.4 of the [plan](IMPLEMENTATION-PLAN.md)). **Adding** a path index with an analyzer, `wildcard` or `values` builds
a new generation; **the current one keeps serving every query that does not use the new index**, and every `$wildcard`
and `$hasValue`, which work without their index; a `$hasValue` without a matcher waits for it: its replica fails with
`INDEX_NOT_AVAILABLE` until the generation serves. A vector index is built and dropped without a new generation
([section 14.2](07-SEARCH.md)). A codec change is not a generation either ([section 19](09-OPERATIONS.md)).

**Dropping needs no build.** When an analyzer or a sort path is dropped, queries that use it are rejected at once;
when a wildcard index is dropped, patterns are answered from the terms at once, and when value paths are, `$hasValue` by
the matcher. In every case the writers stop producing its fields, and the generation keeps serving. The terms already
written cost disk until the next build of the shard, or `nodetool json_index rebuild`, writes its documents without
them. Three rules make this safe:

- a generation contains path indexes **by nonce**: an index created again under the same name or on the same path is
  not in the generation, so it is built as any new index and never reads the old fields;
- the Lucene fields of a path index are named by its nonce ([section 4.1](02-DOCUMENT-MODEL.md)), for the same reason;
- a dropped sort path, or a path of a dropped wildcard index, stays a dedicated path in the shards where it is one, so
  filters on it do not change.

A `generation` record that removes a generation removes its shards, and the entries and gap marks of the generation and
of its shards.

**A path index that the release does not support**, found in the schema after a rollback, is registered as not
queryable, with a log line. It is in no generation and never fails the table.

When the table has a vector index, the shards of the new generation are cut inside the token slices that the data
directories of the serving one hold, because a shard and its vectors share a directory.

**A sort path, in place.** A path index with `sortable` adds the fields of one more sort path and changes no other
field, so its documents can stand beside those without them, and its build needs no second generation, no build record
and no switch:

1. The writers of every shard take the new sort path: each document made from now on has its fields. A queue makes the
   documents of one key in the order of its entries, so an entry of the build, which is queued later, is applied after
   any document of its key that was made without them.
2. The table is flushed, and its live sstables are scanned as in section 9.1. An entry of this scan whose version **is
   the stored one** writes the document again, where that of any other build is skipped; one older than the stored
   document is skipped, since a write already replaced it. The document keeps its epoch and its marks.
3. At the end of the scan, once its entries are applied and visible, the shard is searched for the documents that still
   lack the sort key, and the row of each is read again. The scan has not met them: their row is not in the table any
   more, as after a compaction that purged a deletion before the index read it (section 9.1). A document without a row
   is removed, one with a row is made again. These entries wait for room and pressure as those of the scan do. They are
   found in windows of about 1000 documents, with one reader open meanwhile. The step is not resumed: after a stop or a
   failure in it, the next build scans the table again from the start.
4. Once these are applied and visible too, the shard takes the name and the nonce of the index in the
   `path_indexes` of its commit data, once every shard is done. The index is then queryable on this node. The commit
   follows and is not waited for: it has the documents that it speaks for, and after a crash before it, or before that
   of one shard of the node, the index is built again.

- **The commits are the record of what is built.** A path index of the schema whose nonce is missing from the commit
  data of a shard is not built on this node, and is built once the document index is: one created while the node was
  down, and one whose build a stop or a crash interrupted, which starts again from the beginning. A commit made during
  the build does not name it. A nonce that is no longer in the schema is ignored, and is left out of the next commit.
- **Queries.** The document index stays queryable, with the sorts on its other paths. A sort on the new path is refused
  by each replica with `INDEX_BUILD_IN_PROGRESS` until its build ends, and the coordinator asks another replica of the
  range that has it. As with the document index, a level needs as many replicas that have it as it reads: two of three
  at `QUORUM`, though the sort searches one. The status of each path index is its own.
- **A second path** added during a build waits for its end, and is built by a scan of its own; paths added while one
  waits share that scan. A drop starts no build, and ends the one that runs when no other index waits for it.
- **Rows that arrive after the build**, by a stream, a repair or an import, are indexed with the new path, as those of
  any write. A row that left the table before the build and comes back, as after a cleanup of tokens that the node lost
  and got again, finds no older document with the same version: step 3 has removed it.
- **Not a declared path of the shards yet.** Which paths are always dedicated is decided when a shard is created
  ([section 4.5](02-DOCUMENT-MODEL.md)). The added path is an ordinary one for the filters on it until then, on the
  catch-all fields when the shard is full: their results are the same, their cost can be higher. Sorts do not depend
  on it.
- **Threads.** These builds run on `build_threads` threads of their own (`JsonIndexRewrite`), so that the sstables
  that a stream or an import adds meanwhile are indexed without waiting for the end of a scan of the whole table. The
  refusals by range of section 9.2 are those of the document index and do not change: the received rows are indexed
  with the new path. The two kinds share the compaction throughput, the build lane and its waits under pressure.
- **Failures.** A build that fails is tried again, with the back-off of the others. One that the user stopped waits for
  `nodetool rebuild_index`, with the name of the path index or of the document index, or for the next `CREATE INDEX` of
  a sort path on the table, which asks for its build and so for this one. The stop or the failure of the build of an
  index that is dropped holds no other. `rebuild_index` of a path index
  that is built writes the documents again. When it fails it is tried again too. The drop of the last path index
  of the table ends a rebuild of the path indexes, running or waiting to be tried again, since nothing is left to build;
  it never ends one of the document index.
- **Cost.** All nodes build at once: every replica of a range is slower at the same time. What bounds it is
  `build_threads`, the compaction throughput and the pressure of the queues, which holds a build before it makes a
  client write refused. Groups of nodes, as below, can come later. The replaced documents take disk until merges drop
  them. Measured on one node with 2 build threads and no other load, on 1 million documents of 950 bytes: 62 seconds,
  as long as the first build of the index; 1.5 GiB of index before, 2.6 at the end of the build, 3.3 at most in the
  merges after it, and 2.8 once they had ended, since a merge waits for enough replaced documents.
- **A path that two indexes declare**, created at the same time, belongs to the document index, or to the path index
  with the lowest id; the other one fails, with a message that names it. Once the winner is dropped the other is
  built.

**In groups.** What follows is for the path indexes that build a generation. Building on every node at once would slow
all the replicas of a range together. The nodes of a datacenter are divided into **groups** that build one after the
other; each datacenter goes at its own pace.

| Datacenter | Groups |
| :--- | :--- |
| as many racks with nodes as its replication factor (the recommended deployment) | one per rack: at most one replica of a range is building. When the first rack has switched, search-verb queries that use the new index can run on it ([section 10.4](06-READ-PATH.md)) |
| anything else, one rack included | max(RF, 3) groups. The nodes are taken in ring order, and each goes to the smallest group where it shares the fewest ranges with the nodes already there. Several replicas of a range may build together, which costs speed and not availability: the current generation serves meanwhile |

- Time: groups × the build time of a node, a few days for any cluster size. Unsorted queries that use the new index
  need enough switched replicas for their level.
- Disk: a building node holds two copies of the Lucene side.
- The **first** document index of a table builds on all nodes at once, without a record: nothing serves yet.

**Coordination.** A build record in two tables of `system_distributed`, not the gossiped index status, which has five
fixed codes:

| Table and key | Columns |
| :--- | :--- |
| `json_index_builds`: partition key table id, clustering key datacenter | `index_nonce` (of the document index), `definition` (the set of the nonces of the path indexes, not a hash), `definition_number` (one more at every change of definition), `groups` (list of sets of host ids), `step`, `last_step`, `step_started_at`, `state` (running, paused, done, cancelled) |
| `json_index_build_nodes`: partition key (table id, datacenter), clustering key host id | `definition`, `state` (waiting, building, switched, failed), `step` (the one in which it last switched or failed), `reason`, `progress`, `lease` (a cell with a TTL of 10 minutes, renewed every minute) |

- **Replication.** With several datacenters `system_distributed` must use `NetworkTopologyStrategy` with replicas in
  each of them; its default is a simple strategy, which can put all the replicas of a record in one datacenter. `CREATE
  INDEX` of a path index that needs a generation gives a client warning otherwise ([section 21](09-OPERATIONS.md)).
  `SERIAL` spans the datacenters: while they are partitioned a build may wait to start or to advance; it does not fail.
- **Creation.** Every node sees the schema change; each one tries `INSERT ... IF NOT EXISTS` for its datacenter, with
  the groups it computed. The first one wins and the others use its groups. The record is only changed by conditional
  updates, at `SERIAL` with `QUORUM`; node rows are written by their node only, with plain `QUORUM` writes.
- **A generation matches a definition** when it contains, by nonce, every path index of it that is still in the schema;
  it may contain others. So a drop starts nothing: the generations that serve still match. **The definition of a record
  changes only when the schema has a path index that needs a generation and is not in it**; it then becomes the set of
  those the schema has.
- **A record that exists** and is `done` or `cancelled`, when the definition changes, or one that has another
  `index_nonce` (left by an index that was dropped), is replaced as a whole by a conditional update on its nonce,
  definition number and state: new definition, groups computed again, `running`, and as `step` the next multiple of the
  number of groups: it never goes back, so what the node rows say of older steps does not count. Dropping the document
  index deletes the rows of the table in both tables; a leftover is recognized by its nonce.
- **Who changes the definition.** Only a node whose schema version is the one of all the live nodes, with a condition on
  the `definition_number` it has read. A node with an older schema thus never sets the old definition back.
- **Steps.** The current group is `step` modulo the number of groups. A node of the current group whose serving
  generation does not match `definition` checks its free disk and builds, once per step: a node that has switched or
  failed in this step, for **any** definition, waits for the next round of its group. Too little room is a failure of
  that node, not of the group.
- **Advance.** Every node polls the record once a minute. Any node may advance `step`, with a condition on its current
  value, when each node of the group serves a generation that matches, has switched or failed in this step, or has no
  live lease and `generation_build_group_timeout` (default 1 hour) has passed since `step_started_at`. After `last_step`
  the state is `done`.
- **Failures.** When more than `generation_build_max_failures_percent` (default 10) of the nodes of a group have failed,
  the state becomes `paused` with an alert, and the next group does not start until an operator resumes. On a failed
  node only the new path indexes are failed; the old generation keeps serving.
- **Down, slow or cut off nodes.** A node that was down builds when it returns, whatever the step. A node that cannot
  read the record or renew its lease keeps building: its work is local. If the record cannot be read at all, no new
  build starts.
- **A second path index** created during a build changes the definition: it updates `definition` and its number and sets
  `last_step` to `step` plus the number of groups. Nodes that have not started build the new definition directly; nodes
  that are building finish, and build again when their group comes round. Path indexes created close together are thus
  coalesced.
- A node that joins or replaces another builds at the current definition as part of its bootstrap, outside the
  groups. Repairs and topology changes are allowed throughout.
- `nodetool json_index builds` shows the record; `builds pause`, `builds resume` and `builds start --force` (this node,
  now) act on it. `builds cancel` sets the state to `cancelled`: every node deletes its unfinished generation, a node
  that had switched keeps the new one, and the path index is not queryable until it is dropped or `builds resume`
  restarts the record from its first group ([section 8.2](04-WRITE-PATH.md)).

## 12. Lifecycle

| Event | Behaviour |
| :--- | :--- |
| Drop table, drop the document index | status `DROPPED`; cancel builds; close the shards and stores; delete `json_index/<nonce>/`, and `json_index/` itself only when it is empty, since an index created meanwhile has its files there. An error from a writer or a merge of a dropped generation is ignored. If the node dies first, the next opening of the table deletes the directory (section 9.3). The schema thread only stops the writes, the refreshes and the flushes: the wait for an opening that runs, the other waits, the close and the deletion run on the threads of `JsonIndexCloser`, one more than the data directories: a few closes held by a stuck disk do not hold the next ones; more than that do, until it answers. An index that comes back with its nonce while the node still closes it, as from the schema of another node, opens once that close ends, and fails after twice `flush_wait_timeout`: restart the node once its disks answer, or drop the index and create it again |
| Add or drop a path index | section 9.4. The document index cannot be dropped while the table has path indexes |
| Truncate | see below |
| Restart | [section 6.5](04-WRITE-PATH.md), then section 9.3 |
| Snapshot | see below |
| Bootstrap, replace | section 9.2 |
| Decommission, range movement | streaming on the receiver (section 9.2), cleanup on the others, shards merged or split as they shrink or grow |
| Failure | [section 6.6](04-WRITE-PATH.md) |
| Disable, enable | [section 8.2](04-WRITE-PATH.md): a gap for every shard, for every epoch open after the write-order barrier of the enable, marked before the shard takes entries ([section 6.5](04-WRITE-PATH.md)). Epochs flushed while disabled have it in their `flush` record |
| Shutdown | `drain` and the shutdown of the process run the two hooks of [section 13](10-PROJECT.md): before the tables are flushed no shard opens any more, the builds stop at their window and the merges stop; after it the shards, the stores and the journal are closed and the threads of the index stop. Every wait is bounded, and what a stuck disk holds is logged and left behind. A node of the in-JVM tests does the same in the task registered with the index manager (C49). Nothing depends on it: a killed process is the restart of section 9.3 |
| Table opened outside a running node | see below |

**Outside daemon mode** the index registers as an **inert instance**: offline tools (`sstablescrub`, `sstableupgrade`
and the others build every table of the keyspace), a table opened with `loadSSTables` false, client mode. It opens no
journal, no shard and no writer, starts no thread, handles no notification or transaction, and deletes nothing. With no
sstable in the tracker a normal opening would take every known sstable for a lost one. A tool must leave
`json_index/` byte-identical.

**Truncate.** The base table switches out its memtable, drops the sstables older than the truncation and calls the
index's truncate task. Writes that arrived after the switch survive in the base table, so they must survive in
the index, including those that had lost to a document the truncate removes:

1. on the truncation notification, which carries `truncatedAt`, write `truncate started` with **the ids of the live
   sstables that the truncate will drop**: those with `!newSince(truncatedAt)`, the test the base table applies. A
   flush that finished meanwhile is not in the list. Running windows are cancelled, and none starts before step 4 is
   over. A window carries the **truncate counter** of the table, a number in memory that this step increases: an entry
   whose number is not the current one is ignored when it is dequeued, and its window writes no `built`. So a scan
   thread that is still in a read needs no waiting, and nothing it sends later is indexed. A marker left by an earlier
   truncate is superseded and its remaining work cancelled;
2. in the truncate task, which runs after the sstables are dropped: write `truncate started` again, with the ids of step
   1, when the marker has been cleared meanwhile (`truncate_marker_timeout`, below): the builds had resumed. Once the
   marker is durable (step 4), cancel the running windows and increase the truncate counter again. Then a barrier in the
   table's queues. Every queued entry is dropped. A write still running enqueues its entry after its memtable update,
   behind the barrier;
3. open a **gap** for every shard, for every open epoch: it stands for the entries dropped in step 2 and for the
   writes that had lost to a document that is about to go. Under the same lock of the journal's state, the sstables that
   survived **and the outputs of the `flush` and `add` transactions that are open** become pending for all their ranges,
   for **every target**, shards being built included, in the record of step 4: a flush whose record is written but which
   has not committed is not in the live set yet, and its record says nothing of this gap. A transaction that aborts
   removes its entries again;
4. step 4 begins only once the `truncate started` marker is durable; step 1 wrote it at the notification, so it normally
   is. The task checks it before step 2, as below. Emptied earlier, a crash that loses the marker would leave the
   outputs of a flush or an `add` running at the truncate committed for the journal and absent from the shards, under no
   entry, since a shard commit carries only the last sequence durable when it began. Then delete every document of every
   shard (`IndexWriter.deleteAll`), empty the vector stores (a barrier on their insert queues, running freezes and
   compactions cancelled, an empty manifest), clear the version maps, refresh, **commit every shard**, write `truncate
   applied`, delete the files of the vector stores, now that no commit has a document that names their vectors, release
   the barrier. **A shard that is closed** (failed, paused, or every shard while the index is disabled) has no writer,
   and reopened at its last commit it would bring the truncated documents back: `truncate applied` replaces it by an
   empty one, and its directory is dropped. A closed shard being built is not replaced while a `drop` is open: the
   truncate removes it, and the rebuild of its slice starts again, under the rule of section 9.1 step 1, once the drops
   have ended. The disabled index runs steps 1, 3 and 4 in this form, without queues. **A shard on a stalled directory**
   ([section 6.3](04-WRITE-PATH.md)), also when it stalls during these steps, is replaced in the same way without
   waiting for its barrier or its commit; what its thread still applies goes to the dropped writer. The task touches no
   file there: the empty shard is opened, as a closed one is, outside the task. An *opening* shard has a writer: it is
   emptied like an open one, and its opening goes on. **The task never throws**: the base table saves its truncation
   record after it, and an index error must not prevent that;
5. outside the task: flush, build the pending entries as any other, write `truncate cleared`.

**A truncate and an operation of the node that changes the shards or the generations exclude each other.** From step 1
to the end of step 4, or until the marker is cleared, none starts, and one that runs and has not written its record is
given up as when its record fails. One whose record is written came before the marker, so it is durable once the marker
is, or undone. A `settings` switch holds nothing back. The wait for the marker comes **before step 2**: a task that
finds the marker not durable changes nothing and returns, and steps 2 to 4 run together, with the compactions of the
table stopped again, when the marker is durable, or at the next start.

**Until this protocol is built**, a truncate only empties the open shards, in its task: it drops what is queued, waits
for the batches that run, deletes, refreshes and commits. The shards also lose the documents of the sstables and of the
memtable that the truncate keeps, so the whole ring is *not indexed* by a plain entry, cause *truncate*, in the `drop`
record and again in a `pending` record at the start of the task, as a truncate that drops no sstable has no `drop`. The
task waits for that record at most 5 seconds, the time that a flush keeps for its own: with the whole
`flush_wait_timeout` a stuck journal would leave no time to empty the shards. The task also releases the pending
sstables that a compaction had replaced, which are not live and so not in the `drop`: their rows are truncated.

While a truncate runs, a query may miss rows written since it began. When it returns, the index is built if the table
holds no row, else it is building until a build has read the rows left; a truncate that cannot empty a shard leaves the
index failed. What touches a file runs on a node-wide pool of at most 32 threads (`JsonIndexTruncate`), and the task
returns after `flush_wait_timeout` at the latest, so that the table saves its truncation record: the shards not emptied
by then are failed. The thread that a stuck disk holds goes on until the disk answers, one per table at most: a truncate
sent meanwhile fails the shards at once and takes no thread, as does one that finds all the threads taken.

**The way out of a failed index**: it refuses its queries and takes no part in the writes of the table. Drop it and
create it again, which works also while a thread is still held, once new files can be written in every data directory.
While the disk is dead the drop returns, and its close waits for the disk; an index created then hangs in its opening,
on `SecondaryIndexManagement`, the one thread of the node that initializes indexes, and the indexes created later wait
behind it.

Compactions of the table are stopped from the notification to the end of the task, and again while steps 2 to 4 run
later; streams, imports, drops and flushes are not, and step 3 covers the open `flush` and `add` transactions; the
entries of an open `drop` stay.

`truncate applied` also removes the dropped ids from the known sstables and from the pending set, retires the epochs
dropped with their memtables, which it names, and puts a building generation back to its first window: a build never
indexes a truncated row from a reference it still holds, since its entries are ignored from step 1 on.

The survivors are the writes of a short time: they are reported *incomplete* when they hold less than one
`build_window_bytes`, *not indexed* otherwise. The gap of step 3 follows the same rule.

At startup, a marker that is not applied means one of two things. The base table drops the listed sstables in one log
transaction, so:

- **all of them are gone**: the truncate happened, and steps 3 to 5 run (without a gap: the replay of the commit log
  indexes the surviving writes);
- **any of them is live**: it never happened for the base table, and the marker is cleared. One exception: ids whose
  data directory is missing are not counted; the marker groups the ids by data directory for this.

On a running node, if the snapshot or the drop of sstables fails after the notification, the task never comes: the
same test runs after `truncate_marker_timeout`, and the stopped builds resume. When the task was only late, its step 2
stops them again. When the sstables of a truncate are dropped while its marker is cleared (at `truncate_marker_timeout`,
its task only late), the `drop` hook writes `truncate started` again, as the late task would, and waits for it as for a
note; a crash before the task then finds the marker at step 10 with none of its ids live, and finishes it.

**Documents without a row.** In two cases the index can keep documents whose rows left the base table with their
sstables:

- a source scan holds a reference to an sstable that a `drop` removes (section 9.3), and indexes some of its keys after
  a range build has cleared the same tokens;
- the records that name an sstable, or its `drop` or truncate, were not durable when the node crashed: the journal
  was unavailable, or the wait of the note had ended.

In these cases a document can also be of a newer version than a row that is still live, from an older sstable; queries
that filter on the live value then miss that row until a checked build covers it or its shard is rebuilt.

Queries that return rows reject them, since the matcher is applied to the base row; each time that costs a read.
`json_index_count`, and `json_index_aggs` by default, may include them; `SELECT count(*)` and `json_index_aggs` with
`"verify": true` read the rows and do not ([section 11](06-READ-PATH.md)). Nothing looks for them, so there is no bound
on the time they stay. Such a document goes away when a sorted query meets it, which reports a stale key ([section
10.4](06-READ-PATH.md)), when its key is written again, when its value expires and is purged ([section
8.1](04-WRITE-PATH.md)), and when a checked build covers it or its shard is rebuilt.

**Snapshots** (phase 2). Index files are in a snapshot **only on request**: `nodetool snapshot --with-json-index`, or
the option `withJsonIndex` of the snapshot call of `StorageService`. They are never in the automatic snapshots of
`TRUNCATE` and `DROP`, nor in ephemeral ones (sequential repair): merges rewrite every byte several times, so a
retained snapshot soon shares no file with the live index and costs a full copy of it. A restore without them needs a
build.

A new pair of calls on the index group encloses the linking of the sstables in `snapshotWithoutMemtable`:

1. *begin*, before the sstables are selected: under a short barrier of structural changes, block the publication of
   vector store manifests and hold their current files, copy the journal's state, then pin the last commit of every
   serving shard (`SnapshotDeletionPolicy`; a later commit would delete its files). A commit can thus only hold more
   than the state says;
2. the base table links its sstables;
3. *complete*, with the sstables linked and before the manifest is written: hard-link the pinned files; sync the logs
   of the vector stores, link the files held, logs included, and allow manifests again; write the snapshot's **own
   journal**, one file with one checkpoint, from the state of step 1 and the set of linked sstables, with the boot
   counter of the node and a sequence not below any named by the pinned commits; release the pins.

- The index is thus never ahead of the sstables, except for documents of the memtables that were not flushed. Their
  epochs are open in the snapshot's journal, as they were in step 1, and become placeholders when it is opened.
- A linked sstable that the state of step 1 does not know is covered only when **every** sstable it was rewritten from,
  followed back through the `replace` records written since, is known to that state; it inherits the ranges that are
  pending for them. Otherwise some of its rows may be in no pinned commit (a memtable flushed and compacted in
  between): it is pending for all its ranges. A generation being built is left out.
- Location: `<data directory>/<table>/snapshots/<tag>/json_index/`, with the same tree as the live one. Each data
  directory that received index files is registered with the snapshot, so that clearing it, by hand or by TTL, removes
  them also where no sstable was linked.
- The index files are counted in the sizes of `nodetool listsnapshots` and of the snapshot metrics, which today count
  only names that parse as sstables, and `manifest.json` has a `json_index` entry with their number and size.
- Incremental backups do not include the index.

**Restore without a build**: the same snapshot, the same token ranges and data directories, and the index not dropped
since (the nonce must match). With the node stopped, delete the table's `json_index/` in **every** data directory,
then move the sstables and the `json_index/` of the snapshot into place, the journal included, and start. Any other
restore makes the sstables pending: ranges are not indexed, or incomplete for small amounts, until built (section
9.2). After a restore of the whole cluster no other replica can serve them, and index queries fail until then.

**Storage.** Everything is under the table's directory in each data directory:

| Path under `<data directory>/<table>/json_index/<nonce>/` | Content |
| :--- | :--- |
| `<generation>/<shard>/` | a Lucene shard |
| `vectors/<nonce of the vector index>/<incarnation>/` | the vector store of that index in this data directory ([section 14.2](07-SEARCH.md)) |
| `journal/` | a copy of the journal, in two of the directories |
| `orphaned/` | directories the journal did not name |

- Sstable listing and startup cleanup already ignore the directory: they list one level and skip directories. No
  index file may be named `*.db`, because a startup check looks at those names in the whole tree. The raw size of the
  table's directories includes the index.
- Files are memory-mapped. Lucene 9.8 uses its newer mapping implementation on JDK 19 to 21 only; on the other
  supported JDKs it maps in chunks of 1 GiB. Without compound files a segment has about 25 files (Lucene
  groups fields by format instance: the `_pk` postings add one set, with `.pkb`, and the doc values of `_pk` and of
  the versions another, not files per path): about 40,000 mapped files for 30 shards of 50 segments, twice that
  during a generation build.
- **Mapped files are a hard limit** (`vm.max_map_count`, 65,530 by default on Linux; Cassandra asks for 1,048,575 but
  only warns). The index estimates its maps from its segments. When the process would pass `max_mapped_files_percent`
  (default 80) of the limit it does not split a shard, start a generation or rebuild a shard beside a serving one, with
  an alert, and the coordinator of a `CREATE INDEX` refuses the statement after checking its own node. The same holds
  when the shards to add would not fit at the lowest effective backlog limit ([section 6.3](04-WRITE-PATH.md)), which
  bounds the segments of all the shards together. The initial
  shards of an index that is in the schema, and the empty shard that replaces a lost one, are always created. A mapping
  that fails for this limit is reported with its own reason, not as a disk error.
- Index reservations for merges, builds and splits go through the free-space accounting of the data directory
  that sstable compaction uses.
