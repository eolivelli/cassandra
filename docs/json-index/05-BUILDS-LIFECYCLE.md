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

Part of the JSON index design (draft 12): start with the [overview](DESIGN.md), which maps every section to its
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
shard replaced and not to the new one.

The `built` record carries these facts, the ids read and the start sequence, so a replay clears exactly what was cleared
in memory.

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
(`CREATE INDEX`, a new path index), or the replacements of some shards of the serving generation.

1. Create the empty shards (a journal record). From now on live writes for their slices go to them too, and to the
   shards they will replace. The slices enter the pending set as plain range entries of the new target. The outputs of
   the `add` transactions open at that moment become pending for it too: they are not live yet, and their records were
   written before the target existed.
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

### 9.2 Streaming, repair, import

Sstables added without a memtable are **pending**: known to the journal, not indexed yet. The base table never waits
for them: the stream, the repair session or the import completes, the build runs in the background, and the node
tells coordinators which ranges it lacks ([section 10.6](06-READ-PATH.md)).

| Source (`StreamOperation`, or the call) | Reported until built |
| :--- | :--- |
| `BOOTSTRAP` (a replace included), `DECOMMISSION`, `REGION_DECOMMISSION`, `RELOCATION`, `RESTORE_REPLICA_COUNT`, `REBUILD` | **not indexed**: the node acquired the range, and a base read on it would find rows its index has never seen |
| `REPAIR`, `REGION_REPAIR` | **by size**, limit `large_repair_percent` (default 10). Incomplete below it: the rows are few, and were missing from this replica's base table too until now. Not indexed above it: the repair is restoring lost data, after a dead disk for instance |
| `BULK_LOAD` (`sstableloader`), `OTHER`, `nodetool import` and `refresh`, sstables the journal never saw | **by size**, limit `large_import_percent` (default 1): not indexed above it, incomplete below. These sources can bring the same rows to every replica at once |
| any constant of `StreamOperation` that is not listed | **not indexed**. A test over the enum fails when a constant has no row here |

- **Which ranges.** The *local ranges* of the node are those of `ColumnFamilyStore.getLocalRanges()`: the pending ranges
  during a bootstrap, otherwise the ranges it will own once the moves in progress have settled. Their bounds cut the
  ring into pieces, local and not. An entry holds **every piece in which the sstable has at least one key**, cut to the
  first and last token of the sstable, so a key outside the local ranges is never left out, and an entry is never empty
  when it is added. A node that has no local range yet has one piece: the entry goes from the first to the last token.
  - For each piece, `SSTableReader.firstKeyBeyond` tells whether a key exists and where the first one is, one index
    seek. The first and last token of the file alone would not do: a streamed sstable is cut at disk boundaries only, so
    with vnodes a few repaired rows would mark most of a directory.
- **By size.** In each piece, the keys of **all** the pending sources under the same limit, the new ones included, are
  compared with the keys the table holds there (`estimatedKeysForRanges`). When the sum passes the limit all of them
  become not indexed, in the record that adds the last one: a backup loaded in a hundred small imports is one large
  import. A report is never lowered before the build.
- **Order.** Builds take the entries of the local ranges first. When `nodetool cleanup` has finished, the pending set is
  cut to the ranges that are kept ([section 8.3](04-WRITE-PATH.md)): data that was given away is not built, and does not
  hold up the next ownership change.
- **How an entry is built.** A source scan when the source is small, a range build of its ranges otherwise:
  - an sstable of at most `build_window_bytes` is referenced when it is added, while such references hold less than
    `build_threads × build_window_bytes` in total. It stays readable after it is compacted away, and a tombstone that
    the compaction purges is still seen;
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
| Shards | id, generation, token slice, data directory, split factor, created Lucene version, state (building, serving, failed), the shards it will replace, reason and number of failures (attempts, below). "Paused" (low disk, [section 6.6](04-WRITE-PATH.md)) and "opening" ([section 6.5](04-WRITE-PATH.md)) are in memory only |
| Epochs | a low-water mark, every epoch up to it having ended, and the epochs above it that have ended ([section 6.5](04-WRITE-PATH.md)) |
| Known sstables | the identity and the first and last token of every sstable whose content the index holds or has pending |
| Pending set | below |
| Truncate marker | section 12 |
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
| since | the time of the record that added it, the oldest one when entries are merged or a source becomes a range |

The entries of what serves belong to the **generation, not to its serving shards**, so splits, merges and relocations
change nothing in them, and the answers "not indexed" and "incomplete" are read from them directly. When a rebuilt shard
switches, the entries and gaps of the generation are cut by its slice and replaced by those of the shard (section 9.1);
the ranges moved take the sequence of the `shards` record.
An sstable that is known and has no entry is **covered**, for each target separately. When a source without a reference
has left the live set, a `pending` record turns its entry into a checked range entry with the same cause and report;
range entries of the same target, mode, cause and report are merged. A shard that is being built, or that has a
replacement being built, is not split, merged or relocated; the entries of a shard being built go with it when it is
given up.

The vectors of a vector index that are not searchable yet are reported in the same two levels, for that index only, from
the manifest of its store. The set is thus bounded by the live sstables.

**Gaps.** A shard that did not keep some writes ([section 6.5](04-WRITE-PATH.md) lists when) has a gap: a set of epochs,
the target it belongs to (the generation when it serves, the shard itself when it is being built) and its token slice.

- The gap is held in memory while its epochs are open, that is until their flush transactions have committed and their
  sstables are live; the commit log covers them, and a restart replays them into the index. The `flush` record of
  **every** epoch carries all the gaps marked for it, target by target, which makes the flushed sstables pending **for
  those targets and ranges, in the same record that ends the epoch**. A later commit of the shard does not cover them.
- Before a reopened shard or a re-enabled index takes its first entry, the gap is marked for every epoch open at that
  instant ([section 6.5](04-WRITE-PATH.md)); each of these epochs has its own `flush` record, which carries it.
- **Marking and recording exclude each other**: both hold the lock of the journal's state. An epoch whose `flush` record
  is already written while the epoch is still open gets the gap by a `pending` record that names its sstables.
  So a gap marked for an open epoch always reaches the journal, by one record or the other.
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
  replaced and clear ranges already moved. If the record cannot be made durable, the operation is undone (not a disable,
  a `pause` or its `resume`): the state becomes what the other records alone give, the later ones applied again without
  it, and the file that follows the failure starts with a checkpoint of that state.
  - **While a switch waits, the marks of the gaps are kept twice**: for the targets as they were before it, and as they
    are after it. A write dropped meanwhile marks both, and a `flush`, `pending` or `drop` record written meanwhile
    lists both, for the shards that are not open too. Otherwise a `flush` applied again after an undo would lack the gap
    of the shard that is being built again, or of the one that serves again. When the switch is durable the first marks
    are forgotten, when it is undone the second ones; the extra ranges only cost a build.
- **Note**: written before the base operation it describes, which it never fails. The caller waits at most
  `flush_wait_timeout`; a flush has one budget for its shards and its record, so its record gets what the shards left of
  it, at least 5 seconds.
  - **A parked write cuts this wait too**, also when the shards have already finished: once a write is parked for
    memtable space, whenever that is ([section 6.5](04-WRITE-PATH.md)), the flush waits for its record at most 1 second
    more, and not at all once one copy has synced it.
  - **The end of the wait says nothing about the journal.** The caller goes on and the record stays queued. A copy is
    dropped only when it has not synced a record `flush_wait_timeout` after the record was handed to its thread; when no
    copy is left the journal is **unavailable** (below). The epoch of the flush is confirmed once its record is durable,
    not before. After a crash in between, when no copy had synced it, the sstable is live and unknown, and the epoch
    open, as when the journal was unavailable during the flush.
- **Lazy**: appended without a sync of its own; it becomes durable with the next record. Losing it repeats work.

| Record | Fields | Class | Written |
| :--- | :--- | :--- | :--- |
| `checkpoint` | the whole state, open transactions included | switch | first record of every file |
| `generation` | generation, new state or removal | switch | creation, switch, drop |
| `shards` | shards removed, shards added (all that the state holds of each, the attempts included), generation switched, pending entries added; at the end of a rebuild, the target whose entries move to the generation | switch | creation, split, merge, relocation, end of a rebuild |
| `shard-failed` | shard, reason, whether its files are corrupt, attempts: the new count (below) | note | [section 6.6](04-WRITE-PATH.md) |
| `shard-reopened` | shard. It keeps the attempts | note | a failed shard serves again from its last commit ([section 6.6](04-WRITE-PATH.md)) |
| `flush` | transaction id, epoch, identities of the sstables (possibly none), a list of gaps: target, token ranges | note | before the flush transaction commits |
| `add` | transaction id (a new one for an import, which has no transaction), cause; per sstable: identity, ranges, report; the pending sources whose report becomes not indexed. The entries apply to every generation, and to every shard being built whose slice they meet | note | before a stream transaction commits; before imported sstables become live |
| `replace` | transaction id, ids of the inputs, identities of the outputs (possibly none) | note | before the transaction of a compaction or another rewrite commits |
| `drop` | transaction id, ids, pending entries added | note | before sstables are dropped without a rewrite. Outside a truncate and a drop of the table (an unreadable directory) their token ranges get a checked range entry, incomplete, which is built once the sstables have left the tracker or the drop has failed |
| `abort` | transaction id | lazy | the transaction failed after its record. The entries that name its new sstables are removed; those of a `drop` stay |
| `built` | kind (source scan, range build), target, token ranges without the slices that failed, ids of the sstables read that have an entry for the target, start sequence of the window | note | after the commit of the shards that hold the ranges |
| `pending` | entries added, of a source or of a range, with the ids of the sources they replace; or the token ranges that are kept (cleanup) | note | reconcile, a source that has disappeared, a gap after its `flush` record, cleanup |
| `confirmed` | epoch | lazy | the flush transaction has committed and its sstables are live |
| `retired` | an epoch, or every boot up to one ([section 6.5](04-WRITE-PATH.md)) | lazy, except for boots | clean memtable; earlier boots, once their placeholders are committed. The epochs dropped by a truncate are in its own record |
| `truncate` | step (started, applied, cleared), `truncatedAt`, ids, pending entries added, shards removed and added (as in `shards`), epochs retired | note | section 12 |
| `settings` | a switch (disabled, reads disabled), `pause`, an override, the format written | switch; but a disable, a `pause` and its `resume` change the memory in any case, are not undone, and are in the next checkpoint ([section 8.2](04-WRITE-PATH.md)) | operator commands |

- **Sequences of pending ranges.** A record does not repeat them: every range it adds or moves gets the sequence of the
  record itself, in memory and in a replay. Only a checkpoint writes the sequence beside each token range of each entry.
- **`built` on replay.** From the entries of its target, and in its token ranges only, it removes every part whose
  sequence is lower than the start sequence and whose source is one of the ids; for a range build, also the parts
  without a source. The rest stays.
- **Unknown targets.** A target named by a `flush`, a `pending`, a `drop` or a `built` that is neither a generation nor
  a shard being built, in the state the record is applied to, is ignored, in memory and in a replay.
- **Attempts.** `shard-failed` gives the count after this failure: one more than before, or 1 when the shard had been
  open for 1 hour without a failure. The hour is measured in memory and starts again at a restart. **A shard that
  replaces a failed one takes its count**, in the `shards` record, so files that become corrupt again and again reach
  `shard_rebuild_max_attempts`. Every other new shard starts at 0: one made
  by a split, a merge or a relocation, one that replaces a shard for `nodetool json_index rebuild` or for a truncate.

**File.** A journal is a sequence of files `json_index/<nonce>/journal/<n>.log`, `n` increasing, in **two copies** on
different data directories; with a single data directory, in two files there (`<n>.a.log`, `<n>.b.log`).

- *Header*, readable by any release and protected by its own CRC32C: magic, header version, format version, table id,
  creation nonce and definition fingerprint (below), file number, boot counter, sequence of its checkpoint. A checkpoint
  has the sequence of the last record it includes. Two checkpoints hold a change that no record describes, and **take a
  new sequence of their own**: the one written at startup (the new boot counter), and the one that follows an undone
  switch. If one of them is damaged, the previous file cannot stand for it: the hole in the sequences shows it.
- *Record*: length (4 bytes), type (1), sequence (8), highest sequence known durable when it was written (8), wall clock
  in milliseconds (8), payload, CRC32C of all of it (4), padded to a multiple of 8 bytes. The payload uses Cassandra's
  `vint` serialization and the serializers of tokens and sstable ids.
- *Rotation*: when a file passes `journal_file_size` (default 16 MiB) and twice its own checkpoint, the next one is
  written: checkpoint, sync, rename from a temporary name, sync of the directory. The previous file is kept, older
  ones are deleted.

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
  Meanwhile **no caller waits**: a note changes the state in memory and returns, a switch is refused at once, except a
  disable, a `pause` and its `resume` (`settings`, above). To leave room for it on a full disk, each copy keeps a spare
  file of `journal_file_size` that is deleted first.
- **Order with Lucene.** `built`, `retired` and the switch of new shards come after the Lucene commits they describe.
  A crash in between repeats idempotent work.

**Call sites.** The lifecycle transactions do not all have what the journal needs, so there are four, all no-ops for
tables without a JSON index, and none of them throws:

| Site | Record | Data |
| :--- | :--- | :--- |
| `ColumnFamilyStore.Flush.flushMemtable`, after `openResult` of the writers and before they commit | `flush` | the memtable (its epoch) and the readers, none when the flush wrote nothing. The flush transaction is an offline one over a dummy tracker and never lists its sstables. A flush that fails after the call while its memtable is still flushing reports the abort, also when its transaction has committed: those sstables are then live after a restart, as in step 6. A flush whose sstables reached the tracker reports no abort |
| `CassandraStreamReceiver.finished`, before `finishTransaction`, when the stream does not go through the write path | `add` | the readers and `session.streamOperation()`, which the transaction does not know |
| `LifecycleTransaction.doCommit`, before `log.commit`, for a real tracker | `replace` | inputs = originals made obsolete, outputs = new readers that are not originals, compared by sstable id. When both are empty nothing is written: early opening and index summary redistribution replace a reader by another of the same sstable. The outputs are already live in the tracker, marked as compacting, and the inputs are already out of the live set. Only the groups that observe the transactions are called |
| `Tracker.dropSSTables` before its log transaction finishes; `Tracker.addSSTables`, before the sstables enter the view | `drop`; `add` | the sstables. Received streams also come through `addSSTables`: ids already known are skipped, what is left is an import |

The third site is in the commit and not in the prepare step because a prepared transaction can still abort. When
`log.commit` throws and the transaction aborts, the abort path calls the index: the inputs keep the state they had, and
`abort` is written. `log.commit` can throw after its COMMIT record is durable: the transaction then aborts in memory,
but after a restart its outputs are live, and step 6 of the startup trusts them over the `abort` record.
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

**Sstable identity**: the id, the length of the data file, and a check value: the content of the digest component when
there is one (there are three kinds, all optional), else the CRC32C of first key, last key, minimum and maximum
timestamp and row count from the statistics. Metadata rewritten in place (repair status, level) changes none of it.

**Identity of the index.** `CreateIndexStatement` writes a random 128-bit **creation nonce** into the options of every
JSON index, vector indexes included; it does so before the check for an equal existing index, which ignores the nonce,
and a value given by the client (the output of `DESCRIBE`) is replaced. The id of an index is derived from its name, so
it cannot tell an index from one dropped and created again.

- The nonce of the document index is in the path of all its files and in the journal header, with a **fingerprint**:
  a hash of its frozen options.
- **They are compared every time the index instance receives its metadata**, and a mismatch discards the index data and
  builds the index:
  - *when the table is opened*: directories of `json_index/` with another nonce are deleted, and with no JSON index in
    the schema the whole directory is. This covers a node that was down during a drop, and a crash inside a drop. A
    journal whose nonce or fingerprint does not match the schema is discarded with its data;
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
  same nonce and fingerprint: nothing to do, except for a document index that had lost to another one which the new
  metadata no longer has ([section 2](01-ARCHITECTURE.md)): steps 2 and 3 below run for it. The reverse too: when the
  new metadata has a document index with a lower id, this one stops as for a drop, deletes its directory and reports
  `BUILD_FAILED`. With another nonce or fingerprint, before the task returns, the old content stops serving: reads are
  refused, new entries are dropped, the status is building, and no hook writes to the old journal any more. The first
  index of the table that is reloaded does it for the whole group, from the new table metadata. Then, in the background:
  1. the old shards, stores and journal are closed and `json_index/<old nonce>/` is deleted;
  2. an empty index is opened under the new nonce, as `CREATE INDEX` on this table would do: new journal, all live
     sstables known, empty shards, a plain range entry for the whole ring with the cause *first build*. The transactions
     that were open in the old journal, and what the hooks reported since the task, are in its first checkpoint. A crash
     before this step is over is the case of the table being opened;
  3. steps 2 to 4 of section 9.1: the write-order barrier, the flush, the build.
- A path index that is in the schema but, by nonce, not in the serving generation is handled as a new one (section
  9.4). A vector store with an unknown nonce is deleted, by a release that supports vector indexes; an earlier one
  leaves `vectors/` alone.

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
   are nowhere else, so a hole, or an unreadable header, means that the copy is **damaged**. Take the copy with the
   highest pair (boot counter of the header, last sequence): a copy that was absent for a restart may have the higher
   sequence, and is stale.
   - *A torn tail* is normal: at the first invalid record, if no later valid record says that its sequence was
     durable, the file ends there. The unsynced records of a batch may have reached the disk in any order.
   - If a later record proves it was durable, the copy is **damaged**.
3. Read the user data of the last commit of every shard directory, those the journal does not name included.
4. The journal is **lost** (below) when every copy is damaged or absent, or when a commit of step 3 carries a pair
   (boot counter, sequence) above that of the journal. The second case is a stale copy: the directory that held the
   good one is gone.
5. Write a new file on both copies: a checkpoint of the state read, with a sequence of its own and the new boot
   counter, above every counter found. Its number is above every file number found in any copy, and the files of the
   copies that were not chosen are deleted once it is synced on both: the higher number of a stale file would otherwise
   make it the newest at the next start. The files read are never appended to; the results of the next steps are
   ordinary records. The counter found includes those in the vector store manifests. If this file cannot be written the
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
   - a `flush` without a `confirmed` record, whose outputs are not live and never were: its epoch stays open. An `add`
     in the same case is dropped. The entries that name these outputs are removed;
   - a `drop` whose sstables are still live did not happen: they stay known, and its entries stay too.
7. Open the shards the journal names.
   - **One whose attempts are exhausted stays failed**, whether its files are corrupt or not. Its range is reported not
     indexed and it is not replaced automatically; the rebuild asked by the operator sets the count back to 0. The rules
     below are for the shards that have attempts left.
   - One that is missing or unreadable, or whose id, generation or slice differ from the journal, is failed and replaced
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
| A live sstable the journal does not know (restored, copied in, written by an offline tool) | an entry with its ranges, reported by size (section 9.2) |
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

### 9.4 Path indexes and generations

A Lucene document cannot gain an indexed field in place, so **adding** a path index with an analyzer or `sortable`
builds a new generation; **the current one keeps serving every query that does not use the new index**. A vector index
is built and dropped without a new generation ([section 14.2](07-SEARCH.md)). A codec change is not a generation
either ([section 19](09-OPERATIONS.md)).

**Dropping needs no build.** When an analyzer or a sort path is dropped, queries that use it are rejected at once,
writers stop producing its fields, and the generation keeps serving. The terms already written cost disk until the
next build of the shard, or `nodetool json_index rebuild`, writes its documents without them. Three rules make this
safe:

- a generation contains path indexes **by nonce**: an index created again under the same name or on the same path is
  not in the generation, so it is built as any new index and never reads the old fields;
- the Lucene fields of a path index are named by its nonce ([section 4.1](02-DOCUMENT-MODEL.md)), for the same reason;
- a dropped sort path stays a dedicated path in the shards where it is one, so filters on it do not change.

**A path index that the release does not support**, found in the schema after a rollback, is registered as not
queryable, with a log line. It is in no generation and never fails the table.

When the table has a vector index, the shards of the new generation are cut inside the token slices that the data
directories of the serving one hold, because a shard and its vectors share a directory.

**In groups.** Building on every node at once would slow all the replicas of a range together. The nodes of a
datacenter are divided into **groups** that build one after the other; each datacenter goes at its own pace.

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
| Drop table, drop the document index | status `DROPPED`; cancel builds; close the shards and stores; delete `json_index/<nonce>/`, and `json_index/` itself only when it is empty, since an index created meanwhile has its files there. An error from a writer or a merge of a dropped generation is ignored. If the node dies first, the next opening of the table deletes the directory (section 9.3) |
| Add or drop a path index | section 9.4 |
| Truncate | see below |
| Restart | [section 6.5](04-WRITE-PATH.md), then section 9.3 |
| Snapshot | see below |
| Bootstrap, replace | section 9.2 |
| Decommission, range movement | streaming on the receiver (section 9.2), cleanup on the others, shards merged or split as they shrink or grow |
| Failure | [section 6.6](04-WRITE-PATH.md) |
| Disable, enable | [section 8.2](04-WRITE-PATH.md): a gap for every shard, for every epoch open after the write-order barrier of the enable, marked before the shard takes entries ([section 6.5](04-WRITE-PATH.md)). Epochs flushed while disabled have it in their `flush` record |
| Shutdown | `drain` and the shutdown of the process run the two hooks of [section 13](10-PROJECT.md): before the tables are flushed the builds stop at their window; after it the shards, the stores and the journal are closed and the executors of the index stop. A node of the in-JVM tests does the same in the task registered with the index manager (C49). Nothing depends on it: a killed process is the restart of section 9.3 |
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
2. in the truncate task, which runs after the sstables are dropped: first cancel the running windows and increase the
   truncate counter again, and write `truncate started` again, with the ids of step 1, when the marker has been cleared
   meanwhile (`truncate_marker_timeout`, below): the builds had resumed. Then a barrier in the table's queues. Every
   queued entry is dropped. A write still running enqueues its entry after its memtable update, behind the barrier;
3. open a **gap** for every shard, for every open epoch: it stands for the entries dropped in step 2 and for the
   writes that had lost to a document that is about to go. Under the same lock of the journal's state, the sstables that
   survived **and the outputs of the `flush` and `add` transactions that are open** become pending for all their ranges,
   for **every target**, shards being built included, in the record of step 4: a flush whose record is written but which
   has not committed is not in the live set yet, and its record says nothing of this gap. A transaction that aborts
   removes its entries again;
4. delete every document of every shard (`IndexWriter.deleteAll`), empty the vector stores (a barrier on their insert
   queues, running freezes and compactions cancelled, an empty manifest), clear the version maps, refresh, **commit
   every shard**, write `truncate applied`, delete the files of the vector stores, now that no commit has a document
   that names their vectors, release the barrier. **A shard that is closed** (failed, paused, or every shard while the
   index is disabled) has no writer, and reopened at its last commit it would bring the truncated documents back:
   `truncate applied` replaces it by an empty one, and its directory is dropped. The disabled index runs steps 1, 3 and
   4 in this form, without queues. **A shard on a stalled directory** ([section 6.3](04-WRITE-PATH.md)), also when it
   stalls during these steps, is replaced in the same way without waiting for its barrier or its commit; what its thread
   still applies goes to the dropped writer. The task touches no file there: the empty shard is opened, as a closed one
   is, outside the task. An *opening* shard has a writer: it is emptied like an open one, and its opening goes on. **The
   task never throws**: the base table saves its truncation record after it, and an index error must not prevent that;
5. outside the task: flush, build the pending entries as any other, write `truncate cleared`.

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
  data directory is missing are not counted.

On a running node, if the snapshot or the drop of sstables fails after the notification, the task never comes: the
same test runs after `truncate_marker_timeout`, and the stopped builds resume. When the task was only late, its step 2
stops them again.

**Documents without a row.** In two cases the index can keep documents whose rows left the base table with their
sstables:

- a source scan holds a reference to an sstable that a `drop` removes (section 9.3), and indexes some of its keys after
  a range build has cleared the same tokens;
- the journal is unavailable during a `drop` or a truncate, and the node crashes before a new file is written.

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
